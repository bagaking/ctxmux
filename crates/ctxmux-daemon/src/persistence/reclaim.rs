//! Bounded retirement of physical replay after its Run has been unpublished.
//!
//! Only the original `SQLite` owner may detach or reclaim. The nullable binding
//! is the durable work source; the actor's deadline is just a wake hint.

use std::time::Instant;

use rusqlite::{Connection, OptionalExtension, params};

use super::{
    MaintenanceWitness, PersistenceError, RunId, STORAGE_RETRY_INTERVAL, StateStore,
    WAL_FRAME_BYTES, file_len,
};

pub(super) const INSERT_RETAINED_REPLAY_OWNER: &str =
    "INSERT INTO replay_owners(id, retained_run_id) VALUES (?1, ?1)";

pub(super) fn has_detached_owners(connection: &Connection) -> Result<bool, PersistenceError> {
    connection
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM replay_owners WHERE retained_run_id IS NULL)",
            [],
            |row| row.get(0),
        )
        .map_err(|error| PersistenceError::database_at(connection, error))
}

#[derive(PartialEq, Eq, Debug)]
pub(super) enum ReplayBinding {
    Missing,
    Detached,
    Retained(String),
}

pub(super) fn owner_binding(
    connection: &Connection,
    id: RunId,
) -> Result<ReplayBinding, PersistenceError> {
    let binding = connection
        .prepare_cached("SELECT retained_run_id FROM replay_owners WHERE id=?1")
        .and_then(|mut statement| statement.query_row([id.to_string()], |row| row.get(0)))
        .optional()
        .map_err(|error| PersistenceError::database_at(connection, error))?;
    Ok(match binding {
        None => ReplayBinding::Missing,
        Some(None) => ReplayBinding::Detached,
        Some(Some(run)) => ReplayBinding::Retained(run),
    })
}

pub(super) fn validate_owner_schema(connection: &Connection) -> Result<(), PersistenceError> {
    for (table, parent, column, action) in [
        ("replay_owners", "runs", "retained_run_id", "SET NULL"),
        ("replay_chunks", "replay_owners", "run_id", "RESTRICT"),
    ] {
        let mut query = connection
            .prepare("SELECT [table], [from], [to], on_delete FROM pragma_foreign_key_list(?1)")
            .map_err(|error| PersistenceError::database_at(connection, error))?;
        let links = query
            .query_map([table], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                ))
            })
            .and_then(Iterator::collect::<Result<Vec<_>, _>>)
            .map_err(|error| PersistenceError::database_at(connection, error))?;
        if links
            != [(
                parent.to_owned(),
                column.to_owned(),
                "id".to_owned(),
                action.to_owned(),
            )]
        {
            return Err(PersistenceError::Corrupt(format!(
                "invalid physical replay foreign key on {table}"
            )));
        }
    }
    Ok(())
}

pub(super) fn validate_owner_bindings(connection: &Connection) -> Result<(), PersistenceError> {
    let inconsistent: bool = connection
        .query_row(
            "SELECT EXISTS(
                SELECT 1 FROM runs LEFT JOIN replay_owners AS owner ON owner.id=runs.id
                WHERE owner.retained_run_id IS NOT runs.id
             ) OR EXISTS(
                SELECT 1 FROM replay_owners AS owner
                LEFT JOIN runs ON runs.id=owner.retained_run_id
                WHERE owner.retained_run_id IS NOT NULL
                  AND (runs.id IS NULL OR owner.retained_run_id!=owner.id)
             )",
            [],
            |row| row.get(0),
        )
        .map_err(|error| PersistenceError::database_at(connection, error))?;
    if inconsistent {
        return Err(PersistenceError::Corrupt(
            "Run and replay owner bindings disagree".to_owned(),
        ));
    }
    let mut query = connection
        .prepare("SELECT id FROM replay_owners WHERE retained_run_id IS NULL")
        .map_err(|error| PersistenceError::database_at(connection, error))?;
    let mut rows = query
        .query([])
        .map_err(|error| PersistenceError::database_at(connection, error))?;
    while let Some(row) = rows
        .next()
        .map_err(|error| PersistenceError::database_at(connection, error))?
    {
        let id: String = row
            .get(0)
            .map_err(|error| PersistenceError::database_at(connection, error))?;
        if !id.parse::<RunId>().is_ok_and(|run| run.to_string() == id) {
            return Err(PersistenceError::Corrupt(
                "detached replay owner ID is not a canonical Run ID".to_owned(),
            ));
        }
    }
    Ok(())
}

pub(super) fn validate_extent_owners(connection: &Connection) -> Result<(), PersistenceError> {
    // Deduplicate on the existing Run/cursor index before probing the owner
    // table. Materialization keeps owner lookup out of the extent-sized scan.
    let invalid: bool = connection
        .query_row(
            "WITH extent_owners AS MATERIALIZED (
                SELECT DISTINCT run_id COLLATE BINARY AS id FROM replay_chunks
             )
             SELECT EXISTS(
                SELECT 1 FROM extent_owners AS extent
                WHERE (SELECT count(*) FROM replay_owners AS owner
                       WHERE owner.id COLLATE BINARY = extent.id) != 1
             )",
            [],
            |row| row.get(0),
        )
        .map_err(|error| PersistenceError::database_at(connection, error))?;
    if invalid {
        return Err(PersistenceError::Corrupt(
            "replay extent has no physical owner".to_owned(),
        ));
    }
    Ok(())
}

impl StateStore {
    pub(super) fn detached_replay_deadline(&self, now: Instant) -> Option<Instant> {
        self.detached_replay_due.map(|deadline| {
            // The reader can finish after the actor decided what to run this
            // turn. Use the current audit state and leave a wake in either case.
            if self.upgrade_audit.active() {
                now + STORAGE_RETRY_INTERVAL
            } else {
                deadline
            }
        })
    }

    // The leading owner index and per-Run extent index each seek only this
    // turn's bounded prefix. Empty and short owners share one commit.
    fn detached_batch(&self, mut rows: i64) -> Result<Vec<DetachedOwner>, PersistenceError> {
        let db = &self.connection;
        let mut owners = db
            .prepare_cached(
                "SELECT id FROM replay_owners WHERE retained_run_id IS NULL ORDER BY id LIMIT ?1",
            )
            .map_err(|error| PersistenceError::database_at(db, error))?;
        let owners = owners
            .query_map([rows], |row| row.get::<_, String>(0))
            .map_err(|error| PersistenceError::database_at(db, error))?;
        let mut entries = db
            .prepare_cached(
                "SELECT ordinal FROM replay_chunks WHERE run_id=?1 ORDER BY start_byte LIMIT ?2",
            )
            .map_err(|error| PersistenceError::database_at(db, error))?;
        let mut batch = Vec::new();
        for id in owners {
            if rows == 0 {
                break;
            }
            let id = id.map_err(|error| PersistenceError::database_at(db, error))?;
            let extents = entries
                .query_map(params![id, rows], |row| row.get::<_, i64>(0))
                .and_then(Iterator::collect::<Result<Vec<_>, _>>)
                .map_err(|error| PersistenceError::database_at(db, error))?;
            rows -= i64::try_from(extents.len().max(1)).expect("selected rows fit SQLite");
            batch.push(DetachedOwner { id, extents });
        }
        Ok(batch)
    }

    /// A single page-proved commit, or a deferral with the original rows intact.
    /// An opportunistic checkpoint never waits for an external WAL reader.
    pub(super) fn reclaim_detached_replay(&mut self) -> Result<bool, PersistenceError> {
        self.validate_recovery_identity()?;
        let window = self.admission_limits.resources.wal_checkpoint_bytes;
        let mut rows = i64::try_from(window / WAL_FRAME_BYTES)
            .expect("WAL frame funding fits SQLite")
            .max(1);
        let mut baseline = None;
        loop {
            let batch = self.detached_batch(rows)?;
            let Some(first) = batch.first() else {
                self.detached_replay_due = None;
                return Ok(false);
            };
            let sampled_baseline = if let Some(original) = baseline {
                original
            } else {
                if file_len(&self.wal_path)? >= window && !self.checkpoint_wal_once()? {
                    return Err(PersistenceError::WalCheckpointBusy {
                        attempts: 1,
                        detail: "detached replay needs a writable WAL window".to_owned(),
                    });
                }
                let sampled = file_len(&self.wal_path)?;
                baseline = Some(sampled);
                sampled
            };
            let id: RunId = first.id.parse().map_err(|_| {
                PersistenceError::Corrupt(
                    "detached replay owner has an invalid Run identity".to_owned(),
                )
            })?;
            let witness = first
                .extents
                .first()
                .copied()
                .map_or(MaintenanceWitness::Run(id), MaintenanceWitness::ReplayChunk);
            if self.commit_maintenance_batch_at_baseline(
                sampled_baseline,
                witness,
                false,
                |connection| apply_detached_batch(connection, &batch).map(|()| true),
            )? {
                return Ok(true);
            }
            if rows == 1 {
                return Ok(false);
            }
            rows = (rows / 2).max(1);
        }
    }
}

struct DetachedOwner {
    id: String,
    extents: Vec<i64>,
}

fn apply_detached_batch(
    connection: &Connection,
    batch: &[DetachedOwner],
) -> Result<(), PersistenceError> {
    let mut remove_extent = connection
        .prepare_cached("DELETE FROM replay_chunks WHERE ordinal=?1 AND run_id=?2")
        .map_err(|error| PersistenceError::database_at(connection, error))?;
    let mut detached = connection
        .prepare_cached("SELECT retained_run_id IS NULL FROM replay_owners WHERE id=?1")
        .map_err(|error| PersistenceError::database_at(connection, error))?;
    let mut remove_empty_owner = connection
        .prepare_cached(
            "DELETE FROM replay_owners WHERE id=?1 AND retained_run_id IS NULL
         AND NOT EXISTS(SELECT 1 FROM replay_chunks WHERE run_id=?1)",
        )
        .map_err(|error| PersistenceError::database_at(connection, error))?;
    for owner in batch {
        // The caller already owns BEGIN IMMEDIATE. This binding cannot change
        // between extents of the same batch.
        let is_detached = detached
            .query_row([&owner.id], |row| row.get::<_, bool>(0))
            .optional()
            .map_err(|error| PersistenceError::database_at(connection, error))?;
        if is_detached != Some(true) {
            return Err(PersistenceError::Mutation(
                "detached replay owner changed".to_owned(),
            ));
        }
        for ordinal in &owner.extents {
            let changed = remove_extent
                .execute(params![ordinal, owner.id])
                .map_err(|error| PersistenceError::database_at(connection, error))?;
            if changed != 1 {
                return Err(PersistenceError::Mutation(
                    "detached replay extent owner changed".to_owned(),
                ));
            }
        }
        let retired = remove_empty_owner
            .execute([&owner.id])
            .map_err(|error| PersistenceError::database_at(connection, error))?;
        if owner.extents.is_empty() && retired != 1 {
            return Err(PersistenceError::Mutation(
                "empty detached replay owner changed".to_owned(),
            ));
        }
    }
    Ok(())
}
