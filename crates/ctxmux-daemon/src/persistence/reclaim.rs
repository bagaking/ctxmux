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
    let slot_shape: (String, i64, i64) = connection
        .query_row(
            "SELECT type, pk, hidden FROM pragma_table_xinfo('replay_owners') WHERE name='owner_slot'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .map_err(|error| PersistenceError::database_at(connection, error))?;
    if slot_shape != ("INTEGER".to_owned(), 1, 0) {
        return Err(PersistenceError::Corrupt(
            "replay owner slot must be its integer primary key".to_owned(),
        ));
    }
    let links = connection
        .prepare(
            "SELECT [table],[from],[to],on_delete FROM pragma_foreign_key_list('replay_owners')",
        )
        .and_then(|mut query| {
            query
                .query_map([], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, String>(3)?,
                    ))
                })?
                .collect::<Result<Vec<_>, _>>()
        })
        .map_err(|error| PersistenceError::database_at(connection, error))?;
    if links
        != [(
            "runs".to_owned(),
            "retained_run_id".to_owned(),
            "id".to_owned(),
            "SET NULL".to_owned(),
        )]
    {
        return Err(PersistenceError::Corrupt(
            "invalid physical replay owner foreign key".to_owned(),
        ));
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
             ) OR EXISTS(SELECT 1 FROM replay_owners WHERE owner_slot <= 0)",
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

impl StateStore {
    pub(super) fn detached_replay_deadline(&self, now: Instant) -> Option<Instant> {
        self.detached_replay_due.map(|deadline| {
            if self.upgrade_audit.active() {
                now + STORAGE_RETRY_INTERVAL
            } else {
                deadline
            }
        })
    }

    // Remove a detached binding only after its last group reference is gone.
    // When bytes remain, the usual bounded raw compactor owns their release.
    pub(super) fn reclaim_detached_replay(&mut self) -> Result<bool, PersistenceError> {
        self.validate_recovery_identity()?;
        let window = self.admission_limits.resources.wal_checkpoint_bytes;
        let row_limit = i64::try_from(window / WAL_FRAME_BYTES)
            .expect("WAL frame funding fits")
            .max(1);
        let detached = {
            let mut statement = self
                .connection
                .prepare_cached(
                    "SELECT id,owner_slot FROM replay_owners
                 WHERE retained_run_id IS NULL ORDER BY id LIMIT ?1",
                )
                .map_err(|error| PersistenceError::database_at(&self.connection, error))?;
            statement
                .query_map([row_limit], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
                })
                .and_then(Iterator::collect::<Result<Vec<_>, _>>)
                .map_err(|error| PersistenceError::database_at(&self.connection, error))?
        };
        if detached.is_empty() {
            self.detached_replay_due = None;
            return Ok(false);
        }
        let mut ready = Vec::new();
        for (id, slot) in detached {
            let slot = super::nonnegative_u64(slot, "detached replay owner slot")?;
            if !self.packed.has_reference(slot) {
                let id: RunId = id.parse().map_err(|_| {
                    PersistenceError::Corrupt("invalid detached Run identity".to_owned())
                })?;
                ready.push((id, slot));
            }
        }
        if ready.is_empty() {
            return Ok(false);
        }
        if file_len(&self.wal_path)? >= window && !self.checkpoint_wal_once()? {
            return Err(PersistenceError::WalCheckpointBusy {
                attempts: 1,
                detail: "detached replay needs a writable WAL window".to_owned(),
            });
        }
        let baseline = file_len(&self.wal_path)?;
        loop {
            let witness = MaintenanceWitness::Runs(ready.iter().map(|(id, _)| *id).collect());
            if self.commit_maintenance_batch_at_baseline(
                baseline,
                witness,
                false,
                |connection| {
                    let mut delete = connection.prepare_cached(
                        "DELETE FROM replay_owners WHERE owner_slot=?1 AND id=?2 AND retained_run_id IS NULL"
                    ).map_err(|error| PersistenceError::database_at(connection, error))?;
                    for (id,slot) in &ready {
                        let affected = delete.execute(params![i64::try_from(*slot).expect("SQLite slot"),id.to_string()])
                            .map_err(|error| PersistenceError::database_at(connection,error))?;
                        if affected != 1 {
                            return Err(PersistenceError::Mutation(format!(
                                "detached replay owner {id} changed"
                            )));
                        }
                    }
                    Ok(true)
                },
            )? {
                return Ok(true);
            }
            if ready.len() == 1 {
                return Ok(false);
            }
            ready.truncate(ready.len() / 2);
        }
    }
}
