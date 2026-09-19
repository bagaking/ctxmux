//! Durable replay coordinates. One independently decodable row per Raw sync.

use std::{collections::HashMap, fs::File, os::unix::fs::FileExt, path::Path};

use rusqlite::{Connection, OptionalExtension, params};

use super::{PersistenceError, nonnegative_u64, replay_coordinates};

// The Raw file layout uses a 4 KiB boundary, independent of SQLite and
// the filesystem that later reopens the generation. Filesystems with this
// allocation unit avoid rewriting the previous group's partially used block.
pub(super) const ALLOCATION_UNIT: u64 = 4 * 1024;

pub(super) fn aligned_payload_start(end: u64, bytes: u64) -> u64 {
    let partial = end % ALLOCATION_UNIT;
    let blocks = bytes.div_ceil(ALLOCATION_UNIT);
    if bytes != 0 && (partial + bytes).div_ceil(ALLOCATION_UNIT) > blocks {
        end + ALLOCATION_UNIT - partial
    } else {
        end
    }
}

pub(super) fn max_reserved_bytes(bytes: u64) -> u64 {
    // An alignment gap is always shorter than the original payload and one
    // allocation unit. Reserve this only for a nonempty incoming write.
    bytes + bytes.saturating_sub(1).min(ALLOCATION_UNIT - 1)
}

pub(super) const SCHEMA: &str = "CREATE TABLE replay_groups (
    ordinal INTEGER PRIMARY KEY CHECK (ordinal > 0),
    data_file TEXT NOT NULL,
    physical_end INTEGER NOT NULL CHECK (physical_end > 0),
    coordinates BLOB NOT NULL CHECK (length(coordinates) > 0)
);";

#[derive(Debug, Eq, PartialEq)]
pub(super) struct Group {
    pub(super) ordinal: i64,
    pub(super) generation: String,
    pub(super) physical_end: u64,
    pub(super) coordinates: Vec<u8>,
}

impl Group {
    fn from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<(i64, String, i64, Vec<u8>)> {
        Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
    }

    fn from_sql(
        (ordinal, generation, end, coordinates): (i64, String, i64, Vec<u8>),
    ) -> Result<Self, PersistenceError> {
        if ordinal <= 0 || end <= 0 || coordinates.is_empty() {
            return Err(PersistenceError::Corrupt(
                "invalid replay group row".to_owned(),
            ));
        }
        Ok(Self {
            ordinal,
            generation,
            physical_end: nonnegative_u64(end, "replay group end")?,
            coordinates,
        })
    }

    pub(super) fn payload_bytes(&self) -> Result<u64, PersistenceError> {
        let (start, _) = replay_coordinates::split_start(&self.coordinates).map_err(|error| {
            PersistenceError::Corrupt(format!("invalid replay group start: {error:?}"))
        })?;
        self.physical_end.checked_sub(start).ok_or_else(|| {
            PersistenceError::Corrupt("replay group has an invalid physical range".to_owned())
        })
    }

    fn sql_end(&self) -> Result<i64, PersistenceError> {
        i64::try_from(self.physical_end)
            .map_err(|_| PersistenceError::Mutation("replay group end exceeds SQLite".to_owned()))
    }
}

pub(super) fn next_ordinal(connection: &Connection) -> Result<i64, PersistenceError> {
    let last: i64 = connection
        .prepare_cached("SELECT coalesce(max(ordinal), 0) FROM replay_groups")
        .and_then(|mut statement| statement.query_row([], |row| row.get(0)))
        .map_err(|error| PersistenceError::database_at(connection, error))?;
    last.checked_add(1)
        .ok_or_else(|| PersistenceError::Mutation("replay group ordinals exhausted".to_owned()))
}

pub(super) fn insert(connection: &Connection, group: &Group) -> Result<(), PersistenceError> {
    let end = group.sql_end()?;
    connection
        .prepare_cached(
            "INSERT INTO replay_groups (ordinal, data_file, physical_end, coordinates)
             VALUES (?1, ?2, ?3, ?4)",
        )
        .and_then(|mut statement| {
            statement.execute(params![
                group.ordinal,
                group.generation,
                end,
                group.coordinates
            ])
        })
        .map(|_| ())
        .map_err(|error| PersistenceError::database_at(connection, error))
}

pub(super) fn read_exact(
    connection: &Connection,
    ordinal: i64,
) -> Result<Option<Group>, PersistenceError> {
    connection
        .prepare_cached(
            "SELECT ordinal, data_file, physical_end, coordinates FROM replay_groups WHERE ordinal=?1",
        )
        .and_then(|mut statement| statement.query_row([ordinal], Group::from_row))
        .optional()
        .map_err(|error| PersistenceError::database_at(connection, error))?
        .map(Group::from_sql)
        .transpose()
}

pub(super) fn next_group(
    connection: &Connection,
    after: i64,
) -> Result<Option<Group>, PersistenceError> {
    connection
        .prepare_cached(
            "SELECT ordinal,data_file,physical_end,coordinates FROM replay_groups
         WHERE ordinal>?1 ORDER BY ordinal LIMIT 1",
        )
        .and_then(|mut query| query.query_row([after], Group::from_row))
        .optional()
        .map_err(|error| PersistenceError::database_at(connection, error))?
        .map(Group::from_sql)
        .transpose()
}

pub(super) fn next_source(
    connection: &Connection,
    file: &str,
    after: i64,
) -> Result<Option<Group>, PersistenceError> {
    connection
        .prepare_cached(
            "SELECT ordinal,data_file,physical_end,coordinates FROM replay_groups
         WHERE ordinal>?1 AND data_file=?2 ORDER BY ordinal LIMIT 1",
        )
        .and_then(|mut query| query.query_row(params![after, file], Group::from_row))
        .optional()
        .map_err(|error| PersistenceError::database_at(connection, error))?
        .map(Group::from_sql)
        .transpose()
}

/// Move the same logical group, or retire it after its last referenced byte
/// was withdrawn. The original ordinal preserves oldest-first reclamation.
pub(super) fn replace(
    connection: &Connection,
    old: &Group,
    new: Option<&Group>,
) -> Result<(), PersistenceError> {
    let old_end = old.sql_end()?;
    let affected = match new {
        Some(new) => {
            if old.ordinal != new.ordinal {
                return Err(PersistenceError::Mutation(
                    "cannot reorder a replay group".to_owned(),
                ));
            }
            let new_end = new.sql_end()?;
            connection
                .prepare_cached(
                    "UPDATE replay_groups SET data_file=?5, physical_end=?6, coordinates=?7
                     WHERE ordinal=?1 AND data_file=?2 AND physical_end=?3 AND coordinates=?4",
                )
                .and_then(|mut statement| {
                    statement.execute(params![
                        old.ordinal,
                        old.generation,
                        old_end,
                        old.coordinates,
                        new.generation,
                        new_end,
                        new.coordinates,
                    ])
                })
        }
        None => connection
            .prepare_cached(
                "DELETE FROM replay_groups WHERE ordinal=?1 AND data_file=?2
                 AND physical_end=?3 AND coordinates=?4",
            )
            .and_then(|mut statement| {
                statement.execute(params![
                    old.ordinal,
                    old.generation,
                    old_end,
                    old.coordinates
                ])
            }),
    }
    .map_err(|error| PersistenceError::database_at(connection, error))?;
    if affected != 1 {
        return Err(PersistenceError::Mutation(
            "original replay group changed".to_owned(),
        ));
    }
    Ok(())
}

/// A retried compacting copy can leave its first, uncommitted write before
/// the indexed copy. Prove the entire batch against whole, contiguous groups.
/// No orphan byte ever supplies a Run's history or offsets.
fn repeated_copy(
    path: &Path,
    end: u64,
    following: &[(u64, u64)],
) -> Result<bool, PersistenceError> {
    let start = following[0].0;
    let bytes = start - end;
    if bytes > replay_coordinates::MAX_TRANSACTION_PAYLOAD_BYTES as u64 {
        return Ok(false);
    }
    let through = start + bytes;
    let mut cursor = start;
    for &(from, to) in following {
        if from != cursor || to > through {
            return Ok(false);
        }
        cursor = to;
        if cursor == through {
            break;
        }
    }
    if cursor != through {
        return Ok(false);
    }

    super::validate_state_file(path)?;
    let file = File::open(path).map_err(|error| PersistenceError::io(path, error))?;
    if file
        .metadata()
        .map_err(|error| PersistenceError::io(path, error))?
        .len()
        < through
    {
        return Ok(false);
    }
    let mut orphan = [0; 8192];
    let mut indexed = [0; 8192];
    let mut offset = 0;
    while offset < bytes {
        let len = usize::try_from((bytes - offset).min(orphan.len() as u64)).expect("bounded read");
        file.read_exact_at(&mut orphan[..len], end + offset)
            .and_then(|()| file.read_exact_at(&mut indexed[..len], start + offset))
            .map_err(|error| PersistenceError::io(path, error))?;
        if orphan[..len] != indexed[..len] {
            return Ok(false);
        }
        offset += len as u64;
    }
    Ok(true)
}

/// Visit groups in original publication order. Frozen files may have holes
/// from replacement or withdrawal. Active placement needs an exact proof.
pub(super) fn scan(
    connection: &Connection,
    replay_dir: &Path,
    active: &str,
    mut known_slot: impl FnMut(u64) -> bool,
    mut visit: impl FnMut(&Group, Vec<replay_coordinates::Position>) -> Result<(), PersistenceError>,
) -> Result<HashMap<String, u64>, PersistenceError> {
    #[cfg(test)]
    super::REPLAY_GEOMETRY_VALIDATIONS.set(super::REPLAY_GEOMETRY_VALIDATIONS.get() + 1);
    let mut query = connection
        .prepare(
            "SELECT ordinal,data_file,physical_end,coordinates FROM replay_groups ORDER BY ordinal",
        )
        .map_err(|error| PersistenceError::database_at(connection, error))?;
    let rows = query
        .query_map([], Group::from_row)
        .map_err(|error| PersistenceError::database_at(connection, error))?;
    let mut spans = HashMap::<String, Vec<(u64, u64)>>::new();
    for row in rows {
        let group = Group::from_sql(
            row.map_err(|error| PersistenceError::database_at(connection, error))?,
        )?;
        super::validate_replay_file_name(&group.generation)?;
        let positions =
            replay_coordinates::decode(&group.coordinates, group.physical_end, &mut known_slot)
                .map_err(|error| {
                    PersistenceError::Corrupt(format!(
                        "invalid replay group {}: {error:?}",
                        group.ordinal
                    ))
                })?;
        let first = positions
            .first()
            .expect("decoded group has payload")
            .physical;
        spans
            .entry(group.generation.clone())
            .or_default()
            .push((first, group.physical_end));
        visit(&group, positions)?;
    }
    // Copy appends physical bytes without changing their logical ordinal.
    // The two orders are independent after an in-place coordinate rewrite.
    spans.into_iter().map(|(generation, mut spans)| {
        spans.sort_unstable();
        let mut end = 0;
        for (index, &(start, through)) in spans.iter().enumerate() {
            let placed = start == end || start == aligned_payload_start(end, through - start);
            if start < end || (generation == active && !placed
                && !repeated_copy(&replay_dir.join(active), end, &spans[index..])?) {
                return Err(PersistenceError::Corrupt(format!(
                    "replay file {generation:?} has an invalid range at [{start}, {through}) after {end}"
                )));
            }
            end = through;
        }
        Ok((generation, end))
    }).collect()
}
