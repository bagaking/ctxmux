//! Build the retained Raw lookup from one committed `SQLite` snapshot.

use std::{
    collections::{HashMap, HashSet},
    path::Path,
    sync::Arc,
};

use rusqlite::Connection;

use super::{
    OutputChunk, PersistenceError, ReplayRangeReader, file_len, nonnegative_u64, replay_groups,
    replay_index::ReplayIndex, validate_replay_file_name, validate_state_file,
};

#[derive(Default)]
pub(super) struct PackedReplay {
    pub(super) index: ReplayIndex,
    pub(super) group_files: HashMap<i64, Arc<str>>,
    pub(super) physical_ends: HashMap<String, u64>,
    pub(super) truncated_at_zero: HashSet<u64>,
    slot_references: HashMap<u64, usize>,
}

impl PackedReplay {
    pub(super) fn has_detached_references(&self) -> bool {
        self.slot_references
            .keys()
            .any(|&slot| self.index.head_and_floor(slot).is_none())
    }

    pub(super) fn add_reference(&mut self, slot: u64) {
        *self.slot_references.entry(slot).or_default() += 1;
    }

    pub(super) fn has_reference(&self, slot: u64) -> bool {
        self.slot_references.contains_key(&slot)
    }

    pub(super) fn remove_reference(&mut self, slot: u64) -> Result<(), PersistenceError> {
        let count = self.slot_references.get_mut(&slot).ok_or_else(|| {
            PersistenceError::Corrupt(format!("missing replay reference for owner slot {slot}"))
        })?;
        *count -= 1;
        if *count == 0 {
            self.slot_references.remove(&slot);
        }
        Ok(())
    }

    pub(super) fn detach(&mut self, slot: u64) {
        self.index.remove(slot);
        self.truncated_at_zero.remove(&slot);
    }

    /// Return the exact confirmed head, retention floor, and truncation fact.
    pub(super) fn window(&self, slot: u64) -> Option<(u64, u64, bool)> {
        self.index.head_and_floor(slot).map(|(head, floor)| {
            (
                head,
                floor,
                floor != 0 || self.truncated_at_zero.contains(&slot),
            )
        })
    }

    /// Read only the requested range of this owner. Callers bound public pages
    /// before requesting bytes and handle any replay gap in the response.
    pub(super) fn read_chunks(
        &self,
        replay_dir: &Path,
        slot: u64,
        from: u64,
        through: u64,
    ) -> Result<Vec<OutputChunk>, PersistenceError> {
        let ranges = self
            .index
            .read_ranges(slot, from, through)
            .map_err(|error| {
                PersistenceError::Corrupt(format!(
                    "invalid packed replay range [{from}, {through}) for slot {slot}: {error:?}"
                ))
            })?;
        let mut reader = ReplayRangeReader::new(replay_dir);
        // Merge adjacent physical reads within the exact requested interval.
        // This also keeps successive tiny writes from becoming one syscall each.
        let mut ranges = ranges.peekable();
        while let Some(mut range) = ranges.next() {
            while let Some(next) = ranges.next_if(|next| {
                next.ordinal == range.ordinal
                    && next.physical == range.physical + range.bytes
                    && next.start == range.start + range.bytes
            }) {
                range.bytes += next.bytes;
            }
            let file = self.group_files.get(&range.ordinal).ok_or_else(|| {
                PersistenceError::Corrupt(format!("replay group {} has no file", range.ordinal))
            })?;
            reader.append(file, range.physical, range.start, range.start + range.bytes)?;
        }
        Ok(reader.chunks)
    }
}

/// Read-only startup proof. The caller owns the `SQLite` snapshot and decides
/// when to publish the view or repair trailing and unreferenced Raw files.
#[cfg(test)]
pub(super) fn recover(
    connection: &Connection,
    replay_dir: &Path,
    active: &str,
) -> Result<PackedReplay, PersistenceError> {
    recover_checked(connection, replay_dir, active, || Ok(()))
}

pub(super) fn recover_checked(
    connection: &Connection,
    replay_dir: &Path,
    active: &str,
    mut check: impl FnMut() -> Result<(), PersistenceError>,
) -> Result<PackedReplay, PersistenceError> {
    check()?;
    validate_replay_file_name(active)?;

    let mut replay = PackedReplay::default();
    let known_slots = load_owners(connection, &mut replay)?;
    let mut file_names = HashMap::<String, Arc<str>>::new();
    replay.physical_ends = replay_groups::scan(
        connection,
        replay_dir,
        active,
        |slot| known_slots.contains(&slot),
        |group, positions| {
            check()?;
            let name = if let Some(name) = file_names.get(&group.generation) {
                Arc::clone(name)
            } else {
                let name = Arc::<str>::from(group.generation.as_str());
                file_names.insert(group.generation.clone(), Arc::clone(&name));
                name
            };
            replay.group_files.insert(group.ordinal, name);
            for position in positions {
                let slot = position.logical.slot;
                replay.add_reference(slot);
                // Detached slots still own their physical bytes until the
                // last referring group is retired. They have no public view.
                if replay.index.head_and_floor(slot).is_none() {
                    continue;
                }
                replay
                    .index
                    .restore(group.ordinal, position)
                    .map_err(|error| {
                        PersistenceError::Corrupt(format!(
                            "replay group {} cannot restore slot {slot}: {error:?}",
                            group.ordinal
                        ))
                    })?;
            }
            Ok(())
        },
    )?;
    replay.physical_ends.entry(active.to_owned()).or_default();
    for (generation, &end) in &replay.physical_ends {
        check()?;
        let path = replay_dir.join(generation);
        validate_state_file(&path)?;
        if file_len(&path)? < end {
            return Err(PersistenceError::Corrupt(format!(
                "replay file {generation:?} is shorter than its committed coordinates"
            )));
        }
    }
    Ok(replay)
}

fn load_owners(
    connection: &Connection,
    replay: &mut PackedReplay,
) -> Result<HashSet<u64>, PersistenceError> {
    let mut statement = connection
        .prepare(
            "SELECT owner.owner_slot, owner.retained_run_id, run.id,
                    run.durable_first_available_byte, run.replay_truncated
             FROM replay_owners AS owner LEFT JOIN runs AS run ON run.id=owner.id",
        )
        .map_err(|error| PersistenceError::database_at(connection, error))?;
    let rows = statement
        .query_map([], |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, Option<String>>(1)?,
                row.get::<_, Option<String>>(2)?,
                row.get::<_, Option<i64>>(3)?,
                row.get::<_, Option<bool>>(4)?,
            ))
        })
        .map_err(|error| PersistenceError::database_at(connection, error))?;
    let mut known_slots = HashSet::new();
    let mut retained = 0_i64;
    for row in rows {
        let (slot, binding, run, floor, truncated) =
            row.map_err(|error| PersistenceError::database_at(connection, error))?;
        let slot = nonnegative_u64(slot, "replay owner slot")?;
        if slot == 0 || !known_slots.insert(slot) || binding != run {
            return Err(PersistenceError::Corrupt(format!(
                "invalid replay owner binding at slot {slot}"
            )));
        }
        if run.is_none() {
            continue;
        }
        let (Some(floor), Some(truncated)) = (floor, truncated) else {
            return Err(PersistenceError::Corrupt(format!(
                "retained replay owner slot {slot} has no replay window"
            )));
        };
        let floor = nonnegative_u64(floor, "retained replay floor")?;
        if floor != 0 && !truncated {
            return Err(PersistenceError::Corrupt(format!(
                "replay window for slot {slot} has an unmarked retired prefix"
            )));
        }
        replay.index.admit(slot, floor).map_err(|error| {
            PersistenceError::Corrupt(format!("invalid retained replay slot {slot}: {error:?}"))
        })?;
        if floor == 0 && truncated {
            replay.truncated_at_zero.insert(slot);
        }
        retained += 1;
    }
    let runs: i64 = connection
        .query_row("SELECT count(*) FROM runs", [], |row| row.get(0))
        .map_err(|error| PersistenceError::database_at(connection, error))?;
    if retained != runs {
        return Err(PersistenceError::Corrupt(
            "not every Run has a retained replay owner".to_owned(),
        ));
    }
    Ok(known_slots)
}

#[cfg(test)]
mod tests {
    use std::{fs::OpenOptions, io::Write as _, os::unix::fs::OpenOptionsExt as _};

    use super::*;
    use crate::persistence::replay_coordinates::{Extent, encode};

    fn create_store(connection: &Connection) {
        connection
            .execute_batch(
                "PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON;
             CREATE TABLE runs (
                id TEXT PRIMARY KEY NOT NULL,
                durable_first_available_byte INTEGER NOT NULL,
                replay_truncated INTEGER NOT NULL
             );
             CREATE TABLE replay_owners (
                owner_slot INTEGER PRIMARY KEY,
                id TEXT NOT NULL UNIQUE,
                retained_run_id TEXT REFERENCES runs(id) ON DELETE SET NULL
             );
             INSERT INTO runs VALUES ('retained',2,1), ('withdrawn',0,0), ('empty',12,1), ('truncated-zero',0,1);
             INSERT INTO replay_owners VALUES
                (1,'retained','retained'), (2,'withdrawn','withdrawn'), (3,'empty','empty'),
                (4,'truncated-zero','truncated-zero');",
            )
            .unwrap();
        connection.execute_batch(replay_groups::SCHEMA).unwrap();
    }

    fn raw(directory: &Path, file: &str, bytes: &[u8]) {
        let mut output = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(directory.join(file))
            .unwrap();
        output.write_all(bytes).unwrap();
        output.sync_data().unwrap();
    }

    fn extent(slot: u64, start: u64, bytes: u64) -> Extent {
        Extent { slot, start, bytes }
    }

    fn group(
        connection: &Connection,
        ordinal: i64,
        generation: &str,
        physical: u64,
        extents: &[Extent],
    ) {
        replay_groups::insert(
            connection,
            &replay_groups::Group {
                ordinal,
                generation: generation.to_owned(),
                physical_end: physical + extents.iter().map(|extent| extent.bytes).sum::<u64>(),
                coordinates: encode(physical, extents.iter().copied()).unwrap(),
            },
        )
        .unwrap();
    }

    #[test]
    fn recovers_a_clipped_window_across_two_files_and_keeps_detached_ownership() {
        let root = tempfile::tempdir().unwrap();
        let db = root.path().join("state.sqlite");
        let mut connection = Connection::open(&db).unwrap();
        create_store(&connection);
        raw(root.path(), "old.bin", b"!!a\0bc\xffD");
        raw(root.path(), "active.bin", b"defg-uncommitted");
        let tx = connection.transaction().unwrap();
        group(&tx, 1, "old.bin", 2, &[extent(1, 0, 4), extent(2, 0, 2)]);
        group(&tx, 2, "active.bin", 0, &[extent(1, 4, 4)]);
        tx.commit().unwrap();
        connection
            .execute("DELETE FROM runs WHERE id='withdrawn'", [])
            .unwrap();
        drop(connection);

        let connection = Connection::open(&db).unwrap();
        let recovered = recover(&connection, root.path(), "active.bin").unwrap();
        assert_eq!(recovered.window(1), Some((8, 2, true)));
        assert_eq!(recovered.window(2), None);
        assert_eq!(recovered.window(3), Some((12, 12, true)));
        assert_eq!(recovered.window(4), Some((0, 0, true)));
        assert_eq!(recovered.physical_ends["old.bin"], 8);
        assert_eq!(recovered.physical_ends["active.bin"], 4);
        assert_eq!(
            std::fs::read(root.path().join("active.bin")).unwrap(),
            b"defg-uncommitted"
        );
        let chunks = recovered.read_chunks(root.path(), 1, 2, 7).unwrap();
        assert_eq!(chunks.len(), 1);
        assert_eq!((chunks[0].start_byte, chunks[0].end_byte), (2, 7));
        assert_eq!(chunks[0].data, b"bcdef");
        assert!(recovered.read_chunks(root.path(), 1, 1, 7).is_err());
        assert!(
            recovered
                .read_chunks(root.path(), 3, 12, 12)
                .unwrap()
                .is_empty()
        );

        connection
            .execute("DELETE FROM replay_owners WHERE owner_slot=2", [])
            .unwrap();
        assert!(matches!(
            recover(&connection, root.path(), "active.bin"),
            Err(PersistenceError::Corrupt(message)) if message.contains("UnknownSlot(2)")
        ));
    }

    #[test]
    fn replay_commit_boundary_requires_complete_adjacent_identical_groups() {
        let root = tempfile::tempdir().unwrap();
        let connection = Connection::open_in_memory().unwrap();
        create_store(&connection);
        let file = "active.bin";
        let path = root.path().join(file);
        let len = 16_385;
        let mut bytes = vec![b'x'; 2 + 2 * len];
        let start = 2 + len as u64;
        raw(root.path(), file, &bytes);
        group(&connection, 1, file, 0, &[extent(1, 2, 2)]);
        group(&connection, 2, file, start, &[extent(1, 4, len as u64)]);
        let confirmed = recover(&connection, root.path(), file).unwrap();
        assert_eq!(confirmed.window(1), Some((4 + len as u64, 2, true)));
        assert_eq!(confirmed.physical_ends[file], bytes.len() as u64);

        // A mismatch beyond the first comparison buffer must be detected.
        bytes[1 + len] = b'y';
        std::fs::write(&path, &bytes).unwrap();
        assert!(matches!(
            recover(&connection, root.path(), file),
            Err(PersistenceError::Corrupt(_))
        ));
        assert_eq!(std::fs::read(&path).unwrap(), bytes);
        bytes[1 + len] = b'x';
        std::fs::write(&path, &bytes).unwrap();
        // Identical payload alone does not prove placement. Neither a partial
        // duplicate nor overlapping coordinates may be used.
        for invalid in [start - 1, 1] {
            let old = replay_groups::read_exact(&connection, 2).unwrap().unwrap();
            replay_groups::replace(&connection, &old, None).unwrap();
            group(&connection, 2, file, invalid, &[extent(1, 4, len as u64)]);
            assert!(matches!(
                recover(&connection, root.path(), file),
                Err(PersistenceError::Corrupt(_))
            ));
        }
    }

    #[test]
    fn rejects_internal_holes_unknown_slots_and_short_referenced_files() {
        let root = tempfile::tempdir().unwrap();
        let connection = Connection::open_in_memory().unwrap();
        create_store(&connection);
        raw(root.path(), "active.bin", b"abcd");
        group(&connection, 1, "active.bin", 0, &[extent(1, 2, 2)]);
        group(&connection, 2, "active.bin", 2, &[extent(1, 5, 2)]);
        assert!(matches!(
            recover(&connection, root.path(), "active.bin"),
            Err(PersistenceError::Corrupt(message)) if message.contains("Discontinuous")
        ));

        let old = replay_groups::read_exact(&connection, 2).unwrap().unwrap();
        replay_groups::replace(&connection, &old, None).unwrap();
        group(&connection, 2, "active.bin", 2, &[extent(99, 0, 2)]);
        assert!(matches!(
            recover(&connection, root.path(), "active.bin"),
            Err(PersistenceError::Corrupt(message)) if message.contains("UnknownSlot(99)")
        ));

        let old = replay_groups::read_exact(&connection, 2).unwrap().unwrap();
        replay_groups::replace(&connection, &old, None).unwrap();
        group(&connection, 2, "active.bin", 2, &[extent(1, 4, 3)]);
        assert!(matches!(
            recover(&connection, root.path(), "active.bin"),
            Err(PersistenceError::Corrupt(message)) if message.contains("shorter")
        ));
    }

    #[test]
    fn rejects_a_missing_or_detached_binding_for_an_admitted_run() {
        let root = tempfile::tempdir().unwrap();
        let connection = Connection::open_in_memory().unwrap();
        create_store(&connection);
        raw(root.path(), "active.bin", b"");
        connection
            .execute(
                "UPDATE replay_owners SET retained_run_id=NULL WHERE owner_slot=1",
                [],
            )
            .unwrap();
        assert!(matches!(
            recover(&connection, root.path(), "active.bin"),
            Err(PersistenceError::Corrupt(message)) if message.contains("invalid replay owner binding")
        ));

        connection
            .execute("DELETE FROM replay_owners WHERE owner_slot=1", [])
            .unwrap();
        assert!(matches!(
            recover(&connection, root.path(), "active.bin"),
            Err(PersistenceError::Corrupt(message)) if message.contains("not every Run")
        ));
    }
}
