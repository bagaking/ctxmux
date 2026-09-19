//! Staged replay write and post-commit projection for the persistence actor.

use std::sync::Arc;

use rusqlite::{Connection, params};

use super::{
    PersistenceError, ReplayFileWriter, RunId,
    packed_replay::PackedReplay,
    replay_append::RunAppend,
    replay_coordinates::{Extent, Position, encode},
    replay_groups::{self, Group},
};

pub(super) struct ReplayCommit {
    group: Option<Group>,
    positions: Vec<Position>,
    windows: Vec<WindowChange>,
}

struct WindowChange {
    id: RunId,
    slot: u64,
    source_gap: Option<u64>,
    floor: u64,
    truncated: bool,
}

impl ReplayCommit {
    pub(super) fn prepare(
        ordinal: i64,
        writer: &ReplayFileWriter,
        runs: &[RunAppend<'_>],
    ) -> Result<Self, PersistenceError> {
        let mut next = writer.next_offset;
        let mut positions = Vec::new();
        let mut windows = Vec::new();
        for run in runs {
            if run.retirement_changed() {
                windows.push(WindowChange {
                    id: run.id,
                    slot: run.slot,
                    source_gap: run.source_gap,
                    floor: run.floor,
                    truncated: run.truncated,
                });
            }
            for slice in &run.slices {
                let bytes = slice.data.len() as u64;
                positions.push(Position {
                    logical: Extent {
                        slot: run.slot,
                        start: slice.start,
                        bytes,
                    },
                    physical: next,
                });
                next = next.checked_add(bytes).ok_or_else(|| {
                    PersistenceError::Mutation("replay file length overflows".to_owned())
                })?;
            }
        }
        let group = if positions.is_empty() {
            None
        } else {
            let start =
                replay_groups::aligned_payload_start(writer.next_offset, next - writer.next_offset);
            let padding = start - writer.next_offset;
            next = next.checked_add(padding).ok_or_else(|| {
                PersistenceError::Mutation("aligned replay file length overflows".to_owned())
            })?;
            for position in &mut positions {
                position.physical += padding;
            }
            let coordinates = encode(start, positions.iter().map(|position| position.logical))
                .map_err(|error| {
                    PersistenceError::Mutation(format!("cannot encode replay group: {error:?}"))
                })?;
            Some(Group {
                ordinal,
                generation: writer.file_name.clone(),
                physical_end: next,
                coordinates,
            })
        };
        Ok(Self {
            group,
            positions,
            windows,
        })
    }

    pub(super) fn include_retired(&mut self, floors: Vec<super::ReplayFloor>) {
        self.windows
            .extend(floors.into_iter().map(|retired| WindowChange {
                id: retired.id,
                slot: retired.slot,
                source_gap: None,
                floor: retired.through,
                truncated: true,
            }));
    }

    pub(super) fn changed_runs(&self) -> impl Iterator<Item = RunId> + '_ {
        self.windows.iter().map(|window| window.id)
    }

    pub(super) fn group_ordinal(&self) -> Option<i64> {
        self.group.as_ref().map(|group| group.ordinal)
    }

    pub(super) fn apply(
        &self,
        transaction: &Connection,
        writer: &mut ReplayFileWriter,
        runs: &[RunAppend<'_>],
    ) -> Result<(), PersistenceError> {
        if let Some(group) = &self.group {
            let start = self.positions[0].physical;
            let bytes = usize::try_from(group.physical_end - start)
                .expect("a replay commit fits its existing payload bound");
            let mut payload = Vec::with_capacity(bytes);
            for run in runs {
                for slice in &run.slices {
                    payload.extend_from_slice(slice.data);
                }
            }
            writer.append_at(start, &payload)?;
            if writer.next_offset != group.physical_end {
                return Err(PersistenceError::Mutation(
                    "staged replay length changed".to_owned(),
                ));
            }
            replay_groups::insert(transaction, group)?;
        }
        if !self.windows.is_empty() {
            let mut update = transaction.prepare_cached(
                "UPDATE runs SET durable_first_available_byte=?2,replay_truncated=?3 WHERE id=?1"
            ).map_err(|error| PersistenceError::database_at(transaction, error))?;
            for window in &self.windows {
                let floor = i64::try_from(window.floor).map_err(|_| {
                    PersistenceError::Mutation("retained replay floor exceeds SQLite".to_owned())
                })?;
                let changed = update
                    .execute(params![window.id.to_string(), floor, window.truncated])
                    .map_err(|error| PersistenceError::database_at(transaction, error))?;
                if changed != 1 {
                    return Err(PersistenceError::Mutation(format!(
                        "retained replay owner for Run {} changed",
                        window.id
                    )));
                }
            }
        }
        // The existing actor owns COMMIT and only calls it after this Raw sync.
        writer.sync()
    }

    pub(super) fn publish(&self, replay: &mut PackedReplay) -> Result<(), PersistenceError> {
        let integrity_error = |error| {
            PersistenceError::Corrupt(format!("cannot apply confirmed replay group: {error:?}"))
        };
        for window in &self.windows {
            if let Some(floor) = window.source_gap {
                replay
                    .index
                    .skip_retired_prefix(window.slot, floor)
                    .map_err(&integrity_error)?;
            }
        }
        if let Some(group) = &self.group {
            for &position in &self.positions {
                replay
                    .index
                    .append(group.ordinal, position)
                    .map_err(&integrity_error)?;
                replay.add_reference(position.logical.slot);
            }
            replay
                .group_files
                .insert(group.ordinal, Arc::from(group.generation.as_str()));
            replay
                .physical_ends
                .insert(group.generation.clone(), group.physical_end);
        }
        for window in &self.windows {
            replay
                .index
                .retire_prefix(window.slot, window.floor)
                .map_err(&integrity_error)?;
            if window.truncated && window.floor == 0 {
                replay.truncated_at_zero.insert(window.slot);
            } else {
                replay.truncated_at_zero.remove(&window.slot);
            }
        }
        Ok(())
    }
}
