//! Move still-eligible Raw bytes without changing their logical publication.

use std::{
    fs::File,
    io::{BufReader, Read},
    path::Path,
    sync::Arc,
};

use rusqlite::Connection;

use super::{
    PersistenceError, ReplayFileWriter,
    packed_replay::PackedReplay,
    replay_coordinates::{self, Position},
    replay_groups::{self, Group},
};

pub(super) struct GroupMove {
    source: Group,
    target: Option<Group>,
    kept: Vec<Position>,
    withdrawn: Vec<u64>,
}

impl GroupMove {
    pub(super) fn ordinal(&self) -> i64 {
        self.source.ordinal
    }

    pub(super) fn copy(
        group: Group,
        replay: &PackedReplay,
        path: &Path,
        input: &mut BufReader<File>,
        input_offset: &mut u64,
        writer: &mut ReplayFileWriter,
        buffer: &mut [u8],
    ) -> Result<Self, PersistenceError> {
        let decoded = replay_coordinates::decode(&group.coordinates, group.physical_end, |slot| {
            replay.has_reference(slot)
        })
        .map_err(|error| {
            PersistenceError::Corrupt(format!(
                "cannot verify original replay group {}: {error:?}",
                group.ordinal
            ))
        })?;

        let before = writer.next_offset;
        let mut kept = Vec::new();
        let mut withdrawn = Vec::new();
        for old in decoded {
            let slot = old.logical.slot;
            let Some((_, floor, _)) = replay.window(slot) else {
                withdrawn.push(slot);
                continue;
            };
            let start = old.logical.start.max(floor);
            let end = old.logical.start + old.logical.bytes;
            if start >= end {
                withdrawn.push(slot);
                continue;
            }
            let mut remaining = end - start;
            let physical = old.physical + start - old.logical.start;
            if *input_offset != physical {
                let relative = i64::try_from(physical).expect("SQLite replay offset")
                    - i64::try_from(*input_offset).expect("SQLite replay offset");
                input
                    .seek_relative(relative)
                    .map_err(|error| PersistenceError::io(path, error))?;
            }
            *input_offset = physical + remaining;
            kept.push(Position {
                logical: replay_coordinates::Extent {
                    slot,
                    start,
                    bytes: remaining,
                },
                physical: writer.next_offset,
            });
            while remaining != 0 {
                let count = usize::try_from(remaining.min(buffer.len() as u64))
                    .expect("copy size fits the supplied buffer");
                input
                    .read_exact(&mut buffer[..count])
                    .map_err(|error| PersistenceError::io(path, error))?;
                writer.append(&buffer[..count])?;
                remaining -= count as u64;
            }
        }
        let target = if kept.is_empty() {
            None
        } else {
            let coordinates =
                replay_coordinates::encode(before, kept.iter().map(|position| position.logical))
                    .map_err(|error| {
                        PersistenceError::Corrupt(format!(
                            "cannot encode original group {} for its new file: {error:?}",
                            group.ordinal
                        ))
                    })?;
            Some(Group {
                ordinal: group.ordinal,
                generation: writer.file_name.clone(),
                physical_end: writer.next_offset,
                coordinates,
            })
        };
        Ok(Self {
            source: group,
            target,
            kept,
            withdrawn,
        })
    }

    pub(super) fn apply(&self, connection: &Connection) -> Result<(), PersistenceError> {
        replay_groups::replace(connection, &self.source, self.target.as_ref())
    }

    pub(super) fn publish(&self, replay: &mut PackedReplay) -> Result<(), PersistenceError> {
        for &slot in &self.withdrawn {
            replay.remove_reference(slot)?;
        }
        if let Some(target) = &self.target {
            for &position in &self.kept {
                replay
                    .index
                    .relocate(target.ordinal, position)
                    .map_err(|error| {
                        PersistenceError::Corrupt(format!(
                            "cannot relocate confirmed group {}: {error:?}",
                            target.ordinal
                        ))
                    })?;
            }
            replay
                .group_files
                .insert(target.ordinal, Arc::from(target.generation.as_str()));
            replay
                .physical_ends
                .insert(target.generation.clone(), target.physical_end);
        } else {
            replay.group_files.remove(&self.source.ordinal);
        }
        Ok(())
    }
}
