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
        let mut buffered = 0;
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
                physical: writer.next_offset + buffered as u64,
            });
            while remaining != 0 {
                let count = usize::try_from(remaining.min((buffer.len() - buffered) as u64))
                    .expect("copy size fits the available buffer");
                let end = buffered + count;
                input
                    .read_exact(&mut buffer[buffered..end])
                    .map_err(|error| PersistenceError::io(path, error))?;
                buffered = end;
                if buffered == buffer.len() {
                    writer.append(buffer)?;
                    buffered = 0;
                }
                remaining -= count as u64;
            }
        }
        if buffered != 0 {
            writer.append(&buffer[..buffered])?;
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

#[cfg(test)]
mod tests {
    use std::{fs, fs::OpenOptions, os::unix::fs::OpenOptionsExt};

    use super::*;
    use crate::persistence::replay_coordinates::Extent;

    #[test]
    fn copy_preserves_geometry_across_kept_and_detached_extents() {
        let directory = tempfile::tempdir().unwrap();
        let source_name = "replay-compaction-input.bin";
        let target_name = "replay-compaction-output.bin";
        let source_path = directory.path().join(source_name);
        let target_path = directory.path().join(target_name);
        let ordinal = 1;
        let mut replay = PackedReplay::default();
        replay.index.admit(1, 3).unwrap();
        replay.index.admit(3, 0).unwrap();
        let mut original = vec![0; 29];
        let mut expected = vec![0; 37];
        let mut source_positions = Vec::new();
        let mut target_positions = Vec::new();
        let mut heads = [0_u64; 3];
        let mut last_retained_source_end = 0;

        for index in 0..1401_usize {
            let owner = index % heads.len();
            let slot = owner as u64 + 1;
            let bytes: Vec<_> = (0..9 + index * 7 % 43)
                .map(|byte| u8::try_from((index * 13 + byte * 3) % 251).unwrap())
                .collect();
            let start = heads[owner];
            let extent = Extent {
                slot,
                start,
                bytes: bytes.len() as u64,
            };
            let offset = original.len() as u64;
            let position = Position {
                logical: extent,
                physical: offset,
            };
            heads[owner] += extent.bytes;
            original.extend_from_slice(&bytes);
            source_positions.push(extent);
            replay.add_reference(slot);
            if slot == 2 {
                continue;
            }
            replay.index.restore(ordinal, position).unwrap();
            let clip = usize::from(index == 0) * 3;
            target_positions.push(Position {
                logical: Extent {
                    slot,
                    start: start + clip as u64,
                    bytes: extent.bytes - clip as u64,
                },
                physical: expected.len() as u64,
            });
            expected.extend_from_slice(&bytes[clip..]);
            last_retained_source_end = original.len() as u64;
        }

        fs::write(&source_path, &original).unwrap();
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&target_path)
            .unwrap()
            .set_len(37)
            .unwrap();
        let group = Group {
            ordinal,
            generation: source_name.to_owned(),
            physical_end: original.len() as u64,
            coordinates: replay_coordinates::encode(29, source_positions).unwrap(),
        };
        let mut input = BufReader::new(File::open(&source_path).unwrap());
        let mut input_offset = 0;
        let identity = crate::persistence::path_identity(&target_path).unwrap();
        let (mut writer, _) =
            ReplayFileWriter::open(directory.path(), target_name, 37, identity).unwrap();
        let moved = GroupMove::copy(
            group,
            &replay,
            &source_path,
            &mut input,
            &mut input_offset,
            &mut writer,
            &mut [0; 8192],
        )
        .unwrap();
        writer.sync().unwrap();

        let target = moved.target.as_ref().unwrap();
        assert_eq!(target.ordinal, ordinal);
        assert_eq!(target.physical_end, expected.len() as u64);
        assert_eq!(input_offset, last_retained_source_end);
        assert_eq!(moved.kept, target_positions);
        assert_eq!(
            replay_coordinates::decode(&target.coordinates, target.physical_end, |slot| {
                slot == 1 || slot == 3
            })
            .unwrap(),
            target_positions
        );
        assert_eq!(fs::read(&target_path).unwrap(), expected);
        moved.publish(&mut replay).unwrap();
        assert!(!replay.has_reference(2));
    }
}
