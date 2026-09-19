//! Plans the exact fresh Raw suffix under the persistence owner's snapshot.

use super::{OutputChunk, OutputReplay, PersistenceError, RunId};

pub(super) struct RawSlice<'a> {
    pub(super) start: u64,
    pub(super) data: &'a [u8],
}

pub(super) struct RunAppend<'a> {
    pub(super) id: RunId,
    pub(super) slot: u64,
    pub(super) source_gap: Option<u64>,
    pub(super) head: u64,
    pub(super) floor: u64,
    pub(super) truncated: bool,
    pub(super) slices: Vec<RawSlice<'a>>,
    confirmed_head: u64,
    confirmed_floor: u64,
    confirmed_truncated: bool,
}

impl<'a> RunAppend<'a> {
    pub(super) fn new(id: RunId, slot: u64, head: u64, floor: u64, truncated: bool) -> Self {
        Self {
            id,
            slot,
            source_gap: None,
            head,
            floor,
            truncated,
            slices: Vec::new(),
            confirmed_head: head,
            confirmed_floor: floor,
            confirmed_truncated: truncated,
        }
    }

    pub(super) fn offer(
        &mut self,
        replay: &'a OutputReplay,
        mut read_committed: impl FnMut(u64, u64) -> Result<Vec<OutputChunk>, PersistenceError>,
    ) -> Result<(), PersistenceError> {
        self.truncated |= replay.truncated;
        for chunk in &replay.chunks {
            let mut start = chunk.start_byte;
            let end = chunk.end_byte;
            let mut data = chunk.data.as_slice();
            if end <= start || end - start != data.len() as u64 {
                return Err(PersistenceError::Mutation(format!(
                    "Run {} replay range [{start}, {end}) does not match its bytes",
                    self.id
                )));
            }
            if i64::try_from(end).is_err() {
                return Err(PersistenceError::Mutation(
                    "output end byte exceeds SQLite".to_owned(),
                ));
            }
            if start < self.head {
                let prefix = usize::try_from(end.min(self.head) - start)
                    .expect("overlap lies within the validated input");
                self.verify(start, &data[..prefix], &mut read_committed)?;
                if end <= self.head {
                    continue;
                }
                data = &data[prefix..];
                start = self.head;
            } else if start > self.head {
                if !replay.truncated || start != replay.first_available_byte {
                    return Err(PersistenceError::Mutation(format!(
                        "Run {} durable replay gap: got {start}, expected {}",
                        self.id, self.head
                    )));
                }
                // The producer proved that its missing prefix was retired.
                self.source_gap = Some(start);
                self.floor = start;
                self.slices.clear();
            }
            self.head = end;
            self.slices.push(RawSlice { start, data });
        }
        Ok(())
    }

    pub(super) fn limit(&mut self, budget: u64) {
        self.floor = self.floor.max(self.head.saturating_sub(budget));
        self.truncated |= self.floor != 0;
    }

    pub(super) fn retirement_changed(&self) -> bool {
        self.floor != self.confirmed_floor || self.truncated != self.confirmed_truncated
    }

    fn verify(
        &self,
        start: u64,
        expected: &[u8],
        read_committed: &mut impl FnMut(u64, u64) -> Result<Vec<OutputChunk>, PersistenceError>,
    ) -> Result<(), PersistenceError> {
        let target = start + expected.len() as u64;
        let mismatch = || {
            PersistenceError::Mutation(format!(
                "Run {} replay range [{start}, {target}) is missing or changed bytes",
                self.id,
            ))
        };
        if start < self.floor {
            return Err(mismatch());
        }
        let mut input = expected;
        let mut cursor = start;
        let persisted_end = target.min(self.confirmed_head);
        if cursor < persisted_end {
            for chunk in read_committed(cursor, persisted_end)? {
                if chunk.start_byte != cursor || !input.starts_with(&chunk.data) {
                    return Err(mismatch());
                }
                cursor = chunk.end_byte;
                input = &input[chunk.data.len()..];
            }
            if cursor != persisted_end {
                return Err(mismatch());
            }
        }
        for slice in &self.slices {
            if input.is_empty() {
                break;
            }
            let end = slice.start + slice.data.len() as u64;
            if end <= cursor {
                continue;
            }
            if slice.start > cursor {
                return Err(mismatch());
            }
            let local = usize::try_from(cursor - slice.start)
                .expect("verified position is within the borrowed slice");
            let count = (slice.data.len() - local).min(input.len());
            if slice.data[local..local + count] != input[..count] {
                return Err(mismatch());
            }
            input = &input[count..];
            cursor += count as u64;
        }
        if input.is_empty() {
            Ok(())
        } else {
            Err(mismatch())
        }
    }
}
