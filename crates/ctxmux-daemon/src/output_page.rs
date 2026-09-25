//! One-shot readers do not own a live cursor, event journal or attachment.
use ctxmux_protocol::{
    ErrorCode, NativeTerminalFaultStage, OutputPage, OutputReplay, ProtocolError, RunId,
    TerminalDelta, TerminalReadPosition,
};

use crate::{OutputLog, Run, persistence_protocol_error};

impl Run {
    pub(super) async fn read_output_range(
        &self,
        after: u64,
        through: u64,
    ) -> Result<OutputPage, ProtocolError> {
        if after > through {
            return Err(ProtocolError::new(
                ErrorCode::InvalidRequest,
                "reversed output range",
            ));
        }
        let (floor, head) = {
            let output = self.lock_owner(&self.output);
            let floor = output.first_available_byte();
            let head = output.latest_output_bytes();
            if after >= floor {
                let mut page = empty_page(self.id, after, through, floor, head);
                if through <= head {
                    fill(&mut page, output.replay_page(after, through));
                }
                return Ok(page);
            }
            (floor, head)
        };

        // A durable prefix may precede the hot window. Stop at the seam. The
        // caller continues from the returned end with the SAME through byte.
        let mut page = empty_page(self.id, after, through, floor, head);
        let durable = self.lock_owner(&self.persistence).active().cloned();
        if let Some(durable) = durable {
            let end = if through > head {
                after
            } else {
                through.min(floor)
            };
            let replay = durable
                .read_replay_page(self.id, after, end)
                .await
                .map_err(|error| persistence_protocol_error(&error))?;
            page.first_available_byte = floor.min(replay.first_available_byte);
            if through <= head {
                fill(&mut page, replay);
            }
        }
        Ok(page)
    }
}

impl OutputLog {
    // Keep the cut, original bytes and equal-byte resize ordering under one lock.
    pub(super) fn terminal_delta(
        &mut self,
        id: RunId,
        position: TerminalReadPosition,
    ) -> Result<OutputPage, ProtocolError> {
        let unavailable = || {
            ProtocolError::new(
                ErrorCode::TerminalReadUnavailable,
                "original terminal reader position unavailable",
            )
        };
        let after = position.through_byte;
        let head = self.latest_output_bytes();
        let first = self.first_available_byte();
        let end = head.min(after.saturating_add(super::persistence::REPLAY_PAGE_BYTES));
        let resizes = self
            .derive_terminal(NativeTerminalFaultStage::Export, |terminal| {
                let tail = terminal.pending_resizes(id, first, head, position)?;
                Some(tail[..tail.partition_point(|r| r.through_byte <= end)].to_vec())
            })
            .flatten()
            .ok_or_else(unavailable)?;
        let mut page = empty_page(id, after, head, first, head);
        fill(&mut page, self.replay_page(after, end));
        if page.truncated || page.chunk.as_ref().map_or(after, |c| c.end_byte) != end {
            return Err(unavailable());
        }
        page.terminal = Some(TerminalDelta {
            position,
            next_position: TerminalReadPosition {
                through_byte: end,
                resize_revision: resizes
                    .last()
                    .map_or(position.resize_revision, |r| r.resize_revision),
                ..position
            },
            resizes,
        });
        Ok(page)
    }
}

fn empty_page(id: RunId, after: u64, through: u64, floor: u64, head: u64) -> OutputPage {
    OutputPage {
        id,
        after_byte: after,
        through_byte: through,
        first_available_byte: floor,
        latest_output_bytes: head,
        truncated: true,
        chunk: None,
        terminal: None,
    }
}

// Coalesce only the already bounded source page. Even single-byte PTY writes
// then need one base64 field and one range header under the frame limit.
fn fill(page: &mut OutputPage, replay: OutputReplay) {
    if replay.truncated || page.after_byte < page.first_available_byte {
        return;
    }
    let mut chunks = replay.chunks.into_iter();
    if let Some(mut chunk) = chunks.next() {
        if chunk.start_byte != page.after_byte {
            return;
        }
        for next in chunks {
            if next.start_byte != chunk.end_byte {
                return;
            }
            chunk.end_byte = next.end_byte;
            chunk.data.extend(next.data);
        }
        if chunk.end_byte > page.through_byte || chunk.end_byte <= page.after_byte {
            return;
        }
        page.chunk = Some(chunk);
    } else if page.after_byte != page.through_byte {
        return;
    }
    page.truncated = false;
}

#[cfg(test)]
thread_local! {
    pub(super) static COPIED_BYTES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::retention::RetentionBudget;
    use ctxmux_protocol::{TerminalContinuation, TerminalSize};

    #[test]
    fn exact_replay_source_work_and_ordered_geometry() {
        let id = RunId::new();
        let size = TerminalSize { rows: 24, cols: 80 };
        let mut log = OutputLog::new_native(
            id,
            Some(size),
            RetentionBudget::with_limits(u64::MAX, 2 * 1024 * 1024),
        );
        log.push(b"0123456789".to_vec());
        let (TerminalContinuation::BasicVt { checkpoint, .. }, _) =
            log.terminal_read_snapshot(id, None).unwrap()
        else {
            panic!("expected seed")
        };
        let mut position = checkpoint.read_position.unwrap();
        for suffix in [0, 8192, 900_000] {
            let before = 20 + suffix;
            log.push(vec![
                b'x';
                usize::try_from(before - log.latest_output_bytes())
                    .unwrap()
            ]);
            COPIED_BYTES.set(0);
            let bytes = log.replay_page(16, 20);
            assert_eq!(bytes.chunks[0].data, b"xxxx");
            assert_eq!(COPIED_BYTES.get(), 4);
            position.through_byte = before;
            log.push(vec![b'y'; 2048]);
            COPIED_BYTES.set(0);
            let hot = log.terminal_delta(id, position).unwrap();
            assert!(hot.valid_for(id, before, None, Some(position)));
            assert_eq!(COPIED_BYTES.get(), 2048);
            eprintln!(
                "hot suffix={suffix} range_read_bytes=4 delta_read_bytes={}",
                COPIED_BYTES.get()
            );
            position = hot.terminal.unwrap().next_position;
            COPIED_BYTES.set(0);
            let empty = log.terminal_delta(id, position).unwrap();
            assert!(empty.chunk.is_none());
            assert_eq!(COPIED_BYTES.get(), 0);
        }
        log.push(vec![b'z'; 65536]);
        let first = log.resize_terminal(TerminalSize { rows: 28, cols: 77 });
        let second = log.resize_terminal(size);
        log.push(b"end".to_vec());
        let third = log.resize_terminal(TerminalSize { rows: 27, cols: 75 });
        let page = log.terminal_delta(id, position).unwrap();
        let delta = page.terminal.unwrap();
        assert_eq!(delta.resizes, [first, second]);
        let last = log.terminal_delta(id, delta.next_position).unwrap();
        assert_eq!(last.chunk.unwrap().data, b"end");
        assert_eq!(last.terminal.unwrap().resizes, [third]);
        log.mark_source_gap();
        assert!(log.terminal_delta(id, position).is_err());
        let mut gap = empty_page(id, 0, 4, 0, log.latest_output_bytes());
        fill(&mut gap, log.replay_page(0, 4));
        assert!(gap.truncated && gap.chunk.is_none());
    }
}
