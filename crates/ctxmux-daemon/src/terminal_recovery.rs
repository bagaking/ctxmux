//! Rebuild the parser for a disk-only original tail independently of PTY admission.

use super::{
    Arc, Run, RunId, StoredCheckpoint, TerminalCheckpointUnavailableReason as Reason,
    TerminalModel, TerminalSize, derive_terminal,
};
use ctxmux_protocol::{TerminalReplayPart, visit_terminal_replay_tail};

pub(super) struct RetainedTerminal {
    pub(super) saved: StoredCheckpoint,
    parser: Option<Box<vt100::Parser>>,
    rebuilding: bool,
}

impl RetainedTerminal {
    pub(super) fn new(
        id: RunId,
        saved: StoredCheckpoint,
        head: u64,
        size: Option<TerminalSize>,
        acknowledged: Option<u64>,
    ) -> Option<(Box<Self>, u64)> {
        let cp = &saved.checkpoint;
        let mut cursor = cp.through_byte;
        let mut revision = cp.resize_revision;
        let mut geometry = cp.size;
        if cursor > head {
            return None;
        }
        for resize in &saved.resizes {
            if !(cursor..=head).contains(&resize.through_byte)
                || Some(resize.resize_revision) != revision.checked_add(1)
                || resize.size.rows == 0
                || resize.size.cols == 0
            {
                return None;
            }
            cursor = resize.through_byte;
            revision = resize.resize_revision;
            geometry = resize.size;
        }
        if size.is_some_and(|s| s != geometry) || acknowledged.is_some_and(|r| r != revision) {
            return None;
        }
        let parser = TerminalModel::seed_parser(id, &saved)?;
        Some((
            Box::new(Self {
                saved,
                parser: size.map(|_| Box::new(parser)),
                rebuilding: false,
            }),
            revision,
        ))
    }
}

impl Run {
    pub(super) fn start_retained_terminal(self: &Arc<Self>) {
        let mut output = self.lock_owner(&self.output);
        let Some(pending) = &mut output.retained_terminal else {
            return;
        };
        if pending.rebuilding {
            return;
        }
        let parser = pending.parser.take().or_else(|| {
            derive_terminal(|| TerminalModel::seed_parser(self.id, &pending.saved))
                .flatten()
                .map(Box::new)
        });
        let Some(parser) = parser else {
            output.retained_terminal = None;
            output.terminal_absence = Reason::InvalidCheckpoint;
            output.note_terminal_fault(ctxmux_protocol::NativeTerminalFaultStage::Recovery);
            return;
        };
        pending.rebuilding = true;
        let checkpoint = pending.saved.checkpoint.clone();
        drop(output);
        let run = Arc::downgrade(self);
        tokio::spawn(async move {
            if let Err(failure) = rebuild(&run, parser, checkpoint).await
                && let Some(run) = run.upgrade()
            {
                let mut output = run.lock_owner(&run.output);
                let Some(pending) = &mut output.retained_terminal else {
                    return;
                };
                match failure {
                    // The read error says nothing about the seed. A subsequent
                    // terminal attachment may resume from its original fence.
                    Failure::Read => pending.rebuilding = false,
                    Failure::Invalid(reason) => {
                        output.retained_terminal = None;
                        output.terminal_absence = reason;
                    }
                }
                output.note_terminal_fault(ctxmux_protocol::NativeTerminalFaultStage::Recovery);
            }
        });
    }
}

enum Failure {
    Read,
    Invalid(Reason),
}

async fn rebuild(
    owner: &std::sync::Weak<Run>,
    mut parser: Box<vt100::Parser>,
    mut cursor: ctxmux_protocol::TerminalCheckpointHeader,
) -> Result<(), Failure> {
    let mut next_resize = 0;
    loop {
        let (head, floor, hot) = {
            let Some(run) = owner.upgrade() else {
                return Ok(());
            };
            let mut output = run.lock_owner(&run.output);
            let Some(pending) = &output.retained_terminal else {
                return Ok(());
            };
            if cursor.through_byte == output.latest_output_bytes
                && next_resize == pending.saved.resizes.len()
            {
                let saved = output.retained_terminal.take().unwrap().saved;
                output.terminal = Some(TerminalModel::from_recovered(
                    *parser,
                    saved,
                    cursor.resize_revision,
                ));
                return Ok(());
            }
            let floor = output.first_available_byte();
            let head = output.latest_output_bytes;
            (
                head,
                floor,
                (cursor.through_byte >= floor)
                    .then(|| output.replay_page(cursor.through_byte, head)),
            )
        };
        // Only a bounded page and the persistence handle cross the await.
        // The Run can be collected while its disk reader is waiting.
        let mut page = if let Some(page) = hot {
            page
        } else {
            let Some(run) = owner.upgrade() else {
                return Ok(());
            };
            let durable = run
                .lock_owner(&run.persistence)
                .active()
                .cloned()
                .ok_or(Failure::Read)?;
            drop(run);
            durable
                .read_replay_page(cursor.run_id, cursor.through_byte, head.min(floor))
                .await
                .map_err(|_| Failure::Read)?
        };
        if page.first_available_byte > cursor.through_byte {
            return Err(Failure::Invalid(Reason::TailEvicted));
        }
        let end = page
            .chunks
            .last()
            .map_or(cursor.through_byte, |c| c.end_byte);
        if (end == cursor.through_byte && end < head) || end > head {
            return Err(Failure::Invalid(Reason::InvalidCheckpoint));
        }
        page.latest_output_bytes = end;
        let resizes = {
            let Some(run) = owner.upgrade() else {
                return Ok(());
            };
            let output = run.lock_owner(&run.output);
            let Some(pending) = &output.retained_terminal else {
                return Ok(());
            };
            let remaining = &pending.saved.resizes[next_resize..];
            let count = remaining.partition_point(|r| r.through_byte <= end);
            remaining[..count].to_vec()
        };
        cursor.resize_revision = derive_terminal(|| {
            visit_terminal_replay_tail(&cursor, &resizes, &page, |part| match part {
                TerminalReplayPart::Bytes(bytes) => parser.process(bytes),
                TerminalReplayPart::Resize(r) => parser.set_size(r.size.rows, r.size.cols),
            })
        })
        .flatten()
        .ok_or(Failure::Invalid(Reason::InvalidCheckpoint))?;
        cursor.through_byte = end;
        next_resize += resizes.len();
        tokio::task::yield_now().await;
    }
}
