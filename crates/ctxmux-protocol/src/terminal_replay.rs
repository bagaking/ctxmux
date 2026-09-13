use crate::{OutputReplay, TerminalCheckpointHeader, TerminalResize};

/// Retained normal history of the Native Basic VT model, in rows.
pub const NATIVE_BASIC_VT_HISTORY_ROWS: usize = 10_000;

/// An original, ordered input to a Basic VT state reconstruction.
pub enum TerminalReplayPart<'a> {
    Bytes(&'a [u8]),
    Resize(&'a TerminalResize),
}

/// Visit the contiguous history and confirmed geometry after a Basic VT seed.
/// Discard the partially reconstructed state if the visitor returns a gap.
pub fn visit_terminal_replay_tail(
    checkpoint: &TerminalCheckpointHeader,
    resizes: &[TerminalResize],
    replay: &OutputReplay,
    mut visit: impl FnMut(TerminalReplayPart<'_>),
) -> Option<u64> {
    let mut cursor = checkpoint.through_byte;
    let mut revision = checkpoint.resize_revision;
    if !(replay.first_available_byte..=replay.latest_output_bytes).contains(&cursor) {
        return None;
    }
    let mut resizes = resizes.iter().peekable();
    let mut chunks = replay
        .chunks
        .iter()
        .skip_while(|chunk| chunk.end_byte <= checkpoint.through_byte)
        .peekable();
    loop {
        while let Some(resize) = resizes.peek().filter(|r| r.through_byte == cursor) {
            if Some(resize.resize_revision) != revision.checked_add(1)
                || resize.size.rows == 0
                || resize.size.cols == 0
            {
                return None;
            }
            visit(TerminalReplayPart::Resize(resize));
            revision = resize.resize_revision;
            resizes.next();
        }
        if cursor == replay.latest_output_bytes {
            return (resizes.peek().is_none() && chunks.peek().is_none()).then_some(revision);
        }
        let chunk = chunks.peek()?;
        if resizes.peek().is_some_and(|r| r.through_byte < cursor)
            || chunk.start_byte > cursor
            || chunk.end_byte <= cursor
            || chunk.end_byte > replay.latest_output_bytes
        {
            return None;
        }
        let end = resizes
            .peek()
            .map_or(chunk.end_byte, |r| r.through_byte.min(chunk.end_byte));
        let start_in_chunk = usize::try_from(cursor - chunk.start_byte).ok()?;
        let end_in_chunk = usize::try_from(end - chunk.start_byte).ok()?;
        visit(TerminalReplayPart::Bytes(
            chunk.data.get(start_in_chunk..end_in_chunk)?,
        ));
        cursor = end;
        if cursor == chunk.end_byte {
            chunks.next();
        }
    }
}
