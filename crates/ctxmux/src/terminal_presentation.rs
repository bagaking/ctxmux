use std::io::{self, Write};

use ctxmux_client::replay_bytes;
use ctxmux_protocol::{
    AttachedSnapshot, NATIVE_BASIC_VT_HISTORY_ROWS, TerminalContinuation, TerminalReplayPart,
    TerminalSize, visit_terminal_replay_tail,
};

/// Keep historical output out of the physical terminal's input loop. The
/// same attachment supplies the authoritative seed and the subsequent live
/// events. Piped output continues to use the byte-exact Raw view.
pub(crate) fn write_history(
    snapshot: &AttachedSnapshot,
    output: &mut impl Write,
) -> io::Result<PendingCarry> {
    let TerminalContinuation::BasicVt {
        checkpoint,
        resizes,
    } = &snapshot.terminal
    else {
        eprintln!(
            "ctxmux: terminal continuation is {:?}; displaying a text transcript of retained output",
            snapshot.terminal
        );
        transcript(snapshot, output)?;
        return Ok(PendingCarry::default());
    };
    let source_size = resizes.last().map_or(checkpoint.size, |resize| resize.size);
    let physical_size = super::current_terminal_size(source_size).map_err(io::Error::other)?;
    if checkpoint.size == physical_size
        && checkpoint.restore_size == physical_size
        && checkpoint.restore_scrollback_rows.is_none()
        && resizes.is_empty()
        && snapshot.replay.chunks.is_empty()
    {
        write_seed(&snapshot.terminal_restore, output)?;
        return Ok(PendingCarry::default());
    }

    if let Some((paint, carry)) = project(snapshot, physical_size) {
        if source_size != physical_size {
            eprintln!(
                "ctxmux: presenting retained Basic VT state at {}x{}; the saved Run grid was {}x{}",
                physical_size.cols, physical_size.rows, source_size.cols, source_size.rows
            );
        }
        if checkpoint.restore_scrollback_rows.is_some()
            || checkpoint.restore_size != checkpoint.size
        {
            eprintln!(
                "ctxmux: the physical terminal presents the retained rows without the virtual seed's hidden geometry and predecessor"
            );
        }
        write_seed(&paint, output)?;
        if carry.is_none() {
            eprintln!(
                "ctxmux: unfinished terminal sequence could not be continued; the live Run input remains available"
            );
        }
        return Ok(PendingCarry::from_history(carry.unwrap_or_default()));
    }

    eprintln!(
        "ctxmux: retained Basic VT state could not be restored; displaying a text transcript of the retained tail"
    );
    transcript(snapshot, output)?;
    Ok(PendingCarry::default())
}

/// Owns only the initial replay/live seam. Diagnostics, detach and a terminal
/// lifecycle event cannot supply completion bytes for an old control prefix.
#[derive(Default)]
pub(crate) struct PendingCarry(Option<Carry>);

struct Carry {
    parser: vte::Parser,
    bytes: Vec<u8>,
    history_bytes: usize,
}

struct Ignore;
impl vte::Perform for Ignore {}

impl PendingCarry {
    fn from_history(bytes: Vec<u8>) -> Self {
        if bytes.is_empty() {
            return Self::default();
        }
        let mut parser = vte::Parser::new();
        for byte in bytes.iter().copied() {
            parser.advance(&mut Ignore, byte);
        }
        Self(Some(Carry {
            parser,
            history_bytes: bytes.len(),
            bytes,
        }))
    }

    pub(crate) fn write_live(&mut self, bytes: &[u8], output: &mut impl Write) -> io::Result<()> {
        let Some(carry) = &mut self.0 else {
            return output.write_all(bytes);
        };
        for (offset, byte) in bytes.iter().copied().enumerate() {
            if carry.bytes.len() + offset >= vte::MAX_OSC_RAW {
                eprintln!(
                    "ctxmux: the initial live output did not complete the historical sequence within the carry allowance"
                );
                self.finish(output)?;
                return output.write_all(bytes);
            }
            carry.parser.advance(&mut Ignore, byte);
            if carry.parser.is_ground() {
                carry.bytes.extend_from_slice(&bytes[..=offset]);
                if std::str::from_utf8(&carry.bytes).is_ok() {
                    // The C1 code point can itself straddle the history/live
                    // seam. Apply the same 7-bit presentation rule to the
                    // complete seam before exposing it to the physical TTY.
                    write_seed(&carry.bytes, output)?;
                } else {
                    write_transcript(&carry.bytes[carry.history_bytes..], output)?;
                }
                self.0 = None;
                return output.write_all(&bytes[offset + 1..]);
            }
        }
        carry.bytes.extend_from_slice(bytes);
        Ok(())
    }

    pub(crate) fn finish(&mut self, output: &mut impl Write) -> io::Result<()> {
        let Some(carry) = self.0.take() else {
            return Ok(());
        };
        // No history prefix reached the TTY. Preserve any held live bytes as
        // text so the outer shell cannot finish their old control sequence.
        let live = &carry.bytes[carry.history_bytes..];
        if !live.is_empty() {
            write_transcript(live, output)?;
            output.flush()?;
        }
        Ok(())
    }
}

fn project(
    snapshot: &AttachedSnapshot,
    physical_size: TerminalSize,
) -> Option<(Vec<u8>, Option<Vec<u8>>)> {
    let TerminalContinuation::BasicVt {
        checkpoint,
        resizes,
    } = &snapshot.terminal
    else {
        return None;
    };
    let split = usize::try_from(checkpoint.resize_after_restore_bytes).ok()?;
    let (prefix, suffix) = snapshot.terminal_restore.split_at_checked(split)?;
    let restore_history = checkpoint
        .restore_scrollback_rows
        .map(usize::try_from)
        .transpose()
        .ok()?;
    let mut parser = vt100::Parser::from_basic_restore(
        (checkpoint.restore_size.rows, checkpoint.restore_size.cols),
        (checkpoint.size.rows, checkpoint.size.cols),
        NATIVE_BASIC_VT_HISTORY_ROWS,
        restore_history,
        prefix,
        suffix,
    )?;
    let mut carry = Some(Vec::new());
    let revision =
        visit_terminal_replay_tail(checkpoint, resizes, &snapshot.replay, |part| match part {
            TerminalReplayPart::Bytes(bytes) => parser.process_tracking_carry(bytes, &mut carry),
            TerminalReplayPart::Resize(resize) => {
                parser.set_size(resize.size.rows, resize.size.cols);
            }
        })?;
    if revision != snapshot.resize_revision {
        return None;
    }
    if parser.screen().size() != (physical_size.rows, physical_size.cols) {
        parser.set_size(physical_size.rows, physical_size.cols);
    }
    Some((
        parser.screen().physical_restore_formatted(),
        carry.filter(|bytes| {
            // Physical emulators can interpret C1 as a control even where the
            // vendored parser handled those bytes as text or string payload.
            c1_offsets(bytes).next().is_none()
                && std::str::from_utf8(bytes)
                    .map_or_else(|error| error.error_len().is_none(), |_| true)
        }),
    ))
}

fn c1_offsets(bytes: &[u8]) -> impl Iterator<Item = usize> {
    bytes
        .windows(2)
        .enumerate()
        .filter_map(|(offset, pair)| matches!(pair, [0xc2, 0x80..=0x9f]).then_some(offset))
}

fn write_seed(seed: &[u8], output: &mut impl Write) -> io::Result<()> {
    // Basic VT emits its controls in 7-bit form. An older peer can still put
    // literal C1 code points into a generated title or cell. On a physical
    // terminal they could terminate that title or start a historical query.
    let mut start = 0;
    for offset in c1_offsets(seed) {
        output.write_all(&seed[start..offset])?;
        output.write_all("\u{fffd}".as_bytes())?;
        start = offset + 2;
    }
    output.write_all(&seed[start..])
}

fn transcript(snapshot: &AttachedSnapshot, output: &mut impl Write) -> io::Result<()> {
    write_transcript(&replay_bytes(&snapshot.replay.chunks), output)
}

fn write_transcript(replay: &[u8], output: &mut impl Write) -> io::Result<()> {
    // Cancel any unfinished control on the outer terminal before emitting the
    // inert transcript. Preserve printable UTF-8 and line structure.
    output.write_all(b"\x18")?;
    let replay = String::from_utf8_lossy(replay);
    let mut start = 0;
    for (offset, character) in replay.char_indices() {
        if character.is_control() && !matches!(character, '\r' | '\n' | '\t') {
            output.write_all(&replay.as_bytes()[start..offset])?;
            write!(output, "{}", character.escape_default())?;
            start = offset + character.len_utf8();
        }
    }
    output.write_all(&replay.as_bytes()[start..])
}
