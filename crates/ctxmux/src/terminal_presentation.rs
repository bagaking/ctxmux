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
pub(crate) struct PendingCarry {
    carry: Option<Carry>,
    native_replies: bool,
    unclassified_reported: bool,
}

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
        Self {
            carry: Some(Carry {
                parser,
                history_bytes: bytes.len(),
                bytes,
            }),
            ..Self::default()
        }
    }

    pub(crate) fn use_native_replies(&mut self) {
        self.native_replies = true;
    }

    pub(crate) fn write_output(
        &mut self,
        chunk: &ctxmux_protocol::OutputChunk,
        ends: Option<&[u64]>,
        projection: Option<&ctxmux_protocol::TerminalReplyProjection>,
        output: &mut impl Write,
    ) -> io::Result<()> {
        if !self.native_replies {
            return self.write_live(&chunk.data, output);
        }
        let Some(ends) = ends else {
            if !self.unclassified_reported {
                eprintln!(
                    "ctxmux: terminal reply ownership could not be verified for some output; showing those bytes as a transcript"
                );
                self.unclassified_reported = true;
            }
            self.finish(output)?;
            return write_transcript(&chunk.data, output);
        };
        if !chunk.valid_terminal_query_ends(ends) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid terminal query completion offsets",
            ));
        }
        // Both lists were validated at the client boundary. Apply the edits
        // in original byte order, leaving a real ESC for the next sequence.
        let mut strings = projection
            .into_iter()
            .flat_map(|p| p.cancel_bytes.iter().copied())
            .peekable();
        let mut csi = ends.iter().map(|end| end - 1).peekable();
        let mut start = 0;
        while let Some(offset) = match (strings.peek(), csi.peek()) {
            (Some(a), Some(b)) if a < b => strings.next(),
            (_, Some(_)) => csi.next(),
            _ => strings.next(),
        } {
            let index =
                usize::try_from(offset - chunk.start_byte).expect("validated terminal offset");
            self.write_live(&chunk.data[start..index], output)?;
            self.write_live(b"\x18", output)?;
            start = index + usize::from(chunk.data[index] != 0x1b);
        }
        self.write_live(&chunk.data[start..], output)
    }

    pub(crate) fn write_live(&mut self, bytes: &[u8], output: &mut impl Write) -> io::Result<()> {
        let Some(carry) = &mut self.carry else {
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
                self.carry = None;
                return output.write_all(&bytes[offset + 1..]);
            }
        }
        carry.bytes.extend_from_slice(bytes);
        Ok(())
    }

    pub(crate) fn finish(&mut self, output: &mut impl Write) -> io::Result<()> {
        let Some(carry) = self.carry.take() else {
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

#[cfg(test)]
mod tests {
    use super::PendingCarry;

    #[test]
    fn native_projection_cancels_only_the_authorized_completion_and_preserves_raw() {
        let mut carry = PendingCarry::from_history(b"\x1b[6".to_vec());
        carry.use_native_replies();
        let original = ctxmux_protocol::OutputChunk {
            start_byte: 15,
            end_byte: 20,
            data: b"nX\x1b[c".to_vec(),
        };
        let mut display = Vec::new();
        carry
            .write_output(&original, Some(&[16, 20]), None, &mut display)
            .unwrap();
        assert_eq!(display, b"\x1b[6\x18X\x1b[\x18");
        assert_eq!(original.data, b"nX\x1b[c");
    }

    #[test]
    fn diagnostic_and_end_between_live_fragments_cannot_complete_historical_control() {
        let mut carry = PendingCarry::from_history(b"\x1b[".to_vec());
        let mut output = Vec::new();
        carry.write_live(b"0", &mut output).unwrap();
        assert!(output.is_empty());
        output.extend_from_slice(b"ctxmux: geometry changed\n");
        carry.write_live(b"c", &mut output).unwrap();
        assert_eq!(output, b"ctxmux: geometry changed\n\x1b[0c");

        let mut carry = PendingCarry::from_history(b"\x1b[".to_vec());
        let mut output = Vec::new();
        carry.write_live(b"0", &mut output).unwrap();
        carry.finish(&mut output).unwrap();
        assert_eq!(output, b"\x180");

        let mut carry = PendingCarry::from_history(b"\x1b[".to_vec());
        let mut output = Vec::new();
        carry.finish(&mut output).unwrap();
        assert!(output.is_empty());
    }

    #[test]
    fn split_unicode_cannot_reintroduce_c1_control() {
        let mut output = Vec::new();
        let mut carry = PendingCarry::from_history(b"\xc2".to_vec());
        carry.write_live(b"\x9bc", &mut output).unwrap();
        assert_eq!(output, "\u{fffd}c".as_bytes());

        let mut output = Vec::new();
        let mut carry = PendingCarry::from_history(b"\xe6\xb1".to_vec());
        carry.write_live(b"\x89", &mut output).unwrap();
        assert_eq!(output, "汉".as_bytes());
    }

    #[test]
    fn physical_seed_keeps_generated_controls_and_replaces_c1_in_older_peer_text() {
        let mut output = Vec::new();
        super::write_seed(
            "\x1b]0;title\u{9c}\u{9b}6n\x07\x1b[32m画面".as_bytes(),
            &mut output,
        )
        .unwrap();
        assert_eq!(
            output,
            "\x1b]0;title\u{fffd}\u{fffd}6n\x07\x1b[32m画面".as_bytes()
        );
    }

    #[test]
    fn replay_carry_excludes_completed_effects_and_keeps_supported_partial_sequences() {
        let cases: &[(&[u8], Option<&[u8]>)] = &[
            (b"\x1b[6n\x1b[6\r\n\x07", Some(b"\x1b[6")),
            (b"\x1b]10;?\x1b", Some(b"\x1b")),
            (b"\x1b]10;?\x1b\\", Some(b"")),
            (b"\x1bP$qm", Some(b"\x1bP$qm")),
            (b"\x1bP$qm\x1b", Some(b"\x1b")),
            (b"\x1b[1?;", None),
            (b"\xc3(", Some(b"")),
            (b"\xe6\xb1", Some(b"\xe6\xb1")),
        ];
        for (bytes, wanted) in cases {
            let mut parser = vt100::Parser::new(24, 80, 0);
            let mut carry = Some(Vec::new());
            for byte in *bytes {
                parser.process_tracking_carry(std::slice::from_ref(byte), &mut carry);
            }
            assert_eq!(carry.as_deref(), *wanted, "historical bytes {bytes:?}");
        }
    }

    #[test]
    fn only_the_unfinished_sequence_can_exhaust_its_carry_allowance() {
        for introducer in [b"\x1b[".as_slice(), b"\x1b]", b"\x1bPq"] {
            let mut parser = vt100::Parser::new(24, 80, 0);
            let mut carry = Some(Vec::new());
            parser.process_tracking_carry(introducer, &mut carry);
            parser.process_tracking_carry(&[b'1'; 4096], &mut carry);
            assert!(carry.is_none());
            parser.process_tracking_carry(b"\x1b[6", &mut carry);
            assert_eq!(carry.as_deref(), Some(b"\x1b[6".as_slice()));
        }
    }
}
