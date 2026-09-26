use core::num::NonZeroU64;

use super::{utf8, LexicalState, LiveOrigin, Parser, State, MAX_OSC_PARAMS, SGR_STATUS_REQUEST};

/// Borrowed lexical continuation for serialization at an exact parser cut.
#[derive(serde::Serialize)]
pub struct ParserCheckpointRef<'a>(Option<&'a LexicalState>);

/// Decoded lexical continuation. The receiving owner must also restore the
/// performer state produced by all preceding actions.
#[derive(serde::Deserialize)]
pub struct ParserCheckpoint(Option<LexicalState>);

/// Live provenance at the original owner's acknowledged output cut.
#[derive(serde::Serialize, serde::Deserialize)]
pub struct LiveOriginCheckpoint {
    output_end: u64,
    escape_end: Option<NonZeroU64>,
    sgr_escape_end: Option<NonZeroU64>,
}

impl Parser {
    /// Borrow unfinished decoder state without copying or reprocessing it.
    pub fn checkpoint(&self) -> ParserCheckpointRef<'_> {
        let lexical = if self.is_ground() {
            None
        } else {
            Some(&self.lexical)
        };
        ParserCheckpointRef(lexical)
    }

    /// Restore the exact parser cut without invoking any performer callbacks.
    pub fn from_checkpoint(checkpoint: ParserCheckpoint) -> Option<Self> {
        let Some(lexical) = checkpoint.0 else {
            return Some(Self::new());
        };
        if matches!(lexical.state, State::Anywhere | State::Ground)
            || lexical.intermediate_idx > lexical.intermediates.len()
            || !lexical.params.valid_checkpoint()
        {
            return None;
        }

        let ranges = lexical.osc_params.get(..lexical.osc_num_params)?;
        let mut end = 0;
        for &(start, next) in ranges {
            if start != end || next < start || next > lexical.osc_raw.len() {
                return None;
            }
            end = next;
        }
        if lexical.osc_awaiting_st && (!matches!(lexical.state, State::Escape) || ranges.is_empty())
        {
            return None;
        }

        let mut utf8_parser = utf8::Parser::new();
        let prefix = lexical.utf8_prefix.as_bytes()?;
        if matches!(lexical.state, State::Utf8) == prefix.is_empty() {
            return None;
        }
        let mut receiver = IncompleteUtf8::default();
        for &byte in prefix {
            utf8_parser.advance(&mut receiver, byte);
        }
        if receiver.emitted {
            return None;
        }

        Some(Self {
            lexical,
            utf8_parser,
        })
    }

    /// Capture only the coordinates needed to resume unfinished live strings.
    pub fn checkpoint_live_origin(
        &self,
        origin: &LiveOrigin,
        output_end: u64,
    ) -> Option<LiveOriginCheckpoint> {
        if origin.output_end != output_end {
            return None;
        }
        let escape_end = origin.osc_escape_end.or_else(|| {
            origin.escape_end.filter(|end| {
                (matches!(self.lexical.state, State::Escape) && end.get() == output_end)
                    || matches!(self.lexical.state, State::CsiEntry | State::CsiParam)
            })
        });
        let checkpoint = LiveOriginCheckpoint {
            output_end,
            escape_end,
            sgr_escape_end: origin.sgr_escape_end,
        };
        self.restore_live_origin(&checkpoint, output_end)?;
        Some(checkpoint)
    }

    /// Restore provenance only at the same acknowledged cut as the decoder.
    pub fn restore_live_origin(
        &self,
        checkpoint: &LiveOriginCheckpoint,
        output_end: u64,
    ) -> Option<LiveOrigin> {
        if checkpoint.output_end != output_end {
            return None;
        }
        let mut origin = LiveOrigin {
            output_end,
            ..Default::default()
        };
        if let Some(escape_end) = checkpoint.sgr_escape_end {
            let index = usize::try_from(output_end.checked_sub(escape_end.get())?.checked_sub(1)?).ok()?;
            if index >= SGR_STATUS_REQUEST.len() - 1
                || SGR_STATUS_REQUEST[index].1 != self.lexical.state
                || self.lexical.osc_awaiting_st
            {
                return None;
            }
            origin.sgr_escape_end = Some(escape_end);
        }
        let Some(escape_end) = checkpoint.escape_end else {
            return Some(origin);
        };
        let distance = output_end.checked_sub(escape_end.get())?;
        if distance == 0 {
            if !matches!(self.lexical.state, State::Escape) {
                return None;
            }
            origin.escape_end = Some(escape_end);
            return Some(origin);
        }

        if origin.sgr_escape_end.is_some() {
            return None;
        }
        if matches!(self.lexical.state, State::CsiEntry | State::CsiParam) {
            origin.escape_end = Some(escape_end);
            return Some(origin);
        }
        let lexical = &self.lexical;
        if matches!(lexical.state, State::Escape) && lexical.osc_awaiting_st {
            // OscEnd added the final field range when it consumed the terminator ESC.
            let &(_, end) = lexical
                .osc_params
                .get(lexical.osc_num_params.checked_sub(1)?)?;
            if end != lexical.osc_raw.len() {
                return None;
            }
            origin.escape_end = NonZeroU64::new(output_end);
        } else if !matches!(lexical.state, State::OscString)
            || lexical.osc_num_params >= MAX_OSC_PARAMS
        {
            return None;
        }
        let payload_len = u64::try_from(lexical.osc_raw.len()).ok()?;
        let fields = u64::try_from(lexical.osc_num_params).ok()?;
        // After the introducer ESC come ']', the buffered bytes, and the ranges
        // counted above. Each finalized range accounts for one separator or the terminator ESC.
        if distance != payload_len.checked_add(fields)?.checked_add(1)?
            || lexical
                .osc_raw
                .iter()
                .any(|&byte| byte < b' ' || byte == b';')
        {
            return None;
        }
        origin.osc_escape_end = Some(escape_end);
        Some(origin)
    }
}

/// At most three bytes can have arrived before a UTF-8 code point completes.
#[derive(Default, serde::Serialize, serde::Deserialize)]
pub(super) struct Utf8Prefix {
    bytes: [u8; 3],
    len: u8,
}

impl Utf8Prefix {
    pub(super) fn push(&mut self, byte: u8) {
        self.bytes[usize::from(self.len)] = byte;
        self.len += 1;
    }

    fn as_bytes(&self) -> Option<&[u8]> {
        self.bytes.get(..usize::from(self.len))
    }
}

#[derive(Default)]
struct IncompleteUtf8 {
    emitted: bool,
}

impl utf8::Receiver for IncompleteUtf8 {
    fn codepoint(&mut self, _: char) {
        self.emitted = true;
    }

    fn invalid_sequence(&mut self) {
        self.emitted = true;
    }
}
