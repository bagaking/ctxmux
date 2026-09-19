use super::{utf8, LexicalState, Parser, State};

/// Borrowed lexical continuation for serialization at an exact parser cut.
#[derive(serde::Serialize)]
pub struct ParserCheckpointRef<'a>(Option<&'a LexicalState>);

/// Decoded lexical continuation. The receiving owner must also restore the
/// performer state produced by all preceding actions.
#[derive(serde::Deserialize)]
pub struct ParserCheckpoint(Option<LexicalState>);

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
