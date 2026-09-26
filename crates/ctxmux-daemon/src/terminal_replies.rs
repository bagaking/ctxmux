//! Encode terminal replies for the original PTY input owner.

use std::{io::Write as _, ops::Range};

use ctxmux_protocol::{TerminalDefaultColors, TerminalReplyProfile, TerminalReplyProjection};
use serde::{Deserialize, Serialize};
use vt100::{DefaultColorAction, DeviceQuery};

use crate::native_control::TerminalReplyTurn;

pub(crate) enum LiveReply {
    Device {
        source_start: Option<u64>,
        source_end: u64,
        query: DeviceQuery,
    },
    SgrStatus {
        source: Range<u64>,
    },
    Colors {
        source: Range<u64>,
        colors: [Option<[u8; 3]>; 2],
    },
}

pub(crate) fn admit_live(
    replies: Vec<LiveReply>,
    turn: &mut TerminalReplyTurn<'_>,
    profile: TerminalReplyProfile,
    end_byte: u64,
    cancel_bytes: Vec<u64>,
) -> (Vec<u64>, Option<TerminalReplyProjection>) {
    let ends = replies
        .into_iter()
        .filter_map(|reply| match reply {
            LiveReply::Device {
                source_start,
                source_end,
                query,
            } => {
                let bytes = encode_device_reply(profile, query)?;
                turn.admit(source_end, source_start, bytes);
                Some(source_end)
            }
            LiveReply::SgrStatus { source } => {
                turn.admit(source.end, Some(source.start), SGR_STATUS_REPLY.to_vec());
                None
            }
            LiveReply::Colors { source, colors } => {
                turn.admit(source.end, Some(source.start), encode_color_reply(colors));
                None
            }
        })
        .collect();
    turn.advance(end_byte);
    let projection = (!cancel_bytes.is_empty()).then_some(TerminalReplyProjection { cancel_bytes });
    (ends, projection)
}

pub(crate) fn encode_device_reply(
    profile: TerminalReplyProfile,
    query: DeviceQuery,
) -> Option<Vec<u8>> {
    use DeviceQuery::{
        CursorPosition, PrimaryAttributes, PrivateCursorPosition, SecondaryAttributes,
    };
    use TerminalReplyProfile::{NativeDsrDa, XtermSixelIdentity, XtermSixelWithDefaultColors};

    match (profile, query) {
        (_, DeviceQuery::DeviceStatus) => Some(b"\x1b[0n".to_vec()),
        (_, CursorPosition { row, col }) => {
            Some(format!("\x1b[{};{}R", u32::from(row) + 1, u32::from(col) + 1).into_bytes())
        }
        (XtermSixelWithDefaultColors(_), PrivateCursorPosition { row, col }) => {
            Some(format!("\x1b[?{};{}R", u32::from(row) + 1, u32::from(col) + 1).into_bytes())
        }
        (NativeDsrDa, PrimaryAttributes) => Some(b"\x1b[?1;2c".to_vec()),
        (_, PrivateCursorPosition { .. }) | (NativeDsrDa, SecondaryAttributes) => None,
        (XtermSixelIdentity | XtermSixelWithDefaultColors(_), PrimaryAttributes) => {
            Some(b"\x1b[?62;4;9;22c".to_vec())
        }
        (XtermSixelIdentity | XtermSixelWithDefaultColors(_), SecondaryAttributes) => {
            Some(b"\x1b[>0;276;0c".to_vec())
        }
    }
}

// Matches the selected xterm presentation: it returns default SGR even if styled.
pub(crate) const SGR_STATUS_REPLY: &[u8] = b"\x1bP1$r0m\x1b\\";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub(crate) struct DefaultColors {
    host: [[u8; 3]; 2],
    overrides: [Option<[u8; 3]>; 2],
}

impl DefaultColors {
    pub(crate) const fn new(host: [[u8; 3]; 2]) -> Self {
        Self {
            host,
            overrides: [None; 2],
        }
    }

    pub(crate) fn set_host(&mut self, colors: TerminalDefaultColors) -> TerminalDefaultColors {
        self.host = [colors.foreground, colors.background];
        self.effective()
    }

    pub(crate) fn effective(self) -> TerminalDefaultColors {
        TerminalDefaultColors {
            foreground: self.effective_slot(0),
            background: self.effective_slot(1),
        }
    }

    fn effective_slot(self, slot: usize) -> [u8; 3] {
        self.overrides[slot].unwrap_or(self.host[slot])
    }

    pub(crate) fn accept(
        &mut self,
        actions: [Option<DefaultColorAction>; 2],
    ) -> [Option<[u8; 3]>; 2] {
        let mut reply = [None; 2];
        for (slot, action) in actions.into_iter().enumerate() {
            match action {
                Some(DefaultColorAction::Set(color)) => self.overrides[slot] = Some(color),
                Some(DefaultColorAction::Reset) => self.overrides[slot] = None,
                Some(DefaultColorAction::Query) => reply[slot] = Some(self.effective_slot(slot)),
                None => {}
            }
        }
        reply
    }
}

pub(crate) fn encode_color_reply(colors: [Option<[u8; 3]>; 2]) -> Vec<u8> {
    let mut reply = Vec::new();
    for (slot, color) in colors.into_iter().enumerate() {
        if let Some([r, g, b]) = color {
            write!(
                reply,
                "\x1b]{};rgb:{r:02x}{r:02x}/{g:02x}{g:02x}/{b:02x}{b:02x}\x1b\\",
                slot + 10
            )
            .expect("writes to a vector do not fail");
        }
    }
    reply
}
