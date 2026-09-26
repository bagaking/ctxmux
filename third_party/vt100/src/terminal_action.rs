use std::ops::Range;

use crate::DeviceQuery;

/// A terminal action observed at the original parser completion byte.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TerminalAction<'a> {
    DeviceQuery {
        start_output_byte: Option<u64>,
        end_output_byte: u64,
        query: DeviceQuery,
    },
    SgrStatus {
        output_range: Range<u64>,
    },
    Osc {
        output_range: Range<u64>,
        action: OscAction<'a>,
    },
}

/// Complete OSC commands recognized for live ownership. Payloads borrow the
/// parser's OSC buffer and are available only during the callback.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OscAction<'a> {
    /// Operations on the foreground and background slots, in that order.
    /// OSC 10 can address both slots, and OSC 11 addresses the background.
    /// Nonempty slots must be queries or supported hexadecimal colors. OSC
    /// 110 and 111 reset their respective slots and take no nonempty argument.
    DefaultColors([Option<DefaultColorAction>; 2]),
    /// The designated consumer decides whether to authorize, decode or write
    /// the payload. Empty content can represent clearing a selection.
    ClipboardWrite {
        selection: &'a [u8],
        encoded: &'a [u8],
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DefaultColorAction {
    Query,
    Set([u8; 3]),
    Reset,
}

pub fn classify<'a>(params: &[&'a [u8]]) -> Option<OscAction<'a>> {
    use DefaultColorAction::{Query, Reset, Set};

    let slots: [&[u8]; 2] = match params {
        [b"10", foreground] => [foreground, b""],
        [b"10", foreground, background] => [foreground, background],
        [b"11", background] => [b"", background],
        [b"110"] | [b"110", b""] => {
            return Some(OscAction::DefaultColors([Some(Reset), None]));
        }
        [b"111"] | [b"111", b""] => {
            return Some(OscAction::DefaultColors([None, Some(Reset)]));
        }
        [b"52", selection, encoded]
            if *encoded != b"?" && selection.iter().chain(*encoded).all(u8::is_ascii_graphic) =>
        {
            return Some(OscAction::ClipboardWrite { selection, encoded });
        }
        _ => return None,
    };

    let mut actions = [None; 2];
    for (action, value) in actions.iter_mut().zip(slots) {
        *action = match value {
            b"" => None,
            b"?" => Some(Query),
            color => Some(Set(parse_rgb(color)?)),
        };
    }
    actions
        .iter()
        .any(Option::is_some)
        .then_some(OscAction::DefaultColors(actions))
}

fn parse_rgb(bytes: &[u8]) -> Option<[u8; 3]> {
    fn hex(part: &[u8]) -> Option<u32> {
        if !(1..=4).contains(&part.len()) || !part.iter().all(u8::is_ascii_hexdigit) {
            return None;
        }
        u32::from_str_radix(std::str::from_utf8(part).ok()?, 16).ok()
    }

    if let Some(digits) = bytes.strip_prefix(b"#") {
        let width = digits.len() / 3;
        if !matches!(digits.len(), 3 | 6 | 9 | 12) {
            return None;
        }
        let channel = |part: &[u8]| {
            let value = hex(part)?;
            // The hash form left-aligns its bits and discards bits below u8.
            let value = if width == 1 {
                value << 4
            } else {
                value >> (4 * (width - 2))
            };
            u8::try_from(value).ok()
        };
        return Some([
            channel(&digits[..width])?,
            channel(&digits[width..2 * width])?,
            channel(&digits[2 * width..])?,
        ]);
    }
    if !bytes.get(..4)?.eq_ignore_ascii_case(b"rgb:") {
        return None;
    }
    let mut parts = bytes[4..].split(|byte| *byte == b'/');
    let [red, green, blue] = [parts.next()?, parts.next()?, parts.next()?];
    let width = red.len();
    if green.len() != width || blue.len() != width || parts.next().is_some() {
        return None;
    }
    let channel = |part: &[u8]| {
        let value = hex(part)?;
        // The rgb form scales its stated precision to the nearest u8.
        let maximum = (1 << (4 * width)) - 1;
        u8::try_from((255 * value + maximum / 2) / maximum).ok()
    };
    Some([channel(red)?, channel(green)?, channel(blue)?])
}
