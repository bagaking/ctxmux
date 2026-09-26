use std::num::NonZeroU64;

use crate::TerminalAction;

/// A query recognized by the actual terminal parser, before any later byte
/// can change the screen. Cursor coordinates are zero-based.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeviceQuery {
    DeviceStatus,
    CursorPosition { row: u16, col: u16 },
    PrivateCursorPosition { row: u16, col: u16 },
    PrimaryAttributes,
    SecondaryAttributes,
}

/// A parser for terminal output which produces an in-memory representation of
/// the terminal contents.
pub struct Parser {
    parser: vte::Parser,
    screen: crate::screen::Screen,
    live_origin: vte::LiveOrigin,
}

/// Exact screen and unfinished lexical state at a Native owner cut.
/// The live codec also carries terminal string provenance.
#[cfg(feature = "native-checkpoint")]
#[derive(serde::Serialize, serde::Deserialize)]
pub struct NativeParserCheckpoint<S = crate::Screen, L = vte::ParserCheckpoint> {
    screen: S,
    lexical: L,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    live_origin: Option<vte::LiveOriginCheckpoint>,
}

/// A basic VT restore seed, written to a fresh terminal at this source grid.
///
/// Contains actual normal scrollback, both screens when alternate is active,
/// current cursor/rendition, margins/origin and the supported input modes.
/// This is not a serialization of unsupported extensions or parser carry.
#[derive(Clone, Debug)]
pub struct BasicCheckpoint {
    pub rows: u16,
    pub cols: u16,
    pub restore_bytes: Vec<u8>,
}

/// Declared geometry required to restore retained alternate cells before the
/// public emulator is resized to the actual source view. This is emulator
/// geometry, never permission to resize a user's physical terminal.
#[derive(Clone, Debug)]
pub struct BasicRestoreGeometryCheckpoint {
    pub source_rows: u16,
    pub source_cols: u16,
    pub restore: BasicCheckpoint,
    pub final_bytes: Vec<u8>,
    /// Temporary consumer history retention required to evict the encoder's
    /// predecessor after setting the first retained row's incoming wrap flag.
    /// Restore the consumer's original policy immediately after seed bytes.
    pub restore_scrollback_rows: Option<usize>,
}

impl BasicRestoreGeometryCheckpoint {
    /// Restore a terminal whose geometry is known and which has received no output.
    #[must_use]
    pub fn empty(rows: u16, cols: u16) -> Self {
        Self {
            source_rows: rows,
            source_cols: cols,
            restore: BasicCheckpoint {
                rows,
                cols,
                restore_bytes: b"\x1bc".to_vec(),
            },
            final_bytes: Vec::new(),
            restore_scrollback_rows: None,
        }
    }
}

/// Native saved-row coordinates at the same cut as a Basic VT seed. The
/// normal coordinate counts from the start of retained history. The
/// alternate coordinate counts from its first row.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SavedCursorRows {
    pub normal_row: usize,
    pub alternate_row: usize,
    pub normal_history_rows: usize,
}

impl Parser {
    /// Borrow the original screen and capture its bounded lexical state.
    #[cfg(feature = "native-checkpoint")]
    #[must_use]
    pub fn native_checkpoint(&self) -> Option<impl serde::Serialize + '_> {
        self.native_checkpoint_with_origin(None)
    }

    /// Capture the original live parser and its string provenance at this output cut.
    #[cfg(feature = "native-checkpoint")]
    #[must_use]
    pub fn native_live_checkpoint(&self, output_end: u64) -> Option<impl serde::Serialize + '_> {
        let origin = self
            .parser
            .checkpoint_live_origin(&self.live_origin, output_end)?;
        self.native_checkpoint_with_origin(Some(origin))
    }

    #[cfg(feature = "native-checkpoint")]
    fn native_checkpoint_with_origin(
        &self,
        live_origin: Option<vte::LiveOriginCheckpoint>,
    ) -> Option<impl serde::Serialize + '_> {
        self.screen
            .valid_native_geometry()
            .then(|| NativeParserCheckpoint {
                screen: &self.screen,
                lexical: self.parser.checkpoint(),
                live_origin,
            })
    }

    /// Restore the lexical state without dispatching bytes or restoring string provenance.
    #[cfg(feature = "native-checkpoint")]
    #[must_use]
    pub fn from_native_checkpoint(checkpoint: NativeParserCheckpoint) -> Option<Self> {
        let mut parser = Self::from_native_screen_checkpoint(checkpoint.screen)?;
        parser.parser = vte::Parser::from_checkpoint(checkpoint.lexical)?;
        Some(parser)
    }

    /// Resume the original live parser after checking the exact output cut.
    #[cfg(feature = "native-checkpoint")]
    #[must_use]
    pub fn from_native_live_checkpoint(
        mut checkpoint: NativeParserCheckpoint,
        output_end: u64,
    ) -> Option<Self> {
        let origin = checkpoint.live_origin.take()?;
        let mut parser = Self::from_native_checkpoint(checkpoint)?;
        parser.live_origin = parser.parser.restore_live_origin(&origin, output_end)?;
        Some(parser)
    }

    /// Borrow the original screen state for the private Native checkpoint at
    /// a complete parse boundary. Replay any partial sequence from original
    /// output after this cut.
    #[cfg(feature = "native-checkpoint")]
    #[must_use]
    pub fn native_screen_checkpoint(&self) -> Option<&crate::Screen> {
        self.is_ground().then_some(&self.screen)
    }

    /// Start lexical dispatch at the ground boundary of a matching private
    /// Native checkpoint. Reject invalid screen geometry before dispatch can
    /// use it. The owner separately verifies the source and replay fence.
    #[cfg(feature = "native-checkpoint")]
    #[must_use]
    pub fn from_native_screen_checkpoint(mut screen: crate::Screen) -> Option<Self> {
        if !screen.valid_native_geometry() {
            return None;
        }
        screen.device_query = None;
        Some(Self {
            parser: vte::Parser::new(),
            screen,
            live_origin: vte::LiveOrigin::default(),
        })
    }

    /// Decode the two phases of an existing Basic VT restore seed. The
    /// temporary history policy applies only while decoding the prefix.
    #[must_use]
    pub fn from_basic_restore(
        restore_size: (u16, u16),
        source_size: (u16, u16),
        history: usize,
        restore_history: Option<usize>,
        prefix: &[u8],
        suffix: &[u8],
    ) -> Option<Self> {
        let mut parser = Self::new(
            restore_size.0,
            restore_size.1,
            restore_history.unwrap_or(history),
        );
        parser.process(prefix);
        if !parser.is_ground() {
            return None;
        }
        if restore_history.is_some() {
            parser.set_scrollback_limit(history);
        }
        if restore_size != source_size {
            parser.set_size(source_size.0, source_size.1);
        }
        parser.process(suffix);
        parser.is_ground().then_some(parser)
    }

    /// Whether the parser has no unfinished control sequence or UTF-8 input.
    #[must_use]
    pub fn is_ground(&self) -> bool {
        self.parser.is_ground()
    }

    /// Whether the latest live bytes can still begin or complete an OSC action.
    #[must_use]
    pub fn has_pending_live_osc(&self) -> bool {
        self.parser.has_pending_live_osc(&self.live_origin)
    }

    /// Export the supported basic VT state only at a complete parse boundary.
    ///
    /// The caller owns the byte/resize fence and byte-zero provenance. A parser
    /// created from an arbitrary suffix does not acquire that provenance here.
    #[must_use]
    pub fn basic_checkpoint(&self) -> Option<BasicCheckpoint> {
        self.is_ground().then(|| {
            let (rows, cols) = self.screen.size();
            BasicCheckpoint {
                rows,
                cols,
                restore_bytes: self.screen.basic_restore_formatted(),
            }
        })
    }

    #[must_use]
    pub fn basic_restore_geometry_checkpoint(&self) -> Option<BasicRestoreGeometryCheckpoint> {
        self.is_ground().then(|| {
            let (source_rows, source_cols) = self.screen.size();
            let restored = self.screen.restore_geometry();
            let (rows, cols) = restored.size();
            BasicRestoreGeometryCheckpoint {
                final_bytes: self.screen.basic_final_restore_formatted(),
                restore_scrollback_rows: restored.restore_scrollback_budget(),
                source_rows,
                source_cols,
                restore: BasicCheckpoint {
                    rows,
                    cols,
                    restore_bytes: restored.basic_restore_formatted(),
                },
            }
        })
    }

    /// Capture latent saved rows for the Native owner at a complete seed
    /// boundary. A presentation seed can only address visible rows.
    #[must_use]
    pub fn saved_cursor_rows(&self) -> Option<SavedCursorRows> {
        self.is_ground().then(|| self.screen.saved_cursor_rows())
    }

    /// Restore saved rows on the original seed geometry before replaying its
    /// source tail. A foreign or truncated history cannot use these addresses.
    pub fn restore_saved_cursor_rows(&mut self, rows: SavedCursorRows) -> bool {
        self.is_ground() && self.screen.restore_saved_cursor_rows(rows)
    }

    /// Creates a new terminal parser of the given size and with the given
    /// amount of scrollback.
    #[must_use]
    pub fn new(rows: u16, cols: u16, scrollback_len: usize) -> Self {
        Self {
            parser: vte::Parser::new(),
            screen: crate::screen::Screen::new(crate::grid::Size { rows, cols }, scrollback_len),
            live_origin: vte::LiveOrigin::default(),
        }
    }

    /// Processes the contents of the given byte string, and updates the
    /// in-memory terminal state.
    pub fn process(&mut self, bytes: &[u8]) {
        if !bytes.is_empty() {
            self.live_origin = vte::LiveOrigin::default();
        }
        for byte in bytes {
            self.parser.advance(&mut self.screen, *byte);
        }
    }

    /// Advance the live parser and report each supported query's exclusive
    /// end within this input. The caller owns all reply side effects.
    pub fn process_with_device_queries(
        &mut self,
        bytes: &[u8],
        mut visit: impl FnMut(usize, DeviceQuery),
    ) {
        self.screen.device_query = None;
        if !bytes.is_empty() {
            self.live_origin = vte::LiveOrigin::default();
        }
        for (offset, byte) in bytes.iter().copied().enumerate() {
            self.parser.advance(&mut self.screen, byte);
            if let Some(query) = self.screen.device_query.take() {
                visit(offset + 1, query);
            }
        }
    }

    /// Advance contiguous, original live output and report actions at their
    /// absolute completion positions. String ranges span the introducer to
    /// the terminator, across live calls. Replay can restore the screen and
    /// lexical state without supplying live provenance. The caller owns side effects.
    /// Returns original ESC and BEL positions to cancel in physical views.
    pub fn process_with_terminal_actions(
        &mut self,
        bytes: &[u8],
        output_start: u64,
        mut visit: impl FnMut(TerminalAction<'_>),
    ) -> Vec<u64> {
        let mut cancels = Vec::new();
        if bytes.is_empty() {
            return cancels;
        }
        let Some(output_end) = u64::try_from(bytes.len())
            .ok()
            .and_then(|len| output_start.checked_add(len))
        else {
            self.process(bytes);
            return cancels;
        };
        self.screen.device_query = None;
        for (output_byte, &byte) in (output_start..output_end).zip(bytes) {
            // A view can act on ESC before the source has completed ST.
            // Suppress its copy now. Only the live parser may commit an effect.
            if matches!(byte, 0x07 | 0x1b)
                && self.parser.pending_osc().is_some_and(|(command, payload)| {
                    let code = command.iter().position(|c| *c != b'0').map_or(command, |i| &command[i..]);
                    code == b"52" || (matches!(code, b"10" | b"11") && payload.contains(&b'?'))
                })
            {
                cancels.push(output_byte);
            }
            let position = NonZeroU64::MIN.saturating_add(output_byte);
            self.parser.advance_tracking_strings(
                &mut self.screen,
                byte,
                position,
                &mut self.live_origin,
                |output_range, action| match action {
                    vte::LiveStringAction::Osc(params) => {
                        if let Some(action) = crate::terminal_action::classify(params) {
                            visit(TerminalAction::Osc {
                                output_range,
                                action,
                            });
                        }
                    }
                    vte::LiveStringAction::SgrStatus => {
                        visit(TerminalAction::SgrStatus { output_range });
                    }
                },
            );
            if byte == 0x1b && self.parser.has_pending_sgr_terminator(&self.live_origin) {
                cancels.push(output_byte);
            }
            if let Some(query) = self.screen.device_query.take() {
                visit(TerminalAction::DeviceQuery {
                    start_output_byte: self.live_origin.escape_start(),
                    end_output_byte: position.get(),
                    query,
                });
            }
        }
        cancels
    }

    /// Apply a contiguous source tail and carry only the unfinished lexical
    /// bytes needed to continue it on a freshly painted terminal. A carry
    /// outside the consumer's storage allowance is unknown until it ends.
    pub fn process_tracking_carry(&mut self, bytes: &[u8], carry: &mut Option<Vec<u8>>) {
        if !bytes.is_empty() {
            self.live_origin = vte::LiveOrigin::default();
        }
        for byte in bytes.iter().copied() {
            match self.parser.advance_tracking_carry(&mut self.screen, byte) {
                vte::CarryAction::Clear => carry.get_or_insert_with(Vec::new).clear(),
                vte::CarryAction::Start => {
                    carry.get_or_insert_with(Vec::new).clear();
                    push_carry(carry, byte);
                }
                vte::CarryAction::Append => push_carry(carry, byte),
                vte::CarryAction::Keep => (),
                vte::CarryAction::Unavailable => *carry = None,
            }
        }
    }

    /// Resizes the terminal.
    pub fn set_size(&mut self, rows: u16, cols: u16) {
        self.screen.set_size(rows, cols);
    }

    /// Returns the current normal-history retention policy in rows.
    #[must_use]
    pub fn scrollback_limit(&self) -> usize {
        self.screen.normal_scrollback_limit()
    }

    /// Changes normal-history retention policy, returning the number of rows
    /// evicted by this operation. This is distinct from selecting a view offset.
    /// A restore consumer can reinstate its original policy after the seed's
    /// temporary predecessor has been evicted.
    pub fn set_scrollback_limit(&mut self, limit: usize) -> usize {
        self.screen.set_scrollback_limit(limit)
    }

    /// Scrolls to the given position in the scrollback.
    ///
    /// This position indicates the offset from the top of the screen, and
    /// should be `0` to put the normal screen in view.
    ///
    /// This affects the return values of methods called on `parser.screen()`:
    /// for instance, `parser.screen().cell(0, 0)` will return the top left
    /// corner of the screen after taking the scrollback offset into account.
    /// It does not affect `parser.process()` at all.
    ///
    /// The value given will be clamped to the actual size of the scrollback.
    pub fn set_scrollback(&mut self, rows: usize) {
        self.screen.set_scrollback(rows);
    }

    /// Returns a reference to a `Screen` object containing the terminal
    /// state.
    #[must_use]
    pub fn screen(&self) -> &crate::screen::Screen {
        &self.screen
    }
}

fn push_carry(carry: &mut Option<Vec<u8>>, byte: u8) {
    if let Some(bytes) = carry {
        // Fund one pending control prefix up to the vendored parser's OSC
        // buffer size. A physical projection cannot recreate opaque strings
        // just by allocating another copy of an arbitrarily long raw tail.
        if bytes.len() >= vte::MAX_OSC_RAW || bytes.try_reserve(1).is_err() {
            *carry = None;
        } else {
            bytes.push(byte);
        }
    }
}

impl Default for Parser {
    /// Returns a parser with dimensions 80x24 and no scrollback.
    fn default() -> Self {
        Self::new(24, 80, 0)
    }
}

impl std::io::Write for Parser {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.process(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::{DeviceQuery, Parser, TerminalAction};
    use crate::{DefaultColorAction, OscAction};

    #[test]
    fn live_actions_keep_original_ranges_and_order_at_every_split() {
        let foreground = b"\x1b]10;#369;?\x07";
        let csi = b"\x1b[6n";
        let clipboard = b"\x1b]52;c;YQ==\x1b\\";
        let prefix = b"ok";
        let middle = b"o";
        let bytes = [prefix.as_slice(), foreground, middle, csi, clipboard, b"z"].concat();
        let base = 300u64;
        let foreground_start = base + u64::try_from(prefix.len()).unwrap();
        let foreground_end = foreground_start + u64::try_from(foreground.len()).unwrap();
        let csi_end = foreground_end + u64::try_from(middle.len() + csi.len()).unwrap();
        let clipboard_end = csi_end + u64::try_from(clipboard.len()).unwrap();
        let expected = [
            TerminalAction::Osc {
                output_range: foreground_start..foreground_end,
                action: OscAction::DefaultColors([
                    Some(DefaultColorAction::Set([0x30, 0x60, 0x90])),
                    Some(DefaultColorAction::Query),
                ]),
            },
            TerminalAction::DeviceQuery {
                start_output_byte: Some(csi_end - 4),
                end_output_byte: csi_end,
                query: DeviceQuery::CursorPosition { row: 0, col: 3 },
            },
            TerminalAction::Osc {
                output_range: csi_end..clipboard_end,
                action: OscAction::ClipboardWrite {
                    selection: b"c",
                    encoded: b"YQ==",
                },
            },
        ];

        for split in 0..=bytes.len() {
            let mut parser = Parser::default();
            let mut expected = expected.iter();
            let mut observe = |action: TerminalAction<'_>| {
                assert_eq!(&action, expected.next().unwrap(), "split {split}");
            };
            parser.process_with_terminal_actions(&bytes[..split], base, &mut observe);
            parser.process_with_terminal_actions(
                &bytes[split..],
                base + u64::try_from(split).unwrap(),
                &mut observe,
            );
            assert!(expected.next().is_none(), "split {split}");
            assert_eq!(parser.screen().contents(), "okoz");
            assert!(!parser.has_pending_live_osc());
        }
    }

    #[test]
    fn live_osc_completes_only_at_bel_or_final_backslash() {
        let mut parser = Parser::default();
        let bytes = b"\x1b]11;rgb:1/7/f\x1b";
        for (offset, byte) in bytes.iter().enumerate() {
            parser.process_with_terminal_actions(
                std::slice::from_ref(byte),
                u64::try_from(offset).unwrap(),
                |action| panic!("unfinished live action {action:?}"),
            );
            assert!(parser.has_pending_live_osc());
        }
        parser.set_size(25, 81);
        let end = u64::try_from(bytes.len()).unwrap();
        let mut observed = 0;
        parser.process_with_terminal_actions(b"\\", end, |action| {
            observed += 1;
            assert_eq!(
                action,
                TerminalAction::Osc {
                    output_range: 0..end + 1,
                    action: OscAction::DefaultColors([
                        None,
                        Some(DefaultColorAction::Set([0x11, 0x77, 0xff])),
                    ]),
                }
            );
        });
        assert_eq!(observed, 1);
        assert!(!parser.has_pending_live_osc());

        let resets = [b"\x1b]110\x07".as_slice(), b"\x1b]111;\x07"];
        let mut offset = end + 1;
        for (slot, command) in resets.into_iter().enumerate() {
            let next = offset + u64::try_from(command.len()).unwrap();
            let mut slots = [None; 2];
            slots[slot] = Some(DefaultColorAction::Reset);
            parser.process_with_terminal_actions(command, offset, |action| {
                observed += 1;
                assert_eq!(
                    action,
                    TerminalAction::Osc {
                        output_range: offset..next,
                        action: OscAction::DefaultColors(slots),
                    }
                );
            });
            offset = next;
        }
        assert_eq!(observed, 3);
    }

    #[test]
    fn incomplete_or_invalid_osc_never_claims_a_live_range() {
        let invalid: &[&[u8]] = &[
            b"\x1b]11;?\x18",
            b"\x1b]11;?\x1a",
            b"\x1b]11;?\x1b\x18",
            b"\x1b]11;?\x1b\x1a",
            b"\x1b]11;?\x1b[A",
            b"\x1b]11;?\x1b\x1b\\",
            b"\x1b]11;?\x1b\x0d\\",
            b"\x1b]1\x001;?\x07",
            b"\x1b\x00]11;?\x07",
            b"\x9d11;?\x07",
            b"\x1b]52;c;YQ==\x9c\x07",
            b"\x1b]52;c;?\x07",
            b"\x1b]52;c\x07",
            b"\x1b]52;c;YQ==;extra\x07",
            b"\x1b]10;?;?;?\x07",
            b"\x1b]10;?;named-color\x07",
            b"\x1b]11;?;?\x07",
            b"\x1b]110;extra\x07",
        ];
        let oversized = [
            b"\x1b]52;c;".as_slice(),
            &vec![b'a'; vte::MAX_OSC_RAW],
            b"\x1b\\",
        ]
        .concat();
        for command in invalid.iter().copied().chain([oversized.as_slice()]) {
            let mut parser = Parser::default();
            for (index, byte) in command.iter().enumerate() {
                parser.process_with_terminal_actions(
                    std::slice::from_ref(byte),
                    u64::try_from(index).unwrap(),
                    |action| panic!("invalid OSC {command:?} yielded {action:?}"),
                );
            }
            assert!(!parser.has_pending_live_osc(), "{command:?}");
            let valid = b"\x1b]52;;\x07";
            let start = u64::try_from(command.len()).unwrap();
            let mut observed = 0;
            parser.process_with_terminal_actions(valid, start, |action| {
                observed += 1;
                assert_eq!(
                    action,
                    TerminalAction::Osc {
                        output_range: start..start + u64::try_from(valid.len()).unwrap(),
                        action: OscAction::ClipboardWrite {
                            selection: b"",
                            encoded: b"",
                        },
                    }
                );
            });
            assert_eq!(observed, 1);
        }
    }

    #[test]
    fn historical_bytes_and_gaps_do_not_authorize_live_completion() {
        let bytes = b"\x1b]52;c;YQ==\x1b\\";
        for split in 1..=bytes.len() {
            let mut parser = Parser::default();
            parser.process(&bytes[..split]);
            assert!(!parser.has_pending_live_osc());
            parser.process_with_terminal_actions(
                &bytes[split..],
                u64::try_from(split).unwrap(),
                |action| panic!("historical prefix yielded {action:?}, split {split}"),
            );
        }

        let prefix = b"\x1b]11;?";
        let mut parser = Parser::default();
        parser.process_with_terminal_actions(prefix, 30, |action| {
            panic!("unfinished live action {action:?}");
        });
        let next = 30 + u64::try_from(prefix.len()).unwrap();
        parser.process_with_terminal_actions(b"\x07", next + 1, |action| {
            panic!("output gap yielded {action:?}");
        });
        assert!(!parser.has_pending_live_osc());

        parser.process_with_terminal_actions(prefix, 90, |action| {
            panic!("unfinished live action {action:?}");
        });
        parser.process_tracking_carry(b"\x1b", &mut Some(Vec::new()));
        parser.process_with_terminal_actions(
            b"\\",
            90 + u64::try_from(prefix.len()).unwrap() + 1,
            |action| panic!("historical terminator prefix yielded {action:?}"),
        );
        assert!(!parser.has_pending_live_osc());
    }

    #[cfg(feature = "native-checkpoint")]
    #[test]
    fn live_checkpoint_completes_an_osc_once_from_every_split() {
        let start = 70;
        let expected = OscAction::DefaultColors([None, Some(DefaultColorAction::Query)]);
        for bytes in [b"\x1b]11;?\x07".as_slice(), b"\x1b]11;?\x1b\\"] {
            for split in 1..bytes.len() {
                let mut parser = Parser::default();
                parser.process_with_terminal_actions(&bytes[..split], start, |action| {
                    panic!("unfinished live action {action:?} at split {split}");
                });
                let cut = start + u64::try_from(split).unwrap();
                assert!(parser.has_pending_live_osc());
                let checkpoint =
                    serde_json::to_vec(&parser.native_live_checkpoint(cut).unwrap()).unwrap();
                let mut resumed = Parser::from_native_live_checkpoint(
                    serde_json::from_slice(&checkpoint).unwrap(),
                    cut,
                )
                .unwrap();
                assert!(resumed.has_pending_live_osc());
                let end = start + u64::try_from(bytes.len()).unwrap();
                let mut actions = 0;
                resumed.process_with_terminal_actions(&bytes[split..], cut, |action| {
                    actions += 1;
                    assert_eq!(
                        action,
                        TerminalAction::Osc {
                            output_range: start..end,
                            action: expected,
                        }
                    );
                });
                assert_eq!(actions, 1);
                assert!(!resumed.has_pending_live_osc());
                assert!(resumed.is_ground());

                let mut replayed =
                    Parser::from_native_checkpoint(serde_json::from_slice(&checkpoint).unwrap())
                        .unwrap();
                assert!(!replayed.has_pending_live_osc());
                replayed.process_with_terminal_actions(&bytes[split..], cut, |action| {
                    panic!("lexical restore yielded live action {action:?} at split {split}");
                });
                assert!(replayed.is_ground());
            }
        }
    }

    #[cfg(feature = "native-checkpoint")]
    #[test]
    fn live_checkpoint_rejects_missing_or_inconsistent_provenance() {
        let mut parser = Parser::default();
        let prefix = b"\x1b]11;?\x1b";
        let start = 70;
        let cut = start + u64::try_from(prefix.len()).unwrap();
        parser.process_with_terminal_actions(prefix, start, |action| {
            panic!("unfinished live action {action:?}");
        });
        assert!(parser.native_live_checkpoint(cut - 1).is_none());
        let state = serde_json::to_value(parser.native_live_checkpoint(cut).unwrap()).unwrap();
        assert!(Parser::from_native_live_checkpoint(
            serde_json::from_value(state.clone()).unwrap(),
            cut + 1,
        )
        .is_none());

        let lexical_only = serde_json::to_value(parser.native_checkpoint().unwrap()).unwrap();
        assert!(lexical_only.get("live_origin").is_none());
        assert!(Parser::from_native_live_checkpoint(
            serde_json::from_value(lexical_only).unwrap(),
            cut,
        )
        .is_none());

        let mut bad_range = state.clone();
        bad_range["live_origin"]["escape_end"] = serde_json::json!(start + 2);
        assert!(Parser::from_native_live_checkpoint(
            serde_json::from_value(bad_range).unwrap(),
            cut,
        )
        .is_none());

        let mut bad_lexical = state;
        bad_lexical["lexical"] = serde_json::Value::Null;
        assert!(Parser::from_native_live_checkpoint(
            serde_json::from_value(bad_lexical).unwrap(),
            cut,
        )
        .is_none());
    }

    #[cfg(feature = "native-checkpoint")]
    #[test]
    fn live_cut_after_historical_osc_preserves_only_the_live_escape() {
        let mut parser = Parser::default();
        let history = b"\x1b]11;?";
        parser.process(history);
        let escape_start = u64::try_from(history.len()).unwrap();
        parser.process_with_terminal_actions(b"\x1b", escape_start, |action| {
            panic!("unfinished live action {action:?}");
        });
        let cut = escape_start + 1;
        let state = serde_json::to_vec(&parser.native_live_checkpoint(cut).unwrap()).unwrap();
        let mut resumed =
            Parser::from_native_live_checkpoint(serde_json::from_slice(&state).unwrap(), cut)
                .unwrap();
        resumed.process_with_terminal_actions(b"\\", cut, |action| {
            panic!("historical OSC yielded live action {action:?}");
        });
        assert!(resumed.is_ground());

        let mut resumed =
            Parser::from_native_live_checkpoint(serde_json::from_slice(&state).unwrap(), cut)
                .unwrap();
        let suffix = b"]11;?\x07";
        let mut actions = 0;
        resumed.process_with_terminal_actions(suffix, cut, |action| {
            actions += 1;
            assert_eq!(
                action,
                TerminalAction::Osc {
                    output_range: escape_start..cut + u64::try_from(suffix.len()).unwrap(),
                    action: OscAction::DefaultColors([None, Some(DefaultColorAction::Query)]),
                }
            );
        });
        assert_eq!(actions, 1);
    }

    #[test]
    fn title_survives_the_physical_replay_seam_without_replaying_the_osc() {
        let mut parser = Parser::default();
        let mut carry = Some(Vec::new());
        parser.process_tracking_carry(b"\x1b]2;visible\x1b", &mut carry);
        assert_eq!(parser.screen().title(), "visible");
        assert_eq!(carry.as_deref(), Some(b"\x1b".as_slice()));
        assert!(parser.basic_checkpoint().is_none());

        parser.process_tracking_carry(b"\\\x1b]2;discard\x18", &mut carry);
        assert_eq!(parser.screen().title(), "visible");
        assert_eq!(carry.as_deref(), Some(b"".as_slice()));
        assert!(parser.basic_checkpoint().is_some());
    }
}
