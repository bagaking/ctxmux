//! Parser for implementing virtual terminal emulators
//!
//! [`Parser`] is implemented according to [Paul Williams' ANSI parser
//! state machine]. The state machine doesn't assign meaning to the parsed data
//! and is thus not itself sufficient for writing a terminal emulator. Instead,
//! it is expected that an implementation of [`Perform`] is provided which does
//! something useful with the parsed data. The [`Parser`] handles the book
//! keeping, and the [`Perform`] gets to simply handle actions.
//!
//! # Examples
//!
//! For an example of using the [`Parser`] please see the examples folder. The example included
//! there simply logs all the actions [`Perform`] does. One quick thing to see it in action is to
//! pipe `vim` into it
//!
//! ```sh
//! cargo build --release --example parselog
//! vim | target/release/examples/parselog
//! ```
//!
//! Just type `:q` to exit.
//!
//! # Differences from original state machine description
//!
//! * UTF-8 Support for Input
//! * OSC Strings can be terminated by 0x07
//! * Only supports 7-bit codes. Some 8-bit codes are still supported, but they no longer work in
//!   all states.
//!
//! [`Parser`]: struct.Parser.html
//! [`Perform`]: trait.Perform.html
//! [Paul Williams' ANSI parser state machine]: https://vt100.net/emu/dec_ansi_parser
#![deny(clippy::all, clippy::if_not_else, clippy::enum_glob_use)]
#![cfg_attr(all(feature = "nightly", test), feature(test))]
#![cfg_attr(feature = "no_std", no_std)]

use core::mem::MaybeUninit;
use core::num::NonZeroU64;
use core::ops::Range;

#[cfg(feature = "no_std")]
use arrayvec::ArrayVec;
use utf8parse as utf8;

#[cfg(feature = "serde")]
mod checkpoint;
mod definitions;
mod params;
mod table;

#[cfg(feature = "ansi")]
pub mod ansi;
#[cfg(feature = "serde")]
pub use checkpoint::{LiveOriginCheckpoint, ParserCheckpoint, ParserCheckpointRef};
pub use params::{Params, ParamsIter};

use definitions::{unpack, Action, State};

/// How a byte contributes to the unfinished lexical carry after this step.
/// A presentation consumer uses this to resume parsing without replaying
/// completed history or controls already applied to its screen.
pub enum CarryAction {
    Clear,
    Start,
    Append,
    Keep,
    Unavailable,
}

/// Original byte positions of in-progress live terminal strings. Discard
/// these positions before feeding historical bytes to the parser.
#[derive(Default)]
pub struct LiveOrigin {
    output_end: u64,
    escape_end: Option<NonZeroU64>,
    osc_escape_end: Option<NonZeroU64>,
    sgr_escape_end: Option<NonZeroU64>,
}

/// String actions observed on original live output.
pub enum LiveStringAction<'a> {
    Osc(&'a [&'a [u8]]),
    SgrStatus,
}

// The exact DECRQSS SGR request after its initial ESC. The state alongside
// each byte is the VTE decoder's required state after consuming that byte.
const SGR_STATUS_REQUEST: [(u8, State); 6] = [
    (b'P', State::DcsEntry),
    (b'$', State::DcsIntermediate),
    (b'q', State::DcsPassthrough),
    (b'm', State::DcsPassthrough),
    (0x1b, State::Escape),
    (b'\\', State::Ground),
];

impl LiveOrigin {
    /// Absolute position of the last contiguous live ESC introducer.
    pub fn escape_start(&self) -> Option<u64> {
        self.escape_end.map(|end| end.get() - 1)
    }

    fn advance_sgr_status(&mut self, byte: u8, state: State) -> Option<Range<u64>> {
        if (byte, state) == SGR_STATUS_REQUEST[0] {
            self.sgr_escape_end = self.escape_end.filter(|end| end.get() == self.output_end - 1);
            return None;
        }
        let escape_end = self.sgr_escape_end.take()?;
        let index = (self.output_end - escape_end.get() - 1) as usize;
        if SGR_STATUS_REQUEST.get(index) != Some(&(byte, state)) {
            return None;
        }
        if index + 1 == SGR_STATUS_REQUEST.len() {
            return Some((escape_end.get() - 1)..self.output_end);
        }
        self.sgr_escape_end = Some(escape_end);
        None
    }
}

const MAX_INTERMEDIATES: usize = 2;
const MAX_OSC_PARAMS: usize = 16;
/// Size of the vendored parser's bounded OSC payload buffer.
pub const MAX_OSC_RAW: usize = 1024;

struct VtUtf8Receiver<'a, P: Perform>(&'a mut P, &'a mut State);

impl<'a, P: Perform> utf8::Receiver for VtUtf8Receiver<'a, P> {
    fn codepoint(&mut self, c: char) {
        self.0.print(c);
        *self.1 = State::Ground;
    }

    fn invalid_sequence(&mut self) {
        self.0.print('�');
        *self.1 = State::Ground;
    }
}

/// Parser for raw _VTE_ protocol which delegates actions to a [`Perform`]
///
/// [`Perform`]: trait.Perform.html
#[derive(Default)]
pub struct Parser {
    lexical: LexicalState,
    utf8_parser: utf8::Parser,
}

// Decoder state owned by VTE, independent of terminal actions already applied.
#[derive(Default)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
struct LexicalState {
    state: State,
    intermediates: [u8; MAX_INTERMEDIATES],
    intermediate_idx: usize,
    #[cfg_attr(feature = "serde", serde(with = "params::checkpoint"))]
    params: Params,
    param: u16,
    #[cfg(feature = "no_std")]
    osc_raw: ArrayVec<u8, MAX_OSC_RAW>,
    #[cfg(not(feature = "no_std"))]
    osc_raw: Vec<u8>,
    osc_params: [(usize, usize); MAX_OSC_PARAMS],
    osc_num_params: usize,
    osc_awaiting_st: bool,
    ignoring: bool,
    #[cfg(feature = "serde")]
    utf8_prefix: checkpoint::Utf8Prefix,
}

impl Parser {
    /// Whether all preceding bytes ended at a complete protocol boundary.
    ///
    /// False includes an unfinished escape/control string and a partial UTF-8
    /// code point. A state-only checkpoint must not discard either carry.
    #[inline]
    pub fn is_ground(&self) -> bool {
        matches!(self.lexical.state, State::Ground)
    }

    /// Whether a live byte could still become part of an observed OSC.
    #[inline]
    pub fn has_pending_live_osc(&self, origin: &LiveOrigin) -> bool {
        origin.osc_escape_end.is_some()
            || (matches!(self.lexical.state, State::Escape)
                && origin.escape_end.map(NonZeroU64::get) == Some(origin.output_end))
    }

    /// Command and compact parameter bytes immediately before an OSC terminator.
    /// The caller decides which display operations it owns, even if subsequent
    /// bytes cancel the string and the live parser emits no action.
    pub fn pending_osc(&self) -> Option<(&[u8], &[u8])> {
        let lexical = &self.lexical;
        if !matches!(lexical.state, State::OscString) || lexical.osc_num_params == 0 {
            return None;
        }
        Some(lexical.osc_raw.split_at(lexical.osc_params[0].1))
    }

    /// Whether the last live byte is an ESC whose following byte decides
    /// ownership of a complete SGR status request.
    #[inline]
    pub fn has_pending_sgr_terminator(&self, origin: &LiveOrigin) -> bool {
        matches!(self.lexical.state, State::Escape)
            && origin.sgr_escape_end.is_some_and(|start| {
                origin.output_end - start.get() == (SGR_STATUS_REQUEST.len() - 1) as u64
            })
    }

    /// Create a new Parser
    pub fn new() -> Parser {
        Parser::default()
    }

    #[inline]
    fn params(&self) -> &Params {
        &self.lexical.params
    }

    #[inline]
    fn intermediates(&self) -> &[u8] {
        &self.lexical.intermediates[..self.lexical.intermediate_idx]
    }

    /// Advance the parser state
    ///
    /// Requires a [`Perform`] in case `byte` triggers an action
    ///
    /// [`Perform`]: trait.Perform.html
    #[inline]
    pub fn advance<P: Perform>(&mut self, performer: &mut P, byte: u8) {
        self.advance_inner::<P, false>(performer, byte, None);
    }

    #[inline]
    pub fn advance_tracking_carry<P: Perform>(
        &mut self,
        performer: &mut P,
        byte: u8,
    ) -> CarryAction {
        self.advance_inner::<P, true>(performer, byte, None).0
    }

    /// Advance one live byte at this absolute, exclusive output coordinate.
    /// Observe complete strings tracked from introducer to terminator. OSC
    /// parameters borrow the lexical buffer.
    #[inline]
    pub fn advance_tracking_strings<P: Perform>(
        &mut self,
        performer: &mut P,
        byte: u8,
        output_end: NonZeroU64,
        origin: &mut LiveOrigin,
        visit: impl FnOnce(Range<u64>, LiveStringAction<'_>),
    ) {
        let output_end = output_end.get();
        if origin.output_end != output_end - 1 {
            *origin = LiveOrigin::default();
        }
        origin.output_end = output_end;
        let (_, completed_osc) = self.advance_inner::<P, false>(performer, byte, Some(origin));
        if completed_osc {
            if let Some(escape_end) = origin.osc_escape_end.take() {
                let range = (escape_end.get() - 1)..output_end;
                self.with_osc_params(|params| visit(range, LiveStringAction::Osc(params)));
                return;
            }
        }
        if let Some(range) = origin.advance_sgr_status(byte, self.lexical.state) {
            visit(range, LiveStringAction::SgrStatus);
        }
    }

    #[inline]
    fn advance_inner<P: Perform, const TRACK_CARRY: bool>(
        &mut self,
        performer: &mut P,
        byte: u8,
        osc: Option<&mut LiveOrigin>,
    ) -> (CarryAction, bool) {
        // Utf8 characters are handled out-of-band.
        if let State::Utf8 = self.lexical.state {
            self.process_utf8::<P, false>(performer, byte);
            let carry = if TRACK_CARRY && !self.is_ground() {
                CarryAction::Append
            } else {
                CarryAction::Clear
            };
            return (carry, false);
        }

        // Handle state changes in the anywhere state before evaluating changes
        // for current state.
        let mut change = table::STATE_CHANGES[State::Anywhere as usize][byte as usize];

        if change == 0 {
            change = table::STATE_CHANGES[self.lexical.state as usize][byte as usize];
        }

        // Unpack into a state and action
        let (state, action) = unpack(change);
        let started_in_ground = TRACK_CARRY && self.is_ground();
        let completed_osc = self.perform_state_change(performer, state, action, byte, osc);
        let carry = if !TRACK_CARRY || self.is_ground() {
            CarryAction::Clear
        } else if started_in_ground || matches!(state, State::Escape) {
            // An ESC leaving OSC/DCS can already have affected a physical view.
            // Resume that escape without re-emitting the original string.
            CarryAction::Start
        } else if self.lexical.ignoring
            || matches!(
                self.lexical.state,
                State::CsiIgnore | State::DcsIgnore | State::SosPmApcString
            )
            || matches!((state, action), (State::Anywhere, Action::None))
        {
            CarryAction::Unavailable
        } else if matches!(action, Action::Execute | Action::Ignore) {
            CarryAction::Keep
        } else {
            CarryAction::Append
        };
        (carry, completed_osc)
    }

    #[inline]
    fn process_utf8<P, const START: bool>(&mut self, performer: &mut P, byte: u8)
    where
        P: Perform,
    {
        let mut receiver = VtUtf8Receiver(performer, &mut self.lexical.state);
        let utf8_parser = &mut self.utf8_parser;
        utf8_parser.advance(&mut receiver, byte);
        #[cfg(feature = "serde")]
        if START || matches!(self.lexical.state, State::Utf8) {
            self.lexical.utf8_prefix.push(byte);
        } else {
            self.lexical.utf8_prefix = checkpoint::Utf8Prefix::default();
        }
    }

    #[inline]
    fn perform_state_change<P: Perform>(
        &mut self,
        performer: &mut P,
        state: State,
        action: Action,
        byte: u8,
        mut osc: Option<&mut LiveOrigin>,
    ) -> bool {
        if matches!(self.lexical.state, State::Escape) && self.lexical.osc_awaiting_st {
            self.lexical.osc_awaiting_st = false;
            if byte == b'\\' {
                self.with_osc_params(|params| performer.osc_dispatch(params, false));
                self.lexical.state = State::Ground;
                return true;
            }
            if let Some(origin) = osc.as_mut() {
                origin.osc_escape_end = None;
            }
        }

        macro_rules! maybe_action {
            ($action:expr, $arg:expr) => {
                match $action {
                    Action::None => (),
                    action => {
                        self.perform_action(performer, action, $arg);
                    }
                }
            };
        }

        match state {
            State::Anywhere => {
                let dropped_byte = self.perform_action(performer, action, byte);
                if let Some(origin) = osc {
                    if dropped_byte && matches!(self.lexical.state, State::OscString) {
                        origin.osc_escape_end = None;
                    }
                }
                false
            }
            state => {
                let mut completed_osc = false;
                match self.lexical.state {
                    State::DcsPassthrough => {
                        self.perform_action(performer, Action::Unhook, byte);
                    }
                    State::OscString => {
                        self.lexical.osc_awaiting_st = byte == 0x1b;
                        if matches!(byte, 0x07 | 0x1b) {
                            self.perform_action(performer, Action::OscEnd, byte);
                            completed_osc = byte == 0x07;
                        }
                    }
                    _ => (),
                }

                maybe_action!(action, byte);

                match state {
                    State::CsiEntry | State::DcsEntry | State::Escape => {
                        self.perform_action(performer, Action::Clear, byte);
                    }
                    State::DcsPassthrough => {
                        self.perform_action(performer, Action::Hook, byte);
                    }
                    State::OscString => {
                        self.perform_action(performer, Action::OscStart, byte);
                    }
                    _ => (),
                }

                if let Some(origin) = osc {
                    match state {
                        State::Escape => {
                            origin.escape_end = NonZeroU64::new(origin.output_end);
                            if !self.lexical.osc_awaiting_st {
                                origin.osc_escape_end = None;
                            }
                        }
                        State::OscString => {
                            origin.osc_escape_end = origin
                                .escape_end
                                .filter(|end| end.get() == origin.output_end - 1);
                        }
                        _ if !completed_osc => origin.osc_escape_end = None,
                        _ => (),
                    }
                }

                // Assume the new state
                self.lexical.state = state;
                completed_osc
            }
        }
    }

    /// Borrow the finalized parameters without copying the OSC payload.
    #[inline]
    fn with_osc_params(&self, visit: impl FnOnce(&[&[u8]])) {
        let mut slices: [MaybeUninit<&[u8]>; MAX_OSC_PARAMS] =
            unsafe { MaybeUninit::uninit().assume_init() };

        for (i, slice) in slices
            .iter_mut()
            .enumerate()
            .take(self.lexical.osc_num_params)
        {
            let indices = self.lexical.osc_params[i];
            *slice = MaybeUninit::new(&self.lexical.osc_raw[indices.0..indices.1]);
        }

        unsafe {
            let num_params = self.lexical.osc_num_params;
            let params = &slices[..num_params] as *const [MaybeUninit<&[u8]>] as *const [&[u8]];
            visit(&*params);
        }
    }

    // Whether this action discarded a byte. An OSC's original range has
    // ownership only when the decoder retained every byte of its parameters.
    #[inline]
    fn perform_action<P: Perform>(&mut self, performer: &mut P, action: Action, byte: u8) -> bool {
        match action {
            Action::Print => performer.print(byte as char),
            Action::Execute => performer.execute(byte),
            Action::Hook => {
                if self.lexical.params.is_full() {
                    self.lexical.ignoring = true;
                } else {
                    self.lexical.params.push(self.lexical.param);
                }

                performer.hook(
                    self.params(),
                    self.intermediates(),
                    self.lexical.ignoring,
                    byte as char,
                );
            }
            Action::Put => performer.put(byte),
            Action::OscStart => {
                self.lexical.osc_raw.clear();
                self.lexical.osc_num_params = 0;
            }
            Action::OscPut => {
                #[cfg(feature = "no_std")]
                {
                    if self.lexical.osc_raw.is_full() {
                        return true;
                    }
                }

                let idx = self.lexical.osc_raw.len();

                // Param separator
                if byte == b';' {
                    let param_idx = self.lexical.osc_num_params;
                    match param_idx {
                        // Only process up to MAX_OSC_PARAMS
                        MAX_OSC_PARAMS => return true,

                        // First param is special - 0 to current byte index
                        0 => {
                            self.lexical.osc_params[param_idx] = (0, idx);
                        }

                        // All other params depend on previous indexing
                        _ => {
                            let prev = self.lexical.osc_params[param_idx - 1];
                            let begin = prev.1;
                            self.lexical.osc_params[param_idx] = (begin, idx);
                        }
                    }

                    self.lexical.osc_num_params += 1;
                    // The separator opens a new parameter that OscEnd cannot
                    // finalize when all slots have already been consumed.
                    return self.lexical.osc_num_params == MAX_OSC_PARAMS;
                }
                self.lexical.osc_raw.push(byte);
            }
            Action::OscEnd => {
                let param_idx = self.lexical.osc_num_params;
                let idx = self.lexical.osc_raw.len();

                match param_idx {
                    // Finish last parameter if not already maxed
                    MAX_OSC_PARAMS => (),

                    // First param is special - 0 to current byte index
                    0 => {
                        self.lexical.osc_params[param_idx] = (0, idx);
                        self.lexical.osc_num_params += 1;
                    }

                    // All other params depend on previous indexing
                    _ => {
                        let prev = self.lexical.osc_params[param_idx - 1];
                        let begin = prev.1;
                        self.lexical.osc_params[param_idx] = (begin, idx);
                        self.lexical.osc_num_params += 1;
                    }
                }
                if byte == 0x07 {
                    self.with_osc_params(|params| performer.osc_dispatch(params, true));
                } else {
                    self.with_osc_params(|params| performer.osc_escape(params));
                }
            }
            Action::Unhook => performer.unhook(),
            Action::CsiDispatch => {
                if self.lexical.params.is_full() {
                    self.lexical.ignoring = true;
                } else {
                    self.lexical.params.push(self.lexical.param);
                }

                performer.csi_dispatch(
                    self.params(),
                    self.intermediates(),
                    self.lexical.ignoring,
                    byte as char,
                );
            }
            Action::EscDispatch => {
                performer.esc_dispatch(self.intermediates(), self.lexical.ignoring, byte);
            }
            Action::Collect => {
                if self.lexical.intermediate_idx == MAX_INTERMEDIATES {
                    self.lexical.ignoring = true;
                } else {
                    self.lexical.intermediates[self.lexical.intermediate_idx] = byte;
                    self.lexical.intermediate_idx += 1;
                }
            }
            Action::Param => {
                if self.lexical.params.is_full() {
                    self.lexical.ignoring = true;
                    return true;
                }

                if byte == b';' {
                    self.lexical.params.push(self.lexical.param);
                    self.lexical.param = 0;
                } else if byte == b':' {
                    self.lexical.params.extend(self.lexical.param);
                    self.lexical.param = 0;
                } else {
                    // Continue collecting bytes into param
                    self.lexical.param = self.lexical.param.saturating_mul(10);
                    self.lexical.param = self.lexical.param.saturating_add((byte - b'0') as u16);
                }
            }
            Action::Clear => {
                // Reset everything on ESC/CSI/DCS entry
                self.lexical.intermediate_idx = 0;
                self.lexical.ignoring = false;
                self.lexical.param = 0;

                self.lexical.params.clear();
            }
            Action::BeginUtf8 => self.process_utf8::<P, true>(performer, byte),
            Action::Ignore => return true,
            Action::None => (),
        }
        false
    }
}

/// Performs actions requested by the Parser
///
/// Actions in this case mean, for example, handling a CSI escape sequence describing cursor
/// movement, or simply printing characters to the screen.
///
/// The methods on this type correspond to actions described in
/// http://vt100.net/emu/dec_ansi_parser. I've done my best to describe them in
/// a useful way in my own words for completeness, but the site should be
/// referenced if something isn't clear. If the site disappears at some point in
/// the future, consider checking archive.org.
pub trait Perform {
    /// Draw a character to the screen and update states.
    fn print(&mut self, _c: char) {}

    /// Execute a C0 or C1 control function.
    fn execute(&mut self, _byte: u8) {}

    /// Invoked when a final character arrives in first part of device control string.
    ///
    /// The control function should be determined from the private marker, final character, and
    /// execute with a parameter list. A handler should be selected for remaining characters in the
    /// string; the handler function should subsequently be called by `put` for every character in
    /// the control string.
    ///
    /// The `ignore` flag indicates that more than two intermediates arrived and
    /// subsequent characters were ignored.
    fn hook(&mut self, _params: &Params, _intermediates: &[u8], _ignore: bool, _action: char) {}

    /// Pass bytes as part of a device control string to the handle chosen in `hook`. C0 controls
    /// will also be passed to the handler.
    fn put(&mut self, _byte: u8) {}

    /// Called when a device control string is terminated.
    ///
    /// The previously selected handler should be notified that the DCS has
    /// terminated.
    fn unhook(&mut self) {}

    /// Dispatch an operating system command completed by BEL or ESC followed by `\\`.
    fn osc_dispatch(&mut self, _params: &[&[u8]], _bell_terminated: bool) {}

    /// Observe the first ESC after an OSC for presentation effects which
    /// emulators already apply at that byte. The command may still be
    /// incomplete or aborted. Device responses belong in `osc_dispatch`.
    fn osc_escape(&mut self, _params: &[&[u8]]) {}

    /// A final character has arrived for a CSI sequence
    ///
    /// The `ignore` flag indicates that either more than two intermediates arrived
    /// or the number of parameters exceeded the maximum supported length,
    /// and subsequent characters were ignored.
    fn csi_dispatch(
        &mut self,
        _params: &Params,
        _intermediates: &[u8],
        _ignore: bool,
        _action: char,
    ) {
    }

    /// The final character of an escape sequence has arrived.
    ///
    /// The `ignore` flag indicates that more than two intermediates arrived and
    /// subsequent characters were ignored.
    fn esc_dispatch(&mut self, _intermediates: &[u8], _ignore: bool, _byte: u8) {}
}

#[cfg(all(test, feature = "no_std"))]
#[macro_use]
extern crate std;

#[cfg(test)]
mod tests {
    use super::*;

    use std::vec::Vec;

    static OSC_BYTES: &[u8] = &[
        0x1b, 0x5d, // Begin OSC
        b'2', b';', b'j', b'w', b'i', b'l', b'm', b'@', b'j', b'w', b'i', b'l', b'm', b'-', b'd',
        b'e', b's', b'k', b':', b' ', b'~', b'/', b'c', b'o', b'd', b'e', b'/', b'a', b'l', b'a',
        b'c', b'r', b'i', b't', b't', b'y', 0x07, // End OSC
    ];

    #[derive(Default)]
    struct Dispatcher {
        dispatched: Vec<Sequence>,
        #[cfg(feature = "serde")]
        printed: Vec<char>,
    }

    #[derive(Debug, PartialEq, Eq)]
    enum Sequence {
        Osc(Vec<Vec<u8>>, bool),
        Csi(Vec<Vec<u16>>, Vec<u8>, bool, char),
        Esc(Vec<u8>, bool, u8),
        DcsHook(Vec<Vec<u16>>, Vec<u8>, bool, char),
        DcsPut(u8),
        DcsUnhook,
    }

    impl Perform for Dispatcher {
        #[cfg(feature = "serde")]
        fn print(&mut self, c: char) {
            self.printed.push(c);
        }

        fn osc_dispatch(&mut self, params: &[&[u8]], bell_terminated: bool) {
            let params = params.iter().map(|p| p.to_vec()).collect();
            self.dispatched.push(Sequence::Osc(params, bell_terminated));
        }

        fn csi_dispatch(&mut self, params: &Params, intermediates: &[u8], ignore: bool, c: char) {
            let params = params.iter().map(|subparam| subparam.to_vec()).collect();
            let intermediates = intermediates.to_vec();
            self.dispatched
                .push(Sequence::Csi(params, intermediates, ignore, c));
        }

        fn esc_dispatch(&mut self, intermediates: &[u8], ignore: bool, byte: u8) {
            let intermediates = intermediates.to_vec();
            self.dispatched
                .push(Sequence::Esc(intermediates, ignore, byte));
        }

        fn hook(&mut self, params: &Params, intermediates: &[u8], ignore: bool, c: char) {
            let params = params.iter().map(|subparam| subparam.to_vec()).collect();
            let intermediates = intermediates.to_vec();
            self.dispatched
                .push(Sequence::DcsHook(params, intermediates, ignore, c));
        }

        fn put(&mut self, byte: u8) {
            self.dispatched.push(Sequence::DcsPut(byte));
        }

        fn unhook(&mut self) {
            self.dispatched.push(Sequence::DcsUnhook);
        }
    }

    #[cfg(feature = "serde")]
    #[test]
    fn checkpoints_resume_at_every_byte_without_replaying_actions() {
        let input = b"\x1b[?6n\x1b[38:2::4:5:6m\x1b[1?ignored\x1b]11;?\x1b\\\
            \x1b]2;title\x07\x1bP1;2qdata\x1b\\\x1b_ignored\x9c\xf0\x9f\x98\x80\xe0\x80\x1b[6n";
        for cut in 0..=input.len() {
            let mut original = Parser::new();
            let mut dispatcher = Dispatcher::default();
            for &byte in &input[..cut] {
                original.advance(&mut dispatcher, byte);
            }

            let saved = serde_json::to_vec(&original.checkpoint()).unwrap();
            let snapshot = serde_json::from_slice(&saved).unwrap();
            let mut resumed = Parser::from_checkpoint(snapshot).unwrap();
            assert_eq!(resumed.is_ground(), original.is_ground(), "cut {cut}");

            let mut expected = Dispatcher::default();
            let mut actual = Dispatcher::default();
            for &byte in &input[cut..] {
                original.advance(&mut expected, byte);
                resumed.advance(&mut actual, byte);
            }
            assert_eq!(actual.dispatched, expected.dispatched, "cut {cut}");
            assert_eq!(actual.printed, expected.printed, "cut {cut}");
            assert_eq!(resumed.is_ground(), original.is_ground(), "cut {cut}");
        }
    }

    #[cfg(feature = "serde")]
    #[test]
    fn invalid_checkpoint_is_rejected_before_dispatch() {
        let mut parser = Parser::new();
        let mut dispatcher = Dispatcher::default();
        for &byte in b"\x1b]11;?\x1b" {
            parser.advance(&mut dispatcher, byte);
        }
        let saved = serde_json::to_value(parser.checkpoint()).unwrap();
        let mut bad = saved.clone();
        bad["osc_params"][0][1] = 10000.into();
        assert!(Parser::from_checkpoint(serde_json::from_value(bad).unwrap()).is_none());
        let mut bad = saved.clone();
        bad["params"]["len"] = (params::MAX_PARAMS + 1).into();
        assert!(Parser::from_checkpoint(serde_json::from_value(bad).unwrap()).is_none());
        let mut bad = saved;
        bad["state"] = "Utf8".into();
        bad["osc_awaiting_st"] = false.into();
        bad["utf8_prefix"]["bytes"][0] = b'x'.into();
        bad["utf8_prefix"]["len"] = 1.into();
        assert!(Parser::from_checkpoint(serde_json::from_value(bad).unwrap()).is_none());
    }

    #[test]
    fn parse_osc() {
        let mut dispatcher = Dispatcher::default();
        let mut parser = Parser::new();

        for byte in OSC_BYTES {
            parser.advance(&mut dispatcher, *byte);
        }

        assert_eq!(dispatcher.dispatched.len(), 1);
        match &dispatcher.dispatched[0] {
            Sequence::Osc(params, _) => {
                assert_eq!(params.len(), 2);
                assert_eq!(params[0], &OSC_BYTES[2..3]);
                assert_eq!(params[1], &OSC_BYTES[4..(OSC_BYTES.len() - 1)]);
            },
            _ => panic!("expected osc sequence"),
        }
    }

    #[test]
    fn parse_empty_osc() {
        let mut dispatcher = Dispatcher::default();
        let mut parser = Parser::new();

        for byte in &[0x1b, 0x5d, 0x07] {
            parser.advance(&mut dispatcher, *byte);
        }

        assert_eq!(dispatcher.dispatched.len(), 1);
        match &dispatcher.dispatched[0] {
            Sequence::Osc(..) => (),
            _ => panic!("expected osc sequence"),
        }
    }

    #[test]
    fn parse_osc_max_params() {
        let params = ";".repeat(params::MAX_PARAMS + 1);
        let input = format!("\x1b]{}\x1b\\", &params[..]).into_bytes();
        let mut dispatcher = Dispatcher::default();
        let mut parser = Parser::new();

        for byte in input {
            parser.advance(&mut dispatcher, byte);
        }

        assert_eq!(dispatcher.dispatched.len(), 1);
        match &dispatcher.dispatched[0] {
            Sequence::Osc(params, _) => {
                assert_eq!(params.len(), MAX_OSC_PARAMS);
                assert!(params.iter().all(Vec::is_empty));
            },
            _ => panic!("expected osc sequence"),
        }
    }

    #[test]
    fn osc_bell_terminated() {
        static INPUT: &[u8] = b"\x1b]11;ff/00/ff\x07";
        let mut dispatcher = Dispatcher::default();
        let mut parser = Parser::new();

        for byte in INPUT {
            parser.advance(&mut dispatcher, *byte);
        }

        assert_eq!(dispatcher.dispatched.len(), 1);
        match &dispatcher.dispatched[0] {
            Sequence::Osc(_, true) => (),
            _ => panic!("expected osc with bell terminator"),
        }
    }

    #[test]
    fn osc_c0_st_terminated() {
        let mut dispatcher = Dispatcher::default();
        let mut parser = Parser::new();

        for byte in b"\x1b]11;?\x1b" {
            parser.advance(&mut dispatcher, *byte);
        }
        assert!(dispatcher.dispatched.is_empty());
        assert!(!parser.is_ground());

        parser.advance(&mut dispatcher, b'\\');
        assert_eq!(
            dispatcher.dispatched,
            [Sequence::Osc(vec![b"11".to_vec(), b"?".to_vec()], false)]
        );
        assert!(parser.is_ground());
    }

    #[test]
    fn osc_cancellation_leaves_no_dispatch_and_allows_the_next_command() {
        let cancellations: &[&[u8]] =
            &[b"\x18", b"\x1a", b"\x1b\x18", b"\x1b\x1a", b"\x1b[6n", b"\x1b\x1b\\", b"\x1b\r\\"];
        for cancellation in cancellations {
            let mut dispatcher = Dispatcher::default();
            let mut parser = Parser::new();
            for byte in b"\x1b]11;?".iter().chain(*cancellation) {
                parser.advance(&mut dispatcher, *byte);
            }
            assert!(parser.is_ground(), "cancellation {cancellation:?}");
            assert!(
                dispatcher.dispatched.iter().all(|sequence| !matches!(sequence, Sequence::Osc(..))),
                "cancellation {cancellation:?} unexpectedly dispatched OSC"
            );
            if *cancellation == b"\x1b[6n" {
                assert_eq!(
                    dispatcher.dispatched,
                    [Sequence::Csi(vec![vec![6]], vec![], false, 'n')]
                );
            }

            let prior = dispatcher.dispatched.len();
            for byte in b"\x1b]10;?\x07" {
                parser.advance(&mut dispatcher, *byte);
            }
            assert_eq!(
                dispatcher.dispatched[prior..],
                [Sequence::Osc(vec![b"10".to_vec(), b"?".to_vec()], true)]
            );
        }
    }

    #[test]
    fn parse_osc_with_utf8_arguments() {
        static INPUT: &[u8] = &[
            0x0d, 0x1b, 0x5d, 0x32, 0x3b, 0x65, 0x63, 0x68, 0x6f, 0x20, 0x27, 0xc2, 0xaf, 0x5c,
            0x5f, 0x28, 0xe3, 0x83, 0x84, 0x29, 0x5f, 0x2f, 0xc2, 0xaf, 0x27, 0x20, 0x26, 0x26,
            0x20, 0x73, 0x6c, 0x65, 0x65, 0x70, 0x20, 0x31, 0x07,
        ];
        let mut dispatcher = Dispatcher::default();
        let mut parser = Parser::new();

        for byte in INPUT {
            parser.advance(&mut dispatcher, *byte);
        }

        assert_eq!(dispatcher.dispatched.len(), 1);
        match &dispatcher.dispatched[0] {
            Sequence::Osc(params, _) => {
                assert_eq!(params[0], &[b'2']);
                assert_eq!(params[1], &INPUT[5..(INPUT.len() - 1)]);
            },
            _ => panic!("expected osc sequence"),
        }
    }

    #[test]
    fn osc_containing_string_terminator() {
        static INPUT: &[u8] = b"\x1b]2;\xe6\x9c\xab\x1b\\";
        let mut dispatcher = Dispatcher::default();
        let mut parser = Parser::new();

        for byte in INPUT {
            parser.advance(&mut dispatcher, *byte);
        }

        assert_eq!(dispatcher.dispatched.len(), 1);
        match &dispatcher.dispatched[0] {
            Sequence::Osc(params, _) => {
                assert_eq!(params[1], &INPUT[4..(INPUT.len() - 2)]);
            },
            _ => panic!("expected osc sequence"),
        }
    }

    #[test]
    fn exceed_max_buffer_size() {
        static NUM_BYTES: usize = MAX_OSC_RAW + 100;
        static INPUT_START: &[u8] = &[0x1b, b']', b'5', b'2', b';', b's'];
        static INPUT_END: &[u8] = &[b'\x07'];

        let mut dispatcher = Dispatcher::default();
        let mut parser = Parser::new();

        // Create valid OSC escape
        for byte in INPUT_START {
            parser.advance(&mut dispatcher, *byte);
        }

        // Exceed max buffer size
        for _ in 0..NUM_BYTES {
            parser.advance(&mut dispatcher, b'a');
        }

        // Terminate escape for dispatch
        for byte in INPUT_END {
            parser.advance(&mut dispatcher, *byte);
        }

        assert_eq!(dispatcher.dispatched.len(), 1);
        match &dispatcher.dispatched[0] {
            Sequence::Osc(params, _) => {
                assert_eq!(params.len(), 2);
                assert_eq!(params[0], b"52");

                #[cfg(not(feature = "no_std"))]
                assert_eq!(params[1].len(), NUM_BYTES + INPUT_END.len());

                #[cfg(feature = "no_std")]
                assert_eq!(params[1].len(), MAX_OSC_RAW - params[0].len());
            },
            _ => panic!("expected osc sequence"),
        }
    }

    #[test]
    fn parse_csi_max_params() {
        // This will build a list of repeating '1;'s
        // The length is MAX_PARAMS - 1 because the last semicolon is interpreted
        // as an implicit zero, making the total number of parameters MAX_PARAMS
        let params = "1;".repeat(params::MAX_PARAMS - 1);
        let input = format!("\x1b[{}p", &params[..]).into_bytes();

        let mut dispatcher = Dispatcher::default();
        let mut parser = Parser::new();

        for byte in input {
            parser.advance(&mut dispatcher, byte);
        }

        assert_eq!(dispatcher.dispatched.len(), 1);
        match &dispatcher.dispatched[0] {
            Sequence::Csi(params, _, ignore, _) => {
                assert_eq!(params.len(), params::MAX_PARAMS);
                assert!(!ignore);
            },
            _ => panic!("expected csi sequence"),
        }
    }

    #[test]
    fn parse_csi_params_ignore_long_params() {
        // This will build a list of repeating '1;'s
        // The length is MAX_PARAMS because the last semicolon is interpreted
        // as an implicit zero, making the total number of parameters MAX_PARAMS + 1
        let params = "1;".repeat(params::MAX_PARAMS);
        let input = format!("\x1b[{}p", &params[..]).into_bytes();

        let mut dispatcher = Dispatcher::default();
        let mut parser = Parser::new();

        for byte in input {
            parser.advance(&mut dispatcher, byte);
        }

        assert_eq!(dispatcher.dispatched.len(), 1);
        match &dispatcher.dispatched[0] {
            Sequence::Csi(params, _, ignore, _) => {
                assert_eq!(params.len(), params::MAX_PARAMS);
                assert!(ignore);
            },
            _ => panic!("expected csi sequence"),
        }
    }

    #[test]
    fn parse_csi_params_trailing_semicolon() {
        let mut dispatcher = Dispatcher::default();
        let mut parser = Parser::new();

        for byte in b"\x1b[4;m" {
            parser.advance(&mut dispatcher, *byte);
        }

        assert_eq!(dispatcher.dispatched.len(), 1);
        match &dispatcher.dispatched[0] {
            Sequence::Csi(params, ..) => assert_eq!(params, &[[4], [0]]),
            _ => panic!("expected csi sequence"),
        }
    }

    #[test]
    fn parse_csi_params_leading_semicolon() {
        // Create dispatcher and check state
        let mut dispatcher = Dispatcher::default();
        let mut parser = Parser::new();

        for byte in b"\x1b[;4m" {
            parser.advance(&mut dispatcher, *byte);
        }

        assert_eq!(dispatcher.dispatched.len(), 1);
        match &dispatcher.dispatched[0] {
            Sequence::Csi(params, ..) => assert_eq!(params, &[[0], [4]]),
            _ => panic!("expected csi sequence"),
        }
    }

    #[test]
    fn parse_long_csi_param() {
        // The important part is the parameter, which is (i64::MAX + 1)
        static INPUT: &[u8] = b"\x1b[9223372036854775808m";
        let mut dispatcher = Dispatcher::default();
        let mut parser = Parser::new();

        for byte in INPUT {
            parser.advance(&mut dispatcher, *byte);
        }

        assert_eq!(dispatcher.dispatched.len(), 1);
        match &dispatcher.dispatched[0] {
            Sequence::Csi(params, ..) => assert_eq!(params, &[[std::u16::MAX as u16]]),
            _ => panic!("expected csi sequence"),
        }
    }

    #[test]
    fn csi_reset() {
        static INPUT: &[u8] = b"\x1b[3;1\x1b[?1049h";
        let mut dispatcher = Dispatcher::default();
        let mut parser = Parser::new();

        for byte in INPUT {
            parser.advance(&mut dispatcher, *byte);
        }

        assert_eq!(dispatcher.dispatched.len(), 1);
        match &dispatcher.dispatched[0] {
            Sequence::Csi(params, intermediates, ignore, _) => {
                assert_eq!(intermediates, &[b'?']);
                assert_eq!(params, &[[1049]]);
                assert!(!ignore);
            },
            _ => panic!("expected csi sequence"),
        }
    }

    #[test]
    fn csi_subparameters() {
        static INPUT: &[u8] = b"\x1b[38:2:255:0:255;1m";
        let mut dispatcher = Dispatcher::default();
        let mut parser = Parser::new();

        for byte in INPUT {
            parser.advance(&mut dispatcher, *byte);
        }

        assert_eq!(dispatcher.dispatched.len(), 1);
        match &dispatcher.dispatched[0] {
            Sequence::Csi(params, intermediates, ignore, _) => {
                assert_eq!(params, &[vec![38, 2, 255, 0, 255], vec![1]]);
                assert!(intermediates.is_empty());
                assert!(!ignore);
            },
            _ => panic!("expected csi sequence"),
        }
    }

    #[test]
    fn parse_dcs_max_params() {
        let params = "1;".repeat(params::MAX_PARAMS + 1);
        let input = format!("\x1bP{}p", &params[..]).into_bytes();
        let mut dispatcher = Dispatcher::default();
        let mut parser = Parser::new();

        for byte in input {
            parser.advance(&mut dispatcher, byte);
        }

        assert_eq!(dispatcher.dispatched.len(), 1);
        match &dispatcher.dispatched[0] {
            Sequence::DcsHook(params, _, ignore, _) => {
                assert_eq!(params.len(), params::MAX_PARAMS);
                assert!(params.iter().all(|param| param == &[1]));
                assert!(ignore);
            },
            _ => panic!("expected dcs sequence"),
        }
    }

    #[test]
    fn dcs_reset() {
        static INPUT: &[u8] = b"\x1b[3;1\x1bP1$tx\x9c";
        let mut dispatcher = Dispatcher::default();
        let mut parser = Parser::new();

        for byte in INPUT {
            parser.advance(&mut dispatcher, *byte);
        }

        assert_eq!(dispatcher.dispatched.len(), 3);
        match &dispatcher.dispatched[0] {
            Sequence::DcsHook(params, intermediates, ignore, _) => {
                assert_eq!(intermediates, &[b'$']);
                assert_eq!(params, &[[1]]);
                assert!(!ignore);
            },
            _ => panic!("expected dcs sequence"),
        }
        assert_eq!(dispatcher.dispatched[1], Sequence::DcsPut(b'x'));
        assert_eq!(dispatcher.dispatched[2], Sequence::DcsUnhook);
    }

    #[test]
    fn parse_dcs() {
        static INPUT: &[u8] = b"\x1bP0;1|17/ab\x9c";
        let mut dispatcher = Dispatcher::default();
        let mut parser = Parser::new();

        for byte in INPUT {
            parser.advance(&mut dispatcher, *byte);
        }

        assert_eq!(dispatcher.dispatched.len(), 7);
        match &dispatcher.dispatched[0] {
            Sequence::DcsHook(params, _, _, c) => {
                assert_eq!(params, &[[0], [1]]);
                assert_eq!(c, &'|');
            },
            _ => panic!("expected dcs sequence"),
        }
        for (i, byte) in b"17/ab".iter().enumerate() {
            assert_eq!(dispatcher.dispatched[1 + i], Sequence::DcsPut(*byte));
        }
        assert_eq!(dispatcher.dispatched[6], Sequence::DcsUnhook);
    }

    #[test]
    fn intermediate_reset_on_dcs_exit() {
        static INPUT: &[u8] = b"\x1bP=1sZZZ\x1b+\x5c";
        let mut dispatcher = Dispatcher::default();
        let mut parser = Parser::new();

        for byte in INPUT {
            parser.advance(&mut dispatcher, *byte);
        }

        assert_eq!(dispatcher.dispatched.len(), 6);
        match &dispatcher.dispatched[5] {
            Sequence::Esc(intermediates, ..) => assert_eq!(intermediates, &[b'+']),
            _ => panic!("expected esc sequence"),
        }
    }

    #[test]
    fn esc_reset() {
        static INPUT: &[u8] = b"\x1b[3;1\x1b(A";
        let mut dispatcher = Dispatcher::default();
        let mut parser = Parser::new();

        for byte in INPUT {
            parser.advance(&mut dispatcher, *byte);
        }

        assert_eq!(dispatcher.dispatched.len(), 1);
        match &dispatcher.dispatched[0] {
            Sequence::Esc(intermediates, ignore, byte) => {
                assert_eq!(intermediates, &[b'(']);
                assert_eq!(*byte, b'A');
                assert!(!ignore);
            },
            _ => panic!("expected esc sequence"),
        }
    }

    #[test]
    fn params_buffer_filled_with_subparam() {
        static INPUT: &[u8] = b"\x1b[::::::::::::::::::::::::::::::::x\x1b";
        let mut dispatcher = Dispatcher::default();
        let mut parser = Parser::new();

        for byte in INPUT {
            parser.advance(&mut dispatcher, *byte);
        }

        assert_eq!(dispatcher.dispatched.len(), 1);
        match &dispatcher.dispatched[0] {
            Sequence::Csi(params, intermediates, ignore, c) => {
                assert!(intermediates.is_empty());
                assert_eq!(params, &[[0; 32]]);
                assert_eq!(c, &'x');
                assert!(ignore);
            },
            _ => panic!("expected csi sequence"),
        }
    }
}

#[cfg(all(feature = "nightly", test))]
mod bench {
    extern crate std;
    extern crate test;

    use super::*;

    use test::{black_box, Bencher};

    static VTE_DEMO: &[u8] = include_bytes!("../tests/demo.vte");

    struct BenchDispatcher;
    impl Perform for BenchDispatcher {
        fn print(&mut self, c: char) {
            black_box(c);
        }

        fn execute(&mut self, byte: u8) {
            black_box(byte);
        }

        fn hook(&mut self, params: &Params, intermediates: &[u8], ignore: bool, c: char) {
            black_box((params, intermediates, ignore, c));
        }

        fn put(&mut self, byte: u8) {
            black_box(byte);
        }

        fn osc_dispatch(&mut self, params: &[&[u8]], bell_terminated: bool) {
            black_box((params, bell_terminated));
        }

        fn csi_dispatch(&mut self, params: &Params, intermediates: &[u8], ignore: bool, c: char) {
            black_box((params, intermediates, ignore, c));
        }

        fn esc_dispatch(&mut self, intermediates: &[u8], ignore: bool, byte: u8) {
            black_box((intermediates, ignore, byte));
        }
    }

    #[bench]
    fn testfile(b: &mut Bencher) {
        b.iter(|| {
            let mut dispatcher = BenchDispatcher;
            let mut parser = Parser::new();

            for byte in VTE_DEMO {
                parser.advance(&mut dispatcher, *byte);
            }
        });
    }

    #[bench]
    fn state_changes(b: &mut Bencher) {
        let input = b"\x1b]2;X\x1b\\ \x1b[0m \x1bP0@\x1b\\";
        b.iter(|| {
            let mut dispatcher = BenchDispatcher;
            let mut parser = Parser::new();

            for _ in 0..1_000 {
                for byte in input {
                    parser.advance(&mut dispatcher, *byte);
                }
            }
        });
    }
}
