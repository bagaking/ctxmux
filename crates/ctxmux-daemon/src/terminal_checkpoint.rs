//! One derived terminal model, ordered by the Run's existing output lock.

use ctxmux_protocol::{
    OutputReplay, RunId, TerminalCheckpointHeader, TerminalCheckpointUnavailableReason as Reason,
    TerminalContinuation, TerminalDefaultColors, TerminalReadPosition, TerminalReplayPart,
    TerminalResize, TerminalSize, visit_terminal_replay_tail,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::terminal_replies::{DefaultColors, LiveReply};

/// VT state is derived from the original bytes. A library unwind invalidates that
/// one model; it must not unwind the shared PTY owner or decide a child's lifecycle.
pub(crate) fn derive_terminal<T>(derive: impl FnOnce() -> T) -> Option<T> {
    crate::diagnostics::catch_native_unwind(std::panic::AssertUnwindSafe(derive)).ok()
}

pub(crate) use ctxmux_protocol::NATIVE_BASIC_VT_HISTORY_ROWS as HISTORY_ROWS;
pub(crate) const MAX_RESTORE_BYTES: usize = 32 * 1024 * 1024;
pub(super) const MAX_RESIZE_TAIL: usize = 1024;

/// A Run-keyed derived seed; original output remains solely in OutputLog/SQLite.
#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct StoredCheckpoint {
    pub(crate) checkpoint: TerminalCheckpointHeader,
    #[serde(with = "checkpoint_bytes")]
    pub(crate) restore: Vec<u8>,
    pub(crate) resizes: Vec<TerminalResize>,
}

impl StoredCheckpoint {
    pub(crate) fn archived_continuation(
        self,
        id: RunId,
        first: u64,
        head: u64,
    ) -> Result<(TerminalContinuation, Vec<u8>, u64), Reason> {
        let mut checkpoint = self.checkpoint;
        checkpoint.read_position = None;
        if checkpoint.through_byte < first {
            return Err(Reason::TailEvicted);
        }
        if checkpoint.run_id != id
            || checkpoint.through_byte > head
            || checkpoint.size.rows == 0
            || checkpoint.size.cols == 0
            || checkpoint.restore_size.rows == 0
            || checkpoint.restore_size.cols == 0
            || checkpoint.resize_after_restore_bytes > checkpoint.restore_bytes
            || checkpoint.restore_bytes != self.restore.len() as u64
            || self.restore.len() > MAX_RESTORE_BYTES
            || self.resizes.len() > MAX_RESIZE_TAIL
        {
            return Err(Reason::InvalidCheckpoint);
        }
        let mut position = checkpoint.through_byte;
        let mut revision = checkpoint.resize_revision;
        for resize in &self.resizes {
            if !(position..=head).contains(&resize.through_byte)
                || revision.checked_add(1) != Some(resize.resize_revision)
                || resize.size.rows == 0
                || resize.size.cols == 0
            {
                return Err(Reason::InvalidCheckpoint);
            }
            position = resize.through_byte;
            revision = resize.resize_revision;
        }
        Ok((
            TerminalContinuation::BasicVt {
                checkpoint,
                resizes: self.resizes,
            },
            self.restore,
            revision,
        ))
    }
    pub(crate) fn valid_for(&self, id: RunId, first_byte: u64, latest_byte: u64) -> bool {
        let cp = &self.checkpoint;
        cp.run_id == id
            && cp.size.rows > 0
            && cp.size.cols > 0
            && cp.restore_size.rows > 0
            && cp.restore_size.cols > 0
            && cp.resize_after_restore_bytes <= cp.restore_bytes
            && cp.restore_bytes == self.restore.len() as u64
            && self.restore.len() <= MAX_RESTORE_BYTES
            && (first_byte..=latest_byte).contains(&cp.through_byte)
            && self.resizes.len() <= MAX_RESIZE_TAIL
    }
}

/// Private live cut. Its byte cursor is the paired input owner's reply
/// watermark, which is checked against the raw log at capture and adoption.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct HandoffTerminal<P = Box<serde_json::value::RawValue>> {
    pub(crate) resize_revision: u64,
    parser: P,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    default_colors: Option<DefaultColors>,
}

impl PartialEq for HandoffTerminal {
    fn eq(&self, other: &Self) -> bool {
        self.resize_revision == other.resize_revision
            && self.parser.get() == other.parser.get()
            && self.default_colors == other.default_colors
    }
}
impl Eq for HandoffTerminal {}

impl HandoffTerminal {
    pub(crate) const fn has_default_colors(&self) -> bool {
        self.default_colors.is_some()
    }
}

/// Serialize only while the Native owner is between reads. Each model is
/// borrowed under its output lock and written straight into the handoff file.
pub(crate) struct ReplyTerminalCut<'a> {
    pub(crate) run: &'a crate::Run,
    pub(crate) reply_through: u64,
}

impl Serialize for ReplyTerminalCut<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::Error as _;
        let output = self.run.try_owner(&self.run.output).ok_or_else(|| {
            S::Error::custom(format_args!(
                "Run {} terminal output is busy at handoff",
                self.run.id
            ))
        })?;
        if self.reply_through != output.latest_output_bytes {
            return Err(S::Error::custom(format_args!(
                "Run {} terminal reply watermark differs from raw output",
                self.run.id
            )));
        }
        let terminal = output.terminal.as_ref().ok_or_else(|| {
            S::Error::custom(format_args!(
                "Run {} has no exact reply parser at handoff",
                self.run.id
            ))
        })?;
        let size = self
            .run
            .native_control()
            .ok()
            .and_then(crate::native_control::NativeControlOwner::handoff_pty_size);
        if size != Some(terminal.size()) {
            return Err(S::Error::custom(format_args!(
                "Run {} terminal geometry differs from its live PTY at handoff",
                self.run.id,
            )));
        }
        derive_terminal(|| terminal.serialize_handoff(self.reply_through, serializer)).ok_or_else(
            || {
                S::Error::custom(format_args!(
                    "Run {} terminal handoff encoding failed",
                    self.run.id
                ))
            },
        )?
    }
}

pub(crate) struct TerminalModel {
    parser: vt100::Parser,
    checkpoint: Option<StoredCheckpoint>,
    read_seed: Option<Uuid>,
    resize_revision: u64,
    geometry_valid: bool,
    default_colors: Option<DefaultColors>,
    #[cfg(test)]
    fail_next_process: bool,
}

impl TerminalModel {
    pub(crate) fn new(id: RunId, size: TerminalSize) -> Self {
        let mut model = Self {
            parser: vt100::Parser::new(size.rows, size.cols, HISTORY_ROWS),
            checkpoint: None,
            read_seed: None,
            resize_revision: 0,
            geometry_valid: true,
            default_colors: None,
            #[cfg(test)]
            fail_next_process: false,
        };
        model.cut(id, 0);
        model
    }

    pub(crate) fn set_initial_default_colors(&mut self, palette: [[u8; 3]; 2]) {
        self.default_colors = Some(DefaultColors::new(palette));
    }

    pub(crate) fn effective_default_colors(&self) -> Option<TerminalDefaultColors> {
        self.default_colors.map(DefaultColors::effective)
    }

    pub(crate) fn set_host_default_colors(
        &mut self,
        colors: TerminalDefaultColors,
    ) -> Option<TerminalDefaultColors> {
        let palette = self.default_colors.as_mut()?;
        let previous = *palette;
        let effective = palette.set_host(colors);
        if *palette != previous {
            self.read_seed = None;
        }
        Some(effective)
    }

    fn serialize_handoff<S: serde::Serializer>(
        &self,
        output_end: u64,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        if self.default_colors.is_some() {
            self.serialize_handoff_with(self.parser.native_live_checkpoint(output_end), serializer)
        } else {
            self.serialize_handoff_with(self.parser.native_checkpoint(), serializer)
        }
    }

    fn serialize_handoff_with<S: serde::Serializer>(
        &self,
        parser: Option<impl Serialize>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        use serde::ser::Error as _;
        let parser = parser
            .ok_or_else(|| S::Error::custom("terminal has invalid native geometry at handoff"))?;
        HandoffTerminal {
            resize_revision: self.resize_revision,
            parser,
            default_colors: self.default_colors,
        }
        .serialize(serializer)
    }

    pub(crate) fn resume(
        handoff: &HandoffTerminal,
        size: TerminalSize,
        checkpoint: Option<StoredCheckpoint>,
        output_end: u64,
    ) -> Option<Self> {
        let saved = serde_json::from_str(handoff.parser.get()).ok()?;
        let parser = if handoff.default_colors.is_some() {
            vt100::Parser::from_native_live_checkpoint(saved, output_end)
        } else {
            vt100::Parser::from_native_checkpoint(saved)
        }?;
        if parser.screen().size() != (size.rows, size.cols) {
            return None;
        }
        Some(Self {
            parser,
            checkpoint: checkpoint.filter(|saved| {
                saved.resizes.last().map_or(
                    (saved.checkpoint.resize_revision, saved.checkpoint.size),
                    |resize| (resize.resize_revision, resize.size),
                ) == (handoff.resize_revision, size)
            }),
            read_seed: None,
            resize_revision: handoff.resize_revision,
            geometry_valid: true,
            default_colors: handoff.default_colors,
            #[cfg(test)]
            fail_next_process: false,
        })
    }

    pub(crate) fn process(&mut self, data: &[u8]) {
        self.parser.process(data);
        #[cfg(test)]
        self.check_process_failure();
    }

    pub(crate) fn process_live_replies(
        &mut self,
        data: &[u8],
        start_byte: u64,
        mut clipboard: Option<&mut Vec<ctxmux_protocol::ClipboardAction>>,
    ) -> (Vec<LiveReply>, Vec<u64>) {
        use vt100::{OscAction, TerminalAction};

        let mut replies = Vec::new();
        let cancels = if let Some(colors) = &mut self.default_colors {
            self.parser
                .process_with_terminal_actions(data, start_byte, |action| match action {
                    TerminalAction::DeviceQuery {
                        start_output_byte,
                        end_output_byte,
                        query,
                    } => {
                        replies.push(LiveReply::Device {
                            source_start: start_output_byte,
                            source_end: end_output_byte,
                            query,
                        });
                    }
                    TerminalAction::SgrStatus { output_range } => {
                        replies.push(LiveReply::SgrStatus {
                            source: output_range,
                        });
                    }
                    TerminalAction::Osc {
                        output_range,
                        action: OscAction::DefaultColors(actions),
                    } => {
                        let previous = *colors;
                        let reply = colors.accept(actions);
                        if *colors != previous {
                            self.read_seed = None;
                        }
                        if reply.iter().any(Option::is_some) {
                            replies.push(LiveReply::Colors {
                                source: output_range,
                                colors: reply,
                            });
                        }
                    }
                    TerminalAction::Osc {
                        output_range,
                        action: OscAction::ClipboardWrite { selection, encoded },
                    } => {
                        if let Some(actions) = clipboard.as_deref_mut() {
                            let (Ok(selection), Ok(encoded)) =
                                (std::str::from_utf8(selection), std::str::from_utf8(encoded))
                            else {
                                return;
                            };
                            actions.push(ctxmux_protocol::ClipboardAction {
                                range: ctxmux_protocol::ClipboardRange {
                                    start_byte: output_range.start,
                                    end_byte: output_range.end,
                                },
                                selection: selection.to_owned(),
                                encoded: encoded.to_owned(),
                            });
                        }
                    }
                })
        } else {
            self.parser.process_with_device_queries(data, |end, query| {
                replies.push(LiveReply::Device {
                    source_start: None,
                    source_end: start_byte + end as u64,
                    query,
                });
            });
            Vec::new()
        };
        #[cfg(test)]
        self.check_process_failure();
        (replies, cancels)
    }

    #[cfg(test)]
    fn check_process_failure(&mut self) {
        assert!(
            !std::mem::take(&mut self.fail_next_process),
            "owner-local terminal derivation failure after raw admission"
        );
    }

    #[cfg(test)]
    pub(crate) fn fail_next_process_for_test(&mut self) {
        self.fail_next_process = true;
    }
    pub(crate) const fn resize_revision(&self) -> u64 {
        self.resize_revision
    }
    pub(crate) fn size(&self) -> TerminalSize {
        let (rows, cols) = self.parser.screen().size();
        TerminalSize { rows, cols }
    }

    pub(crate) fn resize(&mut self, size: TerminalSize, through_byte: u64) -> TerminalResize {
        self.resize_revision += 1;
        self.parser.set_size(size.rows, size.cols);
        let resize = TerminalResize {
            through_byte,
            resize_revision: self.resize_revision,
            size,
        };
        if let Some(checkpoint) = &mut self.checkpoint {
            if checkpoint.resizes.len() == MAX_RESIZE_TAIL {
                self.geometry_valid = false;
                self.read_seed = None;
            } else {
                checkpoint.resizes.push(resize.clone());
            }
        }
        resize
    }

    /// Export only on attach/barrier or when raw eviction would uncover a fence.
    pub(crate) fn cut(&mut self, id: RunId, through_byte: u64) -> bool {
        // Original bytes and confirmed resizes are the only changes to this
        // model. A checkpoint at both heads already describes the same screen.
        if self.geometry_valid
            && self.checkpoint.as_ref().is_some_and(|saved| {
                saved.checkpoint.run_id == id
                    && saved.checkpoint.through_byte == through_byte
                    && saved.checkpoint.resize_revision == self.resize_revision
            })
        {
            return true;
        }
        let seed = if through_byte == 0 {
            // Resizes can precede the first PTY byte. Only the confirmed
            // geometry and its revision can distinguish these empty screens.
            let (rows, cols) = self.parser.screen().size();
            vt100::BasicRestoreGeometryCheckpoint::empty(rows, cols)
        } else if let Some(seed) = self.parser.basic_restore_geometry_checkpoint() {
            seed
        } else {
            return false;
        };
        let prefix_bytes = seed.restore.restore_bytes.len();
        let total_bytes = prefix_bytes.checked_add(seed.final_bytes.len());
        if total_bytes.is_none_or(|bytes| bytes > MAX_RESTORE_BYTES) {
            return false;
        }
        let mut restore = seed.restore.restore_bytes;
        restore.extend_from_slice(&seed.final_bytes);
        self.checkpoint = Some(StoredCheckpoint {
            checkpoint: TerminalCheckpointHeader {
                run_id: id,
                through_byte,
                resize_revision: self.resize_revision,
                size: TerminalSize {
                    rows: seed.source_rows,
                    cols: seed.source_cols,
                },
                restore_size: TerminalSize {
                    rows: seed.restore.rows,
                    cols: seed.restore.cols,
                },
                restore_scrollback_rows: seed.restore_scrollback_rows.map(|rows| rows as u64),
                resize_after_restore_bytes: prefix_bytes as u64,
                restore_bytes: restore.len() as u64,
                read_position: None,
            },
            restore,
            resizes: Vec::new(),
        });
        self.read_seed = None;
        self.geometry_valid = true;
        true
    }

    pub(crate) fn retention_cut(&mut self, id: RunId, first: u64, latest: u64) -> bool {
        if self
            .checkpoint
            .as_ref()
            .is_none_or(|c| c.checkpoint.through_byte < first)
        {
            self.read_seed = None;
            self.cut(id, latest)
        } else {
            false
        }
    }

    pub(crate) fn checkpoint_for_replay(
        &mut self,
        id: RunId,
        latest: u64,
    ) -> Result<&StoredCheckpoint, Reason> {
        if self.read_seed.is_none() {
            self.cut(id, latest);
        }
        let saved = self.checkpoint.as_ref().ok_or(Reason::CheckpointTooLarge)?;
        if !self.geometry_valid {
            return Err(Reason::InvalidCheckpoint);
        }
        Ok(saved)
    }

    pub(crate) fn continuation(
        &mut self,
        id: RunId,
        latest: u64,
    ) -> (TerminalContinuation, Vec<u8>) {
        match self.checkpoint_for_replay(id, latest) {
            Ok(saved) => (
                TerminalContinuation::BasicVt {
                    checkpoint: saved.checkpoint.clone(),
                    resizes: saved.resizes.clone(),
                },
                saved.restore.clone(),
            ),
            Err(reason) => (TerminalContinuation::Unavailable { reason }, Vec::new()),
        }
    }

    /// Check the same original reader fence for a cold restore and a hot read.
    /// A hot read borrows only the unseen geometry, never the checkpoint body.
    pub(crate) fn pending_resizes(
        &self,
        id: RunId,
        first: u64,
        latest: u64,
        position: TerminalReadPosition,
    ) -> Option<&[TerminalResize]> {
        let saved = self.checkpoint.as_ref()?;
        if !self.geometry_valid
            || saved.checkpoint.run_id != id
            || saved.checkpoint.through_byte < first
        {
            return None;
        }
        let retained = self.read_seed?;
        if position.seed_id != retained
            || !(saved.checkpoint.through_byte..=latest).contains(&position.through_byte)
            || !(saved.checkpoint.resize_revision..=self.resize_revision)
                .contains(&position.resize_revision)
        {
            return None;
        }
        let split = saved
            .resizes
            .partition_point(|resize| resize.resize_revision <= position.resize_revision);
        if split
            .checked_sub(1)
            .and_then(|i| saved.resizes.get(i))
            .is_some_and(|resize| resize.through_byte > position.through_byte)
            || saved
                .resizes
                .get(split)
                .is_some_and(|resize| resize.through_byte < position.through_byte)
        {
            return None;
        }
        Some(&saved.resizes[split..])
    }

    pub(crate) fn read_continuation(
        &mut self,
        id: RunId,
        first: u64,
        latest: u64,
        requested: Option<TerminalReadPosition>,
    ) -> Option<(TerminalContinuation, Vec<u8>)> {
        if self
            .checkpoint
            .as_ref()
            .is_some_and(|saved| saved.checkpoint.through_byte < first)
        {
            self.read_seed = None;
        }
        if requested.is_none() && self.read_seed.is_none() {
            self.cut(id, latest);
        }
        let saved = self.checkpoint.as_ref()?;
        if !self.geometry_valid || saved.checkpoint.through_byte < first {
            return None;
        }
        let position = match requested {
            Some(position) => {
                self.pending_resizes(id, first, latest, position)?;
                position
            }
            None => TerminalReadPosition {
                seed_id: *self.read_seed.get_or_insert_with(Uuid::new_v4),
                through_byte: latest,
                resize_revision: self.resize_revision,
            },
        };
        let mut checkpoint = saved.checkpoint.clone();
        checkpoint.read_position = Some(position);
        Some((
            TerminalContinuation::BasicVt {
                checkpoint,
                resizes: saved.resizes.clone(),
            },
            saved.restore.clone(),
        ))
    }

    pub(crate) fn stored(&self) -> Option<StoredCheckpoint> {
        self.geometry_valid
            .then(|| self.checkpoint.clone())
            .flatten()
    }

    pub(super) fn seed_parser(id: RunId, saved: &StoredCheckpoint) -> Option<vt100::Parser> {
        let cp = &saved.checkpoint;
        if cp.run_id != id
            || cp.size.rows == 0
            || cp.size.cols == 0
            || cp.restore_size.rows == 0
            || cp.restore_size.cols == 0
            || cp.resize_after_restore_bytes > cp.restore_bytes
            || cp.restore_bytes != saved.restore.len() as u64
            || saved.restore.len() > MAX_RESTORE_BYTES
            || saved.resizes.len() > MAX_RESIZE_TAIL
        {
            return None;
        }
        let restore_history = cp
            .restore_scrollback_rows
            .map(usize::try_from)
            .transpose()
            .ok()?;
        let split = usize::try_from(cp.resize_after_restore_bytes).ok()?;
        vt100::Parser::from_basic_restore(
            (cp.restore_size.rows, cp.restore_size.cols),
            (cp.size.rows, cp.size.cols),
            HISTORY_ROWS,
            restore_history,
            &saved.restore[..split],
            &saved.restore[split..],
        )
    }

    pub(super) fn from_recovered(
        parser: vt100::Parser,
        saved: StoredCheckpoint,
        resize_revision: u64,
    ) -> Self {
        Self {
            parser,
            checkpoint: Some(saved),
            read_seed: None,
            resize_revision,
            default_colors: None,
            geometry_valid: true,
            #[cfg(test)]
            fail_next_process: false,
        }
    }

    /// A file is authoritative only if its fence and all original tail survived.
    pub(crate) fn recover(
        id: RunId,
        saved: StoredCheckpoint,
        replay: &OutputReplay,
    ) -> Option<Self> {
        let cp = &saved.checkpoint;
        let mut parser = Self::seed_parser(id, &saved)?;
        let resize_revision =
            visit_terminal_replay_tail(cp, &saved.resizes, replay, |part| match part {
                TerminalReplayPart::Bytes(bytes) => parser.process(bytes),
                TerminalReplayPart::Resize(resize) => {
                    parser.set_size(resize.size.rows, resize.size.cols);
                }
            })?;
        Some(Self::from_recovered(parser, saved, resize_revision))
    }
}

mod checkpoint_bytes {
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    use serde::{Deserialize, Deserializer, Serializer, de::Error as _};
    pub(super) fn serialize<S: Serializer>(bytes: &[u8], serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(&base64::display::Base64Display::new(bytes, &STANDARD))
    }
    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Vec<u8>, D::Error> {
        STANDARD
            .decode(String::deserialize(deserializer)?)
            .map_err(D::Error::custom)
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn the_empty_run_restores_its_initial_geometry_and_first_output() {
        use super::{OutputReplay, RunId, TerminalModel, TerminalSize};

        let mut payloads = Vec::new();
        for size in [
            TerminalSize { rows: 3, cols: 7 },
            TerminalSize { rows: 24, cols: 80 },
        ] {
            let id = RunId::new();
            let mut original = TerminalModel::new(id, size);
            let seed = original.stored().unwrap();
            assert_eq!(seed.checkpoint.size, size);
            assert_eq!(seed.checkpoint.restore_size, size);
            assert_eq!(seed.checkpoint.through_byte, 0);
            payloads.push(seed.restore.clone());

            let mut resized = TerminalModel::new(id, TerminalSize { rows: 2, cols: 2 });
            resized.resize(size, 0);
            assert!(resized.cut(id, 0));
            let resized = resized.stored().unwrap();
            assert_eq!(resized.checkpoint.size, size);
            assert_eq!(resized.checkpoint.resize_revision, 1);
            assert_eq!(resized.restore, seed.restore);

            let empty = OutputReplay {
                chunks: Vec::new(),
                first_available_byte: 0,
                latest_output_bytes: 0,
                truncated: false,
            };
            let mut reopened = TerminalModel::recover(id, seed, &empty).unwrap();
            let first_output = b"\x1b8normal\x1b[?1049halt\x1b[?1049l!";
            for model in [&mut original, &mut reopened] {
                model.process(first_output);
                assert!(model.cut(id, first_output.len() as u64));
            }
            assert_eq!(
                original.stored().unwrap().restore,
                reopened.stored().unwrap().restore
            );
        }
        // The size travels in the header. An empty grid needs no cell painting.
        assert_eq!(payloads[0], payloads[1]);
    }

    #[test]
    fn a_checkpoint_is_reused_only_at_the_same_byte_and_resize() {
        use super::{RunId, TerminalModel, TerminalSize};

        let id = RunId::new();
        let mut terminal = TerminalModel::new(id, TerminalSize { rows: 3, cols: 12 });
        terminal.process(b"original");
        assert!(terminal.cut(id, 8));
        let saved = terminal.checkpoint.as_ref().unwrap();
        assert!(!saved.restore.is_empty());
        let restore = saved.restore.as_ptr();
        assert!(terminal.cut(id, 8));
        assert_eq!(
            terminal.checkpoint.as_ref().unwrap().restore.as_ptr(),
            restore
        );

        terminal.resize(TerminalSize { rows: 4, cols: 12 }, 8);
        assert!(terminal.cut(id, 8));
        let resized = &terminal.checkpoint.as_ref().unwrap().checkpoint;
        assert_eq!(resized.through_byte, 8);
        assert_eq!(resized.resize_revision, 1);
        assert_eq!(resized.size.rows, 4);

        terminal.process(b"-tail");
        assert!(terminal.cut(id, 13));
        let advanced = &terminal.checkpoint.as_ref().unwrap().checkpoint;
        assert_eq!(advanced.through_byte, 13);
        assert_eq!(advanced.resize_revision, 1);
    }

    #[test]
    fn public_sgr_preserves_all_indexed_colors_and_independent_styles() {
        for index in 0..=u8::MAX {
            for style in 0..32_u8 {
                let mut sgr = vec!["0".to_owned()];
                for (bit, code) in [(1, "1"), (2, "3"), (4, "4"), (8, "7"), (16, "2")] {
                    if style & bit != 0 {
                        sgr.push(code.to_owned());
                    }
                }
                let rgb = (index, u8::MAX - index, index.rotate_left(3));
                let bytes = format!(
                    "\x1b[{};38;5;{index};48;2;{};{};{}mX\x1b[39mY\x1b[49;22;23;24;27mZ",
                    sgr.join(";"),
                    rgb.0,
                    rgb.1,
                    rgb.2,
                );
                let mut parser = vt100::Parser::new(1, 3, 0);
                parser.process(bytes.as_bytes());
                for (column, foreground) in
                    [(0, vt100::Color::Idx(index)), (1, vt100::Color::Default)]
                {
                    let cell = parser.screen().cell(0, column).unwrap();
                    assert_eq!(cell.fgcolor(), foreground);
                    assert_eq!(cell.bgcolor(), vt100::Color::Rgb(rgb.0, rgb.1, rgb.2));
                    assert_eq!(
                        [
                            cell.bold(),
                            cell.italic(),
                            cell.underline(),
                            cell.inverse(),
                            cell.faint()
                        ],
                        [
                            style & 1 != 0,
                            style & 2 != 0,
                            style & 4 != 0,
                            style & 8 != 0,
                            style & 16 != 0
                        ]
                    );
                }
                let mut plain = vt100::Parser::new(1, 1, 0);
                plain.process(b"Z");
                assert_eq!(parser.screen().cell(0, 2), plain.screen().cell(0, 0));
            }
        }
    }
    #[test]
    fn faint_checkpoint_preserves_intensity_wide_geometry_and_cell_memory() {
        // Both supported native targets retain the pre-faint Cell layout. This
        // guards allocation size rather than changing a resource-policy limit.
        assert_eq!(std::mem::size_of::<vt100::Cell>(), 32);
        let mut parser = vt100::Parser::new(4, 20, 20);
        parser.process(b"\x1b[1;2mA\x1b[22mB");
        assert!(parser.screen().cell(0, 0).unwrap().faint());
        assert!(parser.screen().cell(0, 0).unwrap().bold());
        assert!(!parser.screen().cell(0, 1).unwrap().faint());
        assert!(!parser.screen().cell(0, 1).unwrap().bold());
        parser.process("\x1b[2m界\x1b[22mplain".as_bytes());
        assert!(parser.screen().cell(0, 2).unwrap().is_wide());
        assert!(parser.screen().cell(0, 2).unwrap().faint());
        assert!(parser.screen().cell(0, 3).unwrap().is_wide_continuation());
        let seed = parser.basic_checkpoint().unwrap();
        let mut restored = vt100::Parser::new(4, 20, 20);
        restored.process(&seed.restore_bytes);
        for row in 0..4 {
            for col in 0..20 {
                assert_eq!(
                    parser.screen().cell(row, col),
                    restored.screen().cell(row, col)
                );
            }
        }
        // All sixteen intensity transitions exercise SGR22's shared reset.
        for old in 0..4 {
            for new in 0..4 {
                let sgr = |value| {
                    format!(
                        "\x1b[0{}{}mX",
                        if value & 1 != 0 { ";1" } else { "" },
                        if value & 2 != 0 { ";2" } else { "" }
                    )
                };
                let mut reference = vt100::Parser::new(1, 2, 0);
                reference.process(sgr(old).as_bytes());
                let previous = reference.screen().clone();
                reference.process(b"\x1b[H");
                reference.process(sgr(new).as_bytes());
                let diff = reference.screen().contents_diff(&previous);
                let mut target = vt100::Parser::new(1, 2, 0);
                target.process(sgr(old).as_bytes());
                target.process(&diff);
                assert_eq!(reference.screen().cell(0, 0), target.screen().cell(0, 0));
            }
        }
    }
}

#[cfg(test)]
mod terminal_reply_tests {
    use super::*;
    use crate::terminal_replies::encode_device_reply;
    use ctxmux_protocol::TerminalReplyProfile;
    use vt100::DeviceQuery;

    fn replies(terminal: &mut TerminalModel, input: &[u8]) -> Vec<(u64, Vec<u8>)> {
        terminal
            .process_live_replies(input, 0, None)
            .0
            .into_iter()
            .filter_map(|reply| match reply {
                LiveReply::Device {
                    source_end, query, ..
                } => encode_device_reply(TerminalReplyProfile::XtermSixelIdentity, query)
                    .map(|bytes| (source_end, bytes)),
                LiveReply::SgrStatus { .. } | LiveReply::Colors { .. } => {
                    unreachable!("CSI-only test")
                }
            })
            .collect()
    }

    #[test]
    fn private_saved_rows_and_funded_tail_complete_the_original_cursor_query() {
        let id = RunId::new();
        let prefix = b"\x1b7a\r\nb\r\nc\r\nd";
        let before_resize = b"\x1b";
        let after_resize = b"8\x1b[c\x1b[6";
        let byte_budget = prefix.len() + before_resize.len() + after_resize.len();
        let budget =
            crate::retention::RetentionBudget::with_limits(byte_budget as u64, byte_budget);
        let mut output = crate::OutputLog::new_native(
            id,
            Some(TerminalSize { rows: 2, cols: 7 }),
            budget.clone(),
        );
        output.push(prefix.to_vec());
        let terminal = output.terminal.as_mut().unwrap();
        assert!(terminal.cut(id, prefix.len() as u64));
        let saved_rows = terminal.parser.saved_cursor_rows().unwrap();

        output.push(before_resize.to_vec());
        let resize = output.resize_terminal(TerminalSize { rows: 4, cols: 7 });
        assert_eq!(
            resize.through_byte,
            (prefix.len() + before_resize.len()) as u64
        );
        output.push(after_resize.to_vec());
        assert_eq!(budget.retained_total(), byte_budget as u64);
        let replay = output.replay(prefix.len() as u64);
        assert_eq!(
            ctxmux_client::replay_bytes(&replay.chunks),
            [before_resize.as_slice(), after_resize.as_slice()].concat()
        );
        let terminal = output.terminal.as_mut().unwrap();
        let saved = terminal.stored().unwrap();
        let cut = &saved.checkpoint;
        assert_eq!(cut.through_byte, prefix.len() as u64);
        let split = usize::try_from(cut.resize_after_restore_bytes).unwrap();
        let mut recovered = vt100::Parser::from_basic_restore(
            (cut.restore_size.rows, cut.restore_size.cols),
            (cut.size.rows, cut.size.cols),
            HISTORY_ROWS,
            cut.restore_scrollback_rows
                .map(|rows| usize::try_from(rows).unwrap()),
            &saved.restore[..split],
            &saved.restore[split..],
        )
        .unwrap();
        assert!(recovered.restore_saved_cursor_rows(saved_rows));
        assert_eq!(
            visit_terminal_replay_tail(cut, &saved.resizes, &replay, |part| match part {
                TerminalReplayPart::Bytes(bytes) => recovered.process(bytes),
                TerminalReplayPart::Resize(resize) => {
                    recovered.set_size(resize.size.rows, resize.size.cols);
                }
            }),
            Some(resize.resize_revision)
        );
        assert!(!recovered.is_ground());
        let mut recovered_queries = Vec::new();
        recovered
            .process_with_device_queries(b"n", |end, query| recovered_queries.push((end, query)));
        let expected = [(1, DeviceQuery::CursorPosition { row: 0, col: 0 })];
        assert_eq!(replies(terminal, b"n"), [(1, b"\x1b[1;1R".to_vec())]);
        assert_eq!(recovered_queries, expected);

        output.push(vec![b'x'; byte_budget]);
        let evicted = output.replay(cut.through_byte);
        assert!(evicted.first_available_byte > cut.through_byte);
        assert!(
            visit_terminal_replay_tail(cut, &saved.resizes, &evicted, |_| unreachable!()).is_none()
        );
    }

    #[test]
    fn dispatch_fences_split_queries_and_measures_the_actual_cursor() {
        let mut terminal = TerminalModel::new(RunId::new(), TerminalSize { rows: 24, cols: 80 });
        assert!(replies(&mut terminal, b"\x1b[3;7H\x1b[6").is_empty());
        assert_eq!(
            replies(&mut terminal, b"\rn\x1b[c\x1b[0c"),
            vec![
                (2, b"\x1b[3;1R".to_vec()),
                (5, b"\x1b[?62;4;9;22c".to_vec()),
                (9, b"\x1b[?62;4;9;22c".to_vec()),
            ]
        );
    }

    #[test]
    fn cancelled_private_and_string_payloads_have_no_reply_authority() {
        let mut terminal = TerminalModel::new(RunId::new(), TerminalSize { rows: 24, cols: 80 });
        terminal.process(b"\x1b[c"); // Parser replay has no reply side effect.
        let input = b"\x1b[?6n\x1b[>1c\x1b[6;0n\x1b[6\x18n\x1b]0;\xc2\x9b6n\x07";
        assert!(replies(&mut terminal, input).is_empty());
    }

    #[test]
    fn secondary_attributes_dispatch_only_for_the_complete_zero_query() {
        let mut terminal = TerminalModel::new(RunId::new(), TerminalSize { rows: 24, cols: 80 });
        assert!(replies(&mut terminal, b"\x1b[>").is_empty());
        assert_eq!(
            replies(&mut terminal, b"c\x1b[>0c"),
            vec![
                (1, b"\x1b[>0;276;0c".to_vec()),
                (6, b"\x1b[>0;276;0c".to_vec()),
            ]
        );
        let unrelated = b"\x1b[>1c\x1b[>0;0c\x1b[>0$c\x1b[>0\x18c";
        assert!(replies(&mut terminal, unrelated).is_empty());
    }
}
