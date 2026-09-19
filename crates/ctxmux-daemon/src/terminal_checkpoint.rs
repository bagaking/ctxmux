//! One derived terminal model, ordered by the Run's existing output lock.

use ctxmux_protocol::{
    OutputReplay, RunId, TerminalCheckpointHeader, TerminalCheckpointUnavailableReason as Reason,
    TerminalContinuation, TerminalReadPosition, TerminalReplayPart, TerminalResize, TerminalSize,
    visit_terminal_replay_tail,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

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
}

pub(crate) struct TerminalModel {
    parser: vt100::Parser,
    checkpoint: Option<StoredCheckpoint>,
    read_seed: Option<Uuid>,
    resize_revision: u64,
    geometry_valid: bool,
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
            #[cfg(test)]
            fail_next_process: false,
        };
        model.cut(id, 0);
        model
    }

    pub(crate) fn process(&mut self, data: &[u8]) {
        self.parser.process(data);
        #[cfg(test)]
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
