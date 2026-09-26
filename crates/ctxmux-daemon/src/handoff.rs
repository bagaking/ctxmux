//! The upgrade handoff manifest carried across `execve`-in-place.
//!
//! Serialized to a single inherited descriptor by the outgoing image and read
//! back by the incoming image. Versioned so a mismatched upgrade fails closed
//! rather than misreading fd numbers.
//!
//! Writer contract for the outgoing image: write compact JSON followed by
//! `\n`, rewind the inherited unlinked regular file, then exec. The incoming
//! image reads one bounded JSON object and rejects trailing non-whitespace.
//!
//! Only the pty master fd is carried per Run. The reader and writer fds of a
//! native Run both refer to the same open file description as the master, so
//! the incoming image re-derives them from the master fd after exec (re-dup a
//! cloexec reader, write input directly to the master) exactly as the spawn
//! path does.

use std::{
    collections::HashSet,
    os::fd::{AsRawFd, OwnedFd, RawFd},
    path::Path,
    process::Command,
    time::{Duration, Instant},
};

use serde::{Deserialize, Serialize};

use ctxmux_protocol::{DaemonInstanceId, MAX_FRAME_BYTES, PROTOCOL_VERSION, RunId};

use crate::{
    ResourceLimits,
    creation::HandoffStopOperation,
    native_control::HandoffInputState,
    short_command::{self, CaptureLimits},
    terminal_checkpoint::HandoffTerminal,
};

/// The format emitted by this image. The old public token describes only
/// what a qualified generation-25 owner can transfer into this image.
pub const HANDOFF_SCHEMA: &str = "ctxmux.daemon-handoff.v24";
const ORIGINAL_PROTOCOL: u16 = 25;
const ORIGINAL_SCHEMA: &str = "ctxmux.daemon-handoff.v20";
// Both the public declaration and the inherited manifest reader use this set.
// Generation 31 reused v22 for incompatible cursor and reply semantics.
const READERS: &[(u16, &str)] = &[
    (ORIGINAL_PROTOCOL, ORIGINAL_SCHEMA),
    (PROTOCOL_VERSION, HANDOFF_SCHEMA),
];
const CONTRACT_SCHEMA: &str = "ctxmux.handoff-contract.v1";

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Source {
    protocol: u16,
    handoff: String,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Contract {
    schema: String,
    protocol: u16,
    state_schema: i64,
    writes: String,
    accepts: Vec<Source>,
}

impl Contract {
    fn current() -> Self {
        Self {
            schema: CONTRACT_SCHEMA.into(),
            protocol: PROTOCOL_VERSION,
            state_schema: crate::persistence::SCHEMA_VERSION,
            writes: HANDOFF_SCHEMA.into(),
            accepts: READERS
                .iter()
                .map(|&(protocol, handoff)| Source {
                    protocol,
                    handoff: handoff.into(),
                })
                .collect(),
        }
    }

    fn reader(&self, protocol: u16) -> Option<&str> {
        self.accepts
            .iter()
            .find(|source| source.protocol == protocol)
            .map(|source| source.handoff.as_str())
    }

    fn header_suffix(&self) -> String {
        let legacy = self.reader(ORIGINAL_PROTOCOL).unwrap_or(&self.writes);
        format!(" (protocol {}, handoff {legacy})", self.protocol)
    }
}

pub fn version_output() -> String {
    let contract = Contract::current();
    format!(
        "ctxmuxd {}{}\n{}",
        env!("CARGO_PKG_VERSION"),
        contract.header_suffix(),
        serde_json::to_string(&contract).expect("fixed handoff declaration")
    )
}

// A legacy token alone cannot identify a writer. Two incompatible store formats
// have used the same token. Qualify the protocol, store and manifest together.
fn validate_target(text: &str) -> Result<(), String> {
    let mut lines = text.lines();
    let header = lines.next().unwrap_or_default();
    let Some(record) = lines.next() else {
        return Err("declares no directional handoff contract".into());
    };
    let target = serde_json::from_str::<Contract>(record)
        .map_err(|error| format!("declares an invalid handoff contract: {error}"))?;
    let mut protocols = HashSet::new();
    if lines.next().is_some()
        || target.schema != CONTRACT_SCHEMA
        || !header
            .strip_prefix("ctxmuxd ")
            .and_then(|line| line.strip_suffix(&target.header_suffix()))
            .is_some_and(|version| !version.is_empty() && !version.contains(char::is_whitespace))
        || target.accepts.iter().any(|source| {
            source.protocol == 0 || source.handoff.is_empty() || !protocols.insert(source.protocol)
        })
        || target.reader(target.protocol) != Some(&target.writes)
    {
        return Err("declares an inconsistent handoff contract".into());
    }
    if target.state_schema != crate::persistence::SCHEMA_VERSION
        || target.reader(PROTOCOL_VERSION) != Some(HANDOFF_SCHEMA)
    {
        return Err(format!(
            "protocol {} writes {} with state schema {} and does not accept this source",
            target.protocol, target.writes, target.state_schema
        ));
    }
    Ok(())
}

/// The existing upgrade worker permits two seconds for the complete probe,
/// including exit status and EOF on pipes inherited by any helper descendants.
const VERSION_PROBE_TIMEOUT: Duration = Duration::from_secs(2);

/// Ask an upgrade target whether it can read the manifest we are about to write.
///
/// This runs *before* the point of no return, so its `Err` is a reversible
/// abort: the daemon logs it and keeps serving every live Run. That is the whole
/// value of the check. The same mismatch discovered on the far side of the exec
/// is unrecoverable — by then the old process image is gone, there is no code
/// left to roll back to, and the incoming image's exit closes the inherited pty
/// masters, which SIGHUPs every live child at once.
///
/// # Errors
///
/// Returns a human-readable reason when the target cannot be run, does not
/// answer within [`VERSION_PROBE_TIMEOUT`], declares no schema, or declares one
/// this image would reject.
pub fn verify_exec_target(exe: &Path) -> Result<(), String> {
    // The probe returns a control declaration, independent of Run population
    // and output. Fund one protocol frame per stream, and never accept a
    // truncated declaration. The shared helper owns the process group until
    // both pipes close, including when the executable exits before a writer.
    let output = short_command::run(
        Command::new(exe).arg("--version"),
        Instant::now() + VERSION_PROBE_TIMEOUT,
        CaptureLimits {
            stdout_bytes: MAX_FRAME_BYTES,
            stderr_bytes: MAX_FRAME_BYTES,
        },
    )
    .map_err(|error| format!("{} --version: {error}", exe.display()))?;
    if !output.status.success() {
        return Err(format!(
            "{} --version failed with {}",
            exe.display(),
            output.status
        ));
    }
    let text = std::str::from_utf8(&output.stdout)
        .map_err(|error| format!("{} --version is not UTF-8: {error}", exe.display()))?;
    validate_target(text).map_err(|reason| format!(
        "{} {reason}, this image writes {HANDOFF_SCHEMA} with protocol {PROTOCOL_VERSION} and state schema {}",
        exe.display(), crate::persistence::SCHEMA_VERSION,
    ))
}

// Upgrade budgets belong to the runtime policy. Complete settled receipts cross
// the same-incarnation boundary; exceeding a budget must abort before extraction.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HandoffManifest<T = HandoffTerminal> {
    pub schema: String,
    pub epoch: String,
    pub listener_fd: RawFd,
    pub listener_identity: HandoffSocketIdentity,
    pub state_lock_fd: RawFd,
    pub runs: Vec<HandoffRun<T>>,
    pub stop_operations: Vec<HandoffStopOperation>,
    pub closed_inputs: Vec<HandoffClosedInput>,
    pub resources: ResourceLimits,
}

/// Pathname identity paired with the listener this owner actually published.
/// The incoming image must not borrow a substituted socket's guard authority.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct HandoffSocketIdentity {
    pub device: u64,
    pub inode: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HandoffClosedInput {
    pub run_id: RunId,
    pub resize_revision: u64,
    // The v20 writer had no last confirmed geometry for an exited PTY.
    pub current_size: Option<ctxmux_protocol::TerminalSize>,
    pub input_state: HandoffInputState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) clipboard: Option<crate::clipboard::ClipboardHandoff>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HandoffRun<T = HandoffTerminal> {
    pub run_id: RunId,
    pub resize_revision: u64,
    pub child_pid: u32,
    pub master_fd: RawFd,
    pub input_state: HandoffInputState,
    pub terminal: Option<T>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) clipboard: Option<crate::clipboard::ClipboardHandoff>,
}

#[cfg(test)]
impl HandoffManifest {
    pub fn new(
        epoch: String,
        listener_fd: RawFd,
        state_lock_fd: RawFd,
        runs: Vec<HandoffRun>,
    ) -> Self {
        Self::new_with_stop_operations(epoch, listener_fd, state_lock_fd, runs, Vec::new())
    }

    pub fn new_with_stop_operations(
        epoch: String,
        listener_fd: RawFd,
        state_lock_fd: RawFd,
        runs: Vec<HandoffRun>,
        stop_operations: Vec<HandoffStopOperation>,
    ) -> Self {
        Self::configured(
            epoch,
            listener_fd,
            state_lock_fd,
            runs,
            stop_operations,
            Vec::new(),
            ResourceLimits::default(),
        )
    }
}

impl<T> HandoffManifest<T> {
    pub(crate) fn configured(
        epoch: String,
        listener_fd: RawFd,
        state_lock_fd: RawFd,
        runs: Vec<HandoffRun<T>>,
        stop_operations: Vec<HandoffStopOperation>,
        closed_inputs: Vec<HandoffClosedInput>,
        resources: ResourceLimits,
    ) -> Self {
        Self {
            schema: HANDOFF_SCHEMA.to_string(),
            epoch,
            listener_fd,
            listener_identity: HandoffSocketIdentity::default(),
            state_lock_fd,
            runs,
            stop_operations,
            closed_inputs,
            resources,
        }
    }

    /// Total actual recoverable-Input request bytes across every retained Run.
    /// Regression evidence only: production funding belongs to control state.
    #[cfg(test)]
    fn retained_input_request_bytes(&self) -> usize {
        self.input_states().fold(0, |sum, state| {
            sum.saturating_add(state.retained_request_bytes())
        })
    }

    /// Regression evidence for preserving every original diagnostic.
    #[cfg(test)]
    fn diagnostic_bytes(&self) -> usize {
        let input = self.input_states().fold(0_usize, |sum, state| {
            sum.saturating_add(state.retained_diagnostic_bytes())
        });
        self.stop_operations
            .iter()
            .fold(input, |sum, op| sum.saturating_add(op.diagnostic_bytes()))
    }

    fn input_states(&self) -> impl Iterator<Item = &HandoffInputState> {
        self.runs
            .iter()
            .map(|run| &run.input_state)
            .chain(self.closed_inputs.iter().map(|run| &run.input_state))
    }

    /// Serialize and validate while all native owners still retain authority.
    pub(crate) fn write_preflight(&self, file: &mut std::fs::File) -> std::io::Result<()>
    where
        T: Serialize,
    {
        use std::io::{BufWriter, Seek, Write};
        self.validate(file.as_raw_fd())?;
        file.set_len(0)?;
        file.rewind()?;
        // The byte-limited writer refuses before growing a file that the next
        // image could not read. No retained result is removed to fit the budget.
        {
            // Large terminal grids serialize many small fields. Keep the
            // bounded writer in front of the buffer so refusal is immediate.
            let mut writer = BoundedWriter {
                inner: BufWriter::new(&mut *file),
                remaining: self.resources.handoff_bytes,
            };
            serde_json::to_writer(&mut writer, self).map_err(std::io::Error::other)?;
            writer.write_all(b"\n")?;
            writer.flush()?;
        }
        file.rewind()
    }

    /// Every fd number this manifest expects to survive the exec: the process
    /// listener and state-lock descriptors first, then each Run's pty master.
    pub fn all_fds(&self) -> Vec<RawFd> {
        let mut fds = vec![self.listener_fd, self.state_lock_fd];
        fds.extend(self.runs.iter().map(|r| r.master_fd));
        fds
    }

    fn validate(&self, manifest_fd: RawFd) -> std::io::Result<()> {
        self.resources
            .validate()
            .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error))?;
        self.epoch.parse::<DaemonInstanceId>().map_err(|error| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("invalid handoff daemon epoch: {error}"),
            )
        })?;
        let mut fds = HashSet::new();
        for fd in self.all_fds() {
            if fd < 3 || fd == manifest_fd || !fds.insert(fd) {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "handoff descriptors must be non-standard, distinct, and separate from the manifest",
                ));
            }
        }
        let mut run_ids = HashSet::new();
        for run in &self.runs {
            if run.child_pid == 0 || !run_ids.insert(run.run_id) {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "handoff Runs must have unique ids and non-zero child pids",
                ));
            }
            run.input_state
                .validate_with_resources(self.resources)
                .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error))?;
        }
        for run in &self.closed_inputs {
            if run
                .current_size
                .is_some_and(|size| size.rows == 0 || size.cols == 0)
            {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "handoff closed PTY dimensions must be nonzero",
                ));
            }
            if !run_ids.insert(run.run_id) {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "handoff closed Input Runs must be unique and separate from live Runs",
                ));
            }
            run.input_state
                .validate_with_resources(self.resources)
                .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error))?;
        }
        // Neither lane can borrow from the other. Restoring a full Input
        // ledger must leave the independently funded Stop owner available.
        let input_bytes = self
            .input_states()
            .map(HandoffInputState::control_memory_bytes)
            .fold(0_u64, u64::saturating_add);
        let stop_bytes = self
            .stop_operations
            .iter()
            .map(HandoffStopOperation::control_memory_bytes)
            .fold(0_u64, u64::saturating_add);
        if input_bytes.max(stop_bytes) > self.resources.control_state_bytes {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "handoff Input or Stop state exceeds its preserved runtime policy",
            ));
        }
        let mut stop_runs = HashSet::new();
        let mut stop_keys = HashSet::new();
        for operation in &self.stop_operations {
            operation
                .validate()
                .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error))?;
            if !stop_runs.insert(operation.run_id)
                || !stop_keys.insert(operation.operation_key.clone())
            {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "handoff native Stop operations must have unique Runs and keys",
                ));
            }
        }
        Ok(())
    }
}

/// Read and validate one handoff manifest from an inherited descriptor.
///
/// Takes ownership of `fd` (closing it on return) and reads the single NDJSON
/// manifest line the outgoing image wrote. Fails closed on an unreadable
/// descriptor or a manifest outside the declared accepted schema set,
/// so a mismatched upgrade never misreads fd numbers.
///
/// # Errors
///
/// Returns an error for unreadable descriptors, unqualified formats or
/// malformed or unfunded state.
pub(crate) fn read_manifest(fd: OwnedFd, limit: u64) -> std::io::Result<HandoffManifest> {
    use std::io::Read;
    let manifest_fd = fd.as_raw_fd();
    let mut file = std::fs::File::from(fd);
    let mut buf = Vec::new();
    file.by_ref()
        .take(limit.saturating_add(1))
        .read_to_end(&mut buf)?;
    if buf.len() as u64 > limit {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "handoff manifest exceeds the preserved byte budget",
        ));
    }
    let manifest: HandoffManifest = serde_json::from_slice(&buf)
        .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error))?;
    if !READERS.iter().any(|&(_, schema)| schema == manifest.schema) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "unknown handoff manifest schema",
        ));
    }
    manifest.validate(manifest_fd)?;
    if buf.len() as u64 > manifest.resources.handoff_bytes {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "handoff exceeds its own runtime policy",
        ));
    }
    Ok(manifest)
}

struct BoundedWriter<W> {
    inner: W,
    remaining: u64,
}

impl<W: std::io::Write> std::io::Write for BoundedWriter<W> {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        if data.len() as u64 > self.remaining {
            return Err(std::io::Error::other(
                "handoff exceeds handoff_bytes; upgrade remains reversible",
            ));
        }
        let written = std::io::Write::write(&mut self.inner, data)?;
        self.remaining -= written as u64;
        Ok(written)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        std::io::Write::flush(&mut self.inner)
    }
}

#[cfg(test)]
mod tests {
    use crate::native_control::HandoffTerminalReplies;
    use ctxmux_protocol::{
        AppliedInputRange, ErrorCode, InputOperationKey, ProtocolError, StopDisposition,
        StopOperationKey, TerminalReplyOutcome, TerminalReplyReceipt,
    };

    use crate::{
        creation::{HandoffStopOperation, HandoffStopOutcome},
        native_control::HandoffInputOperation,
    };

    use super::*;

    fn read_fixture(manifest: &HandoffManifest) -> std::io::Result<HandoffManifest> {
        use std::io::Write;

        let (reader, writer) = rustix::pipe::pipe().unwrap();
        let mut writer = std::fs::File::from(writer);
        writer
            .write_all(&serde_json::to_vec(manifest).unwrap())
            .unwrap();
        writer.write_all(b"\n").unwrap();
        drop(writer);
        read_manifest(reader, manifest.resources.handoff_bytes)
    }

    #[test]
    fn round_trips_through_json_and_lists_all_fds() {
        let manifest = HandoffManifest::new(
            "epoch-xyz".to_string(),
            3,
            4,
            vec![
                HandoffRun {
                    resize_revision: 0,
                    clipboard: None,
                    terminal: None,
                    run_id: RunId::new(),
                    child_pid: 4321,
                    master_fd: 7,
                    input_state: HandoffInputState::empty(),
                },
                HandoffRun {
                    resize_revision: 0,
                    clipboard: None,
                    terminal: None,
                    run_id: RunId::new(),
                    child_pid: 8765,
                    master_fd: 9,
                    input_state: HandoffInputState::empty(),
                },
            ],
        );
        let bytes = serde_json::to_vec(&manifest).unwrap();
        let parsed: HandoffManifest = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(parsed, manifest);
        assert_eq!(parsed.listener_fd, 3);
        assert_eq!(parsed.state_lock_fd, 4);
        // listener_fd and state_lock_fd lead, then each run's master_fd in order.
        assert_eq!(parsed.all_fds(), vec![3, 4, 7, 9]);
        assert_eq!(parsed.schema, HANDOFF_SCHEMA);
    }

    #[test]
    fn policy_optional_quotas_round_trip_through_versioned_manifest() {
        for quotas in [
            (None, None, None),
            (Some(128 * 1024), Some(8192), Some(4096)),
        ] {
            let mut manifest = HandoffManifest::new("policy-epoch".to_owned(), 3, 4, vec![]);
            manifest.resources.database_bytes = quotas.0;
            manifest.resources.durable_replay_bytes = quotas.1;
            manifest.resources.durable_run_output_bytes = quotas.2;
            let parsed: HandoffManifest =
                serde_json::from_slice(&serde_json::to_vec(&manifest).unwrap()).unwrap();
            assert_eq!(
                parsed.resources, manifest.resources,
                "original configured quotas must survive planned exec unchanged"
            );
            assert_eq!(parsed.schema, HANDOFF_SCHEMA);
        }
    }

    #[test]
    fn reads_manifest_from_a_pipe_fd() {
        use std::io::Write;
        let (reader, writer) = rustix::pipe::pipe().unwrap();
        let mut writer = std::fs::File::from(writer);
        let manifest = HandoffManifest::new(
            DaemonInstanceId::new().to_string(),
            100,
            101,
            vec![HandoffRun {
                resize_revision: 0,
                clipboard: None,
                terminal: None,
                run_id: RunId::new(),
                child_pid: 4321,
                master_fd: 102,
                input_state: HandoffInputState::empty(),
            }],
        );
        writer
            .write_all(&serde_json::to_vec(&manifest).unwrap())
            .unwrap();
        writer.write_all(b"\n").unwrap();
        drop(writer); // EOF so read_to_end returns
        let parsed = read_manifest(reader, manifest.resources.handoff_bytes).unwrap(); // reader is an OwnedFd → moved in
        assert_eq!(parsed, manifest);
    }

    #[test]
    fn input_payload_uses_compact_base64_and_round_trips_exact_bytes() {
        let manifest = HandoffManifest::new(
            DaemonInstanceId::new().to_string(),
            100,
            101,
            vec![HandoffRun {
                resize_revision: 0,
                clipboard: None,
                terminal: None,
                run_id: RunId::new(),
                child_pid: 4321,
                master_fd: 102,
                input_state: HandoffInputState {
                    terminal_replies: HandoffTerminalReplies::default(),
                    applied_input_bytes: 3,
                    input_failure: None,
                    operations: vec![HandoffInputOperation::Completed {
                        key: InputOperationKey::new("compact-bytes").unwrap(),
                        expected_byte: 0,
                        cursor_policy: ctxmux_protocol::InputCursorPolicy::Exact,
                        data: vec![0, 255, 1],
                        range: AppliedInputRange {
                            start_byte: 0,
                            end_byte: 3,
                        },
                    }],
                },
            }],
        );

        let bytes = serde_json::to_vec(&manifest).unwrap();
        let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(
            value.pointer("/runs/0/input_state/operations/0/data"),
            Some(&serde_json::Value::String("AP8B".to_owned()))
        );
        assert_eq!(
            serde_json::from_slice::<HandoffManifest>(&bytes).unwrap(),
            manifest
        );
    }

    #[test]
    fn settled_stop_ledger_round_trips_in_the_versioned_manifest() {
        let operation = HandoffStopOperation {
            run_id: RunId::new(),
            operation_key: StopOperationKey::new("handoff-stop-result").unwrap(),
            outcome: HandoffStopOutcome::Accepted {
                disposition: StopDisposition::Forced,
            },
        };
        let manifest = HandoffManifest::new_with_stop_operations(
            DaemonInstanceId::new().to_string(),
            100,
            101,
            Vec::new(),
            vec![operation.clone()],
        );

        let parsed = read_fixture(&manifest).expect("read handed-off Stop ledger");
        assert_eq!(parsed.schema, HANDOFF_SCHEMA);
        assert_eq!(parsed.stop_operations, [operation]);
    }

    #[test]
    fn input_diagnostics_follow_the_configured_budget_before_owner_extraction() {
        let mut manifest = HandoffManifest::new(
            DaemonInstanceId::new().to_string(),
            100,
            101,
            vec![HandoffRun {
                resize_revision: 0,
                clipboard: None,
                terminal: None,
                run_id: RunId::new(),
                child_pid: 4321,
                master_fd: 102,
                input_state: HandoffInputState {
                    terminal_replies: HandoffTerminalReplies::default(),
                    applied_input_bytes: 0,
                    input_failure: Some(ProtocolError::new(
                        ErrorCode::Io,
                        "x".repeat(
                            super::super::native_control::INPUT_RESULT_DIAGNOSTIC_RESERVE_BYTES + 1,
                        ),
                    )),
                    operations: Vec::new(),
                },
            }],
        );

        let original = manifest.runs.clone();
        // The original complete diagnostic remains unchanged. This is an
        // operator-policy boundary, not a permanent 4096-byte semantic limit.
        manifest.resources.control_state_bytes =
            super::super::native_control::INPUT_RESULT_DIAGNOSTIC_RESERVE_BYTES as u64;
        assert_eq!(
            manifest.validate(99).unwrap_err().kind(),
            std::io::ErrorKind::InvalidData
        );
        assert_eq!(manifest.runs, original);
        manifest.resources.control_state_bytes =
            (super::super::native_control::INPUT_RESULT_DIAGNOSTIC_RESERVE_BYTES + 1) as u64;
        manifest.validate(99).unwrap();
        assert_eq!(read_fixture(&manifest).unwrap(), manifest);
    }

    /// Every `path:type` pair a value serializes to, array indices collapsed to
    /// `[]` so a fixture holding two Runs reads as the same shape as one holding
    /// one. This is the manifest's wire shape reduced to something comparable.
    fn shape(value: &serde_json::Value, into: &mut Vec<String>, path: &str) {
        match value {
            serde_json::Value::Object(map) => {
                for (key, child) in map {
                    let child_path = format!("{path}.{key}");
                    into.push(format!("{child_path}:{}", type_of(child)));
                    shape(child, into, &child_path);
                }
            }
            serde_json::Value::Array(items) => {
                let item_path = format!("{path}[]");
                for item in items {
                    if !item.is_object() {
                        into.push(format!("{item_path}:{}", type_of(item)));
                    }
                    shape(item, into, &item_path);
                }
            }
            _ => {}
        }
    }

    fn type_of(value: &serde_json::Value) -> &'static str {
        match value {
            serde_json::Value::Null => "null",
            serde_json::Value::Bool(_) => "bool",
            serde_json::Value::Number(_) => "number",
            serde_json::Value::String(_) => "string",
            serde_json::Value::Array(_) => "array",
            serde_json::Value::Object(_) => "object",
        }
    }

    #[test]
    #[allow(
        clippy::too_many_lines,
        reason = "one exact schema-shape oracle lists every field; splitting the list obscures drift review"
    )]
    fn takeover_contract_pins_the_token_and_manifest_shape() {
        assert_eq!(HANDOFF_SCHEMA, "ctxmux.daemon-handoff.v24");
        // Pin the serialized shape separately from the durable format that the
        // same token also protects. An incompatible change is fenced by the
        // outgoing daemon before extraction and checked again by the reader.
        let manifest = HandoffManifest::new_with_stop_operations(
            DaemonInstanceId::new().to_string(),
            100,
            101,
            vec![HandoffRun {
                resize_revision: 0,
                clipboard: None,
                terminal: Some(
                    serde_json::from_str(
                        r#"{"resize_revision":2,"parser":{"screen":{},"lexical":null,"live_osc":{"output_end":14,"escape_end":null}},"default_colors":{"host":[[1,2,3],[4,5,6]],"overrides":[null,[7,8,9]]}}"#,
                    )
                    .unwrap(),
                ),
                run_id: RunId::new(),
                child_pid: 4321,
                master_fd: 102,
                input_state: HandoffInputState {
                    applied_input_bytes: 10,
                    input_failure: None,
                    operations: vec![HandoffInputOperation::Completed {
                        key: InputOperationKey::new("shape-lock").unwrap(),
                        expected_byte: 0,
                        cursor_policy: ctxmux_protocol::InputCursorPolicy::Exact,
                        data: vec![0, 255, 1],
                        range: AppliedInputRange {
                            start_byte: 0,
                            end_byte: 3,
                        },
                    }],
                    terminal_replies: HandoffTerminalReplies {
                        covers_after_output_byte: 4,
                        through_output_byte: 14,
                        receipts: vec![
                            TerminalReplyReceipt {
                                query_end_byte: 8,
                                query_start_byte: Some(0),
                                outcome: TerminalReplyOutcome::Applied {
                                    applied_range: AppliedInputRange {
                                        start_byte: 3,
                                        end_byte: 10,
                                    },
                                },
                            },
                            TerminalReplyReceipt {
                                query_end_byte: 11,
                                query_start_byte: None,
                                outcome: TerminalReplyOutcome::Unknown {
                                    confirmed_input_bytes: Some(2),
                                },
                            },
                            TerminalReplyReceipt {
                                query_end_byte: 14,
                                query_start_byte: None,
                                outcome: TerminalReplyOutcome::NotApplied {},
                            },
                        ],
                    },
                },
            }],
            vec![HandoffStopOperation {
                run_id: RunId::new(),
                operation_key: StopOperationKey::new("shape-lock-stop").unwrap(),
                outcome: HandoffStopOutcome::Accepted {
                    disposition: StopDisposition::Forced,
                },
            }],
        );

        let mut observed = Vec::new();
        shape(&serde_json::to_value(&manifest).unwrap(), &mut observed, "");
        observed.sort();
        observed.dedup();

        let expected = [
            ".closed_inputs:array",
            ".resources:object",
            ".resources.live_runs:null",
            ".resources.retained_runs:null",
            ".resources.hot_output_bytes:number",
            ".resources.live_event_bytes:number",
            ".resources.run_output_bytes:number",
            ".resources.metadata_bytes:number",
            ".resources.durable_replay_bytes:null",
            ".resources.durable_run_output_bytes:null",
            ".resources.database_bytes:null",
            ".resources.wal_checkpoint_bytes:number",
            ".resources.handoff_bytes:number",
            ".resources.control_state_bytes:number",
            ".resources.diagnostic_queue_bytes:number",
            ".resources.diagnostic_record_bytes:number",
            ".resources.creation_workers:number",
            ".resources.foreground_observation_workers:number",
            ".resources.foreground_observation_bytes:number",
            ".resources.foreground_observation_timeout_ms:number",
            ".resources.input_turn_commands:number",
            ".resources.input_turn_bytes:number",
            ".resources.stop_admission_timeout_ms:number",
            ".resources.cleanup_workers:number",
            ".resources.finalize_workers:number",
            ".resources.input_queue_commands:number",
            ".resources.input_queue_bytes:number",
            ".resources.input_result_entries:number",
            ".resources.input_result_bytes:number",
            ".resources.tmux_discovery_bytes:number",
            ".schema:string",
            ".epoch:string",
            ".listener_fd:number",
            ".listener_identity:object",
            ".listener_identity.device:number",
            ".listener_identity.inode:number",
            ".state_lock_fd:number",
            ".runs:array",
            ".runs[].run_id:string",
            ".runs[].resize_revision:number",
            ".runs[].child_pid:number",
            ".runs[].master_fd:number",
            ".runs[].terminal:object",
            ".runs[].terminal.resize_revision:number",
            ".runs[].terminal.parser:object",
            ".runs[].terminal.parser.screen:object",
            ".runs[].terminal.parser.lexical:null",
            ".runs[].terminal.parser.live_osc:object",
            ".runs[].terminal.parser.live_osc.output_end:number",
            ".runs[].terminal.parser.live_osc.escape_end:null",
            ".runs[].terminal.default_colors:object",
            ".runs[].terminal.default_colors.host:array",
            ".runs[].terminal.default_colors.host[]:array",
            ".runs[].terminal.default_colors.host[][]:number",
            ".runs[].terminal.default_colors.overrides:array",
            ".runs[].terminal.default_colors.overrides[]:array",
            ".runs[].terminal.default_colors.overrides[]:null",
            ".runs[].terminal.default_colors.overrides[][]:number",
            ".runs[].input_state:object",
            ".runs[].input_state.applied_input_bytes:number",
            ".runs[].input_state.input_failure:null",
            ".runs[].input_state.operations:array",
            ".runs[].input_state.operations[].outcome:string",
            ".runs[].input_state.operations[].key:string",
            ".runs[].input_state.operations[].expected_byte:number",
            ".runs[].input_state.operations[].cursor_policy:string",
            ".runs[].input_state.operations[].data:string",
            ".runs[].input_state.operations[].range:object",
            ".runs[].input_state.operations[].range.start_byte:number",
            ".runs[].input_state.operations[].range.end_byte:number",
            ".runs[].input_state.terminal_replies:object",
            ".runs[].input_state.terminal_replies.covers_after_output_byte:number",
            ".runs[].input_state.terminal_replies.through_output_byte:number",
            ".runs[].input_state.terminal_replies.receipts:array",
            ".runs[].input_state.terminal_replies.receipts[].query_end_byte:number",
            ".runs[].input_state.terminal_replies.receipts[].query_start_byte:number",
            ".runs[].input_state.terminal_replies.receipts[].outcome:object",
            ".runs[].input_state.terminal_replies.receipts[].outcome.state:string",
            ".runs[].input_state.terminal_replies.receipts[].outcome.applied_range:object",
            ".runs[].input_state.terminal_replies.receipts[].outcome.applied_range.start_byte:number",
            ".runs[].input_state.terminal_replies.receipts[].outcome.applied_range.end_byte:number",
            ".runs[].input_state.terminal_replies.receipts[].outcome.confirmed_input_bytes:number",
            ".stop_operations:array",
            ".stop_operations[].run_id:string",
            ".stop_operations[].operation_key:string",
            // The Stop outcome is an internally tagged enum, so its tag and
            // payload nest under `outcome` rather than flattening beside it.
            ".stop_operations[].outcome:object",
            ".stop_operations[].outcome.outcome:string",
            ".stop_operations[].outcome.disposition:string",
        ];
        // Sorted rather than compared in fixture order: the entries above read
        // top-down like the struct, and nothing about this check should depend on
        // a reader knowing that '.' sorts before ':'.
        let mut expected: Vec<String> = expected.iter().map(|s| (*s).to_owned()).collect();
        expected.sort();
        assert_eq!(
            observed, expected,
            "the handoff manifest's serialized shape moved. A reader built before \
             this change cannot parse what this image now writes, and it finds out \
             only after an execve it cannot undo — every live Run dies. Bump \
             HANDOFF_SCHEMA (currently {HANDOFF_SCHEMA}) and this fixture together."
        );
    }

    fn accepts_current(text: &str) -> bool {
        validate_target(text).is_ok()
    }

    #[test]
    fn a_version_line_round_trips_through_its_own_parser() {
        let line = version_output();
        assert!(
            line.lines()
                .next()
                .unwrap()
                .ends_with(", handoff ctxmux.daemon-handoff.v20)")
        );
        assert!(accepts_current(&line));
        assert!(accepts_current(&format!("{line}\n")));
        assert!(!accepts_current(&format!("{line}\nextra\n")));
        assert!(!accepts_current(&format!("{line}\n\n")));
        let (header, record) = line.split_once('\n').unwrap();
        assert!(!accepts_current(header));
        assert!(!accepts_current(&line.replace(
            &format!("protocol {PROTOCOL_VERSION}"),
            "protocol 30"
        )));
        assert!(!accepts_current(&line.replace(
            "handoff ctxmux.daemon-handoff.v20",
            "handoff unqualified"
        )));
        for (field, bad) in [
            ("schema", serde_json::json!("unknown")),
            ("stateSchema", serde_json::json!(7)),
            ("protocol", serde_json::json!(30)),
            ("writes", serde_json::json!(ORIGINAL_SCHEMA)),
            (
                "accepts",
                serde_json::json!([{"protocol":30,"handoff":HANDOFF_SCHEMA}]),
            ),
        ] {
            let mut target: serde_json::Value = serde_json::from_str(record).unwrap();
            target[field] = bad;
            assert!(!accepts_current(&format!("{header}\n{target}")), "{field}");
        }
        // A binary predating the token declares nothing — which must not read as
        // a match, or the probe would wave through exactly the image it exists
        // to catch.
        assert!(!accepts_current("ctxmuxd 0.1.0 (protocol 16)"));
    }

    #[test]
    fn generation_25_restores_exact_input_without_new_terminal_fields() {
        use std::io::{Seek, Write};

        // Use the original emitted shape. Re-serializing a current manifest
        // with a changed tag cannot catch missing-field incompatibilities.
        let live = RunId::new();
        let closed = RunId::new();
        let input = serde_json::json!({
            "applied_input_bytes": 1,
            "input_failure": null,
            "operations": [{
                "outcome": "completed",
                "key": "existing-input",
                "expected_byte": 0,
                "data": "QQ==",
                "range": {"start_byte": 0, "end_byte": 1}
            }]
        });
        let resources = ResourceLimits::default();
        let original = serde_json::json!({
            "schema": "ctxmux.daemon-handoff.v20",
            "epoch": DaemonInstanceId::new(),
            "listener_fd": 100, "listener_identity": {"device": 1, "inode": 2},
            "state_lock_fd": 101,
            "runs": [{
                "run_id": live, "resize_revision": 1,
                "child_pid": 4321, "master_fd": 102, "input_state": input,
            }],
            "closed_inputs": [{
                "run_id": closed, "resize_revision": 2, "input_state": input,
            }],
            "stop_operations": [],
            "resources": resources,
        });
        let mut file = tempfile::tempfile().unwrap();
        writeln!(file, "{original}").unwrap();
        file.rewind().unwrap();
        let restored = read_manifest(file.into(), resources.handoff_bytes).unwrap();
        assert_eq!(restored.runs[0].run_id, live);
        assert_eq!(restored.closed_inputs[0].run_id, closed);
        assert_eq!(restored.closed_inputs[0].resize_revision, 2);
        assert_eq!(restored.closed_inputs[0].current_size, None);
        assert!(restored.runs[0].terminal.is_none());
        for state in restored.input_states() {
            assert_eq!(state.applied_input_bytes, 1);
            assert_eq!(state.terminal_replies, HandoffTerminalReplies::default());
            assert!(matches!(
                state.operations.as_slice(),
                [HandoffInputOperation::Completed {
                    cursor_policy: ctxmux_protocol::InputCursorPolicy::Exact,
                    data,
                    ..
                }] if data == b"A"
            ));
        }
    }

    #[test]
    fn directional_readers_exclude_both_colliding_generation_31_images() {
        let declaration = version_output();
        let (header, record) = declaration.split_once('\n').unwrap();
        let contract: serde_json::Value = serde_json::from_str(record).unwrap();
        assert_eq!(
            contract,
            serde_json::json!({
                "schema": "ctxmux.handoff-contract.v1",
                "protocol": 32,
                "stateSchema": 12,
                "writes": "ctxmux.daemon-handoff.v24",
                "accepts": [
                    {"protocol": 25, "handoff": "ctxmux.daemon-handoff.v20"},
                    {"protocol": 32, "handoff": "ctxmux.daemon-handoff.v24"},
                ],
            })
        );
        let collision = declaration
            .replace("protocol 32", "protocol 31")
            .replace("\"protocol\":32", "\"protocol\":31")
            .replace(".v24", ".v22");
        assert!(!accepts_current(&collision));
        let mut ambiguous = contract;
        ambiguous["accepts"]
            .as_array_mut()
            .unwrap()
            .push(serde_json::json!({"protocol":32, "handoff":"ctxmux.daemon-handoff.v22"}));
        assert!(!accepts_current(&format!("{header}\n{ambiguous}")));
        assert!(!accepts_current(&declaration.replace(
            "handoff ctxmux.daemon-handoff.v20",
            "handoff ctxmux.daemon-handoff.v24",
        )));
        let mut manifest =
            HandoffManifest::new(DaemonInstanceId::new().to_string(), 100, 101, Vec::new());
        manifest.schema = "ctxmux.daemon-handoff.v20".into();
        assert_eq!(read_fixture(&manifest).unwrap(), manifest);
        for schema in ["ctxmux.daemon-handoff.v22", "ctxmux.daemon-handoff.v23"] {
            manifest.schema = schema.into();
            let refused = read_fixture(&manifest).unwrap_err();
            assert!(
                refused
                    .to_string()
                    .contains("unknown handoff manifest schema")
            );
        }
    }

    #[test]
    fn target_can_add_readers_without_qualifying_the_reverse_direction() {
        let mut target = Contract::current();
        target.protocol += 1;
        target.writes = "ctxmux.daemon-handoff.v25".into();
        target.accepts.reverse();
        target.accepts.push(Source {
            protocol: target.protocol,
            handoff: target.writes.clone(),
        });
        let declare = |target: &Contract| {
            format!(
                "ctxmuxd 0.2.0{}\n{}",
                target.header_suffix(),
                serde_json::to_string(target).unwrap()
            )
        };
        assert!(accepts_current(&declare(&target)));
        assert!(
            !Contract::current()
                .accepts
                .iter()
                .any(|s| s.protocol == target.protocol)
        );
        target.accepts.retain(|s| s.protocol != PROTOCOL_VERSION);
        assert!(!accepts_current(&declare(&target)));
    }

    #[test]
    fn an_unverifiable_exec_target_is_refused() {
        use std::os::unix::fs::PermissionsExt;

        // System echo implementations disagree on the shape of --version.
        // Probe successful executables with both missing and malformed contracts.
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("ctxmuxd");
        assert!(verify_exec_target(&target).is_err());
        for (suffix, reason) in [
            ("", "declares no directional handoff contract"),
            ("not-json\n", "declares an invalid handoff contract"),
        ] {
            std::fs::write(
                &target,
                format!("#!/bin/sh\n[ \"$1\" = --version ] || exit 1\nprintf '%s' 'ctxmuxd 0.1.0\n{suffix}'\n"),
            )
            .unwrap();
            std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o700)).unwrap();
            let error = verify_exec_target(&target).unwrap_err();
            assert!(error.contains(reason), "unexpected refusal: {error}");
        }
    }

    #[test]
    fn rejects_unknown_schema() {
        let manifest = HandoffManifest::new(
            "epoch-1".to_string(),
            3,
            4,
            vec![HandoffRun {
                resize_revision: 0,
                clipboard: None,
                terminal: None,
                run_id: RunId::new(),
                child_pid: 4321,
                master_fd: 7,
                input_state: HandoffInputState::empty(),
            }],
        );
        let mut value: serde_json::Value =
            serde_json::from_slice(&serde_json::to_vec(&manifest).unwrap()).unwrap();
        value["schema"] = serde_json::Value::String("ctxmux.daemon-handoff.v1".to_string());
        let old: HandoffManifest = serde_json::from_value(value).unwrap();
        let error = read_fixture(&old).unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
    }

    #[test]
    fn rejects_previous_shape_even_when_the_current_fields_are_present() {
        let mut manifest =
            HandoffManifest::new(DaemonInstanceId::new().to_string(), 100, 101, Vec::new());
        manifest.schema = "ctxmux.daemon-handoff.v10".to_owned();
        let error = read_fixture(&manifest).unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
        assert!(
            error
                .to_string()
                .contains("unknown handoff manifest schema")
        );
    }

    #[test]
    fn diagnostic_budget_covers_all_runs_and_stop_results_without_shedding() {
        let run_a = RunId::new();
        let run_b = RunId::new();
        let diagnostic =
            "x".repeat(crate::native_control::INPUT_RESULT_DIAGNOSTIC_RESERVE_BYTES + 1);
        let runs = [(run_a, 4321, 102), (run_b, 4322, 103)]
            .into_iter()
            .map(|(run_id, child_pid, master_fd)| HandoffRun {
                resize_revision: 0,
                clipboard: None,
                terminal: None,
                run_id,
                child_pid,
                master_fd,
                input_state: HandoffInputState {
                    terminal_replies: HandoffTerminalReplies::default(),
                    applied_input_bytes: 0,
                    input_failure: Some(ProtocolError::new(ErrorCode::Io, diagnostic.clone())),
                    operations: Vec::new(),
                },
            })
            .collect();
        let operation = HandoffStopOperation {
            run_id: run_a,
            operation_key: StopOperationKey::new("complete-diagnostic").unwrap(),
            outcome: HandoffStopOutcome::Unknown {
                failure: ctxmux_protocol::ControlFailure {
                    disposition: ctxmux_protocol::CommandDisposition::Unknown,
                    confirmed_input_bytes: None,
                    error: ProtocolError::new(ErrorCode::Io, diagnostic.clone()),
                },
            },
        };
        // The full failure is semantic truth. The reserved diagnostic allowance
        // must not be mistaken for a maximum message length during restoration.
        operation.validate().unwrap();
        let mut manifest = HandoffManifest::new_with_stop_operations(
            DaemonInstanceId::new().to_string(),
            100,
            101,
            runs,
            vec![operation],
        );
        let original = manifest.clone();
        let complete = diagnostic.len() * 3;
        assert_eq!(manifest.diagnostic_bytes(), complete);
        let input_bytes = manifest
            .input_states()
            .map(HandoffInputState::control_memory_bytes)
            .sum::<u64>();
        let stop_bytes = manifest
            .stop_operations
            .iter()
            .map(HandoffStopOperation::control_memory_bytes)
            .sum::<u64>();
        let funded = input_bytes.max(stop_bytes);
        manifest.resources.control_state_bytes = funded - 1;
        let mut file = tempfile::tempfile().unwrap();
        assert!(manifest.write_preflight(&mut file).is_err());
        assert_eq!(manifest.runs, original.runs);
        assert_eq!(manifest.stop_operations, original.stop_operations);
        manifest.resources.control_state_bytes = funded;
        manifest.write_preflight(&mut file).unwrap();
        let restored =
            read_manifest(OwnedFd::from(file), manifest.resources.handoff_bytes).unwrap();
        assert_eq!(restored, manifest);
        for (only_input, limit) in [(true, input_bytes), (false, stop_bytes)] {
            let mut isolated = manifest.clone();
            if only_input {
                isolated.stop_operations.clear();
            } else {
                isolated.runs.clear();
            }
            isolated.resources.control_state_bytes = limit - 1;
            let mut file = tempfile::tempfile().unwrap();
            assert!(isolated.write_preflight(&mut file).is_err());
            isolated.resources.control_state_bytes = limit;
            isolated.write_preflight(&mut file).unwrap();
            assert_eq!(
                read_manifest(file.into(), isolated.resources.handoff_bytes).unwrap(),
                isolated
            );
        }
    }

    #[test]
    fn funded_diagnostics_can_exceed_the_former_handoff_only_quota() {
        let message = "e".repeat(16 * 1024 * 1024 + 1);
        let operation = HandoffStopOperation {
            run_id: RunId::new(),
            operation_key: StopOperationKey::new("funded-large-diagnostic").unwrap(),
            outcome: HandoffStopOutcome::Unknown {
                failure: ctxmux_protocol::ControlFailure {
                    disposition: ctxmux_protocol::CommandDisposition::Unknown,
                    confirmed_input_bytes: None,
                    error: ProtocolError::new(ErrorCode::Io, message),
                },
            },
        };
        let mut manifest = HandoffManifest::new_with_stop_operations(
            DaemonInstanceId::new().to_string(),
            100,
            101,
            Vec::new(),
            vec![operation],
        );
        manifest.resources.control_state_bytes = manifest.stop_operations[0].control_memory_bytes();
        let mut file = tempfile::tempfile().unwrap();
        manifest.write_preflight(&mut file).unwrap();
        let restored = read_manifest(file.into(), manifest.resources.handoff_bytes).unwrap();
        assert_eq!(
            restored, manifest,
            "full unknown outcome survives without a second quota"
        );
    }

    #[test]
    fn rejects_duplicate_descriptors_runs_and_input_keys() {
        let run_id = RunId::new();
        let epoch = DaemonInstanceId::new().to_string();

        let duplicate_fd = HandoffManifest::new(epoch.clone(), 100, 100, Vec::new());
        assert_eq!(
            duplicate_fd.validate(99).unwrap_err().kind(),
            std::io::ErrorKind::InvalidData
        );

        let duplicate_run = HandoffManifest::new(
            epoch.clone(),
            100,
            101,
            vec![
                HandoffRun {
                    resize_revision: 0,
                    clipboard: None,
                    terminal: None,
                    run_id,
                    child_pid: 1,
                    master_fd: 102,
                    input_state: HandoffInputState::empty(),
                },
                HandoffRun {
                    resize_revision: 0,
                    clipboard: None,
                    terminal: None,
                    run_id,
                    child_pid: 2,
                    master_fd: 103,
                    input_state: HandoffInputState::empty(),
                },
            ],
        );
        assert_eq!(
            duplicate_run.validate(99).unwrap_err().kind(),
            std::io::ErrorKind::InvalidData
        );

        let key = InputOperationKey::new("duplicate-handoff-key").unwrap();
        let duplicate_key = HandoffManifest::new(
            epoch,
            100,
            101,
            vec![HandoffRun {
                resize_revision: 0,
                clipboard: None,
                terminal: None,
                run_id: RunId::new(),
                child_pid: 1,
                master_fd: 102,
                input_state: HandoffInputState {
                    terminal_replies: HandoffTerminalReplies::default(),
                    applied_input_bytes: 2,
                    input_failure: None,
                    operations: vec![
                        HandoffInputOperation::Completed {
                            key: key.clone(),
                            expected_byte: 0,
                            cursor_policy: ctxmux_protocol::InputCursorPolicy::Exact,
                            data: b"A".to_vec(),
                            range: AppliedInputRange {
                                start_byte: 0,
                                end_byte: 1,
                            },
                        },
                        HandoffInputOperation::Completed {
                            key,
                            expected_byte: 1,
                            cursor_policy: ctxmux_protocol::InputCursorPolicy::Exact,
                            data: b"B".to_vec(),
                            range: AppliedInputRange {
                                start_byte: 1,
                                end_byte: 2,
                            },
                        },
                    ],
                },
            }],
        );
        assert_eq!(
            duplicate_key.validate(99).unwrap_err().kind(),
            std::io::ErrorKind::InvalidData
        );
    }

    #[test]
    fn rejects_inconsistent_input_cursor_truth() {
        let manifest = HandoffManifest::new(
            DaemonInstanceId::new().to_string(),
            100,
            101,
            vec![HandoffRun {
                resize_revision: 0,
                clipboard: None,
                terminal: None,
                run_id: RunId::new(),
                child_pid: 1,
                master_fd: 102,
                input_state: HandoffInputState {
                    terminal_replies: HandoffTerminalReplies::default(),
                    applied_input_bytes: 0,
                    input_failure: None,
                    operations: vec![HandoffInputOperation::Completed {
                        key: InputOperationKey::new("future-range").unwrap(),
                        expected_byte: 0,
                        cursor_policy: ctxmux_protocol::InputCursorPolicy::Exact,
                        data: b"A".to_vec(),
                        range: AppliedInputRange {
                            start_byte: 0,
                            end_byte: 1,
                        },
                    }],
                },
            }],
        );
        assert_eq!(
            manifest.validate(99).unwrap_err().kind(),
            std::io::ErrorKind::InvalidData
        );
    }

    /// A Run whose recoverable-Input ledger holds `payloads.len()` contiguous
    /// completed operations, each `payloads[i]` bytes, keyed by `prefix`.
    fn run_with_input(prefix: &str, master_fd: RawFd, payloads: &[usize]) -> HandoffRun {
        let mut operations = Vec::with_capacity(payloads.len());
        let mut cursor = 0_u64;
        for (index, &len) in payloads.iter().enumerate() {
            let end = cursor + len as u64;
            operations.push(HandoffInputOperation::Completed {
                key: InputOperationKey::new(format!("{prefix}-{index}")).unwrap(),
                expected_byte: cursor,
                cursor_policy: ctxmux_protocol::InputCursorPolicy::Exact,
                data: vec![b'x'; len],
                range: AppliedInputRange {
                    start_byte: cursor,
                    end_byte: end,
                },
            });
            cursor = end;
        }
        HandoffRun {
            resize_revision: 0,
            clipboard: None,
            terminal: None,
            run_id: RunId::new(),
            child_pid: 1,
            master_fd,
            input_state: HandoffInputState {
                terminal_replies: HandoffTerminalReplies::default(),
                applied_input_bytes: cursor,
                input_failure: None,
                operations,
            },
        }
    }

    #[test]
    fn funded_multi_run_inputs_can_exceed_the_former_handoff_only_quota() {
        // 129 one-MiB receipts cross the historical 128-MiB transfer quota.
        // This is a regression workload, not a production Run-count requirement.
        let runs = (0..129)
            .map(|index| run_with_input("funded", 102 + index, &[1024 * 1024]))
            .collect();
        let mut manifest =
            HandoffManifest::new(DaemonInstanceId::new().to_string(), 100, 101, runs);
        manifest.resources.control_state_bytes = manifest
            .input_states()
            .map(HandoffInputState::control_memory_bytes)
            .sum();
        assert!(manifest.retained_input_request_bytes() > 128 * 1024 * 1024);
        manifest.validate(99).unwrap();
    }

    #[test]
    fn upgrade_refuses_pressure_without_discarding_results() {
        let mut manifest = HandoffManifest::new(
            DaemonInstanceId::new().to_string(),
            100,
            101,
            vec![
                run_with_input("run-a", 102, &[600, 600]),
                run_with_input("run-b", 103, &[600, 600]),
            ],
        );
        let funded = manifest
            .input_states()
            .map(HandoffInputState::control_memory_bytes)
            .sum::<u64>();
        manifest.resources.control_state_bytes = funded - 1;
        let original = manifest.clone();
        let mut file = tempfile::tempfile().unwrap();
        assert!(manifest.write_preflight(&mut file).is_err());
        assert_eq!(manifest, original);
        assert_eq!(manifest.retained_input_request_bytes(), 2400);
        manifest.resources.control_state_bytes = funded;
        manifest.resources.handoff_bytes = 32;
        assert!(manifest.write_preflight(&mut file).is_err());
        manifest.resources.handoff_bytes = 64 * 1024;
        manifest.write_preflight(&mut file).unwrap();
        let parsed = read_manifest(file.into(), manifest.resources.handoff_bytes).unwrap();
        assert_eq!(parsed, manifest);
    }

    #[test]
    fn upgrade_never_sheds_unknown_stop_results() {
        let operation = HandoffStopOperation {
            run_id: RunId::new(),
            operation_key: StopOperationKey::new("stop-a").unwrap(),
            outcome: HandoffStopOutcome::Unknown {
                failure: ctxmux_protocol::ControlFailure {
                    confirmed_input_bytes: None,
                    error: ProtocolError::new(ErrorCode::Io, "diagnostic"),
                    disposition: ctxmux_protocol::CommandDisposition::Unknown,
                },
            },
        };
        let mut manifest = HandoffManifest::new_with_stop_operations(
            DaemonInstanceId::new().to_string(),
            100,
            101,
            Vec::new(),
            vec![operation.clone()],
        );
        let funded = operation.control_memory_bytes();
        manifest.resources.control_state_bytes = funded - 1;
        let mut file = tempfile::tempfile().unwrap();
        assert!(manifest.write_preflight(&mut file).is_err());
        assert_eq!(manifest.stop_operations, [operation]);
        manifest.resources.control_state_bytes = funded;
        manifest.write_preflight(&mut file).unwrap();
    }
}
