//! Versioned wire contract shared by ctxmux clients and the local daemon.

use std::{collections::BTreeMap, fmt};

use serde::{
    Deserialize, Serialize,
    de::{DeserializeOwned, DeserializeSeed, Error as _, MapAccess, SeqAccess, Visitor},
    ser::Error as _,
};
use thiserror::Error;
use ts_rs::TS;
use uuid::Uuid;

mod terminal_replay;
pub use terminal_replay::{
    NATIVE_BASIC_VT_HISTORY_ROWS, TerminalReplayPart, visit_terminal_replay_tail,
};

/// Current protocol generation developed in this repository.
pub const PROTOCOL_VERSION: u16 = 32;

/// Enumerate only currently owned live Runs with the standard List cursor.
pub const RUNTIME_CAPABILITY_NATIVE_LIST_LIVE: &str = "native.list_live";
/// Start a daemon-owned native Run.
pub const RUNTIME_CAPABILITY_NATIVE_START: &str = "native.start";
pub const RUNTIME_CAPABILITY_NATIVE_TERMINAL_READ_POSITION: &str = "native.terminal_read_position";

/// One-shot bounded output and retained-screen reads, without live attachment.
pub const RUNTIME_CAPABILITY_OUTPUT_PAGE: &str = "output.page";

/// Opt in to Native ownership for supported live terminal queries.
pub const RUNTIME_CAPABILITY_NATIVE_TERMINAL_REPLIES: &str = "native.terminal_replies";
/// Identity profiles supported by the current Native reply endpoint.
pub const NATIVE_TERMINAL_REPLY_VERSION: u64 = 5;
/// Exclusive live clipboard effect lane for a caller-designated host.
pub const RUNTIME_CAPABILITY_NATIVE_CLIPBOARD: &str = "native.clipboard";
/// Current contract for claiming and settling a live clipboard effect.
pub const NATIVE_CLIPBOARD_VERSION: u64 = 1;

/// Read one complete native foreground group without changing its Run.
pub const RUNTIME_CAPABILITY_FOREGROUND_OBSERVATION: &str = "native.foreground_observation";

/// Open an exact native Run input connection independent of output.
pub const RUNTIME_CAPABILITY_NATIVE_INPUT_CHANNEL: &str = "native.input_channel";

/// Return the exact applied byte range for one ordinary native Input.
pub const RUNTIME_CAPABILITY_NATIVE_INPUT_RANGE: &str = "native.input_range";

/// Apply or recover one caller-keyed native Input operation.
pub const RUNTIME_CAPABILITY_NATIVE_RECOVERABLE_INPUT: &str = "native.recoverable_input";

/// Observe one caller-keyed native Input receipt without submitting its bytes.
pub const RUNTIME_CAPABILITY_NATIVE_INPUT_RECEIPT: &str = "native.input_receipt";

/// Apply or recover one caller-keyed native complete-session Stop operation.
pub const RUNTIME_CAPABILITY_NATIVE_RECOVERABLE_STOP: &str = "native.recoverable_stop";

/// Execute a portable Level A fork from a compatible retained Run.
pub const RUNTIME_CAPABILITY_NATIVE_FORK_LEVEL_A: &str = "native.fork_level_a";

/// Execute a complete caller-materialized Level B Run specification.
pub const RUNTIME_CAPABILITY_NATIVE_EXECUTE_MATERIALIZED_LEVEL_B: &str =
    "native.execute_materialized_level_b";

/// Discover panes through an explicitly selected public tmux endpoint.
pub const RUNTIME_CAPABILITY_TMUX_DISCOVER: &str = "tmux.discover";

/// Import one pane as a read-only memory-only Run.
pub const RUNTIME_CAPABILITY_TMUX_IMPORT: &str = "tmux.import";

/// Retain Runtime identity and historical Run state in one state directory.
pub const RUNTIME_CAPABILITY_PERSISTENT_STATE: &str = "services.persistent_state";

/// Observe bounded Run storage facts without waiting for the persistence actor.
pub const RUNTIME_CAPABILITY_STORAGE_OBSERVATION: &str = "services.storage_observation";

/// Read the current retained creation-key mapping without creating a Run.
pub const RUNTIME_CAPABILITY_CREATION_OBSERVATION: &str = "services.creation_observation";

/// Permanently fence an exact creation key in the original persistent store.
pub const RUNTIME_CAPABILITY_CREATION_RETIREMENT: &str = "services.creation_retirement";

/// Preserve live ownership across a validated planned exec-in-place upgrade.
pub const RUNTIME_CAPABILITY_PLANNED_EXEC_UPGRADE_CONTINUITY: &str =
    "services.planned_exec_upgrade_continuity";

/// Owner-host endpoint contract implemented by this client library.
///
/// This is a **client-side** fact, deliberately not a daemon capability and not a
/// wire field. A daemon reached through a forwarded socket observes an ordinary
/// local connection and cannot tell it apart from a same-machine client, so it
/// has no basis for advertising anything about the caller's network position.
/// The side that forwards is the local side, and this constant is what that side
/// publishes about itself.
///
/// A consumer therefore probes two separately owned facts:
///
/// - this constant, for the endpoint contract the linked client implements;
/// - the ordinary [`RuntimeIdentity::capabilities`] record, for what the
///   owner-host daemon can actually do, enforced byte-exactly and fail-closed
///   before any business frame.
///
/// It names the argument shape, readiness rule, reachability semantics, and
/// teardown guarantees of that contract. It does not promise that a host is
/// reachable, that credentials work, that a daemon is listening, or that a Run is
/// controllable; those remain typed runtime failures rather than capability
/// answers.
pub const REMOTE_ENDPOINT_CONTRACT_VERSION: u32 = 1;

/// Maximum size of one JSON-lines frame.
pub const MAX_FRAME_BYTES: usize = 1024 * 1024;

/// Largest number of Run summaries the daemon returns in one `List` page.
///
/// List enumeration is paged specifically so it can never depend on the whole
/// fleet fitting in one [`MAX_FRAME_BYTES`] frame (the generation-15 defect this
/// replaces: an unpaged `Runs` frame silently dropped the connection once the
/// fleet's `RunInfo` rows crossed the cap). Two independent facts keep every
/// page inside the frame budget:
///
/// - a [`RunSummary`] is a thin, fixed-shape row — identity, backend *kind*,
///   pid, state, and three counters — with **no** `RunSpec`, so its encoded
///   size has a small constant ceiling that does not grow with a caller's
///   command line or environment; and
/// - this cap bounds how many such rows a page may carry.
///
/// `512` thin rows encode well under a megabyte with wide headroom (a summary is
/// on the order of a couple hundred bytes at most), so the page limit is a
/// throughput/latency knob rather than a safety boundary — the per-row shape is
/// what makes the frame safe. A caller learns more remains from the response's
/// `next_cursor`; it does not learn or depend on this exact number.
pub const LIST_MAX_PAGE_RUNS: usize = 512;

/// Maximum UTF-8 byte length of one caller-owned Run creation operation key.
pub const MAX_CREATE_OPERATION_KEY_BYTES: usize = 128;

/// Maximum UTF-8 byte length of one caller-owned native Input operation key.
pub const MAX_INPUT_OPERATION_KEY_BYTES: usize = 128;

/// Maximum UTF-8 byte length of one caller-owned native Stop operation key.
pub const MAX_STOP_OPERATION_KEY_BYTES: usize = 128;

/// Maximum UTF-8 byte length of one daemon-authored build identity.
pub const MAX_RUNTIME_BUILD_ID_BYTES: usize = 128;

/// Largest Runtime capability version that every public JavaScript client can
/// represent without rounding.
pub const MAX_RUNTIME_CAPABILITY_VERSION: u64 = 9_007_199_254_740_991;

/// Why one Runtime capability version is outside the public cross-language
/// numeric domain.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum RuntimeCapabilityVersionError {
    /// Zero never names an implemented contract version.
    #[error("Runtime capability version must be greater than zero")]
    Zero,
    /// JavaScript cannot represent the value without rounding.
    #[error("Runtime capability version {actual} exceeds the safe-integer maximum {maximum}")]
    ExceedsSafeInteger {
        /// Rejected version.
        actual: u64,
        /// Largest accepted version.
        maximum: u64,
    },
}

/// Validate one Runtime capability version shared by advertisements and
/// client-local requirements.
///
/// # Errors
///
/// Returns [`RuntimeCapabilityVersionError::Zero`] for zero and
/// [`RuntimeCapabilityVersionError::ExceedsSafeInteger`] for a value greater
/// than [`MAX_RUNTIME_CAPABILITY_VERSION`].
pub const fn validate_runtime_capability_version(
    version: u64,
) -> Result<(), RuntimeCapabilityVersionError> {
    if version == 0 {
        return Err(RuntimeCapabilityVersionError::Zero);
    }
    if version > MAX_RUNTIME_CAPABILITY_VERSION {
        return Err(RuntimeCapabilityVersionError::ExceedsSafeInteger {
            actual: version,
            maximum: MAX_RUNTIME_CAPABILITY_VERSION,
        });
    }
    Ok(())
}

/// Attachment-local correlation identity for one control command.
///
/// The first ID is one and later IDs are strictly greater; gaps are allowed, so
/// the daemon need retain only the latest structurally valid ID it observed.
/// IDs are not idempotency keys, replay credentials, or identities that survive
/// reconnect.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, TS)]
#[serde(transparent)]
#[ts(type = "number")]
pub struct AttachmentCommandId(u32);

impl AttachmentCommandId {
    /// Validate one attachment-local command identity.
    ///
    /// # Errors
    ///
    /// Returns [`AttachmentCommandIdError`] when `value` is zero.
    pub const fn new(value: u32) -> Result<Self, AttachmentCommandIdError> {
        if value == 0 {
            return Err(AttachmentCommandIdError::Zero);
        }
        Ok(Self(value))
    }

    /// Return the numeric correlation identity.
    #[must_use]
    pub const fn get(self) -> u32 {
        self.0
    }
}

impl<'de> Deserialize<'de> for AttachmentCommandId {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        Self::new(u32::deserialize(deserializer)?).map_err(D::Error::custom)
    }
}

impl TryFrom<u32> for AttachmentCommandId {
    type Error = AttachmentCommandIdError;

    fn try_from(value: u32) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

impl From<AttachmentCommandId> for u32 {
    fn from(value: AttachmentCommandId) -> Self {
        value.get()
    }
}

/// Invalid attachment-local control correlation identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum AttachmentCommandIdError {
    /// Zero is reserved so every accepted command has a positive identity.
    #[error("attachment command id must be greater than zero")]
    Zero,
}

/// Caller-owned idempotency key for one bounded Run creation operation.
///
/// Equality is exact over the UTF-8 bytes. The key identifies no Session and
/// carries no mutable metadata; it is retained only with the Run it created.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, TS)]
#[serde(transparent)]
#[ts(type = "string")]
pub struct CreateOperationKey(String);

impl CreateOperationKey {
    /// Validate and retain one opaque operation key.
    ///
    /// # Errors
    ///
    /// Returns [`CreateOperationKeyError`] when the key is empty or exceeds
    /// [`MAX_CREATE_OPERATION_KEY_BYTES`] UTF-8 bytes.
    pub fn new(value: impl Into<String>) -> Result<Self, CreateOperationKeyError> {
        let key = Self(value.into());
        key.validate()?;
        Ok(key)
    }

    /// Generate a fresh opaque operation key for one creation attempt.
    #[must_use]
    pub fn random() -> Self {
        Self(Uuid::new_v4().to_string())
    }

    /// Return the exact opaque value.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Validate a key received through an untrusted protocol decoder.
    ///
    /// # Errors
    ///
    /// Returns [`CreateOperationKeyError`] for an empty or oversized value.
    pub fn validate(&self) -> Result<(), CreateOperationKeyError> {
        let bytes = self.0.len();
        if bytes == 0 {
            return Err(CreateOperationKeyError::Empty);
        }
        if bytes > MAX_CREATE_OPERATION_KEY_BYTES {
            return Err(CreateOperationKeyError::TooLong {
                actual: bytes,
                maximum: MAX_CREATE_OPERATION_KEY_BYTES,
            });
        }
        Ok(())
    }
}

impl fmt::Display for CreateOperationKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

impl std::str::FromStr for CreateOperationKey {
    type Err = CreateOperationKeyError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::new(value)
    }
}

/// Invalid caller-owned Run creation operation key.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum CreateOperationKeyError {
    /// The key has no bytes.
    #[error("Run creation operation key must not be empty")]
    Empty,
    /// The UTF-8 representation exceeds the public bound.
    #[error("Run creation operation key is {actual} bytes; maximum is {maximum}")]
    TooLong { actual: usize, maximum: usize },
}

/// Identity of one running daemon incarnation.
///
/// A persistent daemon uses the same freshly generated value as its serving
/// epoch. The identity is never recovered as authority after restart.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, TS)]
#[serde(transparent)]
#[ts(type = "string")]
pub struct DaemonInstanceId(Uuid);

impl DaemonInstanceId {
    /// Allocate a new random daemon-incarnation identity.
    #[must_use]
    pub fn new() -> Self {
        Self(Uuid::new_v4())
    }
}

impl Default for DaemonInstanceId {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Display for DaemonInstanceId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

impl std::str::FromStr for DaemonInstanceId {
    type Err = uuid::Error;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        value.parse().map(Self)
    }
}

/// Identity of one logical Runtime endpoint.
///
/// Persistent mode stores this identity with the state directory so a cold
/// replacement retains the same Runtime while receiving a new daemon
/// incarnation. Memory-only mode allocates a fresh Runtime identity at daemon
/// startup. This identity is not a Run, build, host, Provider, or credential.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, TS)]
#[serde(transparent)]
#[ts(type = "string")]
pub struct RuntimeId(Uuid);

impl RuntimeId {
    /// Allocate a fresh logical Runtime identity.
    #[must_use]
    pub fn new() -> Self {
        Self(Uuid::new_v4())
    }
}

impl Default for RuntimeId {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Display for RuntimeId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

impl std::str::FromStr for RuntimeId {
    type Err = uuid::Error;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        value.parse().map(Self)
    }
}

/// Opaque identity of the daemon build serving one Runtime connection.
///
/// The value is suitable for equality checks across reconnect or planned
/// exec. It is not a binary signature, source attestation, host identity, or
/// authorization credential.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, TS)]
#[serde(transparent)]
#[ts(type = "string")]
pub struct RuntimeBuildId(String);

impl RuntimeBuildId {
    /// Validate one non-empty bounded build identity.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeBuildIdError`] when the value is empty or exceeds the
    /// public UTF-8 byte bound.
    pub fn new(value: impl Into<String>) -> Result<Self, RuntimeBuildIdError> {
        let identity = Self(value.into());
        identity.validate()?;
        Ok(identity)
    }

    /// Return the exact opaque value.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Validate an identity received through an untrusted protocol decoder.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeBuildIdError`] for an empty or oversized value.
    pub fn validate(&self) -> Result<(), RuntimeBuildIdError> {
        let bytes = self.0.len();
        if bytes == 0 {
            return Err(RuntimeBuildIdError::Empty);
        }
        if bytes > MAX_RUNTIME_BUILD_ID_BYTES {
            return Err(RuntimeBuildIdError::TooLong {
                actual: bytes,
                maximum: MAX_RUNTIME_BUILD_ID_BYTES,
            });
        }
        Ok(())
    }
}

impl<'de> Deserialize<'de> for RuntimeBuildId {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        Self::new(String::deserialize(deserializer)?).map_err(D::Error::custom)
    }
}

impl fmt::Display for RuntimeBuildId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

impl std::str::FromStr for RuntimeBuildId {
    type Err = RuntimeBuildIdError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::new(value)
    }
}

/// Invalid daemon-authored Runtime build identity.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum RuntimeBuildIdError {
    /// The identity has no bytes.
    #[error("Runtime build identity must not be empty")]
    Empty,
    /// The identity exceeds the public byte bound.
    #[error("Runtime build identity is {actual} bytes; maximum is {maximum}")]
    TooLong { actual: usize, maximum: usize },
}

/// Caller-owned identity for one recoverable native Input operation.
///
/// The key namespace is one `(daemon incarnation, Run)` pair. Equality is
/// byte-exact and conflict detection lasts only while the bounded Run-local
/// operation result remains pending or retained.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, TS)]
#[serde(transparent)]
#[ts(type = "string")]
pub struct InputOperationKey(String);

impl InputOperationKey {
    /// Validate and retain one opaque Input operation key.
    ///
    /// # Errors
    ///
    /// Returns [`InputOperationKeyError`] when the key is empty or exceeds
    /// [`MAX_INPUT_OPERATION_KEY_BYTES`] UTF-8 bytes.
    pub fn new(value: impl Into<String>) -> Result<Self, InputOperationKeyError> {
        let key = Self(value.into());
        key.validate()?;
        Ok(key)
    }

    /// Generate a fresh opaque key for one logical Input operation.
    #[must_use]
    pub fn random() -> Self {
        Self(Uuid::new_v4().to_string())
    }

    /// Return the exact opaque value.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Validate a key received through an untrusted protocol decoder.
    ///
    /// # Errors
    ///
    /// Returns [`InputOperationKeyError`] for an empty or oversized value.
    pub fn validate(&self) -> Result<(), InputOperationKeyError> {
        let bytes = self.0.len();
        if bytes == 0 {
            return Err(InputOperationKeyError::Empty);
        }
        if bytes > MAX_INPUT_OPERATION_KEY_BYTES {
            return Err(InputOperationKeyError::TooLong {
                actual: bytes,
                maximum: MAX_INPUT_OPERATION_KEY_BYTES,
            });
        }
        Ok(())
    }
}

impl fmt::Display for InputOperationKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

impl std::str::FromStr for InputOperationKey {
    type Err = InputOperationKeyError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::new(value)
    }
}

/// Invalid caller-owned native Input operation key.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum InputOperationKeyError {
    /// The key has no bytes.
    #[error("native Input operation key must not be empty")]
    Empty,
    /// The UTF-8 representation exceeds the public bound.
    #[error("native Input operation key is {actual} bytes; maximum is {maximum}")]
    TooLong { actual: usize, maximum: usize },
}

/// Caller-owned identity for one recoverable native Stop operation.
///
/// Equality is byte-exact. The daemon binds one key to one retained Run and
/// one daemon incarnation until that exact Run is collected.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, TS)]
#[serde(transparent)]
#[ts(type = "string")]
pub struct StopOperationKey(String);

impl StopOperationKey {
    /// Validate and retain one opaque Stop operation key.
    ///
    /// # Errors
    ///
    /// Returns [`StopOperationKeyError`] when the key is empty or exceeds
    /// [`MAX_STOP_OPERATION_KEY_BYTES`] UTF-8 bytes.
    pub fn new(value: impl Into<String>) -> Result<Self, StopOperationKeyError> {
        let key = Self(value.into());
        key.validate()?;
        Ok(key)
    }

    /// Generate a fresh opaque key for one logical Stop operation.
    #[must_use]
    pub fn random() -> Self {
        Self(Uuid::new_v4().to_string())
    }

    /// Return the exact opaque value.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Validate a key received through an untrusted protocol decoder.
    ///
    /// # Errors
    ///
    /// Returns [`StopOperationKeyError`] for an empty or oversized value.
    pub fn validate(&self) -> Result<(), StopOperationKeyError> {
        let bytes = self.0.len();
        if bytes == 0 {
            return Err(StopOperationKeyError::Empty);
        }
        if bytes > MAX_STOP_OPERATION_KEY_BYTES {
            return Err(StopOperationKeyError::TooLong {
                actual: bytes,
                maximum: MAX_STOP_OPERATION_KEY_BYTES,
            });
        }
        Ok(())
    }
}

impl fmt::Display for StopOperationKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

impl std::str::FromStr for StopOperationKey {
    type Err = StopOperationKeyError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::new(value)
    }
}

/// Invalid caller-owned native Stop operation key.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum StopOperationKeyError {
    /// The key has no bytes.
    #[error("native Stop operation key must not be empty")]
    Empty,
    /// The UTF-8 representation exceeds the public bound.
    #[error("native Stop operation key is {actual} bytes; maximum is {maximum}")]
    TooLong { actual: usize, maximum: usize },
}

/// Exact native Input byte range applied by one operation.
///
/// Ordinary empty Input has an empty range; recoverable Input is nonempty.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct AppliedInputRange {
    /// Inclusive applied-input cursor before this operation.
    pub start_byte: u64,
    /// Exclusive applied-input cursor after this operation.
    pub end_byte: u64,
}

/// Stable identity of a Run for the lifetime of its owning daemon.
///
/// The ordering is the total order of the underlying UUID's 16 big-endian
/// bytes, which is byte-for-byte the lexicographic order of its canonical
/// lowercase-hyphenated string form (fixed-position hyphens never change a
/// relative comparison). List enumeration relies on this equivalence: it pages
/// by ascending `RunId`, and that is the same order a caller sees when it sorts
/// the returned ids as strings, so a cursor stays meaningful without the client
/// having to know it is a UUID.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, TS)]
#[serde(transparent)]
#[ts(type = "string")]
pub struct RunId(Uuid);

impl RunId {
    /// Allocate a new random Run identity.
    #[must_use]
    pub fn new() -> Self {
        Self(Uuid::new_v4())
    }
}

impl Default for RunId {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Display for RunId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

impl std::str::FromStr for RunId {
    type Err = uuid::Error;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        value.parse().map(Self)
    }
}

/// PTY dimensions visible to a Run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct TerminalSize {
    /// Terminal columns.
    pub cols: u16,
    /// Terminal rows.
    pub rows: u16,
}

impl Default for TerminalSize {
    fn default() -> Self {
        Self { cols: 80, rows: 24 }
    }
}

/// Kind of one opaque input reference explicitly declared by a caller.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum RunInputKind {
    /// A workspace location or identity.
    Workspace,
    /// An artifact location or identity.
    Artifact,
    /// An opaque context or native-session identity.
    Context,
}

/// One opaque reference required to interpret or continue a Run.
///
/// The daemon records this value but never dereferences, copies, normalizes,
/// or infers ownership from it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct RunInputReference {
    /// Reference category visible to generic clients.
    pub kind: RunInputKind,
    /// Non-empty opaque reference value.
    pub reference: String,
}

/// Reply ownership explicitly chosen before the first output from a new PTY.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum TerminalReplyProfile {
    NativeDsrDa,
    XtermSixelIdentity,
    XtermSixelWithDefaultColors(TerminalDefaultColors),
}

/// Normalized foreground and background in RGB bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(deny_unknown_fields)]
pub struct TerminalDefaultColors {
    pub foreground: [u8; 3],
    pub background: [u8; 3],
}

impl TerminalReplyProfile {
    #[must_use]
    pub const fn default_colors(self) -> Option<[[u8; 3]; 2]> {
        match self {
            Self::XtermSixelWithDefaultColors(colors) => {
                Some([colors.foreground, colors.background])
            }
            Self::NativeDsrDa | Self::XtermSixelIdentity => None,
        }
    }
}

/// One exact live output query's disposition in the original input queue.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum TerminalReplyOutcome {
    Pending {},
    NotApplied {},
    Unknown {
        confirmed_input_bytes: Option<usize>,
    },
    Applied {
        applied_range: AppliedInputRange,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct TerminalReplyReceipt {
    pub query_end_byte: u64,
    /// Original start of a live query when the parser retained its introducer.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub query_start_byte: Option<u64>,
    pub outcome: TerminalReplyOutcome,
}

/// A bounded read from the native input owner, independent of Attachments.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct TerminalReplyObservation {
    pub run_id: RunId,
    pub process_id: u32,
    pub covers_after_output_byte: u64,
    pub through_output_byte: u64,
    pub applied_input_bytes: u64,
    pub replies: Vec<TerminalReplyReceipt>,
}

impl TerminalReplyObservation {
    /// A reader may only attribute exact, ordered intervals in this answer.
    #[must_use]
    pub fn valid_for(&self, run_id: RunId, after_output_byte: u64) -> bool {
        let mut query_end = self.covers_after_output_byte.max(after_output_byte);
        let mut applied_end = 0;
        self.run_id == run_id
            && self.process_id != 0
            && self.covers_after_output_byte <= self.through_output_byte
            && self.replies.iter().enumerate().all(|(index, receipt)| {
                if receipt.query_end_byte <= query_end
                    || receipt.query_end_byte > self.through_output_byte
                    || receipt.query_start_byte.is_some_and(|start| {
                        start >= receipt.query_end_byte || (index != 0 && start < query_end)
                    })
                {
                    return false;
                }
                query_end = receipt.query_end_byte;
                if let TerminalReplyOutcome::Applied { applied_range } = receipt.outcome {
                    if applied_range.start_byte < applied_end
                        || applied_range.start_byte >= applied_range.end_byte
                        || applied_range.end_byte > self.applied_input_bytes
                    {
                        return false;
                    }
                    applied_end = applied_range.end_byte;
                }
                true
            })
    }
}

/// Portable inputs required to start one native Run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct RunSpec {
    /// Executable name or path.
    pub program: String,
    /// Arguments passed directly to the executable.
    #[serde(default)]
    pub args: Vec<String>,
    /// Working directory. The daemon's current directory is used when absent.
    pub cwd: Option<String>,
    /// Environment entries added to the inherited daemon environment.
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    /// PTY dimensions requested at launch, and never changed afterwards.
    ///
    /// This is the size the Run was *asked* to start at. It is not the size the
    /// terminal currently has: read [`RunInfo::current_size`] for that. The two
    /// diverge the moment anyone resizes the Run, and reconstructing retained
    /// output against this field after a resize parses it at the wrong width.
    ///
    /// Deliberately required rather than `#[serde(default)]`. A frame that omits
    /// it is a frame whose sender did not decide the geometry, and defaulting
    /// silently to 80x24 hands that sender a size no one chose — the same
    /// wrong-geometry failure this field's name now refuses to invite.
    pub initial_size: TerminalSize,
    /// Explicit workspace, artifact, and context references used by this Run.
    pub declared_inputs: Vec<RunInputReference>,
    /// Omitted for presentation-owned terminals and older retained Runs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub terminal_replies: Option<TerminalReplyProfile>,
}

/// Context fidelity actually used to create a child Run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum ForkFidelity {
    /// Exact copy of the parent's portable [`RunSpec`].
    LevelA,
    /// Integration-materialized native continuation or fork plan.
    LevelB,
}

/// Immediate derivation of one forked Run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct RunLineage {
    /// Retained parent Run used as the fork source.
    pub parent: RunId,
    /// Fidelity path actually executed by the daemon.
    pub fidelity: ForkFidelity,
}

/// Backend owner of one ctxmux Run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum RunBackend {
    /// The ctxmux daemon owns the native PTY and direct child handle.
    Native,
    /// tmux owns the server, session, pane PTY, and pane process. ctxmux owns
    /// only one public Control Mode observation client.
    Tmux {
        /// Explicit tmux server socket selected by the caller.
        socket_path: String,
        /// tmux server PID at import time.
        server_pid: u32,
        /// tmux server start time at import time.
        server_started_at: u64,
        /// Stable session ID within that tmux server lifetime.
        session_id: String,
        /// Stable window ID within that tmux server lifetime.
        window_id: String,
        /// Stable pane ID represented by this Run.
        pane_id: String,
        /// Released tmux version accepted by the adapter.
        tmux_version: String,
    },
}

/// Replay fidelity available for one Run backend.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum ReplayCapability {
    /// Raw bytes are retained from native Run start.
    RawFromStart,
    /// Raw bytes are retained only after ctxmux imports an existing pane.
    RawSinceImport,
}

/// Generic operations honestly supported by one Run backend.
#[allow(
    clippy::struct_excessive_bools,
    reason = "independent public capability bits must remain explicit on the wire"
)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct RunCapabilities {
    pub input: bool,
    pub resize: bool,
    pub signal: bool,
    pub stop: bool,
    pub fork_level_a: bool,
    pub fork_level_b: bool,
    pub replay: ReplayCapability,
}

impl RunCapabilities {
    /// Capabilities of the current native PTY backend.
    pub const NATIVE: Self = Self {
        input: true,
        resize: true,
        signal: true,
        stop: true,
        fork_level_a: true,
        fork_level_b: true,
        replay: ReplayCapability::RawFromStart,
    };

    /// Deliberately read-only capabilities of an imported tmux pane.
    pub const TMUX_READ_ONLY: Self = Self {
        input: false,
        resize: false,
        signal: false,
        stop: false,
        fork_level_a: false,
        fork_level_b: false,
        replay: ReplayCapability::RawSinceImport,
    };
}

/// One existing pane returned by public tmux discovery.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct TmuxPaneInfo {
    pub socket_path: String,
    pub tmux_version: String,
    pub server_pid: u32,
    pub server_started_at: u64,
    pub session_id: String,
    pub window_id: String,
    pub pane_id: String,
    pub pane_pid: u32,
    pub size: TerminalSize,
}

/// Explicit fork plan. The daemon never substitutes one variant for another.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ForkPlan {
    /// Clone the parent's complete immutable [`RunSpec`].
    LevelA,
    /// Execute an Integration-materialized [`RunSpec`] without merging it
    /// with the parent.
    LevelB { spec: RunSpec },
}

/// Observable lifecycle state of a Run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum RunState {
    /// The child process is still live.
    Running,
    /// The child process has exited and its retained output remains readable.
    Exited {
        /// Portable exit code reported by the PTY implementation.
        code: u32,
        /// Signal description when termination was signal-driven.
        signal: Option<String>,
    },
    /// The prior daemon lost live ownership and no replacement process was
    /// adopted or signalled.
    Interrupted {
        /// Explicit reason that live ownership ended without an exit status.
        reason: InterruptionReason,
    },
}

impl RunState {
    /// Whether terminal lifecycle publication has not occurred yet.
    ///
    /// Live-control authority is owned separately by the current daemon
    /// incarnation and may already be fenced while this still returns true.
    #[must_use]
    pub const fn is_running(&self) -> bool {
        matches!(self, Self::Running)
    }
}

/// Why a Run became historical without a portable child exit status.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum InterruptionReason {
    /// A new daemon epoch reconciled a previously running durable record.
    DaemonRestart,
    /// The public tmux Control Mode client lost its tmux server.
    TmuxServerUnavailable,
    /// The tmux Control Mode stream violated its bounded public framing.
    TmuxProtocolError,
    /// The imported tmux pane identity disappeared or changed.
    TmuxTargetChanged,
}

/// Actual shared-owner syscall boundary that failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum NativeOwnerIoStage {
    /// Readiness polling failed before any descriptor was processed.
    Poll,
    /// The wake reader failed or reached EOF.
    WakeDrain,
}

/// Why one native service lane cannot serve. This is not a child exit status.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum NativeServiceFailure {
    /// The native owner returned normally.
    OwnerStopped,
    /// The native owner unwound.
    OwnerUnwound,
    /// A shared-owner I/O boundary failed; no child exit is implied.
    OwnerIoFailed {
        /// Boundary where the failure was actually observed.
        stage: NativeOwnerIoStage,
        /// Raw positive OS errno from the serving host, or None for wake EOF
        /// or an I/O error without an OS code. Never infer an earlier cause.
        #[serde(deserialize_with = "deserialize_native_os_error")]
        os_error: Option<i32>,
    },
    /// Original PTY output could not be read.
    ReadFailed,
    /// Native input could not be written.
    WriteFailed,
    /// This incarnation retains history without a live native owner.
    Historical,
    /// The native control receiver is closed.
    ControlClosed,
}

fn deserialize_native_os_error<'de, D>(deserializer: D) -> Result<Option<i32>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = deserialize_required_option(deserializer)?;
    if value.is_some_and(|error| error <= 0) {
        return Err(serde::de::Error::custom("OS errno must be a positive i32"));
    }
    Ok(value)
}

/// Actual native owner service, independent of child lifecycle.
// Empty struct variants are intentional: serde's internally tagged unit
// variants ignore extra fields even with deny_unknown_fields. Service facts
// must reject undeclared fields rather than accept an apparent health claim.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum NativeOwnerStatus {
    /// Ownership is being established.
    Starting {},
    /// The owner is serving its Run.
    Serving {},
    /// The owner is completing admitted work.
    Draining {},
    /// The owner no longer serves this Run.
    Stopped {
        /// Observed service failure or historical absence.
        reason: NativeServiceFailure,
    },
}

/// Original-output service, separate from a derived terminal view.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum NativeOutputStatus {
    /// Original-output ownership is not yet ready.
    Pending {},
    /// Original-output ownership is available.
    Serving {},
    /// Original-output admission is under explicit resource pressure.
    Backpressured {},
    /// The original-output stream has closed.
    Closed {},
    /// The original-output service failed or has no live owner.
    Unavailable {
        /// Observed reason.
        reason: NativeServiceFailure,
    },
}

/// Input admission, independent of child lifecycle and output availability.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum NativeInputPhase {
    /// The input lane admits work.
    Open {},
    /// The input lane has closed admission.
    Closed {},
    /// The input lane cannot serve work.
    Unavailable {
        /// Observed reason.
        reason: NativeServiceFailure,
    },
}

/// Actual native input progress and outstanding request ownership.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(deny_unknown_fields)]
pub struct NativeInputStatus {
    /// Admission state of the input lane.
    pub phase: NativeInputPhase,
    /// Commands admitted but not yet settled.
    pub unsettled_commands: usize,
    /// Whole request bytes still owned by unsettled commands.
    pub unsettled_request_bytes: usize,
    /// Whether the current PTY write awaits writable readiness.
    pub write_blocked: bool,
    /// Bytes confirmed across completed native input commands, or `None`
    /// without current-incarnation input cursor authority.
    #[serde(deserialize_with = "deserialize_required_option")]
    pub completed_input_bytes: Option<u64>,
    /// Last geometry confirmed by this native input owner; absent for history.
    #[serde(deserialize_with = "deserialize_required_option")]
    pub current_size: Option<TerminalSize>,
    /// Confirmed prefix of the currently active input command.
    pub active_confirmed_bytes: usize,
}

/// Derived terminal operation that failed without replacing original bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum NativeTerminalFaultStage {
    /// Processing original output into a derived view.
    Process,
    /// Applying confirmed geometry to a derived view.
    Resize,
    /// Exporting a derived checkpoint.
    Export,
    /// Recovering a derived checkpoint.
    Recovery,
}

/// One Run-local derived terminal failure.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(deny_unknown_fields)]
pub struct NativeTerminalFault {
    /// Failed derived operation.
    pub stage: NativeTerminalFaultStage,
    /// Original-output byte fence at the failed operation.
    pub through_byte: u64,
}

/// Coherent native service facts at one Run-local revision.
///
/// These observations do not imply child exit, application readiness, or that
/// an application consumed confirmed PTY input. Historical native Runs retain
/// an explicit snapshot; non-native Runs expose no native service snapshot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(deny_unknown_fields)]
pub struct NativeServiceSnapshot {
    /// Run-local service observation revision.
    pub revision: u64,
    /// Actual native owner service.
    pub owner: NativeOwnerStatus,
    /// Original-output availability.
    pub output: NativeOutputStatus,
    /// Input admission and exact progress facts.
    pub input: NativeInputStatus,
    /// Run-local derived view failure, if any.
    #[serde(deserialize_with = "deserialize_required_option")]
    pub terminal_fault: Option<NativeTerminalFault>,
}

fn deserialize_required_option<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    Option::<T>::deserialize(deserializer)
}

/// Current public metadata for one Run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct RunInfo {
    /// Stable Run identity.
    pub id: RunId,
    /// Portable inputs used to launch the Run.
    pub spec: Option<RunSpec>,
    /// Immediate parent and actual fidelity for a fork, or `None` for start.
    pub lineage: Option<RunLineage>,
    /// Runtime owner and backend-specific stable identity.
    pub backend: RunBackend,
    /// Operations and replay fidelity honestly supported by this backend.
    pub capabilities: RunCapabilities,
    /// Child process identifier when supplied by the platform.
    pub pid: Option<u32>,
    /// Current lifecycle state.
    pub state: RunState,
    /// Current native service facts, including explicit historical absence of
    /// an owner. Non-native Runs report `None`. The field is required on wire;
    /// an omitted generation-20 observation must not become inferred health.
    #[serde(deserialize_with = "deserialize_required_option")]
    pub native_service: Option<NativeServiceSnapshot>,
    /// Total output bytes allocated so far.
    pub latest_output_bytes: u64,
    /// Total output bytes committed by the persistence actor, or `None`
    /// when this daemon is running without a state directory.
    pub durable_output_bytes: Option<u64>,
    /// First output byte still retained, or zero before output.
    pub first_available_byte: u64,
    /// Number of live attachment connections.
    pub attachments: usize,
    /// Bytes successfully applied by the current native Input owner, or
    /// `None` when this Run has no current-incarnation native cursor authority.
    pub applied_input_bytes: Option<u64>,
    /// Live PTY dimensions last confirmed by the owning terminal, or `None`
    /// when no owner can confirm them.
    ///
    /// Distinct from `spec.size`, which is only the size *requested* at launch
    /// and never changes afterwards. This field is the size the owning PTY
    /// itself reported: it is seeded from the owner's read-back at creation and
    /// replaced by the read-back of every applied resize, so a Run started at
    /// 80x24 and resized to 200x87 reports `spec.size` 80x24 beside a
    /// `current_size` of 200x87. A resize that fails, or whose read-back the
    /// owner cannot complete, leaves the previous confirmed value in place
    /// rather than recording a size no terminal ever acknowledged.
    ///
    /// `None` is a real answer, not a missing one, and it means exactly that no
    /// owner is in a position to confirm a size:
    ///
    /// - a tmux-backed Run, whose pane is owned and resized by tmux — ctxmux
    ///   observes that pane through public Control Mode and does not resize it
    ///   (`RunCapabilities::TMUX_READ_ONLY.resize` is false), so any size it
    ///   reported would be an import-time observation presented as live truth;
    /// - a historical Run recovered by a replacement daemon, which holds a
    ///   stored spec but no live PTY to ask.
    ///
    /// This is one dimension pair, not terminal contents. It does not record
    /// when a resize happened, does not retain the sizes a Run passed through,
    /// and does not let a caller reconstruct how a TUI was laid out at any
    /// earlier point in the Run. A client that needs historical geometry must
    /// observe [`RunEvent::Resized`] on a live attachment and retain it itself.
    pub current_size: Option<TerminalSize>,
}

/// Backend owner of one Run, without any backend-specific identity payload.
///
/// This is the enumeration-safe projection of [`RunBackend`]: it names *which*
/// backend owns a Run but carries none of the tmux server/session/pane strings
/// that the full variant does. A [`RunSummary`] uses it so a listed row cannot
/// grow with backend-specific identity data; a caller that needs the full
/// backend identity reads it from the Run's [`RunInfo`] through `Status`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum RunBackendKind {
    /// The ctxmux daemon owns the native PTY and direct child handle.
    Native,
    /// tmux owns the server, session, and pane; ctxmux observes one pane.
    Tmux,
}

impl From<&RunBackend> for RunBackendKind {
    fn from(backend: &RunBackend) -> Self {
        match backend {
            RunBackend::Native => Self::Native,
            RunBackend::Tmux { .. } => Self::Tmux,
        }
    }
}

/// One thin, fixed-shape Run row returned by paged enumeration.
///
/// `List` returns these rather than full [`RunInfo`] values on purpose. A
/// `RunInfo` embeds `spec: Option<RunSpec>`, whose `program`, `args`, `env`, and
/// `declared_inputs` are caller-controlled and unbounded; a fleet of such rows
/// in one frame is exactly what overflowed [`MAX_FRAME_BYTES`] and silently
/// closed the connection before generation 16. A `RunSummary` deliberately omits
/// `spec`, `lineage`, `capabilities`, the durable/first-available cursors, and
/// the backend identity payload, keeping only the fields a fleet overview needs:
/// identity, backend kind, liveness, pid, output progress, and attachment count.
/// Its encoded size therefore has a small constant ceiling. A caller that wants
/// the launch spec, lineage, capabilities, or full backend identity for a chosen
/// Run reads its [`RunInfo`] through `Status` — most callers listing a fleet do
/// not want any of that per row.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct RunSummary {
    /// Stable Run identity, and the paging cursor key.
    pub id: RunId,
    /// Backend owner without its identity payload.
    pub backend: RunBackendKind,
    /// Child process identifier when supplied by the platform.
    pub pid: Option<u32>,
    /// Current lifecycle state.
    pub state: RunState,
    /// Total output bytes allocated so far. Monotonic over the Run's lifetime:
    /// it counts bytes that have *passed through*, and never decreases when the
    /// scrollback is trimmed. Do not read it as memory currently held — the
    /// `retained_output_bytes` field below is that quantity.
    pub latest_output_bytes: u64,
    /// Output bytes this Run is holding in memory *right now*.
    ///
    /// The distinction from `latest_output_bytes` is the whole reason this field
    /// exists. That one is a lifetime total and only ever grows; this one rises
    /// and falls as the scrollback is trimmed, and is the quantity the daemon's
    /// two retention caps actually bound — per-Run, and summed fleet-wide.
    /// Confusing the two fails in both directions: a long-lived fleet reports a
    /// lifetime total far above the fleet cap while holding almost nothing, and
    /// a fleet sitting exactly at the cap can report a lifetime total well under
    /// it. An external harness summing this field across a `List` gets the same
    /// quantity the daemon caps, so the cap becomes checkable from outside.
    pub retained_output_bytes: u64,
    /// Number of live attachment connections.
    pub attachments: usize,
}

impl From<&RunInfo> for RunSummary {
    fn from(info: &RunInfo) -> Self {
        Self {
            id: info.id,
            backend: RunBackendKind::from(&info.backend),
            pid: info.pid,
            state: info.state.clone(),
            latest_output_bytes: info.latest_output_bytes,
            // A `RunInfo` does not carry retained bytes, and inferring one from
            // `latest_output_bytes` would be worse than admitting the gap: for
            // any trimmed Run the lifetime total overstates what is held, so a
            // harness summing the projection would read a fleet as over its cap
            // while the daemon sits comfortably under it. Zero is the honest
            // floor. This projection is not on the production List path (which
            // builds summaries straight from the live `OutputLog`); it exists
            // for callers converting a Status record they already hold.
            retained_output_bytes: 0,
            attachments: info.attachments,
        }
    }
}

/// Cursor fence chosen and retained by the caller of a recoverable Input.
#[derive(Default, Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum InputCursorPolicy {
    /// Require the exact physical PTY input cursor.
    #[default]
    Exact,
    /// Permit only intervening bytes proven by this Run's applied Native replies.
    AllowTerminalReplies,
}

impl InputCursorPolicy {
    /// Check the positional part of the fence. The Native owner proves any
    /// allowed positive gap from its own applied reply receipts before writing.
    #[must_use]
    pub fn permits_start(self, expected_byte: u64, start_byte: u64) -> bool {
        match self {
            Self::Exact => expected_byte == start_byte,
            Self::AllowTerminalReplies => expected_byte <= start_byte,
        }
    }
}

/// Caller-retained request for one recoverable native Input operation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct RecoverableInput {
    /// Daemon incarnation originally observed by the caller.
    pub daemon_instance: DaemonInstanceId,
    /// Per-Run operation key retained across response loss.
    pub operation_key: InputOperationKey,
    /// Native Run receiving the bytes.
    pub id: RunId,
    /// Frozen applied-input baseline for this operation.
    pub expected_byte: u64,
    /// Evidence the Native owner may use to admit the write at its real cursor.
    pub cursor_policy: InputCursorPolicy,
    /// Exact non-empty PTY bytes for this logical operation.
    pub data: Vec<u8>,
}

/// Read address for one original recoverable Input operation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct InputReceiptKey {
    pub daemon_instance: DaemonInstanceId,
    pub id: RunId,
    pub operation_key: InputOperationKey,
    /// Frozen applied input cursor of the original operation.
    pub expected_byte: u64,
}

/// Snapshot of the original Native input ledger. No outcome authorizes replay.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum InputReceiptObservation {
    Applied {
        range: AppliedInputRange,
    },
    Pending {},
    Unknown {
        failure: ControlFailure,
    },
    /// No retained entry and no complete write is possible at this baseline.
    Absent {},
    /// No retained entry and the cursor has passed the original baseline.
    Unavailable {},
}

/// Caller-retained request for one recoverable native Stop operation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct RecoverableStop {
    /// Daemon incarnation originally observed by the caller.
    pub daemon_instance: DaemonInstanceId,
    /// Runtime-global operation key retained across response loss.
    pub operation_key: StopOperationKey,
    /// Exact native Run whose complete owned session will be stopped.
    pub id: RunId,
}

/// Portable signal semantics exposed by a native Run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum RunSignal {
    /// Interrupt the foreground process group as if the terminal received
    /// Ctrl-C, without ending Run ownership.
    Interrupt,
}

/// How a complete native Run session reached quiescence during Stop.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum StopDisposition {
    /// The session emptied without a forced phase, including an owner-ordered
    /// natural exit after Stop admission.
    Graceful,
    /// At least one session member required the forced phase.
    Forced,
}

/// One ordered half-open PTY output byte range.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct OutputChunk {
    /// Inclusive cumulative byte offset of the first byte in `data`.
    pub start_byte: u64,
    /// Exclusive cumulative byte offset immediately after `data`.
    pub end_byte: u64,
    /// Raw PTY bytes. JSON represents these as strict padded base64 in generation 14.
    #[serde(with = "output_chunk_bytes")]
    #[ts(type = "Uint8Array")]
    pub data: Vec<u8>,
}

impl OutputChunk {
    /// Validate metadata against its actual live payload, never against replay.
    #[must_use]
    pub fn valid_terminal_query_ends(&self, ends: &[u64]) -> bool {
        let mut previous = self.start_byte;
        ends.iter().all(|&end| {
            if end <= previous || end > self.end_byte {
                return false;
            }
            previous = end;
            usize::try_from(end - self.start_byte - 1)
                .ok()
                .and_then(|offset| self.data.get(offset))
                .is_some_and(|&byte| matches!(byte, b'c' | b'n'))
        })
    }
}

/// The only wire representation for retained PTY bytes.
///
/// Keeping this codec next to the protocol owner makes the generation-14
/// replacement explicit: persistence and native owners continue to use raw
/// `Vec<u8>`, while JSON frames carry one canonical padded base64 string.
mod output_chunk_bytes {
    use base64::{Engine as _, display::Base64Display, engine::general_purpose::STANDARD};
    use serde::{Deserialize, Deserializer, Serializer, de::Error as _};

    pub(super) fn serialize<S>(bytes: &[u8], serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        if bytes.is_empty() {
            return serializer.serialize_str("");
        }
        serializer.collect_str(&Base64Display::new(bytes, &STANDARD))
    }

    pub(super) fn deserialize<'de, D>(deserializer: D) -> Result<Vec<u8>, D::Error>
    where
        D: Deserializer<'de>,
    {
        let encoded = String::deserialize(deserializer)?;
        STANDARD.decode(encoded).map_err(D::Error::custom)
    }
}

/// Bounded output retained for a newly attached client.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct OutputReplay {
    /// Retained ranges beginning at or after the requested byte cursor.
    pub chunks: Vec<OutputChunk>,
    /// First retained byte, or zero when there has been no output.
    pub first_available_byte: u64,
    /// Total output bytes allocated so far.
    pub latest_output_bytes: u64,
    /// Whether output at or after the requested cursor is unavailable.
    pub truncated: bool,
}

/// Replay metadata sent in the initial attachment frame.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct OutputReplayHeader {
    /// First retained byte, or zero when there has been no output.
    pub first_available_byte: u64,
    /// Total output bytes allocated so far.
    pub latest_output_bytes: u64,
    /// Whether output newer than the requested cursor had already been evicted.
    pub truncated: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum DiagnosticsSinkState {
    NotInitialized,
    Starting,
    Idle,
    Writing,
    Failed,
    Stopped,
}

/// Cumulative sink observations, independent of child or Native service health.
/// Fields are sampled independently while the writer progresses; this is not an
/// atomic ledger. Unknown full source lengths are never reported as zero bytes.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(deny_unknown_fields)]
pub struct DiagnosticsSnapshot {
    pub queue_budget_bytes: usize,
    pub record_limit_bytes: usize,
    /// Includes maximum temporary format funding until actual capacity is known.
    pub funded_bytes: usize,
    pub formatting_records: usize,
    pub queued_records: usize,
    pub active_record_bytes: usize,
    pub admitted_records: u64,
    pub written_records: u64,
    /// Confirmed bytes across ordinary records and recovered-loss notices.
    pub written_bytes: u64,
    pub notice_written_bytes: u64,
    /// No complete encoding exists; the dropped message length is unknown.
    pub dropped_before_encoding_records: u64,
    /// Fully encoded records rejected or abandoned before any sink write.
    pub dropped_encoded_records: u64,
    /// Known discarded encoded bytes, including failed-write suffixes. This is
    /// not the total byte length of unformatted or oversized source messages.
    pub discarded_encoded_bytes: u64,
    /// Whole over-limit messages are dropped; their complete length is unknown.
    pub oversized_records: u64,
    pub format_failed_records: u64,
    pub sink_write_failures: u64,
    /// Failed duplication or writer creation; a failed sink does not stop Runs.
    pub initialization_failures: u64,
    pub partially_written_records: u64,
    pub scoped_panics: u64,
    pub sink: DiagnosticsSinkState,
    #[serde(deserialize_with = "deserialize_sink_errno")]
    pub last_sink_errno: Option<i32>,
    pub writer_alive: bool,
    pub shutdown_requested: bool,
    /// Saturation preserves a lower bound; no counter silently wraps.
    pub counters_saturated: bool,
}

fn deserialize_sink_errno<'de, D>(deserializer: D) -> Result<Option<i32>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value: Option<i32> = deserialize_required_option(deserializer)?;
    if value.is_some_and(|errno| errno <= 0) {
        return Err(D::Error::custom(
            "diagnostic sink errno must be positive or null",
        ));
    }
    Ok(value)
}

/// Persistence class of one logical Runtime identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum RuntimeIdPersistence {
    /// The Runtime ID lasts for one memory-only daemon lifetime.
    Daemon,
    /// The selected state-directory lineage preserves the Runtime ID.
    StateDir,
}

/// Provider-neutral identity of the Runtime serving one connection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
#[ts(rename_all = "camelCase")]
pub struct RuntimeIdentity {
    /// Current live retry and authority fence.
    pub daemon_instance_id: DaemonInstanceId,
    /// Logical Runtime or persistent-store lineage.
    pub runtime_id: RuntimeId,
    /// Whether the Runtime ID belongs to this daemon or a state-directory lineage.
    pub runtime_id_persistence: RuntimeIdPersistence,
    /// Opaque serving build identity.
    pub build_id: RuntimeBuildId,
    /// Exact public protocol generation used by this connection.
    pub protocol_generation: u16,
    /// Canonical Rust build-target operating-system value.
    #[serde(deserialize_with = "deserialize_non_empty_runtime_string")]
    pub platform: String,
    /// Canonical Rust build-target architecture value.
    #[serde(deserialize_with = "deserialize_non_empty_runtime_string")]
    pub arch: String,
    /// Highest implemented public contract version for each exact flat key.
    #[serde(
        serialize_with = "serialize_runtime_capabilities",
        deserialize_with = "deserialize_runtime_capabilities"
    )]
    #[ts(type = "Record<string, number>")]
    pub capabilities: BTreeMap<String, u64>,
}

fn deserialize_non_empty_runtime_string<'de, D>(deserializer: D) -> Result<String, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = String::deserialize(deserializer)?;
    if value.is_empty() {
        return Err(D::Error::custom(
            "Runtime build-target value must not be empty",
        ));
    }
    Ok(value)
}

fn deserialize_runtime_capabilities<'de, D>(
    deserializer: D,
) -> Result<BTreeMap<String, u64>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    BTreeMap::<String, serde_json::Number>::deserialize(deserializer)?
        .into_iter()
        .map(|(key, raw_version)| {
            let version =
                parse_runtime_capability_version(raw_version.as_str()).map_err(|error| {
                    D::Error::custom(format_args!("Runtime capability {key:?}: {error}"))
                })?;
            Ok((key, version))
        })
        .collect()
}

fn parse_runtime_capability_version(source: &str) -> Result<u64, String> {
    if source.starts_with('-') {
        return Err("Runtime capability version must be greater than zero".to_owned());
    }

    let (significand, exponent) = source.split_once(['e', 'E']).unwrap_or((source, "0"));
    let exponent = exponent
        .parse::<i128>()
        .map_err(|_| "Runtime capability version exponent is outside the supported domain")?;
    let (integer, fraction) = significand.split_once('.').unwrap_or((significand, ""));
    if integer.is_empty()
        || !integer.bytes().all(|byte| byte.is_ascii_digit())
        || !fraction.bytes().all(|byte| byte.is_ascii_digit())
    {
        return Err("Runtime capability version must be a JSON number".to_owned());
    }

    let mut digits = String::with_capacity(integer.len() + fraction.len());
    digits.push_str(integer);
    digits.push_str(fraction);
    if digits.bytes().all(|byte| byte == b'0') {
        return Err("Runtime capability version must be greater than zero".to_owned());
    }

    let fraction_digits = i128::try_from(fraction.len())
        .map_err(|_| "Runtime capability version is outside the supported domain")?;
    let decimal_shift = exponent
        .checked_sub(fraction_digits)
        .ok_or_else(|| "Runtime capability version is outside the supported domain".to_owned())?;
    let integer_digits = if decimal_shift < 0 {
        let removed = decimal_shift
            .checked_neg()
            .and_then(|digits| usize::try_from(digits).ok())
            .ok_or_else(|| "Runtime capability version must be an integer".to_owned())?;
        if removed >= digits.len()
            || !digits[digits.len() - removed..]
                .bytes()
                .all(|byte| byte == b'0')
        {
            return Err("Runtime capability version must be an integer".to_owned());
        }
        digits.truncate(digits.len() - removed);
        digits
    } else {
        let significant_digits = digits.trim_start_matches('0').len();
        let appended = usize::try_from(decimal_shift).map_err(|_| {
            format!(
                "Runtime capability version exceeds the safe-integer maximum {MAX_RUNTIME_CAPABILITY_VERSION}"
            )
        })?;
        if significant_digits.saturating_add(appended) > 16 {
            return Err(format!(
                "Runtime capability version exceeds the safe-integer maximum {MAX_RUNTIME_CAPABILITY_VERSION}"
            ));
        }
        digits.extend(std::iter::repeat_n('0', appended));
        digits
    };

    let normalized = integer_digits.trim_start_matches('0');
    let version = normalized.parse::<u64>().map_err(|_| {
        format!(
            "Runtime capability version exceeds the safe-integer maximum {MAX_RUNTIME_CAPABILITY_VERSION}"
        )
    })?;
    validate_runtime_capability_version(version).map_err(|error| error.to_string())?;
    Ok(version)
}

fn serialize_runtime_capabilities<S>(
    capabilities: &BTreeMap<String, u64>,
    serializer: S,
) -> Result<S::Ok, S::Error>
where
    S: serde::Serializer,
{
    validate_runtime_capabilities(capabilities).map_err(S::Error::custom)?;
    capabilities.serialize(serializer)
}

fn validate_runtime_capabilities(capabilities: &BTreeMap<String, u64>) -> Result<(), String> {
    for (key, version) in capabilities {
        validate_runtime_capability_version(*version)
            .map_err(|source| format!("Runtime capability {key:?}: {source}"))?;
    }
    Ok(())
}

/// First message sent by every client connection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct ClientHello {
    /// Protocol generation understood by the client.
    pub protocol: u16,
}

/// The two existing attachment consumers request their actual intended data.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum AttachmentView {
    /// Original raw bytes after the caller's cursor.
    Raw,
    /// Derived basic terminal seed plus only its original ordered tail.
    Terminal,
    /// Capture a shared read position or restore a previously delivered one.
    TerminalRead {
        position: Option<TerminalReadPosition>,
    },
}

/// Reader-applied output and geometry on one retained terminal seed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct TerminalReadPosition {
    /// Ephemeral identifier of the original Native owner's retained seed.
    #[ts(type = "string")]
    pub seed_id: Uuid,
    /// Exclusive original output position applied by the reader.
    pub through_byte: u64,
    /// Last resize revision applied at this position.
    pub resize_revision: u64,
}

/// A private, random, per-Run credential retained by the creating host.
#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(transparent)]
pub struct ClipboardKey(#[ts(type = "string")] Uuid);

impl ClipboardKey {
    /// Generate a new credential using the operating system's random source.
    #[must_use]
    pub fn random() -> Self {
        Self(Uuid::new_v4())
    }

    /// Whether this credential has the shape of a randomly generated UUID.
    #[must_use]
    pub fn is_valid(self) -> bool {
        self.0.get_version() == Some(uuid::Version::Random)
            && self.0.get_variant() == uuid::Variant::RFC4122
    }
}

impl fmt::Debug for ClipboardKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("ClipboardKey(<redacted>)")
    }
}

/// Original half-open output range of one complete clipboard control.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct ClipboardRange {
    pub start_byte: u64,
    pub end_byte: u64,
}

/// One live write instruction delivered only on the authorized host lane.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct ClipboardAction {
    pub range: ClipboardRange,
    pub selection: String,
    pub encoded: String,
}

/// Host report about the requested side effect, independent of PTY input.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum ClipboardOutcome {
    Applied,
    NotApplied,
    Unknown,
}

/// One contiguous page of an exact output interval, without a subscription.
/// A truncated page never advances a reader or substitutes a later range.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct OutputPage {
    pub id: RunId,
    pub after_byte: u64,
    /// Immutable requested upper bound, or the sampled head for a hot reader.
    pub through_byte: u64,
    /// Retention floor of the serving replay window, independent of the upper bound.
    pub first_available_byte: u64,
    pub latest_output_bytes: u64,
    pub truncated: bool,
    /// None for an empty interval or a gap. Otherwise continue at `end_byte`.
    pub chunk: Option<OutputChunk>,
    /// Only a hot read carries geometry. It never includes a seed.
    pub terminal: Option<TerminalDelta>,
}

impl OutputPage {
    /// Validate correlation, payload continuity and geometry before advancing a reader.
    #[must_use]
    pub fn valid_for(
        &self,
        id: RunId,
        after: u64,
        through: Option<u64>,
        position: Option<TerminalReadPosition>,
    ) -> bool {
        if self.id != id
            || self.after_byte != after
            || through.is_some() == position.is_some()
            || self.through_byte != through.unwrap_or(self.latest_output_bytes)
            || after > self.through_byte
            || self.first_available_byte > self.latest_output_bytes
        {
            return false;
        }
        if self.truncated {
            return position.is_none() && self.chunk.is_none() && self.terminal.is_none();
        }
        if self.first_available_byte > after || self.through_byte > self.latest_output_bytes {
            return false;
        }
        let end = match &self.chunk {
            Some(chunk)
                if chunk.start_byte == after
                    && chunk.end_byte <= self.through_byte
                    && chunk.end_byte > after
                    && chunk.end_byte - after == chunk.data.len() as u64 =>
            {
                chunk.end_byte
            }
            None if after == self.through_byte => after,
            _ => return false,
        };
        let Some(delta) = &self.terminal else {
            return position.is_none();
        };
        if Some(delta.position) != position || delta.position.through_byte != after {
            return false;
        }
        let mut next = delta.position;
        for resize in &delta.resizes {
            if next.resize_revision.checked_add(1) != Some(resize.resize_revision)
                || !(next.through_byte..=end).contains(&resize.through_byte)
                || resize.size.rows == 0
                || resize.size.cols == 0
            {
                return false;
            }
            next.through_byte = resize.through_byte;
            next.resize_revision = resize.resize_revision;
        }
        next.through_byte = end;
        delta.next_position == next
    }
}

/// Geometry to apply interleaved with the original bytes, including both fences.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct TerminalDelta {
    pub position: TerminalReadPosition,
    pub next_position: TerminalReadPosition,
    pub resizes: Vec<TerminalResize>,
}

/// Initial request sent after one successful connection handshake.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Request {
    /// Read one original byte page without attaching.
    ReadOutputRange {
        id: RunId,
        after_byte: u64,
        through_byte: u64,
    },
    /// Advance an already materialized terminal, without restoring its seed.
    ReadTerminalDelta {
        id: RunId,
        position: TerminalReadPosition,
    },
    /// Seal one exact creation key, without stopping any retained Run.
    RetireCreation { operation_key: CreateOperationKey },
    /// Read an existing retirement fence without repeating retirement.
    ObserveCreationRetirement { operation_key: CreateOperationKey },
    /// Read one exact caller-owned creation key without dispatching creation.
    ObserveCreation { operation_key: CreateOperationKey },
    /// Read only the foreground facts of one original Run.
    ObserveForeground {
        #[serde(rename = "runId")]
        run_id: RunId,
    },
    /// Observe the daemon-owned diagnostic sink without inferring Run health.
    Diagnostics {},
    /// Start a new daemon-owned Run.
    Start {
        operation_key: CreateOperationKey,
        spec: RunSpec,
    },
    /// Start a Run and bind its live clipboard authority before its first output.
    StartWithClipboard {
        operation_key: CreateOperationKey,
        spec: RunSpec,
        clipboard_key: ClipboardKey,
    },
    /// Open the exclusive live action lane at the original output head.
    OpenClipboard {
        id: RunId,
        clipboard_key: ClipboardKey,
    },
    /// Read one exact action receipt without acquiring or replaying its payload.
    ObserveClipboard {
        id: RunId,
        clipboard_key: ClipboardKey,
        range: ClipboardRange,
    },
    /// Discover panes from one explicitly selected tmux server socket.
    DiscoverTmux { socket_path: String },
    /// Import one existing tmux pane as a read-only observable Run.
    ImportTmux {
        socket_path: String,
        pane_id: String,
    },
    /// Create one child Run from an explicit fidelity plan.
    Fork {
        operation_key: CreateOperationKey,
        parent: RunId,
        plan: ForkPlan,
    },
    /// List one page of the Runs retained by this daemon, ordered by ascending
    /// [`RunId`].
    ///
    /// Paging is mandatory, not optional: the whole fleet is never promised to
    /// fit one frame (see [`LIST_MAX_PAGE_RUNS`] and [`RunSummary`]). `after` is
    /// an exclusive cursor — the daemon returns Runs whose id is strictly
    /// greater — so a caller walks the fleet by passing the previous page's
    /// `next_cursor` back in. `None` starts at the first Run. `limit` requests at
    /// most that many rows; the daemon clamps it to `LIST_MAX_PAGE_RUNS` and
    /// treats `None` or `0` as the clamped maximum. Enumeration is best-effort
    /// across pages: a Run present for the whole walk appears exactly once, but
    /// Runs created or removed *between* pages may appear or vanish, and the
    /// cursor stays valid even if the Run it names is removed before the next
    /// page (ids strictly greater than a removed id are unaffected).
    List {
        /// Exclusive `RunId` cursor; `None` starts at the first Run.
        #[serde(default)]
        after: Option<RunId>,
        /// Requested page size, clamped to [`LIST_MAX_PAGE_RUNS`]; `None` or `0`
        /// means the clamped maximum.
        #[serde(default)]
        limit: Option<u32>,
    },
    /// List one page of currently owned live Runs with the same cursor and limit as List.
    ListLive {
        #[serde(default)]
        after: Option<RunId>,
        #[serde(default)]
        limit: Option<u32>,
    },
    /// Read current metadata for one Run.
    Status { id: RunId },
    /// Observe exact terminal reply dispositions from the original input owner.
    ObserveTerminalReplies { id: RunId, after_output_byte: u64 },
    /// Change the host defaults at the current original PTY output head.
    SetTerminalDefaultColors {
        id: RunId,
        expected_output_byte: u64,
        colors: TerminalDefaultColors,
    },
    /// Observe storage owner watermarks and the effective capacity policy.
    ObserveStorage { id: RunId },
    /// Reclaim one already-terminal, unpinned Run and its retained record.
    ///
    /// This releases a retained-but-terminal Run so its capacity slot returns
    /// immediately, without waiting for a later `Start` to elect it as an exact
    /// replacement candidate. It never forces a live Run down: a running,
    /// attached, or otherwise still-owned Run is refused with a typed error.
    Remove { id: RunId },
    /// Open one native Run input connection without subscribing to output.
    OpenInput { id: RunId },
    /// Write bytes to a live Run's PTY.
    Input { id: RunId, data: Vec<u8> },
    /// Write one caller-keyed native Input whose result survives reconnect.
    RecoverableInput { operation: RecoverableInput },
    /// Read a caller-keyed native Input receipt without entering the writer.
    ObserveInputReceipt { key: InputReceiptKey },
    /// Resize a live Run's PTY.
    Resize { id: RunId, size: TerminalSize },
    /// Deliver one portable signal to a live Run.
    Signal { id: RunId, signal: RunSignal },
    /// Apply or recover one complete-session native Stop operation.
    Stop { operation: RecoverableStop },
    /// Apply or recover one native Stop operation and attach to its exact Run.
    AttachRecoverableStop {
        operation: RecoverableStop,
        /// Cumulative number of output bytes already observed by the client.
        #[serde(default)]
        after_byte: u64,
    },
    /// Attach to retained output and future lifecycle events.
    Attach {
        id: RunId,
        /// Explicit raw replay or terminal continuation intent.
        view: AttachmentView,
        /// Cumulative number of output bytes already observed by the client.
        #[serde(default)]
        after_byte: u64,
    },
}

/// Frames sent by a client after the connection handshake.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ClientFrame {
    /// Initial version handshake.
    Hello { hello: ClientHello },
    /// One initial request.
    Request { request: Request },
    /// Write bytes through a live attachment.
    Input {
        command_id: AttachmentCommandId,
        data: Vec<u8>,
    },
    /// Resize through a live attachment.
    Resize {
        command_id: AttachmentCommandId,
        size: TerminalSize,
    },
    /// Deliver one portable signal through a live attachment.
    Signal {
        command_id: AttachmentCommandId,
        signal: RunSignal,
    },
    /// Apply or recover one Stop operation for the attached Run.
    Stop {
        command_id: AttachmentCommandId,
        operation: RecoverableStop,
    },
    /// Settle the single action just claimed on the dedicated clipboard lane.
    ClipboardDisposition {
        range: ClipboardRange,
        outcome: ClipboardOutcome,
    },
    /// Close this attachment without affecting the Run.
    Detach,
}

/// Owner-boundary receipt for one accepted Run control operation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ControlReceipt {
    /// The complete input reached the daemon-owned PTY write boundary.
    Input { range: AppliedInputRange },
    /// The owning PTY reported this size after the resize attempt.
    Resize { applied_size: TerminalSize },
    /// The native lifecycle owner delivered the requested signal.
    Signal { signal: RunSignal },
    /// The complete owned native Run session reached quiescence.
    Stop { disposition: StopDisposition },
}

/// Whether a rejected command may already have crossed its operation owner.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum CommandDisposition {
    /// The command did not cross the operation's mutation boundary.
    NotApplied,
    /// The command may have crossed the mutation boundary; callers must not
    /// infer that retry is safe.
    Unknown,
}

/// One correlated control failure and its retry-safety boundary.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct ControlFailure {
    /// Machine-readable public failure.
    pub error: ProtocolError,
    /// Whether the failed command is known not to have been applied.
    pub disposition: CommandDisposition,
    /// Exact confirmed PTY prefix of this input command, when known. `None`
    /// denotes no prefix authority (including transport result loss), not zero
    /// applied bytes. This never authorizes automatic replay of the suffix.
    #[serde(deserialize_with = "deserialize_required_option")]
    pub confirmed_input_bytes: Option<usize>,
}

/// Correlated result of one attachment control command.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ControlOutcome {
    /// The command reached its documented owner boundary.
    Accepted { receipt: ControlReceipt },
    /// The command failed with an explicit application disposition.
    Rejected { failure: ControlFailure },
}

/// Result of one request or the control phase of one composite attachment.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Response {
    /// One-shot original bytes and optional retained-screen progress.
    OutputPage { page: OutputPage },
    /// Read-only result correlated to the original Input address.
    InputReceipt {
        key: InputReceiptKey,
        outcome: InputReceiptObservation,
    },
    TerminalReplies {
        observation: TerminalReplyObservation,
    },
    ClipboardReceipt {
        id: RunId,
        range: ClipboardRange,
        outcome: Option<ClipboardOutcome>,
        /// An earlier range might have been discarded under resource pressure.
        lost_through_byte: u64,
    },
    TerminalDefaultColorsSet {
        id: RunId,
        through_byte: u64,
        effective_colors: TerminalDefaultColors,
    },
    /// Original-owner result of sealing one exact creation key.
    CreationRetirement { retirement: CreationRetirement },
    /// Read-only observation of one exact durable creation fence.
    CreationRetirementObservation {
        observation: CreationRetirementObservation,
    },
    /// One exact retained key mapping, not a negative creation receipt.
    CreationObservation { observation: CreationObservation },
    /// One-shot facts only; never Agent or continuous working-state truth.
    ForegroundObservation {
        observation: RunForegroundObservation,
    },
    /// Current diagnostic sink observations, independent of Run service facts.
    Diagnostics { diagnostics: DiagnosticsSnapshot },
    /// Bounded, non-mutating storage observations for one exact Run.
    StorageObservation { observation: RunStorageObservation },
    /// A Run was created.
    Started { run: RunInfo },
    /// Existing panes discovered through the tmux executable.
    TmuxPanes {
        tmux_version: String,
        panes: Vec<TmuxPaneInfo>,
    },
    /// One existing tmux pane was imported as a ctxmux Run.
    Imported { run: RunInfo },
    /// A forked child Run was created.
    Forked { run: RunInfo },
    /// One page of the Runs retained by the daemon, ordered by ascending
    /// [`RunId`]. `next_cursor` is `Some(id)` when more Runs may follow — the
    /// caller reissues `List { after: Some(id), .. }` to continue — and `None`
    /// when this page reached the end of the fleet at the time it was built.
    Runs {
        runs: Vec<RunSummary>,
        next_cursor: Option<RunId>,
    },
    /// Current metadata for one Run.
    Status { run: RunInfo },
    /// One already-terminal Run and its retained record were reclaimed.
    Removed { id: RunId },
    /// A control request reached its documented owner boundary.
    ControlAccepted {
        run: RunInfo,
        receipt: ControlReceipt,
    },
    /// A control request failed with an explicit disposition.
    ControlRejected { failure: ControlFailure },
    /// One recoverable native Input reached the PTY write boundary.
    InputApplied {
        run: RunInfo,
        range: AppliedInputRange,
    },
}

/// The current retained mapping of one caller-owned creation key.
/// Absence does not establish that the original request was never applied.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(tag = "outcome", rename_all = "snake_case", deny_unknown_fields)]
pub enum CreationObservation {
    /// The exact key still owns this original retained Run.
    Retained {
        operation_key: CreateOperationKey,
        run: Box<RunInfo>,
    },
    /// No mapping is currently retained; this is not replay permission.
    NotRetained { operation_key: CreateOperationKey },
}

impl CreationObservation {
    /// The exact key whose mapping was observed.
    #[must_use]
    pub fn operation_key(&self) -> &CreateOperationKey {
        match self {
            Self::Retained { operation_key, .. } | Self::NotRetained { operation_key } => {
                operation_key
            }
        }
    }
}

/// Sealing never destroys or stops a retained Run and never judges past effects.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(tag = "outcome", rename_all = "snake_case", deny_unknown_fields)]
pub enum CreationRetirement {
    /// The original Run remains retained, with its existing capabilities.
    Retained {
        operation_key: CreateOperationKey,
        run: Box<RunInfo>,
    },
    /// No future Start or Fork can apply this key in this persistent Runtime.
    Retired { operation_key: CreateOperationKey },
}

impl CreationRetirement {
    /// The exact caller-owned key of this result.
    #[must_use]
    pub fn operation_key(&self) -> &CreateOperationKey {
        match self {
            Self::Retained { operation_key, .. } | Self::Retired { operation_key } => operation_key,
        }
    }
}

/// A read never creates a fence. Absence gives no permission to repeat creation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(tag = "outcome", rename_all = "snake_case", deny_unknown_fields)]
pub enum CreationRetirementObservation {
    /// A committed fence prevents all future creation with this key.
    Retired { operation_key: CreateOperationKey },
    /// No fence is currently confirmed; past creation effects remain unknown.
    NotRetired { operation_key: CreateOperationKey },
}

impl CreationRetirementObservation {
    /// The exact caller-owned key whose fence was observed.
    #[must_use]
    pub fn operation_key(&self) -> &CreateOperationKey {
        match self {
            Self::Retired { operation_key } | Self::NotRetired { operation_key } => operation_key,
        }
    }
}

/// Opaque physical identity of one process in the original foreground group.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ForegroundProcess {
    pub pid: u32,
    pub process_incarnation: String,
    pub execution_generation: String,
    pub pgid: u32,
    pub sid: u32,
    pub executable_path: String,
    pub executable_image: String,
}

/// Complete revalidated physical scope or an honest local observation failure.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(tag = "outcome", rename_all = "snake_case", deny_unknown_fields)]
pub enum RunForegroundObservation {
    Observed {
        #[serde(rename = "runId")]
        run_id: RunId,
        #[serde(rename = "startedAtMs")]
        started_at_ms: u64,
        #[serde(rename = "completedAtMs")]
        completed_at_ms: u64,
        #[serde(rename = "rootPid")]
        root_pid: u32,
        #[serde(rename = "rootIncarnation")]
        root_incarnation: String,
        #[serde(rename = "posixSessionId")]
        posix_session_id: u32,
        #[serde(rename = "foregroundPgid")]
        foreground_pgid: u32,
        processes: Vec<ForegroundProcess>,
    },
    Unknown {
        #[serde(rename = "runId")]
        run_id: RunId,
        reason: String,
    },
    Unsupported {
        #[serde(rename = "runId")]
        run_id: RunId,
        reason: String,
    },
}

/// Last observed facts from the persistence owner, not a durability receipt.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(deny_unknown_fields)]
pub struct RunPersistenceObservation {
    /// First latched failure. Absence does not independently promise health.
    #[serde(deserialize_with = "deserialize_required_option")]
    pub first_failure: Option<String>,
    /// Current unsettled storage failure, independent of the historical text.
    #[serde(deserialize_with = "deserialize_required_option")]
    pub storage_failure: Option<StorageFailure>,
    /// Whether the persistence actor thread has finished or been joined.
    pub actor_stopped: bool,
    /// Advisory append commands not yet dequeued; excludes in-flight work.
    pub queued_append_commands: u64,
    /// End of output accepted by this Run's ordered persistence queue.
    pub offered_output_bytes: u64,
    /// Last confirmed committed watermark. An unknown COMMIT can leave disk
    /// ahead of this value; subtracting it never proves bytes were lost.
    pub committed_output_bytes: u64,
}

/// Effective owner policy, including the policy preserved by a live handoff.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(deny_unknown_fields)]
pub struct RunStoragePolicy {
    /// Per-Run raw in-memory output capacity.
    pub run_output_bytes: u64,
    /// Shared raw in-memory output capacity.
    pub hot_output_bytes: u64,
    /// Per-Run raw durable replay capacity.
    pub durable_run_output_bytes: u64,
    /// Shared raw durable replay capacity.
    pub durable_replay_bytes: u64,
    /// Durable database file policy.
    pub database_bytes: u64,
    /// WAL checkpoint target, not available filesystem capacity.
    pub wal_checkpoint_bytes: u64,
    /// Maximum retained rows in the live VT model.
    pub terminal_history_rows: u64,
    /// Maximum synthetic terminal checkpoint payload.
    pub terminal_checkpoint_bytes: u64,
}

/// Independent bounded observations for one exact Run. The memory range is
/// one atomic owner snapshot; persistence watermarks are sampled separately.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(deny_unknown_fields)]
pub struct RunStorageObservation {
    pub run_id: RunId,
    pub latest_output_bytes: u64,
    /// Earliest byte in memory, not the earliest durable byte on disk.
    pub memory_first_available_byte: u64,
    /// No persistence owner for this Run is represented explicitly as null.
    #[serde(deserialize_with = "deserialize_required_option")]
    pub persistence: Option<RunPersistenceObservation>,
    pub policy: RunStoragePolicy,
}

/// Complete-boundary basic VT state, distinct from original Run output.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct TerminalCheckpointHeader {
    /// Exact source Run.
    pub run_id: RunId,
    /// Exclusive raw-output fence represented by the seed.
    pub through_byte: u64,
    /// Last acknowledged geometry revision represented by the seed.
    pub resize_revision: u64,
    /// Confirmed grid at the checkpoint fence, applied between seed sections.
    pub size: TerminalSize,
    /// Initial grid used while restoring the historical-content prefix.
    pub restore_size: TerminalSize,
    /// Temporary consumer scrollback capacity required by the historical seed,
    /// or no policy override. Apply before prefix, geometry resize and suffix.
    #[serde(deserialize_with = "deserialize_required_option")]
    pub restore_scrollback_rows: Option<u64>,
    /// Seed prefix length after which size is applied before the final section.
    pub resize_after_restore_bytes: u64,
    /// Total synthetic seed bytes streamed in separate checkpoint frames.
    pub restore_bytes: u64,
    /// Explicitly requested terminal read position on this seed, if verified.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub read_position: Option<TerminalReadPosition>,
}

/// One acknowledged resize ordered against original output.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct TerminalResize {
    /// Output fence preceding this resize.
    pub through_byte: u64,
    /// Strictly increasing, including two resizes at the same byte fence.
    pub resize_revision: u64,
    /// Confirmed PTY geometry.
    pub size: TerminalSize,
}

/// Why terminal state cannot be authoritatively continued.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum TerminalCheckpointUnavailableReason {
    /// This owner did not observe the Run from its first output byte.
    OriginUnknown,
    /// Original output was discontinuous at its source.
    SourceGap,
    /// Original bytes needed after the last complete checkpoint were evicted.
    TailEvicted,
    /// The state export exceeded its bounded payload.
    CheckpointTooLarge,
    /// Geometry ordering or a saved checkpoint could not be verified.
    InvalidCheckpoint,
}

/// Basic VT continuation capability, never a claim of full extension fidelity.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum TerminalContinuation {
    /// Caller explicitly requested original raw bytes, not terminal restoration.
    NotRequested,
    /// Both real buffers, normal history and supported input modes at one fence.
    BasicVt {
        /// Complete parser-boundary seed metadata.
        checkpoint: TerminalCheckpointHeader,
        /// Original acknowledged geometry events after this seed.
        resizes: Vec<TerminalResize>,
    },
    /// Originating state was not observed; no mode is guessed from a suffix.
    Unknown {
        reason: TerminalCheckpointUnavailableReason,
    },
    /// The owner exists, but its bounded continuation cannot currently be read.
    Unavailable {
        reason: TerminalCheckpointUnavailableReason,
    },
}

/// Snapshot delivered when attachment begins.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct AttachedSnapshot {
    /// Current Run metadata.
    pub run: RunInfo,
    /// Retained output after the requested cursor.
    pub replay: OutputReplay,
    /// Authoritative continuation scope or explicit absence.
    pub terminal: TerminalContinuation,
    /// Synthetic seed, never PTY output or an output cursor acknowledgement.
    #[serde(with = "output_chunk_bytes")]
    #[ts(type = "Uint8Array")]
    pub terminal_restore: Vec<u8>,
    /// Effective Native colors at `replay.latest_output_bytes` for a terminal view.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub terminal_default_colors: Option<TerminalDefaultColors>,
    /// Latest acknowledged geometry at this snapshot.
    pub resize_revision: u64,
}

/// Metadata-only first frame for an attachment.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct AttachedHeader {
    /// Current Run metadata.
    pub run: RunInfo,
    /// Replay bounds whose chunks follow as ordered output-event frames.
    pub replay: OutputReplayHeader,
    /// Seed metadata; its bounded chunks precede original replay.
    pub terminal: TerminalContinuation,
    /// Effective Native colors at `replay.latest_output_bytes` for a terminal view.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub terminal_default_colors: Option<TerminalDefaultColors>,
    /// Latest acknowledged geometry at this snapshot.
    pub resize_revision: u64,
}

/// Owner-observed causes of an attachment discontinuity. Several causes can
/// coexist; none of these flags proves a permanently missing byte count.
/// Fixed fields keep merged observations independent of event population.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, TS)]
#[serde(deny_unknown_fields)]
#[allow(
    clippy::struct_excessive_bools,
    reason = "independent observed causes can coexist; fixed flags bound merged metadata"
)]
pub struct OutputGapCauses {
    pub live_event_pressure: bool,
    pub subscriber_lag: bool,
    pub source_discontinuity: bool,
    pub terminal_catchup: bool,
    /// A missed confirmed resize also invalidates the continuation view.
    pub geometry_lag: bool,
    /// Set by a client inbox, never inferred from a daemon byte head.
    pub client_view_pressure: bool,
    pub unknown: bool,
}

impl<'de> Deserialize<'de> for OutputGapCauses {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        #[allow(
            clippy::struct_excessive_bools,
            reason = "strict wire decoding of the same independent cause flags"
        )]
        struct Fields {
            live_event_pressure: bool,
            subscriber_lag: bool,
            source_discontinuity: bool,
            terminal_catchup: bool,
            geometry_lag: bool,
            client_view_pressure: bool,
            unknown: bool,
        }
        let fields = Fields::deserialize(deserializer)?;
        let causes = Self {
            live_event_pressure: fields.live_event_pressure,
            subscriber_lag: fields.subscriber_lag,
            source_discontinuity: fields.source_discontinuity,
            terminal_catchup: fields.terminal_catchup,
            geometry_lag: fields.geometry_lag,
            client_view_pressure: fields.client_view_pressure,
            unknown: fields.unknown,
        };
        if causes == Self::NONE {
            return Err(D::Error::custom(
                "Gap requires an observed cause or explicit unknown",
            ));
        }
        Ok(causes)
    }
}

impl OutputGapCauses {
    pub const NONE: Self = Self {
        live_event_pressure: false,
        subscriber_lag: false,
        source_discontinuity: false,
        terminal_catchup: false,
        geometry_lag: false,
        client_view_pressure: false,
        unknown: false,
    };
    pub const LIVE_EVENT_PRESSURE: Self = Self {
        live_event_pressure: true,
        ..Self::NONE
    };
    pub const SUBSCRIBER_LAG: Self = Self {
        subscriber_lag: true,
        ..Self::NONE
    };
    pub const SOURCE_DISCONTINUITY: Self = Self {
        source_discontinuity: true,
        ..Self::NONE
    };
    pub const TERMINAL_CATCHUP: Self = Self {
        terminal_catchup: true,
        ..Self::NONE
    };
    pub const GEOMETRY_LAG: Self = Self {
        geometry_lag: true,
        ..Self::NONE
    };
    pub const CLIENT_VIEW_PRESSURE: Self = Self {
        client_view_pressure: true,
        ..Self::NONE
    };
    pub const UNKNOWN: Self = Self {
        unknown: true,
        ..Self::NONE
    };

    #[must_use]
    pub const fn union(self, other: Self) -> Self {
        Self {
            live_event_pressure: self.live_event_pressure || other.live_event_pressure,
            subscriber_lag: self.subscriber_lag || other.subscriber_lag,
            source_discontinuity: self.source_discontinuity || other.source_discontinuity,
            terminal_catchup: self.terminal_catchup || other.terminal_catchup,
            geometry_lag: self.geometry_lag || other.geometry_lag,
            client_view_pressure: self.client_view_pressure || other.client_view_pressure,
            unknown: self.unknown || other.unknown,
        }
    }
}

/// Presentation-only edits for Native-owned terminal string replies.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct TerminalReplyProjection {
    /// Replace BEL with CAN, or insert CAN before ESC at these absolute positions.
    pub cancel_bytes: Vec<u64>,
}

impl TerminalReplyProjection {
    /// Owned allocation charged to the shared and client event budgets.
    #[must_use]
    pub fn allocation_bytes(&self) -> usize {
        self.cancel_bytes.capacity() * std::mem::size_of::<u64>()
    }

    /// Check the original positions without invoking a terminal parser.
    #[must_use]
    pub fn is_valid_for(&self, chunk: &OutputChunk) -> bool {
        let mut next = chunk.start_byte;
        !self.cancel_bytes.is_empty()
            && self.cancel_bytes.iter().all(|&offset| {
                if offset < next || offset >= chunk.end_byte {
                    return false;
                }
                next = offset + 1;
                usize::try_from(offset - chunk.start_byte)
                    .ok()
                    .and_then(|i| chunk.data.get(i))
                    .is_some_and(|&byte| matches!(byte, 0x07 | 0x1b))
            })
    }
}

/// Event delivered after an attachment snapshot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum RunEvent {
    /// New ordered PTY output.
    Output {
        chunk: OutputChunk,
        /// Exclusive original output offsets within the chunk. An empty array
        /// confirms a classified live span with no owned query. Absence conveys
        /// neither live provenance nor coverage. Raw bytes are never modified.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        #[ts(optional)]
        terminal_query_end_bytes: Option<Vec<u64>>,
        /// Original terminal owner's live presentation edits. Replay and Raw omit them.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        #[ts(optional)]
        terminal_reply_projection: Option<TerminalReplyProjection>,
    },
    /// Coherent changed service facts; this does not change child lifecycle.
    ServiceChanged {
        /// Current Run-local native service observation.
        service: NativeServiceSnapshot,
    },
    /// The owning PTY confirmed new live dimensions.
    ///
    /// Published once per *applied* resize, carrying the size read back from
    /// the owning terminal rather than the size the caller asked for — the
    /// same value that command's `resize { applied_size }` receipt returns, and
    /// the value the Run's `current_size` now reports. A resize that fails, or
    /// whose read-back the owner cannot complete, publishes nothing: there is no
    /// event for a size no terminal acknowledged.
    ///
    /// The daemon confirms the size and publishes this event under one owner
    /// lock, so concurrent resizes are ordered and the last event an attachment
    /// receives always matches the Run's `current_size`. A tmux-backed Run never
    /// publishes it — ctxmux does not resize that pane.
    Resized {
        /// Confirmed PTY dimensions.
        size: TerminalSize,
        /// Original output fence before this resize.
        through_byte: u64,
        /// Acknowledged geometry revision, including same-byte resizes.
        resize_revision: u64,
    },
    /// Terminal lifecycle state.
    Exited { state: RunState },
    /// Historical terminal state produced by restart reconciliation.
    Interrupted { reason: InterruptionReason },
    /// Backend-specific observable event that does not change generic Run
    /// ownership semantics.
    Tmux { event: TmuxRunEvent },
    /// One or more non-output observations that have no authoritative snapshot
    /// were not delivered. Output replay cannot reconstruct the missing
    /// semantics.
    ObservationDiscontinuity,
    /// Raw output delivery was discontinuous. The caller can reattach from its
    /// last observed byte cursor to obtain retained bytes or explicit
    /// truncation.
    Gap {
        latest_output_bytes: u64,
        causes: OutputGapCauses,
    },
}

/// Observable public-Control-Mode event for one imported tmux pane.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum TmuxRunEvent {
    /// The imported session's mutable name changed. Identity remains its ID.
    SessionRenamed { name: Vec<u8> },
    /// tmux paused delivery for this control client.
    Paused,
    /// tmux resumed delivery for this control client.
    Continued,
}

/// Stable error categories exposed by the protocol.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum ErrorCode {
    /// The client and daemon use different protocol generations.
    VersionMismatch,
    /// A frame or request is not valid in the current protocol state.
    InvalidRequest,
    /// A request names an unknown Run.
    RunNotFound,
    /// The Run exists but cannot perform the operation in its current state.
    InvalidRunState,
    /// The daemon could not spawn the requested process.
    SpawnFailed,
    /// A local I/O operation failed.
    Io,
    /// Durable state could not accept or commit a mutation.
    Persistence,
    /// The selected Backend executable, server, or transport is unavailable.
    BackendUnavailable,
    /// The installed Backend version is outside the declared supported range.
    UnsupportedBackendVersion,
    /// The Run backend explicitly does not support the requested operation.
    UnsupportedCapability,
    /// The original seed, byte span, or resize position is no longer verifiable.
    TerminalReadUnavailable,
    /// The selected external Backend target changed or disappeared.
    TargetChanged,
    /// A retained Run creation key names a different canonical request.
    CreationConflict,
    /// The original persistent owner has permanently sealed this creation key.
    CreationRetired,
    /// A retained per-Run Input key names a different canonical request.
    InputOperationConflict,
    /// A retained native Stop key or Run names another Stop operation.
    StopOperationConflict,
    /// Recoverable Input expected another applied-input cursor.
    InputCursorMismatch,
    /// A terminal update expected another original output head.
    OutputCursorMismatch,
    /// The Run has no matching live clipboard authority.
    ClipboardUnauthorized,
    /// The original Run already has an authorized clipboard consumer.
    ClipboardBusy,
    /// Recoverable Input belongs to another daemon incarnation.
    DaemonInstanceMismatch,
    /// The daemon cannot admit another Run. Either it cannot reserve a retained
    /// Run record before mutation, or the host has no pty device left to hand
    /// out. Both say the same thing to a caller — the fleet is full, back off
    /// and retry once Runs drain — and are told apart only by the message.
    ///
    /// This is deliberately distinct from [`ErrorCode::SpawnFailed`], which says
    /// the request itself cannot run and that retrying it unchanged is
    /// pointless. A capacity refusal is about the host's current occupancy and
    /// clears on its own.
    RunCapacity,
    /// The bounded live-control path has no capacity for this command.
    ControlBackpressure,
    /// A well-formed response would exceed [`MAX_FRAME_BYTES`] and cannot be
    /// framed. This is a fail-closed observable error in place of the silent
    /// connection drop that an unsendable frame caused before generation 16: the
    /// caller learns the daemon had a real answer that did not fit, distinct from
    /// a crash or transport loss, and can narrow its request (for `List`, a
    /// smaller `limit`; for a single fat Run, this is not expected to occur under
    /// the creation-time bounds but is reported honestly if it ever does).
    ResponseTooLarge,
    /// An unexpected daemon failure occurred.
    Internal,
}

/// Failure stage observed by the storage owner, not inferred from its message.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum StorageFailureStage {
    Open,
    Read,
    Start,
    Append,
    Finalize,
    Maintenance,
    Checkpoint,
}

/// Proven database transaction outcome; this says nothing about process effects.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum StorageTransactionOutcome {
    NotStarted,
    NotCommitted,
    Committed,
    Unknown,
}

/// Exact available storage facts. A null code or stage denotes missing evidence.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(deny_unknown_fields)]
pub struct StorageFailure {
    #[serde(deserialize_with = "deserialize_required_option")]
    pub stage: Option<StorageFailureStage>,
    #[serde(deserialize_with = "deserialize_native_os_error")]
    pub sqlite_primary_code: Option<i32>,
    #[serde(deserialize_with = "deserialize_native_os_error")]
    pub sqlite_extended_code: Option<i32>,
    #[serde(deserialize_with = "deserialize_native_os_error")]
    pub system_errno: Option<i32>,
    pub transaction_outcome: StorageTransactionOutcome,
}

/// Physical-effect boundary for the exact rejected Start or Fork request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(deny_unknown_fields)]
pub struct CreationFailure {
    #[serde(deserialize_with = "deserialize_creation_failure_key")]
    pub operation_key: CreateOperationKey,
    /// `not_applied` proves this dispatch launched no child and its durable
    /// admission was not committed. It cannot erase an earlier unknown result
    /// for the same reusable key. Cleanup after launch can only be `unknown`.
    pub disposition: CommandDisposition,
}

fn deserialize_creation_failure_key<'de, D>(deserializer: D) -> Result<CreateOperationKey, D::Error>
where
    D: serde::Deserializer<'de>,
{
    CreateOperationKey::new(String::deserialize(deserializer)?).map_err(serde::de::Error::custom)
}

/// Error returned through the public client boundary.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct ProtocolError {
    /// Machine-readable error category.
    pub code: ErrorCode,
    /// Human-readable detail that must not be parsed for control flow.
    pub message: String,
    /// Absent on non-creation errors or when no exact operation fact is known.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_present_fact"
    )]
    #[ts(optional)]
    pub creation_failure: Option<CreationFailure>,
    /// Absent when the error has no structured storage evidence.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_present_fact"
    )]
    #[ts(optional)]
    pub storage_failure: Option<StorageFailure>,
}

impl ProtocolError {
    /// Construct one protocol error.
    #[must_use]
    pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            creation_failure: None,
            storage_failure: None,
        }
    }
}

fn deserialize_present_fact<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    T::deserialize(deserializer).map(Some)
}

/// Frames sent by the daemon.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ServerFrame {
    /// Successful protocol handshake.
    Hello { runtime: RuntimeIdentity },
    /// Result of one request or composite attachment control phase.
    Response { response: Response },
    /// Exact Run facts from this input-only connection's opening.
    InputOpened { run: RunInfo },
    /// Opening output fence on a dedicated clipboard connection.
    ClipboardOpened { id: RunId, through_byte: u64 },
    /// The original owner has reserved this exact range for the consumer.
    ClipboardAction { action: ClipboardAction },
    /// The original owner recorded the host's outcome for this action.
    ClipboardSettled {
        range: ClipboardRange,
        outcome: ClipboardOutcome,
    },
    /// Initial attachment metadata. Retained output follows as event frames.
    Attached { snapshot: AttachedHeader },
    /// Initial replay lost a prefix while pages were being streamed. The
    /// client discards its partial assembly and resumes from this newer floor
    /// through the unchanged advertised head. This is not a live Gap cursor.
    ReplayWindow {
        first_available_byte: u64,
        latest_output_bytes: u64,
    },
    /// Synthetic restore payload; its cursor is seed-local, never raw output.
    TerminalCheckpointChunk {
        /// Seed-local byte offset.
        offset: u64,
        /// Bounded seed bytes, encoded exactly like output bytes.
        #[serde(with = "output_chunk_bytes")]
        #[ts(type = "Uint8Array")]
        data: Vec<u8>,
    },
    /// Live attachment event.
    Event { event: RunEvent },
    /// Result of one attachment-local control command.
    CommandResult {
        command_id: AttachmentCommandId,
        outcome: ControlOutcome,
    },
    /// The daemon acknowledged a clean detach.
    Detached,
    /// Explicit request or lifecycle error.
    Error { error: ProtocolError },
}

/// JSON encoding or decoding failure for one wire frame.
#[derive(Debug, Error)]
pub enum FrameError {
    /// JSON serialization failed.
    #[error("failed to encode protocol frame: {0}")]
    Encode(#[source] serde_json::Error),
    /// JSON deserialization failed.
    #[error("failed to decode protocol frame: {0}")]
    Decode(#[source] serde_json::Error),
    /// The encoded frame exceeds the protocol maximum.
    #[error("protocol frame is {actual} bytes; maximum is {maximum}")]
    TooLarge { actual: usize, maximum: usize },
}

/// Encode a protocol value as one JSON-lines payload without the newline.
///
/// # Errors
///
/// Returns [`FrameError`] when JSON serialization fails or the encoded frame
/// exceeds [`MAX_FRAME_BYTES`].
pub fn encode_frame<T: Serialize>(value: &T) -> Result<String, FrameError> {
    let encoded = serde_json::to_string(value).map_err(FrameError::Encode)?;
    if encoded.len() > MAX_FRAME_BYTES {
        return Err(FrameError::TooLarge {
            actual: encoded.len(),
            maximum: MAX_FRAME_BYTES,
        });
    }
    Ok(encoded)
}

/// Decode one JSON-lines payload.
///
/// # Errors
///
/// Returns [`FrameError`] when the payload exceeds [`MAX_FRAME_BYTES`] or is
/// not valid JSON for the requested protocol type.
pub fn decode_frame<T: DeserializeOwned>(value: impl AsRef<[u8]>) -> Result<T, FrameError> {
    let value = value.as_ref();
    if value.len() > MAX_FRAME_BYTES {
        return Err(FrameError::TooLarge {
            actual: value.len(),
            maximum: MAX_FRAME_BYTES,
        });
    }

    let mut deserializer = serde_json::Deserializer::from_slice(value);
    RejectDuplicateObjectMembers
        .deserialize(&mut deserializer)
        .map_err(FrameError::Decode)?;
    deserializer.end().map_err(FrameError::Decode)?;

    serde_json::from_slice(value).map_err(FrameError::Decode)
}

struct RejectDuplicateObjectMembers;

impl<'de> DeserializeSeed<'de> for RejectDuplicateObjectMembers {
    type Value = ();

    fn deserialize<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for RejectDuplicateObjectMembers {
    type Value = ();

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a JSON value without duplicate object members")
    }

    fn visit_bool<E>(self, _value: bool) -> Result<Self::Value, E> {
        Ok(())
    }

    fn visit_i64<E>(self, _value: i64) -> Result<Self::Value, E> {
        Ok(())
    }

    fn visit_u64<E>(self, _value: u64) -> Result<Self::Value, E> {
        Ok(())
    }

    fn visit_f64<E>(self, _value: f64) -> Result<Self::Value, E> {
        Ok(())
    }

    fn visit_str<E>(self, _value: &str) -> Result<Self::Value, E> {
        Ok(())
    }

    fn visit_unit<E>(self) -> Result<Self::Value, E> {
        Ok(())
    }

    fn visit_seq<A>(self, mut sequence: A) -> Result<Self::Value, A::Error>
    where
        A: SeqAccess<'de>,
    {
        while sequence.next_element_seed(Self)?.is_some() {}
        Ok(())
    }

    fn visit_map<A>(self, mut object: A) -> Result<Self::Value, A::Error>
    where
        A: MapAccess<'de>,
    {
        let mut names = std::collections::BTreeSet::new();
        while let Some(name) = object.next_key::<String>()? {
            if !names.insert(name.clone()) {
                return Err(A::Error::custom(format!(
                    "duplicate object member {name:?}"
                )));
            }
            object.next_value_seed(Self)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::{
        AppliedInputRange, AttachmentCommandId, ClientFrame, ClientHello, CommandDisposition,
        ControlFailure, ControlOutcome, ControlReceipt, CreateOperationKey, DaemonInstanceId,
        ErrorCode, FrameError, InputCursorPolicy, InputOperationKey, LIST_MAX_PAGE_RUNS,
        MAX_CREATE_OPERATION_KEY_BYTES, MAX_FRAME_BYTES, MAX_INPUT_OPERATION_KEY_BYTES,
        MAX_RUNTIME_CAPABILITY_VERSION, MAX_STOP_OPERATION_KEY_BYTES, OutputChunk,
        PROTOCOL_VERSION, ProtocolError, REMOTE_ENDPOINT_CONTRACT_VERSION,
        RUNTIME_CAPABILITY_NATIVE_EXECUTE_MATERIALIZED_LEVEL_B,
        RUNTIME_CAPABILITY_NATIVE_FORK_LEVEL_A, RUNTIME_CAPABILITY_NATIVE_RECOVERABLE_INPUT,
        RUNTIME_CAPABILITY_NATIVE_RECOVERABLE_STOP, RUNTIME_CAPABILITY_NATIVE_START,
        RUNTIME_CAPABILITY_TMUX_DISCOVER, RUNTIME_CAPABILITY_TMUX_IMPORT, RecoverableInput,
        RecoverableStop, Request, Response, RunBackend, RunBackendKind, RunCapabilities, RunEvent,
        RunId, RunInfo, RunSignal, RunSpec, RunState, RunSummary, RuntimeBuildId, RuntimeId,
        RuntimeIdPersistence, RuntimeIdentity, ServerFrame, StopDisposition, StopOperationKey,
        TerminalSize, decode_frame, encode_frame,
    };

    #[test]
    fn gap_causes_are_required_and_unknown_is_explicit() {
        let event = RunEvent::Gap {
            latest_output_bytes: 0,
            causes: super::OutputGapCauses::UNKNOWN,
        };
        let value = serde_json::to_value(&event).unwrap();
        assert_eq!(
            serde_json::from_value::<RunEvent>(value.clone()).unwrap(),
            event
        );
        let mut missing = value.clone();
        missing.as_object_mut().unwrap().remove("causes");
        assert!(serde_json::from_value::<RunEvent>(missing).is_err());
        let mut none = value.clone();
        none["causes"] = serde_json::to_value(super::OutputGapCauses::NONE).unwrap();
        assert!(serde_json::from_value::<RunEvent>(none).is_err());
        let mut extra = value;
        extra["causes"]["guessed_failure"] = serde_json::json!(true);
        assert!(serde_json::from_value::<RunEvent>(extra).is_err());
    }

    /// The endpoint contract version is a client-side fact with a stable value.
    ///
    /// Pinned so a bump is a deliberate edit rather than silent drift. Consumers
    /// compare this value, and the generated TypeScript constant is checked
    /// against it by `scripts/check-protocol-types.sh`.
    #[test]
    fn remote_endpoint_contract_version_is_one() {
        assert_eq!(REMOTE_ENDPOINT_CONTRACT_VERSION, 1);
    }

    fn sample_run_info() -> RunInfo {
        RunInfo {
            id: RunId::new(),
            spec: Some(RunSpec {
                program: "fixture".to_owned(),
                args: Vec::new(),
                cwd: None,
                env: std::collections::BTreeMap::new(),
                initial_size: TerminalSize::default(),
                declared_inputs: Vec::new(),
                terminal_replies: None,
            }),
            lineage: None,
            backend: RunBackend::Native,
            capabilities: RunCapabilities::NATIVE,
            pid: Some(42),
            state: RunState::Running,
            native_service: Some(super::NativeServiceSnapshot {
                revision: 0,
                owner: super::NativeOwnerStatus::Serving {},
                output: super::NativeOutputStatus::Serving {},
                input: super::NativeInputStatus {
                    phase: super::NativeInputPhase::Open {},
                    unsettled_commands: 0,
                    unsettled_request_bytes: 0,
                    write_blocked: false,
                    completed_input_bytes: Some(0),
                    current_size: Some(TerminalSize {
                        cols: 200,
                        rows: 87,
                    }),
                    active_confirmed_bytes: 0,
                },
                terminal_fault: None,
            }),
            latest_output_bytes: 0,
            durable_output_bytes: None,
            first_available_byte: 0,
            attachments: 1,
            applied_input_bytes: Some(0),
            // Deliberately not `spec.size`: a fixture that repeated the
            // requested size would round-trip identically whether or not the
            // two fields are actually independent on the wire.
            current_size: Some(TerminalSize {
                cols: 200,
                rows: 87,
            }),
        }
    }

    fn sample_runtime_identity(daemon_instance_id: DaemonInstanceId) -> RuntimeIdentity {
        RuntimeIdentity {
            daemon_instance_id,
            runtime_id: "018f47f2-9df7-7f5f-8f2d-d3353f114aea"
                .parse::<RuntimeId>()
                .unwrap(),
            runtime_id_persistence: RuntimeIdPersistence::Daemon,
            build_id: RuntimeBuildId::new("ctxmuxd/0.1.0").unwrap(),
            protocol_generation: PROTOCOL_VERSION,
            platform: "linux".to_owned(),
            arch: "x86_64".to_owned(),
            capabilities: std::collections::BTreeMap::from([
                (RUNTIME_CAPABILITY_NATIVE_START.to_owned(), 1),
                (RUNTIME_CAPABILITY_NATIVE_RECOVERABLE_INPUT.to_owned(), 1),
                (RUNTIME_CAPABILITY_NATIVE_RECOVERABLE_STOP.to_owned(), 1),
                (RUNTIME_CAPABILITY_NATIVE_FORK_LEVEL_A.to_owned(), 1),
                (
                    RUNTIME_CAPABILITY_NATIVE_EXECUTE_MATERIALIZED_LEVEL_B.to_owned(),
                    1,
                ),
                (RUNTIME_CAPABILITY_TMUX_DISCOVER.to_owned(), 1),
                (RUNTIME_CAPABILITY_TMUX_IMPORT.to_owned(), 1),
            ]),
        }
    }

    #[test]
    fn terminal_reply_source_ranges_can_cross_the_requested_cut_but_never_overlap() {
        use super::{RunId, TerminalReplyObservation, TerminalReplyOutcome, TerminalReplyReceipt};

        let id = RunId::new();
        let mut observation = TerminalReplyObservation {
            run_id: id,
            process_id: 1,
            covers_after_output_byte: 0,
            through_output_byte: 24,
            applied_input_bytes: 0,
            replies: vec![
                TerminalReplyReceipt {
                    query_start_byte: Some(9),
                    query_end_byte: 16,
                    outcome: TerminalReplyOutcome::NotApplied {},
                },
                TerminalReplyReceipt {
                    query_start_byte: Some(16),
                    query_end_byte: 24,
                    outcome: TerminalReplyOutcome::NotApplied {},
                },
            ],
        };
        assert!(observation.valid_for(id, 13));
        observation.replies[1].query_start_byte = Some(15);
        assert!(!observation.valid_for(id, 13));
    }

    #[test]
    fn native_owner_io_failure_preserves_stage_errno_and_strict_fields() {
        use super::{NativeOwnerIoStage, NativeServiceFailure};
        for stage in [NativeOwnerIoStage::Poll, NativeOwnerIoStage::WakeDrain] {
            for os_error in [None, Some(1), Some(i32::MAX)] {
                let failure = NativeServiceFailure::OwnerIoFailed { stage, os_error };
                let value = serde_json::to_value(failure).unwrap();
                assert_eq!(
                    value["owner_io_failed"]["os_error"],
                    serde_json::json!(os_error)
                );
                assert_eq!(
                    serde_json::from_value::<NativeServiceFailure>(value).unwrap(),
                    failure
                );
            }
        }
        for value in [
            serde_json::json!({"owner_io_failed":{"stage":"poll"}}),
            serde_json::json!({"owner_io_failed":{"os_error":1}}),
            serde_json::json!({"owner_io_failed":{"stage":"unknown","os_error":1}}),
            serde_json::json!({"owner_io_failed":{"stage":"poll","os_error":1,"healthy":true}}),
            serde_json::json!({"owner_io_failed":{"stage":"poll","os_error":1},"healthy":true}),
            serde_json::json!({"owner_io_failed":{"stage":"poll","os_error":0}}),
            serde_json::json!({"owner_io_failed":{"stage":"poll","os_error":-1}}),
            serde_json::json!({"owner_io_failed":{"stage":"poll","os_error":2_147_483_648_u64}}),
            serde_json::json!({"owner_io_failed":{"stage":"poll","os_error":1.5}}),
            serde_json::json!({"owner_io_failed":{"stage":"poll","os_error":"1"}}),
        ] {
            assert!(
                serde_json::from_value::<NativeServiceFailure>(value.clone()).is_err(),
                "{value}"
            );
        }
        assert_eq!(
            serde_json::to_value(NativeServiceFailure::OwnerStopped).unwrap(),
            "owner_stopped"
        );
        assert_eq!(
            serde_json::to_value(NativeServiceFailure::OwnerUnwound).unwrap(),
            "owner_unwound"
        );
    }

    #[test]
    fn generation_20_service_facts_preserve_lifecycle_and_nullable_authority() {
        use super::{NativeInputPhase, NativeOwnerStatus, NativeServiceFailure};

        assert_eq!(PROTOCOL_VERSION, 32);
        let mut run = sample_run_info();
        let service = run.native_service.as_mut().unwrap();
        service.revision = 7;
        service.owner = NativeOwnerStatus::Stopped {
            reason: NativeServiceFailure::OwnerUnwound,
        };
        service.input.phase = NativeInputPhase::Unavailable {
            reason: NativeServiceFailure::ControlClosed,
        };
        service.input.completed_input_bytes = None;
        service.input.current_size = None;
        let value = serde_json::to_value(&run).unwrap();
        assert_eq!(value["state"], serde_json::json!({ "type": "running" }));
        assert_eq!(
            value["native_service"]["owner"],
            serde_json::json!({
                "type": "stopped", "reason": "owner_unwound"
            })
        );
        assert!(value["native_service"]["input"]["completed_input_bytes"].is_null());
        assert_eq!(
            serde_json::from_value::<RunInfo>(value.clone()).unwrap(),
            run
        );
        let event = RunEvent::ServiceChanged {
            service: run.native_service.unwrap(),
        };
        assert_eq!(
            serde_json::to_value(&event).unwrap(),
            serde_json::json!({
                "type": "service_changed", "service": value["native_service"]
            })
        );
        assert_eq!(
            decode_frame::<RunEvent>(&encode_frame(&event).unwrap()).unwrap(),
            event
        );
    }

    #[test]
    fn generation_20_service_observations_cannot_omit_required_nullable_facts() {
        let value = serde_json::to_value(sample_run_info()).unwrap();
        let mut missing_service = value.clone();
        missing_service
            .as_object_mut()
            .unwrap()
            .remove("native_service");
        assert!(serde_json::from_value::<RunInfo>(missing_service).is_err());
        for field in [
            "terminal_fault",
            "input.completed_input_bytes",
            "input.current_size",
        ] {
            let mut missing = value.clone();
            let service = missing["native_service"].as_object_mut().unwrap();
            if field == "terminal_fault" {
                service.remove(field);
            } else {
                service["input"]
                    .as_object_mut()
                    .unwrap()
                    .remove(field.strip_prefix("input.").unwrap());
            }
            assert!(
                serde_json::from_value::<RunInfo>(missing).is_err(),
                "{field}"
            );
        }
        let mut extra = value;
        extra["native_service"]["owner"]["healthy"] = serde_json::json!(true);
        assert!(serde_json::from_value::<RunInfo>(extra).is_err());
        let service = serde_json::to_value(sample_run_info()).unwrap()["native_service"].clone();
        for (lane, status) in [
            ("owner", "starting"),
            ("owner", "serving"),
            ("owner", "draining"),
            ("output", "pending"),
            ("output", "serving"),
            ("output", "backpressured"),
            ("output", "closed"),
            ("input", "open"),
            ("input", "closed"),
        ] {
            let mut extra = service.clone();
            let status_value = serde_json::json!({ "type": status, "healthy": true });
            if lane == "input" {
                extra[lane]["phase"] = status_value;
            } else {
                extra[lane] = status_value;
            }
            assert!(
                serde_json::from_value::<super::NativeServiceSnapshot>(extra).is_err(),
                "{lane}:{status}"
            );
        }
        let missing_prefix = serde_json::json!({
            "error": { "code": "io", "message": "transport result lost" },
            "disposition": "unknown"
        });
        assert!(serde_json::from_value::<ControlFailure>(missing_prefix).is_err());
    }

    #[test]
    fn terminal_restore_scrollback_policy_is_required_and_nullable() {
        let mut value = serde_json::json!({
            "run_id": sample_run_info().id, "through_byte": 100,
            "resize_revision": 2, "size": { "rows": 4, "cols": 12 },
            "restore_size": { "rows": 8, "cols": 12 },
            "restore_scrollback_rows": null,
            "resize_after_restore_bytes": 5, "restore_bytes": 9
        });
        let null_policy: super::TerminalCheckpointHeader =
            serde_json::from_value(value.clone()).unwrap();
        assert_eq!(null_policy.restore_scrollback_rows, None);
        assert_eq!(
            decode_frame::<super::TerminalCheckpointHeader>(&encode_frame(&null_policy).unwrap())
                .unwrap(),
            null_policy
        );
        // One history row beyond this example's initial eight-row viewport;
        // the explicit policy is independent of the visible grid size.
        value["restore_scrollback_rows"] = serde_json::json!(9);
        let historical: super::TerminalCheckpointHeader =
            serde_json::from_value(value.clone()).unwrap();
        assert_eq!(historical.restore_scrollback_rows, Some(9));
        let mut missing = value.clone();
        missing
            .as_object_mut()
            .unwrap()
            .remove("restore_scrollback_rows");
        assert!(serde_json::from_value::<super::TerminalCheckpointHeader>(missing).is_err());
        for invalid in [serde_json::json!(-1), serde_json::json!(0.1)] {
            value["restore_scrollback_rows"] = invalid;
            assert!(
                serde_json::from_value::<super::TerminalCheckpointHeader>(value.clone()).is_err()
            );
        }
    }

    #[test]
    fn diagnostic_wire_requires_sink_errno_and_rejects_foreign_fields() {
        let mut facts = serde_json::json!({
            "queue_budget_bytes": 4096, "record_limit_bytes": 1024,
            "funded_bytes": 0, "formatting_records": 0, "queued_records": 0,
            "active_record_bytes": 0, "admitted_records": 0,
            "written_records": 0, "written_bytes": 0, "notice_written_bytes": 0,
            "dropped_before_encoding_records": 0, "dropped_encoded_records": 0,
            "discarded_encoded_bytes": 0, "oversized_records": 0,
            "format_failed_records": 0, "sink_write_failures": 0,
            "initialization_failures": 1, "partially_written_records": 0,
            "scoped_panics": 0, "sink": "failed", "last_sink_errno": null,
            "writer_alive": false, "shutdown_requested": false,
            "counters_saturated": false
        });
        let snapshot: super::DiagnosticsSnapshot = serde_json::from_value(facts.clone()).unwrap();
        let frame = Response::Diagnostics {
            diagnostics: snapshot,
        };
        assert_eq!(
            decode_frame::<Response>(&encode_frame(&frame).unwrap()).unwrap(),
            frame
        );
        assert_eq!(
            encode_frame(&Request::Diagnostics {}).unwrap(),
            "{\"type\":\"diagnostics\"}"
        );
        for key in facts.as_object().unwrap().keys() {
            let mut missing = facts.clone();
            missing.as_object_mut().unwrap().remove(key);
            assert!(
                serde_json::from_value::<super::DiagnosticsSnapshot>(missing).is_err(),
                "{key}"
            );
        }
        for errno in [
            serde_json::json!(0),
            serde_json::json!(-1),
            serde_json::json!(0.1),
        ] {
            let mut invalid = facts.clone();
            invalid["last_sink_errno"] = errno;
            assert!(serde_json::from_value::<super::DiagnosticsSnapshot>(invalid).is_err());
        }
        facts["healthy"] = serde_json::json!(true);
        assert!(serde_json::from_value::<super::DiagnosticsSnapshot>(facts).is_err());
    }

    fn malformed_protocol_frames() -> Vec<(String, Vec<u8>)> {
        let corpus: serde_json::Value = serde_json::from_str(include_str!(
            "../../../fixtures/malformed-protocol-frames.json"
        ))
        .expect("parse shared malformed-frame corpus");
        corpus["frames"]
            .as_array()
            .expect("corpus frames are an array")
            .iter()
            .map(|frame| {
                let id = frame["id"]
                    .as_str()
                    .expect("frame id is a string")
                    .to_owned();
                let bytes = frame["bytes"]
                    .as_array()
                    .expect("frame bytes are an array")
                    .iter()
                    .map(|byte| {
                        u8::try_from(byte.as_u64().expect("frame byte is an unsigned integer"))
                            .expect("frame byte fits in u8")
                    })
                    .collect();
                (id, bytes)
            })
            .collect()
    }

    #[test]
    fn frame_round_trip_preserves_the_versioned_handshake() {
        let frame = ClientFrame::Hello {
            hello: ClientHello {
                protocol: PROTOCOL_VERSION,
            },
        };
        let encoded = encode_frame(&frame).expect("encode handshake");
        assert_eq!(decode_frame::<ClientFrame>(&encoded).unwrap(), frame);
    }

    #[test]
    fn creation_and_storage_failures_keep_independent_authority() {
        let error = serde_json::json!({
            "code": "persistence", "message": "owner failure",
            "creation_failure": { "operation_key": "original-start", "disposition": "unknown" },
            "storage_failure": {
                "stage": "start", "sqlite_primary_code": 14, "sqlite_extended_code": 14,
                "system_errno": 28, "transaction_outcome": "not_committed"
            }
        });
        let parsed: ProtocolError = serde_json::from_value(error.clone()).unwrap();
        assert_eq!(
            parsed.creation_failure.as_ref().unwrap().disposition,
            CommandDisposition::Unknown
        );
        assert_eq!(
            parsed.storage_failure.as_ref().unwrap().transaction_outcome,
            super::StorageTransactionOutcome::NotCommitted
        );
        assert_eq!(serde_json::to_value(parsed).unwrap(), error);
        for invalid in [
            serde_json::json!(null),
            serde_json::json!({ "operation_key": "", "disposition": "not_applied" }),
            serde_json::json!({ "operation_key": "start", "disposition": "committed" }),
        ] {
            let mut value = error.clone();
            value["creation_failure"] = invalid;
            assert!(serde_json::from_value::<ProtocolError>(value).is_err());
        }
        for field in [
            "stage",
            "sqlite_primary_code",
            "sqlite_extended_code",
            "system_errno",
            "transaction_outcome",
        ] {
            let mut value = error.clone();
            value["storage_failure"]
                .as_object_mut()
                .unwrap()
                .remove(field);
            assert!(serde_json::from_value::<ProtocolError>(value).is_err());
        }
        for invalid in [0, -1] {
            let mut value = error.clone();
            value["storage_failure"]["system_errno"] = serde_json::json!(invalid);
            assert!(serde_json::from_value::<ProtocolError>(value).is_err());
        }
        let plain = ProtocolError::new(ErrorCode::Persistence, "no observed facts");
        assert_eq!(
            serde_json::to_value(plain).unwrap(),
            serde_json::json!({"code":"persistence", "message":"no observed facts"})
        );
    }

    #[test]
    fn runtime_identity_and_recoverable_operations_have_exact_wire_shapes() {
        let daemon_instance: DaemonInstanceId =
            "018f47f2-9df7-7f5f-8f2d-d3353f114ae9".parse().unwrap();
        let run_id = RunId::new();
        let operation_key = InputOperationKey::new("input-8").unwrap();

        assert_eq!(
            serde_json::to_value(ServerFrame::Hello {
                runtime: sample_runtime_identity(daemon_instance),
            })
            .unwrap(),
            serde_json::json!({
                "type": "hello",
                "runtime": {
                    "daemonInstanceId": daemon_instance.to_string(),
                    "runtimeId": "018f47f2-9df7-7f5f-8f2d-d3353f114aea",
                    "runtimeIdPersistence": "daemon",
                    "buildId": "ctxmuxd/0.1.0",
                    "protocolGeneration": PROTOCOL_VERSION,
                    "platform": "linux",
                    "arch": "x86_64",
                    "capabilities": {
                        "native.start": 1,
                        "native.recoverable_input": 1,
                        "native.recoverable_stop": 1,
                        "native.fork_level_a": 1,
                        "native.execute_materialized_level_b": 1,
                        "tmux.discover": 1,
                        "tmux.import": 1,
                    },
                },
            })
        );
        assert_eq!(
            serde_json::to_value(Request::RecoverableInput {
                operation: RecoverableInput {
                    daemon_instance,
                    operation_key,
                    id: run_id,
                    expected_byte: 4,
                    cursor_policy: InputCursorPolicy::Exact,
                    data: vec![0, 255],
                },
            })
            .unwrap(),
            serde_json::json!({
                "type": "recoverable_input",
                "operation": {
                    "daemon_instance": daemon_instance.to_string(),
                    "operation_key": "input-8",
                    "id": run_id.to_string(),
                    "expected_byte": 4,
                    "cursor_policy": "exact",
                    "data": [0, 255],
                },
            })
        );
        let mut run = sample_run_info();
        run.id = run_id;
        run.applied_input_bytes = Some(6);
        let run_value = serde_json::to_value(&run).unwrap();
        assert_eq!(
            serde_json::to_value(Response::InputApplied {
                run,
                range: AppliedInputRange {
                    start_byte: 4,
                    end_byte: 6,
                },
            })
            .unwrap(),
            serde_json::json!({
                "type": "input_applied",
                "run": run_value,
                "range": {"start_byte": 4, "end_byte": 6},
            })
        );

        assert_eq!(
            serde_json::to_value([
                ErrorCode::InputOperationConflict,
                ErrorCode::InputCursorMismatch,
                ErrorCode::DaemonInstanceMismatch,
            ])
            .unwrap(),
            serde_json::json!([
                "input_operation_conflict",
                "input_cursor_mismatch",
                "daemon_instance_mismatch",
            ])
        );
    }

    #[test]
    fn output_chunks_use_strict_padded_base64_on_the_generation_16_wire() {
        let chunk = OutputChunk {
            start_byte: 7,
            end_byte: 9,
            data: vec![0, 255],
        };
        assert_eq!(
            serde_json::to_value(RunEvent::Output {
                terminal_query_end_bytes: None,
                terminal_reply_projection: None,
                chunk: chunk.clone(),
            })
            .unwrap(),
            serde_json::json!({
                "type": "output",
                "chunk": {"start_byte": 7, "end_byte": 9, "data": "AP8="},
            })
        );
        let encoded = encode_frame(&ServerFrame::Event {
            event: RunEvent::Output {
                terminal_query_end_bytes: None,
                terminal_reply_projection: None,
                chunk: chunk.clone(),
            },
        })
        .unwrap();
        assert_eq!(
            decode_frame::<ServerFrame>(&encoded).unwrap(),
            ServerFrame::Event {
                event: RunEvent::Output {
                    chunk,
                    terminal_query_end_bytes: None,
                    terminal_reply_projection: None,
                },
            }
        );

        for invalid in ["!!!!", "AA", "AA=", "AB==", "A A==", "AA==\n"] {
            let frame = format!(
                r#"{{"type":"event","event":{{"type":"output","chunk":{{"start_byte":0,"end_byte":1,"data":"{invalid}"}}}}}}"#
            );
            assert!(
                decode_frame::<ServerFrame>(frame).is_err(),
                "non-canonical or invalid base64 must fail: {invalid:?}"
            );
        }
    }

    #[test]
    fn recoverable_stop_requests_have_exact_generation_16_wire_shapes() {
        let daemon_instance: DaemonInstanceId =
            "018f47f2-9df7-7f5f-8f2d-d3353f114ae9".parse().unwrap();
        let run_id = RunId::new();
        let operation = RecoverableStop {
            daemon_instance,
            operation_key: StopOperationKey::new("stop-8").unwrap(),
            id: run_id,
        };
        assert_eq!(
            serde_json::to_value(Request::Stop {
                operation: operation.clone(),
            })
            .unwrap(),
            serde_json::json!({
                "type": "stop",
                "operation": {
                    "daemon_instance": daemon_instance.to_string(),
                    "operation_key": "stop-8",
                    "id": run_id.to_string(),
                },
            })
        );
        assert_eq!(
            serde_json::to_value(Request::AttachRecoverableStop {
                operation,
                after_byte: 17,
            })
            .unwrap(),
            serde_json::json!({
                "type": "attach_recoverable_stop",
                "operation": {
                    "daemon_instance": daemon_instance.to_string(),
                    "operation_key": "stop-8",
                    "id": run_id.to_string(),
                },
                "after_byte": 17,
            })
        );
    }

    #[test]
    fn observation_discontinuity_is_cursor_free_on_the_wire() {
        assert_eq!(
            serde_json::to_value(RunEvent::ObservationDiscontinuity).unwrap(),
            serde_json::json!({"type": "observation_discontinuity"})
        );
    }

    #[test]
    fn runtime_capability_versions_use_the_javascript_safe_positive_integer_domain() {
        let daemon_instance = DaemonInstanceId::new();
        let mut runtime = sample_runtime_identity(daemon_instance);
        runtime.capabilities = std::collections::BTreeMap::from([(
            "candidate".to_owned(),
            MAX_RUNTIME_CAPABILITY_VERSION,
        )]);
        let frame = ServerFrame::Hello { runtime };
        let encoded = encode_frame(&frame).expect("encode maximum safe capability version");
        assert_eq!(
            decode_frame::<ServerFrame>(&encoded).expect("decode maximum safe capability version"),
            frame
        );

        let mut integral_runtime = sample_runtime_identity(daemon_instance);
        integral_runtime.capabilities =
            std::collections::BTreeMap::from([("candidate".to_owned(), 1)]);
        let integral_frame = ServerFrame::Hello {
            runtime: integral_runtime,
        };
        let integer_encoded = encode_frame(&integral_frame).expect("encode integer capability");
        for (spelling, expected_version) in [
            ("1", 1),
            ("1.0", 1),
            ("1e0", 1),
            ("10e-1", 1),
            ("9007199254740991", MAX_RUNTIME_CAPABILITY_VERSION),
            ("9007199254740991.0", MAX_RUNTIME_CAPABILITY_VERSION),
            ("90071992547409910e-1", MAX_RUNTIME_CAPABILITY_VERSION),
        ] {
            let encoded =
                integer_encoded.replace("\"candidate\":1", &format!("\"candidate\":{spelling}"));
            let ServerFrame::Hello { runtime } = decode_frame::<ServerFrame>(&encoded)
                .unwrap_or_else(|error| panic!("decode {spelling} capability: {error}"))
            else {
                panic!("capability fixture must remain a Hello frame");
            };
            assert_eq!(
                runtime.capabilities.get("candidate"),
                Some(&expected_version),
                "integer-valued JSON numbers share one cross-language domain: {spelling}"
            );
        }

        for spelling in [
            "-0",
            "0",
            "1.0000000000000001",
            "0.99999999999999999",
            "9007199254740990.5",
            "9007199254740989.5",
            "9007199254740991.1",
            "9007199254740992",
            "9007199254740992.0",
            "9007199254740992e0",
            "1e400",
            "1e-400",
        ] {
            let encoded =
                integer_encoded.replace("\"candidate\":1", &format!("\"candidate\":{spelling}"));
            assert!(
                decode_frame::<ServerFrame>(&encoded).is_err(),
                "fractional source token was rounded into the accepted domain: {spelling}"
            );
        }

        for invalid in [
            serde_json::json!(0),
            serde_json::json!(-1),
            serde_json::json!(1.5),
            serde_json::json!(true),
            serde_json::json!("1"),
            serde_json::Value::Null,
            serde_json::json!([]),
            serde_json::json!({}),
            serde_json::json!(MAX_RUNTIME_CAPABILITY_VERSION + 1),
        ] {
            let mut value = serde_json::to_value(&frame).expect("encode valid Runtime identity");
            value["runtime"]["capabilities"]["candidate"] = invalid.clone();
            assert!(
                serde_json::from_value::<ServerFrame>(value).is_err(),
                "invalid Runtime capability version was accepted: {invalid}"
            );
        }

        let mut invalid_runtime = sample_runtime_identity(daemon_instance);
        invalid_runtime.capabilities = std::collections::BTreeMap::from([(
            "candidate".to_owned(),
            MAX_RUNTIME_CAPABILITY_VERSION + 1,
        )]);
        assert!(
            serde_json::to_value(ServerFrame::Hello {
                runtime: invalid_runtime,
            })
            .is_err(),
            "an out-of-domain capability must not be serialized"
        );
    }

    #[test]
    fn run_capacity_error_has_the_exact_generation_6_wire_name() {
        let frame = ServerFrame::Error {
            error: ProtocolError::new(
                ErrorCode::RunCapacity,
                "retained Run capacity is unavailable",
            ),
        };
        let encoded = encode_frame(&frame).expect("encode run-capacity error");
        assert_eq!(
            decode_frame::<ServerFrame>(&encoded).expect("decode run-capacity error"),
            frame
        );
        assert_eq!(
            serde_json::to_value(&frame).unwrap(),
            serde_json::json!({
                "type": "error",
                "error": {
                    "code": "run_capacity",
                    "message": "retained Run capacity is unavailable"
                }
            })
        );
    }

    #[test]
    fn remove_request_and_removed_response_have_exact_generation_16_wire_shapes() {
        let id = RunId::new();
        let request = Request::Remove { id };
        let request_frame = ClientFrame::Request {
            request: request.clone(),
        };
        assert_eq!(
            decode_frame::<ClientFrame>(&encode_frame(&request_frame).unwrap()).unwrap(),
            request_frame
        );
        assert_eq!(
            serde_json::to_value(&request).unwrap(),
            serde_json::json!({
                "type": "remove",
                "id": id.to_string(),
            })
        );

        let response = Response::Removed { id };
        let response_frame = ServerFrame::Response {
            response: response.clone(),
        };
        assert_eq!(
            decode_frame::<ServerFrame>(&encode_frame(&response_frame).unwrap()).unwrap(),
            response_frame
        );
        assert_eq!(
            serde_json::to_value(&response).unwrap(),
            serde_json::json!({
                "type": "removed",
                "id": id.to_string(),
            })
        );
    }

    #[test]
    fn list_request_pages_by_optional_cursor_and_limit() {
        let cursor = RunId::new();

        // A first page omits both arguments; `#[serde(default)]` keeps the wire
        // minimal so an unpaged caller sends no cursor noise.
        let first = Request::List {
            after: None,
            limit: None,
        };
        assert_eq!(
            serde_json::to_value(&first).unwrap(),
            serde_json::json!({"type": "list", "after": null, "limit": null})
        );
        assert_eq!(
            decode_frame::<Request>(br#"{"type":"list"}"#).unwrap(),
            first,
            "omitted cursor and limit default to a first, maximum page"
        );

        // A continuation carries the previous page's exclusive cursor and an
        // explicit page size.
        let next = Request::List {
            after: Some(cursor),
            limit: Some(50),
        };
        assert_eq!(
            serde_json::to_value(&next).unwrap(),
            serde_json::json!({
                "type": "list",
                "after": cursor.to_string(),
                "limit": 50,
            })
        );
        let frame = ClientFrame::Request {
            request: next.clone(),
        };
        assert_eq!(
            decode_frame::<ClientFrame>(&encode_frame(&frame).unwrap()).unwrap(),
            frame
        );
    }

    #[test]
    fn runs_response_carries_thin_summaries_and_a_continuation_cursor() {
        let info = sample_run_info();
        let id = info.id;
        let summary = RunSummary::from(&info);

        // The summary is the enumeration-safe projection: it keeps identity,
        // liveness, and counters but drops the unbounded RunSpec and backend
        // identity payload that made an unpaged RunInfo fleet overflow a frame.
        assert_eq!(summary.id, id);
        assert_eq!(summary.backend, RunBackendKind::Native);
        assert_eq!(summary.pid, info.pid);
        assert_eq!(summary.latest_output_bytes, info.latest_output_bytes);
        // A RunInfo carries no retained count, so the projection floors it at
        // zero rather than reusing the lifetime total. Pinned so a later "fix"
        // that copies latest_output_bytes across cannot land quietly: that
        // would make any trimmed Run report memory it is not holding.
        assert_eq!(summary.retained_output_bytes, 0);
        assert_eq!(summary.attachments, info.attachments);

        let response = Response::Runs {
            runs: vec![summary.clone()],
            next_cursor: Some(id),
        };
        let response_frame = ServerFrame::Response {
            response: response.clone(),
        };
        assert_eq!(
            decode_frame::<ServerFrame>(&encode_frame(&response_frame).unwrap()).unwrap(),
            response_frame
        );
        assert_eq!(
            serde_json::to_value(&response).unwrap(),
            serde_json::json!({
                "type": "runs",
                "runs": [{
                    "id": id.to_string(),
                    "backend": "native",
                    "pid": info.pid,
                    "state": {"type": "running"},
                    "latest_output_bytes": 0,
                    "retained_output_bytes": 0,
                    "attachments": 1,
                }],
                "next_cursor": id.to_string(),
            })
        );

        // The final page signals the end of the fleet with a null cursor.
        let last = Response::Runs {
            runs: Vec::new(),
            next_cursor: None,
        };
        assert_eq!(
            serde_json::to_value(&last).unwrap(),
            serde_json::json!({"type": "runs", "runs": [], "next_cursor": null})
        );
    }

    #[test]
    fn tmux_backend_projects_to_a_kind_without_its_identity_payload() {
        let backend = RunBackend::Tmux {
            socket_path: "/tmp/tmux-1000/default".to_owned(),
            server_pid: 7,
            server_started_at: 9,
            session_id: "$1".to_owned(),
            window_id: "@2".to_owned(),
            pane_id: "%3".to_owned(),
            tmux_version: "3.4".to_owned(),
        };
        assert_eq!(RunBackendKind::from(&backend), RunBackendKind::Tmux);
        // The kind serializes to the same discriminant tags the full backend
        // uses, so a summary reader and a status reader agree on the name.
        assert_eq!(
            serde_json::to_value(RunBackendKind::Native).unwrap(),
            serde_json::json!("native")
        );
        assert_eq!(
            serde_json::to_value(RunBackendKind::Tmux).unwrap(),
            serde_json::json!("tmux")
        );
    }

    #[test]
    fn run_ids_order_matches_their_canonical_string_order() {
        // List paging keys on RunId ordering and documents that it equals the
        // caller-visible canonical-string order. Verify the equivalence over a
        // batch so a future derive change that broke it would fail here.
        let mut ids: Vec<RunId> = (0..256).map(|_| RunId::new()).collect();
        ids.sort();
        for pair in ids.windows(2) {
            assert!(
                pair[0].to_string() <= pair[1].to_string(),
                "RunId Ord disagreed with canonical string order: {} then {}",
                pair[0],
                pair[1],
            );
        }
    }

    #[test]
    fn response_too_large_error_has_a_stable_wire_name() {
        // The fail-closed replacement for the silent connection drop must have a
        // stable machine-readable code a client can branch on.
        assert_eq!(
            serde_json::to_value(ErrorCode::ResponseTooLarge).unwrap(),
            serde_json::json!("response_too_large")
        );
        let frame = ServerFrame::Error {
            error: ProtocolError::new(
                ErrorCode::ResponseTooLarge,
                "response exceeds the protocol frame maximum",
            ),
        };
        assert_eq!(
            decode_frame::<ServerFrame>(&encode_frame(&frame).unwrap()).unwrap(),
            frame
        );
    }

    #[test]
    fn list_page_ceiling_stays_within_the_frame_budget() {
        // The safety argument for paging: a full page of thin summaries encodes
        // far below MAX_FRAME_BYTES. Build the largest wire-plausible summary —
        // a signal-exited tmux Run with saturated counters — repeat it to the
        // page ceiling, and assert the encoded Runs frame clears the cap with
        // room to spare. This pins the per-row shape, not just the count.
        let heavy = RunSummary {
            id: RunId::new(),
            backend: RunBackendKind::Tmux,
            pid: Some(u32::MAX),
            state: RunState::Exited {
                code: u32::MAX,
                signal: Some("SIGTERM".to_owned()),
            },
            latest_output_bytes: u64::MAX,
            retained_output_bytes: u64::MAX,
            attachments: usize::MAX,
        };
        let runs = vec![heavy; LIST_MAX_PAGE_RUNS];
        let frame = encode_frame(&ServerFrame::Response {
            response: Response::Runs {
                runs,
                next_cursor: Some(RunId::new()),
            },
        })
        .expect("a full page of thin summaries must always frame");
        assert!(
            frame.len() < MAX_FRAME_BYTES / 2,
            "a full summary page must clear the frame cap with wide headroom, was {} bytes",
            frame.len()
        );
    }

    #[test]
    fn run_ids_round_trip_through_the_wire_format() {
        let id = RunId::new();
        let encoded = encode_frame(&id).expect("encode Run id");
        assert_eq!(decode_frame::<RunId>(&encoded).unwrap(), id);
    }

    #[test]
    fn creation_operation_keys_are_bounded_by_exact_utf8_bytes() {
        let exact = "x".repeat(MAX_CREATE_OPERATION_KEY_BYTES);
        let key = CreateOperationKey::new(exact.clone()).expect("accept exact key ceiling");
        assert_eq!(key.as_str(), exact);
        assert_eq!(
            decode_frame::<CreateOperationKey>(&encode_frame(&key).unwrap()).unwrap(),
            key
        );

        assert!(CreateOperationKey::new("").is_err());
        assert!(CreateOperationKey::new("x".repeat(MAX_CREATE_OPERATION_KEY_BYTES + 1)).is_err());
        assert!(CreateOperationKey::new("界".repeat(MAX_CREATE_OPERATION_KEY_BYTES / 3)).is_ok());
        assert!(
            CreateOperationKey::new("界".repeat(MAX_CREATE_OPERATION_KEY_BYTES / 3 + 1)).is_err()
        );
    }

    #[test]
    fn input_operation_keys_are_bounded_by_exact_utf8_bytes() {
        let exact = "x".repeat(MAX_INPUT_OPERATION_KEY_BYTES);
        let key = InputOperationKey::new(exact.clone()).expect("accept exact key ceiling");
        assert_eq!(key.as_str(), exact);
        assert_eq!(
            decode_frame::<InputOperationKey>(&encode_frame(&key).unwrap()).unwrap(),
            key
        );

        assert!(InputOperationKey::new("").is_err());
        assert!(InputOperationKey::new("x".repeat(MAX_INPUT_OPERATION_KEY_BYTES + 1)).is_err());
        assert!(InputOperationKey::new("界".repeat(MAX_INPUT_OPERATION_KEY_BYTES / 3)).is_ok());
        assert!(
            InputOperationKey::new("界".repeat(MAX_INPUT_OPERATION_KEY_BYTES / 3 + 1)).is_err()
        );
    }

    #[test]
    fn recoverable_stop_operation_keys_are_bounded_by_exact_utf8_bytes() {
        let exact = "x".repeat(MAX_STOP_OPERATION_KEY_BYTES);
        let key = StopOperationKey::new(exact.clone()).expect("accept exact key ceiling");
        assert_eq!(key.as_str(), exact);
        assert_eq!(
            decode_frame::<StopOperationKey>(&encode_frame(&key).unwrap()).unwrap(),
            key
        );

        assert!(StopOperationKey::new("").is_err());
        assert!(StopOperationKey::new("x".repeat(MAX_STOP_OPERATION_KEY_BYTES + 1)).is_err());
        assert!(StopOperationKey::new("界".repeat(MAX_STOP_OPERATION_KEY_BYTES / 3)).is_ok());
        assert!(StopOperationKey::new("界".repeat(MAX_STOP_OPERATION_KEY_BYTES / 3 + 1)).is_err());
    }

    #[test]
    fn attachment_command_ids_enforce_the_u32_nonzero_boundary() {
        let last = AttachmentCommandId::new(u32::MAX).expect("accept maximum command id");
        assert!(AttachmentCommandId::new(1).is_ok());
        assert_eq!(u32::from(last), u32::MAX);
        assert!(AttachmentCommandId::new(0).is_err());
        assert!(decode_frame::<AttachmentCommandId>("0").is_err());
        assert!(decode_frame::<AttachmentCommandId>("4294967296").is_err());
        assert_eq!(
            decode_frame::<AttachmentCommandId>(&encode_frame(&last).unwrap()).unwrap(),
            last
        );
        assert!(decode_frame::<ClientFrame>(r#"{"type":"stop","command_id":0}"#).is_err());
    }

    #[test]
    fn attachment_control_commands_have_exact_correlated_wire_shapes() {
        let first = AttachmentCommandId::new(1).unwrap();
        let later = AttachmentCommandId::new(8).unwrap();
        let daemon_instance = DaemonInstanceId::new();
        let run_id = RunId::new();
        assert_eq!(
            serde_json::to_value(ClientFrame::Input {
                command_id: first,
                data: vec![0, 255],
            })
            .unwrap(),
            serde_json::json!({"type": "input", "command_id": 1, "data": [0, 255]})
        );
        assert_eq!(
            serde_json::to_value(ClientFrame::Resize {
                command_id: later,
                size: TerminalSize { cols: 90, rows: 30 },
            })
            .unwrap(),
            serde_json::json!({
                "type": "resize",
                "command_id": 8,
                "size": {"cols": 90, "rows": 30}
            })
        );
        assert_eq!(
            serde_json::to_value(ClientFrame::Signal {
                command_id: later,
                signal: RunSignal::Interrupt,
            })
            .unwrap(),
            serde_json::json!({
                "type": "signal",
                "command_id": 8,
                "signal": "interrupt"
            })
        );
        assert_eq!(
            serde_json::to_value(ControlReceipt::Signal {
                signal: RunSignal::Interrupt,
            })
            .unwrap(),
            serde_json::json!({"type": "signal", "signal": "interrupt"})
        );
        assert_eq!(
            serde_json::to_value(ClientFrame::Stop {
                command_id: later,
                operation: RecoverableStop {
                    daemon_instance,
                    operation_key: StopOperationKey::new("stop-attachment-8").unwrap(),
                    id: run_id,
                },
            })
            .unwrap(),
            serde_json::json!({
                "type": "stop",
                "command_id": 8,
                "operation": {
                    "daemon_instance": daemon_instance.to_string(),
                    "operation_key": "stop-attachment-8",
                    "id": run_id.to_string(),
                },
            })
        );
        assert_eq!(
            serde_json::to_value(ControlReceipt::Stop {
                disposition: StopDisposition::Forced,
            })
            .unwrap(),
            serde_json::json!({"type": "stop", "disposition": "forced"})
        );
    }

    #[test]
    fn attachment_control_results_round_trip_separately_from_run_events() {
        let command_id = AttachmentCommandId::new(7).unwrap();
        let accepted = ServerFrame::CommandResult {
            command_id,
            outcome: ControlOutcome::Accepted {
                receipt: ControlReceipt::Resize {
                    applied_size: TerminalSize {
                        cols: 132,
                        rows: 43,
                    },
                },
            },
        };
        assert_eq!(
            decode_frame::<ServerFrame>(&encode_frame(&accepted).unwrap()).unwrap(),
            accepted
        );
        assert_eq!(
            serde_json::to_value(&accepted).unwrap(),
            serde_json::json!({
                "type": "command_result",
                "command_id": 7,
                "outcome": {
                    "type": "accepted",
                    "receipt": {
                        "type": "resize",
                        "applied_size": {"cols": 132, "rows": 43}
                    }
                }
            })
        );

        let rejected = ServerFrame::CommandResult {
            command_id,
            outcome: ControlOutcome::Rejected {
                failure: ControlFailure {
                    error: ProtocolError::new(
                        ErrorCode::ControlBackpressure,
                        "input capacity is full",
                    ),
                    disposition: CommandDisposition::NotApplied,
                    confirmed_input_bytes: Some(0),
                },
            },
        };
        assert_eq!(
            decode_frame::<ServerFrame>(&encode_frame(&rejected).unwrap()).unwrap(),
            rejected
        );
        assert_eq!(
            serde_json::to_value(&rejected).unwrap(),
            serde_json::json!({
                "type": "command_result",
                "command_id": 7,
                "outcome": {
                    "type": "rejected",
                    "failure": {
                        "error": {
                            "code": "control_backpressure",
                            "message": "input capacity is full"
                        },
                        "disposition": "not_applied",
                        "confirmed_input_bytes": 0
                    }
                }
            })
        );
    }

    #[test]
    fn short_lived_control_responses_share_the_receipt_and_failure_contract() {
        let accepted = Response::ControlAccepted {
            run: sample_run_info(),
            receipt: ControlReceipt::Input {
                range: AppliedInputRange {
                    start_byte: 0,
                    end_byte: 3,
                },
            },
        };
        assert_eq!(
            decode_frame::<Response>(&encode_frame(&accepted).unwrap()).unwrap(),
            accepted
        );
        let accepted_value = serde_json::to_value(&accepted).unwrap();
        assert_eq!(accepted_value["type"], "control_accepted");
        assert_eq!(
            accepted_value["receipt"],
            serde_json::json!({"type": "input", "range": { "start_byte": 0, "end_byte": 3 }})
        );

        let rejected = Response::ControlRejected {
            failure: ControlFailure {
                error: ProtocolError::new(ErrorCode::Io, "PTY write outcome is unknown"),
                disposition: CommandDisposition::Unknown,
                confirmed_input_bytes: None,
            },
        };
        assert_eq!(
            decode_frame::<Response>(&encode_frame(&rejected).unwrap()).unwrap(),
            rejected
        );
        assert_eq!(
            serde_json::to_value(&rejected).unwrap(),
            serde_json::json!({
                "type": "control_rejected",
                "failure": {
                    "error": {
                        "code": "io",
                        "message": "PTY write outcome is unknown"
                    },
                    "disposition": "unknown",
                    "confirmed_input_bytes": null
                }
            })
        );
    }

    #[test]
    fn malformed_json_is_an_explicit_decode_error() {
        assert!(matches!(
            decode_frame::<ClientFrame>("{"),
            Err(FrameError::Decode(_))
        ));
    }

    #[test]
    fn frame_byte_limit_accepts_exactly_the_ceiling_and_rejects_one_byte_more() {
        // LP-02: both helpers use the same byte-exact inclusive ceiling.
        let exact_value = "x".repeat(MAX_FRAME_BYTES - 2);
        let exact_frame = encode_frame(&exact_value).expect("encode exact-limit JSON string");
        assert_eq!(exact_frame.len(), MAX_FRAME_BYTES);
        assert_eq!(
            decode_frame::<String>(&exact_frame).expect("decode exact-limit JSON string"),
            exact_value
        );

        let oversized_value = "x".repeat(MAX_FRAME_BYTES - 1);
        assert!(matches!(
            encode_frame(&oversized_value),
            Err(FrameError::TooLarge {
                actual,
                maximum: MAX_FRAME_BYTES,
            }) if actual == MAX_FRAME_BYTES + 1
        ));
        let oversized_frame = format!("\"{oversized_value}\"");
        assert!(matches!(
            decode_frame::<String>(&oversized_frame),
            Err(FrameError::TooLarge {
                actual,
                maximum: MAX_FRAME_BYTES,
            }) if actual == MAX_FRAME_BYTES + 1
        ));
    }

    #[test]
    fn duplicate_json_names_are_rejected_instead_of_using_last_value() {
        // LP-03: the protocol owner rejects one shared raw-byte corpus before
        // typed decoding, including map and unknown nested object members.
        for (id, bytes) in malformed_protocol_frames() {
            let error = decode_frame::<ClientFrame>(&bytes)
                .expect_err("shared malformed frame must fail before typed decoding");
            assert!(
                matches!(error, FrameError::Decode(_)),
                "shared malformed frame {id} was accepted"
            );
        }
    }

    #[test]
    fn duplicate_guard_accepts_every_valid_json_value_shape() {
        // The duplicate-name guard walks the untyped value before serde performs
        // typed decoding, so every JSON scalar and container shape is part of
        // the protocol codec contract rather than an unreachable visitor arm.
        let value = br#"{
            "bool": true,
            "negative": -1,
            "positive": 1,
            "float": 1.5,
            "string": "value",
            "null": null,
            "array": [false, -2, 2, 2.5, "nested", null],
            "object": {"member": "value"}
        }"#;

        let decoded = decode_frame::<serde_json::Value>(value).expect("decode every JSON shape");
        assert_eq!(decoded["negative"], -1);
        assert_eq!(decoded["array"][4], "nested");
        let run_id = RunId::default();
        assert_eq!(run_id.to_string().parse::<RunId>(), Ok(run_id));
        assert!("not-a-run-id".parse::<RunId>().is_err());
    }
}
