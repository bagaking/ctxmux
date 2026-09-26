//! Rust client for the versioned ctxmux local protocol.

#[cfg(not(unix))]
compile_error!("the first ctxmux native transport currently requires Unix sockets");

mod attachment;
mod input_channel;
mod terminal_seed;

pub use attachment::{Attachment, AttachmentEventLimits};
pub use input_channel::InputChannel;
pub use terminal_seed::{TerminalSeedLimits, TerminalSeedResourceError};

use std::{
    collections::BTreeMap,
    io,
    path::{Path, PathBuf},
};

use ctxmux_protocol::{
    AppliedInputRange, AttachedSnapshot, AttachmentCommandId, ClientFrame, ClientHello,
    CommandDisposition, ControlFailure, ControlReceipt, CreateOperationKey, DaemonInstanceId,
    ForkFidelity, ForkPlan, FrameError, InputReceiptKey, InputReceiptObservation, MAX_FRAME_BYTES,
    NATIVE_TERMINAL_REPLY_VERSION, OutputChunk, OutputPage, OutputReplay, PROTOCOL_VERSION,
    ProtocolError, RUNTIME_CAPABILITY_NATIVE_RECOVERABLE_STOP,
    RUNTIME_CAPABILITY_NATIVE_TERMINAL_READ_POSITION, RUNTIME_CAPABILITY_NATIVE_TERMINAL_REPLIES,
    RecoverableInput, RecoverableStop, Request, Response, RunEvent, RunId, RunInfo, RunSignal,
    RunSpec, RunSummary, RuntimeCapabilityVersionError, RuntimeIdentity, ServerFrame,
    StopDisposition, StopOperationKey, TerminalReadPosition, TerminalSize, TmuxPaneInfo,
    decode_frame, encode_frame, validate_runtime_capability_version,
};
use futures_util::{SinkExt, StreamExt};
use thiserror::Error;
use tokio::net::UnixStream;
use tokio_util::codec::{Framed, LinesCodec, LinesCodecError};

type Wire = Framed<UnixStream, LinesCodec>;

/// Exact Runtime capability versions required before business dispatch.
pub type RuntimeCapabilityRequirements = BTreeMap<String, u64>;

/// One page of retained Run summaries returned by [`Client::list_page`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunPage {
    /// Thin Run rows for this page, ordered by ascending [`RunId`].
    pub runs: Vec<RunSummary>,
    /// Cursor to continue from: `Some(id)` when more Runs may follow, `None` at
    /// the end of the fleet.
    pub next_cursor: Option<RunId>,
}

/// Failure observed at the public Rust client boundary.
#[derive(Debug, Error)]
pub enum ClientError {
    /// The daemon socket could not be reached.
    #[error("failed to connect to ctxmux daemon at {path}: {source}")]
    Connect {
        /// Requested socket path.
        path: PathBuf,
        /// Platform I/O failure.
        #[source]
        source: io::Error,
    },
    /// The socket closed before the expected frame arrived.
    #[error("ctxmux daemon closed the connection")]
    Closed,
    /// This observer's local wait expired; it says nothing about Run health.
    #[error("foreground observation exceeded this client's local read wait")]
    ForegroundObservationDeadline,
    /// The JSON-lines transport failed.
    #[error("ctxmux transport failed: {0}")]
    Transport(#[from] LinesCodecError),
    /// A frame could not be encoded or decoded.
    #[error(transparent)]
    Frame(#[from] FrameError),
    /// The daemon explicitly rejected the operation.
    #[error("ctxmux request failed ({code:?}): {message}")]
    Protocol {
        /// Stable machine-readable category.
        code: ctxmux_protocol::ErrorCode,
        /// Human-readable detail.
        message: String,
        /// Original Start/Fork application boundary; never inferred from text.
        creation_failure: Option<ctxmux_protocol::CreationFailure>,
        /// Structured storage facts captured at the failing owner.
        storage_failure: Option<ctxmux_protocol::StorageFailure>,
    },
    /// A configured client-local capability requirement is outside the public
    /// JavaScript-safe positive-integer domain.
    #[error(
        "invalid required Runtime capability version {required_version} for {capability:?}: {source}"
    )]
    InvalidCapabilityRequirement {
        /// Exact capability key supplied by the caller.
        capability: String,
        /// Rejected required version.
        required_version: u64,
        /// Why the version is not representable in the public contract.
        #[source]
        source: RuntimeCapabilityVersionError,
    },
    /// The reachable Runtime does not advertise the exact required capability
    /// version.
    #[error(
        "unsupported Runtime capability {capability:?}: required {required_version}, advertised {advertised_version:?}"
    )]
    UnsupportedCapability {
        /// Exact required capability key.
        capability: String,
        /// Minimum version required by the caller.
        required_version: u64,
        /// Highest advertised version, or `None` when the key is absent.
        advertised_version: Option<u64>,
    },
    /// The Runtime reached by this dispatch connection is not the exact
    /// Runtime identity retained by the caller.
    #[error("reachable Runtime identity does not match the caller's expected identity")]
    RuntimeIdentityMismatch {
        /// Exact identity required before business dispatch.
        expected: Box<RuntimeIdentity>,
        /// Identity returned by Hello on the rejected connection.
        actual: Box<RuntimeIdentity>,
    },
    /// A correlated control request was rejected with a known application
    /// boundary.
    #[error("ctxmux control request was rejected: {failure:?}")]
    ControlRejected {
        /// Typed daemon failure, including whether the command may have been
        /// applied.
        failure: ControlFailure,
    },
    /// A short-lived control request was sent but its unique correlated result
    /// was not proven.
    #[error("ctxmux short-lived control request has unknown disposition: {source}")]
    ControlRequestUnknown {
        /// Transport or contract failure that prevented a unique result.
        #[source]
        source: Box<ClientError>,
    },
    /// A local control preflight failed before the command reached transport.
    #[error("ctxmux control command was not applied: {source}")]
    ControlNotApplied {
        /// Local connection or encoding failure observed before send.
        #[source]
        source: Box<ClientError>,
    },
    /// The client could not admit another attachment command without
    /// violating its local hard bounds.
    #[error("ctxmux attachment command backpressure: {limit}")]
    AttachmentBackpressure {
        /// Bound that rejected the command before an ID was allocated.
        limit: &'static str,
    },
    /// The attachment no longer accepts new commands.
    #[error("ctxmux attachment does not accept new commands: {reason}")]
    AttachmentUnavailable {
        /// Stable local reason for fencing new commands.
        reason: AttachmentUnavailableReason,
    },
    /// An attachment command lost its unique result and may have crossed its
    /// owner boundary.
    #[error("ctxmux attachment command {command_id:?} has unknown disposition: {reason}")]
    AttachmentCommandUnknown {
        /// Connection-local command correlation identity.
        command_id: AttachmentCommandId,
        /// Why the client cannot prove the command result.
        reason: AttachmentUnknownReason,
    },
    /// Invalid event-owner resource policy, rejected before attachment.
    #[error("attachment event limits cannot fund inbox state or host byte arithmetic")]
    InvalidAttachmentEventLimits,
    /// This view lost non-output observations under its resource policy.
    /// Sent command results retain their independent transport owner.
    #[error(
        "attachment observation memory pressure (payload {payload_bytes}, envelope {envelope_bytes} bytes); reattach for a new observation boundary"
    )]
    AttachmentObservationUnavailable {
        /// Configured retained payload window.
        payload_bytes: usize,
        /// Configured envelope allocation window.
        envelope_bytes: usize,
    },
    /// A valid terminal seed could not be retained under local resource policy
    /// or host allocation capacity. This does not blame the serving daemon.
    #[error(transparent)]
    TerminalSeedResource(#[from] TerminalSeedResourceError),
    /// More than one caller tried to await the same attachment event stream.
    #[error("only one Attachment::next_event call may be active at a time")]
    ConcurrentEventRead,
    /// The daemon violated a control receipt or attachment delivery invariant.
    #[error("ctxmux protocol contract violated: {0}")]
    ProtocolContractViolation(&'static str),
    /// The daemon returned a valid frame in the wrong protocol state.
    #[error("unexpected ctxmux frame: {0}")]
    UnexpectedFrame(&'static str),
}

impl ClientError {
    /// Return the known application disposition for a failed control command.
    ///
    /// `None` means the error is not itself a correlated control outcome.
    #[must_use]
    pub const fn control_disposition(&self) -> Option<CommandDisposition> {
        match self {
            Self::ControlRejected { failure } => Some(failure.disposition),
            Self::ControlRequestUnknown { .. } | Self::AttachmentCommandUnknown { .. } => {
                Some(CommandDisposition::Unknown)
            }
            Self::ControlNotApplied { .. }
            | Self::AttachmentBackpressure { .. }
            | Self::AttachmentUnavailable { .. }
            | Self::UnsupportedCapability { .. }
            | Self::RuntimeIdentityMismatch { .. } => Some(CommandDisposition::NotApplied),
            Self::Connect { .. }
            | Self::Closed
            | Self::ForegroundObservationDeadline
            | Self::Transport(_)
            | Self::Frame(_)
            | Self::Protocol { .. }
            | Self::InvalidCapabilityRequirement { .. }
            | Self::ConcurrentEventRead
            | Self::InvalidAttachmentEventLimits
            | Self::AttachmentObservationUnavailable { .. }
            | Self::TerminalSeedResource(_)
            | Self::ProtocolContractViolation(_)
            | Self::UnexpectedFrame(_) => None,
        }
    }
}

/// Why an Attachment no longer admits commands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum AttachmentUnavailableReason {
    /// The view lost observation or reached its final event. Issued results still drain.
    #[error("observation is unavailable; detach and reattach for a new boundary")]
    ObservationUnavailable,
    /// A clean detach has started.
    #[error("clean detach is in progress")]
    Detaching,
    /// The connection has terminated or was closed locally.
    #[error("the attachment is closed")]
    Closed,
    /// The connection-local u32 command-id space was consumed.
    #[error("the attachment command-id space is exhausted")]
    CommandIdsExhausted,
}

/// Why a sent or ambiguously sent attachment command has no unique result.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum AttachmentUnknownReason {
    /// The transport ended before the unique result arrived.
    #[error("the attachment transport terminated")]
    TransportTerminated,
    /// A daemon frame violated correlation or receipt invariants.
    #[error("the daemon violated the attachment protocol")]
    ProtocolViolation,
    /// The caller abruptly closed the attachment.
    #[error("the attachment was closed locally")]
    ClosedLocally,
}

/// Typed receipt for one complete PTY input write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InputReceipt {
    /// Original interval at the daemon-owned PTY write boundary.
    pub range: AppliedInputRange,
}

/// Typed receipt for one applied PTY resize.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResizeReceipt {
    /// Size read back from the owning PTY.
    pub applied_size: TerminalSize,
}

/// Typed receipt that one portable signal reached the native lifecycle owner.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SignalReceipt {
    /// Exact signal delivered by the daemon.
    pub signal: RunSignal,
}

/// Typed receipt that the complete native Run session reached quiescence.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StopReceipt {
    /// Whether the graceful phase was sufficient or force was required.
    pub disposition: StopDisposition,
}

/// One accepted short-lived control request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ControlAccepted<R> {
    /// Current Run metadata returned with the owner receipt.
    pub run: RunInfo,
    /// Operation-specific owner-boundary receipt.
    pub receipt: R,
}

/// One accepted command on a persistent attachment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttachmentControlAccepted<R> {
    /// Connection-local command correlation identity.
    pub command_id: AttachmentCommandId,
    /// Operation-specific owner-boundary receipt.
    pub receipt: R,
}

/// One explicit recoverable Stop followed by an attachment to its exact Run.
pub struct RecoverableStopAttachment {
    /// Live event stream established after the Stop result was resolved.
    pub attachment: Attachment,
    /// Snapshot joined without a gap before the live event stream.
    pub snapshot: AttachedSnapshot,
    /// Exact retained Stop result returned by the daemon owner.
    pub stop: ControlAccepted<StopReceipt>,
}

impl From<ProtocolError> for ClientError {
    fn from(error: ProtocolError) -> Self {
        Self::Protocol {
            code: error.code,
            message: error.message,
            creation_failure: error.creation_failure,
            storage_failure: error.storage_failure,
        }
    }
}

/// Stateless connector to one local ctxmux daemon.
#[derive(Debug, Clone)]
pub struct Client {
    socket_path: PathBuf,
    attachment_event_limits: AttachmentEventLimits,
    terminal_seed_limits: TerminalSeedLimits,
    required_capabilities: RuntimeCapabilityRequirements,
    expected_runtime_identity: Option<RuntimeIdentity>,
    foreground_observation_timeout: std::time::Duration,
}

/// One bounded, on-demand terminal read.
///
/// The snapshot contains the ordered replay visible at the requested position.
/// `next_position` is present only when the replay was continuous. A truncated
/// snapshot keeps its explicit `replay.truncated` fact and does not manufacture
/// a cursor past the missing bytes.
#[derive(Debug)]
pub struct TerminalReadResult {
    pub snapshot: AttachedSnapshot,
    pub next_position: Option<TerminalReadPosition>,
}

impl Client {
    /// Target one explicit daemon socket.
    #[must_use]
    pub fn new(socket_path: impl Into<PathBuf>) -> Self {
        Self {
            socket_path: socket_path.into(),
            attachment_event_limits: AttachmentEventLimits::default(),
            terminal_seed_limits: TerminalSeedLimits::default(),
            required_capabilities: BTreeMap::new(),
            expected_runtime_identity: None,
            foreground_observation_timeout: std::time::Duration::from_secs(30),
        }
    }

    /// Require one exact Runtime identity before every business Request or
    /// Attach frame.
    ///
    /// The comparison occurs against Hello on the same connection that would
    /// carry the business frame, closing the endpoint-replacement race of a
    /// separate [`Self::runtime_info`] preflight. Raw [`Self::ping`] and
    /// [`Self::runtime_info`] remain available for diagnostics.
    #[must_use]
    pub fn with_expected_runtime_identity(mut self, expected: RuntimeIdentity) -> Self {
        self.expected_runtime_identity = Some(expected);
        self
    }

    /// Set the local read wait for this disposable observation connection.
    /// Expiry never cancels an attachment, a Run or an issued OS worker.
    ///
    /// # Errors
    /// Rejects zero or unrepresentable host deadlines.
    pub fn with_foreground_observation_timeout(
        mut self,
        timeout: std::time::Duration,
    ) -> Result<Self, ClientError> {
        if timeout.is_zero() || std::time::Instant::now().checked_add(timeout).is_none() {
            return Err(ClientError::UnexpectedFrame(
                "invalid foreground observation deadline",
            ));
        }
        self.foreground_observation_timeout = timeout;
        Ok(self)
    }

    /// Require exact Runtime capability versions before every business
    /// Request or Attach frame.
    ///
    /// Requirements are client-local compatibility preconditions. They are
    /// not sent on the wire, and raw [`Self::ping`] and [`Self::runtime_info`]
    /// remain available for diagnosing an incompatible live Runtime.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::InvalidCapabilityRequirement`] when a required
    /// version is zero or cannot be represented exactly by public JavaScript
    /// clients.
    pub fn with_required_capabilities(
        mut self,
        requirements: RuntimeCapabilityRequirements,
    ) -> Result<Self, ClientError> {
        validate_required_capabilities(&requirements)?;
        self.required_capabilities = requirements;
        Ok(self)
    }

    /// Configure independent payload and envelope windows of each live view.
    /// A slow view reports pressure without cancelling sent command results.
    ///
    /// # Errors
    /// Rejects unrepresentable windows or insufficient inbox-state funding.
    pub fn with_attachment_event_limits(
        mut self,
        limits: AttachmentEventLimits,
    ) -> Result<Self, ClientError> {
        limits.validate()?;
        self.attachment_event_limits = limits;
        Ok(self)
    }

    /// Configure this client's per-seed assembly buffer policy, independently
    /// of live attachment events. A refused Terminal view remains an explicit
    /// local error; the client never silently opens a Raw view instead.
    ///
    /// This protects in-flight seed assembly only. Snapshots become caller-owned
    /// on return; concurrent attachments and caller clones are not a total heap
    /// or aggregate budget. Host allocation remains fallible.
    #[must_use]
    pub fn with_terminal_seed_limits(mut self, limits: TerminalSeedLimits) -> Self {
        self.terminal_seed_limits = limits;
        self
    }

    /// Socket path used by this connector.
    #[must_use]
    pub fn socket_path(&self) -> &Path {
        &self.socket_path
    }

    /// Verify that the daemon is reachable and protocol-compatible.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] when the socket cannot be reached or the
    /// handshake is incompatible.
    pub async fn ping(&self) -> Result<(), ClientError> {
        self.connect().await.map(|_| ())
    }

    /// Return the Provider-neutral identity of the reachable Runtime.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] when the handshake cannot complete or reports
    /// an incompatible protocol generation.
    pub async fn runtime_info(&self) -> Result<RuntimeIdentity, ClientError> {
        self.connect().await.map(|(_, runtime)| runtime)
    }

    /// Observe the daemon-owned diagnostic sink without inferring Run health.
    ///
    /// # Errors
    /// Returns a transport or framing error when the real observation is unavailable.
    pub async fn diagnostics(&self) -> Result<ctxmux_protocol::DiagnosticsSnapshot, ClientError> {
        match self.request(Request::Diagnostics {}).await? {
            Response::Diagnostics { diagnostics } => Ok(diagnostics),
            _ => Err(ClientError::UnexpectedFrame(
                "expected Diagnostics response",
            )),
        }
    }

    /// Observe bounded storage facts from the same dispatch connection's owner.
    ///
    /// # Errors
    /// Returns an explicit unsupported-capability error before dispatch when
    /// the Runtime lacks storage observations, or a transport/protocol error.
    pub async fn observe_storage(
        &self,
        id: RunId,
    ) -> Result<(RuntimeIdentity, ctxmux_protocol::RunStorageObservation), ClientError> {
        let (mut wire, runtime) = self.connect_for_dispatch().await?;
        let capability = ctxmux_protocol::RUNTIME_CAPABILITY_STORAGE_OBSERVATION;
        require_capability(&runtime, capability, 1)?;
        send(
            &mut wire,
            &ClientFrame::Request {
                request: Request::ObserveStorage { id },
            },
        )
        .await?;
        match receive(&mut wire).await? {
            ServerFrame::Response {
                response: Response::StorageObservation { observation },
            } if observation.run_id == id => Ok((runtime, observation)),
            ServerFrame::Error { error } => Err(error.into()),
            _ => Err(ClientError::UnexpectedFrame(
                "expected exact Run storage observation",
            )),
        }
    }

    /// Read the original recoverable Input receipt without sending any input.
    ///
    /// # Errors
    /// Returns capability, incarnation, exact-operation, transport or protocol errors.
    pub async fn observe_input_receipt(
        &self,
        key: InputReceiptKey,
    ) -> Result<InputReceiptObservation, ClientError> {
        let (mut wire, runtime) = self.connect_for_dispatch().await?;
        require_capability(
            &runtime,
            ctxmux_protocol::RUNTIME_CAPABILITY_NATIVE_INPUT_RECEIPT,
            1,
        )?;
        send(
            &mut wire,
            &ClientFrame::Request {
                request: Request::ObserveInputReceipt { key: key.clone() },
            },
        )
        .await?;
        match receive(&mut wire).await? {
            ServerFrame::Response {
                response:
                    Response::InputReceipt {
                        key: echoed,
                        outcome,
                    },
            } if runtime.daemon_instance_id == key.daemon_instance && key == echoed => {
                if let InputReceiptObservation::Applied { range } = &outcome
                    && (range.start_byte < key.expected_byte || range.end_byte <= range.start_byte)
                {
                    return Err(ClientError::UnexpectedFrame(
                        "invalid applied Input receipt range",
                    ));
                }
                Ok(outcome)
            }
            ServerFrame::Error { error } => Err(error.into()),
            _ => Err(ClientError::UnexpectedFrame(
                "expected exact native Input receipt",
            )),
        }
    }

    /// Read bounded terminal reply dispositions from the original Run's owner.
    ///
    /// # Errors
    /// Returns unsupported capability, exact-Run, transport or protocol errors.
    pub async fn observe_terminal_replies(
        &self,
        id: RunId,
        after_output_byte: u64,
    ) -> Result<(RuntimeIdentity, ctxmux_protocol::TerminalReplyObservation), ClientError> {
        let (mut wire, runtime) = self.connect_for_dispatch().await?;
        require_capability(&runtime, RUNTIME_CAPABILITY_NATIVE_TERMINAL_REPLIES, 1)?;
        send(
            &mut wire,
            &ClientFrame::Request {
                request: Request::ObserveTerminalReplies {
                    id,
                    after_output_byte,
                },
            },
        )
        .await?;
        match receive(&mut wire).await? {
            ServerFrame::Response {
                response: Response::TerminalReplies { observation },
            } if observation.valid_for(id, after_output_byte) => Ok((runtime, observation)),
            ServerFrame::Error { error } => Err(error.into()),
            _ => Err(ClientError::UnexpectedFrame(
                "expected exact Run terminal reply observation",
            )),
        }
    }

    /// Replace a Native Run's host defaults at the exact original output head.
    ///
    /// The returned colors include any active application overrides. If the
    /// connection fails after dispatch, the update's outcome is unknown.
    ///
    /// # Errors
    /// Returns the exact cursor refusal, or a transport or protocol error.
    pub async fn set_terminal_default_colors(
        &self,
        id: RunId,
        expected_output_byte: u64,
        colors: ctxmux_protocol::TerminalDefaultColors,
    ) -> Result<ctxmux_protocol::TerminalDefaultColors, ClientError> {
        match self
            .request(Request::SetTerminalDefaultColors {
                id,
                expected_output_byte,
                colors,
            })
            .await?
        {
            Response::TerminalDefaultColorsSet {
                id: confirmed_id,
                through_byte,
                effective_colors,
            } if confirmed_id == id && through_byte == expected_output_byte => Ok(effective_colors),
            _ => Err(ClientError::UnexpectedFrame(
                "expected terminal colors at the requested Run output head",
            )),
        }
    }

    /// Read one retained creation key from the same connection's Runtime.
    ///
    /// Absence is not evidence that creation was never applied.
    /// # Errors
    /// Returns operation-local unsupported capability, transport, protocol or
    /// exact-key response errors without dispatching Start or Fork.
    pub async fn observe_creation(
        &self,
        operation_key: CreateOperationKey,
    ) -> Result<(RuntimeIdentity, ctxmux_protocol::CreationObservation), ClientError> {
        let (mut wire, runtime) = self.connect_for_dispatch().await?;
        let capability = ctxmux_protocol::RUNTIME_CAPABILITY_CREATION_OBSERVATION;
        require_capability(&runtime, capability, 1)?;
        send(
            &mut wire,
            &ClientFrame::Request {
                request: Request::ObserveCreation {
                    operation_key: operation_key.clone(),
                },
            },
        )
        .await?;
        match receive(&mut wire).await? {
            ServerFrame::Response {
                response: Response::CreationObservation { observation },
            } if observation.operation_key() == &operation_key => Ok((runtime, observation)),
            ServerFrame::Error { error } => Err(error.into()),
            _ => Err(ClientError::UnexpectedFrame(
                "expected exact creation observation",
            )),
        }
    }

    /// Seal an exact creation key in the original persistent Runtime.
    /// # Errors
    /// Returns unsupported, exact-key validation, transport or original-owner errors.
    pub async fn retire_creation(
        &self,
        operation_key: CreateOperationKey,
    ) -> Result<(RuntimeIdentity, ctxmux_protocol::CreationRetirement), ClientError> {
        let (mut wire, runtime) = self.connect_for_dispatch().await?;
        require_capability(
            &runtime,
            ctxmux_protocol::RUNTIME_CAPABILITY_CREATION_RETIREMENT,
            1,
        )?;
        send(
            &mut wire,
            &ClientFrame::Request {
                request: Request::RetireCreation {
                    operation_key: operation_key.clone(),
                },
            },
        )
        .await?;
        match receive(&mut wire).await? {
            ServerFrame::Response {
                response: Response::CreationRetirement { retirement },
            } if retirement.operation_key() == &operation_key => Ok((runtime, retirement)),
            ServerFrame::Error { error } => Err(error.into()),
            _ => Err(ClientError::UnexpectedFrame(
                "expected exact creation retirement",
            )),
        }
    }

    /// Observe an existing fence without dispatching retirement or creation.
    /// # Errors
    /// Returns unsupported, transport, exact-key validation or store uncertainty.
    pub async fn observe_creation_retirement(
        &self,
        operation_key: CreateOperationKey,
    ) -> Result<
        (
            RuntimeIdentity,
            ctxmux_protocol::CreationRetirementObservation,
        ),
        ClientError,
    > {
        let (mut wire, runtime) = self.connect_for_dispatch().await?;
        require_capability(
            &runtime,
            ctxmux_protocol::RUNTIME_CAPABILITY_CREATION_RETIREMENT,
            1,
        )?;
        send(
            &mut wire,
            &ClientFrame::Request {
                request: Request::ObserveCreationRetirement {
                    operation_key: operation_key.clone(),
                },
            },
        )
        .await?;
        match receive(&mut wire).await? {
            ServerFrame::Response {
                response: Response::CreationRetirementObservation { observation },
            } if observation.operation_key() == &operation_key => Ok((runtime, observation)),
            ServerFrame::Error { error } => Err(error.into()),
            _ => Err(ClientError::UnexpectedFrame(
                "expected exact creation retirement observation",
            )),
        }
    }

    /// Return the identity of the currently reachable daemon incarnation.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] when the handshake cannot complete.
    pub async fn daemon_instance(&self) -> Result<DaemonInstanceId, ClientError> {
        self.runtime_info()
            .await
            .map(|runtime| runtime.daemon_instance_id)
    }

    /// Start one daemon-owned native Run.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] when transport, framing, or process creation
    /// fails.
    pub async fn start(&self, spec: RunSpec) -> Result<RunInfo, ClientError> {
        self.start_with_operation_key(spec, CreateOperationKey::random())
            .await
    }

    /// Start one daemon-owned native Run with a caller-retained retry key.
    ///
    /// Reusing the key with the same specification converges on the original
    /// Run while that Run is retained. Reusing it with another request returns
    /// a typed creation conflict.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] when transport, framing, key validation, or
    /// process creation fails.
    pub async fn start_with_operation_key(
        &self,
        spec: RunSpec,
        operation_key: CreateOperationKey,
    ) -> Result<RunInfo, ClientError> {
        let profile = spec.terminal_replies;
        match self
            .request(Request::Start {
                operation_key,
                spec,
            })
            .await?
        {
            Response::Started { run }
                if run.lineage.is_none()
                    && run
                        .spec
                        .as_ref()
                        .is_some_and(|spec| spec.terminal_replies == profile) =>
            {
                Ok(run)
            }
            Response::Started { .. } => Err(ClientError::ProtocolContractViolation(
                "Start response changed lineage or terminal reply ownership",
            )),
            _ => Err(ClientError::UnexpectedFrame("expected started response")),
        }
    }

    /// Discover existing panes from one explicit tmux server socket.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] when the daemon or selected tmux server is
    /// unavailable, incompatible, or returns an invalid response.
    pub async fn discover_tmux(
        &self,
        socket_path: impl Into<String>,
    ) -> Result<(String, Vec<TmuxPaneInfo>), ClientError> {
        match self
            .request(Request::DiscoverTmux {
                socket_path: socket_path.into(),
            })
            .await?
        {
            Response::TmuxPanes {
                tmux_version,
                panes,
            } => Ok((tmux_version, panes)),
            _ => Err(ClientError::UnexpectedFrame("expected tmux panes response")),
        }
    }

    /// Import one existing tmux pane as a read-only observable Run.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] when the daemon rejects the pane, the tmux
    /// target changes, or Control Mode cannot establish observation.
    pub async fn import_tmux(
        &self,
        socket_path: impl Into<String>,
        pane_id: impl Into<String>,
    ) -> Result<RunInfo, ClientError> {
        match self
            .request(Request::ImportTmux {
                socket_path: socket_path.into(),
                pane_id: pane_id.into(),
            })
            .await?
        {
            Response::Imported { run } => Ok(run),
            _ => Err(ClientError::UnexpectedFrame("expected imported response")),
        }
    }

    /// Create one child Run from an explicit fidelity plan.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] when the parent does not exist or the selected
    /// plan cannot create a child.
    pub async fn fork(&self, parent: RunId, plan: ForkPlan) -> Result<RunInfo, ClientError> {
        self.fork_with_operation_key(parent, plan, CreateOperationKey::random())
            .await
    }

    /// Create one child Run with a caller-retained retry key.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] when the parent, plan, key, transport, or
    /// process creation boundary rejects the operation.
    pub async fn fork_with_operation_key(
        &self,
        parent: RunId,
        plan: ForkPlan,
        operation_key: CreateOperationKey,
    ) -> Result<RunInfo, ClientError> {
        let (fidelity, profile) = match &plan {
            ForkPlan::LevelA => (ForkFidelity::LevelA, None),
            ForkPlan::LevelB { spec } => (ForkFidelity::LevelB, spec.terminal_replies),
        };
        match self
            .request(Request::Fork {
                operation_key,
                parent,
                plan,
            })
            .await?
        {
            Response::Forked { run }
                if run.id != parent
                    && run.lineage == Some(ctxmux_protocol::RunLineage { parent, fidelity })
                    && run.spec.as_ref().is_some_and(|spec| {
                        fidelity == ForkFidelity::LevelA || spec.terminal_replies == profile
                    }) =>
            {
                Ok(run)
            }
            Response::Forked { .. } => Err(ClientError::ProtocolContractViolation(
                "Fork response changed lineage or terminal reply ownership",
            )),
            _ => Err(ClientError::UnexpectedFrame("expected forked response")),
        }
    }

    /// Enumerate every Run retained by the daemon, transparently paging.
    ///
    /// This preserves the "give me everything" contract callers had before
    /// enumeration was paged: it walks the cursor internally and concatenates the
    /// pages, so a caller that just wants the whole fleet keeps one call. The
    /// rows are thin [`RunSummary`] values (identity, backend kind, pid, state,
    /// output bytes, attachments); a caller that needs a Run's launch spec,
    /// lineage, or capabilities reads its full [`RunInfo`] with [`Client::status`].
    ///
    /// Because the walk spans several requests, it is a best-effort snapshot, not
    /// an atomic one: a Run that exists for the whole walk appears exactly once,
    /// but Runs created or removed while paging may or may not appear. Each page
    /// crosses its own short-lived connection.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] when the daemon cannot be reached or returns an
    /// invalid response.
    pub async fn list(&self) -> Result<Vec<RunSummary>, ClientError> {
        let mut runs = Vec::new();
        let mut cursor = None;
        loop {
            let page = self.list_page(cursor, None).await?;
            runs.extend(page.runs);
            match page.next_cursor {
                Some(next) => cursor = Some(next),
                None => return Ok(runs),
            }
        }
    }

    /// Fetch one page of retained Run summaries.
    ///
    /// `after` is an exclusive [`RunId`] cursor (`None` starts at the first Run)
    /// and `limit` requests a page size the daemon clamps to its maximum (`None`
    /// or `0` means the clamped maximum). The returned [`RunPage`] carries the
    /// rows and a `next_cursor`: `Some(id)` means more Runs may follow — reissue
    /// with `after: Some(id)` — and `None` means this page reached the end of the
    /// fleet. Prefer [`Client::list`] for a whole-fleet snapshot; reach for this
    /// when a caller wants to bound memory, show progress, or stop early.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] when the daemon cannot be reached or returns an
    /// invalid response.
    pub async fn list_page(
        &self,
        after: Option<RunId>,
        limit: Option<u32>,
    ) -> Result<RunPage, ClientError> {
        match self.request(Request::List { after, limit }).await? {
            Response::Runs { runs, next_cursor } => Ok(RunPage { runs, next_cursor }),
            _ => Err(ClientError::UnexpectedFrame("expected runs response")),
        }
    }

    /// Fetch one page of current live owners without reading the history catalogue.
    ///
    /// # Errors
    ///
    /// Returns a protocol error if the connected Runtime does not support live listing.
    pub async fn list_live_page(
        &self,
        after: Option<RunId>,
        limit: Option<u32>,
    ) -> Result<RunPage, ClientError> {
        match self.request(Request::ListLive { after, limit }).await? {
            Response::Runs { runs, next_cursor } => Ok(RunPage { runs, next_cursor }),
            _ => Err(ClientError::UnexpectedFrame("expected live runs response")),
        }
    }

    /// Read current metadata for one Run.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] when the Run does not exist or the request
    /// cannot complete.
    pub async fn status(&self, id: RunId) -> Result<RunInfo, ClientError> {
        match self.request(Request::Status { id }).await? {
            Response::Status { run } if run.id == id => Ok(run),
            Response::Status { .. } => Err(ClientError::ProtocolContractViolation(
                "status response named a different Run",
            )),
            _ => Err(ClientError::UnexpectedFrame("expected status response")),
        }
    }

    /// Observe one original Run without input or lifecycle changes.
    ///
    /// # Errors
    /// Returns a transport/protocol error without changing the Run.
    pub async fn observe_foreground(
        &self,
        id: RunId,
    ) -> Result<(RuntimeIdentity, ctxmux_protocol::RunForegroundObservation), ClientError> {
        let dispatch = async {
            let (mut wire, runtime) = self.connect_for_dispatch().await?;
            if runtime
                .capabilities
                .get(ctxmux_protocol::RUNTIME_CAPABILITY_FOREGROUND_OBSERVATION)
                .copied()
                .unwrap_or(0)
                < 1
            {
                return Ok((
                    runtime,
                    ctxmux_protocol::RunForegroundObservation::Unsupported {
                        run_id: id,
                        reason: "capability-missing".to_owned(),
                    },
                ));
            }
            send(
                &mut wire,
                &ClientFrame::Request {
                    request: Request::ObserveForeground { run_id: id },
                },
            )
            .await?;
            match receive(&mut wire).await? {
                ServerFrame::Response {
                    response: Response::ForegroundObservation { observation },
                } => {
                    let returned = match &observation {
                        ctxmux_protocol::RunForegroundObservation::Observed { run_id, .. }
                        | ctxmux_protocol::RunForegroundObservation::Unknown { run_id, .. }
                        | ctxmux_protocol::RunForegroundObservation::Unsupported {
                            run_id, ..
                        } => *run_id,
                    };
                    if returned != id {
                        return Err(ClientError::UnexpectedFrame(
                            "foreground observation named another Run",
                        ));
                    }
                    Ok((runtime, observation))
                }
                ServerFrame::Error { error } => Err(error.into()),
                _ => Err(ClientError::UnexpectedFrame(
                    "expected foreground observation response",
                )),
            }
        };
        tokio::time::timeout(self.foreground_observation_timeout, dispatch)
            .await
            .map_err(|_| ClientError::ForegroundObservationDeadline)?
    }

    /// Reclaim one already-terminal, unpinned Run so its retained record slot
    /// returns to the daemon's budget.
    ///
    /// This never forces teardown: a running or attached Run is refused with a
    /// typed [`ClientError`], and removing an unknown or already-removed id is
    /// reported as [`ctxmux_protocol::ErrorCode::RunNotFound`], so a retry is
    /// idempotent.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] when the Run cannot be removed in its current
    /// state or the request cannot complete.
    pub async fn remove(&self, id: RunId) -> Result<(), ClientError> {
        match self.request(Request::Remove { id }).await? {
            Response::Removed { id: removed } if removed == id => Ok(()),
            Response::Removed { .. } => Err(ClientError::UnexpectedFrame(
                "remove response named a different Run",
            )),
            _ => Err(ClientError::UnexpectedFrame("expected removed response")),
        }
    }

    /// Write bytes to one live Run.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] when the Run is not live or PTY input fails.
    pub async fn input(
        &self,
        id: RunId,
        data: Vec<u8>,
    ) -> Result<ControlAccepted<InputReceipt>, ClientError> {
        let expected_bytes = data.len();
        decode_short_control(
            self.control_request(Request::Input { id, data }).await?,
            id,
            Some(expected_bytes),
            |receipt| decode_input_receipt(receipt, expected_bytes),
        )
    }

    /// Execute or recover one caller-retained native Input operation.
    ///
    /// The operation retains its original daemon instance across retries. A
    /// replacement daemon rejects it before Run lookup or PTY mutation.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] when the request is rejected or no unique
    /// result can be received.
    pub async fn recoverable_input(
        &self,
        operation: RecoverableInput,
    ) -> Result<ControlAccepted<AppliedInputRange>, ClientError> {
        let expected_byte = operation.expected_byte;
        let expected_run = operation.id;
        let cursor_policy = operation.cursor_policy;
        let expected_bytes = operation.data.len();
        let expected_length = u64::try_from(expected_bytes).map_err(|_| {
            control_not_applied(ClientError::ProtocolContractViolation(
                "recoverable Input payload length does not fit u64",
            ))
        })?;
        expected_byte.checked_add(expected_length).ok_or_else(|| {
            control_not_applied(ClientError::ProtocolContractViolation(
                "recoverable Input expected cursor overflows",
            ))
        })?;
        let request = Request::RecoverableInput { operation };
        match self.control_request(request).await? {
            Response::InputApplied { run, range }
                if run.id == expected_run
                    && cursor_policy.permits_start(expected_byte, range.start_byte)
                    && range.end_byte.checked_sub(range.start_byte) == Some(expected_length)
                    && run
                        .applied_input_bytes
                        .is_some_and(|cursor| cursor >= range.end_byte) =>
            {
                Ok(ControlAccepted {
                    run,
                    receipt: range,
                })
            }
            Response::InputApplied { .. } => Err(control_request_unknown(
                ClientError::ProtocolContractViolation(
                    "recoverable Input Run, range, or cursor does not prove its request",
                ),
            )),
            Response::ControlRejected { failure } => {
                validate_input_failure_prefix(&failure, Some(expected_bytes))
                    .map_err(ClientError::ProtocolContractViolation)
                    .map_err(control_request_unknown)?;
                Err(ClientError::ControlRejected { failure })
            }
            _ => Err(control_request_unknown(ClientError::UnexpectedFrame(
                "expected recoverable Input result",
            ))),
        }
    }

    /// Resize one live Run.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] when the size is invalid, the Run is not live,
    /// or the PTY resize fails.
    pub async fn resize(
        &self,
        id: RunId,
        size: TerminalSize,
    ) -> Result<ControlAccepted<ResizeReceipt>, ClientError> {
        decode_short_control(
            self.control_request(Request::Resize { id, size }).await?,
            id,
            None,
            decode_resize_receipt,
        )
    }

    /// Interrupt the current foreground process group without stopping Run ownership.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] when the Run cannot receive a native signal or
    /// the owner cannot prove delivery.
    pub async fn interrupt(
        &self,
        id: RunId,
    ) -> Result<ControlAccepted<SignalReceipt>, ClientError> {
        decode_short_control(
            self.control_request(Request::Signal {
                id,
                signal: RunSignal::Interrupt,
            })
            .await?,
            id,
            None,
            |receipt| decode_signal_receipt(receipt, RunSignal::Interrupt),
        )
    }

    /// Stop one Run in a single round trip, without retaining the operation.
    ///
    /// The incarnation is read from the Hello on the very connection that
    /// carries the Stop, so no preparatory round trip is needed. The key is
    /// therefore not retained: on response loss the caller cannot distinguish
    /// an applied Stop from a lost one. Use [`Client::prepare_stop`] with
    /// [`Client::stop`] when the operation must survive that loss.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] when the Runtime lacks recoverable Stop, the
    /// operation is rejected, or no unique result can be received.
    pub async fn stop_once(&self, id: RunId) -> Result<ControlAccepted<StopReceipt>, ClientError> {
        let (mut wire, runtime) = self
            .connect_for_dispatch()
            .await
            .map_err(control_not_applied)?;
        require_capability(&runtime, RUNTIME_CAPABILITY_NATIVE_RECOVERABLE_STOP, 1)
            .map_err(control_not_applied)?;
        let request = Request::Stop {
            operation: RecoverableStop {
                daemon_instance: runtime.daemon_instance_id,
                operation_key: StopOperationKey::random(),
                id,
            },
        };
        let encoded = encode_frame(&ClientFrame::Request { request })
            .map_err(ClientError::Frame)
            .map_err(control_not_applied)?;
        send_encoded_sink(&mut wire, encoded)
            .await
            .map_err(control_request_unknown)?;
        let response = match receive(&mut wire).await.map_err(control_request_unknown)? {
            ServerFrame::Response { response } => response,
            ServerFrame::Error { error } => {
                return Err(control_request_unknown(error.into()));
            }
            _ => {
                return Err(control_request_unknown(ClientError::UnexpectedFrame(
                    "expected correlated control response",
                )));
            }
        };
        decode_short_control(response, id, None, decode_stop_receipt)
    }

    /// Apply or recover one caller-retained complete-session Stop operation.
    ///
    /// The operation retains its original daemon incarnation, exact Run, and
    /// key across retries. A replacement daemon rejects it before Stop
    /// admission.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] when the operation is rejected or no unique
    /// result can be received.
    pub async fn stop(
        &self,
        operation: RecoverableStop,
    ) -> Result<ControlAccepted<StopReceipt>, ClientError> {
        let expected_run = operation.id;
        decode_short_control(
            self.control_request(Request::Stop { operation }).await?,
            expected_run,
            None,
            decode_stop_receipt,
        )
    }

    /// Prepare one fresh caller-owned Stop operation without applying it.
    ///
    /// The returned value is the retry credential. Retain it until Stop has a
    /// unique result; do not generate a replacement key after response loss.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] when the Runtime identity cannot be obtained.
    pub async fn prepare_stop(&self, id: RunId) -> Result<RecoverableStop, ClientError> {
        let runtime = self.runtime_info().await?;
        require_capability(&runtime, RUNTIME_CAPABILITY_NATIVE_RECOVERABLE_STOP, 1)?;
        Ok(RecoverableStop {
            daemon_instance: runtime.daemon_instance_id,
            operation_key: StopOperationKey::random(),
            id,
        })
    }

    /// Attach after the cumulative output byte cursor already observed by the caller.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] when the Run does not exist, the handshake
    /// fails, or the attachment snapshot cannot be read.
    pub async fn attach(
        &self,
        id: RunId,
        after_byte: u64,
    ) -> Result<(Attachment, AttachedSnapshot), ClientError> {
        self.attach_with_view(id, after_byte, ctxmux_protocol::AttachmentView::Raw)
            .await
    }

    /// Attach a terminal using one authoritative basic seed and its original tail.
    /// # Errors
    /// Returns a transport or protocol error; unknown terminal state remains typed data.
    pub async fn attach_terminal(
        &self,
        id: RunId,
        after_byte: u64,
    ) -> Result<(Attachment, AttachedSnapshot), ClientError> {
        self.attach_with_view(id, after_byte, ctxmux_protocol::AttachmentView::Terminal)
            .await
    }

    /// Read one exact original byte page without subscribing. Continue a
    /// non-truncated partial result at the chunk end with the same upper bound.
    /// # Errors
    /// Returns capability, transport, protocol or mismatched page errors.
    pub async fn read_output_range(
        &self,
        id: RunId,
        after_byte: u64,
        through_byte: u64,
    ) -> Result<OutputPage, ClientError> {
        match self
            .request(Request::ReadOutputRange {
                id,
                after_byte,
                through_byte,
            })
            .await?
        {
            Response::OutputPage { page }
                if page.valid_for(id, after_byte, Some(through_byte), None) =>
            {
                Ok(page)
            }
            _ => Err(ClientError::UnexpectedFrame(
                "expected exact output interval",
            )),
        }
    }

    /// Advance a retained screen without subscribing or downloading its seed.
    /// # Errors
    /// Returns capability, transport, protocol, expired position or mismatched page errors.
    pub async fn read_terminal_delta(
        &self,
        id: RunId,
        position: TerminalReadPosition,
    ) -> Result<OutputPage, ClientError> {
        match self
            .request(Request::ReadTerminalDelta { id, position })
            .await?
        {
            Response::OutputPage { page }
                if page.valid_for(id, position.through_byte, None, Some(position)) =>
            {
                Ok(page)
            }
            _ => Err(ClientError::UnexpectedFrame(
                "expected exact terminal delta",
            )),
        }
    }

    /// Attach a terminal reader at the current owner head or an exact saved
    /// read position.
    ///
    /// This remains a live attachment. Use [`Self::read_terminal`] when the
    /// consumer wants one bounded poll and no retained live event stream.
    ///
    /// # Errors
    /// Returns [`ClientError`] if the capability is missing, the original
    /// position cannot be restored, or the attachment fails validation or I/O.
    pub async fn attach_terminal_read(
        &self,
        id: RunId,
        position: Option<TerminalReadPosition>,
    ) -> Result<(Attachment, AttachedSnapshot), ClientError> {
        self.attach_with_view(
            id,
            0,
            ctxmux_protocol::AttachmentView::TerminalRead { position },
        )
        .await
    }

    /// Poll one terminal reader position and close the live view before return.
    ///
    /// The returned replay is ordered raw output after the requested position.
    /// A `None` `next_position` explicitly means the replay was truncated, so
    /// the caller must handle that fact before advancing its cursor.
    ///
    /// # Errors
    /// Propagates errors from [`Self::attach_terminal_read`]. A failed poll
    /// leaves the caller's applied position unchanged.
    pub async fn read_terminal(
        &self,
        id: RunId,
        position: Option<TerminalReadPosition>,
    ) -> Result<TerminalReadResult, ClientError> {
        let (attachment, mut snapshot) = self.attach_terminal_read(id, position).await?;
        let next_position = Self::terminal_read_next_position(&snapshot);
        if let Some(position) = position {
            Self::trim_terminal_read_replay(&mut snapshot, position.through_byte);
        }
        attachment.close();
        Ok(TerminalReadResult {
            snapshot,
            next_position,
        })
    }

    async fn attach_with_view(
        &self,
        id: RunId,
        after_byte: u64,
        view: ctxmux_protocol::AttachmentView,
    ) -> Result<(Attachment, AttachedSnapshot), ClientError> {
        let (mut wire, runtime) = self.connect_for_dispatch().await?;
        if matches!(view, ctxmux_protocol::AttachmentView::TerminalRead { .. }) {
            require_capability(
                &runtime,
                RUNTIME_CAPABILITY_NATIVE_TERMINAL_READ_POSITION,
                1,
            )?;
        }
        send(
            &mut wire,
            &ClientFrame::Request {
                request: Request::Attach {
                    id,
                    after_byte,
                    view,
                },
            },
        )
        .await?;

        match receive(&mut wire).await? {
            ServerFrame::Attached { snapshot: header } => {
                if header.run.id != id
                    || matches!(
                        header.terminal,
                        ctxmux_protocol::TerminalContinuation::NotRequested
                    ) != (view == ctxmux_protocol::AttachmentView::Raw)
                {
                    return Err(ClientError::UnexpectedFrame(
                        "attachment Run or view differs from request",
                    ));
                }
                let mut snapshot = AttachedSnapshot {
                    run: header.run,
                    terminal: header.terminal,
                    terminal_restore: Vec::new(),
                    terminal_default_colors: header.terminal_default_colors,
                    resize_revision: header.resize_revision,
                    replay: OutputReplay {
                        chunks: Vec::new(),
                        first_available_byte: header.replay.first_available_byte,
                        latest_output_bytes: header.replay.latest_output_bytes,
                        truncated: header.replay.truncated,
                    },
                };
                receive_replay(
                    &mut wire,
                    after_byte,
                    &mut snapshot,
                    self.terminal_seed_limits,
                )
                .await?;
                if let ctxmux_protocol::AttachmentView::TerminalRead { position } = view {
                    Self::validate_terminal_read_snapshot(id, position, &snapshot)?;
                }
                Ok((
                    Attachment::from_wire_with_event_limits(wire, self.attachment_event_limits),
                    snapshot,
                ))
            }
            ServerFrame::Error { error } => Err(error.into()),
            _ => Err(ClientError::UnexpectedFrame("expected attached snapshot")),
        }
    }

    fn validate_terminal_read_snapshot(
        id: RunId,
        requested: Option<TerminalReadPosition>,
        snapshot: &AttachedSnapshot,
    ) -> Result<(), ClientError> {
        let ctxmux_protocol::TerminalContinuation::BasicVt { checkpoint, .. } = &snapshot.terminal
        else {
            return Err(ClientError::ProtocolContractViolation(
                "terminal read did not return a verified basic seed",
            ));
        };
        let Some(actual) = checkpoint.read_position else {
            return Err(ClientError::ProtocolContractViolation(
                "terminal read omitted its verified read position",
            ));
        };
        let valid = requested.is_none_or(|requested| actual == requested)
            && (requested.is_some()
                || (actual.through_byte == snapshot.replay.latest_output_bytes
                    && actual.resize_revision == snapshot.resize_revision))
            && checkpoint.run_id == id;
        if valid {
            Ok(())
        } else {
            Err(ClientError::ProtocolContractViolation(
                "terminal read changed the requested Run or read position",
            ))
        }
    }

    fn terminal_read_next_position(snapshot: &AttachedSnapshot) -> Option<TerminalReadPosition> {
        if snapshot.replay.truncated {
            return None;
        }
        let ctxmux_protocol::TerminalContinuation::BasicVt { checkpoint, .. } = &snapshot.terminal
        else {
            return None;
        };
        let current = checkpoint.read_position?;
        Some(TerminalReadPosition {
            seed_id: current.seed_id,
            through_byte: snapshot.replay.latest_output_bytes,
            resize_revision: snapshot.resize_revision,
        })
    }

    fn trim_terminal_read_replay(snapshot: &mut AttachedSnapshot, after_byte: u64) {
        snapshot.replay.chunks = snapshot
            .replay
            .chunks
            .drain(..)
            .filter_map(|chunk| {
                if chunk.end_byte <= after_byte {
                    return None;
                }
                if chunk.start_byte >= after_byte {
                    return Some(chunk);
                }
                let offset = usize::try_from(after_byte - chunk.start_byte).ok()?;
                Some(OutputChunk {
                    start_byte: after_byte,
                    end_byte: chunk.end_byte,
                    data: chunk.data.get(offset..)?.to_vec(),
                })
            })
            .collect();
    }

    /// Open an exact native Run input wire without replay or event observation.
    ///
    /// # Errors
    /// Returns [`ClientError`] if identity qualification or opening fails.
    pub async fn open_input(&self, id: RunId) -> Result<InputChannel, ClientError> {
        let (mut wire, runtime) = self.connect_for_dispatch().await?;
        send(
            &mut wire,
            &ClientFrame::Request {
                request: Request::OpenInput { id },
            },
        )
        .await?;
        match receive(&mut wire).await? {
            ServerFrame::InputOpened { run } if run.id == id => {
                Ok(InputChannel::new(wire, run, runtime))
            }
            ServerFrame::Error { error } => Err(error.into()),
            _ => Err(ClientError::UnexpectedFrame(
                "expected exact Run input opening",
            )),
        }
    }

    /// Apply or recover one Stop operation and attach to its exact Run without
    /// racing a terminal attachment EOF.
    ///
    /// Ordinary terminal attachments close immediately after their one
    /// terminal event. This composite request carries the retained operation
    /// in the initial request so the daemon can resolve it before establishing
    /// the attachment snapshot and event stream.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] when the Stop is rejected, its unique result is
    /// lost, or the subsequent attachment cannot be established.
    pub async fn attach_recoverable_stop(
        &self,
        operation: RecoverableStop,
        after_byte: u64,
    ) -> Result<RecoverableStopAttachment, ClientError> {
        let expected_run = operation.id;
        let (mut wire, _) = self
            .connect_for_dispatch()
            .await
            .map_err(control_not_applied)?;
        let encoded = encode_frame(&ClientFrame::Request {
            request: Request::AttachRecoverableStop {
                operation,
                after_byte,
            },
        })
        .map_err(ClientError::Frame)
        .map_err(control_not_applied)?;
        send_encoded_sink(&mut wire, encoded)
            .await
            .map_err(control_request_unknown)?;

        let first = receive(&mut wire).await.map_err(control_request_unknown)?;
        match first {
            ServerFrame::Response { response } => {
                let error =
                    match decode_short_control(response, expected_run, None, decode_stop_receipt) {
                        Err(error) => error,
                        Ok(_) => control_request_unknown(ClientError::UnexpectedFrame(
                            "attach recoverable Stop accepted without an attachment snapshot",
                        )),
                    };
                Err(error)
            }
            ServerFrame::Attached { snapshot: header } => {
                if !matches!(
                    header.terminal,
                    ctxmux_protocol::TerminalContinuation::NotRequested
                ) {
                    return Err(control_request_unknown(ClientError::UnexpectedFrame(
                        "recoverable Stop requires a raw attachment",
                    )));
                }
                let mut snapshot = AttachedSnapshot {
                    run: header.run,
                    terminal: header.terminal,
                    terminal_restore: Vec::new(),
                    terminal_default_colors: header.terminal_default_colors,
                    resize_revision: header.resize_revision,
                    replay: OutputReplay {
                        chunks: Vec::new(),
                        first_available_byte: header.replay.first_available_byte,
                        latest_output_bytes: header.replay.latest_output_bytes,
                        truncated: header.replay.truncated,
                    },
                };
                receive_replay(
                    &mut wire,
                    after_byte,
                    &mut snapshot,
                    self.terminal_seed_limits,
                )
                .await
                .map_err(control_request_unknown)?;
                let response = match receive(&mut wire).await.map_err(control_request_unknown)? {
                    ServerFrame::Response { response } => response,
                    ServerFrame::Error { error } => {
                        return Err(control_request_unknown(error.into()));
                    }
                    _ => {
                        return Err(control_request_unknown(ClientError::UnexpectedFrame(
                            "expected recoverable Stop result after attached snapshot",
                        )));
                    }
                };
                let stop = decode_recoverable_stop_attachment_response(response, expected_run)?;
                if snapshot.run.id != expected_run {
                    return Err(control_request_unknown(
                        ClientError::ProtocolContractViolation(
                            "recoverable Stop attachment names another Run",
                        ),
                    ));
                }
                Ok(RecoverableStopAttachment {
                    attachment: Attachment::from_wire_with_event_limits(
                        wire,
                        self.attachment_event_limits,
                    ),
                    snapshot,
                    stop,
                })
            }
            ServerFrame::Error { error } => Err(control_request_unknown(error.into())),
            _ => Err(control_request_unknown(ClientError::UnexpectedFrame(
                "expected recoverable Stop attachment snapshot",
            ))),
        }
    }

    async fn request(&self, request: Request) -> Result<Response, ClientError> {
        let (mut wire, runtime) = self.connect_for_dispatch().await?;
        if matches!(
            request,
            Request::ReadTerminalDelta { .. } | Request::ReadOutputRange { .. }
        ) {
            require_capability(&runtime, ctxmux_protocol::RUNTIME_CAPABILITY_OUTPUT_PAGE, 1)?;
        }
        // Only Start and materialized forks choose a new terminal owner.
        if let Request::Start { spec, .. }
        | Request::Fork {
            plan: ForkPlan::LevelB { spec },
            ..
        } = &request
            && let Some(profile) = spec.terminal_replies
        {
            require_capability(
                &runtime,
                RUNTIME_CAPABILITY_NATIVE_TERMINAL_REPLIES,
                if profile.default_colors().is_some() {
                    NATIVE_TERMINAL_REPLY_VERSION
                } else {
                    1
                },
            )?;
        }
        let creation_key = match &request {
            Request::Start { operation_key, .. }
            | Request::StartWithClipboard { operation_key, .. }
            | Request::Fork { operation_key, .. } => Some(operation_key.clone()),
            _ => None,
        };
        send(&mut wire, &ClientFrame::Request { request }).await?;
        match receive(&mut wire).await? {
            ServerFrame::Response { response } => Ok(response),
            ServerFrame::Error { error } => {
                if error
                    .creation_failure
                    .as_ref()
                    .is_some_and(|failure| Some(&failure.operation_key) != creation_key.as_ref())
                {
                    return Err(ClientError::ProtocolContractViolation(
                        "creation failure named another operation",
                    ));
                }
                Err(error.into())
            }
            _ => Err(ClientError::UnexpectedFrame("expected request response")),
        }
    }

    async fn control_request(&self, request: Request) -> Result<Response, ClientError> {
        let (mut wire, _) = self
            .connect_for_dispatch()
            .await
            .map_err(control_not_applied)?;
        let encoded = encode_frame(&ClientFrame::Request { request })
            .map_err(ClientError::Frame)
            .map_err(control_not_applied)?;
        send_encoded_sink(&mut wire, encoded)
            .await
            .map_err(control_request_unknown)?;
        let frame = receive(&mut wire).await.map_err(control_request_unknown)?;
        match frame {
            ServerFrame::Response { response } => Ok(response),
            ServerFrame::Error { error } => Err(control_request_unknown(error.into())),
            _ => Err(control_request_unknown(ClientError::UnexpectedFrame(
                "expected correlated control response",
            ))),
        }
    }

    async fn connect(&self) -> Result<(Wire, RuntimeIdentity), ClientError> {
        let stream = UnixStream::connect(&self.socket_path)
            .await
            .map_err(|source| ClientError::Connect {
                path: self.socket_path.clone(),
                source,
            })?;
        let mut wire = Framed::new(stream, codec());
        send(
            &mut wire,
            &ClientFrame::Hello {
                hello: ClientHello {
                    protocol: PROTOCOL_VERSION,
                },
            },
        )
        .await?;
        match receive(&mut wire).await? {
            ServerFrame::Hello { runtime } => {
                validate_runtime_identity(&runtime)?;
                Ok((wire, runtime))
            }
            ServerFrame::Error { error } => Err(error.into()),
            _ => Err(ClientError::UnexpectedFrame("expected compatible hello")),
        }
    }

    async fn connect_for_dispatch(&self) -> Result<(Wire, RuntimeIdentity), ClientError> {
        let (wire, runtime) = self.connect().await?;
        if let Some(expected) = &self.expected_runtime_identity
            && runtime != *expected
        {
            return Err(ClientError::RuntimeIdentityMismatch {
                expected: Box::new(expected.clone()),
                actual: Box::new(runtime),
            });
        }
        for (capability, version) in &self.required_capabilities {
            require_capability(&runtime, capability, *version)?;
        }
        Ok((wire, runtime))
    }
}

fn validate_runtime_identity(runtime: &RuntimeIdentity) -> Result<(), ClientError> {
    if runtime.protocol_generation != PROTOCOL_VERSION {
        return Err(ClientError::UnexpectedFrame("expected compatible hello"));
    }
    Ok(())
}

fn validate_required_capabilities(
    requirements: &RuntimeCapabilityRequirements,
) -> Result<(), ClientError> {
    for (capability, required_version) in requirements {
        validate_runtime_capability_version(*required_version).map_err(|source| {
            ClientError::InvalidCapabilityRequirement {
                capability: capability.clone(),
                required_version: *required_version,
                source,
            }
        })?;
    }
    Ok(())
}

fn require_capability(
    runtime: &RuntimeIdentity,
    capability: &str,
    required_version: u64,
) -> Result<(), ClientError> {
    let advertised_version = runtime.capabilities.get(capability).copied();
    if advertised_version.is_none_or(|version| version < required_version) {
        return Err(ClientError::UnsupportedCapability {
            capability: capability.to_owned(),
            required_version,
            advertised_version,
        });
    }
    Ok(())
}

fn decode_short_control<R>(
    response: Response,
    expected_run: RunId,
    expected_input_bytes: Option<usize>,
    decode_receipt: impl FnOnce(&ControlReceipt) -> Result<R, ClientError>,
) -> Result<ControlAccepted<R>, ClientError> {
    match response {
        Response::ControlAccepted { run, receipt } if run.id == expected_run => {
            decode_receipt(&receipt)
                .map(|receipt| ControlAccepted { run, receipt })
                .map_err(control_request_unknown)
        }
        Response::ControlAccepted { .. } => Err(control_request_unknown(
            ClientError::ProtocolContractViolation("control response named a different Run"),
        )),
        Response::ControlRejected { failure } => {
            validate_control_failure(&failure, expected_input_bytes)
                .map_err(ClientError::ProtocolContractViolation)
                .map_err(control_request_unknown)?;
            Err(ClientError::ControlRejected { failure })
        }
        _ => Err(control_request_unknown(ClientError::UnexpectedFrame(
            "expected correlated control response",
        ))),
    }
}

fn decode_recoverable_stop_attachment_response(
    response: Response,
    expected_run: RunId,
) -> Result<ControlAccepted<StopReceipt>, ClientError> {
    match response {
        accepted @ Response::ControlAccepted { .. } => {
            decode_short_control(accepted, expected_run, None, decode_stop_receipt)
        }
        Response::ControlRejected { .. } => Err(control_request_unknown(
            ClientError::ProtocolContractViolation(
                "recoverable Stop attachment was rejected after its snapshot",
            ),
        )),
        _ => Err(control_request_unknown(ClientError::UnexpectedFrame(
            "expected recoverable Stop result after attached snapshot",
        ))),
    }
}

fn control_request_unknown(source: ClientError) -> ClientError {
    ClientError::ControlRequestUnknown {
        source: Box::new(source),
    }
}

fn control_not_applied(source: ClientError) -> ClientError {
    match source {
        preflight @ (ClientError::UnsupportedCapability { .. }
        | ClientError::RuntimeIdentityMismatch { .. }) => preflight,
        source => ClientError::ControlNotApplied {
            source: Box::new(source),
        },
    }
}

fn validate_control_failure(
    failure: &ControlFailure,
    expected_input_bytes: Option<usize>,
) -> Result<(), &'static str> {
    validate_input_failure_prefix(failure, expected_input_bytes)?;
    if failure.error.code == ctxmux_protocol::ErrorCode::ControlBackpressure
        && failure.disposition != CommandDisposition::NotApplied
    {
        return Err("control_backpressure must have not_applied disposition");
    }
    Ok(())
}

// A recoverable Input ledger lookup may report unknown under backpressure.
// Both that lookup and ordinary live control retain this prefix invariant.
fn validate_input_failure_prefix(
    failure: &ControlFailure,
    expected_input_bytes: Option<usize>,
) -> Result<(), &'static str> {
    if failure
        .confirmed_input_bytes
        .is_some_and(|confirmed| expected_input_bytes.is_none_or(|expected| confirmed > expected))
    {
        return Err("confirmed input prefix does not fit its original request");
    }
    if failure.disposition == CommandDisposition::NotApplied
        && failure.confirmed_input_bytes.is_some_and(|bytes| bytes > 0)
    {
        return Err("not_applied input cannot have a positive confirmed prefix");
    }
    Ok(())
}

fn decode_input_receipt(
    receipt: &ControlReceipt,
    expected_bytes: usize,
) -> Result<InputReceipt, ClientError> {
    match receipt {
        ControlReceipt::Input { range }
            if range.end_byte.checked_sub(range.start_byte)
                == u64::try_from(expected_bytes).ok() =>
        {
            Ok(InputReceipt { range: *range })
        }
        ControlReceipt::Input { .. } => Err(ClientError::ProtocolContractViolation(
            "input receipt range differs from the command payload",
        )),
        ControlReceipt::Resize { .. }
        | ControlReceipt::Signal { .. }
        | ControlReceipt::Stop { .. } => Err(ClientError::ProtocolContractViolation(
            "input returned another receipt kind",
        )),
    }
}

fn decode_resize_receipt(receipt: &ControlReceipt) -> Result<ResizeReceipt, ClientError> {
    match receipt {
        ControlReceipt::Resize { applied_size }
            if applied_size.cols != 0 && applied_size.rows != 0 =>
        {
            Ok(ResizeReceipt {
                applied_size: *applied_size,
            })
        }
        ControlReceipt::Resize { .. } => Err(ClientError::ProtocolContractViolation(
            "resize receipt reported a zero applied dimension",
        )),
        ControlReceipt::Input { .. }
        | ControlReceipt::Signal { .. }
        | ControlReceipt::Stop { .. } => Err(ClientError::ProtocolContractViolation(
            "resize returned another receipt kind",
        )),
    }
}

fn decode_stop_receipt(receipt: &ControlReceipt) -> Result<StopReceipt, ClientError> {
    match receipt {
        ControlReceipt::Stop { disposition } => Ok(StopReceipt {
            disposition: *disposition,
        }),
        ControlReceipt::Input { .. }
        | ControlReceipt::Resize { .. }
        | ControlReceipt::Signal { .. } => Err(ClientError::ProtocolContractViolation(
            "stop returned another receipt kind",
        )),
    }
}

fn decode_signal_receipt(
    receipt: &ControlReceipt,
    expected: RunSignal,
) -> Result<SignalReceipt, ClientError> {
    match receipt {
        ControlReceipt::Signal { signal } if *signal == expected => {
            Ok(SignalReceipt { signal: *signal })
        }
        ControlReceipt::Signal { .. } => Err(ClientError::ProtocolContractViolation(
            "signal receipt differs from the requested signal",
        )),
        ControlReceipt::Input { .. }
        | ControlReceipt::Resize { .. }
        | ControlReceipt::Stop { .. } => Err(ClientError::ProtocolContractViolation(
            "signal returned another receipt kind",
        )),
    }
}

async fn receive_terminal_seed<S>(
    wire: &mut S,
    after_byte: u64,
    snapshot: &mut AttachedSnapshot,
    limits: TerminalSeedLimits,
) -> Result<u64, ClientError>
where
    S: futures_util::Stream<Item = Result<String, LinesCodecError>> + Unpin,
{
    let replay_start = if let ctxmux_protocol::TerminalContinuation::BasicVt {
        checkpoint,
        resizes,
    } = &snapshot.terminal
    {
        if checkpoint.run_id != snapshot.run.id
            || checkpoint.through_byte > snapshot.replay.latest_output_bytes
            || checkpoint.through_byte < snapshot.replay.first_available_byte
            || checkpoint.restore_bytes == 0
            || checkpoint.size.rows == 0
            || checkpoint.size.cols == 0
            || checkpoint.restore_size.rows == 0
            || checkpoint.restore_size.cols == 0
            || checkpoint.resize_after_restore_bytes > checkpoint.restore_bytes
        {
            return Err(ClientError::ProtocolContractViolation(
                "invalid terminal checkpoint fence",
            ));
        }
        let mut revision = checkpoint.resize_revision;
        let mut position = checkpoint.through_byte;
        for resize in resizes {
            if Some(resize.resize_revision) != revision.checked_add(1)
                || resize.through_byte < position
                || resize.through_byte > snapshot.replay.latest_output_bytes
                || resize.size.rows == 0
                || resize.size.cols == 0
            {
                return Err(ClientError::ProtocolContractViolation(
                    "invalid terminal geometry tail",
                ));
            }
            revision = resize.resize_revision;
            position = resize.through_byte;
        }
        if revision != snapshot.resize_revision {
            return Err(ClientError::ProtocolContractViolation(
                "incomplete terminal geometry tail",
            ));
        }
        if let Some(rows) = checkpoint.restore_scrollback_rows {
            usize::try_from(rows).map_err(|_| {
                TerminalSeedResourceError::HostScrollbackCapacity {
                    requested_rows: rows,
                }
            })?;
        }
        terminal_seed::reserve_restore(
            &mut snapshot.terminal_restore,
            checkpoint.restore_bytes,
            limits,
        )?;
        while (snapshot.terminal_restore.len() as u64) < checkpoint.restore_bytes {
            match receive_optional(wire).await?.ok_or(ClientError::Closed)? {
                ServerFrame::TerminalCheckpointChunk { offset, data }
                    if offset == snapshot.terminal_restore.len() as u64
                        && !data.is_empty()
                        && offset
                            .checked_add(data.len() as u64)
                            .is_some_and(|end| end <= checkpoint.restore_bytes) =>
                {
                    snapshot.terminal_restore.extend(data);
                }
                ServerFrame::Error { error } => return Err(error.into()),
                _ => {
                    return Err(ClientError::UnexpectedFrame(
                        "expected ordered synthetic terminal seed",
                    ));
                }
            }
        }
        checkpoint.through_byte
    } else {
        after_byte
    };
    Ok(replay_start)
}

async fn receive_replay<S>(
    wire: &mut S,
    after_byte: u64,
    snapshot: &mut AttachedSnapshot,
    limits: TerminalSeedLimits,
) -> Result<(), ClientError>
where
    S: futures_util::Stream<Item = Result<String, LinesCodecError>> + Unpin,
{
    let after_byte = receive_terminal_seed(wire, after_byte, snapshot, limits).await?;
    if snapshot
        .replay
        .chunks
        .last()
        .is_some_and(|chunk| chunk.end_byte == snapshot.replay.latest_output_bytes)
        || (snapshot.replay.chunks.is_empty() && after_byte >= snapshot.replay.latest_output_bytes)
    {
        return Ok(());
    }
    let mut expected_byte = snapshot.replay.chunks.last().map_or_else(
        || after_byte.max(snapshot.replay.first_available_byte),
        |chunk| chunk.end_byte,
    );
    if expected_byte >= snapshot.replay.latest_output_bytes {
        return Ok(());
    }
    loop {
        match receive_optional(wire).await?.ok_or(ClientError::Closed)? {
            ServerFrame::Event {
                event:
                    RunEvent::Output {
                        chunk,
                        terminal_query_end_bytes: None,
                        terminal_reply_projection: None,
                    },
            } if chunk.start_byte == expected_byte
                && chunk.end_byte > chunk.start_byte
                && chunk.end_byte <= snapshot.replay.latest_output_bytes
                && chunk.end_byte - chunk.start_byte
                    == u64::try_from(chunk.data.len()).unwrap_or(u64::MAX) =>
            {
                let complete = chunk.end_byte == snapshot.replay.latest_output_bytes;
                expected_byte = chunk.end_byte;
                snapshot.replay.chunks.push(chunk);
                if complete {
                    return Ok(());
                }
            }
            ServerFrame::ReplayWindow {
                first_available_byte,
                latest_output_bytes,
            } if latest_output_bytes == snapshot.replay.latest_output_bytes
                && first_available_byte > expected_byte
                && first_available_byte <= latest_output_bytes =>
            {
                if matches!(
                    snapshot.terminal,
                    ctxmux_protocol::TerminalContinuation::BasicVt { .. }
                ) {
                    return Err(ClientError::ProtocolContractViolation(
                        "terminal checkpoint original tail was evicted during replay",
                    ));
                }
                snapshot.replay.chunks.clear();
                snapshot.replay.first_available_byte = first_available_byte;
                snapshot.run.first_available_byte = first_available_byte;
                snapshot.replay.truncated = true;
                expected_byte = first_available_byte;
                if expected_byte == latest_output_bytes {
                    return Ok(());
                }
            }
            ServerFrame::Error { error } => return Err(error.into()),
            _ => {
                return Err(ClientError::UnexpectedFrame(
                    "expected ordered replay output",
                ));
            }
        }
    }
}

fn codec() -> LinesCodec {
    LinesCodec::new_with_max_length(MAX_FRAME_BYTES)
}

async fn send(wire: &mut Wire, frame: &ClientFrame) -> Result<(), ClientError> {
    send_sink(wire, frame).await
}

async fn send_sink<S>(sink: &mut S, frame: &ClientFrame) -> Result<(), ClientError>
where
    S: futures_util::Sink<String, Error = LinesCodecError> + Unpin,
{
    send_encoded_sink(sink, encode_frame(frame)?).await
}

async fn send_encoded_sink<S>(sink: &mut S, encoded: String) -> Result<(), ClientError>
where
    S: futures_util::Sink<String, Error = LinesCodecError> + Unpin,
{
    sink.send(encoded).await?;
    Ok(())
}

async fn receive(wire: &mut Wire) -> Result<ServerFrame, ClientError> {
    receive_optional(wire).await?.ok_or(ClientError::Closed)
}

async fn receive_optional<S>(stream: &mut S) -> Result<Option<ServerFrame>, ClientError>
where
    S: futures_util::Stream<Item = Result<String, LinesCodecError>> + Unpin,
{
    match stream.next().await {
        Some(Ok(line)) => Ok(Some(decode_frame(&line)?)),
        Some(Err(error)) => Err(error.into()),
        None => Ok(None),
    }
}

/// Concatenate output data from one replay for terminal presentation.
#[must_use]
pub fn replay_bytes(chunks: &[OutputChunk]) -> Vec<u8> {
    let capacity = chunks.iter().map(|chunk| chunk.data.len()).sum();
    let mut output = Vec::with_capacity(capacity);
    for chunk in chunks {
        output.extend_from_slice(&chunk.data);
    }
    output
}

#[cfg(test)]
mod runtime_tests {
    use ctxmux_protocol::{
        CommandDisposition, ControlFailure, DaemonInstanceId, ErrorCode, ProtocolError, Response,
        RuntimeBuildId, RuntimeId, RuntimeIdPersistence, RuntimeIdentity,
    };

    use super::{ClientError, PROTOCOL_VERSION};

    #[test]
    fn ordinary_input_range_validates_each_command_without_cursor_order() {
        use ctxmux_protocol::{AppliedInputRange, ControlReceipt};
        for (start_byte, end_byte, length, valid) in [
            (13, 15, 2, true),
            (10, 13, 3, true),
            (15, 15, 0, true),
            (15, 14, 1, false),
            (10, 12, 3, false),
            (u64::MAX - 1, u64::MAX, 1, true),
        ] {
            let range = AppliedInputRange {
                start_byte,
                end_byte,
            };
            let result = super::decode_input_receipt(&ControlReceipt::Input { range }, length);
            assert_eq!(result.is_ok(), valid, "{range:?}");
            if valid {
                assert_eq!(result.unwrap().range, range);
            }
        }
    }

    #[tokio::test]
    async fn ordinary_input_public_client_rejects_wrong_ranges_and_run_as_unknown() {
        use ctxmux_protocol::{
            AppliedInputRange, ControlReceipt, RunBackend, RunCapabilities, RunId, RunInfo,
            RunState, ServerFrame, encode_frame,
        };
        use futures_util::{SinkExt, StreamExt};
        // Original intervals need not equal a later Run cursor. Missing replies
        // and mismatched identities are unknown; there is no automatic replay.
        for (start_byte, end_byte, payload, wrong_run, reply, valid) in [
            (9, 12, vec![1, 2, 3], false, true, true),
            (12, 12, vec![], false, true, true),
            (12, 11, vec![1], false, true, false),
            (12, 14, vec![1, 2, 3], false, true, false),
            (12, 15, vec![1, 2, 3], true, true, false),
            (12, 15, vec![1, 2, 3], false, false, false),
        ] {
            let directory = tempfile::tempdir().unwrap();
            let socket = directory.path().join("input.sock");
            let listener = tokio::net::UnixListener::bind(&socket).unwrap();
            let requested = RunId::new();
            let server = tokio::spawn(async move {
                let (stream, _) = listener.accept().await.unwrap();
                let mut wire =
                    tokio_util::codec::Framed::new(stream, tokio_util::codec::LinesCodec::new());
                wire.next().await.unwrap().unwrap();
                wire.send(
                    encode_frame(&ServerFrame::Hello {
                        runtime: runtime_identity(),
                    })
                    .unwrap(),
                )
                .await
                .unwrap();
                wire.next().await.unwrap().unwrap();
                if reply {
                    let run = RunInfo {
                        id: if wrong_run { RunId::new() } else { requested },
                        spec: None,
                        lineage: None,
                        backend: RunBackend::Native,
                        capabilities: RunCapabilities::NATIVE,
                        pid: None,
                        state: RunState::Running,
                        latest_output_bytes: 0,
                        durable_output_bytes: None,
                        first_available_byte: 0,
                        attachments: 0,
                        applied_input_bytes: Some(100),
                        current_size: None,
                        native_service: None,
                    };
                    wire.send(
                        encode_frame(&ServerFrame::Response {
                            response: Response::ControlAccepted {
                                run,
                                receipt: ControlReceipt::Input {
                                    range: AppliedInputRange {
                                        start_byte,
                                        end_byte,
                                    },
                                },
                            },
                        })
                        .unwrap(),
                    )
                    .await
                    .unwrap();
                }
                drop(wire);
                assert!(
                    tokio::time::timeout(std::time::Duration::from_millis(30), listener.accept())
                        .await
                        .is_err(),
                    "ordinary Input must never replay"
                );
            });
            let result = super::Client::new(socket).input(requested, payload).await;
            if valid {
                assert_eq!(
                    result.unwrap().receipt.range,
                    AppliedInputRange {
                        start_byte,
                        end_byte
                    }
                );
            } else {
                assert_eq!(
                    result.unwrap_err().control_disposition(),
                    Some(CommandDisposition::Unknown)
                );
            }
            server.await.unwrap();
        }
    }

    #[tokio::test]
    async fn recoverable_input_keeps_ledger_backpressure_and_rejects_a_false_prefix() {
        use ctxmux_protocol::{
            ClientFrame, InputOperationKey, RecoverableInput, Request, RunId, ServerFrame,
            decode_frame, encode_frame,
        };
        use futures_util::{SinkExt, StreamExt};

        for (disposition, confirmed_input_bytes) in [
            (CommandDisposition::Unknown, None),
            (CommandDisposition::NotApplied, Some(1)),
        ] {
            let directory = tempfile::tempdir().unwrap();
            let socket = directory.path().join("input.sock");
            let listener = tokio::net::UnixListener::bind(&socket).unwrap();
            let runtime = runtime_identity();
            let operation = RecoverableInput {
                cursor_policy: ctxmux_protocol::InputCursorPolicy::Exact,
                daemon_instance: runtime.daemon_instance_id,
                operation_key: InputOperationKey::new("retained-input").unwrap(),
                id: RunId::new(),
                expected_byte: 42,
                data: vec![b'x'],
            };
            let expected = operation.clone();
            let server = tokio::spawn(async move {
                let (stream, _) = listener.accept().await.unwrap();
                let mut wire =
                    tokio_util::codec::Framed::new(stream, tokio_util::codec::LinesCodec::new());
                wire.next().await.unwrap().unwrap();
                wire.send(encode_frame(&ServerFrame::Hello { runtime }).unwrap())
                    .await
                    .unwrap();
                let request = wire.next().await.unwrap().unwrap();
                assert!(matches!(
                    decode_frame::<ClientFrame>(request).unwrap(),
                    ClientFrame::Request {
                        request: Request::RecoverableInput { operation }
                    } if operation == expected
                ));
                let failure = ControlFailure {
                    confirmed_input_bytes,
                    error: ProtocolError::new(ErrorCode::ControlBackpressure, "ledger busy"),
                    disposition,
                };
                wire.send(
                    encode_frame(&ServerFrame::Response {
                        response: Response::ControlRejected { failure },
                    })
                    .unwrap(),
                )
                .await
                .unwrap();
            });
            let error = super::Client::new(socket)
                .recoverable_input(operation)
                .await
                .unwrap_err();
            assert_eq!(
                error.control_disposition(),
                Some(CommandDisposition::Unknown)
            );
            if disposition == CommandDisposition::Unknown {
                assert!(matches!(
                    error,
                    ClientError::ControlRejected { failure }
                        if failure.error.code == ErrorCode::ControlBackpressure
                            && failure.confirmed_input_bytes.is_none()
                ));
            } else {
                assert!(matches!(
                    error,
                    ClientError::ControlRequestUnknown { source } if matches!(
                        *source,
                        ClientError::ProtocolContractViolation(
                            "not_applied input cannot have a positive confirmed prefix"
                        )
                    )
                ));
            }
            server.await.unwrap();
        }
    }

    #[tokio::test]
    async fn creation_request_retains_only_its_exact_failure_facts() {
        use ctxmux_protocol::{
            CreateOperationKey, CreationFailure, ServerFrame, StorageFailure, StorageFailureStage,
            StorageTransactionOutcome, encode_frame,
        };
        use futures_util::{SinkExt, StreamExt};
        for returned_key in ["original", "another-operation"] {
            let directory = tempfile::tempdir().unwrap();
            let socket = directory.path().join("runtime.sock");
            let listener = tokio::net::UnixListener::bind(&socket).unwrap();
            let server = tokio::spawn(async move {
                let (stream, _) = listener.accept().await.unwrap();
                let mut wire =
                    tokio_util::codec::Framed::new(stream, tokio_util::codec::LinesCodec::new());
                wire.next().await.unwrap().unwrap();
                wire.send(
                    encode_frame(&ServerFrame::Hello {
                        runtime: runtime_identity(),
                    })
                    .unwrap(),
                )
                .await
                .unwrap();
                wire.next().await.unwrap().unwrap();
                let mut error =
                    ProtocolError::new(ErrorCode::Persistence, "display text is not authority");
                error.creation_failure = Some(CreationFailure {
                    operation_key: CreateOperationKey::new(returned_key).unwrap(),
                    disposition: CommandDisposition::NotApplied,
                });
                error.storage_failure = Some(StorageFailure {
                    stage: Some(StorageFailureStage::Start),
                    sqlite_primary_code: Some(14),
                    sqlite_extended_code: Some(14),
                    system_errno: Some(28),
                    transaction_outcome: StorageTransactionOutcome::NotStarted,
                });
                wire.send(encode_frame(&ServerFrame::Error { error }).unwrap())
                    .await
                    .unwrap();
            });
            let error = super::Client::new(socket)
                .start_with_operation_key(
                    ctxmux_protocol::RunSpec {
                        program: "/bin/sh".to_owned(),
                        args: Vec::new(),
                        cwd: None,
                        env: std::collections::BTreeMap::new(),
                        initial_size: ctxmux_protocol::TerminalSize::default(),
                        declared_inputs: Vec::new(),
                        terminal_replies: None,
                    },
                    CreateOperationKey::new("original").unwrap(),
                )
                .await
                .unwrap_err();
            if returned_key == "original" {
                let ClientError::Protocol {
                    creation_failure: Some(creation),
                    storage_failure: Some(storage),
                    ..
                } = error
                else {
                    panic!("original failure facts were discarded: {error:?}");
                };
                assert_eq!(creation.disposition, CommandDisposition::NotApplied);
                assert_eq!(storage.system_errno, Some(28));
                assert_eq!(
                    storage.transaction_outcome,
                    StorageTransactionOutcome::NotStarted
                );
            } else {
                assert!(matches!(
                    error,
                    ClientError::ProtocolContractViolation(
                        "creation failure named another operation"
                    )
                ));
            }
            server.await.unwrap();
        }
    }

    #[test]
    fn client_rejects_an_incompatible_runtime_protocol_generation() {
        let mut runtime = runtime_identity();
        super::validate_runtime_identity(&runtime).expect("accept current Runtime identity");

        runtime.protocol_generation = PROTOCOL_VERSION + 1;
        assert!(matches!(
            super::validate_runtime_identity(&runtime),
            Err(ClientError::UnexpectedFrame("expected compatible hello"))
        ));
    }

    #[test]
    fn recoverable_stop_attachment_rejects_a_late_control_rejection_as_unknown() {
        let error = super::decode_recoverable_stop_attachment_response(
            Response::ControlRejected {
                failure: ControlFailure {
                    confirmed_input_bytes: None,
                    error: ProtocolError::new(ErrorCode::InvalidRunState, "already terminal"),
                    disposition: CommandDisposition::NotApplied,
                },
            },
            ctxmux_protocol::RunId::new(),
        )
        .expect_err("Attached followed by ControlRejected must violate the composite contract");
        assert!(matches!(
            error,
            ClientError::ControlRequestUnknown { source }
                if matches!(
                    *source,
                    ClientError::ProtocolContractViolation(
                        "recoverable Stop attachment was rejected after its snapshot"
                    )
                )
        ));
    }

    fn runtime_identity() -> RuntimeIdentity {
        RuntimeIdentity {
            daemon_instance_id: DaemonInstanceId::new(),
            runtime_id: RuntimeId::new(),
            runtime_id_persistence: RuntimeIdPersistence::Daemon,
            build_id: RuntimeBuildId::new("ctxmuxd/test").unwrap(),
            protocol_generation: PROTOCOL_VERSION,
            platform: "linux".to_owned(),
            arch: "x86_64".to_owned(),
            capabilities: std::collections::BTreeMap::from([("native.start".to_owned(), 1)]),
        }
    }
}

#[cfg(test)]
mod replay_tests {
    use ctxmux_protocol::{
        AttachedSnapshot, OutputChunk, OutputReplay, RunBackend, RunCapabilities, RunEvent,
        RunInfo, RunState, ServerFrame, encode_frame,
    };
    use futures_util::stream;
    use tokio_util::codec::LinesCodecError;

    use super::{ClientError, receive_replay};

    #[tokio::test]
    async fn terminal_seed_rejects_tail_eviction_at_any_replay_boundary() {
        for delivered in [0, 1] {
            let mut snapshot = snapshot(2);
            snapshot.terminal = ctxmux_protocol::TerminalContinuation::BasicVt {
                checkpoint: ctxmux_protocol::TerminalCheckpointHeader {
                    read_position: None,
                    run_id: snapshot.run.id,
                    through_byte: 0,
                    resize_revision: 0,
                    size: ctxmux_protocol::TerminalSize::default(),
                    restore_size: ctxmux_protocol::TerminalSize::default(),
                    restore_scrollback_rows: None,
                    resize_after_restore_bytes: 0,
                    restore_bytes: 2,
                },
                resizes: Vec::new(),
            };
            let mut frames = vec![Ok(encode_frame(&ServerFrame::TerminalCheckpointChunk {
                offset: 0,
                data: b"\x1bc".to_vec(),
            })
            .unwrap())];
            if delivered > 0 {
                frames.push(Ok(frame(OutputChunk {
                    start_byte: 0,
                    end_byte: 1,
                    data: b"x".to_vec(),
                })));
            }
            frames.push(Ok(encode_frame(&ServerFrame::ReplayWindow {
                first_available_byte: delivered + 1,
                latest_output_bytes: 2,
            })
            .unwrap()));
            let mut frames = stream::iter(frames);
            assert!(matches!(
                receive_replay(
                    &mut frames,
                    0,
                    &mut snapshot,
                    super::TerminalSeedLimits::default()
                )
                .await,
                Err(ClientError::ProtocolContractViolation(
                    "terminal checkpoint original tail was evicted during replay"
                ))
            ));
        }
    }

    fn terminal_snapshot(restore_bytes: u64) -> AttachedSnapshot {
        let mut snapshot = snapshot(0);
        snapshot.terminal = ctxmux_protocol::TerminalContinuation::BasicVt {
            checkpoint: ctxmux_protocol::TerminalCheckpointHeader {
                read_position: None,
                run_id: snapshot.run.id,
                through_byte: 0,
                resize_revision: 0,
                size: ctxmux_protocol::TerminalSize::default(),
                restore_size: ctxmux_protocol::TerminalSize::default(),
                restore_scrollback_rows: None,
                resize_after_restore_bytes: 0,
                restore_bytes,
            },
            resizes: Vec::new(),
        };
        snapshot
    }

    #[tokio::test]
    async fn valid_large_seed_is_local_policy_pressure_but_bad_identity_still_violates_contract() {
        let bytes = super::TerminalSeedLimits::default().restore_bytes + 1;
        let mut snapshot = terminal_snapshot(bytes);
        let mut no_body = stream::poll_fn(
            |_| -> std::task::Poll<Option<Result<String, LinesCodecError>>> {
                panic!("refusal must precede body reads and allocation")
            },
        );
        assert!(
            matches!(receive_replay(&mut no_body, 0, &mut snapshot, super::TerminalSeedLimits::default()).await,
            Err(ClientError::TerminalSeedResource(super::TerminalSeedResourceError::RestoreLimit {
                requested_bytes, limit_bytes,
            })) if requested_bytes == bytes && limit_bytes + 1 == bytes)
        );
        assert_eq!(snapshot.terminal_restore.capacity(), 0);
        if let ctxmux_protocol::TerminalContinuation::BasicVt { checkpoint, .. } =
            &mut snapshot.terminal
        {
            checkpoint.run_id = ctxmux_protocol::RunId::new();
        }
        assert!(matches!(
            receive_replay(
                &mut no_body,
                0,
                &mut snapshot,
                super::TerminalSeedLimits::default()
            )
            .await,
            Err(ClientError::ProtocolContractViolation(
                "invalid terminal checkpoint fence"
            ))
        ));
        assert_eq!(snapshot.terminal_restore.capacity(), 0);
    }

    #[tokio::test]
    async fn explicitly_funded_large_seed_assembles_every_ordered_binary_byte() {
        let bytes = super::TerminalSeedLimits::default().restore_bytes + 1;
        let mut snapshot = terminal_snapshot(bytes);
        // Representative multi-frame opaque bytes, not a production capacity.
        let mut frames = stream::iter((0..bytes).step_by(256 * 1024).map(|offset| {
            let count = usize::try_from((bytes - offset).min(256 * 1024)).expect("chunk length");
            let data = (0_u8..=255).cycle().take(count).collect();
            Ok(
                encode_frame(&ServerFrame::TerminalCheckpointChunk { offset, data })
                    .expect("seed chunk"),
            )
        }));
        receive_replay(
            &mut frames,
            0,
            &mut snapshot,
            super::TerminalSeedLimits {
                restore_bytes: bytes,
            },
        )
        .await
        .expect("configured valid seed above historical default");
        assert_eq!(snapshot.terminal_restore.len() as u64, bytes);
        assert!(
            snapshot
                .terminal_restore
                .iter()
                .copied()
                .eq((0_u8..=255).cycle().take(usize::try_from(bytes).unwrap()))
        );
    }

    #[tokio::test]
    async fn raw_replay_keeps_the_explicit_newer_retained_window() {
        let mut snapshot = snapshot(2);
        let mut frames = stream::iter([
            Ok(encode_frame(&ServerFrame::ReplayWindow {
                first_available_byte: 1,
                latest_output_bytes: 2,
            })
            .unwrap()),
            Ok(frame(OutputChunk {
                start_byte: 1,
                end_byte: 2,
                data: b"y".to_vec(),
            })),
        ]);
        receive_replay(
            &mut frames,
            0,
            &mut snapshot,
            super::TerminalSeedLimits::default(),
        )
        .await
        .unwrap();
        assert!(snapshot.replay.truncated);
        assert_eq!(snapshot.replay.first_available_byte, 1);
        assert_eq!(snapshot.replay.chunks[0].data, b"y");
    }

    #[tokio::test]
    async fn replay_accepts_the_exact_advertised_byte_boundary() {
        let mut snapshot = snapshot(2);
        let mut frames = stream::iter([Ok(frame(OutputChunk {
            start_byte: 0,
            end_byte: 2,
            data: vec![0, 255],
        }))]);

        receive_replay(
            &mut frames,
            0,
            &mut snapshot,
            super::TerminalSeedLimits::default(),
        )
        .await
        .expect("accept exact replay boundary");
        assert_eq!(snapshot.replay.chunks[0].end_byte, 2);
    }

    #[tokio::test]
    async fn replay_rejects_overshoot_non_progress_and_eof() {
        for (label, chunk) in [
            (
                "overshoot",
                OutputChunk {
                    start_byte: 0,
                    end_byte: 2,
                    data: vec![1, 2],
                },
            ),
            (
                "non-progress",
                OutputChunk {
                    start_byte: 0,
                    end_byte: 0,
                    data: Vec::new(),
                },
            ),
        ] {
            let mut snapshot = snapshot(1);
            let mut frames = stream::iter([Ok(frame(chunk))]);
            assert!(
                matches!(
                    receive_replay(
                        &mut frames,
                        0,
                        &mut snapshot,
                        super::TerminalSeedLimits::default()
                    )
                    .await,
                    Err(ClientError::UnexpectedFrame(
                        "expected ordered replay output"
                    ))
                ),
                "{label} must fail closed"
            );
            assert!(snapshot.replay.chunks.is_empty(), "{label} was appended");
        }

        let mut snapshot = snapshot(1);
        let mut eof = stream::empty::<Result<String, LinesCodecError>>();
        assert!(matches!(
            receive_replay(
                &mut eof,
                0,
                &mut snapshot,
                super::TerminalSeedLimits::default()
            )
            .await,
            Err(ClientError::Closed)
        ));
    }

    fn frame(chunk: OutputChunk) -> String {
        encode_frame(&ServerFrame::Event {
            event: RunEvent::Output {
                chunk,
                terminal_query_end_bytes: None,
                terminal_reply_projection: None,
            },
        })
        .expect("encode replay fixture")
    }

    fn snapshot(latest_output_bytes: u64) -> AttachedSnapshot {
        AttachedSnapshot {
            run: RunInfo {
                id: ctxmux_protocol::RunId::new(),
                spec: None,
                lineage: None,
                backend: RunBackend::Native,
                capabilities: RunCapabilities::NATIVE,
                pid: None,
                state: RunState::Running,
                latest_output_bytes,
                durable_output_bytes: None,
                first_available_byte: 0,
                attachments: 1,
                applied_input_bytes: Some(0),
                current_size: None,
                native_service: None,
            },
            terminal: ctxmux_protocol::TerminalContinuation::NotRequested,
            terminal_restore: Vec::new(),
            terminal_default_colors: None,
            resize_revision: 0,
            replay: OutputReplay {
                chunks: Vec::new(),
                first_available_byte: 0,
                latest_output_bytes,
                truncated: false,
            },
        }
    }
}
