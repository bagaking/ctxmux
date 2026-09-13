//! Input-only public surface on the existing correlated reader/writer owner.
use crate::{Attachment, AttachmentControlAccepted, ClientError, InputReceipt, Wire};
use ctxmux_protocol::{RunInfo, RuntimeIdentity};

/// One Run's input wire, independent of output subscriptions and views.
pub struct InputChannel {
    connection: Attachment,
    snapshot: RunInfo,
    runtime: RuntimeIdentity,
}
impl InputChannel {
    pub(super) fn new(wire: Wire, snapshot: RunInfo, runtime: RuntimeIdentity) -> Self {
        Self {
            connection: Attachment::input_only(wire),
            snapshot,
            runtime,
        }
    }
    /// Exact Run facts returned by this connection's opening.
    #[must_use]
    pub fn snapshot(&self) -> &RunInfo {
        &self.snapshot
    }
    /// The original Hello identity on this connection.
    #[must_use]
    pub fn runtime(&self) -> &RuntimeIdentity {
        &self.runtime
    }
    /// Issue one Input on the existing ordered command owner.
    ///
    /// # Errors
    /// Returns local not-applied or the original accepted/rejected/unknown result.
    pub async fn input(
        &self,
        data: Vec<u8>,
    ) -> Result<AttachmentControlAccepted<InputReceipt>, ClientError> {
        self.connection.input(data).await
    }
    /// Observe local capacity without retaining data or reserving admission.
    /// Dropping this future cancels only its unsent capacity wait.
    ///
    /// # Errors
    /// Returns not-applied when closed or the length cannot fit a legal frame.
    pub async fn wait_writable(&self, byte_length: usize) -> Result<(), ClientError> {
        self.connection.wait_input_writable(byte_length).await
    }
    /// Close this wire without stopping its Run or replaying unresolved input.
    pub fn close(&self) {
        self.connection.close_input();
    }
    /// Wait for this wire's terminal, local or transport close.
    pub async fn closed(&self) {
        self.connection.input_closed().await;
    }
}
