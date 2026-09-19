//! Existing correlated command admission/result nodes shared by live wires.
use super::{ConnectionError, ControlResult, Run, UpgradeRequestPermit, control_not_applied, send};
use ctxmux_protocol::{AttachmentCommandId, ControlOutcome, ErrorCode, ProtocolError, ServerFrame};
use futures_util::{FutureExt, future::BoxFuture, stream::FuturesUnordered};
use std::{collections::VecDeque, future::Future, sync::Arc};
use tokio::net::UnixStream;
use tokio_util::codec::{Framed, LinesCodec};

pub(super) struct CompletedCommand {
    pub(super) command_id: AttachmentCommandId,
    pub(super) outcome: ControlOutcome,
    pub(super) permit: Option<UpgradeRequestPermit>,
    pub(super) is_stop: bool,
}

pub(super) type PendingResult = BoxFuture<'static, CompletedCommand>;
pub(super) type PendingResults = FuturesUnordered<PendingResult>;
// Only the front admission is polled. Receiving later frames stays responsive,
// but no later command can overtake an unadmitted earlier frame. Receipt waits
// become independent futures as soon as the daemon queue owns the command.
pub(super) struct AdmissionFinished {
    pub(super) result: PendingResult,
}
pub(super) struct PendingAdmission {
    pub(super) command_id: AttachmentCommandId,
    pub(super) is_stop: bool,
    pub(super) future: BoxFuture<'static, AdmissionFinished>,
}
pub(super) type PendingAdmissions = VecDeque<PendingAdmission>;

#[derive(Clone, Copy)]
pub(super) enum AdmissionKind {
    Input,
    ResizeOrSignal,
    Stop,
}

pub(super) fn pending_result<F>(
    command_id: AttachmentCommandId,
    permit: Option<UpgradeRequestPermit>,
    result: F,
    is_stop: bool,
) -> AdmissionFinished
where
    F: Future<Output = ControlResult> + Send + 'static,
{
    AdmissionFinished {
        result: async move {
            CompletedCommand {
                command_id,
                outcome: outcome(result.await),
                permit,
                is_stop,
            }
        }
        .boxed(),
    }
}

pub(super) fn push_admission<F>(
    run: &Run,
    admissions: &mut PendingAdmissions,
    command_id: AttachmentCommandId,
    kind: AdmissionKind,
    future: F,
) -> Result<(), ctxmux_protocol::ControlFailure>
where
    F: Future<Output = AdmissionFinished> + Send + 'static,
{
    // Charge the concrete future state and both erased future handles. PTY/
    // allocator and FuturesUnordered bookkeeping remain separately measured RSS.
    let bytes = std::mem::size_of_val(&future)
        + std::mem::size_of::<crate::resources::BytePermit>()
        + std::mem::size_of::<PendingAdmission>()
        + std::mem::size_of::<PendingResult>();
    let control = run.native_control().map_err(control_not_applied)?;
    let memory = match kind {
        AdmissionKind::Input => control.reserve_input_memory(bytes),
        AdmissionKind::ResizeOrSignal | AdmissionKind::Stop => {
            control.reserve_lifecycle_memory(bytes)
        }
    }
    .ok_or_else(|| {
        control_not_applied(ProtocolError::new(
            ErrorCode::ControlBackpressure,
            "daemon command admission-memory budget is full",
        ))
    })?;
    admissions.push_back(PendingAdmission {
        command_id,
        is_stop: matches!(kind, AdmissionKind::Stop),
        future: async move {
            let admission = future.await;
            AdmissionFinished {
                result: async move {
                    let result = admission.result.await;
                    drop(memory);
                    result
                }
                .boxed(),
            }
        }
        .boxed(),
    });
    Ok(())
}

pub(super) fn queue_input_admission(
    run: &Arc<Run>,
    admissions: &mut PendingAdmissions,
    command_id: AttachmentCommandId,
    data: Vec<u8>,
    permit: UpgradeRequestPermit,
) -> Result<(), ctxmux_protocol::ControlFailure> {
    let control = run.native_control().map_err(control_not_applied)?.clone();
    let memory = control.reserve_input_payload(data.len()).ok_or_else(|| {
        control_not_applied(ProtocolError::new(
            ErrorCode::ControlBackpressure,
            "daemon command waiting-payload budget is full",
        ))
    })?;
    push_admission(
        run,
        admissions,
        command_id,
        AdmissionKind::Input,
        async move {
            match control.begin_input_async_funded(data, memory).await {
                Ok(pending) => pending_result(command_id, Some(permit), pending.resolve(), false),
                Err(failure) => pending_result(
                    command_id,
                    Some(permit),
                    futures_util::future::ready(Err(failure)),
                    false,
                ),
            }
        },
    )
}

pub(super) fn observe_command_id(
    last: &mut Option<AttachmentCommandId>,
    command_id: AttachmentCommandId,
) -> Result<(), ProtocolError> {
    let valid = last.map_or(command_id.get() == 1, |last| command_id.get() > last.get());
    if !valid {
        return Err(ProtocolError::new(
            ErrorCode::InvalidRequest,
            "connection command ids must start at 1 and then increase strictly",
        ));
    }
    *last = Some(command_id);
    Ok(())
}

fn outcome(result: ControlResult) -> ControlOutcome {
    match result {
        Ok(receipt) => ControlOutcome::Accepted { receipt },
        Err(failure) => ControlOutcome::Rejected { failure },
    }
}

pub(super) async fn send_command_result(
    wire: &mut Framed<UnixStream, LinesCodec>,
    command_id: AttachmentCommandId,
    outcome: ControlOutcome,
) -> Result<(), ConnectionError> {
    send(
        wire,
        &ServerFrame::CommandResult {
            command_id,
            outcome,
        },
    )
    .await
}
