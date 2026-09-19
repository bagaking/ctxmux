//! Input-only connection: no replay, event subscription or output-view lifetime.
use super::command_connection::{
    PendingAdmissions, PendingResults, observe_command_id, queue_input_admission,
    send_command_result,
};
use super::{
    ConnectionError, RunManager, UpgradeRequestAdmission, UpgradeRequestPermit,
    control_not_applied, invalid_request, receive, send, send_capped, upgrade_retry_error,
};
use ctxmux_protocol::{ClientFrame, ControlOutcome, RunId, ServerFrame};
use futures_util::StreamExt;
use std::sync::Arc;
use tokio::net::UnixStream;
use tokio_util::codec::{Framed, LinesCodec};

pub(super) async fn handle(
    mut wire: Framed<UnixStream, LinesCodec>,
    manager: Arc<RunManager>,
    id: RunId,
    request_permit: UpgradeRequestPermit,
) -> Result<(), ConnectionError> {
    let (_archive, run) = match manager.pin_for_read(id).await {
        Ok((run, archive)) => (archive, run),
        Err(error) => {
            send(&mut wire, &ServerFrame::Error { error }).await?;
            return Ok(());
        }
    };
    // This is a native input capability, not a writable tmux projection.
    if let Err(error) = run.native_control() {
        send(&mut wire, &ServerFrame::Error { error }).await?;
        return Ok(());
    }
    if !send_capped(&mut wire, &ServerFrame::InputOpened { run: run.info() }).await? {
        return Ok(());
    }
    drop(request_permit);
    let mut results = PendingResults::new();
    let mut admissions = PendingAdmissions::new();
    let mut last_command_id = None;
    let mut terminal = false;
    loop {
        // Register before state-check so a cold caller needs no later input,
        // status or output subscription to release an already-terminal wire.
        let notified = run.terminal_visible.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        terminal |= !run.is_running();
        if terminal && admissions.is_empty() && results.is_empty() {
            return Ok(());
        }
        tokio::select! {
            Some(completed) = results.next(), if !results.is_empty() => {
                send_command_result(&mut wire, completed.command_id, completed.outcome).await?;
                drop(completed.permit);
            }
            admitted = async { admissions.front_mut().expect("nonempty admission queue").future.as_mut().await }, if !admissions.is_empty() => {
                admissions.pop_front();
                results.push(admitted.result);
            }
            () = &mut notified, if !terminal => {}
            incoming = receive(&mut wire), if !terminal => {
                let Some(frame) = incoming? else { return Ok(()); };
                let ClientFrame::Input { command_id, data } = frame else {
                    send(&mut wire, &invalid_request("only Input frames are valid on an input channel")).await?;
                    return Ok(());
                };
                if let Err(error) = observe_command_id(&mut last_command_id, command_id) {
                    send(&mut wire, &ServerFrame::Error { error }).await?; return Ok(());
                }
                let permit = match manager.upgrade_requests.admit() {
                    UpgradeRequestAdmission::Execute(permit) => permit,
                    UpgradeRequestAdmission::Retry(permit) => {
                        send_command_result(&mut wire, command_id, ControlOutcome::Rejected { failure: control_not_applied(upgrade_retry_error()) }).await?;
                        drop(permit); continue;
                    }
                    UpgradeRequestAdmission::Sealed => return Ok(()),
                };
                if let Err(failure) = queue_input_admission(&run, &mut admissions, command_id, data, permit) {
                    send_command_result(&mut wire, command_id, ControlOutcome::Rejected { failure }).await?;
                }
            }
        }
    }
}
