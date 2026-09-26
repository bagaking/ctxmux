//! Authority and settlement for host clipboard effects. Never touches a PTY
//! input queue or a system clipboard.

use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
};

use ctxmux_protocol::{
    ClientFrame, ClipboardAction, ClipboardKey, ClipboardOutcome, ClipboardRange, ErrorCode,
    ProtocolError, Response, RunId, ServerFrame,
};
use serde::{Deserialize, Serialize};
use tokio::{net::UnixStream, sync::Notify};
use tokio_util::codec::{Framed, LinesCodec};

use crate::{
    ConnectionError, RunManager, UpgradeRequestAdmission, UpgradeRequestPermit, invalid_request,
    mutex_lock, receive,
    resources::{ByteBudget, BytePermit},
    send,
};

pub(crate) struct ClipboardOwner {
    key: ClipboardKey,
    budget: ByteBudget,
    state: Mutex<State>,
    changed: Notify,
}

#[derive(Default)]
struct State {
    live_after: Option<u64>,
    pending: VecDeque<Pending>,
    offered: Option<ClipboardRange>,
    receipts: VecDeque<Receipt>,
    lost_through: u64,
    capture_failed: bool,
    closed: bool,
}

struct Pending {
    action: ClipboardAction,
    receipt: BytePermit,
    payload: BytePermit,
}

struct Receipt {
    range: ClipboardRange,
    outcome: ClipboardOutcome,
    _permit: BytePermit,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ClipboardHandoff {
    key: ClipboardKey,
    lost_through: u64,
    receipts: Vec<(ClipboardRange, ClipboardOutcome)>,
}

impl ClipboardHandoff {
    pub(crate) fn restore_closed(
        self,
        budget: ByteBudget,
        through: u64,
    ) -> Result<std::sync::Arc<ClipboardOwner>, ProtocolError> {
        let owner = self.restore(budget, through)?;
        owner.close_run();
        Ok(std::sync::Arc::new(owner))
    }

    pub(crate) fn restore(
        self,
        budget: ByteBudget,
        output_head: u64,
    ) -> Result<ClipboardOwner, ProtocolError> {
        let invalid = || {
            ProtocolError::new(
                ErrorCode::BackendUnavailable,
                "invalid original clipboard handoff receipts",
            )
        };
        if !self.key.is_valid() || self.lost_through > output_head {
            return Err(invalid());
        }
        let mut state = State {
            lost_through: self.lost_through,
            ..State::default()
        };
        let mut previous = 0;
        for (range, outcome) in self.receipts {
            if range.start_byte < previous
                || range.start_byte >= range.end_byte
                || range.end_byte > output_head
            {
                return Err(invalid());
            }
            previous = range.end_byte;
            let permit = budget
                .reserve(std::mem::size_of::<Receipt>())
                .ok_or_else(|| {
                    ProtocolError::new(
                        ErrorCode::RunCapacity,
                        "clipboard handoff exceeds owner funding",
                    )
                })?;
            state.receipts.push_back(Receipt {
                range,
                outcome,
                _permit: permit,
            });
        }
        Ok(ClipboardOwner {
            key: self.key,
            budget,
            state: Mutex::new(state),
            changed: Notify::new(),
        })
    }
}

impl ClipboardOwner {
    pub(crate) fn new(key: ClipboardKey, budget: ByteBudget) -> Self {
        Self {
            key,
            budget,
            state: Mutex::default(),
            changed: Notify::new(),
        }
    }

    pub(crate) fn authorize(&self, key: ClipboardKey) -> Result<(), ProtocolError> {
        if self.key == key {
            Ok(())
        } else {
            Err(unauthorized())
        }
    }

    pub(crate) fn is_open(&self) -> bool {
        mutex_lock(&self.state).live_after.is_some()
    }

    fn open(&self, after: u64) -> Result<Lease<'_>, ProtocolError> {
        let mut state = mutex_lock(&self.state);
        if state.closed {
            return Err(ProtocolError::new(
                ErrorCode::InvalidRunState,
                "clipboard Run has exited",
            ));
        }
        if state.live_after.is_some() {
            return Err(ProtocolError::new(
                ErrorCode::ClipboardBusy,
                "clipboard consumer already connected",
            ));
        }
        state.live_after = Some(after);
        Ok(Lease(self))
    }

    pub(crate) fn record(&self, action: ClipboardAction) {
        let mut state = mutex_lock(&self.state);
        if state
            .live_after
            .is_none_or(|after| action.range.start_byte < after)
        {
            return;
        }
        let body_bytes = action.selection.capacity()
            + action.encoded.capacity()
            + std::mem::size_of::<Pending>()
            - std::mem::size_of::<Receipt>();
        let permits = (!state.capture_failed)
            .then(|| state.reserve(&self.budget, body_bytes))
            .flatten();
        let Some((receipt, payload)) = permits else {
            state.capture_failed = true;
            state.lost_through = state.lost_through.max(action.range.end_byte);
            self.changed.notify_one();
            return;
        };
        state.pending.push_back(Pending {
            action,
            receipt,
            payload,
        });
        self.changed.notify_one();
    }

    pub(crate) fn observe(
        &self,
        id: RunId,
        range: ClipboardRange,
    ) -> Result<Response, ProtocolError> {
        if range.start_byte >= range.end_byte {
            return Err(ProtocolError::new(
                ErrorCode::InvalidRequest,
                "invalid clipboard range",
            ));
        }
        let state = mutex_lock(&self.state);
        let outcome = state
            .receipts
            .iter()
            .find(|receipt| receipt.range == range && state.offered != Some(range))
            .map(|receipt| receipt.outcome);
        Ok(Response::ClipboardReceipt {
            id,
            range,
            outcome,
            lost_through_byte: state.lost_through,
        })
    }

    pub(crate) fn handoff(&self) -> ClipboardHandoff {
        let state = mutex_lock(&self.state);
        let receipts = state
            .receipts
            .iter()
            .map(|receipt| (receipt.range, receipt.outcome))
            .chain(
                state
                    .pending
                    .iter()
                    .map(|entry| (entry.action.range, ClipboardOutcome::NotApplied)),
            )
            .collect();
        ClipboardHandoff {
            key: self.key,
            lost_through: state.lost_through,
            receipts,
        }
    }

    pub(crate) fn close_run(&self) {
        mutex_lock(&self.state).closed = true;
        self.changed.notify_one();
    }
}

impl State {
    fn reserve(&mut self, budget: &ByteBudget, body: usize) -> Option<(BytePermit, BytePermit)> {
        loop {
            if let Some(permits) = budget
                .reserve(std::mem::size_of::<Receipt>())
                .zip(budget.reserve(body))
            {
                return Some(permits);
            }
            // Receipt loss must never rewrite an uncertain effect as a clean
            // retry. Keep exact unknown ranges; known retired receipts expose a gap.
            let index = self
                .receipts
                .iter()
                .position(|receipt| receipt.outcome != ClipboardOutcome::Unknown)?;
            let retired = self.receipts.remove(index)?;
            self.lost_through = self.lost_through.max(retired.range.end_byte);
        }
    }
}

struct Lease<'a>(&'a ClipboardOwner);

impl Lease<'_> {
    fn claim(&self) -> Option<(ClipboardAction, BytePermit)> {
        let mut state = mutex_lock(&self.0.state);
        let Pending {
            action,
            receipt,
            payload,
        } = state.pending.pop_front()?;
        state.offered = Some(action.range);
        // Once selected for delivery, even a failed send is ambiguous to the
        // next connection. The exact original range is never offered again.
        state.receipts.push_back(Receipt {
            range: action.range,
            outcome: ClipboardOutcome::Unknown,
            _permit: receipt,
        });
        Some((action, payload))
    }

    fn settle(&self, range: ClipboardRange, outcome: ClipboardOutcome) -> bool {
        let mut state = mutex_lock(&self.0.state);
        if state.offered != Some(range) {
            return false;
        }
        let receipt = state
            .receipts
            .back_mut()
            .expect("offered action has an original receipt");
        receipt.outcome = outcome;
        state.offered = None;
        true
    }
}

impl Drop for Lease<'_> {
    fn drop(&mut self) {
        let mut state = mutex_lock(&self.0.state);
        state.live_after = None;
        state.offered = None;
        state.capture_failed = false;
        while let Some(Pending {
            action, receipt, ..
        }) = state.pending.pop_front()
        {
            state.receipts.push_back(Receipt {
                range: action.range,
                outcome: ClipboardOutcome::NotApplied,
                _permit: receipt,
            });
        }
    }
}

pub(crate) fn unauthorized() -> ProtocolError {
    ProtocolError::new(
        ErrorCode::ClipboardUnauthorized,
        "no matching live clipboard authority",
    )
}

pub(crate) async fn handle(
    mut wire: Framed<UnixStream, LinesCodec>,
    manager: Arc<RunManager>,
    id: RunId,
    key: ClipboardKey,
    request: UpgradeRequestPermit,
) -> Result<(), ConnectionError> {
    let run = match manager.pin(id) {
        Ok(run) => run,
        Err(error) => return send(&mut wire, &ServerFrame::Error { error }).await,
    };
    let opening = run
        .clipboard
        .as_ref()
        .ok_or_else(unauthorized)
        .and_then(|owner| {
            owner.authorize(key)?;
            let output = run.try_owner(&run.output).ok_or_else(|| {
                ProtocolError::new(
                    ErrorCode::ControlBackpressure,
                    "terminal output owner is busy",
                )
            })?;
            let cut = output.latest_output_bytes();
            Ok((cut, owner.open(cut)?))
        });
    let (through_byte, lease) = match opening {
        Ok(opening) => opening,
        Err(error) => return send(&mut wire, &ServerFrame::Error { error }).await,
    };
    drop(request);
    send(
        &mut wire,
        &ServerFrame::ClipboardOpened { id, through_byte },
    )
    .await?;
    loop {
        let claim = match manager.upgrade_requests.admit() {
            UpgradeRequestAdmission::Execute(_permit) => lease.claim(),
            UpgradeRequestAdmission::Retry(_) | UpgradeRequestAdmission::Sealed => return Ok(()),
        };
        let Some((action, payload)) = claim else {
            let (closed, capture_failed) = {
                let state = mutex_lock(&lease.0.state);
                (state.closed, state.capture_failed)
            };
            if capture_failed {
                let error = ProtocolError::new(
                    ErrorCode::ControlBackpressure,
                    "clipboard action retention is exhausted",
                );
                return send(&mut wire, &ServerFrame::Error { error }).await;
            }
            if closed {
                return Ok(());
            }
            tokio::select! {
                () = lease.0.changed.notified() => continue,
                frame = receive(&mut wire) => {
                    if frame?.is_some() {
                        send(&mut wire, &invalid_request("no outstanding clipboard action")).await?;
                    }
                    return Ok(());
                }
            }
        };
        let range = action.range;
        send(&mut wire, &ServerFrame::ClipboardAction { action }).await?;
        drop(payload);
        let Some(ClientFrame::ClipboardDisposition {
            range: reported,
            outcome,
        }) = receive(&mut wire).await?
        else {
            return Ok(());
        };
        let settled = match manager.upgrade_requests.admit() {
            UpgradeRequestAdmission::Execute(_permit) => {
                reported == range && lease.settle(range, outcome)
            }
            UpgradeRequestAdmission::Retry(_) | UpgradeRequestAdmission::Sealed => return Ok(()),
        };
        if !settled {
            return send(
                &mut wire,
                &invalid_request("clipboard disposition range does not match"),
            )
            .await;
        }
        send(&mut wire, &ServerFrame::ClipboardSettled { range, outcome }).await?;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pressure_preserves_unknown_and_allows_a_fresh_output_cut() {
        let key = ClipboardKey::random();
        let id = RunId::new();
        let budget = ByteBudget::new(
            (std::mem::size_of::<Pending>() + std::mem::size_of::<Receipt>() + 8) as u64,
        );
        let owner = ClipboardOwner::new(key, budget);
        let action = |start_byte, encoded: String| ClipboardAction {
            range: ClipboardRange {
                start_byte,
                end_byte: start_byte + 10,
            },
            selection: String::new(),
            encoded,
        };
        let first = action(1, "YQ==".to_owned());
        let second = action(11, "Yg==".to_owned());
        let lease = owner.open(1).unwrap();
        owner.record(first.clone());
        let (offered, payload) = lease.claim().unwrap();
        assert_eq!(offered, first);
        drop(payload);
        drop(lease);

        let lease = owner.open(11).unwrap();
        owner.record(action(11, "x".repeat(1024)));
        assert!(lease.claim().is_none());
        assert!(mutex_lock(&owner.state).capture_failed);
        assert!(matches!(
            owner.observe(id, first.range).unwrap(),
            Response::ClipboardReceipt {
                outcome: Some(ClipboardOutcome::Unknown),
                lost_through_byte: 21,
                ..
            },
        ));
        drop(lease);

        let lease = owner.open(21).unwrap();
        owner.record(second);
        assert!(lease.claim().is_none());
        owner.record(action(21, "Yw==".to_owned()));
        assert_eq!(lease.claim().unwrap().0.range.start_byte, 21);
    }
}
