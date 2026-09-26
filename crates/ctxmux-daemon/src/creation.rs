use std::{
    collections::{BTreeSet, HashMap, HashSet, VecDeque, hash_map::Entry, hash_map::RandomState},
    hash::{BuildHasher, Hasher},
    sync::{
        Arc, Condvar, Mutex, OnceLock, RwLock,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

use ctxmux_protocol::{
    CommandDisposition, ControlFailure, ControlReceipt, CreateOperationKey, ErrorCode,
    ForkFidelity, ForkPlan, ProtocolError, RunId, RunInfo, RunSpec, RunState, RunSummary,
    StopDisposition, StopOperationKey,
};
use serde::{Deserialize, Serialize};
use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard, OwnedSemaphorePermit, Semaphore, watch};

use super::{
    DetachedRunResources, Run, RunControl, STOP_ACK_TIMEOUT, TERMINAL_VISIBILITY_GRACE,
    control_not_applied, control_unknown, read_lock, write_lock,
};
use crate::ResourceLimits;
use crate::native_control::{ClosedInput, ControlResult, HandoffInputState, NativeControlOwner};
use crate::qualification_stats::{Gauge as QualificationGauge, QualificationStats};

const CREATION_STRIPES: usize = 64;
// Matches the pre-registered resource start concurrency while bounding only
// transient physical launch owners; this is not a public Run quota. The
// startup fd budget reserves descriptors for this many overlapping unpublished
// PTYs (see `fd_budget`), so it is shared rather than duplicated.
pub(crate) const MAX_CREATION_OWNER_SLOTS: usize = 8;
const CLEANUP_POLL: Duration = Duration::from_millis(20);

/// Total order of terminal state publication within one daemon incarnation.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) struct TerminalOrdinal(u64);

/// One short critical section that binds collection order to visible state.
///
/// A bare atomic counter is insufficient because a claimant can be descheduled
/// before it writes terminal `RunState`, allowing a later ordinal to publish
/// first. This owner never enters the Registry and therefore adds no
/// Run/control -> Registry lock edge.
#[derive(Clone, Default)]
pub(crate) struct TerminalPublicationOwner {
    next: Arc<Mutex<u64>>,
}

impl TerminalPublicationOwner {
    /// Restore one canonical historical terminal order before live publication.
    pub(crate) fn recover(&self, ordinal: &OnceLock<TerminalOrdinal>) {
        let mut next = self
            .next
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *next = next
            .checked_add(1)
            .expect("terminal ordinal does not overflow");
        ordinal
            .set(TerminalOrdinal(*next))
            .expect("one recovered Run receives one terminal ordinal");
    }

    /// Assign the ordinal and make the terminal state visible under one lock.
    ///
    /// Wait for the Run's state before taking the daemon-wide order lock.
    /// Keep that order lock until the state lock has been released so the
    /// next publication cannot become observable ahead of this one.
    pub(crate) fn publish(
        &self,
        ordinal: &OnceLock<TerminalOrdinal>,
        state: &Mutex<RunState>,
        terminal: RunState,
    ) {
        let mut state = state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut next = self
            .next
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *next = next
            .checked_add(1)
            .expect("terminal ordinal does not overflow");
        ordinal
            .set(TerminalOrdinal(*next))
            .expect("one Run publishes terminal state once");
        *state = terminal;
        drop(state);
    }
}

/// Bounded shutdown ownership for short-lived physical Run creation threads.
///
/// This is deliberately not an executor or queue. A flight starts only after
/// its creation key is known to be unbound, and its guard follows that one OS
/// thread until launch and publication finish even if the requester cancels.
#[derive(Clone)]
pub(crate) struct CreationFlightOwner {
    inner: Arc<CreationFlightInner>,
    qualification_stats: QualificationStats,
}

struct CreationFlightInner {
    state: Mutex<CreationFlightState>,
    drained: Condvar,
    admission: Arc<Semaphore>,
}

struct CreationFlightState {
    accepting: bool,
    active: usize,
}

#[must_use = "dropping the flight releases shutdown ownership"]
pub(crate) struct CreationFlight {
    inner: Arc<CreationFlightInner>,
    admission: Option<OwnedSemaphorePermit>,
    qualification_stats: QualificationStats,
}

impl Default for CreationFlightOwner {
    fn default() -> Self {
        Self::with_stats(QualificationStats::default())
    }
}

impl CreationFlightOwner {
    pub(crate) fn with_stats(qualification_stats: QualificationStats) -> Self {
        Self::with_slots(qualification_stats, MAX_CREATION_OWNER_SLOTS)
    }

    pub(crate) fn with_slots(qualification_stats: QualificationStats, slots: usize) -> Self {
        Self {
            inner: Arc::new(CreationFlightInner {
                state: Mutex::new(CreationFlightState {
                    accepting: true,
                    active: 0,
                }),
                drained: Condvar::new(),
                admission: Arc::new(Semaphore::new(slots)),
            }),
            qualification_stats,
        }
    }
    /// Wait asynchronously for one creation-thread admission slot.
    ///
    /// Cancellation while waiting releases no flight because none exists yet.
    /// Closing admission during shutdown wakes queued waiters with `None`. The
    /// separate cleanup reservation is the physical-overlap SSOT across active
    /// native or tmux publication and transferred cleanup.
    pub(crate) async fn acquire_admission(&self) -> Option<OwnedSemaphorePermit> {
        Arc::clone(&self.inner.admission).acquire_owned().await.ok()
    }

    #[cfg(test)]
    pub(crate) fn begin_test(&self) -> Option<CreationFlight> {
        let admission = Arc::clone(&self.inner.admission).try_acquire_owned().ok()?;
        self.try_begin(admission)
    }

    /// Linearize one admitted launch against the shutdown fence.
    pub(crate) fn try_begin(&self, admission: OwnedSemaphorePermit) -> Option<CreationFlight> {
        let mut state = self
            .inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !state.accepting {
            return None;
        }
        state.active = state
            .active
            .checked_add(1)
            .expect("active creation flight count does not overflow");
        self.qualification_stats
            .set(QualificationGauge::CreationFlights, state.active);
        Some(CreationFlight {
            inner: Arc::clone(&self.inner),
            admission: Some(admission),
            qualification_stats: self.qualification_stats.clone(),
        })
    }

    /// Reject future unique launches while allowing retained-key lookups.
    pub(crate) fn fence(&self) {
        let mut state = self
            .inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.accepting = false;
        self.inner.admission.close();
    }

    #[cfg(test)]
    pub(crate) fn is_fenced(&self) -> bool {
        !self
            .inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .accepting
    }

    #[cfg(test)]
    pub(crate) fn active_count(&self) -> usize {
        self.inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .active
    }

    #[cfg(test)]
    pub(crate) fn available_admission(&self) -> usize {
        self.inner.admission.available_permits()
    }

    /// Wait for already-owned creation threads within the caller's deadline.
    pub(crate) fn wait_until(&self, deadline: Instant) -> bool {
        let mut state = self
            .inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        while state.active != 0 {
            let now = Instant::now();
            if now >= deadline {
                return false;
            }
            let (next, timeout) = self
                .inner
                .drained
                .wait_timeout(state, deadline.saturating_duration_since(now))
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            state = next;
            if timeout.timed_out() && state.active != 0 {
                return false;
            }
        }
        true
    }
}

impl Drop for CreationFlight {
    fn drop(&mut self) {
        let mut state = self
            .inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        debug_assert!(state.active > 0);
        state.active = state
            .active
            .checked_sub(1)
            .expect("a creation flight releases exactly one active owner");
        self.qualification_stats
            .set(QualificationGauge::CreationFlights, state.active);
        // Return admission while the active-count lock is held, so a woken
        // waiter cannot increment before this flight has decremented.
        drop(self.admission.take());
        if state.active == 0 {
            self.inner.drained.notify_all();
        }
    }
}

/// Bounded daemon-private ownership for native and tmux physical overlap.
///
/// A reservation is taken before physical launch and counts active publication
/// work as well as transferred cleanup under one `owned` ceiling. On ordinary
/// completion it disappears with the publication owner; on unresolved native
/// rollback it becomes an exact-key fence, while unresolved tmux import keeps
/// an unkeyed cleanup entry. Both retain the Run until their Backend-local
/// child, reader, waiter, writer, and control cleanup are proven. This is
/// neither a public pending Run nor durable transaction state.
pub(crate) struct UnpublishedCleanupOwner {
    inner: Arc<UnpublishedCleanupInner>,
    qualification_stats: QualificationStats,
}

#[derive(Default)]
struct UnpublishedCleanupInner {
    max_owned: usize,
    state: Mutex<UnpublishedCleanupState>,
}

#[derive(Default)]
struct UnpublishedCleanupState {
    owned: usize,
    entries: HashMap<CreateOperationKey, PendingCleanupOwners>,
    tmux_entries: Vec<TmuxCleanupEntry>,
}

struct PendingCleanupOwners {
    request: CreationRequest,
    owners: Vec<UnpublishedCleanupEntry>,
}

struct UnpublishedCleanupEntry {
    run: Arc<Run>,
    transfer_reason: String,
}

struct TmuxCleanupEntry {
    run: Arc<Run>,
    transfer_reason: String,
}

#[must_use = "dropping the reservation releases unpublished-cleanup capacity"]
pub(crate) struct UnpublishedCleanupReservation {
    inner: Arc<UnpublishedCleanupInner>,
    operation_key: Option<CreateOperationKey>,
    qualification_stats: QualificationStats,
}

#[must_use = "dropping the reservation releases tmux cleanup capacity"]
pub(crate) struct TmuxCleanupReservation {
    inner: Arc<UnpublishedCleanupInner>,
    active: bool,
    qualification_stats: QualificationStats,
}

/// Armed ownership for one native Run that has started but is not published.
///
/// Creation arms this owner immediately after spawn and native-control
/// construction. The persistent publication owner keeps this value across its
/// durable decision: unknown or committed publication retains it intact, while
/// proven rollback permits cleanup. Other panic and owner-unwind paths request
/// cleanup and transfer the exact Run, request, key, and physical-overlap
/// reservation until full cleanup is proven. `Drop` never waits for cleanup or
/// reap completion.
#[must_use = "a started Run must be published or transferred for cleanup"]
pub(crate) struct PendingPublication {
    request: Option<CreationRequest>,
    run: Option<Arc<Run>>,
    cleanup_reservation: Option<UnpublishedCleanupReservation>,
}

impl UnpublishedCleanupOwner {
    pub(crate) fn with_stats(qualification_stats: QualificationStats) -> Self {
        Self::with_slots(qualification_stats, MAX_CREATION_OWNER_SLOTS)
    }

    pub(crate) fn with_slots(qualification_stats: QualificationStats, slots: usize) -> Self {
        Self {
            inner: Arc::new(UnpublishedCleanupInner {
                max_owned: slots,
                state: Mutex::default(),
            }),
            qualification_stats,
        }
    }

    /// Resolve an existing exact-key fence before launch admission can wait.
    pub(crate) fn resolve_fence(
        &self,
        operation_key: &CreateOperationKey,
        request: &CreationRequest,
    ) -> Result<(), ProtocolError> {
        let mut state = self
            .inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        prune_reaped(&mut state);
        sync_cleanup_stats(&self.qualification_stats, &state);
        if let Some(fence) = state.entries.get(operation_key) {
            return Err(if fence.request == *request {
                ProtocolError::new(
                    ErrorCode::BackendUnavailable,
                    "Run creation is fenced while unpublished native owners remain active",
                )
            } else {
                ProtocolError::new(
                    ErrorCode::CreationConflict,
                    "Run creation operation key is fenced for a different request",
                )
            });
        }
        Ok(())
    }

    /// Retirement cannot overtake an original unpublished physical owner.
    pub(crate) fn require_no_fence(
        &self,
        operation_key: &CreateOperationKey,
    ) -> Result<(), ProtocolError> {
        let mut state = self
            .inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        prune_reaped(&mut state);
        sync_cleanup_stats(&self.qualification_stats, &state);
        if state.entries.contains_key(operation_key) {
            return Err(ProtocolError::new(
                ErrorCode::BackendUnavailable,
                "creation retirement is unknown while unpublished native owners remain active",
            ));
        }
        Ok(())
    }

    /// Reserve physical-overlap and rollback ownership after creation-flight
    /// admission but before a child or creation thread starts.
    pub(crate) fn reserve(
        &self,
        operation_key: &CreateOperationKey,
    ) -> Result<UnpublishedCleanupReservation, ProtocolError> {
        let mut state = self
            .inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        prune_reaped(&mut state);
        sync_cleanup_stats(&self.qualification_stats, &state);
        if state.owned >= self.inner.max_owned {
            return Err(ProtocolError::new(
                ErrorCode::BackendUnavailable,
                "Run publication cleanup capacity is exhausted",
            ));
        }
        state.owned += 1;
        sync_cleanup_stats(&self.qualification_stats, &state);
        Ok(UnpublishedCleanupReservation {
            inner: Arc::clone(&self.inner),
            operation_key: Some(operation_key.clone()),
            qualification_stats: self.qualification_stats.clone(),
        })
    }

    /// Reserve the same physical-overlap budget for an unkeyed tmux import.
    pub(crate) fn reserve_tmux(&self) -> Result<TmuxCleanupReservation, ProtocolError> {
        let mut state = self
            .inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        prune_reaped(&mut state);
        sync_cleanup_stats(&self.qualification_stats, &state);
        if state.owned >= self.inner.max_owned {
            return Err(ProtocolError::new(
                ErrorCode::BackendUnavailable,
                "Run publication cleanup capacity is exhausted",
            ));
        }
        state.owned += 1;
        sync_cleanup_stats(&self.qualification_stats, &state);
        Ok(TmuxCleanupReservation {
            inner: Arc::clone(&self.inner),
            active: true,
            qualification_stats: self.qualification_stats.clone(),
        })
    }

    /// Wait for transferred waiters only; active creation threads remain owned
    /// by `CreationFlightOwner` and must drain before this is called.
    pub(crate) fn wait_until(&self, deadline: Instant) -> Vec<String> {
        loop {
            let pending = self.prune_and_report();
            if pending.is_empty() || Instant::now() >= deadline {
                return pending;
            }
            thread::sleep(CLEANUP_POLL.min(deadline.saturating_duration_since(Instant::now())));
        }
    }

    fn prune_and_report(&self) -> Vec<String> {
        let mut state = self
            .inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut reaped = 0;
        let mut pending = Vec::new();
        for fence in state.entries.values_mut() {
            fence
                .owners
                .retain(|entry| match entry.run.unpublished_cleanup_result() {
                    Ok(()) => {
                        reaped += 1;
                        false
                    }
                    Err(current) => {
                        pending.push(format!(
                            "unpublished Run {} exact-key fence: {}; {}",
                            entry.run.id, entry.transfer_reason, current
                        ));
                        true
                    }
                });
        }
        state.entries.retain(|_, fence| !fence.owners.is_empty());
        state
            .tmux_entries
            .retain(|entry| match tmux_cleanup_result(entry) {
                Ok(()) => {
                    reaped += 1;
                    false
                }
                Err(current) => {
                    pending.push(format!(
                        "unpublished tmux Run {} cleanup: {}; {}",
                        entry.run.id, entry.transfer_reason, current
                    ));
                    true
                }
            });
        state.owned = state
            .owned
            .checked_sub(reaped)
            .expect("proven cleanups release only owned slots");
        sync_cleanup_stats(&self.qualification_stats, &state);
        pending.sort();
        pending
    }

    #[cfg(test)]
    pub(crate) fn unresolved_count(&self) -> usize {
        self.prune_and_report().len()
    }

    #[cfg(test)]
    pub(crate) fn owned_count(&self) -> usize {
        self.inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .owned
    }
}

fn prune_reaped(state: &mut UnpublishedCleanupState) {
    let mut reaped = 0;
    for fence in state.entries.values_mut() {
        let before = fence.owners.len();
        fence
            .owners
            .retain(|entry| entry.run.unpublished_cleanup_result().is_err());
        reaped += before - fence.owners.len();
    }
    state.entries.retain(|_, fence| !fence.owners.is_empty());
    let before = state.tmux_entries.len();
    state
        .tmux_entries
        .retain(|entry| tmux_cleanup_result(entry).is_err());
    reaped += before - state.tmux_entries.len();
    state.owned = state
        .owned
        .checked_sub(reaped)
        .expect("proven cleanups release only owned slots");
}

fn tmux_cleanup_result(entry: &TmuxCleanupEntry) -> Result<(), String> {
    entry.run.tmux_unpublished_cleanup_result()?;
    let owners = Arc::strong_count(&entry.run);
    if owners == 1 {
        Ok(())
    } else {
        Err(format!(
            "tmux cleanup completion is recorded but {owners} Run owners remain"
        ))
    }
}

impl UnpublishedCleanupReservation {
    /// Install the exact-key fence before the creation stripe and launch permit
    /// can be released by their outer guards.
    pub(crate) fn transfer(
        mut self,
        request: CreationRequest,
        run: Arc<Run>,
        transfer_reason: String,
    ) {
        let operation_key = self
            .operation_key
            .take()
            .expect("cleanup reservation transfers at most once");
        let mut state = self
            .inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let owner = UnpublishedCleanupEntry {
            run,
            transfer_reason,
        };
        match state.entries.entry(operation_key) {
            Entry::Vacant(entry) => {
                entry.insert(PendingCleanupOwners {
                    request,
                    owners: vec![owner],
                });
            }
            Entry::Occupied(mut entry) => {
                // This cannot occur while the exact-key stripe invariant holds.
                // Preserve both physical owners anyway: overwriting either one
                // would make a later reap of the other reopen the key unsafely.
                entry.get_mut().owners.push(owner);
            }
        }
        sync_cleanup_stats(&self.qualification_stats, &state);
    }
}

impl Drop for UnpublishedCleanupReservation {
    fn drop(&mut self) {
        if self.operation_key.take().is_none() {
            return;
        }
        let mut state = self
            .inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.owned = state
            .owned
            .checked_sub(1)
            .expect("cleanup reservation releases exactly one owner slot");
        sync_cleanup_stats(&self.qualification_stats, &state);
    }
}

impl TmuxCleanupReservation {
    pub(crate) fn transfer(mut self, run: Arc<Run>, transfer_reason: String) {
        debug_assert!(
            self.active,
            "tmux cleanup reservation transfers at most once"
        );
        self.active = false;
        let mut state = self
            .inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.tmux_entries.push(TmuxCleanupEntry {
            run,
            transfer_reason,
        });
        sync_cleanup_stats(&self.qualification_stats, &state);
    }
}

impl Drop for TmuxCleanupReservation {
    fn drop(&mut self) {
        if !std::mem::take(&mut self.active) {
            return;
        }
        let mut state = self
            .inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.owned = state
            .owned
            .checked_sub(1)
            .expect("tmux cleanup reservation releases exactly one owner slot");
        sync_cleanup_stats(&self.qualification_stats, &state);
    }
}

impl Default for UnpublishedCleanupOwner {
    fn default() -> Self {
        Self::with_stats(QualificationStats::default())
    }
}

fn sync_cleanup_stats(telemetry: &QualificationStats, owner_state: &UnpublishedCleanupState) {
    telemetry.set(QualificationGauge::OverlapOwners, owner_state.owned);
    telemetry.set(
        QualificationGauge::CleanupOwners,
        owner_state
            .entries
            .values()
            .map(|fence| fence.owners.len())
            .sum::<usize>()
            + owner_state.tmux_entries.len(),
    );
}

impl PendingPublication {
    pub(crate) fn new(
        request: CreationRequest,
        run: Arc<Run>,
        cleanup_reservation: UnpublishedCleanupReservation,
    ) -> Self {
        Self {
            request: Some(request),
            run: Some(run),
            cleanup_reservation: Some(cleanup_reservation),
        }
    }

    pub(crate) fn run(&self) -> &Arc<Run> {
        self.run
            .as_ref()
            .expect("pending publication retains its Run until disposition")
    }

    /// Only the creation transaction's original owner can prove that this
    /// private output will never acquire its journal. A generic cleanup or
    /// Drop can also run while COMMIT is still unresolved.
    pub(crate) fn confirm_output_rollback(&self) {
        self.run().confirm_creation_output_rollback();
    }

    /// Complete explicit rollback or transfer the still-owned publication.
    ///
    /// The caller receives the original cleanup failure while this owner keeps
    /// the exact request, key, Run, and overlap reservation fenced until every
    /// native owner is quiescent.
    pub(crate) fn cleanup_unpublished(mut self) -> Result<(), String> {
        match self.run().terminate_unpublished() {
            Ok(()) => {
                self.request.take();
                self.run.take();
                self.cleanup_reservation.take();
                Ok(())
            }
            Err(error) => {
                self.transfer(error.clone());
                Err(error)
            }
        }
    }

    /// Mark Registry publication while its exact write lock still owns truth.
    ///
    /// The returned reservation must be dropped after the Registry lock, so
    /// cleanup-owner accounting never nests under Registry ownership.
    fn into_published_reservation(mut self) -> UnpublishedCleanupReservation {
        self.request.take();
        self.run.take();
        self.cleanup_reservation
            .take()
            .expect("published Run releases one overlap reservation")
    }

    fn transfer(&mut self, transfer_reason: String) {
        let request = self
            .request
            .take()
            .expect("pending publication transfers its request at most once");
        let run = self
            .run
            .take()
            .expect("pending publication transfers its Run at most once");
        self.cleanup_reservation
            .take()
            .expect("pending publication transfers its overlap reservation at most once")
            .transfer(request, run, transfer_reason);
    }
}

impl Drop for PendingPublication {
    fn drop(&mut self) {
        if self.run.is_none() {
            return;
        }
        let cleanup_request = self.run().request_unpublished_cleanup().err().map_or_else(
            || "creation owner unwound after requesting unpublished child cleanup".to_owned(),
            |error| format!("creation owner unwound; cleanup request failed: {error}"),
        );
        self.transfer(cleanup_request);
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::BTreeMap,
        sync::{Arc, Mutex, OnceLock, TryLockError},
        thread,
        time::{Duration, Instant},
    };

    use ctxmux_protocol::{CreateOperationKey, ErrorCode, RunId, RunSpec, RunState, TerminalSize};

    use super::{
        CreationFlightOwner, CreationRequest, MAX_CREATION_OWNER_SLOTS, RegistryEntry,
        RegistryResidency, RegistryState, Run, TerminalOrdinal, TerminalPublicationOwner,
        UnpublishedCleanupOwner, compare_memory_collection_candidates,
        select_publication_candidates,
    };
    use crate::retention::RetentionBudget;

    #[test]
    fn descriptor_pressure_never_reduces_terminal_history_capacity() {
        let registry = super::RunRegistry::default();
        assert_eq!(registry.record_capacity(), usize::MAX);
        registry.clamp_live_capacity(5);
        assert_eq!(registry.record_capacity(), usize::MAX);
        assert_eq!(super::read_lock(&registry.state).live_capacity, 5);
        registry.clamp_live_capacity(50);
        assert_eq!(super::read_lock(&registry.state).live_capacity, 5);
    }

    /// Build a `RegistryState` holding `count` terminal, collection-eligible
    /// memory-only Runs — no PTYs, threads, or child processes, so thousands are
    /// cheap to stand up. Every entry passes the candidate filter (retained,
    /// `strong_count == 1`, `collection_ordinal().is_some()`), which is the worst
    /// case for the scan: the old code walked and sorted all of them on every
    /// create.
    #[cfg(test)]
    fn eligible_registry_state(count: usize) -> RegistryState {
        let budget = RetentionBudget::production();
        let publications = TerminalPublicationOwner::default();
        let mut state = RegistryState::default();
        for _ in 0..count {
            let run = Run::terminal_eligible_for_bench(&publications, budget.clone());
            state.runs.insert(
                run.id,
                RegistryEntry {
                    run,
                    operation_key: None,
                    stop_operation: None,
                    metadata_bytes: Some(Arc::new(super::AtomicU64::new(256))),
                    metadata_charge: 256,
                    archive_readers: None,
                    residency: RegistryResidency::Retained,
                },
            );
        }
        state.retained_metadata_bytes = count as u64 * 256;
        state
    }

    #[tokio::test]
    async fn creation_observation_reads_exact_keys_without_the_creation_stripe() {
        let registry = super::RunRegistry::default();
        let mut state = eligible_registry_state(2);
        let mut ids: Vec<_> = state.runs.keys().copied().collect();
        ids.sort();
        let keys = [
            CreateOperationKey::new("first-key").unwrap(),
            CreateOperationKey::new("second-key").unwrap(),
        ];
        for (key, id) in keys.iter().zip(&ids) {
            state.creation_runs.insert(key.clone(), *id);
            state.runs.get_mut(id).unwrap().operation_key = Some(key.clone());
        }
        *super::write_lock(&registry.state) = state;
        let _held = registry.lock_creation(&keys[0]).await;
        for (key, id) in keys.iter().zip(&ids) {
            let observed = registry.observe_creation(key).unwrap();
            assert_eq!(observed.operation_key(), key);
            assert!(
                matches!(observed, ctxmux_protocol::CreationObservation::Retained { run, .. } if run.id == *id)
            );
        }
        let absent = CreateOperationKey::new("absent-key").unwrap();
        assert_eq!(
            registry.observe_creation(&absent).unwrap(),
            ctxmux_protocol::CreationObservation::NotRetained {
                operation_key: absent
            }
        );
        let state = super::read_lock(&registry.state);
        assert_eq!(state.runs.len(), 2);
        assert_eq!(state.creation_runs.len(), 2);
        assert!(state.reservations.is_empty());
    }

    #[test]
    fn creation_observation_preserves_reservation_and_owner_failure_boundaries() {
        let registry = super::RunRegistry::default();
        let key = CreateOperationKey::new("reserved-key").unwrap();
        let reservation = registry
            .reserve_memory_publication(RunId::new(), Some(key.clone()), 256)
            .unwrap();
        assert_eq!(
            registry.observe_creation(&key).unwrap_err().code,
            ErrorCode::BackendUnavailable
        );
        drop(reservation);
        assert!(matches!(
            registry.observe_creation(&key).unwrap(),
            ctxmux_protocol::CreationObservation::NotRetained { .. }
        ));
        let mut state = eligible_registry_state(1);
        let id = *state.runs.keys().next().unwrap();
        state.creation_runs.insert(key.clone(), id);
        state.runs.get_mut(&id).unwrap().operation_key = Some(key.clone());
        state.runs.get_mut(&id).unwrap().residency = RegistryResidency::Removing;
        *super::write_lock(&registry.state) = state;
        assert_eq!(
            registry.observe_creation(&key).unwrap_err().code,
            ErrorCode::BackendUnavailable
        );
        super::write_lock(&registry.state)
            .runs
            .get_mut(&id)
            .unwrap()
            .operation_key = None;
        assert_eq!(
            registry.observe_creation(&key).unwrap_err().code,
            ErrorCode::Internal
        );
        super::write_lock(&registry.state).runs.remove(&id);
        assert_eq!(
            registry.observe_creation(&key).unwrap_err().code,
            ErrorCode::Internal
        );
    }

    /// The no-pressure creation path — the common case, run under the Registry
    /// write lock on *every* Run creation — must not scan the Registry.
    ///
    /// `select_publication_candidates` reports `evaluated`, the number of records
    /// it walked to choose a candidate. Below the admission ceiling with no
    /// metadata to fund, a new Run needs no eviction candidate, so the scan is
    /// pure waste: the fix skips it and reports `evaluated == 0` no matter how
    /// many Runs are retained. At the ceiling the scan is genuinely needed to
    /// find an exact replacement, and every eligible record is still walked. This
    /// pins both: O(1) off the ceiling, full scan on it.
    #[test]
    fn no_pressure_publication_scans_nothing_regardless_of_registry_size() {
        for count in [0_usize, 1, 128, 1024, 4096] {
            let mut state = eligible_registry_state(count);

            // Below the ceiling: no new Run can trip eviction pressure, so the
            // scan is skipped entirely. Set the ceiling above `count` explicitly
            // so the largest case is genuinely below it rather than at the
            // default fd concurrency target.
            state.record_capacity = count + 1;
            let below = select_publication_candidates(&state, Some(256));
            assert_eq!(
                below.evaluated, 0,
                "no-pressure publication at {count} retained Runs must scan nothing"
            );
            assert!(below.result.is_ok());

            // At the ceiling: eviction pressure forces the scan, so every
            // eligible record is walked to find the one exact replacement.
            state.record_capacity = count.max(1);
            let at_ceiling = select_publication_candidates(&state, Some(256));
            assert_eq!(
                at_ceiling.evaluated, count,
                "an at-ceiling publication must still walk every retained record"
            );
        }
    }

    /// Mean nanoseconds per `select_publication_candidates(state, Some(256))` call
    /// over `iterations`, after a warm-up to settle allocator/cache effects.
    /// Uses `as_secs_f64` (not `as_nanos as f64`) to stay clear of the
    /// precision-loss lint while keeping nanosecond resolution.
    #[cfg(test)]
    fn mean_selection_nanos(state: &RegistryState, iterations: u32) -> f64 {
        for _ in 0..64 {
            std::hint::black_box(select_publication_candidates(state, Some(256)));
        }
        let start = Instant::now();
        for _ in 0..iterations {
            std::hint::black_box(select_publication_candidates(state, Some(256)));
        }
        start.elapsed().as_secs_f64() * 1e9 / f64::from(iterations)
    }

    /// Creation-path cost curve: time the no-pressure candidate selection (the
    /// path taken on every create under the write lock) across Run counts
    /// spanning the old 128 wall up to thousands, and prove it does not grow
    /// super-linearly.
    ///
    /// This is the wall-clock measurement behind the fix. The old code built and
    /// sorted an ordering over all retained Runs unconditionally — O(N log N) per
    /// create, i.e. quadratic across a fill of N Runs — which the removed 128 cap
    /// hid. The at-ceiling control here still does that scan+sort and shows it
    /// climbing with N; the no-pressure path skips it and stays flat.
    ///
    /// Gated behind `CTXMUX_BENCH_CREATION_PATH` rather than `#[ignore]`: the
    /// reachability gate forbids an ignored test in a required Rust suite, and
    /// wall-clock ratios are load-sensitive on a shared CI box, so the timing
    /// sweep must neither run nor assert in the default gate. The *deterministic*
    /// proof of the skip — `evaluated == 0` off-ceiling regardless of N — is
    /// pinned separately and always-on in
    /// `no_pressure_publication_scans_nothing_regardless_of_registry_size`.
    /// Reproduce the curve with:
    /// `CTXMUX_BENCH_CREATION_PATH=1 cargo test -p ctxmux-daemon --lib --release
    /// -- --nocapture creation_path_cost`.
    #[test]
    fn creation_path_cost_is_not_superlinear_in_registry_size() {
        if std::env::var_os("CTXMUX_BENCH_CREATION_PATH").is_none() {
            // Default gate: the timing sweep is opt-in. The algorithmic proof it
            // corroborates runs deterministically in the sibling test.
            return;
        }

        // Time one no-pressure selection (the common create path) many times at
        // each Run count, and — as a control — the at-ceiling path, which still
        // does the scan+sort the old no-pressure path did unconditionally.
        let counts = [128_usize, 256, 512, 1024, 2048];
        let iterations = 2000;

        let mut no_pressure = Vec::new();
        for &count in &counts {
            let mut state = eligible_registry_state(count);

            // The fixed common path: below the ceiling, the scan is skipped.
            state.record_capacity = count + 1;
            let skipped = mean_selection_nanos(&state, iterations);
            no_pressure.push((count, skipped));

            // The control: at the ceiling, the scan+sort runs — this is the work
            // the old code paid on *every* create, super-linear in N.
            state.record_capacity = count.max(1);
            let scanned = mean_selection_nanos(&state, iterations);

            println!(
                "N={count:>5}  no_pressure(skip)={skipped:>10.1} ns   at_ceiling(scan+sort)={scanned:>10.1} ns"
            );
        }

        // A scan+sort would make the no-pressure per-call time rise with N. The
        // skip makes it flat within measurement noise: a 16x Run-count increase
        // (128 -> 2048) must not cost anything like 16x per call. Generous
        // headroom keeps this from flaking under CI load while still catching a
        // return to super-linear behavior (the at_ceiling control shows what that
        // looks like: it climbs with N).
        let (small_n, small) = no_pressure.first().copied().unwrap();
        let (large_n, large) = no_pressure.last().copied().unwrap();
        let ratio = large / small.max(1.0);
        println!(
            "no-pressure creation-path cost ratio N={small_n}->{large_n}: {ratio:.2}x (per-call {small:.1} -> {large:.1} ns)"
        );
        assert!(
            ratio < 4.0,
            "no-pressure creation cost grew {ratio:.2}x from N={small_n} to N={large_n} \
             ({small:.1} -> {large:.1} ns/call); a super-linear scan has returned"
        );
    }

    #[test]
    fn memory_collection_order_prefers_ordinal_then_run_id() {
        let lower: RunId =
            serde_json::from_str(r#""00000000-0000-0000-0000-000000000001""#).unwrap();
        let higher: RunId =
            serde_json::from_str(r#""00000000-0000-0000-0000-000000000002""#).unwrap();
        let ordinal = TerminalOrdinal(7);
        let lower_candidate = (ordinal, lower.to_string(), lower);
        let higher_candidate = (ordinal, higher.to_string(), higher);

        assert_eq!(
            compare_memory_collection_candidates(&lower_candidate, &higher_candidate),
            std::cmp::Ordering::Less
        );
        assert_eq!(
            compare_memory_collection_candidates(
                &(TerminalOrdinal(6), higher.to_string(), higher),
                &lower_candidate,
            ),
            std::cmp::Ordering::Less
        );
    }

    #[test]
    fn terminal_ordinal_matches_visible_publication_order() {
        let owner = TerminalPublicationOwner::default();
        let first_ordinal = OnceLock::new();
        let second_ordinal = OnceLock::new();
        let first_state = Mutex::new(RunState::Running);
        let second_state = Mutex::new(RunState::Running);

        let held_first = first_state.lock().unwrap();
        let held_sequence = owner.next.lock().unwrap();
        let (published, publication) = std::sync::mpsc::channel();
        let (second_has_state, second_was_visible) = thread::scope(|scope| {
            scope.spawn(|| {
                owner.publish(
                    &first_ordinal,
                    &first_state,
                    RunState::Exited {
                        code: 1,
                        signal: None,
                    },
                );
            });
            scope.spawn(|| {
                owner.publish(
                    &second_ordinal,
                    &second_state,
                    RunState::Exited {
                        code: 2,
                        signal: None,
                    },
                );
                published.send(()).unwrap();
            });
            let deadline = Instant::now() + Duration::from_secs(3);
            let second_has_state = loop {
                if matches!(second_state.try_lock(), Err(TryLockError::WouldBlock)) {
                    break second_ordinal.get().is_none();
                }
                if Instant::now() >= deadline {
                    break false;
                }
                thread::yield_now();
            };
            drop(held_sequence);
            let second_was_visible = publication.recv_timeout(Duration::from_secs(3)).is_ok()
                && first_ordinal.get().is_none()
                && matches!(
                    *second_state.lock().unwrap(),
                    RunState::Exited { code: 2, .. }
                );
            drop(held_first);
            (second_has_state, second_was_visible)
        });

        assert!(
            second_has_state,
            "a publisher must reach its own state before the order lock"
        );
        assert!(
            second_was_visible,
            "the held Run must not delay another terminal publication"
        );
        assert!(matches!(
            *first_state.lock().unwrap(),
            RunState::Exited { code: 1, .. }
        ));
        assert!(second_ordinal.get().unwrap() < first_ordinal.get().unwrap());
    }

    /// The terminal-ordinal single-set contract, asserted directly.
    ///
    /// A live re-adopted run (`Run::readopt`) defers its ordinal to `publish()`,
    /// run when the child later exits — it must NOT call `recover()`. A past bug
    /// had `readopt` calling `recover()` first; then the child's exit-time
    /// `publish()` would `set()` the same `OnceLock` a second time and panic the
    /// finalize worker — a panic otherwise swallowed by `let _ = worker.join()`.
    /// This contract is the last line of defense, so assert the double-`set()`
    /// panics explicitly here rather than relying on that swallowed worker.
    #[test]
    fn recover_then_publish_on_the_same_cell_panics_the_single_set_contract() {
        let owner = TerminalPublicationOwner::default();
        let cell = OnceLock::new();

        // The historical-restore path sets the ordinal now.
        owner.recover(&cell);
        assert!(
            cell.get().is_some(),
            "recover publishes the historical terminal ordinal"
        );

        // A subsequent publish() on the SAME cell is exactly what a live
        // re-adopted run would do at child-exit time; the second set() must
        // panic the single-set contract rather than silently overwrite. Suppress
        // the default hook so the deliberate panic does not spam test stderr.
        let previous_hook = std::panic::take_hook();
        std::panic::set_hook(Box::new(|_| {}));
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            owner.publish(&cell, &Mutex::new(RunState::Running), RunState::Running);
        }));
        std::panic::set_hook(previous_hook);

        let payload = result.expect_err("a second set() on one cell must panic");
        let message = payload
            .downcast_ref::<String>()
            .map(String::as_str)
            .or_else(|| payload.downcast_ref::<&str>().copied())
            .unwrap_or_default();
        assert!(
            message.contains("publishes terminal state once"),
            "the panic must be the single-set contract failure, got: {message:?}"
        );
    }

    #[test]
    fn cleanup_reservations_enforce_and_reclaim_the_shared_owner_bound() {
        let owner = UnpublishedCleanupOwner::default();
        let request = CreationRequest::Start {
            spec: RunSpec {
                program: "/bin/true".to_owned(),
                args: Vec::new(),
                cwd: None,
                env: BTreeMap::new(),
                initial_size: TerminalSize::default(),
                declared_inputs: Vec::new(),
                terminal_replies: None,
            },
        };
        let tmux_reservation = owner
            .reserve_tmux()
            .expect("tmux import shares one physical-overlap slot");
        let mut reservations = Vec::new();
        for index in 0..(MAX_CREATION_OWNER_SLOTS - 1) {
            let key = CreateOperationKey::new(format!("cleanup-slot-{index}")).unwrap();
            owner.resolve_fence(&key, &request).unwrap();
            reservations.push(owner.reserve(&key).expect("reserve bounded cleanup slot"));
        }
        let ninth = CreateOperationKey::new("cleanup-slot-ninth").unwrap();
        owner.resolve_fence(&ninth, &request).unwrap();
        let error = owner
            .reserve(&ninth)
            .err()
            .expect("ninth cleanup reservation exceeds the hard bound");
        assert_eq!(error.code, ErrorCode::BackendUnavailable);
        assert_eq!(owner.owned_count(), MAX_CREATION_OWNER_SLOTS);

        drop(tmux_reservation);
        reservations.push(owner.reserve(&ninth).expect("released slot is reusable"));
        assert_eq!(owner.owned_count(), MAX_CREATION_OWNER_SLOTS);
    }

    #[tokio::test]
    async fn admission_caps_physical_launches_and_reclaims_released_permits() {
        let owner = Arc::new(CreationFlightOwner::default());
        let mut active = Vec::new();
        for _ in 0..MAX_CREATION_OWNER_SLOTS {
            let admission = owner
                .acquire_admission()
                .await
                .expect("claim one bounded launch permit");
            active.push(
                owner
                    .try_begin(admission)
                    .expect("admitted launch becomes an active flight"),
            );
        }
        assert_eq!(owner.active_count(), MAX_CREATION_OWNER_SLOTS);
        assert_eq!(owner.available_admission(), 0);

        let waiting_owner = Arc::clone(&owner);
        let mut ninth = tokio::spawn(async move {
            let admission = waiting_owner.acquire_admission().await?;
            waiting_owner.try_begin(admission)
        });
        assert!(
            tokio::time::timeout(Duration::from_millis(20), &mut ninth)
                .await
                .is_err(),
            "the ninth launch waits without becoming a flight"
        );
        assert_eq!(owner.active_count(), MAX_CREATION_OWNER_SLOTS);

        drop(active.pop());
        let ninth = tokio::time::timeout(Duration::from_secs(1), ninth)
            .await
            .expect("a released permit wakes the ninth launch")
            .expect("admission waiter task remains live")
            .expect("open admission produces a flight");
        assert_eq!(owner.active_count(), MAX_CREATION_OWNER_SLOTS);

        drop(ninth);
        drop(active);

        assert_eq!(owner.active_count(), 0);
        assert_eq!(owner.available_admission(), MAX_CREATION_OWNER_SLOTS);
    }

    #[tokio::test]
    async fn shutdown_fence_wakes_admission_waiters_and_drains_active_owners() {
        let owner = Arc::new(CreationFlightOwner::default());
        let mut active = Vec::new();
        for _ in 0..MAX_CREATION_OWNER_SLOTS {
            let admission = owner
                .acquire_admission()
                .await
                .expect("claim one bounded launch permit");
            active.push(
                owner
                    .try_begin(admission)
                    .expect("admitted launch becomes an active flight"),
            );
        }
        let waiting_owner = Arc::clone(&owner);
        let mut waiting = tokio::spawn(async move {
            let admission = waiting_owner.acquire_admission().await?;
            waiting_owner.try_begin(admission)
        });
        assert!(
            tokio::time::timeout(Duration::from_millis(20), &mut waiting)
                .await
                .is_err(),
            "the ninth launch is queued before shutdown"
        );

        owner.fence();

        assert!(
            tokio::time::timeout(Duration::from_secs(1), waiting)
                .await
                .expect("fence wakes the queued admission waiter")
                .expect("admission waiter task remains live")
                .is_none(),
            "shutdown rejects the queued unbound launch"
        );
        assert!(owner.acquire_admission().await.is_none());
        assert!(
            !owner.wait_until(Instant::now()),
            "shutdown cannot report drained while admitted owners remain active"
        );

        drop(active);

        assert!(
            owner.wait_until(Instant::now() + Duration::from_secs(1)),
            "dropping the active owner wakes the bounded shutdown drain"
        );
    }
}

/// Canonical typed meaning of one Start or Fork request after wire decoding.
///
/// This is deliberately private: it coordinates physical Run creation and is
/// neither a Session identity nor a generic transaction envelope.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum CreationRequest {
    Start { spec: RunSpec },
    Fork { parent: RunId, plan: ForkPlan },
}

struct StopOperationCell {
    result: watch::Sender<Option<ControlResult>>,
}

impl StopOperationCell {
    fn new() -> Self {
        let (result, _) = watch::channel(None);
        Self { result }
    }

    async fn wait(&self) -> ControlResult {
        let mut result = self.result.subscribe();
        loop {
            if let Some(result) = result.borrow().clone() {
                return result;
            }
            result
                .changed()
                .await
                .expect("retained Stop operation keeps its result owner");
        }
    }

    fn settle(&self, result: ControlResult) {
        let previous = self.result.send_replace(Some(result));
        debug_assert!(previous.is_none(), "one Stop operation settles once");
    }

    fn from_settled(result: ControlResult) -> Self {
        let (result, _) = watch::channel(Some(result));
        Self { result }
    }

    fn settled(&self) -> Option<ControlResult> {
        self.result.borrow().clone()
    }
}

struct StopOperationRecord {
    key: StopOperationKey,
    cell: Arc<StopOperationCell>,
    memory: crate::resources::BytePermit,
}

fn stop_receipt_charge(key: &StopOperationKey, diagnostic_bytes: usize) -> usize {
    key.as_str().len() * 2
        + std::mem::size_of::<StopOperationRecord>()
        + std::mem::size_of::<StopOperationCell>()
        + diagnostic_bytes
}

/// Settled recoverable Stop truth carried only across a same-incarnation
/// exec-in-place handoff. Cold restart never loads this record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct HandoffStopOperation {
    pub(crate) run_id: RunId,
    pub(crate) operation_key: StopOperationKey,
    pub(crate) outcome: HandoffStopOutcome,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub(crate) enum HandoffStopOutcome {
    Accepted { disposition: StopDisposition },
    Unknown { failure: ControlFailure },
}

impl HandoffStopOperation {
    pub(crate) fn validate(&self) -> Result<(), String> {
        self.operation_key
            .validate()
            .map_err(|error| format!("invalid handoff native Stop key: {error}"))?;
        if let HandoffStopOutcome::Unknown { failure } = &self.outcome
            && failure.disposition != CommandDisposition::Unknown
        {
            return Err("handoff native Stop failure has a non-unknown disposition".to_owned());
        }
        Ok(())
    }

    /// Restored control ownership includes the complete retained diagnostic.
    /// The per-operation reserve is not a maximum error-message length.
    pub(crate) fn control_memory_bytes(&self) -> u64 {
        stop_receipt_charge(&self.operation_key, self.diagnostic_bytes()) as u64
    }

    pub(crate) fn diagnostic_bytes(&self) -> usize {
        match &self.outcome {
            HandoffStopOutcome::Unknown { failure } => failure.error.message.len(),
            HandoffStopOutcome::Accepted { .. } => 0,
        }
    }
}

impl HandoffStopOutcome {
    fn into_result(self) -> ControlResult {
        match self {
            HandoffStopOutcome::Accepted { disposition } => {
                Ok(ControlReceipt::Stop { disposition })
            }
            HandoffStopOutcome::Unknown { failure } => Err(failure),
        }
    }
}

#[derive(Clone)]
pub(crate) struct RecoverableStopFlight {
    run: Arc<Run>,
    cell: Arc<StopOperationCell>,
}

impl RecoverableStopFlight {
    pub(crate) async fn resolve(self) -> (Arc<Run>, ControlResult) {
        let result = match self.cell.wait().await {
            Ok(receipt) => {
                // A successful public Stop promises more than process reaping:
                // callers commonly list or remove the Run immediately after
                // the response. Keep cleanup independent of persistence, but
                // join the response to the terminal publication it owes.
                self.run
                    .await_reaped_publication(Instant::now() + TERMINAL_VISIBILITY_GRACE)
                    .await;
                if self.run.terminal_visibility_ready() {
                    Ok(receipt)
                } else {
                    Err(control_unknown(ProtocolError::new(
                        ErrorCode::Internal,
                        format!(
                            "Run {} stopped but terminal publication or Native entry retirement is not yet complete",
                            self.run.id
                        ),
                    )))
                }
            }
            result => result,
        };
        (self.run, result)
    }
}

/// Daemon-owned settlement work created only for the first Stop admission.
///
/// Connections receive only [`RecoverableStopFlight`]. Keeping the native
/// owner receiver here prevents attachment EOF or a dropped short response
/// from cancelling settlement.
pub(crate) struct RecoverableStopSettlement {
    id: RunId,
    key: StopOperationKey,
    cell: Arc<StopOperationCell>,
    run: Arc<Run>,
    waiting: bool,
}

impl RecoverableStopSettlement {
    pub(crate) async fn wait(&mut self) -> ControlResult {
        assert!(!self.waiting, "one recoverable Stop settlement waits once");
        self.waiting = true;
        self.run
            .begin_stop_async()
            .await?
            .resolve(STOP_ACK_TIMEOUT)
            .await
    }
}

pub(crate) enum RecoverableStopAdmission {
    Owner {
        flight: RecoverableStopFlight,
        settlement: RecoverableStopSettlement,
    },
    Retry(RecoverableStopFlight),
}

impl CreationRequest {
    fn matches_run(&self, run: &Run) -> bool {
        self.matches_metadata(run.spec.as_ref(), run.lineage.as_ref())
    }

    pub(crate) fn matches_metadata(
        &self,
        spec: Option<&ctxmux_protocol::RunSpec>,
        lineage: Option<&ctxmux_protocol::RunLineage>,
    ) -> bool {
        match (self, spec, lineage) {
            (Self::Start { spec }, Some(run_spec), None) => spec == run_spec,
            (
                Self::Fork {
                    parent,
                    plan: ForkPlan::LevelA,
                },
                Some(_),
                Some(lineage),
            ) => lineage.parent == *parent && lineage.fidelity == ForkFidelity::LevelA,
            (
                Self::Fork {
                    parent,
                    plan: ForkPlan::LevelB { spec },
                },
                Some(run_spec),
                Some(lineage),
            ) => {
                lineage.parent == *parent
                    && lineage.fidelity == ForkFidelity::LevelB
                    && spec == run_spec
            }
            _ => false,
        }
    }
}

#[derive(Default)]
struct ArchiveQueue {
    order: VecDeque<RunId>,
    queued: HashSet<RunId>,
}

impl ArchiveQueue {
    fn push(&mut self, id: RunId) {
        if self.queued.insert(id) {
            self.order.push_back(id);
        }
    }

    fn take(&mut self, max: usize) -> Vec<RunId> {
        let count = self.order.len().min(max);
        let batch: Vec<_> = self.order.drain(..count).collect();
        for id in &batch {
            self.queued.remove(id);
        }
        batch
    }
}

struct RegistryState {
    runs: HashMap<RunId, RegistryEntry>,
    has_parked_archive: bool,
    closed: HashMap<RunId, ClosedRunReceipts>,
    terminal_pending: Arc<Mutex<ArchiveQueue>>,
    creation_runs: HashMap<CreateOperationKey, RunId>,
    stop_runs: HashMap<StopOperationKey, RunId>,
    reservations: HashMap<PublicationTicket, RegistryReservation>,
    next_ticket: u64,
    /// Optional retained-record policy. Independent of physical live resources.
    record_capacity: usize,
    live_capacity: usize,
    live_resources: Arc<AtomicUsize>,
    live_ids: Arc<RwLock<BTreeSet<RunId>>>,
    metadata_capacity: u64,
    retained_metadata_bytes: u64,
    control_budget: crate::resources::ControlBudgets,
}

/// The two creation consumers share the exact forward/reverse owner invariant.
fn creation_entry<'a>(
    state: &'a RegistryState,
    operation_key: &CreateOperationKey,
) -> Result<Option<&'a RegistryEntry>, ProtocolError> {
    let Some(id) = state.creation_runs.get(operation_key) else {
        return Ok(None);
    };
    let entry = state.runs.get(id).ok_or_else(|| {
        ProtocolError::new(
            ErrorCode::Internal,
            "Run creation registry lost its retained Run",
        )
    })?;
    if entry.operation_key.as_ref() != Some(operation_key) {
        return Err(ProtocolError::new(
            ErrorCode::Internal,
            "Run creation registry lost its exact key owner",
        ));
    }
    Ok(Some(entry))
}

impl Default for RegistryState {
    fn default() -> Self {
        Self {
            runs: HashMap::new(),
            has_parked_archive: false,
            closed: HashMap::new(),
            terminal_pending: Arc::new(Mutex::new(ArchiveQueue::default())),
            creation_runs: HashMap::new(),
            stop_runs: HashMap::new(),
            reservations: HashMap::new(),
            next_ticket: 0,
            record_capacity: usize::MAX,
            live_capacity: usize::MAX,
            live_resources: Arc::new(AtomicUsize::new(0)),
            live_ids: Arc::new(RwLock::new(BTreeSet::new())),
            metadata_capacity: ResourceLimits::DEFAULT.metadata_bytes,
            retained_metadata_bytes: 0,
            control_budget: crate::resources::ControlBudgets::new(
                ResourceLimits::DEFAULT.control_state_bytes,
            ),
        }
    }
}

/// One Registry-owned Run identity and its optional exact creation mapping.
pub(crate) const fn registry_owner_bytes() -> usize {
    // Two buckets per entry cover HashMap's load factor and its key indexes;
    // these are real owner type sizes rather than a population-derived ceiling.
    2 * (std::mem::size_of::<RegistryEntry>()
        + std::mem::size_of::<(CreateOperationKey, RunId)>()
        + std::mem::size_of::<(RunId, std::sync::Weak<Run>)>())
}

#[derive(Default)]
struct ClosedRunReceipts {
    clipboard: Option<Arc<crate::clipboard::ClipboardOwner>>,
    resize_revision: u64,
    input: Option<ClosedInput>,
    service: Option<crate::native_service::NativeService>,
    stop: Option<Box<StopOperationRecord>>,
}

struct RegistryEntry {
    run: Arc<Run>,
    operation_key: Option<CreateOperationKey>,
    stop_operation: Option<StopOperationRecord>,
    metadata_bytes: Option<Arc<AtomicU64>>,
    metadata_charge: u64,
    archive_readers: Option<usize>,
    residency: RegistryResidency,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum RegistryResidency {
    Retained,
    Collecting(PublicationTicket),
    /// Fenced for an in-flight explicit removal while its durable row is
    /// deleted. Like `Collecting`, it blocks pins, candidate selection, and
    /// creation-key resolution; unlike it, it has no publication ticket and is
    /// released by restoring `Retained` or by exact removal.
    Removing,
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
struct PublicationTicket(u64);

struct RegistryReservation {
    new_run_id: RunId,
    operation_key: Option<CreateOperationKey>,
    request: Option<CreationRequest>,
    new_metadata_bytes: Option<u64>,
    candidates: Vec<RunId>,
}

fn compare_memory_collection_candidates(
    left: &(TerminalOrdinal, String, RunId),
    right: &(TerminalOrdinal, String, RunId),
) -> std::cmp::Ordering {
    left.0.cmp(&right.0).then_with(|| left.1.cmp(&right.1))
}

/// One candidate-selection pass over the Registry, and how many retained
/// records it scanned to reach its verdict.
///
/// `evaluated` is the number of `state.runs` entries walked while choosing an
/// eviction/metadata-funding candidate. Under the removed `MAX_RETAINED_RUNS`
/// cap this was effectively "records present" (the scan always ran once the
/// Registry held anything), and the reliability contract froze
/// `candidate_evaluations_delta = replacements_per_window * run_ceiling` on that
/// basis. It is now "records actually scanned for a candidate": a no-pressure
/// publication that funds nothing scans nothing and reports 0, because the scan
/// is skipped when no record needs evicting and no metadata needs funding. The
/// count is unchanged whenever the scan does run — i.e. whenever the Registry is
/// at its admission ceiling and a create must find an exact replacement.
struct CandidateSelection {
    evaluated: usize,
    result: Result<Vec<RunId>, ProtocolError>,
}

fn select_publication_candidates(
    state: &RegistryState,
    new_metadata_bytes: Option<u64>,
) -> CandidateSelection {
    let projected_record_burden = state
        .reservations
        .values()
        .map(|reservation| usize::from(reservation.candidates.is_empty()))
        .sum::<usize>();
    let projected_records = state
        .runs
        .len()
        .checked_add(projected_record_burden)
        .expect("projected Registry count does not overflow");
    let projected_metadata = new_metadata_bytes.map(|_| projected_metadata_bytes(state));
    let metadata_to_fund =
        new_metadata_bytes
            .zip(projected_metadata)
            .map_or(0, |(new_bytes, projected)| {
                projected
                    .saturating_add(new_bytes)
                    .saturating_sub(state.metadata_capacity)
            });
    let needs_record = projected_records >= state.record_capacity;

    // Fast path: with no record-eviction pressure and no metadata to fund, this
    // publication needs no collection candidate — the scan-and-sort below would
    // break on its first iteration and return an empty candidate set anyway. So
    // skip building the ordering entirely.
    //
    // This is not a micro-optimization: `reserve_publication` calls this under
    // the Registry write lock on *every* Run creation, and the scan is over all
    // `state.runs` followed by a sort. The old `MAX_RETAINED_RUNS = 128` cap hid
    // the cost — 128 entries sort for free. With admission now bounded by the fd
    // budget (thousands of Runs), an unconditional scan+sort per create made
    // total creation cost O(N log N) per Run, i.e. quadratic across a fill — the
    // "refuses at 128" wall would have become "crawls at thousands", a worse
    // failure because it looks like success. Only actual eviction pressure
    // (`needs_record`) or persistent metadata that must be funded pays for the
    // ordering. `evaluated` is 0 here because no record was scanned to fund this
    // publication; see `CandidateSelection::evaluated` for what that metric now
    // measures.
    if !needs_record && metadata_to_fund == 0 {
        return CandidateSelection {
            evaluated: 0,
            result: Ok(Vec::new()),
        };
    }

    let mut evaluated = 0;
    let mut ordered = state
        .runs
        .iter()
        .filter_map(|(id, entry)| {
            evaluated += 1;
            if entry.residency != RegistryResidency::Retained
                || Arc::strong_count(&entry.run) != 1
                || (new_metadata_bytes.is_some() && entry.metadata_bytes.is_none())
            {
                return None;
            }
            entry
                .run
                .collection_ordinal()
                .map(|ordinal| (ordinal, id.to_string(), *id))
        })
        .collect::<Vec<_>>();
    ordered.sort_by(compare_memory_collection_candidates);

    let mut candidates = Vec::new();
    let mut candidate_metadata = 0_u64;
    for (_, _, id) in ordered {
        if (!needs_record || !candidates.is_empty()) && candidate_metadata >= metadata_to_fund {
            break;
        }
        candidate_metadata = candidate_metadata
            .saturating_add(state.runs.get(&id).map_or(0, |entry| entry.metadata_charge));
        candidates.push(id);
    }
    if (needs_record && candidates.is_empty()) || candidate_metadata < metadata_to_fund {
        return CandidateSelection {
            evaluated,
            result: Err(ProtocolError::new(
                ErrorCode::RunCapacity,
                format!(
                    "retained Run capacity {} has no eligible exact replacement",
                    state.record_capacity
                ),
            )),
        };
    }
    if candidates.len() > 1
        && state
            .reservations
            .values()
            .any(|reservation| reservation.candidates.len() > 1)
    {
        return CandidateSelection {
            evaluated,
            result: Err(ProtocolError::new(
                ErrorCode::BackendUnavailable,
                "persistent metadata replacement is already reserved",
            )),
        };
    }
    CandidateSelection {
        evaluated,
        result: Ok(candidates),
    }
}

fn projected_metadata_bytes(state: &RegistryState) -> u64 {
    // Metadata charges reserve the longest lifecycle state before publication,
    // so this owner total remains stable as a Run exits. Only reservations are
    // walked; their population is bounded by creation ownership, not history.
    let retained = state.retained_metadata_bytes;
    let reserved = state
        .reservations
        .values()
        .filter_map(|reservation| {
            reservation.new_metadata_bytes.map(|new_bytes| {
                let candidates = reservation
                    .candidates
                    .iter()
                    .filter_map(|id| state.runs.get(id))
                    .map(|entry| entry.metadata_charge)
                    .sum::<u64>();
                new_bytes.saturating_sub(candidates)
            })
        })
        .sum::<u64>();
    retained.saturating_add(reserved)
}

fn stop_operation_conflict(message: &'static str) -> ControlFailure {
    control_not_applied(ProtocolError::new(
        ErrorCode::StopOperationConflict,
        message,
    ))
}

fn reserve_registry_insertion_capacity(state: &mut RegistryState) -> Result<(), ProtocolError> {
    let pending_capacity = state.reservations.len().saturating_add(1);
    state.runs.try_reserve(pending_capacity).map_err(|error| {
        ProtocolError::new(
            ErrorCode::Internal,
            format!("failed to reserve Registry publication memory: {error}"),
        )
    })?;
    state
        .creation_runs
        .try_reserve(pending_capacity)
        .map_err(|error| {
            ProtocolError::new(
                ErrorCode::Internal,
                format!("failed to reserve creation-key publication memory: {error}"),
            )
        })
}

/// RAII ownership for one projected memory-only Registry publication.
///
/// Dropping an unconsumed reservation restores its exact collection fence.
/// Publication consumes the ticket in the same Registry write that removes
/// the candidate and inserts the new Run.
#[must_use = "a Registry publication reservation must be published or restored"]
pub(crate) struct PublicationReservation {
    state: Arc<RwLock<RegistryState>>,
    qualification_stats: QualificationStats,
    ticket: Option<PublicationTicket>,
    removed: Vec<RegistryEntry>,
    live_permit: Option<LiveResourcePermit>,
    metadata_bytes: u64,
}

/// One funded physical live resource slot, held through final owner quiescence.
pub(crate) struct LiveResourcePermit {
    id: RunId,
    resources: Arc<AtomicUsize>,
    live_ids: Arc<RwLock<BTreeSet<RunId>>>,
    terminal_pending: Option<Arc<Mutex<ArchiveQueue>>>,
}

impl LiveResourcePermit {
    fn track(state: &RegistryState, id: RunId, persistent: bool) -> Self {
        state.live_resources.fetch_add(1, Ordering::AcqRel);
        write_lock(&state.live_ids).insert(id);
        Self {
            id,
            resources: Arc::clone(&state.live_resources),
            live_ids: Arc::clone(&state.live_ids),
            terminal_pending: persistent.then(|| Arc::clone(&state.terminal_pending)),
        }
    }

    pub(crate) fn mark_terminal(&self) {
        let was_live = write_lock(&self.live_ids).remove(&self.id);
        if was_live && let Some(pending) = &self.terminal_pending {
            super::mutex_lock(pending).push(self.id);
        }
    }
}

impl Drop for LiveResourcePermit {
    fn drop(&mut self) {
        self.mark_terminal();
        self.resources.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Incarnation-local fence for an original durable publication that lost its
/// settlement owner, including a known COMMIT before Registry publication.
/// Dropping this fence never restores candidates; only a later independent
/// Runtime can recover the original committed `SQLite` state.
pub(crate) struct UnresolvedPublicationReservation {
    _state: Arc<RwLock<RegistryState>>,
    _ticket: PublicationTicket,
    _live_permit: Option<LiveResourcePermit>,
}

/// Byte-exact durable identity passed from the Registry fence to `SQLite`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct PersistentCollectionCandidate {
    pub(crate) id: RunId,
    pub(crate) operation_key: CreateOperationKey,
    pub(crate) metadata_bytes: u64,
}

/// Single owner of retained Runs and their bounded creation-key mappings.
pub(crate) struct RunRegistry {
    state: Arc<RwLock<RegistryState>>,
    creation_stripes: [Arc<AsyncMutex<()>>; CREATION_STRIPES],
    creation_hash: RandomState,
    archive_stripes: [AsyncMutex<()>; CREATION_STRIPES],
    qualification_stats: QualificationStats,
}

impl Default for RunRegistry {
    fn default() -> Self {
        Self::with_stats(QualificationStats::default())
    }
}

impl RunRegistry {
    pub(crate) fn with_stats(qualification_stats: QualificationStats) -> Self {
        Self::with_stats_and_resources(qualification_stats, ResourceLimits::default())
    }

    pub(crate) fn with_stats_and_resources(
        qualification_stats: QualificationStats,
        resources: ResourceLimits,
    ) -> Self {
        Self {
            state: Arc::new(RwLock::new(RegistryState {
                record_capacity: resources.retained_runs.unwrap_or(usize::MAX),
                live_capacity: resources.live_runs.unwrap_or(usize::MAX),
                metadata_capacity: resources.metadata_bytes,
                control_budget: crate::resources::ControlBudgets::new(
                    resources.control_state_bytes,
                ),
                ..RegistryState::default()
            })),
            creation_stripes: std::array::from_fn(|_| Arc::new(AsyncMutex::new(()))),
            creation_hash: RandomState::new(),
            archive_stripes: std::array::from_fn(|_| AsyncMutex::new(())),
            qualification_stats,
        }
    }
    pub(crate) fn control_budget(&self) -> crate::resources::ControlBudgets {
        read_lock(&self.state).control_budget.clone()
    }

    pub(crate) fn recovered_with_resources(
        runs: Vec<(CreateOperationKey, Arc<Run>, Arc<AtomicU64>)>,
        qualification_stats: QualificationStats,
        resources: ResourceLimits,
    ) -> Self {
        let registry = Self::with_stats_and_resources(qualification_stats, resources);
        {
            let mut state = write_lock(&registry.state);
            for (operation_key, run, metadata_bytes) in runs {
                let id = run.id;
                if run.is_running() {
                    *super::mutex_lock(&run.live_permit) =
                        Some(LiveResourcePermit::track(&state, id, true));
                }
                if !run.is_running() {
                    super::mutex_lock(&state.terminal_pending).push(id);
                }
                let metadata_charge = metadata_bytes.load(Ordering::Acquire)
                    + super::resident_run_owner_bytes()
                    + run.resident_metadata_bytes();
                state.retained_metadata_bytes += metadata_charge;
                let previous_run = state.runs.insert(
                    id,
                    RegistryEntry {
                        run,
                        operation_key: Some(operation_key.clone()),
                        stop_operation: None,
                        metadata_bytes: Some(metadata_bytes),
                        metadata_charge,
                        archive_readers: Some(0),
                        residency: RegistryResidency::Retained,
                    },
                );
                let previous_key = state.creation_runs.insert(operation_key, id);
                debug_assert!(previous_run.is_none());
                debug_assert!(previous_key.is_none());
            }
        }
        registry.sync_stats();
        registry
    }

    pub(crate) fn restore_handoff(
        &self,
        stop_operations: Vec<HandoffStopOperation>,
        closed_inputs: HashMap<RunId, crate::handoff::HandoffClosedInput>,
        input_drains: &crate::native_control::InputDrainGate,
        owner_wake: &crate::native_runtime::OwnerWake,
        retention: &crate::RetentionBudget,
    ) -> Result<(), ProtocolError> {
        {
            let mut state = write_lock(&self.state);
            state.control_budget = input_drains.control_budget();
            for closed in closed_inputs.into_values() {
                let crate::handoff::HandoffClosedInput {
                    run_id: id,
                    resize_revision,
                    current_size,
                    input_state,
                    clipboard,
                } = closed;
                let service = crate::native_service::NativeService::new(true);
                let after = input_state.terminal_replies.covers_after_output_byte;
                let through = input_state.terminal_replies.through_output_byte;
                let input = if input_state == HandoffInputState::coverage(after, through) {
                    service.confirm_empty_closed_input(current_size);
                    ClosedInput::Coverage { after, through }
                } else {
                    let owner = NativeControlOwner::closed_with_input_state(
                        id,
                        input_state,
                        current_size,
                        input_drains.clone(),
                        owner_wake.clone(),
                    );
                    owner.bind_service(service.clone());
                    ClosedInput::Ledger(owner)
                };
                state.closed.insert(
                    id,
                    ClosedRunReceipts {
                        clipboard: clipboard
                            .map(|snapshot| {
                                snapshot.restore_closed(retention.clipboard_budget(), through)
                            })
                            .transpose()?,
                        resize_revision,
                        input: Some(input),
                        service: Some(service),
                        stop: None,
                    },
                );
            }
        }
        self.restore_handoff_stop_operations(stop_operations)
    }

    fn restore_handoff_stop_operations(
        &self,
        stop_operations: Vec<HandoffStopOperation>,
    ) -> Result<(), ProtocolError> {
        let invalid = |message: String| ProtocolError::new(ErrorCode::InvalidRequest, message);
        let mut run_ids = HashSet::with_capacity(stop_operations.len());
        let mut keys = HashSet::with_capacity(stop_operations.len());
        let mut state = write_lock(&self.state);
        for operation in &stop_operations {
            operation.validate().map_err(invalid)?;
            if !run_ids.insert(operation.run_id) {
                return Err(invalid(
                    "handoff native Stop ledger contains a duplicate Run".to_owned(),
                ));
            }
            if !keys.insert(operation.operation_key.clone()) {
                return Err(invalid(
                    "handoff native Stop ledger contains a duplicate key".to_owned(),
                ));
            }
            if state
                .runs
                .get(&operation.run_id)
                .is_some_and(|entry| entry.stop_operation.is_some())
                || state
                    .closed
                    .get(&operation.run_id)
                    .is_some_and(|entry| entry.stop.is_some())
            {
                return Err(invalid(
                    "handoff native Stop ledger duplicates a restored operation".to_owned(),
                ));
            }
        }
        state
            .stop_runs
            .try_reserve(stop_operations.len())
            .map_err(|error| {
                ProtocolError::new(
                    ErrorCode::Internal,
                    format!("failed to reserve handed-off native Stop keys: {error}"),
                )
            })?;
        for operation in stop_operations {
            let charge = usize::try_from(operation.control_memory_bytes()).map_err(|_| {
                invalid("handed-off Stop control charge does not fit host".to_owned())
            })?;
            let HandoffStopOperation {
                run_id: id,
                operation_key: key,
                outcome,
            } = operation;
            let memory = state
                .control_budget
                .lifecycle
                .reserve(charge)
                .ok_or_else(|| {
                    invalid("handed-off Stop control state exceeds preserved policy".to_owned())
                })?;
            let cell = Arc::new(StopOperationCell::from_settled(outcome.into_result()));
            let record = StopOperationRecord {
                key: key.clone(),
                cell,
                memory,
            };
            if let Some(resident) = state.runs.get_mut(&id) {
                resident.stop_operation = Some(record);
            } else {
                state.closed.entry(id).or_default().stop = Some(Box::new(record));
            }
            let previous = state.stop_runs.insert(key, id);
            debug_assert!(previous.is_none());
        }
        Ok(())
    }

    fn sync_stats(&self) {
        let state = read_lock(&self.state);
        sync_registry_stats(&self.qualification_stats, &state);
    }

    /// Acquire the bounded per-key owner before dispatching physical launch work.
    pub(crate) async fn lock_creation(
        &self,
        operation_key: &CreateOperationKey,
    ) -> OwnedMutexGuard<()> {
        let stripe = self.creation_stripe(operation_key);
        Arc::clone(&self.creation_stripes[stripe])
            .lock_owned()
            .await
    }

    fn creation_stripe(&self, operation_key: &CreateOperationKey) -> usize {
        let mut hasher = self.creation_hash.build_hasher();
        hasher.write(operation_key.as_str().as_bytes());
        usize::try_from(hasher.finish() % CREATION_STRIPES as u64)
            .expect("creation stripe index fits usize")
    }

    #[cfg(test)]
    pub(crate) fn shares_creation_stripe(
        &self,
        left: &CreateOperationKey,
        right: &CreateOperationKey,
    ) -> bool {
        self.creation_stripe(left) == self.creation_stripe(right)
    }

    /// Read the existing key owner without creation admission or Backend work.
    pub(crate) fn observe_creation(
        &self,
        operation_key: &CreateOperationKey,
    ) -> Result<ctxmux_protocol::CreationObservation, ProtocolError> {
        operation_key
            .validate()
            .map_err(|error| ProtocolError::new(ErrorCode::InvalidRequest, error.to_string()))?;
        let state = read_lock(&self.state);
        // Reservations are bounded by the existing admitted creation owners;
        // they are not retained history or a second key index.
        if state
            .reservations
            .values()
            .any(|reservation| reservation.operation_key.as_ref() == Some(operation_key))
        {
            return Err(ProtocolError::new(
                ErrorCode::BackendUnavailable,
                "Run creation is temporarily fenced by an unpublished Registry reservation",
            ));
        }
        let Some(entry) = creation_entry(&state, operation_key)? else {
            return Ok(ctxmux_protocol::CreationObservation::NotRetained {
                operation_key: operation_key.clone(),
            });
        };
        match entry.residency {
            RegistryResidency::Retained => Ok(ctxmux_protocol::CreationObservation::Retained {
                operation_key: operation_key.clone(),
                run: Box::new(entry.run.info()),
            }),
            RegistryResidency::Collecting(_) | RegistryResidency::Removing => {
                Err(ProtocolError::new(
                    ErrorCode::BackendUnavailable,
                    "Run creation is temporarily unavailable while its retained owner is being replaced or removed",
                ))
            }
        }
    }

    /// Resolve a completed creation while its key stripe is exclusively held.
    pub(crate) fn resolve_creation_info(
        &self,
        operation_key: &CreateOperationKey,
        request: &CreationRequest,
    ) -> Result<Option<RunInfo>, ProtocolError> {
        let state = read_lock(&self.state);
        if let Some(reservation) = state
            .reservations
            .values()
            .find(|reservation| reservation.operation_key.as_ref() == Some(operation_key))
        {
            return Err(
                if reservation
                    .request
                    .as_ref()
                    .is_none_or(|owned| owned == request)
                {
                    ProtocolError::new(
                        ErrorCode::BackendUnavailable,
                        "Run creation is temporarily fenced by an unpublished Registry reservation",
                    )
                } else {
                    ProtocolError::new(
                        ErrorCode::CreationConflict,
                        "Run creation operation key is reserved for a different request",
                    )
                },
            );
        }
        let Some(entry) = creation_entry(&state, operation_key)? else {
            return Ok(None);
        };
        if !request.matches_run(&entry.run) {
            return Err(ProtocolError::new(
                ErrorCode::CreationConflict,
                "Run creation operation key is already bound to a different request",
            ));
        }
        match entry.residency {
            RegistryResidency::Retained => Ok(Some(entry.run.info())),
            RegistryResidency::Collecting(_) | RegistryResidency::Removing => {
                Err(ProtocolError::new(
                    ErrorCode::BackendUnavailable,
                    "Run creation is temporarily unavailable while its retained owner is being \
                     replaced or removed",
                ))
            }
        }
    }

    /// Reserve one projected memory-only record before Backend mutation.
    ///
    /// The current Registry count and every uncommitted ticket are evaluated
    /// under the same write lock. A ticket may fund only its own publication
    /// by fencing one exact terminal candidate; its possible net release is
    /// never exposed as slack to another ticket.
    pub(crate) fn reserve_memory_publication(
        &self,
        new_run_id: RunId,
        operation_key: Option<CreateOperationKey>,
        metadata_bytes: u64,
    ) -> Result<PublicationReservation, ProtocolError> {
        self.reserve_publication(new_run_id, operation_key, None, Some(metadata_bytes))
    }

    /// Reserve persistent record and metadata capacity before `SQLite` or spawn.
    pub(crate) fn reserve_persistent_publication(
        &self,
        new_run_id: RunId,
        operation_key: CreateOperationKey,
        request: CreationRequest,
        new_metadata_bytes: u64,
    ) -> Result<PublicationReservation, ProtocolError> {
        self.reserve_publication(
            new_run_id,
            Some(operation_key),
            Some(request),
            Some(new_metadata_bytes.saturating_add(super::resident_run_owner_bytes())),
        )
    }

    fn reserve_publication(
        &self,
        new_run_id: RunId,
        operation_key: Option<CreateOperationKey>,
        request: Option<CreationRequest>,
        new_metadata_bytes: Option<u64>,
    ) -> Result<PublicationReservation, ProtocolError> {
        let mut state = write_lock(&self.state);
        debug_assert!(!state.runs.contains_key(&new_run_id));
        debug_assert!(
            operation_key
                .as_ref()
                .is_none_or(|key| !state.creation_runs.contains_key(key))
        );

        if state.live_resources.load(Ordering::Acquire) >= state.live_capacity {
            // An input/cleanup clone can briefly outlive terminal publication.
            // Reclaim only proven closed owners, on pressure rather than every
            // create, so terminal history never pins descriptor admission.
            for entry in state.runs.values() {
                entry.run.release_closed_resources();
            }
        }
        if state.live_resources.load(Ordering::Acquire) >= state.live_capacity {
            return Err(ProtocolError::new(
                ErrorCode::RunCapacity,
                format!(
                    "physical live Run resources exhausted at {} slots",
                    state.live_capacity
                ),
            ));
        }
        let candidates = if request.is_some() {
            // An admitted persistent identity belongs to SQLite. Starting a
            // different Run cannot reclaim it for Registry bookkeeping.
            self.qualification_stats.record_candidate_selection(0);
            Vec::new()
        } else {
            let selection = select_publication_candidates(&state, new_metadata_bytes);
            self.qualification_stats
                .record_candidate_selection(selection.evaluated);
            selection.result?
        };
        reserve_registry_insertion_capacity(&mut state)?;
        let mut removed = Vec::new();
        removed
            .try_reserve_exact(candidates.len())
            .map_err(|error| {
                ProtocolError::new(
                    ErrorCode::Internal,
                    format!("failed to reserve Registry replacement memory: {error}"),
                )
            })?;

        state.next_ticket = state
            .next_ticket
            .checked_add(1)
            .expect("Registry publication ticket does not overflow");
        let ticket = PublicationTicket(state.next_ticket);
        for candidate in &candidates {
            let entry = state
                .runs
                .get_mut(candidate)
                .expect("selected collection candidate remains retained");
            debug_assert_eq!(entry.residency, RegistryResidency::Retained);
            entry.residency = RegistryResidency::Collecting(ticket);
        }
        let persistent = request.is_some();
        let previous = state.reservations.insert(
            ticket,
            RegistryReservation {
                new_run_id,
                operation_key,
                request,
                new_metadata_bytes,
                candidates: candidates.clone(),
            },
        );
        debug_assert!(previous.is_none());
        self.qualification_stats
            .record_candidate_fences(candidates.len());
        sync_registry_stats(&self.qualification_stats, &state);

        let mut detached = Vec::with_capacity(candidates.len());
        for candidate in &candidates {
            let entry = state
                .runs
                .get(candidate)
                .expect("fenced collection candidate remains retained");
            match entry.run.detach_collection_resources() {
                Ok(resources) => detached.extend(resources),
                Err(error) => {
                    restore_reservation(&mut state, ticket);
                    sync_registry_stats(&self.qualification_stats, &state);
                    drop(state);
                    drop(detached);
                    return Err(ProtocolError::new(
                        ErrorCode::Internal,
                        format!("failed to fence retained Run replacement: {error}"),
                    ));
                }
            }
        }
        let live_permit = LiveResourcePermit::track(&state, new_run_id, persistent);
        drop(state);
        drop(detached);
        Ok(PublicationReservation {
            state: Arc::clone(&self.state),
            qualification_stats: self.qualification_stats.clone(),
            ticket: Some(ticket),
            removed,
            live_permit: Some(live_permit),
            metadata_bytes: new_metadata_bytes.unwrap_or(0),
        })
    }

    /// Atomically publish one Run, its key, and the rollback-owner disposition.
    pub(crate) fn publish_creation(
        &self,
        operation_key: CreateOperationKey,
        pending: PendingPublication,
        reservation: Option<&mut PublicationReservation>,
    ) -> RunInfo {
        let run = Arc::clone(pending.run());
        let id = run.id;
        let activate_persistence =
            run.persistence_mode == super::PersistenceMode::PersistentCapable;
        let publication_run = Arc::clone(&run);
        let mut state = write_lock(&self.state);
        debug_assert!(!state.creation_runs.contains_key(&operation_key));
        debug_assert!(!state.runs.contains_key(&id));
        let memory_metadata_bytes = reservation.as_ref().map_or_else(
            || publication_run.registry_metadata_bytes(Some(&operation_key)),
            |reservation| reservation.metadata_bytes,
        );
        let (removed, entry_operation_key) = if let Some(reservation) = reservation {
            debug_assert!(Arc::ptr_eq(&self.state, &reservation.state));
            bind_live_permit(&run, reservation.live_permit.take());
            consume_reservation(&mut state, reservation, id, Some(&operation_key))
        } else {
            (Vec::new(), Some(operation_key.clone()))
        };
        let metadata_owner = publication_run
            .persistent_metadata_owner()
            .unwrap_or_else(|| Arc::new(AtomicU64::new(memory_metadata_bytes)));
        let metadata_charge = if activate_persistence {
            metadata_owner.load(Ordering::Acquire)
                + super::resident_run_owner_bytes()
                + publication_run.resident_metadata_bytes()
        } else {
            memory_metadata_bytes
        };
        state.retained_metadata_bytes += metadata_charge;
        state.runs.insert(
            id,
            RegistryEntry {
                run,
                operation_key: entry_operation_key,
                stop_operation: None,
                metadata_bytes: Some(metadata_owner),
                metadata_charge,
                archive_readers: activate_persistence.then_some(0),
                residency: RegistryResidency::Retained,
            },
        );
        state.creation_runs.insert(operation_key, id);
        let cleanup_reservation = pending.into_published_reservation();
        self.qualification_stats
            .record_exact_replacements(removed.len());
        sync_registry_stats(&self.qualification_stats, &state);
        drop(state);
        drop(removed);
        drop(cleanup_reservation);
        if activate_persistence {
            publication_run.activate_persistence_after_publication();
        }
        publication_run.info()
    }

    /// Publish one non-creation-backed Run, currently only a tmux import or test seam.
    pub(crate) fn publish_unkeyed(&self, run: Arc<Run>, mut reservation: PublicationReservation) {
        let id = run.id;
        let mut state = write_lock(&self.state);
        debug_assert!(Arc::ptr_eq(&self.state, &reservation.state));
        bind_live_permit(&run, reservation.live_permit.take());
        let metadata_bytes = reservation.metadata_bytes;
        let (removed, entry_operation_key) =
            consume_reservation(&mut state, &mut reservation, id, None);
        debug_assert!(entry_operation_key.is_none());
        state.retained_metadata_bytes += metadata_bytes;
        let previous = state.runs.insert(
            id,
            RegistryEntry {
                run,
                operation_key: None,
                stop_operation: None,
                metadata_bytes: Some(Arc::new(AtomicU64::new(metadata_bytes))),
                metadata_charge: metadata_bytes,
                archive_readers: None,
                residency: RegistryResidency::Retained,
            },
        );
        debug_assert!(previous.is_none());
        self.qualification_stats
            .record_exact_replacements(removed.len());
        sync_registry_stats(&self.qualification_stats, &state);
        drop(state);
        drop(removed);
    }

    /// Atomically bind or recover one native Stop operation while the exact
    /// retained Run remains pinned. The Registry lock orders the funded key
    /// index and receipt; the returned daemon settlement admits Native Stop
    /// cooperatively after the Registry lock is released.
    #[allow(
        clippy::too_many_lines,
        reason = "one Registry lock orders receipt funding and exact key binding before daemon-owned Stop admission"
    )]
    pub(crate) fn begin_recoverable_stop(
        &self,
        id: RunId,
        key: StopOperationKey,
    ) -> Result<RecoverableStopAdmission, ControlFailure> {
        key.validate().map_err(|error| {
            control_not_applied(ProtocolError::new(
                ErrorCode::InvalidRequest,
                error.to_string(),
            ))
        })?;

        let mut state = write_lock(&self.state);
        if let Some(bound_id) = state.stop_runs.get(&key).copied() {
            if bound_id != id {
                return Err(stop_operation_conflict(
                    "native Stop operation key is already bound to another Run",
                ));
            }
            let entry = state.runs.get(&id).ok_or_else(|| {
                control_not_applied(ProtocolError::new(
                    ErrorCode::Internal,
                    "native Stop key index lost its retained Run",
                ))
            })?;
            if entry.residency != RegistryResidency::Retained {
                return Err(control_not_applied(ProtocolError::new(
                    ErrorCode::BackendUnavailable,
                    format!("Run {id} is being collected"),
                )));
            }
            let record = entry.stop_operation.as_ref().ok_or_else(|| {
                control_not_applied(ProtocolError::new(
                    ErrorCode::Internal,
                    "native Stop key index lost its per-Run operation",
                ))
            })?;
            if record.key != key {
                return Err(control_not_applied(ProtocolError::new(
                    ErrorCode::Internal,
                    "native Stop key index disagrees with its per-Run operation",
                )));
            }
            return Ok(RecoverableStopAdmission::Retry(RecoverableStopFlight {
                run: Arc::clone(&entry.run),
                cell: Arc::clone(&record.cell),
            }));
        }

        let entry = state.runs.get(&id).ok_or_else(|| {
            control_not_applied(ProtocolError::new(
                ErrorCode::RunNotFound,
                format!("Run {id} does not exist"),
            ))
        })?;
        if entry.residency != RegistryResidency::Retained {
            return Err(control_not_applied(ProtocolError::new(
                ErrorCode::BackendUnavailable,
                format!("Run {id} is being collected"),
            )));
        }
        if entry.stop_operation.is_some() {
            return Err(stop_operation_conflict(
                "Run already belongs to another native Stop operation",
            ));
        }
        state.stop_runs.try_reserve(1).map_err(|error| {
            control_not_applied(ProtocolError::new(
                ErrorCode::Internal,
                format!("failed to reserve native Stop key ownership: {error}"),
            ))
        })?;

        let memory = state
            .control_budget
            .lifecycle
            .reserve(stop_receipt_charge(
                &key,
                crate::native_control::INPUT_RESULT_DIAGNOSTIC_RESERVE_BYTES,
            ))
            .ok_or_else(|| {
                control_not_applied(ProtocolError::new(
                    ErrorCode::ControlBackpressure,
                    "daemon lifecycle control_state_bytes cannot fund a Stop receipt before its side effect",
                ))
            })?;
        let entry = state
            .runs
            .get_mut(&id)
            .expect("validated retained Run remains Registry-owned");
        // Validate capability before binding. Actual cooperative admission is
        // daemon-owned settlement work, outside the Registry write lock.
        entry.run.native_control().map_err(control_not_applied)?;
        let cell = Arc::new(StopOperationCell::new());
        entry.stop_operation = Some(StopOperationRecord {
            key: key.clone(),
            cell: Arc::clone(&cell),
            memory,
        });
        let run = Arc::clone(&entry.run);
        let previous = state.stop_runs.insert(key.clone(), id);
        debug_assert!(previous.is_none());
        Ok(RecoverableStopAdmission::Owner {
            flight: RecoverableStopFlight {
                run: Arc::clone(&run),
                cell: Arc::clone(&cell),
            },
            settlement: RecoverableStopSettlement {
                id,
                key,
                cell,
                run,
                waiting: false,
            },
        })
    }

    pub(crate) fn settle_recoverable_stop(
        &self,
        settlement: RecoverableStopSettlement,
        result: ControlResult,
    ) {
        let RecoverableStopSettlement {
            id,
            key,
            cell,
            run: _,
            waiting: _,
        } = settlement;
        let remove = matches!(
            &result,
            Err(failure) if failure.disposition == CommandDisposition::NotApplied
        );
        let mut state = write_lock(&self.state);
        let entry = state
            .runs
            .get_mut(&id)
            .expect("in-flight Stop operation pins its retained Run");
        let record = entry
            .stop_operation
            .as_mut()
            .expect("in-flight Stop operation keeps its per-Run record");
        assert_eq!(record.key, key, "Stop settlement retains its exact key");
        assert!(
            Arc::ptr_eq(&record.cell, &cell),
            "Stop settlement retains its exact result cell"
        );
        if remove {
            entry.stop_operation = None;
            let mapped = state.stop_runs.remove(&key);
            debug_assert_eq!(mapped, Some(id));
        } else {
            // No later retry mutates this settled result. Return unused
            // diagnostic credit while the Registry still pins the sole record.
            let diagnostic_bytes = result
                .as_ref()
                .err()
                .map_or(0, |failure| failure.error.message.len());
            record
                .memory
                .settle_stop(stop_receipt_charge(&key, diagnostic_bytes));
        }
        cell.settle(result);
    }

    /// Snapshot only complete Stop operations for a same-incarnation planned
    /// exec. The request drain must have settled every admitted owner first;
    /// a pending cell aborts the reversible handoff phase.
    pub(crate) fn handoff_stop_operations(&self) -> Result<Vec<HandoffStopOperation>, String> {
        let state = read_lock(&self.state);
        let mut operations = Vec::with_capacity(state.stop_runs.len());
        let resident = state.runs.iter().filter_map(|(id, entry)| {
            entry
                .stop_operation
                .as_ref()
                .map(|record| (id, entry.residency, record))
        });
        let closed = state.closed.iter().filter_map(|(id, entry)| {
            entry
                .stop
                .as_deref()
                .map(|record| (id, RegistryResidency::Retained, record))
        });
        for (id, residency, record) in resident.chain(closed) {
            if residency != RegistryResidency::Retained {
                return Err(format!(
                    "Run {id} native Stop operation is crossing collection at handoff"
                ));
            }
            let result = record
                .cell
                .settled()
                .ok_or_else(|| format!("Run {id} has a pending recoverable Stop at handoff"))?;
            let outcome = match result {
                Ok(ControlReceipt::Stop { disposition }) => {
                    HandoffStopOutcome::Accepted { disposition }
                }
                Ok(_) => {
                    return Err(format!(
                        "Run {id} native Stop ledger retained another receipt kind"
                    ));
                }
                Err(failure) if failure.disposition == CommandDisposition::Unknown => {
                    HandoffStopOutcome::Unknown { failure }
                }
                Err(_) => {
                    return Err(format!(
                        "Run {id} native Stop ledger retained a not-applied result"
                    ));
                }
            };
            let operation = HandoffStopOperation {
                run_id: *id,
                operation_key: record.key.clone(),
                outcome,
            };
            operation.validate()?;
            operations.push(operation);
        }
        operations.sort_by_key(|operation| operation.run_id.to_string());
        Ok(operations)
    }

    /// Check publication without pinning a Run or waiting behind mutation.
    pub(crate) fn try_is_published(&self, id: RunId) -> Option<bool> {
        let state = match self.state.try_read() {
            Ok(state) => state,
            Err(std::sync::TryLockError::Poisoned(error)) => error.into_inner(),
            Err(std::sync::TryLockError::WouldBlock) => return None,
        };
        Some(state.runs.contains_key(&id))
    }

    pub(crate) fn snapshot_closed_input(
        &self,
    ) -> Result<Vec<crate::handoff::HandoffClosedInput>, String> {
        let state = read_lock(&self.state);
        state
            .closed
            .iter()
            .filter_map(|(id, entry)| Some((id, entry, entry.input.as_ref()?)))
            .map(|(id, entry, input)| {
                let input_state = input.snapshot()?;
                Ok(crate::handoff::HandoffClosedInput {
                    run_id: *id,
                    clipboard: entry.clipboard.as_ref().map(|owner| owner.handoff()),
                    resize_revision: entry.resize_revision,
                    current_size: entry
                        .service
                        .as_ref()
                        .and_then(crate::native_service::NativeService::current_size),
                    input_state,
                })
            })
            .collect()
    }

    pub(crate) fn closed_clipboard_owner(
        &self,
        id: RunId,
    ) -> Option<Arc<crate::clipboard::ClipboardOwner>> {
        read_lock(&self.state).closed.get(&id)?.clipboard.clone()
    }

    pub(crate) fn closed_input_owner(
        &self,
        id: RunId,
        input_drains: &crate::native_control::InputDrainGate,
        owner_wake: &crate::native_runtime::OwnerWake,
    ) -> Option<NativeControlOwner> {
        let state = read_lock(&self.state);
        let entry = state.closed.get(&id)?;
        let input = entry.input.as_ref()?;
        Some(match input {
            ClosedInput::Ledger(owner) => owner.clone(),
            ClosedInput::Coverage { after, through } => {
                NativeControlOwner::closed_with_input_state(
                    id,
                    HandoffInputState::coverage(*after, *through),
                    entry
                        .service
                        .as_ref()
                        .and_then(crate::native_service::NativeService::current_size),
                    input_drains.clone(),
                    owner_wake.clone(),
                )
            }
        })
    }

    pub(crate) fn closed_service_and_resize(
        &self,
        id: RunId,
    ) -> (Option<crate::native_service::NativeService>, Option<u64>) {
        read_lock(&self.state)
            .closed
            .get(&id)
            .map_or((None, None), |entry| {
                (entry.service.clone(), Some(entry.resize_revision))
            })
    }

    pub(crate) fn check_stop_key_owner(
        &self,
        id: RunId,
        key: &StopOperationKey,
    ) -> Result<(), ControlFailure> {
        let state = read_lock(&self.state);
        if state.stop_runs.get(key).is_some_and(|owner| *owner != id) {
            return Err(stop_operation_conflict(
                "native Stop operation key is already bound to another Run",
            ));
        }
        Ok(())
    }

    pub(crate) fn park_terminal_runs(&self) {
        const BATCH: usize = 128;
        let mut state = write_lock(&self.state);
        let pending = super::mutex_lock(&state.terminal_pending).take(BATCH);
        let mut deferred = Vec::new();
        let mut released = Vec::new();
        for id in pending {
            if let Some(entry) = discard_idle_archive(&mut state, id) {
                released.push(entry);
            } else if state.runs.contains_key(&id) {
                deferred.push(id);
            }
        }
        {
            let mut pending = super::mutex_lock(&state.terminal_pending);
            for id in deferred {
                pending.push(id);
            }
        }
        if !released.is_empty() {
            sync_registry_stats(&self.qualification_stats, &state);
        }
        drop(state);
        drop(released);
    }

    pub(crate) async fn lock_archive(&self, id: RunId) -> tokio::sync::MutexGuard<'_, ()> {
        let stripe = usize::try_from(self.creation_hash.hash_one(id) % CREATION_STRIPES as u64)
            .expect("archive stripe index fits usize");
        self.archive_stripes[stripe].lock().await
    }

    pub(crate) fn cache_archive(
        &self,
        operation_key: CreateOperationKey,
        run: Arc<Run>,
        metadata_bytes: Arc<AtomicU64>,
    ) {
        let id = run.id;
        let mut state = write_lock(&self.state);
        let closed = state.closed.remove(&id);
        let metadata_charge = metadata_bytes.load(Ordering::Acquire)
            + super::resident_run_owner_bytes()
            + run.resident_metadata_bytes();
        state.retained_metadata_bytes += metadata_charge;
        let previous = state.creation_runs.insert(operation_key.clone(), id);
        assert!(
            previous.is_none(),
            "archive creation key has no resident owner"
        );
        let previous = state.runs.insert(
            id,
            RegistryEntry {
                run,
                operation_key: Some(operation_key),
                stop_operation: closed.and_then(|owner| owner.stop).map(|record| *record),
                metadata_bytes: Some(metadata_bytes),
                metadata_charge,
                archive_readers: Some(0),
                residency: RegistryResidency::Retained,
            },
        );
        assert!(previous.is_none(), "archive has no resident owner");
        sync_registry_stats(&self.qualification_stats, &state);
    }

    pub(crate) fn pin_for_read(&self, id: RunId) -> Result<Option<PinnedRun>, ProtocolError> {
        let mut state = write_lock(&self.state);
        let Some(entry) = state.runs.get_mut(&id) else {
            return Ok(None);
        };
        let run = pin_entry(id, entry)?;
        let guard = entry.archive_readers.as_mut().map(|readers| {
            *readers += 1;
            ArchiveReadGuard {
                state: Arc::clone(&self.state),
                qualification_stats: self.qualification_stats.clone(),
                id,
            }
        });
        Ok(Some((run, guard)))
    }

    /// Atomically clone a long-lived owner while the Registry still owns it.
    pub(crate) fn pin(&self, id: RunId) -> Result<Option<Arc<Run>>, ProtocolError> {
        let state = read_lock(&self.state);
        let Some(entry) = state.runs.get(&id) else {
            return Ok(None);
        };
        pin_entry(id, entry).map(Some)
    }

    /// Reclaim one already-terminal, unpinned, quiescent Run entirely in memory.
    ///
    /// This shares the exact eligibility notion `collection_ordinal` encodes for
    /// exact replacement: a running, attached, pinned, still-controlled, or
    /// not-yet-quiescent Run is refused, and the same irreversible descriptor
    /// detach closes the native PTY owners exactly once before the entry leaves
    /// the Registry. Removal never spawns and never funds a successor, so it
    /// needs no publication ticket, overlap permit, or capacity admission.
    pub(crate) fn remove_memory(&self, id: RunId) -> Result<(), ProtocolError> {
        let mut state = write_lock(&self.state);
        let removed = take_removable_entry(&mut state, id)?;
        sync_registry_stats(&self.qualification_stats, &state);
        drop(state);
        // Drop the detached descriptors and the Run outside the Registry lock.
        drop(removed);
        Ok(())
    }

    /// Fence one eligible terminal Run for an in-flight durable removal.
    ///
    /// The exact candidate identity is returned so the persistence actor can
    /// delete the same row; the Registry entry stays `Removing` (blocking pins,
    /// candidate selection, and key resolution) until the returned owner either
    /// commits the exact in-memory removal or is dropped, which restores it.
    pub(crate) fn begin_persistent_removal(
        &self,
        id: RunId,
    ) -> Result<(PersistentCollectionCandidate, PersistentRemoval), ProtocolError> {
        let mut state = write_lock(&self.state);
        let entry = validate_removable_entry(&state, id)?;
        let candidate = PersistentCollectionCandidate {
            id,
            operation_key: entry.operation_key.clone().ok_or_else(|| {
                ProtocolError::new(
                    ErrorCode::Internal,
                    format!("persistent Run {id} has no exact creation key to remove"),
                )
            })?,
            metadata_bytes: entry
                .metadata_bytes
                .as_ref()
                .ok_or_else(|| {
                    ProtocolError::new(
                        ErrorCode::Internal,
                        format!("persistent Run {id} has no durable metadata accounting"),
                    )
                })?
                .load(Ordering::Acquire),
        };
        // Detach and drop descriptors before durable work, proving Backend-local
        // quiescence exactly as exact replacement does; the entry is otherwise
        // fully restorable if the durable delete fails.
        let detached = state
            .runs
            .get(&id)
            .expect("validated removal candidate remains Registry-owned")
            .run
            .detach_collection_resources()
            .map_err(|error| {
                ProtocolError::new(
                    ErrorCode::Internal,
                    format!("failed to fence Run {id} for removal: {error}"),
                )
            })?;
        state
            .runs
            .get_mut(&id)
            .expect("validated removal candidate remains Registry-owned")
            .residency = RegistryResidency::Removing;
        sync_registry_stats(&self.qualification_stats, &state);
        drop(state);
        drop(detached);
        Ok((
            candidate,
            PersistentRemoval {
                state: Arc::clone(&self.state),
                qualification_stats: self.qualification_stats.clone(),
                id: Some(id),
            },
        ))
    }

    /// Copy current public state without creating a long-lived Run owner.
    pub(crate) fn info(&self, id: RunId) -> Option<RunInfo> {
        read_lock(&self.state)
            .runs
            .get(&id)
            .map(|entry| entry.run.info())
    }

    /// Copy one ascending page of thin Run summaries without pinning any Run.
    ///
    /// `after` is an exclusive `RunId` cursor and `limit` is the already-clamped
    /// page size. Runs are ordered by ascending id — the same order a caller sees
    /// sorting ids as strings (see [`RunId`]'s ordering docs) — so a caller pages
    /// deterministically by feeding back the previous page's last id. The return
    /// is `(summaries, has_more)`: `has_more` is true when at least one retained
    /// Run sorts after the last row on this page, which the caller turns into a
    /// `next_cursor`.
    ///
    /// The registry stores Runs in a `HashMap`, so this collects the ids that
    /// pass the cursor under the read lock and partially sorts only enough of
    /// them to fill the page plus one lookahead; it never materializes a fully
    /// sorted clone of the whole fleet. Every residency is listed, matching the
    /// prior whole-fleet behavior — a Run mid-collection or mid-removal is still
    /// a Run the operator can see until it is gone.
    pub(crate) fn list_summaries_after(
        &self,
        after: Option<RunId>,
        limit: usize,
    ) -> (Vec<RunSummary>, bool) {
        Self::resident_page(&read_lock(&self.state), after, limit)
    }

    /// For a catalogue without startup history, all retained Runs are resident
    /// until the first archive is parked. Check coverage and take the page under
    /// the same read lock so that parking cannot open a hole in the page.
    pub(crate) fn page_before_first_archive(
        &self,
        after: Option<RunId>,
        limit: usize,
    ) -> Option<(Vec<RunSummary>, bool)> {
        let state = read_lock(&self.state);
        (!state.has_parked_archive).then(|| Self::resident_page(&state, after, limit))
    }

    fn resident_page(
        state: &RegistryState,
        after: Option<RunId>,
        limit: usize,
    ) -> (Vec<RunSummary>, bool) {
        // Gather the ids strictly greater than the cursor, then select the
        // smallest `limit + 1` of them. `select_nth_unstable` is linear and
        // avoids sorting the entire keyspace when the fleet dwarfs one page; the
        // extra element is the cheap lookahead that proves whether more remains.
        let mut ids: Vec<RunId> = state
            .runs
            .keys()
            .copied()
            .filter(|id| after.is_none_or(|cursor| *id > cursor))
            .collect();
        let lookahead = limit.saturating_add(1);
        if ids.len() > lookahead {
            ids.select_nth_unstable(limit);
            ids.truncate(lookahead);
        }
        ids.sort_unstable();
        let has_more = ids.len() > limit;
        ids.truncate(limit);
        let summaries = ids
            .into_iter()
            .filter_map(|id| state.runs.get(&id).map(|entry| entry.run.summary()))
            .collect();
        (summaries, has_more)
    }

    pub(crate) fn list_live_after(&self, after: Option<RunId>, limit: usize) -> Vec<RunSummary> {
        use std::ops::Bound::{Excluded, Unbounded};

        let state = read_lock(&self.state);
        let mut after = after;
        let mut summaries = Vec::new();
        loop {
            let remaining = limit - summaries.len();
            if remaining == 0 {
                return summaries;
            }
            let bounds = (after.map_or(Unbounded, Excluded), Unbounded);
            let ids: Vec<_> = read_lock(&state.live_ids)
                .range(bounds)
                .take(remaining)
                .copied()
                .collect();
            let exhausted = ids.len() < remaining;
            after = ids.last().copied();
            summaries.extend(
                ids.into_iter()
                    .filter_map(|id| state.runs.get(&id))
                    .filter(|entry| entry.residency == RegistryResidency::Retained)
                    .map(|entry| entry.run.summary())
                    .filter(|summary| summary.state.is_running()),
            );
            if exhausted {
                return summaries;
            }
        }
    }

    /// Pin only tmux Runs that still belong to ordinary Registry shutdown.
    ///
    /// The later Collecting state will be filtered under this same lock rather
    /// than cloning the whole Registry before testing Backend ownership.
    pub(crate) fn pin_tmux_for_shutdown(&self) -> Vec<Arc<Run>> {
        read_lock(&self.state)
            .runs
            .values()
            .filter(|entry| {
                entry.residency == RegistryResidency::Retained
                    && matches!(&entry.run.incarnation_control, Some(RunControl::Tmux(_)))
            })
            .map(|entry| Arc::clone(&entry.run))
            .collect()
    }

    /// Pin only live native owners whose derived state can cross a planned exec.
    pub(crate) fn pin_native_for_checkpoint(&self) -> Vec<Arc<Run>> {
        read_lock(&self.state)
            .runs
            .values()
            .filter(|entry| {
                entry.residency == RegistryResidency::Retained
                    && matches!(&entry.run.incarnation_control, Some(RunControl::Native(_)))
                    && crate::mutex_lock(&entry.run.state).is_running()
            })
            .map(|entry| Arc::clone(&entry.run))
            .collect()
    }

    /// Retain each Native owner with live work or an unsettled terminal receipt.
    pub(crate) fn pin_native_for_shutdown(&self) -> Vec<Arc<Run>> {
        read_lock(&self.state)
            .runs
            .values()
            .filter(|entry| {
                entry.residency == RegistryResidency::Retained
                    && matches!(&entry.run.incarnation_control, Some(RunControl::Native(_)))
                    && !entry.run.cold_shutdown_ready()
            })
            .map(|entry| Arc::clone(&entry.run))
            .collect()
    }

    /// Copy operator-visible native wait-authority failures without taking a
    /// child owner or attempting cleanup.
    pub(crate) fn native_wait_failures(&self) -> Vec<(RunId, String)> {
        read_lock(&self.state)
            .runs
            .iter()
            .filter_map(|(id, entry)| match &entry.run.incarnation_control {
                Some(RunControl::Native(control)) => {
                    control.wait_authority_failure().map(|error| (*id, error))
                }
                Some(RunControl::Tmux(_)) | None => None,
            })
            .collect()
    }

    pub(crate) fn snapshot(&self) -> Vec<Arc<Run>> {
        read_lock(&self.state)
            .runs
            .values()
            .map(|entry| Arc::clone(&entry.run))
            .collect()
    }

    #[cfg(test)]
    pub(crate) fn publish_unkeyed_for_test(&self, run: Arc<Run>) {
        let id = run.id;
        let mut state = write_lock(&self.state);
        state.runs.insert(
            id,
            RegistryEntry {
                run,
                operation_key: None,
                stop_operation: None,
                metadata_bytes: None,
                metadata_charge: 0,
                archive_readers: None,
                residency: RegistryResidency::Retained,
            },
        );
    }

    /// Lower the live-Run admission ceiling to what the process fd budget funds.
    ///
    /// Only ever clamps downward: the default ceiling is the descriptor
    /// concurrency target `FD_BUDGET_LIVE_RUNS`, and a funded ceiling at or above
    /// it changes nothing. When descriptors are scarce this makes admission
    /// refuse with the designed `run_capacity` at the honest, descriptor-derived
    /// ceiling instead of the daemon hitting EMFILE mid-spawn. Startup-only,
    /// before the socket is published, so no reservation or Collecting fence is
    /// in flight.
    pub(crate) fn clamp_live_capacity(&self, funded_ceiling: usize) {
        let mut state = write_lock(&self.state);
        state.live_capacity = state.live_capacity.min(funded_ceiling);
    }

    #[cfg(test)]
    pub(crate) fn closed_run_observation_bytes() -> usize {
        std::mem::size_of::<(RunId, ClosedRunReceipts)>()
            + crate::native_service::resident_service_owner_bytes()
    }

    #[cfg(test)]
    pub(crate) fn residency_counts(&self) -> (usize, usize, usize, usize) {
        let state = read_lock(&self.state);
        (
            state.runs.len(),
            state.creation_runs.len(),
            state.closed.len(),
            state
                .closed
                .values()
                .filter(|entry| matches!(entry.input, Some(ClosedInput::Ledger(_))))
                .count(),
        )
    }

    #[cfg(test)]
    pub(crate) fn record_capacity(&self) -> usize {
        read_lock(&self.state).record_capacity
    }

    #[cfg(test)]
    pub(crate) fn with_record_capacity(record_capacity: usize) -> Self {
        let registry = Self::default();
        write_lock(&registry.state).record_capacity = record_capacity;
        registry
    }

    #[cfg(test)]
    pub(crate) fn set_record_capacity_for_test(&self, record_capacity: usize) {
        write_lock(&self.state).record_capacity = record_capacity;
    }
}

impl PublicationReservation {
    pub(crate) fn persistent_candidates(&self) -> Vec<PersistentCollectionCandidate> {
        let ticket = self
            .ticket
            .expect("active publication reservation owns one ticket");
        let state = read_lock(&self.state);
        let reservation = state
            .reservations
            .get(&ticket)
            .expect("active publication ticket remains registered");
        debug_assert!(reservation.new_metadata_bytes.is_some());
        reservation
            .candidates
            .iter()
            .map(|id| {
                let entry = state
                    .runs
                    .get(id)
                    .expect("persistent candidate remains Registry-owned");
                PersistentCollectionCandidate {
                    id: *id,
                    operation_key: entry
                        .operation_key
                        .clone()
                        .expect("persistent native Run has an exact creation key"),
                    metadata_bytes: entry
                        .metadata_bytes
                        .as_ref()
                        .expect("persistent candidate has metadata accounting")
                        .load(Ordering::Acquire),
                }
            })
            .collect()
    }

    pub(crate) fn into_unresolved(mut self) -> Option<UnresolvedPublicationReservation> {
        self.ticket
            .take()
            .map(|ticket| UnresolvedPublicationReservation {
                _state: Arc::clone(&self.state),
                _ticket: ticket,
                _live_permit: self.live_permit.take(),
            })
    }
}

impl Drop for PublicationReservation {
    fn drop(&mut self) {
        let Some(ticket) = self.ticket.take() else {
            return;
        };
        let mut state = write_lock(&self.state);
        restore_reservation(&mut state, ticket);
        sync_registry_stats(&self.qualification_stats, &state);
    }
}

/// Validate that `id` names a Run eligible for reclamation, returning a typed
/// error otherwise. This is the single source of the removal eligibility rules
/// and must agree with `Run::collection_ordinal`: not running (`InvalidRunState`
/// mirrors how recovered Runs reject state changes), not fenced, and owned only
/// by the Registry with a proven terminal ordinal and quiescent Backend
/// (`BackendUnavailable`), else absent (`RunNotFound`, so removal is idempotent).
fn validate_removable_entry(
    state: &RegistryState,
    id: RunId,
) -> Result<&RegistryEntry, ProtocolError> {
    let Some(entry) = state.runs.get(&id) else {
        return Err(ProtocolError::new(
            ErrorCode::RunNotFound,
            format!("Run {id} does not exist"),
        ));
    };
    if entry.residency != RegistryResidency::Retained {
        return Err(ProtocolError::new(
            ErrorCode::BackendUnavailable,
            format!("Run {id} is already being replaced or removed"),
        ));
    }
    if entry.run.is_running() {
        return Err(ProtocolError::new(
            ErrorCode::InvalidRunState,
            format!("Run {id} is still running; stop it before removing"),
        ));
    }
    if Arc::strong_count(&entry.run) != 1 {
        return Err(ProtocolError::new(
            ErrorCode::BackendUnavailable,
            format!("Run {id} is attached or in use and cannot be removed"),
        ));
    }
    if entry.run.collection_ordinal().is_none() {
        return Err(ProtocolError::new(
            ErrorCode::BackendUnavailable,
            format!("Run {id} has not reached collectable quiescence"),
        ));
    }
    Ok(entry)
}

fn bind_live_permit(run: &Run, permit: Option<LiveResourcePermit>) {
    let mut slot = super::mutex_lock(&run.live_permit);
    if !run.is_running()
        && let Some(permit) = &permit
    {
        permit.mark_terminal();
    }
    *slot = permit;
}

fn pin_entry(id: RunId, entry: &RegistryEntry) -> Result<Arc<Run>, ProtocolError> {
    match entry.residency {
        RegistryResidency::Retained => Ok(Arc::clone(&entry.run)),
        RegistryResidency::Collecting(_) | RegistryResidency::Removing => Err(ProtocolError::new(
            ErrorCode::BackendUnavailable,
            format!(
                "Run {id} is temporarily unavailable while its retained owner is being \
                         replaced or removed"
            ),
        )),
    }
}

pub(crate) type PinnedRun = (Arc<Run>, Option<ArchiveReadGuard>);

pub(crate) struct ArchiveReadGuard {
    state: Arc<RwLock<RegistryState>>,
    qualification_stats: QualificationStats,
    id: RunId,
}

impl Drop for ArchiveReadGuard {
    fn drop(&mut self) {
        let mut state = write_lock(&self.state);
        if let Some(readers) = state
            .runs
            .get_mut(&self.id)
            .and_then(|entry| entry.archive_readers.as_mut())
        {
            *readers -= 1;
        }
        let removed = discard_idle_archive(&mut state, self.id);
        if removed.is_some() {
            sync_registry_stats(&self.qualification_stats, &state);
        } else if state
            .runs
            .get(&self.id)
            .is_some_and(|entry| entry.archive_readers == Some(0) && !entry.run.is_running())
        {
            super::mutex_lock(&state.terminal_pending).push(self.id);
        }
        drop(state);
        drop(removed);
    }
}

fn discard_idle_archive(state: &mut RegistryState, id: RunId) -> Option<RegistryEntry> {
    let entry = state.runs.get_mut(&id)?;
    if entry.archive_readers != Some(0)
        || entry.residency != RegistryResidency::Retained
        || Arc::strong_count(&entry.run) != 1
        || entry.run.collection_ordinal().is_none()
        || !entry.run.durable_terminal_confirmed()
        || entry
            .stop_operation
            .as_ref()
            .is_some_and(|record| record.cell.settled().is_none())
    {
        return None;
    }
    let resize_revision = entry.run.handoff_resize_revision().ok()?;
    let _detached = entry.run.detach_collection_resources().ok()?;
    let input = match &entry.run.incarnation_control {
        Some(RunControl::Native(input)) => Some(input.archive_input()),
        _ => None,
    };
    let stop = entry.stop_operation.take().map(Box::new);
    if input.is_some() || stop.is_some() {
        let service = entry.run.native_service.clone();
        if let Some(service) = &service {
            service.release_binding();
        }
        let previous = state.closed.insert(
            id,
            ClosedRunReceipts {
                clipboard: entry.run.clipboard.clone(),
                resize_revision,
                input,
                service,
                stop,
            },
        );
        debug_assert!(previous.is_none());
    }
    // A parked Run remains in the durable catalogue even without a receipt.
    // Do not infer complete coverage again from cache hits or later removals.
    state.has_parked_archive = true;
    Some(remove_registry_entry(state, id))
}

/// Remove one exact Registry entry and its key mappings, returning the owned
/// entry so its `Arc<Run>` and detached descriptors drop outside the lock. The
/// caller must have validated eligibility while holding the same write lock.
fn remove_registry_entry(state: &mut RegistryState, id: RunId) -> RegistryEntry {
    let removed = state
        .runs
        .remove(&id)
        .expect("validated removal candidate remains Registry-owned");
    state.retained_metadata_bytes = state
        .retained_metadata_bytes
        .saturating_sub(removed.metadata_charge);
    if let Some(operation_key) = &removed.operation_key {
        let mapped = state.creation_runs.remove(operation_key);
        debug_assert_eq!(mapped, Some(id));
    }
    if let Some(stop_operation) = &removed.stop_operation {
        let mapped = state.stop_runs.remove(&stop_operation.key);
        debug_assert_eq!(mapped, Some(id));
    }
    removed
}

/// Validate, detach descriptors, and remove one eligible entry under one lock.
fn take_removable_entry(
    state: &mut RegistryState,
    id: RunId,
) -> Result<RemovedEntry, ProtocolError> {
    validate_removable_entry(state, id)?;
    let detached = state
        .runs
        .get(&id)
        .expect("validated removal candidate remains Registry-owned")
        .run
        .detach_collection_resources()
        .map_err(|error| {
            ProtocolError::new(
                ErrorCode::Internal,
                format!("failed to detach Run {id} descriptors for removal: {error}"),
            )
        })?;
    Ok(RemovedEntry {
        _entry: remove_registry_entry(state, id),
        _detached: detached,
    })
}

/// Carry the removed Registry entry and its detached Native resources out of
/// the Registry lock before dropping them.
struct RemovedEntry {
    _detached: Option<DetachedRunResources>,
    _entry: RegistryEntry,
}

/// RAII owner of one in-flight durable removal fence.
///
/// While held, the fenced entry stays `Removing`. `commit` performs the exact
/// in-memory removal after the durable delete succeeds; `Drop` without a commit
/// restores `Retained`, so a failed or unclassified durable delete leaves the
/// Run fully intact and re-resolvable.
#[must_use = "a durable removal fence must be committed or restored"]
pub(crate) struct PersistentRemoval {
    state: Arc<RwLock<RegistryState>>,
    qualification_stats: QualificationStats,
    id: Option<RunId>,
}

impl PersistentRemoval {
    /// Remove the fenced entry and its key mappings after a durable COMMIT.
    pub(crate) fn commit(mut self) {
        let id = self.id.take().expect("removal fence commits exactly once");
        let mut state = write_lock(&self.state);
        debug_assert_eq!(
            state.runs.get(&id).map(|entry| entry.residency),
            Some(RegistryResidency::Removing)
        );
        let removed = remove_registry_entry(&mut state, id);
        sync_registry_stats(&self.qualification_stats, &state);
        drop(state);
        drop(removed);
    }
}

impl Drop for PersistentRemoval {
    fn drop(&mut self) {
        let Some(id) = self.id.take() else {
            return;
        };
        let mut state = write_lock(&self.state);
        if let Some(entry) = state.runs.get_mut(&id) {
            debug_assert_eq!(entry.residency, RegistryResidency::Removing);
            entry.residency = RegistryResidency::Retained;
        }
        let removed = discard_idle_archive(&mut state, id);
        sync_registry_stats(&self.qualification_stats, &state);
        drop(state);
        drop(removed);
    }
}

fn restore_reservation(state: &mut RegistryState, ticket: PublicationTicket) {
    let Some(reservation) = state.reservations.remove(&ticket) else {
        debug_assert!(false, "active publication ticket remains registered");
        return;
    };
    for candidate in reservation.candidates {
        let entry = state
            .runs
            .get_mut(&candidate)
            .expect("uncommitted candidate remains in the Registry");
        debug_assert_eq!(entry.residency, RegistryResidency::Collecting(ticket));
        entry.residency = RegistryResidency::Retained;
    }
}

fn sync_registry_stats(telemetry: &QualificationStats, registry_state: &RegistryState) {
    let collecting = registry_state
        .reservations
        .values()
        .filter(|reservation| !reservation.candidates.is_empty())
        .count();
    telemetry.set_many(&[
        (QualificationGauge::RetainedRuns, registry_state.runs.len()),
        (
            QualificationGauge::CreationKeys,
            registry_state.creation_runs.len(),
        ),
        (
            QualificationGauge::PublicationReservations,
            registry_state.reservations.len(),
        ),
        (QualificationGauge::CollectingTickets, collecting),
    ]);
}

fn consume_reservation(
    state: &mut RegistryState,
    reservation_owner: &mut PublicationReservation,
    new_run_id: RunId,
    operation_key: Option<&CreateOperationKey>,
) -> (Vec<RegistryEntry>, Option<CreateOperationKey>) {
    let ticket = reservation_owner
        .ticket
        .take()
        .expect("publication consumes one active Registry ticket");
    let reservation = state
        .reservations
        .remove(&ticket)
        .expect("publication ticket remains registered");
    debug_assert_eq!(reservation.new_run_id, new_run_id);
    debug_assert_eq!(reservation.operation_key.as_ref(), operation_key);
    debug_assert!(reservation_owner.removed.is_empty());
    debug_assert!(reservation_owner.removed.capacity() >= reservation.candidates.len());
    for candidate in reservation.candidates {
        let removed = remove_registry_entry(state, candidate);
        debug_assert_eq!(removed.residency, RegistryResidency::Collecting(ticket));
        reservation_owner.removed.push(removed);
    }
    (
        std::mem::take(&mut reservation_owner.removed),
        reservation.operation_key,
    )
}
