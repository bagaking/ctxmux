//! Cooperative Run output ownership for the sole Native reactor.
//!
//! Every output/transition/binding unlock wakes a reactor that actually deferred
//! on that mutex. A turn acquires raw admission before reading a PTY: a busy client
//! view cannot make this actor read bytes and then wait with an unowned tail.
use crate::persistence::OutputBinding;
use crate::{OutputLog, PersistenceMode, PersistentRun, Run, published_output::PublishedOutput};
use std::sync::{
    Mutex, MutexGuard, TryLockError,
    atomic::{AtomicBool, Ordering},
};

/// Raw observations change only at real admission/retention, independently of
/// optional terminal parsing or export. Status/List never acquire a VT lock.
#[derive(Clone, Copy)]
pub(crate) struct OutputFacts {
    pub(crate) latest_output_bytes: u64,
    pub(crate) first_available_byte: u64,
    pub(crate) retained_bytes: usize,
}
pub(crate) struct OutputOwner {
    log: Mutex<OutputLog>,
    facts: std::sync::Arc<Mutex<OutputFacts>>,
}
impl OutputOwner {
    pub(crate) fn new(mut log: OutputLog) -> Self {
        let facts = std::sync::Arc::new(Mutex::new(log.current_facts()));
        log.facts = Some(std::sync::Arc::clone(&facts));
        Self {
            log: Mutex::new(log),
            facts,
        }
    }
    pub(crate) fn snapshot(&self) -> OutputFacts {
        *crate::mutex_lock(&self.facts)
    }
}
impl std::ops::Deref for OutputOwner {
    type Target = Mutex<OutputLog>;
    fn deref(&self) -> &Self::Target {
        &self.log
    }
}
pub(crate) const fn resident_output_facts_bytes() -> usize {
    std::mem::size_of::<Mutex<OutputFacts>>() + 2 * std::mem::size_of::<usize>()
}

#[derive(Default)]
pub(crate) struct OutputDeferrals {
    pub(crate) output: AtomicBool,
    persistence: AtomicBool,
    transition: AtomicBool,
}

pub(crate) enum OutputTurnWait {
    RunOwner,
    SharedJournal,
}

impl OutputTurnWait {
    pub(crate) const fn pressure(self) -> Option<bool> {
        match self {
            Self::RunOwner => Some(true),
            Self::SharedJournal => None,
        }
    }
}

pub(crate) struct RunOwnerGuard<'a, T> {
    guard: Option<MutexGuard<'a, T>>,
    run: &'a Run,
    changed: Option<&'a tokio::sync::Notify>,
    deferred: Option<&'a AtomicBool>,
}
impl<T> std::ops::Deref for RunOwnerGuard<'_, T> {
    type Target = T;
    fn deref(&self) -> &T {
        self.guard.as_ref().unwrap()
    }
}
impl<T> std::ops::DerefMut for RunOwnerGuard<'_, T> {
    fn deref_mut(&mut self) -> &mut T {
        self.guard.as_mut().unwrap()
    }
}
impl<T> Drop for RunOwnerGuard<'_, T> {
    fn drop(&mut self) {
        drop(self.guard.take());
        if let Some(changed) = self.changed {
            changed.notify_waiters();
        }
        if self
            .deferred
            .is_some_and(|deferred| deferred.swap(false, Ordering::AcqRel))
            && let Some(owner) = &self.run.native_runs
        {
            owner.owner_wake().wake_output();
        }
    }
}
impl Run {
    fn owner_signals<T>(
        &self,
        mutex: &Mutex<T>,
    ) -> (Option<&tokio::sync::Notify>, Option<&AtomicBool>) {
        let address = std::ptr::from_ref(mutex).cast::<()>();
        if address == std::ptr::from_ref(&*self.output).cast::<()>() {
            (
                Some(&self.output_unlocked),
                Some(&self.output_deferrals.output),
            )
        } else if address == std::ptr::from_ref(&self.persistence).cast::<()>() {
            (
                Some(&self.persistence_unlocked),
                Some(&self.output_deferrals.persistence),
            )
        } else if address == std::ptr::from_ref(&self.persistence_transition).cast::<()>() {
            (None, Some(&self.output_deferrals.transition))
        } else {
            (None, None)
        }
    }

    pub(crate) fn lock_owner<'a, T>(&'a self, mutex: &'a Mutex<T>) -> RunOwnerGuard<'a, T> {
        let (changed, deferred) = self.owner_signals(mutex);
        RunOwnerGuard {
            guard: Some(crate::mutex_lock(mutex)),
            run: self,
            changed,
            deferred,
        }
    }
    pub(crate) fn try_owner<'a, T>(&'a self, mutex: &'a Mutex<T>) -> Option<RunOwnerGuard<'a, T>> {
        let (changed, deferred) = self.owner_signals(mutex);
        let acquire = || match mutex.try_lock() {
            Ok(guard) => Some(guard),
            Err(TryLockError::Poisoned(error)) => Some(error.into_inner()),
            Err(TryLockError::WouldBlock) => None,
        };
        if let Some(guard) = acquire() {
            return Some(RunOwnerGuard {
                guard: Some(guard),
                run: self,
                changed,
                deferred,
            });
        }
        // Shared owners register their wake at the caller before retrying.
        deferred?.store(true, Ordering::Release);
        // Retry after registering so a concurrent unlock cannot strand this Run.
        acquire().map(|guard| RunOwnerGuard {
            guard: Some(guard),
            run: self,
            changed,
            deferred,
        })
    }
    pub(crate) fn try_output_protected_from(&self) -> Option<u64> {
        if self.persistence_mode == PersistenceMode::MemoryOnly {
            return Some(u64::MAX);
        }
        Some(
            self.try_owner(&self.persistence)?
                .active()
                .map_or(0, PersistentRun::retention_protected_from),
        )
    }
    pub(crate) fn try_output_turn(&self) -> Result<(NativeOutputTurn<'_>, usize), OutputTurnWait> {
        let transition = if self.persistence_mode == PersistenceMode::PersistentCapable {
            Some(
                self.try_owner(&self.persistence_transition)
                    .ok_or(OutputTurnWait::RunOwner)?,
            )
        } else {
            None
        };
        let output = self
            .try_owner(&self.output)
            .ok_or(OutputTurnWait::RunOwner)?;
        let persistence = if self.persistence_mode == PersistenceMode::PersistentCapable {
            let publication = self
                .try_owner(&self.persistence)
                .ok_or(OutputTurnWait::RunOwner)?;
            if matches!(
                &*publication,
                crate::PersistenceBinding::CommittedPendingActivation {
                    publication_lost: false,
                    ..
                }
            ) {
                return Err(OutputTurnWait::RunOwner);
            }
            publication.active().cloned()
        } else {
            None
        };
        let binding = self.durable_output();
        if self.persistence_mode == PersistenceMode::PersistentCapable && binding.is_none() {
            // Staged Start and true rollback own no authorized journal.
            return Err(OutputTurnWait::RunOwner);
        }
        let mut turn = NativeOutputTurn {
            run: self,
            journal: None,
            journal_unavailable: false,
            output,
            _transition: transition,
            persistence,
            binding,
        };
        let capacity = turn.reserve()?;
        Ok((turn, capacity))
    }
}

pub(crate) struct NativeOutputTurn<'a> {
    run: &'a Run,
    journal: Option<RunOwnerGuard<'a, PublishedOutput>>,
    journal_unavailable: bool,
    output: RunOwnerGuard<'a, OutputLog>,
    _transition: Option<RunOwnerGuard<'a, ()>>,
    persistence: Option<PersistentRun>,
    binding: Option<&'a OutputBinding>,
}
impl NativeOutputTurn<'_> {
    fn protected_from(&self) -> u64 {
        if self.run.persistence_mode == PersistenceMode::MemoryOnly {
            return u64::MAX;
        }
        self.persistence
            .as_ref()
            .map_or(0, PersistentRun::retention_protected_from)
    }
    fn reserve(&mut self) -> Result<usize, OutputTurnWait> {
        // Register before observing the committed cursor so a concurrent commit
        // either exposes room here or wakes this original reader after settling.
        if let Some(durable) = &self.persistence
            && self.output.latest_output_bytes() > durable.retention_protected_from()
        {
            durable.request_output_wake();
        }
        if let Some(durable) = &self.persistence
            && !durable.is_failed()
            && durable.queue_has_room()
            && self.output.latest_output_bytes() > durable.next_replay_start()
        {
            let replay = self.output.offer_replay(durable.next_replay_start());
            durable.request_output_wake();
            let _accepted = durable.append(self.run.id, replay);
        }
        let mut capacity = self.read_capacity();
        if capacity == 0
            && let Some(durable) = &self.persistence
        {
            // A quiet peer's pending commit can hold shared hot replay funding.
            // Register before the recheck so that its commit either makes room
            // now or wakes this reader when the actor publishes settlement.
            durable.request_output_wake();
            capacity = self.read_capacity();
        }
        let Some(binding) = self.binding.filter(|_| capacity != 0) else {
            return Ok(capacity);
        };
        let owner = binding.published();
        // Reoffer already sealed debt and check local funding before taking
        // the shared journal. Its guard covers the new PTY read and seal.
        let mut journal = if let Some(guard) = self.run.try_owner(owner) {
            guard
        } else {
            binding.request_wake();
            self.run
                .try_owner(owner)
                .ok_or(OutputTurnWait::SharedJournal)?
        };
        let capacity = match journal.reserve(self.run.id, self.output.latest_output_bytes()) {
            Ok(available) => {
                if available == 0 {
                    binding.request_wake();
                }
                capacity.min(available)
            }
            Err(error) => {
                self.journal_unavailable = true;
                if journal.funding_error_changed(&error) {
                    let _ = crate::diagnostics::record(format_args!(
                        "ctxmuxd cannot fund same-boot output for {}: {error}",
                        self.run.id
                    ));
                }
                0
            }
        };
        self.journal = Some(journal);
        Ok(capacity)
    }
    fn read_capacity(&self) -> usize {
        let protected = self.protected_from();
        let uncommitted = self.output.latest_output_bytes().saturating_sub(protected);
        let per_run_available = self
            .run
            .retention_budget
            .per_run_limit()
            .saturating_sub(usize::try_from(uncommitted).unwrap_or(usize::MAX));
        let reclaimable =
            usize::try_from(protected.saturating_sub(self.output.first_available_byte()))
                .unwrap_or(usize::MAX)
                .min(self.output.retained_bytes());
        self.run
            .retention_budget
            .available_for_read(
                self.run.id,
                crate::native_runtime::OUTPUT_READ_BUFFER_BYTES
                    .min(self.run.retention_budget.per_run_limit()),
                reclaimable,
            )
            .min(per_run_available)
    }
    pub(crate) fn journal_unavailable(&self) -> bool {
        self.journal_unavailable
    }
    pub(crate) fn has_unoffered(&self) -> bool {
        // A quiet child can have private startup bytes to reoffer if the
        // first active Append is refused. Activation wakes the existing lane.
        self.binding
            .is_some_and(|binding| self.output.latest_output_bytes() > binding.offered())
    }
    pub(crate) fn record(
        mut self,
        data: &[u8],
        reply_turn: Option<crate::native_control::TerminalReplyTurn<'_>>,
    ) -> bool {
        let run = self.run;
        if let Some(journal) = self.journal.as_mut() {
            journal.publish(
                run.id,
                self.binding
                    .expect("sealed output has an original Run")
                    .epoch(),
                self.output.latest_output_bytes(),
                data,
                self.persistence.is_none(),
            );
        }
        // An actor settlement can now reuse unrelated slots. This Run's new
        // span cannot be settled before the original OutputLog offers it.
        self.journal.take();
        run.record_output_locked(
            data.into(),
            &mut self.output,
            self.persistence.as_ref(),
            reply_turn,
        );
        let unoffered = self.has_unoffered();
        drop(self);
        // No output lock survives into cross-Run reclamation.
        run.retention_budget.reclaim_excess(run.id);
        unoffered
    }
    pub(crate) fn mark_source_gap(&mut self) -> u64 {
        self.output.mark_source_gap()
    }
}

impl Drop for NativeOutputTurn<'_> {
    fn drop(&mut self) {
        if let Some(journal) = &mut self.journal {
            journal.retire_unpublished();
        }
    }
}
