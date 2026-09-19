//! Fixed cleanup and finalization lanes. Only the workers wait on a mailbox.
use std::{
    io,
    sync::{
        Arc, Mutex, OnceLock,
        mpsc::{self, Receiver, SyncSender, TrySendError},
    },
    thread,
    time::Instant,
};

use ctxmux_protocol::RunId;

use super::{CleanupOutcome, FinalizeJob, OwnerWake, WorkerJob, execute_cleanup};
use crate::Run;

/// Closed readers for admitted cleanups. Installed only once the owner has
/// dropped the original entries. The actual cleanup result claims its `RunId`.
type ShutdownCleanups = OnceLock<Mutex<Vec<(RunId, Arc<Run>)>>>;

#[derive(Clone, Copy)]
pub(super) enum WorkerKind {
    Cleanup,
    Finalize,
}

pub(super) struct Request {
    pub(super) job: WorkerJob,
    #[cfg(test)]
    pub(super) postlude: Option<super::tests::WorkerPostlude>,
    #[cfg(all(test, target_os = "linux"))]
    pub(super) terminal_before_completion_send:
        Option<super::tests::shutdown_terminal_facts::FenceHold>,
}

pub(super) enum Outcome {
    Cleaned(CleanupOutcome),
    Finalized,
}

pub(super) struct Completion {
    pub(super) run_id: RunId,
    kind: WorkerKind,
    outcome: Option<Outcome>,
    shutdown_cleanups: Option<Arc<ShutdownCleanups>>,
}

impl Completion {
    pub(super) fn take(&mut self) -> Outcome {
        self.outcome.take().expect("one original worker outcome")
    }

    fn take_shutdown_cleanup(&self) -> Option<Arc<Run>> {
        let mut cleanups = crate::mutex_lock(self.shutdown_cleanups.as_ref()?.get()?);
        let index = cleanups
            .iter()
            .position(|(run_id, _)| *run_id == self.run_id)?;
        Some(cleanups.swap_remove(index).1)
    }
}

impl Drop for Completion {
    fn drop(&mut self) {
        let Some(Outcome::Cleaned(outcome)) = self.outcome.take() else {
            return;
        };
        // Both a buffered result and a send to the closed receiver carry the
        // original outcome here. Release the handoff lock before publication.
        let drained = self.take_shutdown_cleanup();
        match outcome {
            CleanupOutcome::Terminal { state } => {
                if let Some(run) = drained {
                    FinalizeJob {
                        run: Arc::clone(&run),
                        state,
                    }
                    .publish();
                    run.native_entry_retired();
                }
            }
            CleanupOutcome::Resume { watching, .. } => {
                watching.preserve_on_owner_stop();
            }
            CleanupOutcome::AuthorityLost { control } => {
                std::mem::forget(control);
            }
        }
    }
}

pub(super) struct Workers {
    cleanup: Lane,
    finalize: Lane,
    completions: Receiver<Completion>,
    completion_tx: SyncSender<Completion>,
    shutdown_cleanups: Arc<ShutdownCleanups>,
    wake: OwnerWake,
    pub(super) finalize_retry: Option<Instant>,
}

impl Workers {
    pub(super) fn start(cleanups: usize, finalizers: usize, wake: &OwnerWake) -> io::Result<Self> {
        let capacity = cleanups
            .checked_add(finalizers)
            .ok_or_else(|| io::Error::other("Native worker result capacity exceeds usize"))?;
        // A lane keeps a slot charged until the owner consumes its completion.
        // Its queued, executing and published work together fit the original
        // worker allowance. No worker waits for a full result channel.
        let (sender, completions) = mpsc::sync_channel(capacity);
        let shutdown_cleanups = Arc::new(ShutdownCleanups::new());
        let cleanup = Lane::start(
            cleanups,
            WorkerKind::Cleanup,
            &sender,
            wake,
            Some(&shutdown_cleanups),
        )?;
        let finalize = Lane::start(finalizers, WorkerKind::Finalize, &sender, wake, None)?;
        Ok(Self {
            cleanup,
            finalize,
            completions,
            completion_tx: sender,
            shutdown_cleanups,
            wake: wake.clone(),
            finalize_retry: None,
        })
    }

    pub(super) fn has_capacity(&self, kind: WorkerKind) -> bool {
        match kind {
            WorkerKind::Cleanup => self.cleanup.has_capacity(),
            WorkerKind::Finalize => {
                self.finalize.has_capacity()
                    && self
                        .finalize_retry
                        .is_none_or(|deadline| Instant::now() >= deadline)
            }
        }
    }

    #[allow(
        clippy::result_large_err,
        reason = "a failed dispatch returns the original owning job without allocation"
    )]
    pub(super) fn submit(&mut self, kind: WorkerKind, request: Request) -> Result<(), WorkerJob> {
        let result = self.lane_mut(kind).requests.try_send(request);
        let result = match result {
            Err(TrySendError::Disconnected(request)) if matches!(kind, WorkerKind::Finalize) => {
                // No receiver can take this job. Restore the original bounded
                // service before handing off its still-owned exit status.
                match Lane::start(
                    self.finalize.limit,
                    kind,
                    &self.completion_tx,
                    &self.wake,
                    None,
                ) {
                    Ok(lane) => {
                        // Completions sent by the old group still own their slots.
                        self.finalize.requests = lane.requests;
                        self.finalize.requests.try_send(request)
                    }
                    Err(error) => {
                        if self.finalize_retry.is_none() {
                            let _ = crate::diagnostics::record(format_args!(
                                "ctxmuxd Native terminal publication waiting for a worker: {error}"
                            ));
                        }
                        Err(TrySendError::Disconnected(request))
                    }
                }
            }
            other => other,
        };
        match result {
            Ok(()) => {
                self.lane_mut(kind).active += 1;
                if matches!(kind, WorkerKind::Finalize) {
                    self.finalize_retry = None;
                }
                Ok(())
            }
            Err(TrySendError::Disconnected(request) | TrySendError::Full(request)) => {
                Err(request.job)
            }
        }
    }

    #[cfg(test)]
    pub(super) fn disconnect_idle_finalizer(&mut self) {
        assert_eq!(self.finalize.active, 0);
        let (closed, receiver) = mpsc::sync_channel(self.finalize.limit);
        drop(receiver);
        self.finalize.requests = closed;
    }

    pub(super) fn next_completion(&self) -> Option<Completion> {
        self.completions.try_recv().ok()
    }

    pub(super) fn finish_on_owner_stop(&self, drained_cleanups: Vec<(RunId, Arc<Run>)>) {
        if !drained_cleanups.is_empty() {
            assert!(
                self.shutdown_cleanups
                    .set(Mutex::new(drained_cleanups))
                    .is_ok()
            );
        }
    }

    pub(super) fn finish(&mut self, completion: Completion) {
        let kind = completion.kind;
        drop(completion);
        let lane = self.lane_mut(kind);
        lane.active = lane
            .active
            .checked_sub(1)
            .expect("worker completion owns one slot");
    }

    fn lane_mut(&mut self, kind: WorkerKind) -> &mut Lane {
        match kind {
            WorkerKind::Cleanup => &mut self.cleanup,
            WorkerKind::Finalize => &mut self.finalize,
        }
    }
}

struct Lane {
    requests: SyncSender<Request>,
    active: usize,
    limit: usize,
}

impl Lane {
    fn start(
        limit: usize,
        kind: WorkerKind,
        completions: &SyncSender<Completion>,
        wake: &OwnerWake,
        shutdown_cleanups: Option<&Arc<ShutdownCleanups>>,
    ) -> io::Result<Self> {
        let name = match kind {
            WorkerKind::Cleanup => "ctxmux-native-cleanup",
            WorkerKind::Finalize => "ctxmux-native-finalizer",
        };
        let (requests, mailbox) = mpsc::sync_channel(limit);
        let mailbox = Arc::new(Mutex::new(mailbox));
        for _ in 0..limit {
            let mailbox = Arc::clone(&mailbox);
            let completions = completions.clone();
            let wake = wake.clone();
            let shutdown_cleanups = shutdown_cleanups.map(Arc::clone);
            let worker = thread::Builder::new()
                .name(name.to_owned())
                .spawn(move || {
                    run_worker(
                        kind,
                        &mailbox,
                        &completions,
                        &wake,
                        shutdown_cleanups.as_ref(),
                    );
                })?;
            // Workers finish admitted work or exit on mailbox closure.
            drop(worker);
        }
        Ok(Self {
            requests,
            active: 0,
            limit,
        })
    }

    fn has_capacity(&self) -> bool {
        self.active < self.limit
    }
}

fn run_worker(
    kind: WorkerKind,
    mailbox: &Mutex<Receiver<Request>>,
    completions: &SyncSender<Completion>,
    wake: &OwnerWake,
    shutdown_cleanups: Option<&Arc<ShutdownCleanups>>,
) {
    loop {
        let request = crate::mutex_lock(mailbox).recv();
        let Ok(request) = request else { return };
        let run_id = request.job.run_id();
        let outcome = match request.job {
            WorkerJob::Cleanup(job) => Outcome::Cleaned(execute_cleanup(job)),
            WorkerJob::Finalize(job) => {
                job.publish();
                Outcome::Finalized
            }
        };
        #[cfg(test)]
        if let Some(postlude) = request.postlude {
            postlude.wait();
        }
        #[cfg(all(test, target_os = "linux"))]
        let delivery = request.terminal_before_completion_send.and_then(|hold| {
            let Outcome::Cleaned(CleanupOutcome::Terminal { state }) = &outcome else {
                panic!("diagnostic requires the actual reaped Terminal outcome");
            };
            hold.wait(state.clone(), None)
        });
        let delivered = completions
            .send(Completion {
                run_id,
                kind,
                outcome: Some(outcome),
                shutdown_cleanups: shutdown_cleanups.map(Arc::clone),
            })
            .is_ok();
        #[cfg(all(test, target_os = "linux"))]
        if let Some(observed) = delivery {
            let _ = observed.send(delivered);
        }
        if !delivered {
            return;
        }
        wake.wake();
    }
}
