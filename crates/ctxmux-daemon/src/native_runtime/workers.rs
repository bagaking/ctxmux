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

use super::shutdown::ShutdownCleanup;
use super::{CleanupOutcome, FinalizeJob, OwnerWake, WorkerJob, execute_cleanup};

/// Admitted cleanups claimed by their original worker after owner shutdown.
type ShutdownCleanups = OnceLock<Mutex<Vec<ShutdownCleanup>>>;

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

    fn take_shutdown_cleanup(&self) -> Option<ShutdownCleanup> {
        let mut cleanups = crate::mutex_lock(self.shutdown_cleanups.as_ref()?.get()?);
        let index = cleanups
            .iter()
            .position(|cleanup| cleanup.run.id == self.run_id)?;
        Some(cleanups.swap_remove(index))
    }
}

impl Drop for Completion {
    fn drop(&mut self) {
        let Some(Outcome::Cleaned(outcome)) = self.outcome.take() else {
            return;
        };
        // Both a buffered result and a send to the closed receiver carry the
        // original outcome here. Release the handoff lock before publication.
        let cleanup = self.take_shutdown_cleanup();
        match outcome {
            CleanupOutcome::Terminal { state } => {
                if let Some(cleanup) = cleanup {
                    cleanup.reaped(state);
                }
                return;
            }
            CleanupOutcome::Resume { watching, .. } => {
                watching.preserve_on_owner_stop();
            }
            CleanupOutcome::AuthorityLost { control } => {
                std::mem::forget(control);
            }
        }
        if let Some(cleanup) = cleanup {
            cleanup.preserve_reader();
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
        let result = match kind {
            WorkerKind::Cleanup => self.cleanup.requests.try_send(request),
            WorkerKind::Finalize => self.finalize.submit_finalizer(
                request,
                &self.completion_tx,
                &self.wake,
                &mut self.finalize_retry,
            ),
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

    pub(super) fn finish_on_owner_stop(&self, admitted: Vec<ShutdownCleanup>) {
        if !admitted.is_empty() {
            assert!(self.shutdown_cleanups.set(Mutex::new(admitted)).is_ok());
        }
    }

    pub(super) fn retire(self) -> RetiredFinalizers {
        // Dropping the serving receiver hands buffered/late cleanup outcomes
        // to their original ShutdownCleanup. Keep the same finalization lane.
        drop(self.completions);
        RetiredFinalizers {
            lane: self.finalize,
            completion_tx: self.completion_tx,
            wake: self.wake,
            retry: self.finalize_retry,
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

pub(super) struct RetiredFinalizers {
    lane: Lane,
    completion_tx: SyncSender<Completion>,
    wake: OwnerWake,
    retry: Option<Instant>,
}

impl RetiredFinalizers {
    pub(super) fn submit(&mut self, job: FinalizeJob) -> Result<(), FinalizeJob> {
        if self.retry.is_some_and(|deadline| Instant::now() < deadline) {
            return Err(job);
        }
        let request = Request {
            job: WorkerJob::Finalize(job),
            #[cfg(test)]
            postlude: None,
            #[cfg(all(test, target_os = "linux"))]
            terminal_before_completion_send: None,
        };
        let result =
            self.lane
                .submit_finalizer(request, &self.completion_tx, &self.wake, &mut self.retry);
        match result {
            Ok(()) => {
                self.retry = None;
                Ok(())
            }
            Err(TrySendError::Disconnected(request) | TrySendError::Full(request)) => {
                let WorkerJob::Finalize(job) = request.job else {
                    unreachable!("only original terminal outcomes reach the finalizer");
                };
                Err(job)
            }
        }
    }
}

struct Lane {
    requests: SyncSender<Request>,
    active: usize,
    limit: usize,
}

impl Lane {
    #[allow(
        clippy::result_large_err,
        reason = "a refused dispatch must return its original owning job"
    )]
    fn submit_finalizer(
        &mut self,
        request: Request,
        completion_tx: &SyncSender<Completion>,
        wake: &OwnerWake,
        retry: &mut Option<Instant>,
    ) -> Result<(), TrySendError<Request>> {
        let request = match self.requests.try_send(request) {
            Err(TrySendError::Disconnected(request)) => request,
            result => return result,
        };
        match Self::start(self.limit, WorkerKind::Finalize, completion_tx, wake, None) {
            Ok(lane) => {
                // Outstanding completions still own their original slots.
                self.requests = lane.requests;
                *retry = None;
                self.requests.try_send(request)
            }
            Err(error) => {
                if retry.is_none() {
                    let _ = crate::diagnostics::record(format_args!(
                        "ctxmuxd Native terminal publication waiting for a worker: {error}"
                    ));
                }
                *retry = Some(Instant::now() + crate::HOST_RESOURCE_BACKOFF);
                Err(TrySendError::Disconnected(request))
            }
        }
    }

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
            hold.wait(state.clone())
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
        if delivered {
            wake.wake();
        } else if matches!(kind, WorkerKind::Cleanup) {
            return;
        }
    }
}
