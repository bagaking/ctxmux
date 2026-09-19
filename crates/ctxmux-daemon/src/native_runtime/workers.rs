//! Fixed cleanup and finalization lanes. Only the workers wait on a mailbox.
use std::{
    io,
    panic::AssertUnwindSafe,
    sync::{
        Arc, Mutex,
        mpsc::{self, Receiver, SyncSender, TrySendError},
    },
    thread,
};

use ctxmux_protocol::{NativeServiceFailure, RunId};

use super::{CleanupOutcome, OwnerWake, WorkerJob, execute_cleanup};

#[derive(Clone, Copy)]
pub(super) enum WorkerKind {
    Cleanup,
    Finalize,
}

pub(super) struct Request {
    pub(super) job: WorkerJob,
    #[cfg(test)]
    pub(super) postlude: Option<super::tests::WorkerPostlude>,
}

pub(super) enum Outcome {
    Cleaned(CleanupOutcome),
    Finalized,
}

pub(super) struct Completion {
    pub(super) run_id: RunId,
    kind: WorkerKind,
    outcome: Option<Outcome>,
}

impl Completion {
    pub(super) fn take(&mut self) -> Outcome {
        self.outcome.take().expect("one original worker outcome")
    }
}

impl Drop for Completion {
    fn drop(&mut self) {
        // The owner may stop after dispatch and before receiving the result.
        // Neither dropping the mailbox nor its last message can reap a child.
        match self.outcome.take() {
            Some(Outcome::Cleaned(CleanupOutcome::Resume { watching, .. })) => {
                watching.preserve_on_owner_stop();
            }
            Some(Outcome::Cleaned(CleanupOutcome::AuthorityLost { control })) => {
                std::mem::forget(control);
            }
            _ => {}
        }
    }
}

pub(super) struct Workers {
    cleanup: Lane,
    finalize: Lane,
    completions: Receiver<Completion>,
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
        let cleanup = Lane::start(
            cleanups,
            WorkerKind::Cleanup,
            "ctxmux-native-cleanup",
            &sender,
            wake,
        )?;
        let finalize = Lane::start(
            finalizers,
            WorkerKind::Finalize,
            "ctxmux-native-finalizer",
            &sender,
            wake,
        )?;
        Ok(Self {
            cleanup,
            finalize,
            completions,
        })
    }

    pub(super) fn has_capacity(&self, kind: WorkerKind) -> bool {
        match kind {
            WorkerKind::Cleanup => self.cleanup.has_capacity(),
            WorkerKind::Finalize => self.finalize.has_capacity(),
        }
    }

    #[allow(
        clippy::result_large_err,
        reason = "a failed dispatch returns the original owning job without allocation"
    )]
    pub(super) fn submit(&mut self, kind: WorkerKind, request: Request) -> Result<(), WorkerJob> {
        let lane = self.lane_mut(kind);
        match lane.requests.try_send(request) {
            Ok(()) => {
                lane.active += 1;
                Ok(())
            }
            Err(TrySendError::Disconnected(request) | TrySendError::Full(request)) => {
                Err(request.job)
            }
        }
    }

    pub(super) fn next_completion(&self) -> Option<Completion> {
        self.completions.try_recv().ok()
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
        name: &str,
        completions: &SyncSender<Completion>,
        wake: &OwnerWake,
    ) -> io::Result<Self> {
        let (requests, mailbox) = mpsc::sync_channel(limit);
        let mailbox = Arc::new(Mutex::new(mailbox));
        for _ in 0..limit {
            let mailbox = Arc::clone(&mailbox);
            let completions = completions.clone();
            let wake = wake.clone();
            let worker = thread::Builder::new()
                .name(name.to_owned())
                .spawn(move || {
                    run_worker(kind, &mailbox, &completions, &wake);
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
) {
    loop {
        let request = crate::mutex_lock(mailbox).recv();
        let Ok(request) = request else { return };
        let run_id = request.job.run_id();
        let outcome = match request.job {
            WorkerJob::Cleanup(job) => Outcome::Cleaned(execute_cleanup(job)),
            WorkerJob::Finalize(job) => {
                let publication = crate::diagnostics::catch_native_unwind(AssertUnwindSafe(|| {
                    job.run.publish_terminal(job.state);
                }));
                if publication.is_err() && job.run.is_running() {
                    // The original durable offer may already own the state.
                    // Fence this Run, leaving that offer and the reaped child alone.
                    job.run
                        .native_owner_stopped(NativeServiceFailure::OwnerUnwound);
                }
                Outcome::Finalized
            }
        };
        #[cfg(test)]
        if let Some(postlude) = request.postlude {
            postlude.wait();
        }
        if completions
            .send(Completion {
                run_id,
                kind,
                outcome: Some(outcome),
            })
            .is_err()
        {
            return;
        }
        wake.wake();
    }
}
