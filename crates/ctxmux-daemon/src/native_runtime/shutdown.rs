//! Transfer native resources at owner shutdown until the real cleanup outcome arrives.
use super::{
    Arc, FinalizeJob, Lifecycle, NativeEntry, Run, RunState, VecDeque, WorkerJob, set_lifecycle,
};

pub(super) struct ShutdownCleanup {
    pub(super) run: Arc<Run>,
    entry: NativeEntry,
}

/// The original reaped entry, parked with its still-private creation.
pub(crate) struct ReapedShutdownReader(NativeEntry);

impl ReapedShutdownReader {
    pub(crate) fn retire_after_rollback(mut self, run: &Run) {
        self.0.close_rolled_back_output_after_reap(run);
        debug_assert!(self.0.output.is_none());
        drop(self);
        run.native_entry_retired();
    }

    pub(crate) fn preserve_after_owner_stop(self) {
        preserve_unfinished_entry(self.0);
    }
}

impl ShutdownCleanup {
    pub(super) fn reaped(mut self, state: RunState) {
        if self.entry.output.is_some() {
            let Some(reader) = self
                .run
                .park_reaped_reader(ReapedShutdownReader(self.entry))
            else {
                return;
            };
            self.entry = reader.0;
            self.entry.close_rolled_back_output_after_reap(&self.run);
            if self.entry.output.is_some() {
                preserve_unfinished_entry(self.entry);
                return;
            }
        }
        drop(self.entry);
        FinalizeJob {
            run: Arc::clone(&self.run),
            state,
        }
        .publish();
        self.run.native_entry_retired();
    }

    pub(super) fn preserve_reader(self) {
        if self.entry.output.is_some() {
            preserve_unfinished_entry(self.entry);
        }
    }
}

pub(super) fn preserve_shutdown_authority(
    entries: &mut Vec<NativeEntry>,
    queued: &mut VecDeque<WorkerJob>,
) -> Vec<ShutdownCleanup> {
    for job in queued.drain(..) {
        match job {
            WorkerJob::Cleanup(job) => job.watching.preserve_on_owner_stop(),
            WorkerJob::Finalize(job) => {
                set_lifecycle(entries, job.run.id, Lifecycle::Finalizing);
                job.publish();
            }
        }
    }
    let mut admitted = Vec::new();
    for mut entry in entries.drain(..) {
        if let Some(terminal) = entry.terminal.take() {
            if let Some(run) = entry.run.upgrade() {
                ShutdownCleanup { run, entry }.reaped(terminal.state);
            } else if entry.output.is_some() {
                preserve_unfinished_entry(entry);
            }
        } else if matches!(entry.lifecycle, Lifecycle::Cleaning) {
            // A cleanup worker owns the child. Its outcome determines whether
            // the original reader and control holders may now be released.
            if let Some(run) = entry.run.upgrade() {
                admitted.push(ShutdownCleanup { run, entry });
            } else if entry.output.is_some() {
                preserve_unfinished_entry(entry);
            }
        } else if entry.output.is_none() && matches!(entry.lifecycle, Lifecycle::Finalizing) {
            let run = entry.run.upgrade();
            drop(entry);
            if let Some(run) = run {
                run.native_entry_retired();
            }
        } else {
            preserve_unfinished_entry(entry);
        }
    }
    admitted
}

pub(super) fn preserve_unfinished_entry(mut entry: NativeEntry) {
    let lifecycle = std::mem::replace(&mut entry.lifecycle, Lifecycle::Done);
    match lifecycle {
        Lifecycle::Watching(watching) => {
            watching
                .control
                .retain_owner_stopped_child(watching.child.into_child());
        }
        Lifecycle::WaitingCleanup(waiting) => {
            waiting
                .watching
                .control
                .retain_owner_stopped_child(waiting.watching.child.into_child());
        }
        Lifecycle::AuthorityLost(control) => std::mem::forget(control),
        _ => {}
    }
    std::mem::forget(entry);
}
