//! Transfer native resources at owner shutdown until the real cleanup outcome arrives.
use std::{
    fs::File,
    sync::{
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    thread,
    time::Instant,
};

use ctxmux_protocol::NativeServiceFailure;
use rustix::event::{PollFd, PollFlags, Timespec, poll};

use super::{
    Arc, FinalizeJob, Lifecycle, NativeEntry, OUTPUT_DRAIN_TIMEOUT, OwnerCommand, PendingTerminal,
    Run, RunState, SHARED_OUTPUT_RECHECK_INTERVAL, VecDeque, WorkerJob, complete_stopped_entry,
    read_admitted_output, ready_terminal, set_lifecycle, workers::RetiredFinalizers,
};

pub(super) struct ShutdownCleanup {
    pub(super) run: Arc<Run>,
    entry: NativeEntry,
    reaped_outputs: mpsc::Sender<ReapedOutput>,
}

/// One last reader, backed by the original Native entry and its existing permit.
/// The creation transaction still chooses whether it owns durable output.
pub(super) struct ReapedOutput {
    run: Arc<Run>,
    entry: NativeEntry,
}

impl ShutdownCleanup {
    pub(super) fn reaped(mut self, state: RunState) {
        self.entry.close_rolled_back_output_after_reap(&self.run);
        if self.entry.output.is_some() {
            self.entry.terminal = Some(PendingTerminal {
                state,
                deadline: Instant::now() + OUTPUT_DRAIN_TIMEOUT,
            });
            let work = ReapedOutput {
                run: self.run,
                entry: self.entry,
            };
            if let Err(mpsc::SendError(work)) = self.reaped_outputs.send(work) {
                // An unwind of the retirement owner must keep the original
                // PTY authority, even though settlement is no longer possible.
                preserve_unfinished_entry(work.entry);
            }
            return;
        }
        drop(self.entry);
        FinalizeJob {
            run: Arc::clone(&self.run),
            state,
            reaped_entry: None,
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
    reaped_outputs: &mpsc::Sender<ReapedOutput>,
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
                ShutdownCleanup {
                    run,
                    entry,
                    reaped_outputs: reaped_outputs.clone(),
                }
                .reaped(terminal.state);
            } else if entry.output.is_some() {
                preserve_unfinished_entry(entry);
            }
        } else if matches!(entry.lifecycle, Lifecycle::Cleaning) {
            // A cleanup worker owns the child. Its outcome determines whether
            // the original reader and control holders may now be released.
            if let Some(run) = entry.run.upgrade() {
                admitted.push(ShutdownCleanup {
                    run,
                    entry,
                    reaped_outputs: reaped_outputs.clone(),
                });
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

fn probe_output(reader: &File) -> rustix::io::Result<PollFlags> {
    let mut readiness = [PollFd::new(reader, PollFlags::IN)];
    poll(&mut readiness, Some(&Timespec::default()))?;
    Ok(readiness[0].revents())
}

impl ReapedOutput {
    fn read_turn(
        &mut self,
        #[cfg(all(test, target_os = "linux"))] diagnostics: &super::OwnerDiagnostics,
    ) -> bool {
        self.entry.close_rolled_back_output_after_reap(&self.run);
        let Some(output) = self.entry.output.as_mut() else {
            return false;
        };
        let Ok(flags) = probe_output(&output.reader) else {
            return false;
        };
        if flags.is_empty() {
            return false;
        }
        let admission = self.run.try_output_turn();
        #[cfg(all(test, target_os = "linux"))]
        if matches!(
            &admission,
            Err(crate::native_output::OutputTurnWait::SharedJournal)
        ) && let Some((_, signal)) = crate::mutex_lock(&diagnostics.retirement_journal_wait)
            .take_if(|(run, _)| *run == self.run.id)
        {
            let _ = signal.send(());
        }
        let Ok((turn, capacity)) = admission else {
            return false;
        };
        if capacity == 0 {
            return false;
        }
        let before = self.run.output.snapshot().latest_output_bytes;
        if read_admitted_output(
            &self.run,
            &self.entry.control,
            output,
            &mut self.entry.terminal,
            turn,
            capacity,
        ) {
            self.run.output.snapshot().latest_output_bytes > before
        } else {
            self.entry.output = None;
            true
        }
    }
}

/// Servicing controls is already fenced, even if a command sender still
/// exists. Recheck only reaped PTYs whose terminal result we still own.
/// A failed wake endpoint cannot announce newly available journal credit.
pub(super) fn settle_reaped_outputs(
    commands: &mpsc::Receiver<OwnerCommand>,
    reason: NativeServiceFailure,
    owner_finished: &AtomicBool,
    reaped_outputs: &mpsc::Receiver<ReapedOutput>,
    mut finalizers: RetiredFinalizers,
    #[cfg(all(test, target_os = "linux"))] diagnostics: &super::OwnerDiagnostics,
) {
    let mut commands_open = true;
    let mut reaped_open = true;
    let mut reaped = Vec::<ReapedOutput>::new();
    let mut ready = VecDeque::new();
    loop {
        while commands_open {
            match commands.try_recv() {
                Ok(command) => fence_late_command(command, reason),
                Err(mpsc::TryRecvError::Empty) => break,
                Err(mpsc::TryRecvError::Disconnected) => {
                    commands_open = false;
                    owner_finished.store(true, Ordering::Release);
                }
            }
        }
        while reaped_open {
            match reaped_outputs.try_recv() {
                Ok(output) => reaped.push(output),
                Err(mpsc::TryRecvError::Empty) => break,
                Err(mpsc::TryRecvError::Disconnected) => reaped_open = false,
            }
        }

        let mut progressed = false;
        let mut index = 0;
        while index < reaped.len() {
            let output = &mut reaped[index];
            progressed |= output.read_turn(
                #[cfg(all(test, target_os = "linux"))]
                diagnostics,
            );
            if let Some(mut job) = ready_terminal(&mut output.entry, probe_output) {
                job.reaped_entry = Some(Box::new(reaped.swap_remove(index).entry));
                ready.push_back(job);
            } else {
                index += 1;
            }
        }
        while let Some(job) = ready.pop_front() {
            if let Err(job) = finalizers.submit(job) {
                ready.push_front(job);
                break;
            }
            progressed = true;
        }
        if !commands_open && !reaped_open && reaped.is_empty() && ready.is_empty() {
            return;
        }
        if progressed {
            continue;
        }
        if reaped_open {
            if let Ok(output) = reaped_outputs.recv_timeout(SHARED_OUTPUT_RECHECK_INTERVAL) {
                reaped.push(output);
            }
        } else if commands_open {
            if let Ok(command) = commands.recv_timeout(SHARED_OUTPUT_RECHECK_INTERVAL) {
                fence_late_command(command, reason);
            }
        } else {
            thread::sleep(SHARED_OUTPUT_RECHECK_INTERVAL);
        }
    }
}

fn fence_late_command(command: OwnerCommand, reason: NativeServiceFailure) {
    match command {
        OwnerCommand::Register(registration) => {
            let mut entry = registration.into_entry();
            complete_stopped_entry(&mut entry, reason);
            preserve_unfinished_entry(entry);
        }
        OwnerCommand::HandoffReady { respond, .. } => {
            drop(respond);
        }
        OwnerCommand::ParkForHandoff { respond, .. } => {
            let _ = respond.send(Err(
                "native owner stopped before handoff extraction".to_owned()
            ));
        }
        OwnerCommand::Shutdown => {}
        #[cfg(test)]
        OwnerCommand::UnwindForTest => {}
        #[cfg(test)]
        OwnerCommand::ReplaceWakeReaderForTest { reader } => drop(reader),
        #[cfg(test)]
        OwnerCommand::ProbePendingStopForTest { respond, .. } => {
            let _ = respond.send(false);
        }
    }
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
