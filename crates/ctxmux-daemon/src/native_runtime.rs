//! Daemon-wide ownership of native PTY input, output and child lifecycle work.

use std::{
    collections::VecDeque,
    fs::File,
    io::{self, Read, Write},
    os::unix::net::UnixStream,
    panic::AssertUnwindSafe,
    sync::{
        Arc, Mutex, RwLock, Weak,
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};

use ctxmux_inherited_fd::PollFdBuffer;
use ctxmux_protocol::{
    CommandDisposition, ControlFailure, ErrorCode, NativeOwnerIoStage, NativeServiceFailure,
    ProtocolError, RunId, RunState,
};
use portable_pty::Child;
use rustix::{
    event::{PollFd, PollFlags, Timespec, poll},
    io::Errno,
};

use crate::{
    CHILD_CONTROL_POLL, NativeWaitFailure, PendingChild, Run, STOP_FORCED_TIMEOUT,
    STOP_GRACEFUL_TIMEOUT, exit_state, mutex_lock,
    native_control::{ChildCommand, HandoffInputState, NativeControlOwner, StopOwnerResult},
    native_output::{NativeOutputTurn, OutputTurnWait},
    native_session::NativeSession,
    qualification_stats::GaugeGuard,
};

mod shutdown;
mod workers;
use workers::{WorkerKind, Workers};

// Persistence finalization is serialized by the persistence actor. Keep a
// separate bounded handoff budget so blocked publication cannot consume native
// cleanup admission; the two limits describe different resources.
const OUTPUT_DRAIN_TIMEOUT: Duration = Duration::from_secs(1);
pub(crate) const OUTPUT_READ_BUFFER_BYTES: usize = 8192;
const SHARED_OUTPUT_RECHECK_INTERVAL: Duration = Duration::from_millis(250);

type AfterWait = Box<dyn FnOnce() + Send + 'static>;

#[derive(Clone)]
pub(crate) struct OwnerWake {
    inner: Arc<WakePublisher>,
}

struct WakePublisher {
    socket: RwLock<Option<UnixStream>>,
    control_pending: Arc<AtomicBool>,
}

struct WakeReader {
    socket: UnixStream,
    control_pending: Arc<AtomicBool>,
}

#[derive(Default)]
struct WakeReasons {
    notified: bool,
    control: bool,
}

impl OwnerWake {
    fn pair() -> io::Result<(Self, WakeReader)> {
        let (reader, writer) = UnixStream::pair()?;
        reader.set_nonblocking(true)?;
        writer.set_nonblocking(true)?;
        let control_pending = Arc::new(AtomicBool::new(false));
        Ok((
            Self {
                inner: Arc::new(WakePublisher {
                    socket: RwLock::new(Some(writer)),
                    control_pending: Arc::clone(&control_pending),
                }),
            },
            WakeReader {
                socket: reader,
                control_pending,
            },
        ))
    }

    fn unavailable() -> Self {
        Self {
            inner: Arc::new(WakePublisher {
                socket: RwLock::new(None),
                control_pending: Arc::new(AtomicBool::new(false)),
            }),
        }
    }

    pub(crate) fn wake(&self) {
        self.notify(true);
    }

    pub(crate) fn wake_output(&self) {
        self.notify(false);
    }

    fn notify(&self, control: bool) {
        // The shared lock pins the endpoint through one nonblocking byte write.
        // Only retiring the failed endpoint needs exclusive access.
        let result = {
            let owner = crate::read_lock(&self.inner.socket);
            let Some(mut writer) = owner.as_ref() else {
                return;
            };
            // Keep the control reason even when output notifications filled
            // the stream. The reader takes it only after draining the bytes.
            if control {
                self.inner.control_pending.store(true, Ordering::Release);
            }
            writer.write(&[1])
        };
        let Err(error) = result else {
            return;
        };
        if error.kind() == io::ErrorKind::WouldBlock {
            return;
        }
        let failed = crate::write_lock(&self.inner.socket).take();
        if let Some(writer) = failed
            && error.kind() != io::ErrorKind::BrokenPipe
        {
            let _ = crate::diagnostics::record(format_args!(
                "ctxmuxd native owner wake failed: {error}"
            ));
            writer.shutdown(std::net::Shutdown::Both).ok();
        }
    }
}

#[derive(Clone)]
pub(crate) struct CleanupAdmission {
    inner: Arc<CleanupAdmissionInner>,
}

struct CleanupAdmissionInner {
    active: AtomicUsize,
    max_active: usize,
    wake: OwnerWake,
}

pub(crate) struct CleanupPermit {
    inner: Arc<CleanupAdmissionInner>,
}

impl CleanupAdmission {
    fn new(max_active: usize, wake: OwnerWake) -> Self {
        Self {
            inner: Arc::new(CleanupAdmissionInner {
                active: AtomicUsize::new(0),
                max_active,
                wake,
            }),
        }
    }

    pub(crate) fn try_acquire(&self) -> Option<CleanupPermit> {
        let mut active = self.inner.active.load(Ordering::Acquire);
        loop {
            if active >= self.inner.max_active {
                return None;
            }
            match self.inner.active.compare_exchange_weak(
                active,
                active + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    return Some(CleanupPermit {
                        inner: Arc::clone(&self.inner),
                    });
                }
                Err(observed) => active = observed,
            }
        }
    }
}

impl Drop for CleanupPermit {
    fn drop(&mut self) {
        let previous = self.inner.active.fetch_sub(1, Ordering::AcqRel);
        debug_assert!(previous > 0, "cleanup admission cannot underflow");
        self.inner.wake.wake();
    }
}

/// One daemon-wide owner. Ordinary Runs add entries, never permanent threads.
#[derive(Clone)]
pub(crate) struct NativeRunOwner {
    inner: Arc<OwnerInner>,
}

struct OwnerInner {
    state: Arc<Mutex<OwnerState>>,
    completion: Arc<Mutex<Option<NativeServiceFailure>>>,
    #[cfg_attr(not(test), allow(dead_code))]
    completion_finished: Arc<AtomicBool>,
    wake: OwnerWake,
    // Set once by `serve` when it attaches the process-wide SIGCHLD relay that
    // wakes this owner on child exits. While false, the owner arms a timed
    // backstop sweep so a natural exit is still detected; while true, the owner
    // relies purely on the relay and blocks with no timer between exits. See
    // `poll_deadline` for the full rationale — this is NOT a production safety
    // net, it exists because unit tests construct owners without `serve`.
    signal_driven: Arc<AtomicBool>,
    // Only read through the `#[cfg(test)]` accessor below; the live owner thread
    // captures its own clone (`owner_cleanup`) before this struct is built. Same
    // test-only retention as `diagnostics`.
    #[cfg_attr(not(test), allow(dead_code))]
    cleanup_admission: CleanupAdmission,
    #[cfg_attr(not(test), allow(dead_code))]
    diagnostics: Arc<OwnerDiagnostics>,
}

#[derive(Default)]
struct OwnerDiagnostics {
    poll_returns: AtomicUsize,
    lifecycle_probes: AtomicUsize,
    registrations: AtomicUsize,
    #[cfg(test)]
    fail_next_worker_dispatch: AtomicBool,
    #[cfg(test)]
    finalizer_fault: Mutex<Option<(RunId, tests::finalization::Fault)>>,
    #[cfg(test)]
    worker_postlude: Mutex<Option<tests::WorkerPostlude>>,
    #[cfg(test)]
    unbound_drain: Mutex<Option<(RunId, mpsc::Sender<RunState>)>>,
    #[cfg(all(test, target_os = "linux"))]
    terminal_before_queue: Mutex<Option<tests::shutdown_terminal_facts::FenceHold>>,
    #[cfg(all(test, target_os = "linux"))]
    terminal_before_completion_send: Mutex<Option<tests::shutdown_terminal_facts::FenceHold>>,
    #[cfg(all(test, target_os = "linux"))]
    terminal_fence_snapshot: Mutex<Option<tests::shutdown_terminal_facts::FenceObserver>>,
    #[cfg(all(test, target_os = "linux"))]
    after_shutdown_handoff: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    #[cfg(all(test, target_os = "linux"))]
    retirement_journal_wait: Mutex<Option<(RunId, mpsc::Sender<()>)>>,
    #[cfg(test)]
    poll_error: Mutex<Option<Errno>>,
    #[cfg(test)]
    idle_poll_observer: Mutex<Option<mpsc::Sender<bool>>>,
    #[cfg(test)]
    before_output_retry: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    #[cfg(test)]
    before_completion: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    #[cfg(test)]
    retirement_hold: Mutex<Option<tests::RetirementHold>>,
}

#[cfg(test)]
pub(crate) struct OwnerDiagnosticSnapshot {
    pub(crate) poll_returns: usize,
    pub(crate) lifecycle_probes: usize,
    pub(crate) registrations: usize,
}

enum OwnerState {
    Running {
        commands: mpsc::SyncSender<OwnerCommand>,
        thread: thread::JoinHandle<()>,
    },
    Failed(String),
}

/// Live descriptors of one native Run, paired for exec-in-place handoff: the
/// pty master fd number and the child pid that a post-exec daemon re-adopts.
/// Produced by [`NativeRunOwner::park_for_handoff`] on the SIGHUP
/// exec-in-place path and consumed by `perform_exec_upgrade` to build the
/// handoff manifest.
#[derive(Debug, Clone)]
pub(crate) struct LiveDescriptors {
    pub run_id: RunId,
    pub resize_revision: u64,
    pub child_pid: u32,
    pub master_fd: std::os::fd::RawFd,
    pub input_state: HandoffInputState,
}

/// A parked Native owner retains its original handles until transfer is committed.
#[derive(Debug)]
pub(crate) struct NativeHandoff {
    pub descriptors: Vec<LiveDescriptors>,
    decision: mpsc::Sender<HandoffDecision>,
    settled: mpsc::Receiver<()>,
}

#[derive(Debug)]
pub(crate) enum HandoffDecision {
    Restore,
    Commit,
}

impl NativeHandoff {
    pub(crate) fn finish(self, decision: HandoffDecision) -> Result<Vec<LiveDescriptors>, String> {
        let stopped = || "Native owner stopped before handoff settlement".to_owned();
        self.decision.send(decision).map_err(|_| stopped())?;
        self.settled.recv().map_err(|_| stopped())?;
        Ok(self.descriptors)
    }
}

type HandoffPreflight = Box<dyn FnOnce(&[LiveDescriptors]) -> Result<(), String> + Send>;

enum OwnerCommand {
    Register(NativeRunRegistration),
    HandoffReady {
        run_id: RunId,
        respond: mpsc::Sender<bool>,
    },
    ParkForHandoff {
        preflight: HandoffPreflight,
        respond: mpsc::Sender<Result<NativeHandoff, String>>,
    },
    Shutdown,
    #[cfg(test)]
    UnwindForTest,
    #[cfg(test)]
    ReplaceWakeReaderForTest {
        reader: UnixStream,
    },
    #[cfg(test)]
    ProbePendingStopForTest {
        run_id: RunId,
        respond: mpsc::Sender<bool>,
    },
}

pub(crate) struct NativeRunRegistration {
    run: Weak<Run>,
    reader: Option<File>,
    child: Option<PendingChild>,
    session: Option<NativeSession>,
    control: NativeControlOwner,
    wait_failure: NativeWaitFailure,
    after_wait: Option<AfterWait>,
    reader_guard: Option<GaugeGuard>,
    waiter_guard: Option<GaugeGuard>,
}

pub(crate) struct NativeRegistrationError {
    message: String,
    registration: Box<NativeRunRegistration>,
}

impl NativeRegistrationError {
    pub(crate) fn into_parts(self) -> (String, NativeRunRegistration) {
        (self.message, *self.registration)
    }
}

impl NativeRunRegistration {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        run: &Arc<Run>,
        reader: File,
        child: PendingChild,
        session: NativeSession,
        control: NativeControlOwner,
        wait_failure: NativeWaitFailure,
        after_wait: impl FnOnce() + Send + 'static,
        reader_guard: GaugeGuard,
        waiter_guard: GaugeGuard,
    ) -> Self {
        #[cfg(target_os = "macos")]
        control.bind_foreground_root(session.foreground_root_pid());
        Self {
            run: Arc::downgrade(run),
            reader: Some(reader),
            child: Some(child),
            session: Some(session),
            control,
            wait_failure,
            after_wait: Some(Box::new(after_wait)),
            reader_guard: Some(reader_guard),
            waiter_guard: Some(waiter_guard),
        }
    }

    fn into_entry(mut self) -> NativeEntry {
        let child = self
            .child
            .take()
            .expect("native registration owns one child")
            .into_child();
        let child = NativeChildAuthority(Arc::new(Mutex::new(Some(child))));
        let control = self.control.clone();
        NativeEntry {
            run_id: control.run_id(),
            run: self.run.clone(),
            control: control.clone(),
            _child_authority: child.clone(),
            output: Some(OutputOwner {
                pause: None,
                pending_offer: false,
                shared_output_retry: None,
                reader: self
                    .reader
                    .take()
                    .expect("native registration owns one reader"),
                _control: control.clone(),
                _guard: self
                    .reader_guard
                    .take()
                    .expect("native registration owns one reader guard"),
            }),
            lifecycle: Lifecycle::Watching(Watching {
                child,
                pending_stop: None,
                session: self
                    .session
                    .take()
                    .expect("native registration owns one session"),
                control,
                wait_failure: self.wait_failure.clone(),
                _guard: self
                    .waiter_guard
                    .take()
                    .expect("native registration owns one waiter guard"),
            }),
            after_wait: self.after_wait.take(),
            terminal: None,
        }
    }
}

impl Drop for NativeRunRegistration {
    fn drop(&mut self) {
        if self.child.is_some() {
            self.control.mark_closed();
        }
    }
}

impl Default for NativeRunOwner {
    fn default() -> Self {
        Self::with_resources(crate::ResourceLimits::DEFAULT)
    }
}

impl NativeRunOwner {
    pub(crate) fn with_resources(resources: crate::ResourceLimits) -> Self {
        let (commands, receiver) = mpsc::sync_channel(resources.creation_workers);
        let (wake, wake_reader) = match OwnerWake::pair() {
            Ok(pair) => pair,
            Err(error) => {
                return Self {
                    inner: Arc::new(OwnerInner {
                        state: Arc::new(Mutex::new(OwnerState::Failed(format!(
                            "failed to create daemon-wide native owner wake pipe: {error}"
                        )))),
                        completion: Arc::new(Mutex::new(Some(NativeServiceFailure::OwnerStopped))),
                        completion_finished: Arc::new(AtomicBool::new(true)),
                        wake: OwnerWake::unavailable(),
                        signal_driven: Arc::new(AtomicBool::new(false)),
                        cleanup_admission: CleanupAdmission::new(
                            resources.cleanup_workers,
                            OwnerWake::unavailable(),
                        ),
                        diagnostics: Arc::new(OwnerDiagnostics::default()),
                    }),
                };
            }
        };
        let cleanup_admission = CleanupAdmission::new(resources.cleanup_workers, wake.clone());
        let diagnostics = Arc::new(OwnerDiagnostics::default());
        // Default false: a freshly constructed owner arms the timed backstop so
        // any construction site (all of which are unit tests today) detects a
        // natural exit without a relay. `serve` flips it via `mark_signal_driven`
        // once the SIGCHLD relay is attached.
        let signal_driven = Arc::new(AtomicBool::new(false));
        let owner_cleanup = cleanup_admission.clone();
        let owner_diagnostics = Arc::clone(&diagnostics);
        let owner_signal_driven = Arc::clone(&signal_driven);
        let completion = Arc::new(Mutex::new(None));
        let owner_completion = Arc::clone(&completion);
        let completion_finished = Arc::new(AtomicBool::new(false));
        let owner_finished = Arc::clone(&completion_finished);
        let state = Arc::new(Mutex::new(OwnerState::Failed(
            "native owner starting".to_owned(),
        )));
        let owner_state = Arc::clone(&state);
        let (started_tx, started_rx) = mpsc::channel();
        let owner_thread =
            Workers::start(resources.cleanup_workers, resources.finalize_workers, &wake).and_then(
                |workers| {
                    thread::Builder::new()
                        .name("ctxmux-native-owner".to_owned())
                        .spawn(move || {
                            if started_rx.recv().is_err() {
                                return;
                            }
                            owner_main(
                                &receiver,
                                wake_reader,
                                &owner_cleanup,
                                &owner_diagnostics,
                                &owner_signal_driven,
                                resources,
                                &owner_completion,
                                &owner_state,
                                &owner_finished,
                                workers,
                            );
                        })
                },
            );
        let initial_state = match owner_thread {
            Ok(thread) => OwnerState::Running { commands, thread },
            Err(error) => {
                *mutex_lock(&completion) = Some(NativeServiceFailure::OwnerStopped);
                completion_finished.store(true, Ordering::Release);
                OwnerState::Failed(format!("failed to start daemon-wide native owner: {error}"))
            }
        };
        *mutex_lock(&state) = initial_state;
        let _ = started_tx.send(());
        Self {
            inner: Arc::new(OwnerInner {
                state,
                completion,
                completion_finished,
                wake,
                signal_driven,
                cleanup_admission,
                diagnostics,
            }),
        }
    }
}

impl NativeRunOwner {
    /// Completion is independent of command admission and its state mutex.
    /// No blocked producer can prevent the owner from publishing its failure.
    pub(crate) fn ensure_running(&self) -> Result<(), String> {
        if let Some(reason) = &*mutex_lock(&self.inner.completion) {
            return Err(format!("daemon-wide native owner stopped: {reason:?}"));
        }
        let mut state = mutex_lock(&self.inner.state);
        if matches!(&*state, OwnerState::Running { thread, .. } if thread.is_finished()) {
            *state = OwnerState::Failed("daemon-wide native owner stopped".to_owned());
        }
        match &*state {
            OwnerState::Running { .. } => Ok(()),
            OwnerState::Failed(message) => Err(message.clone()),
        }
    }

    pub(crate) fn owner_wake(&self) -> OwnerWake {
        self.inner.wake.clone()
    }

    /// Declare that a process-wide SIGCHLD relay now wakes this owner on child
    /// exits, so it can stop arming the timed backstop sweep and block purely on
    /// the relay between exits. Idempotent. `serve` calls this once, right after
    /// registering the relay and before it services requests; a following
    /// `owner_wake().wake()` (the exec-window catch-up) makes the owner observe
    /// the flag and shed the deadline on its next cycle.
    pub(crate) fn mark_signal_driven(&self) {
        self.inner.signal_driven.store(true, Ordering::Release);
    }

    #[cfg(test)]
    pub(crate) fn cleanup_admission(&self) -> CleanupAdmission {
        self.inner.cleanup_admission.clone()
    }

    pub(crate) fn register(
        &self,
        registration: NativeRunRegistration,
    ) -> Result<(), NativeRegistrationError> {
        if let Err(message) = self.ensure_running() {
            return Err(NativeRegistrationError {
                message,
                registration: Box::new(registration),
            });
        }
        let commands = {
            let state = mutex_lock(&self.inner.state);
            match &*state {
                OwnerState::Running { commands, .. } => commands.clone(),
                OwnerState::Failed(message) => {
                    return Err(NativeRegistrationError {
                        message: message.clone(),
                        registration: Box::new(registration),
                    });
                }
            }
        };
        // Wake before a potentially blocking channel send: a full command
        // queue must not leave its only consumer asleep in poll.
        self.inner.wake.wake();
        let result = commands.send(OwnerCommand::Register(registration));
        self.inner.wake.wake();
        result.map_err(|error| NativeRegistrationError {
            message: "daemon-wide native owner stopped before registration".to_owned(),
            registration: Box::new(match error.0 {
                OwnerCommand::Register(registration) => registration,
                _ => unreachable!("registration send returns its registration"),
            }),
        })
    }

    #[cfg(test)]
    pub(crate) fn extract_for_handoff(&self) -> Result<Vec<LiveDescriptors>, String> {
        self.park_for_handoff(Box::new(|_| Ok(())))?
            .finish(HandoffDecision::Commit)
    }

    pub(crate) fn park_for_handoff(
        &self,
        preflight: HandoffPreflight,
    ) -> Result<NativeHandoff, String> {
        self.ensure_running()?;
        let commands = {
            let state = mutex_lock(&self.inner.state);
            match &*state {
                OwnerState::Running { commands, .. } => commands.clone(),
                OwnerState::Failed(message) => return Err(message.clone()),
            }
        };
        let (tx, rx) = mpsc::channel();
        self.inner.wake.wake();
        if commands
            .send(OwnerCommand::ParkForHandoff {
                preflight,
                respond: tx,
            })
            .is_err()
        {
            return Err("daemon-wide native owner stopped before handoff extraction".to_owned());
        }
        self.inner.wake.wake();
        drop(commands);
        rx.recv().map_err(|_| {
            "daemon-wide native owner stopped without a handoff extraction result".to_owned()
        })?
    }

    pub(crate) fn handoff_ready(&self, run_id: RunId) -> Result<bool, String> {
        self.ensure_running()?;
        let commands = {
            let state = mutex_lock(&self.inner.state);
            match &*state {
                OwnerState::Running { commands, .. } => commands.clone(),
                OwnerState::Failed(message) => return Err(message.clone()),
            }
        };
        let (tx, rx) = mpsc::channel();
        self.inner.wake.wake();
        commands
            .send(OwnerCommand::HandoffReady {
                run_id,
                respond: tx,
            })
            .map_err(|_| "daemon-wide native owner stopped before handoff probe".to_owned())?;
        self.inner.wake.wake();
        drop(commands);
        rx.recv()
            .map_err(|_| "daemon-wide native owner dropped the handoff probe".to_owned())
    }

    #[cfg(test)]
    pub(crate) fn register_for_test(
        &self,
        run: &Arc<Run>,
        child: Box<dyn Child + Send + Sync>,
        session: NativeSession,
        control: NativeControlOwner,
        wait_failure: NativeWaitFailure,
        after_wait: impl FnOnce() + Send + 'static,
    ) -> Result<(), NativeRegistrationError> {
        self.register_for_test_with_reader(
            run,
            File::open("/dev/null").expect("open test native output EOF"),
            child,
            session,
            control,
            wait_failure,
            after_wait,
        )
    }

    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn register_for_test_with_reader(
        &self,
        run: &Arc<Run>,
        reader: File,
        child: Box<dyn Child + Send + Sync>,
        session: NativeSession,
        control: NativeControlOwner,
        wait_failure: NativeWaitFailure,
        after_wait: impl FnOnce() + Send + 'static,
    ) -> Result<(), NativeRegistrationError> {
        let mut child = PendingChild::new(child);
        child.bind_reap_control(control.clone());
        let stats = crate::qualification_stats::QualificationStats::default();
        self.register(NativeRunRegistration::new(
            run,
            reader,
            child,
            session,
            control,
            wait_failure,
            after_wait,
            stats.guard(crate::qualification_stats::Gauge::Readers),
            stats.guard(crate::qualification_stats::Gauge::Waiters),
        ))
    }

    #[cfg(test)]
    pub(crate) fn shutdown(&self, deadline: Instant) -> Result<(), String> {
        let commands = {
            let state = mutex_lock(&self.inner.state);
            let OwnerState::Running { commands, .. } = &*state else {
                return Ok(());
            };
            commands.clone()
        };
        self.inner.wake.wake();
        let _ = commands.send(OwnerCommand::Shutdown);
        self.inner.wake.wake();
        drop(commands);
        while !self.inner.completion_finished.load(Ordering::Acquire) && Instant::now() < deadline {
            thread::sleep(
                Duration::from_millis(1).min(deadline.saturating_duration_since(Instant::now())),
            );
        }
        if self.inner.completion_finished.load(Ordering::Acquire) {
            Ok(())
        } else {
            Err("timed out waiting for daemon-wide native owner shutdown".to_owned())
        }
    }

    #[cfg(test)]
    pub(crate) fn diagnostic_snapshot(&self) -> OwnerDiagnosticSnapshot {
        OwnerDiagnosticSnapshot {
            poll_returns: self.inner.diagnostics.poll_returns.load(Ordering::Acquire),
            lifecycle_probes: self
                .inner
                .diagnostics
                .lifecycle_probes
                .load(Ordering::Acquire),
            registrations: self.inner.diagnostics.registrations.load(Ordering::Acquire),
        }
    }

    #[cfg(test)]
    pub(crate) fn observe_unbound_drain(&self, id: RunId) -> mpsc::Receiver<RunState> {
        let (send, receive) = mpsc::channel();
        let previous = mutex_lock(&self.inner.diagnostics.unbound_drain).replace((id, send));
        assert!(previous.is_none());
        receive
    }

    #[cfg(test)]
    pub(crate) fn fail_next_worker_dispatch(&self) {
        self.inner
            .diagnostics
            .fail_next_worker_dispatch
            .store(true, Ordering::Release);
        self.inner.wake.wake();
    }
}

impl Drop for OwnerInner {
    fn drop(&mut self) {
        let previous = {
            let mut state = mutex_lock(&self.state);
            std::mem::replace(
                &mut *state,
                OwnerState::Failed("native owner stopped".to_owned()),
            )
        };
        let OwnerState::Running { commands, thread } = previous else {
            return;
        };
        self.wake.wake();
        let _ = commands.send(OwnerCommand::Shutdown);
        self.wake.wake();
        drop(commands);
        if thread.is_finished() {
            let _ = thread.join();
        } else {
            drop(thread);
        }
    }
}

pub(crate) const fn resident_runtime_owner_bytes() -> usize {
    // Known heap payload of the shared child authority plus Arc's strong and
    // weak reference counters, in bytes. Opaque child/allocator costs are
    // separately qualified as host RSS, never hidden by this static charge.
    std::mem::size_of::<NativeEntry>()
        + std::mem::size_of::<Mutex<Option<Box<dyn Child + Send + Sync>>>>()
        + std::mem::size_of::<[AtomicUsize; 2]>()
}

struct NativeEntry {
    run_id: RunId,
    run: Weak<Run>,
    control: NativeControlOwner,
    // Remains outside the owner unwind scope even while lifecycle work moves.
    _child_authority: NativeChildAuthority,
    output: Option<OutputOwner>,
    lifecycle: Lifecycle,
    after_wait: Option<AfterWait>,
    terminal: Option<PendingTerminal>,
}

fn output_rolled_back(run: &Run) -> bool {
    matches!(
        run.output_publication.get(),
        Some(crate::OutputPublication::RolledBack)
    )
}

impl NativeEntry {
    fn close_rolled_back_output_after_reap(&mut self, run: &Run) {
        if self.output.is_some() && output_rolled_back(run) {
            // No journal can claim this private PTY after rollback and reap.
            run.native_output_closed(None);
            self.output = None;
        }
    }
}

struct OutputOwner {
    reader: File,
    pause: Option<OutputPause>,
    pending_offer: bool,
    shared_output_retry: Option<Instant>,
    _control: NativeControlOwner,
    _guard: GaugeGuard,
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum OutputPause {
    Pressure,
    ReadableJournal,
}

impl OutputOwner {
    fn needs_recheck(&self) -> bool {
        (self.pause.is_some() || self.pending_offer)
            && self
                .shared_output_retry
                .is_none_or(|retry| retry <= Instant::now())
    }
}

enum Lifecycle {
    Watching(Watching),
    WaitingCleanup(WaitingCleanup),
    Queued,
    Cleaning,
    Finalizing,
    AuthorityLost(NativeControlOwner),
    Done,
}

/// The Entry and a transient lifecycle/cleanup job share the actual child
/// holder. Moving Watching cannot make an unwind call portable `Child::drop`.
#[derive(Clone)]
struct NativeChildAuthority(Arc<Mutex<Option<Box<dyn Child + Send + Sync>>>>);

impl NativeChildAuthority {
    fn process_id(&self) -> Option<u32> {
        mutex_lock(&self.0)
            .as_ref()
            .and_then(|child| child.process_id())
    }

    fn with_mut<R>(&self, operation: impl FnOnce(&mut (dyn Child + Send + Sync)) -> R) -> R {
        let mut child = mutex_lock(&self.0);
        operation(child.as_mut().expect("one owned Native child").as_mut())
    }

    fn into_child(self) -> Box<dyn Child + Send + Sync> {
        mutex_lock(&self.0)
            .take()
            .expect("Native child authority transferred once")
    }
}

struct Watching {
    child: NativeChildAuthority,
    pending_stop: Option<PendingStopAdmission>,
    session: NativeSession,
    control: NativeControlOwner,
    wait_failure: NativeWaitFailure,
    _guard: GaugeGuard,
}

impl Watching {
    fn preserve_on_owner_stop(self) {
        self.control
            .retain_owner_stopped_child(self.child.into_child());
        std::mem::forget(self.control);
    }
}

struct PendingStopAdmission {
    reply: tokio::sync::oneshot::Sender<StopOwnerResult>,
    deadline: Instant,
}

struct PendingTerminal {
    state: RunState,
    deadline: Instant,
}

enum CleanupKind {
    Stop(tokio::sync::oneshot::Sender<StopOwnerResult>),
    Unpublished,
    Natural {
        stop: Option<tokio::sync::oneshot::Sender<StopOwnerResult>>,
    },
}

struct CleanupJob {
    run_id: RunId,
    watching: Watching,
    kind: CleanupKind,
    after_wait: Option<AfterWait>,
    _permit: CleanupPermit,
}

struct WaitingCleanup {
    watching: Watching,
    kind: CleanupKind,
    after_wait: Option<AfterWait>,
}

enum WorkerJob {
    Cleanup(CleanupJob),
    Finalize(FinalizeJob),
}

impl WorkerJob {
    fn run_id(&self) -> RunId {
        match self {
            Self::Cleanup(job) => job.run_id,
            Self::Finalize(job) => job.run.id,
        }
    }

    fn kind(&self) -> WorkerKind {
        match self {
            Self::Cleanup(_) => WorkerKind::Cleanup,
            Self::Finalize(_) => WorkerKind::Finalize,
        }
    }
}

struct FinalizeJob {
    run: Arc<Run>,
    state: RunState,
    reaped_entry: Option<Box<NativeEntry>>,
}

impl FinalizeJob {
    fn publish(self) {
        let publication = crate::diagnostics::catch_native_unwind(AssertUnwindSafe(|| {
            self.run.publish_terminal(self.state);
        }));
        if publication.is_err() && self.run.is_running() {
            // The durable owner may already hold the offer after an unwind.
            self.run
                .native_owner_stopped(NativeServiceFailure::OwnerUnwound);
        }
        if let Some(entry) = self.reaped_entry {
            drop(entry);
            self.run.native_entry_retired();
        }
    }
}

enum CleanupOutcome {
    Terminal {
        state: RunState,
    },
    Resume {
        watching: Watching,
        after_wait: Option<AfterWait>,
    },
    AuthorityLost {
        control: NativeControlOwner,
    },
}

fn stop_admission_failure(run_id: RunId, detail: &str) -> ControlFailure {
    ControlFailure {
        error: ProtocolError::new(
            ErrorCode::ControlBackpressure,
            format!("Run {run_id} cannot stop: {detail}"),
        ),
        disposition: CommandDisposition::NotApplied,
        confirmed_input_bytes: None,
    }
}

#[allow(
    clippy::too_many_arguments,
    clippy::too_many_lines,
    reason = "one owner loop keeps actual authority, completion watch, and panic containment in the same auditable scope"
)]
fn owner_main(
    commands: &mpsc::Receiver<OwnerCommand>,
    mut wake_reader: WakeReader,
    cleanup_admission: &CleanupAdmission,
    diagnostics: &OwnerDiagnostics,
    signal_driven: &AtomicBool,
    resources: crate::ResourceLimits,
    owner_completion: &Mutex<Option<NativeServiceFailure>>,
    owner_state: &Mutex<OwnerState>,
    owner_finished: &AtomicBool,
    mut workers: Workers,
) {
    let mut entries = Vec::<NativeEntry>::new();
    let mut queued = VecDeque::<WorkerJob>::new();
    // Start "woken" so the first iteration drains the registrations that raced
    // the thread's startup. Thereafter a pass runs only on a real edge: the wake
    // pipe fired (a command, a worker completion, a registration, or the
    // process-wide SIGCHLD relay in `serve`), or an armed poll deadline came due
    // (a pending Stop's admission window, or — while no relay is attached — the
    // timed backstop). Once `serve` marks the owner signal-driven there is no
    // free-running 20 ms tick, so an idle watched Run costs no wakeups at all,
    // which is the whole point of replacing the timed `waitid` sweep with SIGCHLD
    // readiness.
    let mut readiness = PollReadiness {
        owner_woken: true,
        ..PollReadiness::default()
    };
    let mut descriptors = PollFdBuffer::default();
    let mut fair_start = 0_usize;

    // Entries and admitted cleanup jobs stay outside the unwind scope. A
    // failed derived operation must not drop a child or its PTY authority.
    let result = crate::diagnostics::catch_native_unwind(AssertUnwindSafe(|| {
        loop {
            if readiness.take_lifecycle_due() {
                if drain_commands(commands, &mut entries, diagnostics, &mut wake_reader) {
                    return NativeServiceFailure::OwnerStopped;
                }
                drain_completions(&mut workers, &mut entries);
                // Peek every watched leader on each edge. SIGCHLD is process-wide and
                // carries no pid we consult, so an exit signal means only "some
                // watched child may now be terminal" — hence the whole set is
                // re-peeked. Coalescing a burst of exits into one edge is therefore
                // correct, not a bug: the single sweep observes every leader that
                // turned terminal. The peek is a non-reaping `waitid(WNOWAIT)` (see
                // `leader_is_terminal`), so running it on a command or completion edge
                // too is idempotent and never consumes an exit status ahead of the
                // sequenced `reap_leader`.
                diagnostics.lifecycle_probes.fetch_add(1, Ordering::AcqRel);
                drive_lifecycle(&mut entries, &mut queued, cleanup_admission);
            }
            dispatch_worker_jobs(
                &mut queued,
                &mut workers,
                #[cfg(test)]
                diagnostics,
                &mut entries,
            );
            // An already visible owner wake goes before the same poll's PTY
            // batch. Registrations append or fence entries without shifting
            // their indices, so the sampled readiness still applies here.
            // Check the existing wake endpoint twice per admission window
            // during a long ready batch. A single Run turn stays indivisible.
            let interval = Duration::from_millis(resources.stop_admission_timeout_ms) / 2;
            let mut next_probe = Instant::now() + interval;
            let deadline = readiness.deadline;
            #[cfg(all(test, target_os = "linux"))]
            if readiness.next_entry < readiness.entries.len() {
                let hold = mutex_lock(&diagnostics.terminal_before_queue).take_if(|hold| {
                    entries.iter().any(|entry| {
                        entry.run_id == hold.run_id
                            && entry.terminal.is_some()
                            && entry.output.is_none()
                    })
                });
                if let Some(hold) = hold {
                    let terminal = entries
                        .iter()
                        .find(|entry| entry.run_id == hold.run_id)
                        .unwrap()
                        .terminal
                        .as_ref()
                        .unwrap();
                    assert!(!queued.iter().any(|job| job.run_id() == hold.run_id));
                    let _ = hold.wait(terminal.state.clone());
                    // Observe the actual released fence here. The subsequent
                    // batch may yield on its deadline before checking Wake.
                    match wake_reader.drain() {
                        Ok(wake) if wake.control => {
                            readiness.owner_woken = true;
                            continue;
                        }
                        Ok(_) => {}
                        Err(reason) => return reason,
                    }
                }
            }
            if let Err(reason) = read_ready_outputs(
                &mut entries,
                &mut readiness,
                resources,
                &mut fair_start,
                || {
                    let now = Instant::now();
                    if deadline.is_some_and(|deadline| now >= deadline) {
                        return Ok(true);
                    }
                    if now < next_probe {
                        return Ok(false);
                    }
                    next_probe = now + interval;
                    Ok(wake_reader.drain()?.control)
                },
            ) {
                return reason;
            }
            if readiness.lifecycle_due() {
                continue;
            }
            queue_ready_terminals(&mut entries, &mut queued, |reader| {
                let mut readiness = [PollFd::new(reader, PollFlags::IN)];
                poll(&mut readiness, Some(&Timespec::default()))?;
                Ok(readiness[0].revents())
            });
            dispatch_worker_jobs(
                &mut queued,
                &mut workers,
                #[cfg(test)]
                diagnostics,
                &mut entries,
            );
            let mut closed_runs = Vec::new();
            entries.retain(|entry| {
                let retained = entry.output.is_some()
                    || !matches!(
                        entry.lifecycle,
                        Lifecycle::Done | Lifecycle::AuthorityLost(_)
                    )
                    || entry.terminal.is_some();
                if !retained {
                    closed_runs.push(entry.run.clone());
                }
                retained
            });
            // Entry Drop releases the actual reader/control holders first.
            // Cleanup cannot pass the strong-count fence before that boundary,
            // and public metadata reads must not be its implicit retry lane.
            for weak in closed_runs {
                if let Some(run) = weak.upgrade() {
                    #[cfg(test)]
                    tests::hold_retirement(diagnostics, run.id);
                    run.native_entry_retired();
                }
            }
            // Reuse the storage only after this batch has finished.
            readiness = match poll_outputs(
                &mut entries,
                &mut wake_reader,
                (signal_driven, workers.finalize_retry),
                diagnostics,
                resources,
                &mut descriptors,
                (std::mem::take(&mut readiness.entries), fair_start),
            ) {
                Ok(readiness) => readiness,
                Err(reason) => return reason,
            };
        }
    }));
    let reason = result.unwrap_or(NativeServiceFailure::OwnerUnwound);
    #[cfg(all(test, target_os = "linux"))]
    if let Some(observer) = mutex_lock(&diagnostics.terminal_fence_snapshot).take() {
        observer.capture(&entries, &queued);
    }
    #[cfg(test)]
    if let Some(capture) = mutex_lock(&diagnostics.before_completion).take() {
        capture();
    }
    *mutex_lock(owner_completion) = Some(reason);
    // Remove the sole retained Sender before draining. Every producer borrowed
    // its own Sender without holding this mutex; blocked sends now finish as
    // we drain, and disconnect proves no accepted Register can still race Drop.
    *mutex_lock(owner_state) =
        OwnerState::Failed(format!("daemon-wide native owner stopped: {reason:?}"));
    // Producer lifetime is not service lifetime. Publish the retained failure
    // and settle commands before waiting for borrowed senders to retire.
    for entry in &mut entries {
        complete_stopped_entry(entry, reason);
    }
    // Serving has stopped. The same Native owner still owes the original
    // exits and the bytes that were never read from their PTYs.
    let (reaped, reaped_outputs) = mpsc::channel();
    workers.finish_on_owner_stop(shutdown::preserve_shutdown_authority(
        &mut entries,
        &mut queued,
        &reaped,
    ));
    drop(reaped);
    #[cfg(all(test, target_os = "linux"))]
    if let Some(after_handoff) = mutex_lock(&diagnostics.after_shutdown_handoff).take() {
        after_handoff();
    }
    shutdown::settle_reaped_outputs(
        commands,
        reason,
        owner_finished,
        &reaped_outputs,
        workers.retire(),
        #[cfg(all(test, target_os = "linux"))]
        diagnostics,
    );
}

fn complete_stopped_entry(entry: &mut NativeEntry, reason: NativeServiceFailure) {
    if let Lifecycle::Watching(watching) = &mut entry.lifecycle
        && let Some(pending) = watching.pending_stop.take()
    {
        let _ = pending
            .reply
            .send(StopOwnerResult::Rejected(ControlFailure {
                error: ProtocolError::new(
                    ErrorCode::BackendUnavailable,
                    format!(
                        "Run {} Native owner stopped before Stop admission",
                        entry.run_id
                    ),
                ),
                disposition: CommandDisposition::NotApplied,
                confirmed_input_bytes: None,
            }));
    }
    if let Some(run) = entry.run.upgrade() {
        run.native_owner_stopped(reason);
    }
    entry.control.fence_owner_loss(reason);
}

fn drain_commands(
    commands: &mpsc::Receiver<OwnerCommand>,
    entries: &mut Vec<NativeEntry>,
    diagnostics: &OwnerDiagnostics,
    _wake_reader: &mut WakeReader,
) -> bool {
    loop {
        match commands.try_recv() {
            Ok(OwnerCommand::Register(registration)) => {
                let entry = registration.into_entry();
                if let Some(run) = entry.run.upgrade() {
                    run.native_owner_ready();
                }
                entries.push(entry);
                diagnostics.registrations.fetch_add(1, Ordering::AcqRel);
            }
            Ok(OwnerCommand::HandoffReady { run_id, respond }) => {
                let ready = entries
                    .iter()
                    .find(|entry| entry.run_id == run_id)
                    .is_none_or(|entry| matches!(entry.lifecycle, Lifecycle::Watching(_)));
                let _ = respond.send(ready);
            }
            Ok(OwnerCommand::ParkForHandoff { preflight, respond }) => {
                settle_handoff(entries, preflight, &respond);
            }
            Ok(OwnerCommand::Shutdown) | Err(mpsc::TryRecvError::Disconnected) => return true,
            #[cfg(test)]
            Ok(OwnerCommand::UnwindForTest) => panic!("Native owner completion probe"),
            #[cfg(test)]
            Ok(OwnerCommand::ReplaceWakeReaderForTest { reader }) => {
                _wake_reader.socket = reader;
            }
            #[cfg(test)]
            Ok(OwnerCommand::ProbePendingStopForTest { run_id, respond }) => {
                let pending = entries.iter().any(|entry| {
                    entry.run_id == run_id
                        && matches!(&entry.lifecycle, Lifecycle::Watching(watching)
                        if watching.pending_stop.is_some())
                });
                let _ = respond.send(pending);
            }
            Err(mpsc::TryRecvError::Empty) => return false,
        }
    }
}

/// Pause polling while the upgrade fences accepted output. On restore, resume
/// with the same entries, including every reader, control and child handle.
fn settle_handoff(
    entries: &mut [NativeEntry],
    preflight: HandoffPreflight,
    respond: &mpsc::Sender<Result<NativeHandoff, String>>,
) {
    let descriptors = match handoff_descriptors(entries).and_then(|descriptors| {
        preflight(&descriptors)?;
        Ok(descriptors)
    }) {
        Ok(descriptors) => descriptors,
        Err(error) => {
            let _ = respond.send(Err(error));
            return;
        }
    };
    for run in entries.iter().filter_map(|entry| entry.run.upgrade()) {
        run.set_native_handoff_draining(true);
    }
    let (decision, receive) = mpsc::channel();
    let (complete, settled) = mpsc::channel();
    let handoff = NativeHandoff {
        descriptors,
        decision,
        settled,
    };
    if respond.send(Ok(handoff)).is_ok() && matches!(receive.recv(), Ok(HandoffDecision::Commit)) {
        relinquish_handoff(entries);
    } else {
        for run in entries.iter().filter_map(|entry| entry.run.upgrade()) {
            run.set_native_handoff_draining(false);
        }
    }
    let _ = complete.send(());
}

fn handoff_descriptors(entries: &[NativeEntry]) -> Result<Vec<LiveDescriptors>, String> {
    // Validate every entry before relinquishing the first owner. A terminal
    // publication or cleanup already in flight is allowed to finish in the old
    // image; this SIGHUP attempt aborts and can be retried. Silently skipping it
    // would reconcile a still-owned child as historical in the incoming image.
    entries
        .iter()
        .map(|entry| {
            let Lifecycle::Watching(watching) = &entry.lifecycle else {
                return Err(format!(
                    "Run {} native lifecycle is crossing terminal cleanup",
                    entry.run_id
                ));
            };
            if entry.output.is_none()
                && entry
                    .run
                    .upgrade()
                    .is_some_and(|run| run.uses_native_terminal_replies())
            {
                return Err(format!(
                    "Run {} reply owner has no live output reader at handoff",
                    entry.run_id
                ));
            }
            let master_fd = watching.control.master_raw_fd().ok_or_else(|| {
                format!("Run {} has no live PTY master for handoff", entry.run_id)
            })?;
            let child_pid = watching
                .child
                .process_id()
                .ok_or_else(|| format!("Run {} has no live child pid for handoff", entry.run_id))?;
            let input_state = watching.control.handoff_input_state()?;
            let run = entry.run.upgrade().ok_or_else(|| {
                format!(
                    "Run {} geometry owner is unavailable at handoff",
                    entry.run_id
                )
            })?;
            Ok(LiveDescriptors {
                run_id: entry.run_id,
                resize_revision: run.handoff_resize_revision()?,
                child_pid,
                master_fd,
                input_state,
            })
        })
        .collect()
}

/// Relinquish reap and close authority so the incoming image can adopt it.
fn relinquish_handoff(entries: &mut [NativeEntry]) {
    for entry in entries {
        let Lifecycle::Watching(watching) =
            std::mem::replace(&mut entry.lifecycle, Lifecycle::Done)
        else {
            unreachable!("lifecycle was Watching under the same borrow")
        };
        // Retain both across the future exec: forgetting the child stops
        // portable_pty's `Child::drop` from reaping/killing it, and forgetting
        // the control keeps an `Arc<NativeControlInner>` clone alive forever so
        // the pty master box is never dropped and the master fd stays open.
        std::mem::forget(watching.child);
        std::mem::forget(watching.control);
        // The durable barrier already settled every byte read before parking.
        // Close the CLOEXEC reader dup. The master above retains unread bytes
        // for the incoming image to read from the persisted cursor.
        entry.output = None;
    }
}

#[allow(
    clippy::too_many_lines,
    reason = "one production state transition keeps command, natural-exit, and cleanup-admission ordering auditable"
)]
fn drive_lifecycle(
    entries: &mut [NativeEntry],
    queued: &mut VecDeque<WorkerJob>,
    cleanup_admission: &CleanupAdmission,
) {
    // One syscall for the whole pass: if no child of this process has exited,
    // no watched leader can be terminal, and the per-Run peeks below are all
    // going to answer `false`. Most passes are like that -- every command edge
    // runs one, and a Stop command is delivered on one -- so this replaces N
    // peeks with one. See `NativeSession::any_child_exited`.
    //
    // Read once, and deliberately not refreshed inside the loop. Both ways it
    // can go stale during a pass are safe:
    //
    // * stale `true` (a worker reaped the exit that opened the gate) just runs
    //   the per-Run peeks, which is exactly the behaviour without this gate;
    // * stale `false` would be the dangerous one -- an exit arriving after the
    //   read -- but that exit raises SIGCHLD, whose relay writes a self-pipe
    //   byte, so the owner runs another pass with a fresh gate. The byte is
    //   buffered rather than edge-triggered, so it cannot be lost by arriving
    //   mid-pass.
    let any_child_exited = NativeSession::any_child_exited();
    'entries: for entry in entries {
        let lifecycle = std::mem::replace(&mut entry.lifecycle, Lifecycle::Queued);
        let mut watching = match lifecycle {
            Lifecycle::WaitingCleanup(waiting) => {
                let Some(permit) = cleanup_admission.try_acquire() else {
                    entry.lifecycle = Lifecycle::WaitingCleanup(waiting);
                    continue;
                };
                queued.push_back(WorkerJob::Cleanup(CleanupJob {
                    run_id: waiting.watching.control.run_id(),
                    watching: waiting.watching,
                    kind: waiting.kind,
                    after_wait: waiting.after_wait,
                    _permit: permit,
                }));
                continue;
            }
            Lifecycle::Watching(watching) => watching,
            other => {
                entry.lifecycle = other;
                continue;
            }
        };
        let run_id = watching.control.run_id();
        let control = watching.control.clone();
        let Some(mut turn) = control.try_turn() else {
            entry.lifecycle = Lifecycle::Watching(watching);
            continue;
        };
        let mut cleanup = None::<(CleanupKind, CleanupPermit)>;
        for command in turn.drain_child_commands() {
            match command {
                #[cfg(not(target_os = "macos"))]
                ChildCommand::Signal {
                    signal: ctxmux_protocol::RunSignal::Interrupt,
                    foreground_group,
                    reply,
                } => {
                    let _ = reply.send(watching.session.interrupt(foreground_group));
                }
                ChildCommand::Stop { reply, deadline } => {
                    if watching.pending_stop.is_none() {
                        watching.pending_stop = Some(PendingStopAdmission { reply, deadline });
                    } else {
                        let _ = reply.send(StopOwnerResult::Rejected(stop_admission_failure(
                            run_id,
                            "multiple Stop commands crossed one native owner fence",
                        )));
                    }
                }
                ChildCommand::CleanupUnpublished => {
                    if cleanup.is_none() {
                        let Some(permit) = cleanup_admission.try_acquire() else {
                            entry.lifecycle = Lifecycle::WaitingCleanup(WaitingCleanup {
                                watching,
                                kind: CleanupKind::Unpublished,
                                after_wait: entry.after_wait.take(),
                            });
                            continue 'entries;
                        };
                        cleanup = Some((CleanupKind::Unpublished, permit));
                    }
                }
            }
        }
        if let Some((kind, permit)) = cleanup {
            queued.push_back(WorkerJob::Cleanup(CleanupJob {
                run_id,
                watching,
                kind,
                after_wait: entry.after_wait.take(),
                _permit: permit,
            }));
            continue;
        }

        if watching
            .pending_stop
            .as_ref()
            .is_some_and(|pending| Instant::now() >= pending.deadline)
        {
            let pending = watching
                .pending_stop
                .take()
                .expect("expired pending Stop remains present");
            turn.reject_pending_stop();
            let _ = pending
                .reply
                .send(StopOwnerResult::Rejected(stop_admission_failure(
                    run_id,
                    "native Stop admission deadline elapsed before an owner turn could commit Stop",
                )));
        }
        if watching.pending_stop.is_some()
            && let Some(permit) = cleanup_admission.try_acquire()
        {
            let pending = watching
                .pending_stop
                .take()
                .expect("pending Stop remains present before commit");
            match turn.commit_pending_stop() {
                Ok(()) => {
                    queued.push_back(WorkerJob::Cleanup(CleanupJob {
                        run_id,
                        watching,
                        kind: CleanupKind::Stop(pending.reply),
                        after_wait: entry.after_wait.take(),
                        _permit: permit,
                    }));
                    continue;
                }
                Err(failure) => {
                    let _ = pending.reply.send(StopOwnerResult::Rejected(failure));
                }
            }
        }

        // Peek the leader's terminal state without reaping. Reached on every
        // owner edge now that the timed sweep is gone; a SIGCHLD edge is what
        // makes this observe a fresh exit, but a command/completion edge peeks
        // just as safely (idempotent WNOWAIT). The pass-wide gate skips the
        // syscall entirely when the kernel says no child has exited at all.
        // Child observation owns no control mutation. Release the admission
        // guard before the kernel probe; commands accepted across this edge
        // are fenced below before the actual child is transferred to cleanup.
        drop(turn);
        match watching.session.leader_is_terminal_gated(any_child_exited) {
            Ok(false) => entry.lifecycle = Lifecycle::Watching(watching),
            Ok(true) => {
                let Some(mut turn) = control.try_turn() else {
                    entry.lifecycle = Lifecycle::Watching(watching);
                    continue;
                };
                let Some(permit) = cleanup_admission.try_acquire() else {
                    entry.lifecycle = Lifecycle::Watching(watching);
                    continue;
                };
                let pending = turn.fence_child_commands();
                let mut stop = watching.pending_stop.take().map(|pending| pending.reply);
                for command in pending {
                    match command {
                        #[cfg(not(target_os = "macos"))]
                        ChildCommand::Signal { reply, .. } => {
                            let _ = reply.send(Err(
                                "native session leader exited before interrupt".to_owned(),
                            ));
                        }
                        ChildCommand::Stop { reply, deadline: _ } => {
                            if let Some(previous) = stop.replace(reply) {
                                let _ = previous.send(StopOwnerResult::Rejected(
                                    stop_admission_failure(
                                        run_id,
                                        "multiple Stop commands crossed one native owner fence",
                                    ),
                                ));
                            }
                        }
                        ChildCommand::CleanupUnpublished => {}
                    }
                }
                queued.push_back(WorkerJob::Cleanup(CleanupJob {
                    run_id,
                    watching,
                    kind: CleanupKind::Natural { stop },
                    after_wait: entry.after_wait.take(),
                    _permit: permit,
                }));
            }
            Err(error) => {
                watching
                    .control
                    .mark_wait_authority_lost(error.clone(), watching.child.into_child());
                watching.wait_failure.record(run_id, &error);
                entry.after_wait.take();
                entry.lifecycle = Lifecycle::AuthorityLost(watching.control);
            }
        }
    }
}

fn dispatch_worker_jobs(
    queued: &mut VecDeque<WorkerJob>,
    workers: &mut Workers,
    #[cfg(test)] diagnostics: &OwnerDiagnostics,
    entries: &mut [NativeEntry],
) {
    while let Some(index) = queued
        .iter()
        .position(|job| workers.has_capacity(job.kind()))
    {
        let job = queued.remove(index).expect("eligible lifecycle job");
        let run_id = job.run_id();
        let kind = job.kind();
        let lifecycle = match kind {
            WorkerKind::Cleanup => Lifecycle::Cleaning,
            WorkerKind::Finalize => Lifecycle::Finalizing,
        };
        let request = workers::Request {
            job,
            #[cfg(test)]
            postlude: mutex_lock(&diagnostics.worker_postlude).take_if(|postlude| {
                postlude.run_id == run_id && matches!(kind, WorkerKind::Finalize)
            }),
            #[cfg(all(test, target_os = "linux"))]
            terminal_before_completion_send: mutex_lock(
                &diagnostics.terminal_before_completion_send,
            )
            .take_if(|hold| hold.run_id == run_id && matches!(kind, WorkerKind::Cleanup)),
        };
        #[cfg(test)]
        let submitted = {
            use tests::finalization::Fault;
            let fault = if matches!(kind, WorkerKind::Finalize) {
                mutex_lock(&diagnostics.finalizer_fault).take_if(|(id, _)| *id == run_id)
            } else {
                None
            };
            if matches!(fault, Some((_, Fault::DisconnectLane))) {
                workers.disconnect_idle_finalizer();
            }
            if matches!(fault, Some((_, Fault::RefuseOnce)))
                || diagnostics
                    .fail_next_worker_dispatch
                    .swap(false, Ordering::AcqRel)
            {
                Err(request.job)
            } else {
                workers.submit(kind, request)
            }
        };
        #[cfg(not(test))]
        let submitted = workers.submit(kind, request);
        match submitted {
            Ok(()) => set_lifecycle(entries, run_id, lifecycle),
            Err(WorkerJob::Cleanup(job)) => {
                let outcome = fail_cleanup(job, "original Native cleanup could not reach a worker");
                apply_cleanup_outcome(entries, run_id, outcome);
            }
            Err(WorkerJob::Finalize(job)) => {
                // The child is reaped and the original publication was never
                // admitted. Keep both the job and its funded native entry.
                queued.push_front(WorkerJob::Finalize(job));
                workers.finalize_retry = Some(Instant::now() + crate::HOST_RESOURCE_BACKOFF);
            }
        }
    }
}

fn execute_cleanup(mut job: CleanupJob) -> CleanupOutcome {
    let result = crate::diagnostics::catch_native_unwind(AssertUnwindSafe(|| {
        job.watching.child.with_mut(|child| match &mut job.kind {
            CleanupKind::Stop(_) | CleanupKind::Unpublished => {
                job.watching
                    .session
                    .stop(child, STOP_GRACEFUL_TIMEOUT, STOP_FORCED_TIMEOUT)
            }
            CleanupKind::Natural { .. } => job
                .watching
                .session
                .finish_after_direct_exit(child, Instant::now() + STOP_FORCED_TIMEOUT)
                .map(|(status, disposition)| (disposition, status)),
        })
    }));
    let Ok(result) = result else {
        return fail_cleanup(job, "original Native cleanup worker unwound");
    };

    match result {
        Ok((disposition, status)) => {
            job.watching.control.mark_reaped();
            match job.kind {
                CleanupKind::Stop(reply) => {
                    let _ = reply.send(StopOwnerResult::Accepted(disposition));
                }
                CleanupKind::Natural { stop } => {
                    if let Some(reply) = stop {
                        let _ = reply.send(StopOwnerResult::Accepted(disposition));
                    }
                }
                CleanupKind::Unpublished => {}
            }
            job.watching.control.mark_closed();
            if let Some(after_wait) = job.after_wait.take()
                && crate::diagnostics::catch_native_unwind(AssertUnwindSafe(after_wait)).is_err()
            {
                let _ = crate::diagnostics::record(format_args!(
                    "ctxmuxd Native post-wait hook unwound for {} after reap",
                    job.run_id
                ));
            }
            CleanupOutcome::Terminal {
                state: exit_state(&status),
            }
        }
        Err(error) => match job.kind {
            CleanupKind::Natural { stop } => {
                if let Some(reply) = stop {
                    let _ = reply.send(StopOwnerResult::Unknown(error.clone()));
                }
                job.watching
                    .control
                    .mark_wait_authority_lost(error.clone(), job.watching.child.into_child());
                job.watching.wait_failure.record(job.run_id, &error);
                CleanupOutcome::AuthorityLost {
                    control: job.watching.control,
                }
            }
            CleanupKind::Stop(reply) => {
                let _ = reply.send(StopOwnerResult::Unknown(error));
                CleanupOutcome::Resume {
                    watching: job.watching,
                    after_wait: job.after_wait,
                }
            }
            CleanupKind::Unpublished => {
                job.watching.control.record_cleanup_error(format!(
                    "failed to stop unpublished Run session: {error}"
                ));
                CleanupOutcome::Resume {
                    watching: job.watching,
                    after_wait: job.after_wait,
                }
            }
        },
    }
}

fn fail_cleanup(mut job: CleanupJob, message: &str) -> CleanupOutcome {
    match job.kind {
        CleanupKind::Stop(reply) => {
            let _ = reply.send(StopOwnerResult::Unknown(message.to_owned()));
        }
        CleanupKind::Natural { stop } => {
            if let Some(reply) = stop {
                let _ = reply.send(StopOwnerResult::Unknown(message.to_owned()));
            }
        }
        CleanupKind::Unpublished => job
            .watching
            .control
            .record_cleanup_error(message.to_owned()),
    }
    job.watching
        .control
        .mark_wait_authority_lost(message.to_owned(), job.watching.child.into_child());
    job.watching.wait_failure.record(job.run_id, message);
    job.after_wait.take();
    CleanupOutcome::AuthorityLost {
        control: job.watching.control,
    }
}

fn drain_completions(workers: &mut Workers, entries: &mut [NativeEntry]) {
    while let Some(mut completion) = workers.next_completion() {
        match completion.take() {
            workers::Outcome::Cleaned(outcome) => {
                apply_cleanup_outcome(entries, completion.run_id, outcome);
            }
            workers::Outcome::Finalized => {
                set_lifecycle(entries, completion.run_id, Lifecycle::Done);
            }
        }
        workers.finish(completion);
    }
}

fn apply_cleanup_outcome(entries: &mut [NativeEntry], run_id: RunId, outcome: CleanupOutcome) {
    let Some(entry) = entries.iter_mut().find(|entry| entry.run_id == run_id) else {
        return;
    };
    match outcome {
        CleanupOutcome::Terminal { state } => {
            entry.lifecycle = Lifecycle::Done;
            entry.terminal = Some(PendingTerminal {
                state,
                deadline: Instant::now() + OUTPUT_DRAIN_TIMEOUT,
            });
        }
        CleanupOutcome::Resume {
            watching,
            after_wait,
        } => {
            entry.lifecycle = Lifecycle::Watching(watching);
            entry.after_wait = after_wait;
        }
        CleanupOutcome::AuthorityLost { control } => {
            entry.lifecycle = Lifecycle::AuthorityLost(control);
        }
    }
}

fn set_lifecycle(entries: &mut [NativeEntry], run_id: RunId, lifecycle: Lifecycle) {
    if let Some(entry) = entries.iter_mut().find(|entry| entry.run_id == run_id) {
        entry.lifecycle = lifecycle;
    }
}

fn queue_ready_terminals(
    entries: &mut [NativeEntry],
    queued: &mut VecDeque<WorkerJob>,
    mut probe_output: impl FnMut(&File) -> rustix::io::Result<PollFlags>,
) {
    for entry in entries {
        if let Some(job) = ready_terminal(entry, &mut probe_output) {
            queued.push_back(WorkerJob::Finalize(job));
            entry.lifecycle = Lifecycle::Queued;
        }
    }
}

fn ready_terminal(
    entry: &mut NativeEntry,
    mut probe_output: impl FnMut(&File) -> rustix::io::Result<PollFlags>,
) -> Option<FinalizeJob> {
    let drain_expired = Instant::now() >= entry.terminal.as_ref()?.deadline;
    let run = entry.run.upgrade();
    if let Some(run) = &run {
        entry.close_rolled_back_output_after_reap(run);
    }
    let ready = entry.output.is_none() || drain_expired;
    if !ready {
        return None;
    }
    if drain_expired && let Some(output) = &entry.output {
        let events = probe_output(&output.reader);
        let run = run.as_ref()?;
        // Linux can sample readable data just before the slave sends its
        // last bytes and closes. Recheck only an observed empty hangup so
        // the same reader can report that tail after the close is visible.
        // Darwin poll includes POLLIN at EOF and uses the admitted read.
        let drained = cfg!(target_os = "linux")
            && run.persistence_mode == crate::PersistenceMode::PersistentCapable
            && run.output_publication.get().is_none()
            && events == Ok(PollFlags::HUP)
            && probe_output(&output.reader) == Ok(PollFlags::HUP);
        if drained {
            run.native_output_closed(None);
            entry.output = None;
        } else {
            // Only a successful check with no events proves an idle writer.
            let quiet_now = events.is_ok_and(|events| events.is_empty());
            let Ok((mut turn, capacity)) = run.try_output_turn() else {
                // Busy is not source loss. Only its actual guard release can
                // wake this reader; do not publish Gap or drop unread bytes.
                if let Some(terminal) = entry.terminal.as_mut() {
                    terminal.deadline = Instant::now() + OUTPUT_DRAIN_TIMEOUT;
                    // Observe the original deferred state without consuming
                    // a byte or changing the decision to keep its reader.
                    #[cfg(test)]
                    if run.output_publication.get().is_none()
                        && let Some(owner) = &run.native_runs
                        && let Some((_, send)) = mutex_lock(&owner.inner.diagnostics.unbound_drain)
                            .take_if(|(id, _)| *id == entry.run_id)
                    {
                        let _ = send.send(terminal.state.clone());
                    }
                }
                return None;
            };
            let durable_paused = capacity == 0;
            if !quiet_now || durable_paused {
                if let Some(terminal) = entry.terminal.as_mut() {
                    terminal.deadline = Instant::now() + OUTPUT_DRAIN_TIMEOUT;
                }
                return None;
            }
            let latest_output_bytes = turn.mark_source_gap();
            run.publish_event(crate::RunEvent::Gap {
                latest_output_bytes,
                causes: ctxmux_protocol::OutputGapCauses::SOURCE_DISCONTINUITY,
            });
            drop(turn);
            entry.output = None;
        }
    }
    let terminal = entry.terminal.take()?;
    run.map(|run| FinalizeJob {
        run,
        state: terminal.state,
        reaped_entry: None,
    })
}

/// The poll timeout for one owner cycle: the earliest of any pending-Stop
/// admission deadline, any terminal output-drain deadline, and — only while no
/// SIGCHLD relay is attached — a timed backstop that re-peeks watched leaders.
/// `None` blocks until an fd or the wake pipe fires.
///
/// Once `serve` has marked the owner signal-driven, a plain `Watching` entry
/// arms no deadline: its exit arrives as the process-wide SIGCHLD relay poking
/// the wake pipe, and a missed/coalesced signal degrades to "detected on the
/// next wake" (see `owner_main`), never to a stranded Run. That is the steady
/// idle state this change creates — no 50 Hz timer, zero wakeups per idle Run.
///
/// THE BACKSTOP IS NOT A PRODUCTION SAFETY NET. Production correctness rests on
/// two things, neither of which is this timer: (1) the kernel delivers SIGCHLD
/// for every child transition of a child this process owns, and the relay's
/// full-set peek turns one delivery into detection of every pending exit; (2)
/// `serve` fires one catch-up wake after attaching the relay, closing the
/// exec-in-place window in which an adopted child could have become a zombie
/// before the new image registered its handler. The backstop exists solely
/// because unit tests construct owners WITHOUT `serve` (so no relay ever fires):
/// there it restores the pre-change timed detection so those owners still reap a
/// natural exit. A future non-test construction site that forgets to attach a
/// relay likewise stays correct rather than silently stranding Runs — which is
/// why the default is backstop-armed and `serve` opts out, not the reverse.
fn poll_deadline(entries: &[NativeEntry], signal_driven: &AtomicBool) -> Option<Instant> {
    let obligation_deadline = entries
        .iter()
        .flat_map(|entry| {
            let stop_deadline = match &entry.lifecycle {
                Lifecycle::Watching(watching) => watching
                    .pending_stop
                    .as_ref()
                    .map(|pending| pending.deadline),
                _ => None,
            };
            let terminal_deadline = entry.terminal.as_ref().map(|terminal| terminal.deadline);
            let shared_output_retry = entry
                .output
                .as_ref()
                .and_then(|output| output.shared_output_retry);
            [stop_deadline, terminal_deadline, shared_output_retry]
        })
        .flatten()
        .min();
    // Backstop: while no relay is attached, arm the old 20 ms cadence for any
    // watched Run so a natural exit is still peeked. Suppressed the moment the
    // owner is signal-driven, restoring the `None` idle deadline in production.
    let backstop = (!signal_driven.load(Ordering::Acquire)
        && entries
            .iter()
            .any(|entry| matches!(entry.lifecycle, Lifecycle::Watching(_))))
    .then(|| Instant::now() + CHILD_CONTROL_POLL);
    match (obligation_deadline, backstop) {
        (Some(left), Some(right)) => Some(left.min(right)),
        (Some(deadline), None) | (None, Some(deadline)) => Some(deadline),
        (None, None) => None,
    }
}

#[derive(Default)]
struct PollReadiness {
    entries: Vec<(bool, bool)>,
    next_entry: usize,
    owner_woken: bool,
    deadline: Option<Instant>,
}

impl PollReadiness {
    fn take_lifecycle_due(&mut self) -> bool {
        let timed_out = self
            .deadline
            .is_some_and(|deadline| Instant::now() >= deadline);
        if timed_out {
            self.deadline = None;
        }
        std::mem::take(&mut self.owner_woken) || timed_out
    }

    fn lifecycle_due(&self) -> bool {
        self.owner_woken
            || self
                .deadline
                .is_some_and(|deadline| Instant::now() >= deadline)
    }
}

#[allow(
    clippy::too_many_lines,
    reason = "one poll turn keeps pressure admission and borrowed descriptors ordered"
)]
fn poll_outputs(
    entries: &mut [NativeEntry],
    wake_reader: &mut WakeReader,
    (signal_driven, finalize_retry): (&AtomicBool, Option<Instant>),
    diagnostics: &OwnerDiagnostics,
    resources: crate::ResourceLimits,
    descriptors: &mut PollFdBuffer,
    (mut ready, fair_start): (Vec<(bool, bool)>, usize),
) -> Result<PollReadiness, NativeServiceFailure> {
    let mut input_files = Vec::new();
    let mut retry = None;
    let count = entries.len();
    let start = fair_start % count.max(1);
    let (earlier, later) = entries.split_at_mut(start);
    for (index, entry) in (start..).zip(later).chain((0..).zip(earlier)) {
        entry
            .control
            .progress_empty_input(resources.input_turn_commands);
        let input = entry.control.input_poll_file();
        // A Run already in the input set uses the normal input-first turn.
        if input.is_none()
            && retry.is_none()
            && entry.output.as_ref().is_some_and(|output| {
                output.pause == Some(OutputPause::ReadableJournal) && output.needs_recheck()
            })
        {
            retry = Some(index);
        } else {
            recheck_output(entry, false);
        }
        if let Some(file) = input {
            input_files.push((index, file));
        }
    }
    let mut wake = WakeReasons::default();
    let mut read_before_poll = None;
    if let Some(index) = retry {
        #[cfg(test)]
        if let Some(hook) = mutex_lock(&diagnostics.before_output_retry).take() {
            hook();
        }
        // Only one previously ready reader can use its regained turn early.
        // A pending control edge still runs before any new PTY work.
        wake = wake_reader.drain()?;
        let lifecycle_due = poll_deadline(entries, signal_driven)
            .is_some_and(|deadline| deadline <= Instant::now());
        if recheck_output(&mut entries[index], !wake.control && !lifecycle_due) {
            read_before_poll = Some(index);
        }
    }
    let deadline = poll_deadline(entries, signal_driven)
        .into_iter()
        .chain(finalize_retry)
        .min();
    // Each descriptor is a borrow of an existing owned FD. Input and output
    // may share an OFD, so every syscall handles WouldBlock as readiness loss.
    let outputs = entries.iter().enumerate().filter_map(|(index, entry)| {
        entry
            .output
            .as_ref()
            .filter(|output| output.pause.is_none())
            .map(|output| (index, &output.reader))
    });
    let mut poll_fds = descriptors.take();
    poll_fds.reserve(1 + entries.len() + input_files.len());
    poll_fds.push(PollFd::new(&wake_reader.socket, PollFlags::IN));
    poll_fds.extend(
        outputs
            .clone()
            .map(|(_, file)| PollFd::new(file, PollFlags::IN)),
    );
    let output_count = poll_fds.len() - 1;
    poll_fds.extend(
        input_files
            .iter()
            .map(|(_, file)| PollFd::new(&**file, PollFlags::OUT)),
    );
    // A consumed wake may refund a different reader already skipped in
    // this scan. An early read may also close the only pollable reader.
    // Return to the owner in either case even if no descriptor is ready.
    let timeout = if wake.notified || read_before_poll.is_some() {
        Some(Timespec::default())
    } else {
        deadline.map(|deadline| {
            Timespec::try_from(deadline.saturating_duration_since(Instant::now()))
                .expect("native poll duration fits Timespec")
        })
    };
    #[cfg(test)]
    if poll_fds.len() == 1 && !wake.notified {
        let mut observer = mutex_lock(&diagnostics.idle_poll_observer);
        if !wake_reader.control_pending.load(Ordering::Acquire)
            && let Some(observer) = observer.take()
        {
            let _ = observer.send(timeout.is_none());
        }
    }
    // Poll errno injection is test-only; the shipped syscall has no override.
    #[cfg(test)]
    let injected = mutex_lock(&diagnostics.poll_error).take();
    #[cfg(test)]
    let poll_result = injected.map_or_else(|| poll(&mut poll_fds, timeout.as_ref()), Err);
    #[cfg(not(test))]
    let poll_result = poll(&mut poll_fds, timeout.as_ref());
    diagnostics.poll_returns.fetch_add(1, Ordering::AcqRel);
    ready.clear();
    ready.resize(entries.len(), (false, false));
    let wake_ready = match poll_result {
        Ok(_) => {
            let terminal = PollFlags::HUP | PollFlags::ERR | PollFlags::NVAL;
            let (output_fds, input_fds) = poll_fds[1..].split_at(output_count);
            for ((index, _), fd) in outputs.zip(output_fds) {
                // Keep observing this FD for later bytes, but its early
                // attempt already used the current batch's output turn.
                ready[index].0 = read_before_poll != Some(index)
                    && fd.revents().intersects(PollFlags::IN | terminal);
            }
            for ((index, _), fd) in input_files.iter().zip(input_fds) {
                ready[*index].1 = fd.revents().intersects(PollFlags::OUT | terminal);
            }
            poll_fds[0].revents().intersects(PollFlags::IN | terminal)
        }
        Err(Errno::INTR) => false,
        Err(error) => {
            let _ = crate::diagnostics::record(format_args!(
                "ctxmuxd daemon-wide native poll failed: {error}"
            ));
            return Err(NativeServiceFailure::OwnerIoFailed {
                stage: NativeOwnerIoStage::Poll,
                os_error: Some(error.raw_os_error()),
            });
        }
    };
    descriptors.recycle(poll_fds);
    drop(input_files);
    if wake_ready {
        wake.control |= wake_reader.drain()?.control;
    }
    Ok(PollReadiness {
        entries: ready,
        next_entry: 0,
        owner_woken: wake.control,
        deadline,
    })
}

fn recheck_output(entry: &mut NativeEntry, read_on_admission: bool) -> bool {
    let Some(output) = &mut entry.output else {
        return false;
    };
    let Some(run) = entry.run.upgrade() else {
        return false;
    };
    if !output.needs_recheck() {
        run.native_output_pressure(Some(output.pause.is_some()));
        return false;
    }
    output.shared_output_retry = None;
    match run.try_output_turn() {
        Ok((turn, capacity)) => {
            output.pending_offer = turn.has_unoffered();
            if capacity == 0 {
                output.pause.get_or_insert(OutputPause::Pressure);
                if turn.journal_unavailable() {
                    output.shared_output_retry =
                        Some(Instant::now() + SHARED_OUTPUT_RECHECK_INTERVAL);
                }
                drop(turn);
                run.native_output_pressure(Some(true));
                return false;
            }
            if output.pause.is_some()
                && run.uses_native_terminal_replies()
                && entry.control.try_terminal_reply_turn().is_none()
            {
                return false;
            }
            output.pause = None;
            if read_on_admission {
                run.native_output_pressure(Some(false));
                if !read_admitted_output(
                    &run,
                    &entry.control,
                    output,
                    &mut entry.terminal,
                    turn,
                    capacity,
                ) {
                    entry.output = None;
                }
                return true;
            }
            drop(turn);
            run.native_output_pressure(Some(false));
        }
        Err(_) if output_rolled_back(&run) => {
            // Poll the original reader even if startup data paused it before
            // the creation owner proved rollback. No journal will activate.
            output.pause = None;
        }
        Err(wait) => {
            output.pause.get_or_insert(OutputPause::Pressure);
            run.native_output_pressure(wait.pressure());
        }
    }
    false
}

impl WakeReader {
    fn drain(&mut self) -> Result<WakeReasons, NativeServiceFailure> {
        let mut buffer = [0_u8; 64];
        let mut drained = false;
        loop {
            match self.socket.read(&mut buffer) {
                Ok(0) => {
                    return Err(NativeServiceFailure::OwnerIoFailed {
                        stage: NativeOwnerIoStage::WakeDrain,
                        os_error: None,
                    });
                }
                Ok(_) => drained = true,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
                Err(error) => {
                    let _ = crate::diagnostics::record(format_args!(
                        "ctxmuxd native owner wake drain failed: {error}"
                    ));
                    return Err(NativeServiceFailure::OwnerIoFailed {
                        stage: NativeOwnerIoStage::WakeDrain,
                        os_error: error.raw_os_error(),
                    });
                }
            }
        }
        let control = self.control_pending.swap(false, Ordering::AcqRel);
        Ok(WakeReasons {
            notified: drained || control,
            control,
        })
    }
}

fn read_ready_outputs(
    entries: &mut [NativeEntry],
    readiness: &mut PollReadiness,
    resources: crate::ResourceLimits,
    fair_start: &mut usize,
    mut owner_work_pending: impl FnMut() -> Result<bool, NativeServiceFailure>,
) -> Result<(), NativeServiceFailure> {
    let count = readiness.entries.len();
    if readiness.next_entry == count {
        return Ok(());
    }
    let start = *fair_start % count;
    let mut made_turn = false;
    for offset in readiness.next_entry..count {
        let index = (start + offset) % count;
        let (output_ready, input_ready) = readiness.entries[index];
        if !output_ready && !input_ready {
            continue;
        }
        // Always give the saved batch one real turn after a lifecycle pass.
        if made_turn && owner_work_pending()? {
            readiness.next_entry = offset;
            readiness.owner_woken = true;
            return Ok(());
        }
        made_turn = true;
        // One configurable quantum per ready Run; a large request remains
        // admitted and keeps its full byte charge through all later turns.
        if input_ready {
            entries[index]
                .control
                .progress_input(resources.input_turn_commands, resources.input_turn_bytes);
        }
        if !output_ready {
            continue;
        }
        let entry = &mut entries[index];
        let Some(output) = entry.output.as_mut() else {
            continue;
        };
        let Some(run) = entry.run.upgrade() else {
            entry.output = None;
            continue;
        };
        // Acquire the complete output admission turn before touching the PTY.
        // A slow export or persistence transition stays local to this Run.
        let (turn, capacity) = match run.try_output_turn() {
            Ok(admitted) => admitted,
            Err(_) if output_rolled_back(&run) => {
                // Darwin can wait for unread PTY bytes before making the
                // child reapable. Only proven rollback permits discarding
                // private output without a journal or a terminal reply.
                if !read_output_chunk(&run, &mut output.reader, OUTPUT_READ_BUFFER_BYTES, |_| {}) {
                    entry.output = None;
                }
                continue;
            }
            Err(wait) => {
                output.pause = Some(match wait {
                    OutputTurnWait::SharedJournal => OutputPause::ReadableJournal,
                    OutputTurnWait::RunOwner => OutputPause::Pressure,
                });
                run.native_output_pressure(wait.pressure());
                continue;
            }
        };
        run.native_output_pressure(Some(capacity == 0));
        if capacity == 0 {
            output.pause = Some(OutputPause::Pressure);
            if turn.journal_unavailable() {
                output.shared_output_retry = Some(Instant::now() + SHARED_OUTPUT_RECHECK_INTERVAL);
            }
            continue;
        }
        if !read_admitted_output(
            &run,
            &entry.control,
            output,
            &mut entry.terminal,
            turn,
            capacity,
        ) {
            entry.output = None;
        }
    }
    readiness.next_entry = count;
    readiness.owner_woken = owner_work_pending()?;
    *fair_start = (start + 1) % count;
    Ok(())
}

fn read_admitted_output(
    run: &Run,
    control: &NativeControlOwner,
    output: &mut OutputOwner,
    terminal: &mut Option<PendingTerminal>,
    turn: NativeOutputTurn<'_>,
    capacity: usize,
) -> bool {
    let reply_turn = if run.uses_native_terminal_replies() {
        let Some(reply_turn) = control.try_terminal_reply_turn() else {
            output.pause = Some(OutputPause::Pressure);
            run.native_output_pressure(Some(true));
            return true;
        };
        Some(reply_turn)
    } else {
        None
    };
    read_output_chunk(run, &mut output.reader, capacity, |bytes| {
        output.pending_offer = turn.record(bytes, reply_turn);
        if let Some(terminal) = terminal {
            terminal.deadline = Instant::now() + OUTPUT_DRAIN_TIMEOUT;
        }
    })
}

// One nonblocking read per ready turn. Release any control and output
// admission guards before reporting the reader's final state.
fn read_output_chunk(
    run: &Run,
    reader: &mut File,
    capacity: usize,
    accept: impl FnOnce(&[u8]),
) -> bool {
    let mut buffer = [0_u8; OUTPUT_READ_BUFFER_BYTES];
    let capacity = capacity.min(buffer.len());
    let failure = match reader.read(&mut buffer[..capacity]) {
        Ok(0) => None,
        Ok(read) => {
            accept(&buffer[..read]);
            return true;
        }
        Err(error)
            if matches!(
                error.kind(),
                io::ErrorKind::Interrupted | io::ErrorKind::WouldBlock
            ) =>
        {
            return true;
        }
        Err(error) if error.raw_os_error() == Some(Errno::IO.raw_os_error()) => None,
        Err(error) => Some(error),
    };
    drop(accept);
    if let Some(error) = failure {
        run.native_output_closed(Some(&error.to_string()));
        let _ = crate::diagnostics::record(format_args!(
            "ctxmuxd PTY read failed for {}: {error}",
            run.id
        ));
    } else {
        run.native_output_closed(None);
    }
    false
}

#[cfg(test)]
mod tests {
    use std::{
        io::{self, Read, Write},
        os::{fd::OwnedFd, unix::net::UnixStream},
        sync::{
            Arc, Condvar, Mutex,
            atomic::{AtomicUsize, Ordering},
            mpsc,
        },
        time::{Duration, Instant},
    };

    use ctxmux_protocol::{
        CommandDisposition, ErrorCode, InputOperationKey, RunId, RunState, TerminalSize,
    };
    use portable_pty::{Child, ChildKiller, ExitStatus};

    use super::NativeRunOwner;
    use crate::{
        NativeWaitFailure, Run, native_control::NativeControlOwner, native_session::NativeSession,
    };

    pub(super) mod finalization;
    mod output_deferral;
    mod retirement;
    #[cfg(target_os = "linux")]
    pub(super) mod shutdown_terminal_facts;
    pub(super) use retirement::{RetirementHold, hold_retirement};

    fn finished_owner_with_open_receiver() -> (NativeRunOwner, mpsc::Receiver<super::OwnerCommand>)
    {
        let owner = NativeRunOwner::default();
        owner
            .shutdown(Instant::now() + Duration::from_secs(2))
            .unwrap();
        // A real completed thread with a still-open receiver: successful send
        // alone cannot establish that a service is consuming its commands.
        let (commands, receiver) =
            mpsc::sync_channel(crate::ResourceLimits::DEFAULT.creation_workers);
        let thread = std::thread::spawn(|| {});
        let deadline = Instant::now() + Duration::from_secs(2);
        while !thread.is_finished() {
            assert!(Instant::now() < deadline);
            std::thread::yield_now();
        }
        *crate::mutex_lock(&owner.inner.completion) = None;
        *crate::mutex_lock(&owner.inner.state) = super::OwnerState::Running { commands, thread };
        (owner, receiver)
    }

    #[test]
    fn finished_owner_is_not_reported_running_even_while_command_receiver_exists() {
        let (owner, receiver) = finished_owner_with_open_receiver();
        assert_eq!(
            owner.ensure_running(),
            Err("daemon-wide native owner stopped".to_owned())
        );
        assert!(matches!(
            &*crate::mutex_lock(&owner.inner.state),
            super::OwnerState::Failed(_)
        ));
        assert!(
            owner
                .handoff_ready(RunId::new())
                .unwrap_err()
                .contains("owner stopped")
        );
        assert!(
            owner
                .extract_for_handoff()
                .unwrap_err()
                .contains("owner stopped")
        );
        drop(receiver);
    }

    #[test]
    fn finished_owner_rejects_handoff_before_waiting_for_an_open_receiver() {
        for extract in [false, true] {
            let (owner, receiver) = finished_owner_with_open_receiver();
            let (result_tx, result_rx) = mpsc::channel();
            let request = std::thread::spawn(move || {
                let result = if extract {
                    owner.extract_for_handoff().map(|_| ())
                } else {
                    owner.handoff_ready(RunId::new()).map(|_| ())
                };
                result_tx.send(result).unwrap();
            });
            let result = result_rx.recv_timeout(Duration::from_secs(2));
            // Release the private receiver even if the guarded request stalls.
            // This wakes its send/reply boundary so no failing test leaks a thread.
            drop(receiver);
            request.join().unwrap();
            assert!(
                result
                    .expect("finished owner must reject without receiver cleanup")
                    .unwrap_err()
                    .contains("owner stopped")
            );
        }
    }

    #[test]
    fn finished_owner_rejects_registration_without_queuing_it() {
        let (owner, receiver) = finished_owner_with_open_receiver();
        let id = RunId::new();
        let failure = NativeWaitFailure::default();
        let (control, run) = test_run(&owner, id, failure.clone());
        let result = owner.register_for_test(
            &run,
            Box::new(WatchingChild),
            watching_session(Arc::new(AtomicUsize::new(0))),
            control,
            failure,
            || {},
        );
        let (message, registration) = result
            .expect_err("completed owner cannot accept registration")
            .into_parts();
        assert!(message.contains("owner stopped"));
        assert!(!matches!(
            receiver.try_recv(),
            Ok(super::OwnerCommand::Register(_))
        ));
        drop(registration);
    }

    #[test]
    fn live_owner_remains_available_after_ordinary_clone_release() {
        let owner = NativeRunOwner::default();
        drop(owner.clone());
        assert_eq!(owner.ensure_running(), Ok(()));
        owner
            .shutdown(Instant::now() + Duration::from_secs(2))
            .unwrap();
    }

    #[derive(Debug)]
    struct WatchingChild;

    impl Child for WatchingChild {
        fn try_wait(&mut self) -> std::io::Result<Option<ExitStatus>> {
            Ok(None)
        }

        fn wait(&mut self) -> std::io::Result<ExitStatus> {
            Ok(ExitStatus::with_exit_code(0))
        }

        fn process_id(&self) -> Option<u32> {
            Some(42)
        }

        #[cfg(windows)]
        fn as_raw_handle(&self) -> Option<std::os::windows::io::RawHandle> {
            None
        }
    }

    impl ChildKiller for WatchingChild {
        fn kill(&mut self) -> std::io::Result<()> {
            Ok(())
        }

        fn clone_killer(&self) -> Box<dyn ChildKiller + Send + Sync> {
            Box::new(Self)
        }
    }

    fn watching_session(probes: Arc<AtomicUsize>) -> NativeSession {
        NativeSession::from_child_pid(42)
            .unwrap()
            .with_leader_probe_for_test(Arc::new(move || {
                probes.fetch_add(1, Ordering::AcqRel);
                Ok(false)
            }))
    }

    fn test_run(
        owner: &NativeRunOwner,
        id: RunId,
        failure: NativeWaitFailure,
    ) -> (NativeControlOwner, Arc<Run>) {
        let control = NativeControlOwner::new_for_wait_test(id, owner.owner_wake());
        let run = Run::new_native_for_owner_test(id, control.clone(), owner.clone(), failure);
        (control, run)
    }

    #[test]
    fn zero_entry_owner_blocks_until_an_explicit_wake() {
        let owner = NativeRunOwner::default();
        let before = owner.diagnostic_snapshot();
        std::thread::sleep(Duration::from_millis(100));
        let after = owner.diagnostic_snapshot();
        assert_eq!(after.poll_returns, before.poll_returns);
        owner
            .shutdown(Instant::now() + Duration::from_secs(1))
            .expect("wake and stop idle production owner");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cleanup_dispatch_failure_preserves_original_child_authority() {
        let owner = NativeRunOwner::default();
        let failure = NativeWaitFailure::default();
        let id = RunId::new();
        let (control, run) = test_run(&owner, id, failure.clone());
        owner
            .register_for_test(
                &run,
                Box::new(WatchingChild),
                watching_session(Arc::new(AtomicUsize::new(0))),
                control.clone(),
                failure,
                || {},
            )
            .map_err(|error| error.into_parts().0)
            .expect("register production cleanup failure fixture");
        owner.fail_next_worker_dispatch();
        let error = control
            .begin_stop()
            .expect("reserve cleanup before Stop mutation")
            .resolve(Duration::from_secs(1))
            .await
            .expect_err("injected worker dispatch failure is explicit");
        assert_eq!(error.disposition, CommandDisposition::Unknown);
        assert_eq!(error.error.code, ErrorCode::Io);
        tokio::time::timeout(Duration::from_secs(1), async {
            while !control.retains_failed_child() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("dispatch failure transfers child authority fail-stop");
    }

    fn spawn_actual_service_run(
        owner: &NativeRunOwner,
        script: &str,
        failure: NativeWaitFailure,
    ) -> Arc<Run> {
        spawn_actual_run(owner, script, failure, crate::PersistenceMode::MemoryOnly)
    }

    fn spawn_actual_run(
        owner: &NativeRunOwner,
        script: &str,
        failure: NativeWaitFailure,
        persistence_mode: crate::PersistenceMode,
    ) -> Arc<Run> {
        Run::spawn_with_hooks(
            crate::NativeSpawnConfig {
                clipboard_key: None,
                id: RunId::new(),
                spec: ctxmux_protocol::RunSpec {
                    program: "/bin/sh".to_owned(),
                    args: vec!["-c".to_owned(), script.to_owned()],
                    cwd: None,
                    env: std::collections::BTreeMap::default(),
                    initial_size: TerminalSize::default(),
                    declared_inputs: Vec::new(),
                    terminal_replies: None,
                },
                lineage: None,
                persistence_mode,
                input_drains: crate::native_control::InputDrainGate::default(),
                native_runs: owner.clone(),
                terminal_publications: crate::TerminalPublicationOwner::default(),
                wait_failure: failure,
                qualification_stats: crate::qualification_stats::QualificationStats::default(),
                retention_budget: crate::RetentionBudget::production(),
            },
            |run| run,
            |_, _| Ok(()),
            || {},
        )
        .unwrap()
    }

    pub(super) struct WorkerPostlude {
        pub(super) run_id: RunId,
        entered: tokio::sync::oneshot::Sender<()>,
        release: mpsc::Receiver<()>,
    }

    impl WorkerPostlude {
        pub(super) fn wait(self) {
            if self.entered.send(()).is_ok() {
                let _ = self.release.recv();
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_finishing_worker_does_not_hold_the_shared_native_owner() {
        let owner = NativeRunOwner::with_resources(crate::ResourceLimits {
            finalize_workers: 1,
            ..crate::ResourceLimits::DEFAULT
        });
        let fixture = "stty raw -echo; printf READY; exec /bin/cat";
        let first = spawn_actual_service_run(&owner, fixture, NativeWaitFailure::default());
        let neighbor = spawn_actual_service_run(&owner, fixture, NativeWaitFailure::default());
        tokio::time::timeout(Duration::from_secs(5), async {
            while first.info().latest_output_bytes != 5 || neighbor.info().latest_output_bytes != 5
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();

        let (entered, parked) = tokio::sync::oneshot::channel();
        let (release, released) = mpsc::channel();
        *crate::mutex_lock(&owner.inner.diagnostics.worker_postlude) = Some(WorkerPostlude {
            run_id: first.id,
            entered,
            release: released,
        });
        first.stop().await.expect("reap the first original child");
        tokio::time::timeout(Duration::from_secs(2), parked)
            .await
            .unwrap()
            .unwrap();
        assert!(first.child_reaped());
        assert!(!first.native_control().unwrap().entry_retired());

        let receipt = neighbor
            .stop()
            .await
            .expect("neighbor retains its original Stop window");
        assert!(neighbor.child_reaped());
        assert!(matches!(
            receipt,
            ctxmux_protocol::ControlReceipt::Stop { .. }
        ));
        assert!(
            neighbor.is_running(),
            "the occupied finalize slot cannot be reused"
        );
        assert_eq!(
            ctxmux_client::replay_bytes(&neighbor.lock_owner(&neighbor.output).replay(0).chunks),
            b"READY"
        );
        release.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            while !first.terminal_visibility_ready() || !neighbor.terminal_visibility_ready() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn one_wake_sender_cannot_delay_another_runs_control() {
        let owner = NativeRunOwner::default();
        let command = "stty raw -echo; printf READY; exec /bin/cat";
        let stopping = spawn_actual_service_run(&owner, command, NativeWaitFailure::default());
        let neighbor = spawn_actual_service_run(&owner, command, NativeWaitFailure::default());
        tokio::time::timeout(Duration::from_secs(5), async {
            while stopping.info().latest_output_bytes < 5 || neighbor.info().latest_output_bytes < 5
            {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();

        let wake = owner.owner_wake();
        let (entered, ready) = tokio::sync::oneshot::channel();
        let (release, released) = std::sync::mpsc::channel();
        let holder = std::thread::spawn(move || {
            let _sender = crate::read_lock(&wake.inner.socket);
            entered.send(()).unwrap();
            released.recv().unwrap();
        });
        ready.await.unwrap();
        let mut stop = tokio::spawn({
            let run = Arc::clone(&stopping);
            async move { run.stop().await }
        });
        let mut input = tokio::spawn({
            let run = Arc::clone(&neighbor);
            async move { run.input(b"neighbor".to_vec()).await }
        });
        let completed = tokio::time::timeout(Duration::from_secs(2), async {
            while !stop.is_finished() || !input.is_finished() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .is_ok();
        release.send(()).unwrap();
        holder.join().unwrap();
        let stopped = (&mut stop).await.unwrap();
        (&mut input).await.unwrap().unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            while neighbor.info().latest_output_bytes < 13 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
        let captured = neighbor.lock_owner(&neighbor.output).replay(0);
        assert_eq!(
            ctxmux_client::replay_bytes(&captured.chunks),
            b"READYneighbor"
        );

        if let Err(failure) = stopped {
            assert_eq!(failure.disposition, CommandDisposition::NotApplied);
            stopping.stop().await.unwrap();
        }
        neighbor.stop().await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while !matches!(stopping.info().state, RunState::Exited { .. })
                || !matches!(neighbor.info().state, RunState::Exited { .. })
            {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("both original real children publish their terminal state");
        owner
            .shutdown(Instant::now() + Duration::from_secs(2))
            .unwrap();
        assert!(completed, "one wake sender blocked independent control");
    }

    #[test]
    fn full_wake_stream_keeps_the_endpoint_and_closed_peer_releases_it() {
        let (wake, mut reader) = super::OwnerWake::pair().unwrap();
        wake.wake_output();
        let output = reader.drain().unwrap();
        assert!(output.notified && !output.control);
        {
            let owner = crate::read_lock(&wake.inner.socket);
            let mut writer = owner.as_ref().unwrap();
            let buffer = [1; 4096];
            loop {
                match writer.write(&buffer) {
                    Ok(count) => assert!(count > 0),
                    Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
                    Err(error) => panic!("fill private wake stream: {error}"),
                }
            }
        }
        wake.wake();
        assert!(crate::read_lock(&wake.inner.socket).is_some());
        let control = reader.drain().unwrap();
        assert!(control.notified && control.control);
        assert!(!reader.drain().unwrap().notified);
        wake.wake_output();
        let mut byte = [0];
        reader.socket.read_exact(&mut byte).unwrap();
        assert_eq!(byte, [1]);
        // A parallel PTY spawn can hold a copy of the reader until exec.
        // Shut down the peer itself before releasing our descriptor.
        reader.socket.shutdown(std::net::Shutdown::Both).unwrap();
        drop(reader);

        std::thread::scope(|scope| {
            scope.spawn(|| wake.wake());
            scope.spawn(|| wake.wake());
        });
        assert!(crate::read_lock(&wake.inner.socket).is_none());
    }

    #[test]
    fn output_wake_refreshes_a_peer_skipped_before_the_funded_read() {
        let owner = NativeRunOwner::default();
        let commands = borrow_owner_commands(&owner);
        let (first, first_registration) = capture_actual_registration(
            &owner,
            &commands,
            "stty raw -echo; printf FIRST; exec /bin/cat",
        );
        let (peer, peer_registration) = capture_actual_registration(
            &owner,
            &commands,
            "stty raw -echo; printf PEER; exec /bin/cat",
        );
        let mut entries = [
            first_registration.into_entry(),
            peer_registration.into_entry(),
        ];
        let (wake, mut reader) = super::OwnerWake::pair().unwrap();
        let timeout = super::Timespec::try_from(Duration::from_secs(2)).unwrap();
        for entry in &entries {
            let mut fd = [super::PollFd::new(
                &entry.output.as_ref().unwrap().reader,
                super::PollFlags::IN,
            )];
            assert_eq!(super::poll(&mut fd, Some(&timeout)).unwrap(), 1);
            assert!(fd[0].revents().contains(super::PollFlags::IN));
        }
        entries[0].output.as_mut().unwrap().pause = Some(super::OutputPause::ReadableJournal);
        entries[1].output.as_mut().unwrap().pause = Some(super::OutputPause::Pressure);
        let held = first.lock_owner(&first.output);
        let diagnostics = super::OwnerDiagnostics::default();
        let signal_driven = super::AtomicBool::new(true);
        let resources = crate::ResourceLimits::DEFAULT;
        let mut descriptors = super::PollFdBuffer::default();
        let mut poll_turn = |entries: &mut [_]| {
            super::poll_outputs(
                entries,
                &mut reader,
                (&signal_driven, None),
                &diagnostics,
                resources,
                &mut descriptors,
                (Vec::new(), 0),
            )
            .unwrap()
        };
        std::thread::scope(|scope| {
            let (acquired, locked) = mpsc::sync_channel(0);
            let (release, released) = mpsc::sync_channel(0);
            let (refunded, notified) = mpsc::sync_channel(0);
            let release_wake = wake.clone();
            let blocked_peer = Arc::clone(&peer);
            scope.spawn(move || {
                let held = blocked_peer.lock_owner(&blocked_peer.output);
                acquired.send(()).unwrap();
                released.recv().unwrap();
                drop(held);
                release_wake.wake_output();
                refunded.send(()).unwrap();
            });
            locked.recv().unwrap();
            *crate::mutex_lock(&diagnostics.before_output_retry) = Some(Box::new(move || {
                release.send(()).unwrap();
                notified.recv().unwrap();
            }));
            let (done, finished) = mpsc::channel();
            let emergency_wake = wake.clone();
            scope.spawn(move || {
                // A lost refresh must fail this test instead of hanging it.
                if finished.recv_timeout(Duration::from_secs(2)).is_err() {
                    emergency_wake.wake();
                }
            });
            let ready = poll_turn(&mut entries);
            done.send(()).ok();
            assert!(
                !ready.lifecycle_due(),
                "output refresh must not drive lifecycle"
            );
            assert_eq!(ready.entries, [(false, false); 2]);
        });
        let mut ready = poll_turn(&mut entries);
        assert_eq!(ready.entries, [(false, false), (true, false)]);
        super::read_ready_outputs(&mut entries, &mut ready, resources, &mut 0, || Ok(false))
            .unwrap();
        assert_eq!(
            ctxmux_client::replay_bytes(&peer.lock_owner(&peer.output).replay(0).chunks),
            b"PEER"
        );
        drop(held);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn normal_exit_releases_native_descriptors_without_metadata_polling() {
        let owner = NativeRunOwner::default();
        let run =
            spawn_actual_service_run(&owner, "printf READY; exit 0", NativeWaitFailure::default());
        let Some(crate::RunControl::Native(control)) = &run.incarnation_control else {
            panic!("Native control");
        };
        let deadline = Instant::now() + Duration::from_secs(5);
        while control.master_raw_fd().is_some() {
            assert!(
                Instant::now() < deadline,
                "actual Entry Drop must release closed master"
            );
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert!(matches!(run.info().state, RunState::Exited { .. }));
        let bytes = run
            .lock_owner(&run.output)
            .replay(0)
            .chunks
            .into_iter()
            .flat_map(|chunk| chunk.data)
            .collect::<Vec<_>>();
        assert_eq!(bytes, b"READY");
        assert!(control.closed_quiescence_result().is_ok());
        owner
            .shutdown(Instant::now() + Duration::from_secs(2))
            .unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[allow(
        clippy::too_many_lines,
        reason = "one held-owner fixture proves the original Run waits, a second real Run serves, actual unlock wakes, and funded disconnect cancellation"
    )]
    async fn held_control_metadata_does_not_block_another_real_run_or_busy_poll() {
        let owner = NativeRunOwner::default();
        let slow = spawn_actual_service_run(
            &owner,
            "stty raw -echo; printf READY; exec /bin/cat",
            NativeWaitFailure::default(),
        );
        let healthy = spawn_actual_service_run(
            &owner,
            "stty raw -echo; printf READY; exec /bin/cat",
            NativeWaitFailure::default(),
        );
        let Some(crate::RunControl::Native(slow_control)) = &slow.incarnation_control else {
            panic!("Native control");
        };
        let Some(crate::RunControl::Native(healthy_control)) = &healthy.incarnation_control else {
            panic!("Native control");
        };
        let deadline = Instant::now() + Duration::from_secs(5);
        while slow.info().latest_output_bytes < 5 || healthy.info().latest_output_bytes < 5 {
            assert!(Instant::now() < deadline);
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        // No relay backstop may mask a missed cooperative unlock wake.
        owner.mark_signal_driven();
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let held_control = slow_control.clone();
        let holder = std::thread::spawn(move || {
            held_control.with_metadata(|_, _| {
                entered_tx.send(()).unwrap();
                release_rx.recv().unwrap();
            });
        });
        entered_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        owner.owner_wake().wake();
        // All commands below target the genuinely held Run, before effects.
        // They must return without consuming either Tokio worker or modifying
        // the queued bytes/geometry. A recoverable key cannot be declared new
        // until the owner has inspected its ledger.
        for failure in [
            slow_control
                .begin_input(b"must-not-apply".to_vec())
                .err()
                .unwrap(),
            slow_control.begin_stop().err().unwrap(),
            slow_control
                .begin_signal(ctxmux_protocol::RunSignal::Interrupt)
                .err()
                .unwrap(),
            slow_control
                .resize(ctxmux_protocol::TerminalSize { cols: 91, rows: 31 }, |_| {
                    panic!("busy resize must not publish or apply")
                })
                .err()
                .unwrap(),
        ] {
            assert_eq!(failure.error.code, ErrorCode::ControlBackpressure);
            assert_eq!(failure.disposition, CommandDisposition::NotApplied);
            assert_eq!(failure.confirmed_input_bytes, None);
        }
        let unresolved = slow_control
            .begin_recoverable_input(
                InputOperationKey::new("held-peer-unknown-key").unwrap(),
                0,
                b"never-replayed-while-busy".to_vec(),
            )
            .err()
            .unwrap();
        assert_eq!(unresolved.error.code, ErrorCode::ControlBackpressure);
        assert_eq!(unresolved.disposition, CommandDisposition::Unknown);
        assert_eq!(unresolved.confirmed_input_bytes, None);
        let waiting_control = slow_control.clone();
        let waiting = tokio::spawn(async move {
            waiting_control
                .begin_recoverable_input_async(
                    InputOperationKey::new("held-peer-actual-unlock").unwrap(),
                    0,
                    ctxmux_protocol::InputCursorPolicy::Exact,
                    b"slow-after-actual-unlock".to_vec(),
                )
                .await
                .unwrap()
                .resolve()
                .await
        });
        let cancelled_control = slow_control.clone();
        let cancelled = tokio::spawn(async move {
            cancelled_control
                .begin_input_async(b"cancelled-before-admission".to_vec())
                .await
        });
        tokio::task::yield_now().await;
        let data = b"healthy-under-control-pressure";
        let outcome = tokio::time::timeout(Duration::from_secs(2), async {
            healthy_control
                .begin_recoverable_input_async(
                    InputOperationKey::new("healthy-with-held-peer").unwrap(),
                    0,
                    ctxmux_protocol::InputCursorPolicy::Exact,
                    data.to_vec(),
                )
                .await?
                .resolve()
                .await
        })
        .await;
        // Always release the real held control before asserting, even on RED,
        // so a regression cannot leave an unjoinable owner or test child.
        if !matches!(&outcome, Ok(Ok(_))) {
            release_tx.send(()).unwrap();
            holder.join().unwrap();
            panic!("one held Run control prevented healthy Run input: {outcome:?}");
        }
        while healthy.info().latest_output_bytes < 5 + data.len() as u64 {
            assert!(Instant::now() < deadline);
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let bytes = healthy
            .lock_owner(&healthy.output)
            .replay(0)
            .chunks
            .into_iter()
            .flat_map(|chunk| chunk.data)
            .collect::<Vec<_>>();
        assert_eq!(&bytes[5..], data);
        tokio::time::sleep(Duration::from_millis(50)).await;
        let stable = owner.diagnostic_snapshot();
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(
            owner.diagnostic_snapshot().poll_returns,
            stable.poll_returns,
            "a held state mutex must not introduce timer or ready-fd busy polling"
        );
        assert!(
            !waiting.is_finished(),
            "same-Run request waits, without being rejected"
        );
        assert!(
            !cancelled.is_finished(),
            "unadmitted future remains cancellable"
        );
        cancelled.abort();
        assert!(cancelled.await.unwrap_err().is_cancelled());
        release_tx.send(()).unwrap();
        holder.join().unwrap();
        while owner.diagnostic_snapshot().lifecycle_probes <= stable.lifecycle_probes {
            assert!(
                Instant::now() < deadline,
                "actual unlock must wake the deferred owner without another request"
            );
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let receipt = tokio::time::timeout(Duration::from_secs(2), waiting)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(receipt.start_byte, 0);
        assert_eq!(receipt.end_byte, b"slow-after-actual-unlock".len() as u64);
        while slow.info().latest_output_bytes < 5 + receipt.end_byte {
            assert!(Instant::now() < deadline);
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let bytes = slow
            .lock_owner(&slow.output)
            .replay(0)
            .chunks
            .into_iter()
            .flat_map(|chunk| chunk.data)
            .collect::<Vec<_>>();
        assert_eq!(bytes, b"READYslow-after-actual-unlock");
        for control in [slow_control, healthy_control] {
            control
                .begin_stop()
                .unwrap()
                .resolve(Duration::from_secs(5))
                .await
                .unwrap();
        }
        owner
            .shutdown(Instant::now() + Duration::from_secs(2))
            .unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn real_partial_input_stop_fences_exact_prefix_and_never_reports_whole_success() {
        let owner = NativeRunOwner::default();
        let run = spawn_actual_service_run(
            &owner,
            "stty raw -echo; printf READY; exec /bin/sleep 30",
            NativeWaitFailure::default(),
        );
        let Some(crate::RunControl::Native(control)) = &run.incarnation_control else {
            panic!("Native control");
        };
        let deadline = Instant::now() + Duration::from_secs(5);
        while run.info().latest_output_bytes < 5 {
            assert!(Instant::now() < deadline);
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let data = vec![0x61; 128 * 1024 + 3];
        let first = control
            .begin_recoverable_input_async(
                InputOperationKey::new("partial-before-stop").unwrap(),
                0,
                ctxmux_protocol::InputCursorPolicy::Exact,
                data.clone(),
            )
            .await
            .unwrap();
        let second = control
            .begin_recoverable_input_async(
                InputOperationKey::new("unattempted-after-partial").unwrap(),
                data.len() as u64,
                ctxmux_protocol::InputCursorPolicy::Exact,
                vec![0x62; 17],
            )
            .await
            .unwrap();
        while !control.input_service().write_blocked
            || control.input_service().active_confirmed_bytes == 0
        {
            assert!(Instant::now() < deadline, "real PTY fills before Stop");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let earlier_confirmed = control.input_service().active_confirmed_bytes;
        assert!(earlier_confirmed < data.len());
        let (prefix_tx, prefix_rx) = std::sync::mpsc::channel();
        // Stop admission queues work; the physical fence may follow another
        // actual write. Observe the counter under that fence's owner lock.
        control.observe_stop_prefix_for_test(prefix_tx);
        let stop = control.begin_stop().unwrap();
        let confirmed = prefix_rx.recv_timeout(Duration::from_secs(3)).unwrap();
        assert!(confirmed >= earlier_confirmed && confirmed < data.len());
        let failure = tokio::time::timeout(Duration::from_secs(3), first.resolve())
            .await
            .unwrap()
            .unwrap_err();
        assert_eq!(failure.disposition, CommandDisposition::Unknown);
        assert_eq!(failure.confirmed_input_bytes, Some(confirmed));
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(3), second.resolve())
                .await
                .unwrap()
                .unwrap_err()
                .disposition,
            CommandDisposition::NotApplied
        );
        assert_eq!(control.input_service().completed_input_bytes, Some(0));
        assert_eq!(control.input_service().unsettled_request_bytes, 0);
        let retained = control
            .begin_recoverable_input(
                InputOperationKey::new("partial-before-stop").unwrap(),
                0,
                data,
            )
            .unwrap()
            .resolve()
            .await
            .unwrap_err();
        assert_eq!(
            retained, failure,
            "duplicate never replays a written prefix or guesses suffix delivery"
        );
        stop.resolve(Duration::from_secs(5)).await.unwrap();
        owner
            .shutdown(Instant::now() + Duration::from_secs(2))
            .unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[allow(
        clippy::too_many_lines,
        reason = "one causal owner-unwind fixture keeps both original child identities, unavailable service facts, exact input uncertainty, and retained authority together"
    )]
    async fn real_owner_unwind_publishes_unavailable_and_retains_both_actual_children() {
        use ctxmux_protocol::{
            NativeInputPhase, NativeOutputStatus, NativeOwnerStatus, NativeServiceFailure,
        };
        let owner = NativeRunOwner::default();
        let failure = NativeWaitFailure::default();
        let runs = (0..2)
            .map(|_| {
                spawn_actual_service_run(
                    &owner,
                    "stty raw -echo; printf READY; exec /bin/sleep 30",
                    failure.clone(),
                )
            })
            .collect::<Vec<_>>();
        let deadline = Instant::now() + Duration::from_secs(5);
        while runs.iter().any(|run| run.info().latest_output_bytes < 5) {
            assert!(Instant::now() < deadline);
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let ids = runs
            .iter()
            .map(|run| (run.id, run.info().pid.unwrap()))
            .collect::<Vec<_>>();
        assert_ne!(ids[0], ids[1]);
        let controls = runs
            .iter()
            .map(|run| match &run.incarnation_control {
                Some(crate::RunControl::Native(control)) => control.clone(),
                _ => panic!("Native control"),
            })
            .collect::<Vec<_>>();
        let data = vec![0x61; 128 * 1024 + 3];
        let pending = controls[1]
            .begin_recoverable_input(InputOperationKey::new("unwind-partial").unwrap(), 0, data)
            .unwrap();
        while !controls[1].input_service().write_blocked
            || controls[1].input_service().active_confirmed_bytes == 0
        {
            assert!(Instant::now() < deadline);
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let earlier_confirmed = controls[1].input_service().active_confirmed_bytes;
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let held = controls[0].clone();
        let holder = std::thread::spawn(move || {
            held.with_metadata(|_, _| {
                entered_tx.send(()).unwrap();
                release_rx.recv().unwrap();
            });
        });
        entered_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        let commands = {
            let state = crate::mutex_lock(&owner.inner.state);
            let super::OwnerState::Running { commands, .. } = &*state else {
                panic!("live owner");
            };
            commands.clone()
        };
        owner.owner_wake().wake();
        // The sampled EAGAIN prefix can grow before the owner retires.
        // Read its exact final prefix on the physical completion boundary,
        // before settlement clears active state, with no intervening I/O turn.
        let (prefix_tx, prefix_rx) = mpsc::channel();
        let input = controls[1].clone();
        *crate::mutex_lock(&owner.inner.diagnostics.before_completion) =
            Some(Box::new(move || {
                prefix_tx
                    .send(input.input_service().active_confirmed_bytes)
                    .unwrap();
            }));
        commands.send(super::OwnerCommand::UnwindForTest).unwrap();
        owner.owner_wake().wake();
        let confirmed = prefix_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        assert!(confirmed >= earlier_confirmed);
        drop(commands);
        let completed_while_busy = tokio::time::timeout(Duration::from_secs(2), async {
            while !owner.inner.completion_finished.load(Ordering::Acquire) {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await;
        // Completion and public failure facts must be independent of one held
        // control. Release this test holder before a RED assertion as cleanup.
        if completed_while_busy.is_err() {
            release_tx.send(()).unwrap();
            holder.join().unwrap();
            panic!("held peer control blocked owner completion and other Run faults");
        }
        for run in &runs {
            let service = run.native_service.as_ref().unwrap().snapshot();
            assert_eq!(
                service.owner,
                NativeOwnerStatus::Stopped {
                    reason: NativeServiceFailure::OwnerUnwound
                }
            );
            assert_eq!(
                service.input.phase,
                NativeInputPhase::Unavailable {
                    reason: NativeServiceFailure::OwnerUnwound
                }
            );
        }
        assert!(controls[0].begin_input(b"not-sent".to_vec()).is_err());
        assert!(controls[0].begin_stop().is_err());
        let busy_recoverable = controls[0]
            .begin_recoverable_input(
                InputOperationKey::new("busy-unknown-ledger").unwrap(),
                0,
                vec![1],
            )
            .unwrap_err();
        assert_eq!(busy_recoverable.disposition, CommandDisposition::Unknown);
        assert_eq!(busy_recoverable.confirmed_input_bytes, None);
        let unsettled = tokio::time::timeout(Duration::from_secs(2), pending.resolve())
            .await
            .unwrap()
            .unwrap_err();
        assert_eq!(unsettled.disposition, CommandDisposition::Unknown);
        assert_eq!(unsettled.confirmed_input_bytes, Some(confirmed));
        release_tx.send(()).unwrap();
        holder.join().unwrap();
        assert_eq!(
            *crate::mutex_lock(&owner.inner.completion),
            Some(NativeServiceFailure::OwnerUnwound)
        );
        assert!(owner.ensure_running().is_err());
        assert!(
            failure.incarnation_failure.message().is_none(),
            "owner unwind is not a fabricated waitid failure"
        );
        for (index, run) in runs.iter().enumerate() {
            let info = run.info();
            assert_eq!((info.id, info.pid.unwrap()), ids[index]);
            assert!(
                info.state.is_running(),
                "no child lifecycle event is invented"
            );
            let service = info.native_service.unwrap();
            assert_eq!(
                service.owner,
                NativeOwnerStatus::Stopped {
                    reason: NativeServiceFailure::OwnerUnwound
                }
            );
            assert_eq!(
                service.output,
                NativeOutputStatus::Unavailable {
                    reason: NativeServiceFailure::OwnerUnwound
                }
            );
            assert_eq!(
                service.input.phase,
                NativeInputPhase::Unavailable {
                    reason: NativeServiceFailure::OwnerUnwound
                }
            );
            let Some(crate::RunControl::Native(control)) = &run.incarnation_control else {
                panic!("Native control");
            };
            assert!(control.retains_failed_child());
            assert!(control.wait_authority_failure().is_none());
            assert!(control.begin_input(b"not-sent".to_vec()).is_err());
            assert!(control.begin_stop().is_err());
            assert!(owner.handoff_ready(info.id).is_err());
            let mut session = NativeSession::from_child_pid(ids[index].1).unwrap();
            assert!(
                !session.leader_is_terminal().unwrap(),
                "actual child survives owner unwind"
            );
            // Explicit cleanup of test-created children only, using their actual
            // retained holder; production completion above performs no Stop.
            control
                .cleanup_retained_owner_child_for_test(&mut session)
                .unwrap();
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[allow(
        clippy::too_many_lines,
        reason = "one causal owner-unwind fixture keeps both original child identities, unavailable service facts, exact input uncertainty, and retained authority together"
    )]
    async fn real_owner_completion_publishes_before_producer_release() {
        use ctxmux_protocol::{
            NativeInputPhase, NativeOutputStatus, NativeOwnerStatus, NativeServiceFailure,
        };
        let owner = NativeRunOwner::default();
        let failure = NativeWaitFailure::default();
        let runs = (0..2)
            .map(|_| {
                spawn_actual_service_run(
                    &owner,
                    "stty raw -echo; printf READY; exec /bin/sleep 30",
                    failure.clone(),
                )
            })
            .collect::<Vec<_>>();
        let deadline = Instant::now() + Duration::from_secs(5);
        while runs.iter().any(|run| run.info().latest_output_bytes < 5) {
            assert!(Instant::now() < deadline);
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let ids = runs
            .iter()
            .map(|run| (run.id, run.info().pid.unwrap()))
            .collect::<Vec<_>>();
        assert_ne!(ids[0], ids[1]);
        let controls = runs
            .iter()
            .map(|run| match &run.incarnation_control {
                Some(crate::RunControl::Native(control)) => control.clone(),
                _ => panic!("Native control"),
            })
            .collect::<Vec<_>>();
        let data = vec![0x61; 128 * 1024 + 3];
        let pending = controls[1]
            .begin_recoverable_input(InputOperationKey::new("unwind-partial").unwrap(), 0, data)
            .unwrap();
        while !controls[1].input_service().write_blocked
            || controls[1].input_service().active_confirmed_bytes == 0
        {
            assert!(Instant::now() < deadline);
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let earlier_confirmed = controls[1].input_service().active_confirmed_bytes;
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let held = controls[0].clone();
        let holder = std::thread::spawn(move || {
            held.with_metadata(|_, _| {
                entered_tx.send(()).unwrap();
                release_rx.recv().unwrap();
            });
        });
        entered_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        let commands = {
            let state = crate::mutex_lock(&owner.inner.state);
            let super::OwnerState::Running { commands, .. } = &*state else {
                panic!("live owner");
            };
            commands.clone()
        };
        owner.owner_wake().wake();
        // The sampled EAGAIN prefix can grow before the owner retires.
        // Read its exact final prefix on the physical completion boundary,
        // before settlement clears active state, with no intervening I/O turn.
        let (prefix_tx, prefix_rx) = mpsc::channel();
        let input = controls[1].clone();
        *crate::mutex_lock(&owner.inner.diagnostics.before_completion) =
            Some(Box::new(move || {
                prefix_tx
                    .send(input.input_service().active_confirmed_bytes)
                    .unwrap();
            }));
        commands.send(super::OwnerCommand::UnwindForTest).unwrap();
        owner.owner_wake().wake();

        let confirmed = prefix_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        assert!(confirmed >= earlier_confirmed);

        // A borrowed producer can be descheduled before its send or reply.
        // Existing Runs need real failure facts before that producer retires.
        let before_release = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let facts = runs
                    .iter()
                    .map(|run| run.native_service.as_ref().unwrap().snapshot())
                    .collect::<Vec<_>>();
                if facts
                    .iter()
                    .all(|fact| matches!(fact.owner, NativeOwnerStatus::Stopped { .. }))
                {
                    return facts;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await;
        let captured_before_release = runs
            .iter()
            .map(|run| run.native_service.as_ref().unwrap().snapshot())
            .collect::<Vec<_>>();
        println!(
            "{}",
            serde_json::json!({
                "completion_before_release": *crate::mutex_lock(&owner.inner.completion),
                "service_before_release": captured_before_release,
                "service_progress_before_release": before_release.is_ok()
            })
        );
        let mut pending_result = Box::pin(pending.resolve());
        let settled_before_release =
            tokio::time::timeout(Duration::from_secs(2), &mut pending_result).await;
        let refused_before_release = controls[1].begin_input(b"must-refuse".to_vec()).is_err();
        println!(
            "{}",
            serde_json::json!({
                "input_settled_before_release": settled_before_release.is_ok(),
                "new_input_refused_before_release": refused_before_release
            })
        );
        // Release the producer and finish exact fixture cleanup before asserting
        // RED; an assertion must never abandon either private child.
        drop(commands);
        let completed_while_busy = tokio::time::timeout(Duration::from_secs(2), async {
            while !owner.inner.completion_finished.load(Ordering::Acquire) {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await;
        if completed_while_busy.is_err() {
            release_tx.send(()).unwrap();
            holder.join().unwrap();
            panic!("held peer control blocked owner completion and other Run faults");
        }
        for run in &runs {
            let service = run.native_service.as_ref().unwrap().snapshot();
            assert_eq!(
                service.owner,
                NativeOwnerStatus::Stopped {
                    reason: NativeServiceFailure::OwnerUnwound
                }
            );
            assert_eq!(
                service.input.phase,
                NativeInputPhase::Unavailable {
                    reason: NativeServiceFailure::OwnerUnwound
                }
            );
        }
        assert!(controls[0].begin_input(b"not-sent".to_vec()).is_err());
        assert!(controls[0].begin_stop().is_err());
        let busy_recoverable = controls[0]
            .begin_recoverable_input(
                InputOperationKey::new("busy-unknown-ledger").unwrap(),
                0,
                vec![1],
            )
            .unwrap_err();
        assert_eq!(busy_recoverable.disposition, CommandDisposition::Unknown);
        assert_eq!(busy_recoverable.confirmed_input_bytes, None);
        let was_settled_before_release = settled_before_release.is_ok();
        let unsettled = match settled_before_release {
            Ok(result) => result.unwrap_err(),
            Err(_) => tokio::time::timeout(Duration::from_secs(2), pending_result)
                .await
                .unwrap()
                .unwrap_err(),
        };
        assert_eq!(unsettled.disposition, CommandDisposition::Unknown);
        assert_eq!(unsettled.confirmed_input_bytes, Some(confirmed));
        release_tx.send(()).unwrap();
        holder.join().unwrap();
        assert_eq!(
            *crate::mutex_lock(&owner.inner.completion),
            Some(NativeServiceFailure::OwnerUnwound)
        );
        assert!(owner.ensure_running().is_err());
        assert!(
            failure.incarnation_failure.message().is_none(),
            "owner unwind is not a fabricated waitid failure"
        );
        for (index, run) in runs.iter().enumerate() {
            let info = run.info();
            assert_eq!((info.id, info.pid.unwrap()), ids[index]);
            assert!(
                info.state.is_running(),
                "no child lifecycle event is invented"
            );
            let service = info.native_service.unwrap();
            assert_eq!(
                service.owner,
                NativeOwnerStatus::Stopped {
                    reason: NativeServiceFailure::OwnerUnwound
                }
            );
            assert_eq!(
                service.output,
                NativeOutputStatus::Unavailable {
                    reason: NativeServiceFailure::OwnerUnwound
                }
            );
            assert_eq!(
                service.input.phase,
                NativeInputPhase::Unavailable {
                    reason: NativeServiceFailure::OwnerUnwound
                }
            );
            let Some(crate::RunControl::Native(control)) = &run.incarnation_control else {
                panic!("Native control");
            };
            assert!(control.retains_failed_child());
            assert!(control.wait_authority_failure().is_none());
            assert!(control.begin_input(b"not-sent".to_vec()).is_err());
            assert!(control.begin_stop().is_err());
            assert!(owner.handoff_ready(info.id).is_err());
            let mut session = NativeSession::from_child_pid(ids[index].1).unwrap();
            assert!(
                !session.leader_is_terminal().unwrap(),
                "actual child survives owner unwind"
            );
            // Explicit cleanup of test-created children only, using their actual
            // retained holder; production completion above performs no Stop.
            control
                .cleanup_retained_owner_child_for_test(&mut session)
                .unwrap();
        }
        println!(
            "{}",
            serde_json::json!({"actual_private_children_cleaned": 2,
            "confirmed_prefix": confirmed, "retained_failure": unsettled})
        );
        assert!(
            before_release.is_ok(),
            "existing public service facts waited for a borrowed producer to retire"
        );
        assert!(
            was_settled_before_release,
            "original partial result waited for producer release"
        );
        assert!(
            refused_before_release,
            "failed owner still admitted input before producer release"
        );
        for facts in captured_before_release {
            assert_eq!(
                facts.owner,
                NativeOwnerStatus::Stopped {
                    reason: NativeServiceFailure::OwnerUnwound
                }
            );
            assert_eq!(
                facts.output,
                NativeOutputStatus::Unavailable {
                    reason: NativeServiceFailure::OwnerUnwound
                }
            );
            assert_eq!(
                facts.input.phase,
                NativeInputPhase::Unavailable {
                    reason: NativeServiceFailure::OwnerUnwound
                }
            );
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[allow(
        clippy::too_many_lines,
        reason = "one real ten-Run fixture preserves every original blocked input and validates healthy input, output, CtrlC, FIFO completion, and funded recovery"
    )]
    async fn real_blocked_ptys_preserve_fifo_and_serve_another_run_without_input_workers() {
        use crate::{
            NativeSpawnConfig, PersistenceMode, RetentionBudget, TerminalPublicationOwner,
            native_control::InputDrainGate, qualification_stats::QualificationStats,
        };
        use ctxmux_protocol::{AppliedInputRange, RunSpec};

        // Nine blocked PTYs exceed the old eight blocking-worker slots. These
        // are a held-out regression population, not a product Run ceiling.
        const BLOCKED_RUNS: usize = 9;
        const FIRST_BYTES: usize = 128 * 1024 + 3;
        const SECOND_BYTES: usize = 257;
        let directory = tempfile::tempdir().unwrap();
        let owner = NativeRunOwner::default();
        let gate = InputDrainGate::default();
        let stats = QualificationStats::default();
        let retention_budget = RetentionBudget::production();
        let mut fixtures = Vec::new();
        for index in 0..=BLOCKED_RUNS {
            let fifo = directory.path().join(format!("read-gate-{index}"));
            let args = if index < BLOCKED_RUNS {
                assert!(
                    std::process::Command::new("mkfifo")
                        .arg(&fifo)
                        .status()
                        .unwrap()
                        .success()
                );
                vec!["-c".to_owned(),
                    r#"stty raw -echo; printf READY; IFS= read -r gate < "$1"; dd bs=1 count="$2" 2>/dev/null"#.to_owned(),
                    "read-gated-pty".to_owned(), fifo.to_string_lossy().into_owned(),
                    (FIRST_BYTES + SECOND_BYTES).to_string()]
            } else {
                vec![
                    "-c".to_owned(),
                    "stty -echo; printf READY; exec /bin/cat".to_owned(),
                ]
            };
            let run = Run::spawn_with_hooks(
                NativeSpawnConfig {
                    clipboard_key: None,
                    id: RunId::new(),
                    spec: RunSpec {
                        program: "/bin/sh".to_owned(),
                        args,
                        cwd: None,
                        env: std::collections::BTreeMap::default(),
                        initial_size: TerminalSize::default(),
                        declared_inputs: Vec::new(),
                        terminal_replies: None,
                    },
                    lineage: None,
                    persistence_mode: PersistenceMode::MemoryOnly,
                    input_drains: gate.clone(),
                    native_runs: owner.clone(),
                    terminal_publications: TerminalPublicationOwner::default(),
                    wait_failure: NativeWaitFailure::default(),
                    qualification_stats: stats.clone(),
                    retention_budget: retention_budget.clone(),
                },
                |run| run,
                |_, _| Ok(()),
                || {},
            )
            .unwrap();
            let Some(crate::RunControl::Native(control)) = &run.incarnation_control else {
                panic!("actual Native control");
            };
            let control = control.clone();
            assert!(run.info().pid.is_some());
            fixtures.push((run, control, fifo));
        }
        let deadline = Instant::now() + Duration::from_secs(15);
        while fixtures
            .iter()
            .any(|(run, ..)| run.info().latest_output_bytes < 5)
        {
            assert!(
                Instant::now() < deadline,
                "real children complete terminal setup"
            );
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let first = (0..FIRST_BYTES)
            .map(|index| u8::try_from(index % 251).unwrap())
            .collect::<Vec<_>>();
        let second = vec![0xfa; SECOND_BYTES];
        let mut pending = Vec::new();
        for (_, control, ..) in fixtures.iter().take(BLOCKED_RUNS) {
            let one = control
                .begin_recoverable_input_async(
                    InputOperationKey::new("blocked-first").unwrap(),
                    0,
                    ctxmux_protocol::InputCursorPolicy::Exact,
                    first.clone(),
                )
                .await
                .unwrap();
            let two = control
                .begin_recoverable_input_async(
                    InputOperationKey::new("blocked-second").unwrap(),
                    FIRST_BYTES as u64,
                    ctxmux_protocol::InputCursorPolicy::Exact,
                    second.clone(),
                )
                .await
                .unwrap();
            pending.push((one, two));
        }
        while fixtures.iter().take(BLOCKED_RUNS).any(|(_, control, ..)| {
            let input = control.input_service();
            !input.write_blocked || input.active_confirmed_bytes == 0
        }) {
            assert!(
                Instant::now() < deadline,
                "each actual non-reading PTY reaches kernel write pressure"
            );
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        for (_, control, ..) in fixtures.iter().take(BLOCKED_RUNS) {
            let input = control.input_service();
            assert_eq!(input.unsettled_commands, 2);
            assert_eq!(input.unsettled_request_bytes, FIRST_BYTES + SECOND_BYTES);
            assert_eq!(input.completed_input_bytes, Some(0));
            assert!(input.active_confirmed_bytes < FIRST_BYTES);
            assert!(
                control.handoff_input_state().is_err(),
                "partial input cannot be handed off as completed"
            );
        }
        let (healthy, healthy_control, ..) = &fixtures[BLOCKED_RUNS];
        let healthy_data = b"healthy-input\n";
        let range = tokio::time::timeout(Duration::from_secs(3), async {
            healthy_control
                .begin_recoverable_input_async(
                    InputOperationKey::new("healthy-input").unwrap(),
                    0,
                    ctxmux_protocol::InputCursorPolicy::Exact,
                    healthy_data.to_vec(),
                )
                .await
                .unwrap()
                .resolve()
                .await
        })
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            range,
            AppliedInputRange {
                start_byte: 0,
                end_byte: healthy_data.len() as u64
            }
        );
        while healthy.info().latest_output_bytes < 5 + b"healthy-input\r\n".len() as u64 {
            assert!(
                Instant::now() < deadline,
                "healthy Run output continues under unrelated PTY pressure"
            );
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let healthy_output = healthy
            .lock_owner(&healthy.output)
            .replay(0)
            .chunks
            .into_iter()
            .flat_map(|chunk| chunk.data)
            .collect::<Vec<_>>();
        assert_eq!(healthy_output, b"READYhealthy-input\r\n");
        let ctrlc = tokio::time::timeout(Duration::from_secs(3), async {
            healthy_control
                .begin_recoverable_input_async(
                    InputOperationKey::new("healthy-ctrl-c").unwrap(),
                    healthy_data.len() as u64,
                    ctxmux_protocol::InputCursorPolicy::Exact,
                    vec![3],
                )
                .await
                .unwrap()
                .resolve()
                .await
        })
        .await
        .unwrap()
        .unwrap();
        assert_eq!(ctrlc.start_byte, healthy_data.len() as u64);
        assert_eq!(ctrlc.end_byte, healthy_data.len() as u64 + 1);
        while healthy.info().state.is_running() {
            assert!(
                Instant::now() < deadline,
                "actual terminal Ctrl+C reaches healthy child"
            );
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        // Release every original blocked child. No request is dropped or
        // reduced to obtain fairness; verify both completion ranges and bytes.
        for (_, _, fifo) in fixtures.iter().take(BLOCKED_RUNS) {
            std::fs::write(fifo, b"read-now\n").unwrap();
        }
        let mut expected = b"READY".to_vec();
        expected.extend_from_slice(&first);
        expected.extend_from_slice(&second);
        for (index, (one, two)) in pending.into_iter().enumerate() {
            let one = tokio::time::timeout(Duration::from_secs(15), one.resolve())
                .await
                .unwrap()
                .unwrap();
            let two = tokio::time::timeout(Duration::from_secs(15), two.resolve())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                one,
                AppliedInputRange {
                    start_byte: 0,
                    end_byte: FIRST_BYTES as u64
                }
            );
            assert_eq!(
                two,
                AppliedInputRange {
                    start_byte: FIRST_BYTES as u64,
                    end_byte: (FIRST_BYTES + SECOND_BYTES) as u64
                }
            );
            let (run, control, ..) = &fixtures[index];
            let output_deadline = Instant::now() + Duration::from_secs(15);
            while run.info().latest_output_bytes < expected.len() as u64
                || run.info().state.is_running()
            {
                assert!(
                    Instant::now() < output_deadline,
                    "released child completes original exact byte workload"
                );
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            let actual = run
                .lock_owner(&run.output)
                .replay(0)
                .chunks
                .into_iter()
                .flat_map(|chunk| chunk.data)
                .collect::<Vec<_>>();
            assert_eq!(
                actual, expected,
                "PTY bytes preserve FIFO and binary contents"
            );
            assert_eq!(
                control.input_service().completed_input_bytes,
                Some((FIRST_BYTES + SECOND_BYTES) as u64)
            );
            assert_eq!(control.input_service().unsettled_request_bytes, 0);
        }
        owner
            .shutdown(Instant::now() + Duration::from_secs(2))
            .unwrap();
    }

    #[test]
    fn queued_cleanup_shutdown_is_bounded_and_retains_authority() {
        let owner = NativeRunOwner::default();
        let admission = owner.cleanup_admission();
        let permits = (0..8)
            .map(|_| admission.try_acquire().expect("fill cleanup admission"))
            .collect::<Vec<_>>();
        let failure = NativeWaitFailure::default();
        let id = RunId::new();
        let (control, run) = test_run(&owner, id, failure.clone());
        owner
            .register_for_test(
                &run,
                Box::new(WatchingChild),
                watching_session(Arc::new(AtomicUsize::new(0))),
                control.clone(),
                failure,
                || {},
            )
            .map_err(|error| error.into_parts().0)
            .expect("register queued cleanup fixture");
        control
            .cleanup_unpublished()
            .expect("queue unpublished cleanup behind full admission");
        std::thread::sleep(Duration::from_millis(30));
        let started = Instant::now();
        owner
            .shutdown(Instant::now() + Duration::from_secs(1))
            .expect("queued owner observes shutdown wake");
        assert!(started.elapsed() < Duration::from_millis(250));
        assert!(control.retains_failed_child());
        drop(permits);
    }

    #[test]
    fn noisy_output_does_not_multiply_wait_probes_by_chunk_and_run() {
        const RUNS: usize = 128;
        const OUTPUT_BYTES: usize = 2 * 1024 * 1024;

        let owner = NativeRunOwner::default();
        let probes = Arc::new(AtomicUsize::new(0));
        let mut runs = Vec::with_capacity(RUNS);
        let mut noisy_writer = None;
        for index in 0..RUNS {
            let failure = NativeWaitFailure::default();
            let id = RunId::new();
            let (control, run) = test_run(&owner, id, failure.clone());
            let reader = if index == 0 {
                let (reader, writer) = UnixStream::pair().expect("create noisy PTY surrogate");
                noisy_writer = Some(writer);
                let reader: OwnedFd = reader.into();
                std::fs::File::from(reader)
            } else {
                std::fs::File::open("/dev/null").expect("open quiet reader")
            };
            owner
                .register_for_test_with_reader(
                    &run,
                    reader,
                    Box::new(WatchingChild),
                    watching_session(Arc::clone(&probes)),
                    control,
                    failure,
                    || {},
                )
                .map_err(|error| error.into_parts().0)
                .expect("register production pacing fixture");
            runs.push(run);
        }

        let baseline = owner.diagnostic_snapshot();
        let baseline_probes = probes.load(Ordering::Acquire);
        let mut writer = noisy_writer.expect("retain noisy writer");
        let producer = std::thread::spawn(move || {
            writer
                .write_all(&vec![7; OUTPUT_BYTES])
                .expect("write hostile output");
        });
        let deadline = Instant::now() + Duration::from_secs(4);
        while runs[0].info().latest_output_bytes < OUTPUT_BYTES as u64 {
            assert!(
                Instant::now() < deadline,
                "owner did not drain hostile output"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
        producer.join().expect("join hostile output producer");
        let after = owner.diagnostic_snapshot();
        let lifecycle_ticks = after.lifecycle_probes - baseline.lifecycle_probes;
        let probe_calls = probes.load(Ordering::Acquire) - baseline_probes;
        assert!(
            lifecycle_ticks < 128,
            "lifecycle polling followed output chunks"
        );
        assert!(
            probe_calls <= lifecycle_ticks.saturating_add(1) * RUNS,
            "one output chunk triggered more than one complete lifecycle pass"
        );
    }

    #[test]
    fn idle_watched_runs_do_not_arm_the_timed_sweep() {
        // The measured cost was one waitid peek per watched Run every 20 ms. With
        // exit detection moved to the process-wide SIGCHLD relay (modelled here by
        // the absence of any wake), an idle watched Run must arm neither a timed
        // lifecycle pass nor a terminal peek, and the owner must sit blocked in
        // poll rather than spin — the wakeup no longer scales with Run count.
        const RUNS: usize = 128;

        let owner = NativeRunOwner::default();
        // Model the production configuration: `serve` marks the owner
        // signal-driven, which sheds the timed backstop. Without this the owner
        // would (correctly) keep the 20 ms backstop and this test would measure
        // the fallback path, not the event path it means to pin.
        owner.mark_signal_driven();
        let probes = Arc::new(AtomicUsize::new(0));
        let mut runs = Vec::with_capacity(RUNS);
        for _ in 0..RUNS {
            let failure = NativeWaitFailure::default();
            let id = RunId::new();
            let (control, run) = test_run(&owner, id, failure.clone());
            owner
                .register_for_test(
                    &run,
                    Box::new(WatchingChild),
                    watching_session(Arc::clone(&probes)),
                    control,
                    failure,
                    || {},
                )
                .map_err(|error| error.into_parts().0)
                .expect("register idle watched fixture");
            runs.push(run);
        }

        // Registration is counted before its lifecycle pass. The final control
        // wake and the /dev/null EOFs must drain before the idle observation.
        let (observe, idle_poll) = mpsc::channel();
        {
            let mut observer = crate::mutex_lock(&owner.inner.diagnostics.idle_poll_observer);
            *observer = Some(observe);
            // Keep publication and the wake ordered against the poll observer.
            owner.owner_wake().wake();
        }
        assert!(
            idle_poll
                .recv_timeout(Duration::from_secs(2))
                .expect("owner reached poll after draining registration work"),
            "the idle poll must have no timeout"
        );
        let baseline = owner.diagnostic_snapshot();
        assert_eq!(baseline.registrations, RUNS);
        let baseline_probes = probes.load(Ordering::Acquire);
        std::thread::sleep(Duration::from_millis(400));
        let after = owner.diagnostic_snapshot();

        assert_eq!(
            probes.load(Ordering::Acquire) - baseline_probes,
            0,
            "an idle watched Run ran a terminal peek without any exit readiness"
        );
        // The old sweep would run about 20 passes and peek about 2,500 times
        // in 400 ms. Keep the poll-return bound as a separate check for spin.
        assert!(
            after.poll_returns - baseline.poll_returns <= 2,
            "idle watched owner is not blocked in poll: {} extra poll returns",
            after.poll_returns - baseline.poll_returns
        );
        assert!(
            after.lifecycle_probes - baseline.lifecycle_probes <= 2,
            "idle watched owner ran timed lifecycle passes: {} extra",
            after.lifecycle_probes - baseline.lifecycle_probes
        );

        owner
            .shutdown(Instant::now() + Duration::from_secs(1))
            .expect("shut down idle watched owner");
    }

    fn start_wake_fixture() -> (Box<dyn Child + Send + Sync>, std::fs::File) {
        use portable_pty::{CommandBuilder, PtySize, native_pty_system};

        let pair = native_pty_system()
            .openpty(PtySize {
                rows: 24,
                cols: 80,
                pixel_width: 0,
                pixel_height: 0,
            })
            .expect("open the wake fixture's actual PTY");
        let mut io = std::fs::File::from(
            ctxmux_inherited_fd::duplicate_nonblocking_cloexec(
                pair.master.as_raw_fd().expect("fixture has a PTY master"),
            )
            .expect("duplicate the fixture's master endpoint"),
        );
        let mut command = CommandBuilder::new(ctxmux_test_support::fixture_executable());
        command.arg("--pty-exit-after-release");
        let mut child = pair
            .slave
            .spawn_command(command)
            .expect("spawn the wake fixture");
        drop(pair.slave);

        // The fixture emits R when reading from the initialized PTY is safe.
        let deadline = Instant::now() + Duration::from_secs(2);
        let mut ready = [0];
        loop {
            match io.read(&mut ready) {
                Ok(1) if ready[0] == b'R' => return (child, io),
                Err(error)
                    if matches!(
                        error.kind(),
                        io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                    ) && Instant::now() < deadline =>
                {
                    std::thread::sleep(Duration::from_millis(1));
                }
                observed => {
                    let _ = child.kill();
                    let _ = child.wait();
                    panic!("wake fixture did not publish readiness: {observed:?}, {ready:?}");
                }
            }
        }
    }

    #[test]
    fn a_wake_after_exit_detects_it_through_the_peek_then_reap_path() {
        use ctxmux_protocol::NativeOutputStatus;
        use rustix::process::{Pid, WaitId, WaitIdOptions, waitid};

        let owner = NativeRunOwner::default();
        // Only this owner has no SIGCHLD relay. A control test supplies its one
        // wake after proving the real child has exited and is still waitable.
        owner.mark_signal_driven();
        let (child, mut fixture) = start_wake_fixture();
        let pid = child
            .process_id()
            .expect("the fixture has an owned child PID");
        let session = NativeSession::from_child_pid(pid).expect("session from the actual child");
        let observer =
            NativeSession::from_child_pid(pid).expect("observe the same child without reaping");
        let failure = NativeWaitFailure::default();
        let (control, run) = test_run(&owner, RunId::new(), failure.clone());
        // The test owns the PTY master only to release the fixture without
        // adding an input-command wake to the owner's output-free event path.
        owner
            .register_for_test(&run, child, session, control, failure, || {})
            .map_err(|error| error.into_parts().0)
            .expect("register the real session and reap authority");
        let deadline = Instant::now() + Duration::from_secs(2);
        while !run
            .info()
            .native_service
            .is_some_and(|service| matches!(service.output, NativeOutputStatus::Closed {}))
        {
            assert!(
                Instant::now() < deadline,
                "owner drained the registration's EOF"
            );
            std::thread::sleep(Duration::from_millis(1));
        }

        let settled_probes = owner.diagnostic_snapshot().lifecycle_probes;
        std::thread::sleep(Duration::from_millis(200));
        assert_eq!(
            owner.diagnostic_snapshot().lifecycle_probes,
            settled_probes,
            "without a wake the owner's lifecycle sweep must stay idle"
        );

        fixture
            .write_all(b"ready\n")
            .expect("release the real child");
        let deadline = Instant::now() + Duration::from_secs(2);
        while !observer
            .leader_is_terminal()
            .expect("the original child stays waitable")
        {
            assert!(
                Instant::now() < deadline,
                "the released fixture did not exit"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
        assert!(
            run.info().state.is_running(),
            "Run exit was published before the wake"
        );
        owner.owner_wake().wake();

        let deadline = Instant::now() + Duration::from_secs(2);
        while run.info().state.is_running() {
            assert!(
                Instant::now() < deadline,
                "a wake after exit did not drive terminal detection"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
        assert!(matches!(
            run.info().state,
            ctxmux_protocol::RunState::Exited {
                code: 0,
                signal: None
            }
        ));
        assert!(owner.diagnostic_snapshot().lifecycle_probes > settled_probes);
        let child = Pid::from_raw(i32::try_from(pid).unwrap()).unwrap();
        assert!(
            matches!(
                waitid(
                    WaitId::Pid(child),
                    WaitIdOptions::EXITED | WaitIdOptions::NOHANG | WaitIdOptions::NOWAIT
                ),
                Err(rustix::io::Errno::CHILD)
            ),
            "the Native owner must reap the actual child before publication"
        );

        owner
            .shutdown(Instant::now() + Duration::from_secs(1))
            .expect("shut down owner after event-driven exit");
    }

    #[test]
    #[allow(
        clippy::too_many_lines,
        reason = "one real two-child handoff fixture verifies original identities and live descriptor ownership before and after extract"
    )]
    fn extract_for_handoff_returns_live_descriptors_and_leaves_children_running() {
        use std::{collections::HashSet, process::Command};

        use portable_pty::{CommandBuilder, PtySize, native_pty_system};

        use crate::native_control::InputDrainGate;

        let owner = NativeRunOwner::default();
        let mut expected_run_ids = Vec::new();
        let mut pids = Vec::new();
        let mut runs = Vec::new();
        // Keep the slave ends alive so the real pty pairs are not torn down.
        let mut slaves = Vec::new();

        for _ in 0..2 {
            let id = RunId::new();
            let failure = NativeWaitFailure::default();
            let pair = native_pty_system()
                .openpty(PtySize {
                    rows: 24,
                    cols: 80,
                    pixel_width: 0,
                    pixel_height: 0,
                })
                .expect("open real pty for handoff fixture");
            let writer = std::fs::File::from(
                ctxmux_inherited_fd::duplicate_nonblocking_cloexec(
                    pair.master.as_raw_fd().expect("master fd"),
                )
                .expect("duplicate unbuffered PTY input"),
            );
            let mut command = CommandBuilder::new("/bin/sleep");
            command.arg("30");
            let child = pair
                .slave
                .spawn_command(command)
                .expect("spawn /bin/sleep on the pty slave");
            let pid = child.process_id().expect("real child exposes a pid");
            let session = NativeSession::from_child_pid(pid).expect("session from real child pid");
            let control = NativeControlOwner::new(
                id,
                pair.master,
                writer,
                InputDrainGate::default(),
                owner.owner_wake(),
            );
            let run =
                Run::new_native_for_owner_test(id, control.clone(), owner.clone(), failure.clone());
            owner
                .register_for_test(&run, child, session, control, failure, || {})
                .map_err(|error| error.into_parts().0)
                .expect("register real handoff fixture");
            expected_run_ids.push(id);
            pids.push(pid);
            runs.push(run);
            slaves.push(pair.slave);
        }

        let deadline = Instant::now() + Duration::from_secs(2);
        while owner.diagnostic_snapshot().registrations < 2 {
            assert!(
                Instant::now() < deadline,
                "owner did not drain the two registrations"
            );
            std::thread::sleep(Duration::from_millis(1));
        }

        let descriptors = owner
            .extract_for_handoff()
            .expect("live native entries are handoff-ready");
        assert_eq!(descriptors.len(), 2, "one descriptor per live native Run");
        for descriptor in &descriptors {
            assert!(
                descriptor.child_pid != 0,
                "handoff descriptor carries a pid"
            );
            assert!(
                descriptor.master_fd >= 0,
                "handoff descriptor carries a live master fd"
            );
        }
        let returned_ids: HashSet<RunId> = descriptors.iter().map(|d| d.run_id).collect();
        let expected_ids: HashSet<RunId> = expected_run_ids.iter().copied().collect();
        assert_eq!(returned_ids, expected_ids, "descriptors cover both Runs");

        for pid in &pids {
            assert!(
                Command::new("kill")
                    .args(["-0", &pid.to_string()])
                    .status()
                    .expect("probe child liveness with kill -0")
                    .success(),
                "child {pid} must survive the handoff extraction"
            );
        }

        // Handoff extraction is single-shot: it relinquishes each live Run
        // (Watching -> Done, forgetting the child and control handles), so a
        // second extraction on the same owner surfaces nothing. This pins the
        // "descriptors transfer exactly once" contract the incoming image
        // relies on — a Run cannot be handed to two successors.
        let second = owner
            .extract_for_handoff()
            .expect("already-extracted owner remains readable");
        assert!(
            second.is_empty(),
            "a second extraction relinquishes nothing; got {} descriptors",
            second.len()
        );

        for pid in &pids {
            let _ = Command::new("kill")
                .args(["-KILL", &pid.to_string()])
                .status();
        }
        owner
            .shutdown(Instant::now() + Duration::from_secs(2))
            .expect("shut down owner after handoff");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[allow(
        clippy::too_many_lines,
        reason = "one fixture keeps the two-entry preflight and no-prefix-relinquish proof auditable"
    )]
    async fn handoff_preflight_rejects_all_entries_before_relinquishing_any_owner() {
        use std::process::Command;

        use portable_pty::{CommandBuilder, PtySize, native_pty_system};

        use crate::native_control::InputDrainGate;

        struct BlockingWriter {
            started: mpsc::SyncSender<()>,
            release: Arc<(Mutex<bool>, Condvar)>,
        }

        impl Write for BlockingWriter {
            fn write(&mut self, data: &[u8]) -> io::Result<usize> {
                let _ = self.started.send(());
                let (released, changed) = &*self.release;
                let mut released = released
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                while !*released {
                    released = changed
                        .wait(released)
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                }
                Ok(data.len())
            }

            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }

        let owner = NativeRunOwner::default();
        let mut runs = Vec::new();
        let mut controls = Vec::new();
        let mut pids = Vec::new();
        let mut slaves = Vec::new();
        let (started_tx, started_rx) = mpsc::sync_channel(1);
        let release = Arc::new((Mutex::new(false), Condvar::new()));

        for index in 0..2 {
            let id = RunId::new();
            let failure = NativeWaitFailure::default();
            let pair = native_pty_system()
                .openpty(PtySize {
                    rows: 24,
                    cols: 80,
                    pixel_width: 0,
                    pixel_height: 0,
                })
                .expect("open real pty for all-owner preflight fixture");
            let mut command = CommandBuilder::new("/bin/sleep");
            command.arg("30");
            let child = pair
                .slave
                .spawn_command(command)
                .expect("spawn handoff preflight child");
            let pid = child.process_id().expect("handoff child exposes pid");
            let session = NativeSession::from_child_pid(pid).expect("bind real child session");
            let writer: Box<dyn Write + Send> = if index == 0 {
                Box::new(io::sink())
            } else {
                Box::new(BlockingWriter {
                    started: started_tx.clone(),
                    release: Arc::clone(&release),
                })
            };
            let control = NativeControlOwner::new_opaque_for_owner_test(
                id,
                pair.master,
                writer,
                InputDrainGate::default(),
                owner.owner_wake(),
            );
            let run =
                Run::new_native_for_owner_test(id, control.clone(), owner.clone(), failure.clone());
            owner
                .register_for_test(&run, child, session, control.clone(), failure, || {})
                .map_err(|error| error.into_parts().0)
                .expect("register handoff preflight fixture");
            runs.push(run);
            controls.push(control);
            pids.push(pid);
            slaves.push(pair.slave);
        }
        let deadline = Instant::now() + Duration::from_secs(2);
        while owner.diagnostic_snapshot().registrations < 2 {
            assert!(Instant::now() < deadline, "owner drains registrations");
            std::thread::sleep(Duration::from_millis(1));
        }

        let pending = controls[1]
            .begin_recoverable_input(
                InputOperationKey::new("runtime-handoff-pending").unwrap(),
                0,
                b"A".to_vec(),
            )
            .expect("admit crossing mutation");
        started_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("crossing mutation reaches blocking writer");
        let failure = owner
            .extract_for_handoff()
            .expect_err("one crossing owner rejects the complete extraction set");
        assert!(failure.contains(&controls[1].run_id().to_string()));

        // The first entry passed preflight before the second failed. It must
        // still own its PTY, proving validation did not relinquish a prefix.
        // Use the actual Run admission path: its temporary owner lock is not
        // evidence of a relinquished PTY. Keep the existing two-second budget
        // and require the original owner to apply and confirm the real ioctl.
        let size = TerminalSize { rows: 25, cols: 81 };
        let receipt = tokio::time::timeout(Duration::from_secs(2), runs[0].resize_async(size))
            .await
            .expect("earlier owner admits resize within the original preflight budget")
            .expect("earlier owner remains live after later preflight failure");
        assert_eq!(
            receipt,
            ctxmux_protocol::ControlReceipt::Resize { applied_size: size }
        );
        for pid in &pids {
            assert!(
                Command::new("kill")
                    .args(["-0", &pid.to_string()])
                    .status()
                    .expect("probe child after rejected extraction")
                    .success()
            );
        }

        let (released, changed) = &*release;
        *released
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = true;
        changed.notify_all();
        pending.resolve().await.expect("crossing mutation settles");
        let deadline = Instant::now() + Duration::from_secs(2);
        while controls[1].handoff_input_state().is_err() {
            assert!(Instant::now() < deadline, "input owner becomes settled");
            tokio::task::yield_now().await;
        }
        assert_eq!(
            owner
                .extract_for_handoff()
                .expect("both complete owners extract together")
                .len(),
            2
        );

        for pid in &pids {
            let _ = Command::new("kill")
                .args(["-KILL", &pid.to_string()])
                .status();
        }
        owner
            .shutdown(Instant::now() + Duration::from_secs(2))
            .expect("stop owner after successful extraction");
    }
    async fn start_public_echo_run(
        client: &ctxmux_client::Client,
        marker: &[u8],
    ) -> (ctxmux_protocol::RunInfo, ctxmux_client::Attachment) {
        use ctxmux_client::replay_bytes;
        use ctxmux_protocol::RunSpec;
        let info = client
            .start(RunSpec {
                program: "/bin/sh".to_owned(),
                args: vec![
                    "-c".to_owned(),
                    "stty raw -echo; printf READY; exec /bin/cat".to_owned(),
                ],
                cwd: None,
                env: std::collections::BTreeMap::new(),
                initial_size: TerminalSize::default(),
                declared_inputs: Vec::new(),
                terminal_replies: None,
            })
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while client.status(info.id).await.unwrap().latest_output_bytes < 5 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
        let receipt = client.input(info.id, marker.to_vec()).await.unwrap();
        assert_eq!(
            usize::try_from({
                let range = receipt.receipt.range;
                range.end_byte - range.start_byte
            })
            .unwrap(),
            marker.len()
        );
        let expected = [b"READY".as_slice(), marker].concat();
        tokio::time::timeout(Duration::from_secs(5), async {
            while client.status(info.id).await.unwrap().latest_output_bytes
                < u64::try_from(expected.len()).unwrap()
            {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
        let (attachment, snapshot) = client.attach(info.id, 0).await.unwrap();
        assert_eq!(replay_bytes(&snapshot.replay.chunks), expected);
        assert_eq!((snapshot.run.id, snapshot.run.pid), (info.id, info.pid));
        (info, attachment)
    }

    fn borrow_owner_commands(owner: &NativeRunOwner) -> mpsc::SyncSender<super::OwnerCommand> {
        let state = crate::mutex_lock(&owner.inner.state);
        let super::OwnerState::Running { commands, .. } = &*state else {
            panic!("live owner")
        };
        commands.clone()
    }

    async fn await_owner_retirement(owner: &NativeRunOwner) {
        tokio::time::timeout(Duration::from_secs(2), async {
            while !owner.inner.completion_finished.load(Ordering::Acquire) {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
    }

    fn read_private_retained_output(
        run: &Arc<Run>,
        reader: &mut std::fs::File,
        bytes: &mut Vec<u8>,
        calls: &mut usize,
    ) -> bool {
        use std::io::Read;
        let mut buffer = [0_u8; super::OUTPUT_READ_BUFFER_BYTES];
        loop {
            *calls += 1;
            match reader.read(&mut buffer) {
                Ok(0) => return true,
                Ok(read) => {
                    bytes.extend_from_slice(&buffer[..read]);
                    run.record_output(buffer[..read].to_vec());
                }
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => return false,
                Err(error)
                    if error.raw_os_error() == Some(rustix::io::Errno::IO.raw_os_error()) =>
                {
                    return true;
                }
                Err(error) => panic!("actual retained PTY read failed: {error}"),
            }
        }
    }

    fn await_private_output_tail(
        run: &Arc<Run>,
        reader: &mut std::fs::File,
        bytes: &mut Vec<u8>,
        calls: &mut usize,
    ) {
        let deadline = Instant::now() + super::OUTPUT_DRAIN_TIMEOUT;
        while !read_private_retained_output(run, reader, bytes, calls) {
            assert!(
                Instant::now() < deadline,
                "private reaped child left an unsettled output tail"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    fn cleanup_with_actual_retained_reader(
        run: &Arc<Run>,
        control: &NativeControlOwner,
        mut session: NativeSession,
        reader: &mut std::fs::File,
        read_enabled: bool,
        expected_raw: Option<&[u8]>,
    ) -> (Result<(), String>, NativeSession) {
        let before = ctxmux_client::replay_bytes(&run.lock_owner(&run.output).replay(0).chunks);
        let actual_control = control.clone();
        let cleanup_worker = std::thread::spawn(move || {
            let started = Instant::now();
            let result = actual_control.cleanup_retained_owner_child_for_test(&mut session);
            (result, session, started.elapsed())
        });
        let mut bytes = Vec::new();
        let mut calls = 0;
        while !cleanup_worker.is_finished() {
            if read_enabled {
                read_private_retained_output(run, reader, &mut bytes, &mut calls);
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        let (result, mut session, elapsed) = cleanup_worker.join().unwrap();
        println!(
            "{}",
            serde_json::json!({"first_cleanup_result": result,
            "first_cleanup_elapsed_us": elapsed.as_micros(),
            "read_enabled": read_enabled, "read_calls_before_first_result": calls,
            "exact_bytes_before_first_result": bytes, "private_extra_threads": 1,
            "private_extra_reader_fds": 1})
        );
        // A first success still joins the entire actual output tail. A failed
        // inverse can clean its private child, but retains its first failure.
        let deadline = Instant::now() + super::OUTPUT_DRAIN_TIMEOUT;
        while !read_private_retained_output(run, reader, &mut bytes, &mut calls) {
            if result.is_err() {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "successful Stop left an unsettled output tail"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
        if result.is_err() {
            let retry = control.cleanup_retained_owner_child_for_test(&mut session);
            println!(
                "{}",
                serde_json::json!({"private_inverse_cleanup_retry": retry})
            );
            if retry.is_ok() {
                await_private_output_tail(run, reader, &mut bytes, &mut calls);
            }
        }
        let replay = ctxmux_client::replay_bytes(&run.lock_owner(&run.output).replay(0).chunks);
        println!(
            "{}",
            serde_json::json!({"retained_real_raw_replay": replay,
            "all_actual_private_read_bytes": bytes, "all_read_calls": calls,
            "first_cleanup_result_retained": result})
        );
        assert_eq!(
            replay,
            [before, bytes].concat(),
            "every actual byte is admitted once and in order"
        );
        if let Some(expected) = expected_raw {
            assert_eq!(replay, expected);
        }
        (result, session)
    }

    fn cleanup_actual_retained_child(run: &Arc<Run>, expected_raw: Option<&[u8]>) {
        let info = run.info();
        let Some(crate::RunControl::Native(control)) = &run.incarnation_control else {
            panic!("Native control")
        };
        let session = NativeSession::from_child_pid(info.pid.unwrap()).unwrap();
        assert!(!session.leader_is_terminal().unwrap());
        let mut reader = control.retained_pty_reader_for_test().unwrap();
        let (first_result, _) = cleanup_with_actual_retained_reader(
            run,
            control,
            session,
            &mut reader,
            true,
            expected_raw,
        );
        first_result.expect(
            "actual first private cleanup with its output reader and unchanged Stop budgets",
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn public_clients_observe_owner_loss_before_producer_release() {
        use ctxmux_client::Client;
        use ctxmux_protocol::{NativeOwnerStatus, NativeServiceFailure, RunEvent};

        let manager = Arc::new(crate::RunManager::default());
        let server = crate::tests::InProcessServer::start(Arc::clone(&manager));
        let second_client = Client::new(server.directory.path().join("ctxmux.sock"));
        let runtime = server.client.runtime_info().await.unwrap();
        assert_eq!(runtime, second_client.runtime_info().await.unwrap());
        let mut infos = Vec::new();
        let mut attachments = Vec::new();
        for (client, marker) in [
            (&server.client, b"FIRST\n".as_slice()),
            (&second_client, b"SECOND\n".as_slice()),
        ] {
            let (info, attachment) = start_public_echo_run(client, marker).await;
            attachments.push(attachment);
            infos.push(info);
        }
        assert_ne!(infos[0].id, infos[1].id);
        assert_ne!(infos[0].pid, infos[1].pid);
        let owner = &manager.native_runs;
        let commands = borrow_owner_commands(owner);
        commands.send(super::OwnerCommand::UnwindForTest).unwrap();
        owner.owner_wake().wake();
        let observed = tokio::time::timeout(Duration::from_secs(2), async {
            for (client, info, attachment) in [
                (&server.client, &infos[0], &attachments[0]),
                (&second_client, &infos[1], &attachments[1]),
            ] {
                loop {
                    if let Some(RunEvent::ServiceChanged { service }) =
                        attachment.next_event().await.unwrap()
                        && matches!(
                            service.owner,
                            NativeOwnerStatus::Stopped {
                                reason: NativeServiceFailure::OwnerUnwound
                            }
                        )
                    {
                        break;
                    }
                }
                let status = client.status(info.id).await.unwrap();
                assert_eq!((status.id, status.pid), (info.id, info.pid));
                assert!(status.state.is_running());
                assert_eq!(
                    status.native_service.unwrap().owner,
                    NativeOwnerStatus::Stopped {
                        reason: NativeServiceFailure::OwnerUnwound
                    }
                );
            }
        })
        .await;
        let physically_finished_before_release =
            owner.inner.completion_finished.load(Ordering::Acquire);
        drop(commands);
        await_owner_retirement(owner).await;
        for ((info, attachment), marker) in infos
            .iter()
            .zip(attachments)
            .zip([b"FIRST\n".as_slice(), b"SECOND\n".as_slice()])
        {
            attachment.detach().await.unwrap();
            let (_, replay) = second_client.attach(info.id, 0).await.unwrap();
            assert_eq!((replay.run.id, replay.run.pid), (info.id, info.pid));
            let run = manager.get(info.id).unwrap();
            let expected = [b"READY".as_slice(), marker].concat();
            cleanup_actual_retained_child(&run, Some(&expected));
        }
        println!(
            "{}",
            serde_json::json!({
                "public_clients": 2, "actual_runs": 2, "ordered_peer_echo_bytes": [11, 12],
                "public_events_status_before_release": observed.is_ok(),
                "physical_retirement_before_release": physically_finished_before_release,
                "actual_private_children_cleaned": 2
            })
        );
        assert!(
            observed.is_ok(),
            "public events and Status waited for producer release"
        );
        assert!(
            !physically_finished_before_release,
            "pending producer lifetime was hidden"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn extracted_stop_settles_before_producer_release() {
        let owner = NativeRunOwner::default();
        let admission = owner.cleanup_admission();
        let permits = (0..crate::ResourceLimits::DEFAULT.cleanup_workers)
            .map(|_| admission.try_acquire().unwrap())
            .collect::<Vec<_>>();
        assert!(admission.try_acquire().is_none());
        let run = spawn_actual_service_run(
            &owner,
            "stty raw -echo; printf READY; exec /bin/cat",
            NativeWaitFailure::default(),
        );
        let control = match &run.incarnation_control {
            Some(crate::RunControl::Native(control)) => control.clone(),
            _ => panic!("Native control"),
        };
        let stop = control.begin_stop().unwrap();
        let commands = borrow_owner_commands(&owner);
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            let (tx, rx) = mpsc::channel();
            commands
                .send(super::OwnerCommand::ProbePendingStopForTest {
                    run_id: run.id,
                    respond: tx,
                })
                .unwrap();
            owner.owner_wake().wake();
            if rx.recv_timeout(Duration::from_secs(1)).unwrap() {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "real Stop did not enter Watching.pending_stop"
            );
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        commands.send(super::OwnerCommand::UnwindForTest).unwrap();
        owner.owner_wake().wake();
        let mut result = Box::pin(stop.resolve(Duration::from_secs(5)));
        let before_release = tokio::time::timeout(Duration::from_secs(2), &mut result).await;
        let settled_before_release = before_release.is_ok();
        drop(commands);
        await_owner_retirement(&owner).await;
        let failure = match before_release {
            Ok(result) => result.unwrap_err(),
            Err(_) => result.await.unwrap_err(),
        };
        let info = run.info();
        assert!(info.state.is_running());
        let mut session = NativeSession::from_child_pid(info.pid.unwrap()).unwrap();
        assert!(!session.leader_is_terminal().unwrap());
        println!(
            "{}",
            serde_json::json!({"private_stop_cleanup_start": info.pid,
            "stop_settled_before_release": settled_before_release, "failure": failure,
            "original_stop_admission_budget_ms": crate::ResourceLimits::DEFAULT.stop_admission_timeout_ms})
        );
        let mut reader = control.retained_pty_reader_for_test().unwrap();
        let (cleanup, returned_session) =
            cleanup_with_actual_retained_reader(&run, &control, session, &mut reader, true, None);
        session = returned_session;
        println!(
            "{}",
            serde_json::json!({"private_stop_cleanup_result": cleanup,
            "private_pid": info.pid, "leader_terminal_after_cleanup": session.leader_is_terminal()})
        );
        drop(permits);
        println!(
            "{}",
            serde_json::json!({"actual_extracted_pending_stop": true,
            "stop_settled_before_release": settled_before_release, "failure": failure,
            "original_child_alive_before_cleanup": true, "actual_private_children_cleaned": usize::from(cleanup.is_ok()),
            "original_stop_admission_budget_ms": crate::ResourceLimits::DEFAULT.stop_admission_timeout_ms})
        );
        assert!(
            settled_before_release,
            "extracted Stop result waited for producer release"
        );
        assert_eq!(failure.disposition, CommandDisposition::NotApplied);
        assert_eq!(failure.error.code, ErrorCode::BackendUnavailable);
        assert_eq!(failure.confirmed_input_bytes, None);
        cleanup.expect("actual private child cleanup with unchanged Stop budgets");
    }
    fn capture_actual_registration(
        owner: &NativeRunOwner,
        commands: &mpsc::SyncSender<super::OwnerCommand>,
        script: &str,
    ) -> (Arc<Run>, super::NativeRunRegistration) {
        capture_registration(owner, commands, || {
            spawn_actual_service_run(owner, script, NativeWaitFailure::default())
        })
    }

    fn capture_registration(
        owner: &NativeRunOwner,
        commands: &mpsc::SyncSender<super::OwnerCommand>,
        spawn: impl FnOnce() -> Arc<Run>,
    ) -> (Arc<Run>, super::NativeRunRegistration) {
        // Capture an actual spawn registration at the producer's accepted-send
        // boundary, while its real owner thread and channel remain alive.
        let (capture, registrations) =
            mpsc::sync_channel(crate::ResourceLimits::DEFAULT.creation_workers);
        {
            let mut state = crate::mutex_lock(&owner.inner.state);
            let super::OwnerState::Running { commands, .. } = &mut *state else {
                panic!("live owner")
            };
            *commands = capture;
        }
        let late = spawn();
        let super::OwnerCommand::Register(registration) = registrations.recv().unwrap() else {
            panic!("real registration")
        };
        {
            let mut state = crate::mutex_lock(&owner.inner.state);
            let super::OwnerState::Running {
                commands: retained, ..
            } = &mut *state
            else {
                panic!("live owner")
            };
            *retained = commands.clone();
        }
        (late, registration)
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn terminal_drain_with_hangup_preserves_the_original_pending_tail() {
        with_queued_original_tail(|_, _, mut queued| {
            let Some(super::WorkerJob::Finalize(job)) = queued.pop_front() else {
                panic!("the original drained Run must finalize");
            };
            job.run.publish_terminal(job.state);
        });
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn queued_terminal_at_shutdown_publishes_once_and_recovers_the_original_tail() {
        with_queued_original_tail(|run, mut entries, mut queued| {
            let reason = ctxmux_protocol::NativeServiceFailure::OwnerStopped;
            super::complete_stopped_entry(&mut entries[0], reason);
            let (_guard, mut subscription) = run.subscribe();
            let (reaped, _outputs) = mpsc::channel();
            assert!(
                super::shutdown::preserve_shutdown_authority(&mut entries, &mut queued, &reaped)
                    .is_empty()
            );
            assert!(run.terminal_visibility_ready());
            let mut exits = Vec::new();
            while let Ok(event) = subscription.receiver.try_recv() {
                if let Some(crate::RunEvent::Exited { state }) = event.event().as_deref() {
                    exits.push(state.clone());
                }
            }
            assert_eq!(exits, [run.info().state]);
        });
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn shutdown_retains_reader_with_unread_original_terminal_bytes() {
        let owner = NativeRunOwner::default();
        let commands = borrow_owner_commands(&owner);
        let (run, registration) = capture_registration(&owner, &commands, || {
            spawn_actual_run(
                &owner,
                "printf 'original-tail'",
                NativeWaitFailure::default(),
                crate::PersistenceMode::PersistentCapable,
            )
        });
        drop(commands);
        let mut entries = vec![registration.into_entry()];
        let (wake, _) = super::OwnerWake::pair().unwrap();
        let admission =
            super::CleanupAdmission::new(crate::ResourceLimits::DEFAULT.cleanup_workers, wake);
        reap_original_child(
            &mut entries,
            &admission,
            Instant::now() + Duration::from_secs(5),
        );
        assert!(run.child_reaped());
        assert!(entries[0].terminal.is_some());
        let mut original_reader = entries[0]
            .output
            .as_ref()
            .unwrap()
            .reader
            .try_clone()
            .unwrap();
        let (_guard, mut events) = run.subscribe();
        super::complete_stopped_entry(
            &mut entries[0],
            ctxmux_protocol::NativeServiceFailure::OwnerStopped,
        );
        let (reaped, outputs) = mpsc::channel();
        assert!(
            super::shutdown::preserve_shutdown_authority(
                &mut entries,
                &mut super::VecDeque::new(),
                &reaped
            )
            .is_empty()
        );
        let _original_custody = outputs.try_recv().expect("retain the unread original PTY");
        assert!(run.info().state.is_running());
        assert!(!run.native_control().unwrap().entry_retired());
        while let Ok(event) = events.receiver.try_recv() {
            assert!(!matches!(
                event.event().as_deref(),
                Some(crate::RunEvent::Exited { .. })
            ));
        }
        let mut actual = [0; b"original-tail".len()];
        original_reader.read_exact(&mut actual).unwrap();
        assert_eq!(&actual, b"original-tail");
    }

    #[cfg(target_os = "linux")]
    fn reap_original_child(
        entries: &mut [super::NativeEntry],
        admission: &super::CleanupAdmission,
        deadline: Instant,
    ) {
        let mut queued = super::VecDeque::new();
        while queued.is_empty() {
            super::drive_lifecycle(entries, &mut queued, admission);
            assert!(Instant::now() < deadline, "the original child must exit");
            std::thread::yield_now();
        }
        let Some(super::WorkerJob::Cleanup(job)) = queued.pop_front() else {
            panic!("the original child must be reaped by its actual session");
        };
        super::apply_cleanup_outcome(entries, job.run_id, super::execute_cleanup(job));
    }

    #[cfg(target_os = "linux")]
    fn with_queued_original_tail(
        finish: impl FnOnce(&Arc<Run>, Vec<super::NativeEntry>, super::VecDeque<super::WorkerJob>),
    ) {
        use std::os::fd::AsRawFd as _;

        let owner = NativeRunOwner::default();
        let commands = borrow_owner_commands(&owner);
        let (run, registration) = capture_registration(&owner, &commands, || {
            spawn_actual_run(
                &owner,
                "printf 'original-tail'",
                NativeWaitFailure::default(),
                crate::PersistenceMode::PersistentCapable,
            )
        });
        drop(commands);
        let original = run.info();
        let mut entries = vec![registration.into_entry()];
        assert!(
            matches!(&entries[0].lifecycle, super::Lifecycle::Watching(watching)
            if watching.child.process_id() == original.pid)
        );
        let resources = crate::ResourceLimits::DEFAULT;
        let (wake, mut wake_reader) = super::OwnerWake::pair().unwrap();
        let admission = super::CleanupAdmission::new(resources.cleanup_workers, wake);
        let deadline = Instant::now() + Duration::from_secs(5);
        reap_original_child(&mut entries, &admission, deadline);
        let mut queued = super::VecDeque::new();
        assert!(run.native_control().unwrap().reap_result().is_ok());
        assert_eq!(run.info().latest_output_bytes, 0);

        // Enter the exact expired turn with the original reader and with its
        // final bytes still awaiting durable activation. Simulate one stale
        // HUP-only snapshot, then return the same reader's real readiness.
        entries[0].terminal.as_mut().unwrap().deadline = Instant::now();
        let reader_fd = entries[0].output.as_ref().unwrap().reader.as_raw_fd();
        let mut probes = 0;
        super::queue_ready_terminals(&mut entries, &mut queued, |reader| {
            assert_eq!(reader.as_raw_fd(), reader_fd);
            // Observe actual slave closure before reading the readiness bits.
            let mut hangup = [super::PollFd::new(reader, super::PollFlags::empty())];
            let remaining = deadline.saturating_duration_since(Instant::now());
            let timeout = super::Timespec::try_from(remaining).unwrap();
            super::poll(&mut hangup, Some(&timeout))?;
            let mut readiness = [super::PollFd::new(reader, super::PollFlags::IN)];
            super::poll(&mut readiness, Some(&super::Timespec::default()))?;
            let events = readiness[0].revents();
            assert!(events.contains(super::PollFlags::IN | super::PollFlags::HUP));
            probes += 1;
            Ok(if probes == 1 {
                super::PollFlags::HUP
            } else {
                events
            })
        });
        assert_eq!(probes, 2, "one hangup observation cannot close the reader");
        assert!(
            queued.is_empty(),
            "buffered bytes must precede terminal publication"
        );
        assert!(entries[0].output.is_some());

        let temp = tempfile::tempdir().unwrap();
        let state = temp.path().join("state");
        let (persistence, recovered) = crate::Persistence::open(&state).unwrap();
        assert!(recovered.is_empty());
        let key = ctxmux_protocol::CreateOperationKey::new("unbound-pty-hangup").unwrap();
        let committed = persistence
            .insert_start(&key, &run.persistence_start_info())
            .unwrap();
        run.install_committed_persistence(committed.durable.clone());
        run.activate_persistence_after_publication();
        let mut descriptors = super::PollFdBuffer::default();
        for _ in 0..2 {
            let mut readiness = super::poll_outputs(
                &mut entries,
                &mut wake_reader,
                (&super::AtomicBool::new(true), None),
                &super::OwnerDiagnostics::default(),
                resources,
                &mut descriptors,
                (Vec::new(), 0),
            )
            .unwrap();
            super::read_ready_outputs(&mut entries, &mut readiness, resources, &mut 0, || {
                Ok(false)
            })
            .unwrap();
        }
        assert!(entries[0].output.is_none());
        super::queue_ready_terminals(&mut entries, &mut queued, |_| {
            unreachable!("reader is closed")
        });
        let Some(super::WorkerJob::Finalize(job)) = queued.front() else {
            panic!("the real reaped child must finalize");
        };
        assert_eq!(job.run.info().id, original.id);
        assert_eq!(job.run.info().pid, original.pid);
        finish(&run, entries, queued);
        drop(committed);
        verify_saved_original_tail(run, persistence, state, &key, &original);
    }

    #[cfg(target_os = "linux")]
    fn verify_saved_original_tail(
        run: Arc<crate::Run>,
        persistence: crate::Persistence,
        state: std::path::PathBuf,
        key: &ctxmux_protocol::CreateOperationKey,
        original: &ctxmux_protocol::RunInfo,
    ) {
        persistence.barrier().unwrap();
        assert_eq!(
            ctxmux_client::replay_bytes(&run.lock_owner(&run.output).replay(0).chunks),
            b"original-tail"
        );
        drop(run);
        persistence.assert_exclusive_owner();
        drop(persistence);
        let (_, recovered) = crate::Persistence::open(state).unwrap();
        assert_eq!(recovered.len(), 1);
        assert_eq!(&recovered[0].operation_key, key);
        assert_eq!(
            (recovered[0].info.id, recovered[0].info.pid),
            (original.id, original.pid)
        );
        assert_eq!(
            recovered[0].info.state,
            RunState::Exited {
                code: 0,
                signal: None
            }
        );
        assert_eq!(
            ctxmux_client::replay_bytes(&recovered[0].replay.chunks),
            b"original-tail"
        );
    }

    #[test]
    fn a_late_owner_wake_leaves_the_ready_peer_for_the_next_turn() {
        let owner = NativeRunOwner::default();
        let commands = borrow_owner_commands(&owner);
        let (first, first_registration) = capture_actual_registration(
            &owner,
            &commands,
            "stty raw -echo; printf FIRST; exec /bin/cat",
        );
        let (peer, peer_registration) = capture_actual_registration(
            &owner,
            &commands,
            "stty raw -echo; printf PEER; exec /bin/cat",
        );
        let mut entries = [
            first_registration.into_entry(),
            peer_registration.into_entry(),
        ];
        let (wake, mut wake_reader) = super::OwnerWake::pair().unwrap();
        let timeout = super::Timespec::try_from(Duration::from_secs(2)).unwrap();
        for entry in &entries {
            let mut fd = [super::PollFd::new(
                &entry.output.as_ref().unwrap().reader,
                super::PollFlags::IN,
            )];
            assert_eq!(super::poll(&mut fd, Some(&timeout)).unwrap(), 1);
        }
        let resources = crate::ResourceLimits::DEFAULT;
        let ready_storage = vec![(true, true); 2];
        let storage_ptr = ready_storage.as_ptr();
        let mut ready = super::poll_outputs(
            &mut entries,
            &mut wake_reader,
            (&super::AtomicBool::new(true), None),
            &super::OwnerDiagnostics::default(),
            resources,
            &mut super::PollFdBuffer::default(),
            (ready_storage, 0),
        )
        .unwrap();
        assert!(!ready.lifecycle_due());
        assert_eq!(ready.entries.as_ptr(), storage_ptr);
        assert_eq!(ready.entries, [(true, false); 2]);
        let control = entries[0].control.clone();
        let mut fair_start = 0;
        let mut stop = None;
        super::read_ready_outputs(&mut entries, &mut ready, resources, &mut fair_start, || {
            assert_eq!(first.info().latest_output_bytes, 5);
            assert_eq!(peer.info().latest_output_bytes, 0);
            stop = Some(control.begin_stop().expect("queue the original Stop"));
            wake.wake();
            Ok(wake_reader.drain()?.control)
        })
        .unwrap();
        assert!(stop.is_some());
        assert!(ready.take_lifecycle_due());

        let admission = super::CleanupAdmission::new(resources.cleanup_workers, wake);
        let mut jobs = std::collections::VecDeque::new();
        super::drive_lifecycle(&mut entries, &mut jobs, &admission);
        assert!(matches!(jobs.front(), Some(super::WorkerJob::Cleanup(job))
            if job.run_id == first.id && matches!(job.kind, super::CleanupKind::Stop(_))));
        super::read_ready_outputs(&mut entries, &mut ready, resources, &mut fair_start, || {
            Ok(false)
        })
        .unwrap();
        assert_eq!(fair_start, 1);
        assert_eq!(
            ctxmux_client::replay_bytes(&peer.lock_owner(&peer.output).replay(0).chunks),
            b"PEER"
        );
    }

    #[test]
    fn ready_pty_keeps_an_elapsed_stop_deadline_due() {
        let owner = NativeRunOwner::default();
        let commands = borrow_owner_commands(&owner);
        let (run, mut registration) = capture_actual_registration(
            &owner,
            &commands,
            "stty raw -echo; printf READY; exec /bin/cat",
        );
        drop(commands);
        // Keep the actual child in a reaping guard while this test owns its PTY.
        let child = registration
            .child
            .replace(crate::PendingChild::new(Box::new(WatchingChild)))
            .unwrap();
        let mut entries = [registration.into_entry()];
        let (_wake, mut wake_reader) = super::OwnerWake::pair().unwrap();
        let mut fds = [
            super::PollFd::new(&wake_reader.socket, super::PollFlags::IN),
            super::PollFd::new(
                &entries[0].output.as_ref().unwrap().reader,
                super::PollFlags::IN,
            ),
        ];
        let timeout = super::Timespec::try_from(Duration::from_secs(2)).unwrap();
        assert_eq!(super::poll(&mut fds, Some(&timeout)).unwrap(), 1);
        assert!(fds[0].revents().is_empty());
        assert!(fds[1].revents().contains(super::PollFlags::IN));
        let super::Lifecycle::Watching(watching) = &mut entries[0].lifecycle else {
            panic!("real original PTY is watching");
        };
        let (reply, _result) = tokio::sync::oneshot::channel();
        watching.pending_stop = Some(super::PendingStopAdmission {
            reply,
            deadline: Instant::now(),
        });
        let mut ready = super::poll_outputs(
            &mut entries,
            &mut wake_reader,
            (&super::AtomicBool::new(true), None),
            &super::OwnerDiagnostics::default(),
            crate::ResourceLimits::DEFAULT,
            &mut super::PollFdBuffer::default(),
            (Vec::new(), 0),
        )
        .unwrap();
        assert!(
            ready.lifecycle_due(),
            "PTY readiness must expose an elapsed Stop deadline before reading"
        );
        assert_eq!(run.info().latest_output_bytes, 0);
        super::read_ready_outputs(
            &mut entries,
            &mut ready,
            crate::ResourceLimits::DEFAULT,
            &mut 0,
            || Ok(false),
        )
        .unwrap();
        assert_eq!(run.info().pid, child.child().process_id());
        assert_eq!(
            ctxmux_client::replay_bytes(&run.lock_owner(&run.output).replay(0).chunks),
            b"READY"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn interrupted_terminal_probe_keeps_final_bytes_and_neighbor() {
        let owner = NativeRunOwner::default();
        let neighbor = spawn_actual_service_run(
            &owner,
            "stty raw -echo; printf READY; IFS= read -r line; printf '%s' \"$line\"",
            NativeWaitFailure::default(),
        );
        let neighbor_pid = neighbor.info().pid;
        let commands = borrow_owner_commands(&owner);
        let (run, mut registration) = capture_actual_registration(
            &owner,
            &commands,
            "stty raw -echo; printf FINAL; exec /bin/cat",
        );
        // Drive the cutoff directly while the original child owns the PTY.
        // Some platforms wait for unread terminal bytes during child exit.
        let child = registration
            .child
            .replace(crate::PendingChild::new(Box::new(WatchingChild)))
            .unwrap();
        assert_eq!(child.child().process_id(), run.info().pid);
        let mut entries = [registration.into_entry()];
        let mut cleanup_reader = entries[0]
            .output
            .as_ref()
            .unwrap()
            .reader
            .try_clone()
            .unwrap();
        let mut readiness = [super::PollFd::new(&cleanup_reader, super::PollFlags::IN)];
        let timeout = super::Timespec::try_from(Duration::from_secs(2)).unwrap();
        assert_eq!(super::poll(&mut readiness, Some(&timeout)).unwrap(), 1);
        assert!(readiness[0].revents().contains(super::PollFlags::IN));
        entries[0].lifecycle = super::Lifecycle::Done;
        entries[0].terminal = Some(super::PendingTerminal {
            state: crate::exit_state(&portable_pty::ExitStatus::with_exit_code(0)),
            deadline: Instant::now(),
        });
        let mut queued = super::VecDeque::new();
        super::queue_ready_terminals(&mut entries, &mut queued, |_| Err(super::Errno::INTR));

        tokio::time::timeout(Duration::from_secs(2), async {
            while neighbor.info().latest_output_bytes < 5 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            neighbor.input(b"neighbor\n".to_vec()).await.unwrap();
            while neighbor.info().state.is_running() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("healthy neighbor answers through the original owner");
        assert_eq!(neighbor.info().pid, neighbor_pid);
        let neighbor_replay = neighbor.lock_owner(&neighbor.output).replay(0);
        assert_eq!(
            ctxmux_client::replay_bytes(&neighbor_replay.chunks),
            b"READYneighbor"
        );

        if entries[0].output.is_none() {
            // Drain only to release the actual child on a failing assertion.
            use std::io::Read as _;
            let _ = cleanup_reader.read(&mut [0_u8; 5]);
        }
        assert!(
            queued.is_empty(),
            "an interrupted probe cannot finalize the Run"
        );
        assert!(entries[0].output.is_some());
        let (_wake, mut wake_reader) = super::OwnerWake::pair().unwrap();
        let mut ready = super::poll_outputs(
            &mut entries,
            &mut wake_reader,
            (&super::AtomicBool::new(true), None),
            &super::OwnerDiagnostics::default(),
            crate::ResourceLimits::DEFAULT,
            &mut super::PollFdBuffer::default(),
            (Vec::new(), 0),
        )
        .unwrap();
        super::read_ready_outputs(
            &mut entries,
            &mut ready,
            crate::ResourceLimits::DEFAULT,
            &mut 0,
            || Ok(false),
        )
        .unwrap();
        let replay = run.lock_owner(&run.output).replay(0);
        assert_eq!(ctxmux_client::replay_bytes(&replay.chunks), b"FINAL");
        assert!(!replay.truncated);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn accepted_late_registration_is_fenced_before_producer_release() {
        use ctxmux_protocol::{NativeOwnerStatus, NativeServiceFailure};
        let owner = NativeRunOwner::default();
        let first = spawn_actual_service_run(
            &owner,
            "stty raw -echo; printf READY; exec /bin/cat",
            NativeWaitFailure::default(),
        );
        let commands = borrow_owner_commands(&owner);
        let (late, registration) = capture_actual_registration(
            &owner,
            &commands,
            "stty raw -echo; printf READY; exec /bin/cat",
        );
        commands.send(super::OwnerCommand::UnwindForTest).unwrap();
        owner.owner_wake().wake();
        tokio::time::timeout(Duration::from_secs(2), async {
            while crate::mutex_lock(&owner.inner.completion).is_none() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
        commands
            .send(super::OwnerCommand::Register(registration))
            .unwrap();
        let (ready_tx, ready_rx) = mpsc::channel();
        commands
            .send(super::OwnerCommand::HandoffReady {
                run_id: late.id,
                respond: ready_tx,
            })
            .unwrap();
        let preflight_calls = Arc::new(AtomicUsize::new(0));
        let calls = Arc::clone(&preflight_calls);
        let (extract_tx, extract_rx) = mpsc::channel();
        commands
            .send(super::OwnerCommand::ParkForHandoff {
                preflight: Box::new(move |_| {
                    calls.fetch_add(1, Ordering::AcqRel);
                    Ok(())
                }),
                respond: extract_tx,
            })
            .unwrap();
        let extract = extract_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        assert!(
            extract
                .unwrap_err()
                .contains("stopped before handoff extraction")
        );
        assert!(matches!(
            ready_rx.recv_timeout(Duration::from_secs(2)),
            Err(mpsc::RecvTimeoutError::Disconnected)
        ));
        assert_eq!(preflight_calls.load(Ordering::Acquire), 0);
        let service_before_release = late.native_service.as_ref().unwrap().snapshot();
        let Some(crate::RunControl::Native(control)) = &late.incarnation_control else {
            panic!("Native control")
        };
        let new_input_refused = control.begin_input(b"must-refuse".to_vec()).is_err();
        let physical_retirement_before_release =
            owner.inner.completion_finished.load(Ordering::Acquire);
        let ids = [first.info(), late.info()];
        assert_ne!(ids[0].id, ids[1].id);
        assert_ne!(ids[0].pid, ids[1].pid);
        drop(commands);
        await_owner_retirement(&owner).await;
        cleanup_actual_retained_child(&first, None);
        cleanup_actual_retained_child(&late, None);
        println!(
            "{}",
            serde_json::json!({"actual_late_registration": true,
            "service_before_release": service_before_release,
            "new_input_refused_before_release": new_input_refused,
            "physical_retirement_before_release": physical_retirement_before_release,
            "handoff_preflight_calls": 0, "actual_private_children_cleaned": 2})
        );
        assert_eq!(
            service_before_release.owner,
            NativeOwnerStatus::Stopped {
                reason: NativeServiceFailure::OwnerUnwound
            }
        );
        assert!(new_input_refused);
        assert!(!physical_retirement_before_release);
    }
}

#[cfg(test)]
#[path = "tests/native_owner_io.rs"]
mod io_failure_tests;
