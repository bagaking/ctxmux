//! Test-only cuts through the original terminal fact handoff.

use std::{
    collections::VecDeque,
    path::Path,
    sync::{Arc, mpsc},
    time::{Duration, Instant},
};

use ctxmux_client::replay_bytes;
use ctxmux_protocol::{
    NativeOutputStatus, NativeOwnerIoStage, NativeOwnerStatus, NativeServiceFailure, RunId,
    RunInfo, RunState,
};

use super::{await_owner_retirement, borrow_owner_commands, finalization};
use crate::{
    Persistence, RunEvent, RunManager, mutex_lock,
    native_runtime::{Lifecycle, NativeEntry, NativeRunOwner, OwnerCommand, WorkerJob},
    tests::{InProcessServer, expect_original_raw, wait_for_exit},
    write_lock,
};

const RAW: &[u8] = b"READYoriginal\0";
const EXIT: RunState = RunState::Exited {
    code: 37,
    signal: None,
};
const LIMIT: Duration = Duration::from_secs(5);

pub(in crate::native_runtime) struct FenceHold {
    pub(in crate::native_runtime) run_id: RunId,
    reached: tokio::sync::oneshot::Sender<RunState>,
    release: mpsc::Receiver<()>,
    delivered: Option<mpsc::Sender<bool>>,
}

impl FenceHold {
    pub(in crate::native_runtime) fn wait(self, state: RunState) -> Option<mpsc::Sender<bool>> {
        if self.reached.send(state).is_ok() {
            self.release.recv_timeout(LIMIT).unwrap();
        }
        self.delivered
    }
}

#[derive(Debug)]
struct FenceSnapshot {
    reader_closed: bool,
    reader_flags: Option<rustix::event::PollFlags>,
    entry_terminal: Option<RunState>,
    queued: bool,
    cleaning: bool,
}

impl FenceSnapshot {
    fn assert_unread_output_at_hangup(&self) {
        use rustix::event::PollFlags;

        assert!(
            self.cleaning
                && self
                    .reader_flags
                    .is_some_and(|flags| flags.contains(PollFlags::IN | PollFlags::HUP)),
            "expected unread output on a hung-up PTY at the cleanup fence: {self:?}"
        );
    }
}

pub(in crate::native_runtime) struct FenceObserver {
    run_id: RunId,
    report: tokio::sync::oneshot::Sender<FenceSnapshot>,
}

impl FenceObserver {
    pub(in crate::native_runtime) fn capture(
        self,
        entries: &[NativeEntry],
        queued: &VecDeque<WorkerJob>,
    ) {
        if let Some(entry) = entries.iter().find(|entry| entry.run_id == self.run_id) {
            let _ = self.report.send(FenceSnapshot {
                reader_closed: entry.output.is_none(),
                reader_flags: entry.output.as_ref().map(|output| {
                    let mut fd = [rustix::event::PollFd::new(
                        &output.reader,
                        rustix::event::PollFlags::IN,
                    )];
                    rustix::event::poll(&mut fd, Some(&rustix::event::Timespec::default()))
                        .unwrap();
                    fd[0].revents()
                }),
                entry_terminal: entry.terminal.as_ref().map(|pending| pending.state.clone()),
                queued: queued.iter().any(|job| job.run_id() == self.run_id),
                cleaning: matches!(entry.lifecycle, Lifecycle::Cleaning),
            });
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum Cut {
    BeforeFinalizeQueue,
    CleanupBeforeCompletionSend,
}

#[derive(Clone, Copy, Debug)]
enum Delivery {
    BeforeHandoff,
    DuringHandoff,
    AfterReceiverClosed,
    AfterRegistryDropped,
}

#[derive(Clone, Copy, Debug)]
enum Fence {
    ShutdownCommand,
    BrokenWakePeer,
}

fn fence_live_owner(owner: &NativeRunOwner, fence: Fence) -> NativeServiceFailure {
    match fence {
        Fence::ShutdownCommand => {
            let commands = borrow_owner_commands(owner);
            commands.send(OwnerCommand::Shutdown).unwrap();
            owner.owner_wake().wake();
            NativeServiceFailure::OwnerStopped
        }
        Fence::BrokenWakePeer => {
            let writer = write_lock(&owner.inner.wake.inner.socket).take().unwrap();
            // A concurrent fork can still hold this endpoint until it execs.
            writer.shutdown(std::net::Shutdown::Both).unwrap();
            NativeServiceFailure::OwnerIoFailed {
                stage: NativeOwnerIoStage::WakeDrain,
                os_error: None,
            }
        }
    }
}

async fn check_fence(cut: Cut, fence: Fence) {
    check_fence_with_delivery(cut, fence, Delivery::AfterReceiverClosed).await;
}

#[allow(
    clippy::too_many_lines,
    reason = "one witness preserves the two original identities and all before and after boundaries"
)]
async fn check_fence_with_delivery(cut: Cut, fence: Fence, delivery: Delivery) {
    let directory = tempfile::tempdir().unwrap();
    let state = directory.path().join("state");
    let (store, recovered) = Persistence::open(&state).unwrap();
    let server = InProcessServer::start(Arc::new(RunManager::persistent(store.clone(), recovered)));
    let client = &server.client;
    let original = finalization::start_shell(client).await;
    let neighbor = finalization::start_shell(client).await;
    assert_ne!(original.pid, neighbor.pid);
    finalization::input(client, &neighbor, b"neighbor\n").await;
    expect_original_raw(client, &neighbor, b"READYneighbor\0").await;
    client.stop_once(neighbor.id).await.unwrap();
    wait_for_exit(client, neighbor.id).await;

    let owner = &server.manager.native_runs;
    let run = server.manager.pin(original.id).unwrap();
    let (guard, mut events) = run.subscribe();
    let (reached, parked) = tokio::sync::oneshot::channel();
    let (release, released) = mpsc::channel();
    let (delivery_result, delivered) = mpsc::channel();
    let undelivered = matches!(cut, Cut::CleanupBeforeCompletionSend);
    let diagnostics = &owner.inner.diagnostics;
    let slot = match cut {
        Cut::BeforeFinalizeQueue => &diagnostics.terminal_before_queue,
        Cut::CleanupBeforeCompletionSend => &diagnostics.terminal_before_completion_send,
    };
    *mutex_lock(slot) = Some(FenceHold {
        run_id: original.id,
        reached,
        release: released,
        delivered: undelivered.then_some(delivery_result),
    });

    finalization::input(client, &original, b"original\n").await;
    let reaped_state = tokio::time::timeout(LIMIT, parked).await.unwrap().unwrap();
    assert_eq!(reaped_state, EXIT);
    assert!(run.child_reaped());
    let before = tokio::time::timeout(LIMIT, async {
        loop {
            let before = client.status(original.id).await.unwrap();
            if before
                .native_service
                .as_ref()
                .is_some_and(|service| matches!(service.output, NativeOutputStatus::Closed {}))
            {
                break before;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the actual reader must reach terminal EOF before the fence");
    assert_eq!((before.id, before.pid), (original.id, original.pid));
    assert_eq!(before.latest_output_bytes, RAW.len() as u64);
    assert!(
        before.state.is_running(),
        "no finalizer has accepted this exit"
    );
    expect_original_raw(client, &original, RAW).await;
    store.barrier().unwrap();
    assert_eq!(
        client
            .status(original.id)
            .await
            .unwrap()
            .durable_output_bytes,
        Some(RAW.len() as u64),
        "the original raw tail is already durably confirmed at the cut"
    );
    let (report, snapshot_at_fence) = tokio::sync::oneshot::channel();
    *mutex_lock(&diagnostics.terminal_fence_snapshot) = Some(FenceObserver {
        run_id: original.id,
        report,
    });
    let mut release = Some(release);
    let mut delivered = Some(delivered);
    let hold_at_send = match delivery {
        Delivery::BeforeHandoff => Some(&diagnostics.before_completion),
        Delivery::DuringHandoff => Some(&diagnostics.after_shutdown_handoff),
        Delivery::AfterReceiverClosed | Delivery::AfterRegistryDropped => None,
    };
    if let Some(hold) = hold_at_send {
        assert!(undelivered);
        let release = release.take().unwrap();
        let delivered = delivered.take().unwrap();
        *mutex_lock(hold) = Some(Box::new(move || {
            release.send(()).unwrap();
            assert!(
                delivered.recv_timeout(LIMIT).unwrap(),
                "buffered result must reach the open receiver"
            );
        }));
    }
    let stalled = matches!(delivery, Delivery::BeforeHandoff).then(|| borrow_owner_commands(owner));
    let paused = matches!(delivery, Delivery::DuringHandoff).then(|| store.pause_next_finalize());
    let reason = fence_live_owner(owner, fence);
    if !undelivered {
        release.take().unwrap().send(()).unwrap();
    }
    if let Some((entered, release)) = paused {
        entered.recv_timeout(LIMIT).unwrap();
        assert!(
            run.is_running(),
            "the original Exit must wait for its durable publication"
        );
        assert!(!run.native_control().unwrap().entry_retired());
        release.send(()).unwrap();
    }
    if let Some(stalled) = stalled {
        wait_for_exit(client, original.id).await;
        assert!(
            !owner
                .inner
                .completion_finished
                .load(std::sync::atomic::Ordering::Acquire)
        );
        drop(stalled);
    }
    await_owner_retirement(owner).await;
    let at_fence = snapshot_at_fence.await.unwrap();
    eprintln!("cut={cut:?} fence={fence:?} delivery={delivery:?} at_fence={at_fence:?}");
    assert!(at_fence.reader_closed && !at_fence.queued);
    assert_eq!(at_fence.cleaning, undelivered);
    assert_eq!(
        at_fence.entry_terminal,
        if undelivered { None } else { Some(EXIT) }
    );
    assert!(mutex_lock(slot).is_none());
    assert_eq!(*mutex_lock(&owner.inner.completion), Some(reason));
    if matches!(delivery, Delivery::AfterRegistryDropped) {
        let original_run = Arc::downgrade(&run);
        let registry_owner = Arc::downgrade(&server.manager);
        drop(events);
        drop(guard);
        drop(run);
        server.abort_and_wait().await;
        tokio::time::timeout(LIMIT, async {
            while registry_owner.strong_count() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the server and Registry must release all external owners");
        assert_eq!(
            original_run.strong_count(),
            1,
            "only the in-flight handoff owns the original Run"
        );
        release.unwrap().send(()).unwrap();
        assert!(!delivered.unwrap().recv_timeout(LIMIT).unwrap());
        assert_eq!(
            original_run.strong_count(),
            0,
            "the original outcome must consume its handoff"
        );
        store.assert_exclusive_owner();
        drop(store);
        assert_eq!(cold_terminal(&state, &original), (EXIT, original.pid));
        return;
    }
    // At this boundary the owner has actually dropped its completion receiver.
    if let Some(release) = release {
        release.send(()).unwrap();
        assert!(
            !delivered.unwrap().recv_timeout(LIMIT).unwrap(),
            "the original worker must finish against the closed receiver"
        );
    }

    let after = client.status(original.id).await.unwrap();
    assert_eq!((after.id, after.pid), (original.id, original.pid));
    assert!(run.child_reaped());
    assert!(
        after
            .native_service
            .as_ref()
            .is_some_and(|service| service.owner == NativeOwnerStatus::Stopped { reason })
    );
    let (view, snapshot) = client.attach(original.id, 0).await.unwrap();
    assert_eq!(
        (snapshot.run.id, snapshot.run.pid),
        (original.id, original.pid)
    );
    assert_eq!(snapshot.replay.first_available_byte, 0);
    assert_eq!(replay_bytes(&snapshot.replay.chunks), RAW);
    drop(view);
    let mut exits = Vec::new();
    while let Ok(record) = events.receiver.try_recv() {
        match record.event().as_deref() {
            Some(RunEvent::Exited { state }) => exits.push(state.clone()),
            Some(RunEvent::Gap { .. }) => panic!("a proven clean reader must never gain a Gap"),
            _ => {}
        }
    }
    assert_eq!(
        client.status(neighbor.id).await.unwrap().state,
        RunState::Exited {
            code: 23,
            signal: None,
        }
    );
    let retired = run.native_control().unwrap().entry_retired();
    eprintln!(
        "cut={cut:?} fence={fence:?} owner={:?} original_pid={:?} reaped={reaped_state:?} bytes={:?} online_state={:?} exits={exits:?} retired={retired} native={:?}",
        reason, original.pid, RAW, after.state, after.native_service
    );
    drop(events);
    drop(guard);
    drop(run);
    server.abort_and_wait().await;
    store.assert_exclusive_owner();
    drop(store);

    let (recovered_state, recovered_pid) = cold_terminal(&state, &original);
    assert_eq!(
        (after.state, exits, retired, recovered_state, recovered_pid),
        (EXIT, vec![EXIT], true, EXIT, original.pid),
        "fully drained and reaped exit should survive its original handoff"
    );
}

fn cold_terminal(state: &Path, original: &RunInfo) -> (RunState, Option<u32>) {
    let (_, restored) = Persistence::open(state).unwrap();
    let saved = restored
        .into_iter()
        .find(|item| item.info.id == original.id)
        .unwrap();
    assert_eq!(replay_bytes(&saved.replay.chunks), RAW);
    assert!(saved.source_gap_after_byte.is_none());
    eprintln!(
        "recovered_state={:?} recovered_pid={:?} recovered_raw_bytes={} source_gap=None",
        saved.info.state,
        saved.info.pid,
        RAW.len()
    );
    (saved.info.state, saved.info.pid)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn received_drained_terminal_on_owner_shutdown() {
    check_fence(Cut::BeforeFinalizeQueue, Fence::ShutdownCommand).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn received_drained_terminal_on_wake_failure() {
    check_fence(Cut::BeforeFinalizeQueue, Fence::BrokenWakePeer).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn undelivered_drained_cleanup_on_owner_shutdown() {
    check_fence(Cut::CleanupBeforeCompletionSend, Fence::ShutdownCommand).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn undelivered_drained_cleanup_on_wake_failure() {
    check_fence(Cut::CleanupBeforeCompletionSend, Fence::BrokenWakePeer).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn drained_cleanup_buffered_before_shutdown_handoff() {
    check_fence_with_delivery(
        Cut::CleanupBeforeCompletionSend,
        Fence::ShutdownCommand,
        Delivery::BeforeHandoff,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn drained_cleanup_buffered_during_shutdown_handoff() {
    check_fence_with_delivery(
        Cut::CleanupBeforeCompletionSend,
        Fence::BrokenWakePeer,
        Delivery::DuringHandoff,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn drained_cleanup_retains_original_run_after_registry_is_dropped() {
    check_fence_with_delivery(
        Cut::CleanupBeforeCompletionSend,
        Fence::BrokenWakePeer,
        Delivery::AfterRegistryDropped,
    )
    .await;
}

struct ParkedCleanup {
    reached: tokio::sync::oneshot::Receiver<RunState>,
    release: mpsc::Sender<()>,
    delivered: mpsc::Receiver<bool>,
}

fn park_cleanup(owner: &NativeRunOwner, run_id: RunId) -> ParkedCleanup {
    let (reached_tx, reached) = tokio::sync::oneshot::channel();
    let (release, released) = mpsc::channel();
    let (delivered_tx, delivered) = mpsc::channel();
    *mutex_lock(&owner.inner.diagnostics.terminal_before_completion_send) = Some(FenceHold {
        run_id,
        reached: reached_tx,
        release: released,
        delivered: Some(delivered_tx),
    });
    ParkedCleanup {
        reached,
        release,
        delivered,
    }
}

async fn reaped_state(reached: tokio::sync::oneshot::Receiver<RunState>) -> RunState {
    tokio::time::timeout(LIMIT, reached).await.unwrap().unwrap()
}

async fn start_marked_private(
    client: ctxmux_client::Client,
    marker: std::path::PathBuf,
) -> Result<RunInfo, ctxmux_client::ClientError> {
    let key = ctxmux_protocol::CreateOperationKey::new("private-original").unwrap();
    let spec = ctxmux_protocol::RunSpec {
        program: "/bin/sh".into(),
        args: vec![
            "-c".into(),
            r#"printf PRIVATE; printf '%s' "$$" > "$MARKER"; exec /bin/cat"#.into(),
        ],
        env: std::collections::BTreeMap::from([(
            "MARKER".into(),
            marker.to_string_lossy().into_owned(),
        )]),
        cwd: None,
        initial_size: ctxmux_protocol::TerminalSize::default(),
        declared_inputs: Vec::new(),
        terminal_replies: None,
    };
    client.start_with_operation_key(spec, key).await
}

async fn wait_for_durable_eof(client: &ctxmux_client::Client, original: &RunInfo) {
    tokio::time::timeout(LIMIT, async {
        loop {
            let status = client.status(original.id).await.unwrap();
            if status.durable_output_bytes == Some(RAW.len() as u64)
                && status
                    .native_service
                    .as_ref()
                    .is_some_and(|x| matches!(x.output, NativeOutputStatus::Closed {}))
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

async fn wait_for_marker(marker: &Path, pid: Option<u32>) {
    tokio::time::timeout(LIMIT, async {
        while std::fs::read_to_string(marker)
            .ok()
            .and_then(|s| s.parse::<u32>().ok())
            != pid
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

fn check_cold_recovery(state: &Path, original: &RunInfo, rolled_back: RunId) {
    let (_owner, restored) = Persistence::open(state).unwrap();
    assert!(restored.iter().all(|r| r.info.id != rolled_back));
    let saved = restored.iter().find(|r| r.info.id == original.id).unwrap();
    assert_eq!(
        (saved.info.pid, saved.info.state.clone()),
        (original.pid, EXIT)
    );
    assert_eq!(replay_bytes(&saved.replay.chunks), RAW);
    assert!(saved.source_gap_after_byte.is_none());
}

fn rerun_without_other_tests(test_name: &str) -> bool {
    const ISOLATED: &str = "CTXMUX_ISOLATED_PTY_FENCE";
    if std::env::var_os(ISOLATED).is_some() {
        return false;
    }

    // Open the PTY in the isolated process. An unrelated fork in the test
    // runner could otherwise keep the slave open until exec.
    let module = module_path!().split_once("::").unwrap().1;
    let test = format!("{module}::{test_name}");
    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .args([test.as_str(), "--exact", "--nocapture"])
        .env(ISOLATED, "1")
        .output()
        .unwrap();
    assert!(
        child.status.success() && String::from_utf8_lossy(&child.stdout).contains("1 passed"),
        "isolated PTY fence {test_name} failed: {}",
        String::from_utf8_lossy(&child.stderr)
    );
    true
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rollback_and_original_terminal_share_the_same_shutdown_handoff() {
    use ctxmux_protocol::StorageTransactionOutcome;

    if rerun_without_other_tests("rollback_and_original_terminal_share_the_same_shutdown_handoff") {
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let state = dir.path().join("state");
    let marker = dir.path().join("private.pid");
    let (store, recovered) = Persistence::open(&state).unwrap();
    let (hook, mut spawned) = crate::tests::creation::creation_hook(
        crate::CreationHookPoint::AfterSpawnWithRunHold,
        false,
    );
    let server = InProcessServer::start(Arc::new(RunManager {
        creation_hook: Some(hook.clone()),
        ..RunManager::persistent(store.clone(), recovered)
    }));
    let owner = &server.manager.native_runs;
    let original = finalization::start_shell(&server.client).await;
    let pub_job = park_cleanup(owner, original.id);
    finalization::input(&server.client, &original, b"original\n").await;
    assert_eq!(reaped_state(pub_job.reached).await, EXIT);
    wait_for_durable_eof(&server.client, &original).await;

    hook.arm();
    store.fail_next_start_before_commit();
    let private_request = tokio::spawn(start_marked_private(server.client.clone(), marker.clone()));
    tokio::time::timeout(LIMIT, spawned.recv())
        .await
        .unwrap()
        .unwrap();
    let private = mutex_lock(&hook.captured_runs)[0].clone();
    wait_for_marker(&marker, private.pid).await;
    let private_job = park_cleanup(owner, private.id);
    hook.release();
    let err = private_request.await.unwrap().unwrap_err();
    assert!(
        matches!(err, ctxmux_client::ClientError::Protocol{storage_failure:Some(ref s),..} if s.transaction_outcome==StorageTransactionOutcome::NotCommitted)
    );
    let private_status = reaped_state(private_job.reached).await;
    assert!(private.child_reaped());
    assert!(matches!(
        private.output_publication.get(),
        Some(crate::OutputPublication::RolledBack)
    ));
    let (report, at_fence) = tokio::sync::oneshot::channel();
    *mutex_lock(&owner.inner.diagnostics.terminal_fence_snapshot) = Some(FenceObserver {
        run_id: private.id,
        report,
    });
    fence_live_owner(owner, Fence::ShutdownCommand);
    await_owner_retirement(owner).await;
    let snapshot = at_fence.await.unwrap();
    // Confirmed rollback authorizes discarding private bytes before this
    // fence. The reaped result, however, is still held by the cleanup worker.
    // The pending-creation case below separately requires the unread tail.
    assert!(
        snapshot.cleaning && !snapshot.queued && snapshot.entry_terminal.is_none(),
        "expected the original cleanup in flight at shutdown: {snapshot:?}"
    );
    if let Some(flags) = snapshot.reader_flags {
        assert!(
            flags.contains(rustix::event::PollFlags::HUP),
            "{snapshot:?}"
        );
    }
    pub_job.release.send(()).unwrap();
    private_job.release.send(()).unwrap();
    assert!(!pub_job.delivered.recv_timeout(LIMIT).unwrap());
    assert!(!private_job.delivered.recv_timeout(LIMIT).unwrap());
    wait_for_exit(&server.client, original.id).await;
    expect_original_raw(&server.client, &original, RAW).await;
    let online = server.client.status(original.id).await.unwrap();
    assert_eq!((online.pid, online.state), (original.pid, EXIT));
    let rolled_back = private.id;
    let child_pid = private.pid;
    drop(private);
    hook.release_captured_runs();
    let outstanding = server
        .manager
        .unpublished_cleanups
        .wait_until(Instant::now() + Duration::from_millis(100));
    server.abort_and_wait().await;
    store.assert_exclusive_owner();
    drop(store);
    check_cold_recovery(&state, &original, rolled_back);
    eprintln!(
        "private={rolled_back}/{child_pid:?} reaped={private_status:?} at_fence={snapshot:?} outstanding={outstanding:?} original={}/{:?} cold_exit=37 raw={RAW:?} no_gap=true",
        original.id, original.pid
    );
    assert!(
        outstanding.is_empty(),
        "confirmed rollback must release its private owners at the same fence: {outstanding:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_cleanup_before_creation_rollback_releases_original_reader() {
    use ctxmux_protocol::StorageTransactionOutcome;
    use rustix::process::{Pid, Signal, kill_process};

    if rerun_without_other_tests(
        "shutdown_cleanup_before_creation_rollback_releases_original_reader",
    ) {
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let state = dir.path().join("state");
    let marker = dir.path().join("private.pid");
    let (store, recovered) = Persistence::open(&state).unwrap();
    let (hook, mut spawned) = crate::tests::creation::creation_hook(
        crate::CreationHookPoint::AfterSpawnWithRunHold,
        false,
    );
    let server = InProcessServer::start(Arc::new(RunManager {
        creation_hook: Some(hook.clone()),
        ..RunManager::persistent(store.clone(), recovered)
    }));
    let owner = &server.manager.native_runs;
    let original = finalization::start_shell(&server.client).await;
    let original_cleanup = park_cleanup(owner, original.id);
    finalization::input(&server.client, &original, b"original\n").await;
    assert_eq!(reaped_state(original_cleanup.reached).await, EXIT);
    wait_for_durable_eof(&server.client, &original).await;

    hook.arm();
    store.fail_next_start_before_commit();
    let private_request = tokio::spawn(start_marked_private(server.client.clone(), marker.clone()));
    tokio::time::timeout(LIMIT, spawned.recv())
        .await
        .unwrap()
        .unwrap();
    let private = mutex_lock(&hook.captured_runs)[0].clone();
    wait_for_marker(&marker, private.pid).await;
    let private_cleanup = park_cleanup(owner, private.id);
    let child_pid = Pid::from_raw(private.pid.unwrap().try_into().unwrap()).unwrap();
    kill_process(child_pid, Signal::TERM).unwrap();
    let private_exit = reaped_state(private_cleanup.reached).await;
    assert!(private.child_reaped());
    assert!(private.output_publication.get().is_none());
    let (report, at_fence) = tokio::sync::oneshot::channel();
    *mutex_lock(&owner.inner.diagnostics.terminal_fence_snapshot) = Some(FenceObserver {
        run_id: private.id,
        report,
    });
    fence_live_owner(owner, Fence::BrokenWakePeer);
    await_owner_retirement(owner).await;
    let snapshot = at_fence.await.unwrap();
    snapshot.assert_unread_output_at_hangup();
    private_cleanup.release.send(()).unwrap();
    assert!(!private_cleanup.delivered.recv_timeout(LIMIT).unwrap());
    assert!(private.output_publication.get().is_none());

    hook.release();
    original_cleanup.release.send(()).unwrap();
    assert!(!original_cleanup.delivered.recv_timeout(LIMIT).unwrap());
    let error = tokio::time::timeout(LIMIT, private_request)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert!(
        matches!(error, ctxmux_client::ClientError::Protocol{storage_failure:Some(ref s),..} if s.transaction_outcome==StorageTransactionOutcome::NotCommitted)
    );
    assert!(matches!(
        private.output_publication.get(),
        Some(crate::OutputPublication::RolledBack)
    ));
    wait_for_exit(&server.client, original.id).await;
    expect_original_raw(&server.client, &original, RAW).await;
    let online = server.client.status(original.id).await.unwrap();
    assert_eq!((online.pid, online.state), (original.pid, EXIT));
    let rolled_back = private.id;
    drop(private);
    hook.release_captured_runs();
    let outstanding = server
        .manager
        .unpublished_cleanups
        .wait_until(Instant::now() + Duration::from_millis(100));
    server.abort_and_wait().await;
    store.assert_exclusive_owner();
    drop(store);
    check_cold_recovery(&state, &original, rolled_back);
    eprintln!(
        "cleanup completed before rollback: private={rolled_back}/{child_pid:?} exit={private_exit:?} fence={snapshot:?} outstanding={outstanding:?} original={}/{:?} cold_exit=37 raw={RAW:?} no_gap=true",
        original.id, original.pid
    );
    assert!(
        outstanding.is_empty(),
        "confirmed late rollback must release its original private reader: {outstanding:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_recovers_late_creation_commit_with_original_startup_output() {
    if rerun_without_other_tests(
        "shutdown_recovers_late_creation_commit_with_original_startup_output",
    ) {
        return;
    }

    verify_reaped_creation_output(
        crate::CreationHookPoint::AfterSpawnWithRunHold,
        false,
        false,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_recovers_bound_creation_after_shared_journal_unlocks() {
    if rerun_without_other_tests("shutdown_recovers_bound_creation_after_shared_journal_unlocks") {
        return;
    }
    verify_reaped_creation_output(
        crate::CreationHookPoint::BeforePersistentRegistryConsume,
        true,
        false,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_consumes_cleanup_delivered_after_original_creation_publishes() {
    if rerun_without_other_tests(
        "shutdown_consumes_cleanup_delivered_after_original_creation_publishes",
    ) {
        return;
    }
    verify_reaped_creation_output(
        crate::CreationHookPoint::BeforePersistentRegistryConsume,
        true,
        true,
    )
    .await;
}

#[allow(
    clippy::too_many_lines,
    reason = "one real PTY and the same Run cross the shutdown, publication and original-format restart boundaries"
)]
async fn verify_reaped_creation_output(
    point: crate::CreationHookPoint,
    hold_journal: bool,
    deliver_after_publication: bool,
) {
    use rustix::process::{Pid, Signal, kill_process};

    let dir = tempfile::tempdir().unwrap();
    let state = dir.path().join("state");
    let marker = dir.path().join("private.pid");
    let (store, recovered) = Persistence::open(&state).unwrap();
    let (hook, mut spawned) = crate::tests::creation::creation_hook(point, false);
    let server = InProcessServer::start(Arc::new(RunManager {
        creation_hook: Some(hook.clone()),
        ..RunManager::persistent(store.clone(), recovered)
    }));
    let owner = &server.manager.native_runs;
    let neighbor = finalization::start_shell(&server.client).await;
    finalization::input(&server.client, &neighbor, b"neighbor\n").await;
    server.client.stop_once(neighbor.id).await.unwrap();
    wait_for_exit(&server.client, neighbor.id).await;
    expect_original_raw(&server.client, &neighbor, b"READYneighbor\0").await;

    hook.arm();
    let request = tokio::spawn(start_marked_private(server.client.clone(), marker.clone()));
    tokio::time::timeout(LIMIT, spawned.recv())
        .await
        .unwrap()
        .unwrap();
    let private = mutex_lock(&hook.captured_runs)[0].clone();
    wait_for_marker(&marker, private.pid).await;
    let cleanup = park_cleanup(owner, private.id);
    let child = Pid::from_raw(private.pid.unwrap().try_into().unwrap()).unwrap();
    kill_process(child, Signal::TERM).unwrap();
    let exit = reaped_state(cleanup.reached).await;
    assert!(private.child_reaped());
    let journal = hold_journal.then(|| private.durable_output().unwrap().published());
    let (report, at_fence) = tokio::sync::oneshot::channel();
    *mutex_lock(&owner.inner.diagnostics.terminal_fence_snapshot) = Some(FenceObserver {
        run_id: private.id,
        report,
    });
    fence_live_owner(owner, Fence::BrokenWakePeer);
    await_owner_retirement(owner).await;
    at_fence.await.unwrap().assert_unread_output_at_hangup();
    let guard = journal.map(mutex_lock);
    let wait = hold_journal.then(|| {
        let (signal, wait) = mpsc::channel();
        *mutex_lock(&owner.inner.diagnostics.retirement_journal_wait) = Some((private.id, signal));
        wait
    });

    let mut delivery = Some((cleanup.release, cleanup.delivered));
    if !deliver_after_publication {
        let (release, delivered) = delivery.take().unwrap();
        release.send(()).unwrap();
        assert!(!delivered.recv_timeout(LIMIT).unwrap());
    }
    hook.release();
    let committed = tokio::time::timeout(LIMIT, request)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!((committed.id, committed.pid), (private.id, private.pid));
    if let Some((release, delivered)) = delivery {
        release.send(()).unwrap();
        assert!(!delivered.recv_timeout(LIMIT).unwrap());
    }
    if let Some(wait) = wait {
        wait.recv_timeout(LIMIT)
            .expect("the original reader actually attempts a funded turn");
        let withheld = server.client.status(private.id).await.unwrap();
        assert!(withheld.state.is_running());
        assert_eq!(withheld.latest_output_bytes, 0);
        assert!(!private.native_control().unwrap().entry_retired());
        expect_original_raw(&server.client, &neighbor, b"READYneighbor\0").await;
    }
    drop(guard);

    wait_for_exit(&server.client, private.id).await;
    let (attachment, snapshot) = server.client.attach(private.id, 0).await.unwrap();
    assert_eq!(snapshot.run.state, exit);
    assert_eq!(replay_bytes(&snapshot.replay.chunks), b"PRIVATE");
    drop(attachment);
    tokio::time::timeout(LIMIT, async {
        while !private.native_control().unwrap().entry_retired() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    drop(private);
    hook.release_captured_runs();
    server.abort_and_wait().await;
    store.assert_exclusive_owner();
    drop(store);

    let (_owner, restored) = Persistence::open(&state).unwrap();
    let saved = restored
        .iter()
        .find(|run| run.info.id == committed.id)
        .unwrap();
    assert_eq!(saved.info.pid, committed.pid);
    assert_eq!(saved.info.state, exit);
    assert_eq!(replay_bytes(&saved.replay.chunks), b"PRIVATE");
    assert!(saved.source_gap_after_byte.is_none());
}
