#![cfg(unix)]

use std::{
    collections::BTreeMap,
    os::unix::fs::{PermissionsExt, symlink},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};

#[path = "support/runtime_identity.rs"]
mod runtime_identity;
use runtime_identity::assert_runtime_identity;

use ctxmux_client::{Attachment, Client, ClientError, replay_bytes};
use ctxmux_protocol::{
    CommandDisposition, CreateOperationKey, CreationRetirement, CreationRetirementObservation,
    ErrorCode, ForkFidelity, ForkPlan, InterruptionReason, RunEvent, RunId, RunInfo, RunSpec,
    RunState, RuntimeIdPersistence, TerminalSize,
};
use ctxmux_test_support::{daemon_spawn_permit, scaled};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::time::{sleep, timeout};

struct Daemon {
    child: Child,
    socket: PathBuf,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn detached_paced_output_commits_during_silence_and_recovers_after_crash() {
    let temp = TempDir::new().unwrap();
    let state_dir = temp.path().join("state");
    let socket = temp.path().join("ctxmux.sock");
    let mut first = Daemon::start(socket.clone(), &state_dir).await;
    let client = first.client();
    let run = client.start(shell_spec(
        "stty -echo; printf ready; read go; i=0; while [ $i -lt 20 ]; do printf x; sleep 0.003; i=$((i+1)); done; printf tail; read end",
    )).await.unwrap();
    let (attachment, snapshot) = client.attach(run.id, 0).await.unwrap();
    let mut ready = replay_bytes(&snapshot.replay.chunks);
    timeout(scaled(Duration::from_secs(5)), async {
        while ready.len() < 5 {
            match attachment.next_event().await.unwrap().unwrap() {
                RunEvent::Output { chunk, .. } => ready.extend_from_slice(&chunk.data),
                RunEvent::ServiceChanged { service } => {
                    assert_live_ready_service(
                        &service,
                        run.spec
                            .as_ref()
                            .expect("newly started Native Run has its specification")
                            .initial_size,
                    );
                }
                RunEvent::Resized { size, .. } => panic!("no resize precedes READY: {size:?}"),
                RunEvent::Gap {
                    latest_output_bytes,
                    ..
                } => {
                    panic!("READY bytes were lost at {latest_output_bytes}");
                }
                RunEvent::ObservationDiscontinuity => panic!("READY observation was lost"),
                RunEvent::Tmux { event } => panic!("Native READY received tmux event: {event:?}"),
                RunEvent::Exited { state } => panic!("Native child exited before READY: {state:?}"),
                RunEvent::Interrupted { reason } => {
                    panic!("Native child was interrupted before READY: {reason:?}");
                }
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(ready, b"ready");
    drop(attachment);
    client.input(run.id, b"go\n".to_vec()).await.unwrap();
    drop(client);

    let expected = b"readyxxxxxxxxxxxxxxxxxxxxtail";
    let observer = first.client();
    timeout(scaled(Duration::from_secs(5)), async {
        loop {
            let info = observer.status(run.id).await.unwrap();
            assert!(
                info.state.is_running(),
                "the detached Run waits for its next input"
            );
            if info.durable_output_bytes == Some(expected.len() as u64) {
                break;
            }
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the final quiet batch commits without exit or another append");
    first.kill_and_wait();
    let second = Daemon::start(socket, &state_dir).await;
    let client = second.client();
    let info = client.status(run.id).await.unwrap();
    assert!(matches!(
        info.state,
        RunState::Interrupted {
            reason: InterruptionReason::DaemonRestart
        }
    ));
    assert_eq!(info.durable_output_bytes, Some(expected.len() as u64));
    let (mut attachment, snapshot) = client.attach(run.id, 0).await.unwrap();
    assert_eq!(replay_bytes(&snapshot.replay.chunks), expected);
    assert!(matches!(
        terminal_event(&mut attachment).await,
        RunEvent::Interrupted {
            reason: InterruptionReason::DaemonRestart
        }
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delivered_output_remains_replayable_when_daemon_dies_before_commit() {
    check_published_tail(false).await;
}

#[cfg(target_os = "macos")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delivered_output_can_replay_while_original_replay_file_is_unwritable() {
    check_published_tail(true).await;
}

struct ReplayWriteFence(PathBuf);
impl ReplayWriteFence {
    fn set(&self, flag: &str) {
        assert!(
            Command::new("/usr/bin/chflags")
                .arg(flag)
                .arg(&self.0)
                .status()
                .unwrap()
                .success()
        );
    }
}
impl Drop for ReplayWriteFence {
    fn drop(&mut self) {
        let _ = Command::new("/usr/bin/chflags")
            .arg("nouchg")
            .arg(&self.0)
            .status();
    }
}

#[allow(
    clippy::too_many_lines,
    reason = "the same PTY fixture proves the delivered tail across original-owner departure and recovery"
)]
async fn check_published_tail(fence_recovered_writer: bool) {
    async fn wait_for_durable_prefix(client: &Client, id: RunId, through: u64) {
        timeout(scaled(Duration::from_secs(5)), async {
            loop {
                if client.status(id).await.unwrap().durable_output_bytes == Some(through) {
                    break;
                }
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("prefix is durable before blocking the database writer");
    }

    async fn observe_tail(view: &Attachment) {
        let mut seen = Vec::new();
        timeout(scaled(Duration::from_secs(5)), async {
            while seen.len() < 4 {
                match view.next_event().await.unwrap().expect("live tail event") {
                    RunEvent::Output { chunk, .. } => {
                        assert_eq!(chunk.start_byte, 6 + seen.len() as u64);
                        seen.extend_from_slice(&chunk.data);
                    }
                    RunEvent::ServiceChanged { .. } => {}
                    other => panic!("live tail must arrive in order: {other:?}"),
                }
            }
        })
        .await
        .expect("live output is independent of SQLite commit");
        assert_eq!(seen, b"tail");
    }

    let temp = TempDir::new().unwrap();
    let state = temp.path().join("state");
    let socket = temp.path().join("ctxmux.sock");
    let mut original = Daemon::start(socket.clone(), &state).await;
    let client = original.client();
    let identity = client.runtime_info().await.unwrap();
    let run = client
        .start(shell_spec(
            "stty -echo; printf prefix; read go; printf tail; read end",
        ))
        .await
        .unwrap();
    wait_for_durable_prefix(&client, run.id, 6).await;
    let (raw, _) = client.attach(run.id, 6).await.unwrap();
    let (terminal, _) = client.attach_terminal(run.id, 6).await.unwrap();
    let peer = client
        .start(shell_spec(
            r#"stty -echo; printf ready!; read input; printf %s "$input"; read end"#,
        ))
        .await
        .unwrap();
    wait_for_durable_prefix(&client, peer.id, 6).await;
    let (peer_raw, _) = client.attach(peer.id, 6).await.unwrap();

    let writer_lock = rusqlite::Connection::open(state.join("state.sqlite3")).unwrap();
    let write_fence = fence_recovered_writer.then(|| {
        let file: String = writer_lock
            .query_row(
                "SELECT replay_file FROM runtime_meta WHERE singleton=1",
                [],
                |row| row.get(0),
            )
            .unwrap();
        let fence = ReplayWriteFence(state.join("replay").join(file));
        fence.set("uchg");
        assert_eq!(
            std::fs::OpenOptions::new()
                .append(true)
                .open(&fence.0)
                .unwrap_err()
                .kind(),
            std::io::ErrorKind::PermissionDenied
        );
        fence
    });
    writer_lock
        .execute_batch("PRAGMA busy_timeout=5000; BEGIN IMMEDIATE;")
        .unwrap();
    client.input(run.id, b"go\n".to_vec()).await.unwrap();
    client.input(peer.id, b"tail\n".to_vec()).await.unwrap();
    tokio::join!(
        observe_tail(&raw),
        observe_tail(&terminal),
        observe_tail(&peer_raw)
    );
    let seen = client.status(run.id).await.unwrap();
    assert!(seen.state.is_running());
    assert_eq!(seen.latest_output_bytes, 10);
    assert_eq!(seen.durable_output_bytes, Some(6));
    original.kill_and_wait();
    writer_lock.execute_batch("ROLLBACK").unwrap();
    drop(writer_lock);

    let opens = if fence_recovered_writer { 2 } else { 1 };
    for pass in 1..=opens {
        let mut reopened = Daemon::start(socket.clone(), &state).await;
        let recovered = reopened.client();
        let after = recovered.runtime_info().await.unwrap();
        assert_eq!(after.runtime_id, identity.runtime_id);
        assert_ne!(after.daemon_instance_id, identity.daemon_instance_id);
        for (id, expected) in [(run.id, b"prefixtail"), (peer.id, b"ready!tail")] {
            let status = recovered.status(id).await.unwrap();
            if fence_recovered_writer {
                assert_eq!(status.durable_output_bytes, Some(6));
            }
            assert_eq!(
                status.state,
                RunState::Interrupted {
                    reason: InterruptionReason::DaemonRestart
                }
            );
            assert_eq!(
                status.latest_output_bytes, 10,
                "the same Run retains all publicly delivered bytes"
            );
            let (_, replay) = recovered.attach(id, 0).await.unwrap();
            assert_eq!(replay.replay.first_available_byte, 0);
            assert!(!replay.replay.truncated);
            assert_eq!(replay_bytes(&replay.replay.chunks), expected);
            let (_, resume) = recovered.attach(id, 10).await.unwrap();
            assert!(resume.replay.chunks.is_empty());
            assert_eq!(resume.replay.latest_output_bytes, 10);
            assert!(!resume.replay.truncated);
        }
        if pass == opens {
            drop(write_fence);
            wait_for_durable_prefix(&recovered, run.id, 10).await;
            wait_for_durable_prefix(&recovered, peer.id, 10).await;
            return;
        }
        reopened.kill_and_wait();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shared_output_credit_returns_to_an_independent_run_after_commit() {
    async fn wait_head(client: &Client, id: RunId, latest: u64, durable: u64) {
        timeout(scaled(Duration::from_secs(5)), async {
            loop {
                let run = client.status(id).await.unwrap();
                if run.latest_output_bytes == latest && run.durable_output_bytes == Some(durable) {
                    return;
                }
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
    }

    let temp = TempDir::new().unwrap();
    let state = temp.path().join("state");
    let daemon = Daemon::start_with_policy(
        temp.path().join("ctxmux.sock"),
        &state,
        json!({ "hot_output_bytes": 8192 }),
    )
    .await;
    let client = daemon.client();
    let spec = shell_spec(r#"stty -echo; printf ready; read input; printf %s "$input"; read end"#);
    let first = client.start(spec.clone()).await.unwrap();
    wait_head(&client, first.id, 5, 5).await;
    let peer = client.start(spec).await.unwrap();
    wait_head(&client, peer.id, 5, 5).await;

    let writer_lock = rusqlite::Connection::open(state.join("state.sqlite3")).unwrap();
    writer_lock
        .execute_batch("PRAGMA busy_timeout=5000; BEGIN IMMEDIATE;")
        .unwrap();
    client.input(first.id, b"debt\n".to_vec()).await.unwrap();
    wait_head(&client, first.id, 9, 5).await;
    // The only slot belongs to first's four uncommitted bytes. The peer
    // accepts stdin while its Native reader waits for the original owner.
    let (peer_output, _) = client.attach(peer.id, 5).await.unwrap();
    client.input(peer.id, b"ok\n".to_vec()).await.unwrap();
    timeout(scaled(Duration::from_secs(5)), async {
        loop {
            let status = client.status(peer.id).await.unwrap();
            assert_eq!(status.latest_output_bytes, 5);
            if matches!(
                status.native_service.unwrap().output,
                ctxmux_protocol::NativeOutputStatus::Backpressured {}
            ) {
                break;
            }
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("peer waits without draining unfunded output");
    writer_lock.execute_batch("ROLLBACK").unwrap();
    drop(writer_lock);

    let peer_result = timeout(scaled(Duration::from_secs(5)), async {
        loop {
            if let RunEvent::Output { chunk, .. } = peer_output.next_event().await.unwrap().unwrap()
            {
                assert_eq!((chunk.start_byte, chunk.end_byte), (5, 7));
                assert_eq!(chunk.data, b"ok");
                break;
            }
        }
    })
    .await;
    if peer_result.is_err() {
        let snapshot = timeout(scaled(Duration::from_secs(1)), async {
            (
                client.status(first.id).await,
                client.observe_storage(first.id).await,
                client.status(peer.id).await,
                client.observe_storage(peer.id).await,
            )
        })
        .await;
        panic!("committing the first Run must wake the original peer reader: {snapshot:?}");
    }
    wait_head(&client, peer.id, 7, 7).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn recovered_creation_keys_resolve_before_current_fork_state_checks() {
    let temp = TempDir::new().expect("create creation recovery fixture");
    let state_dir = temp.path().join("state");
    let socket = temp.path().join("ctxmux.sock");
    let parent_key = CreateOperationKey::new("persistent-parent-start").unwrap();
    let child_key = CreateOperationKey::new("persistent-level-b-child").unwrap();
    let parent_spec = shell_spec("exec /bin/sleep 60");
    let child_spec = shell_spec("printf 'persistent-child'");

    let mut first = Daemon::start(socket.clone(), &state_dir).await;
    let first_client = first.client();
    let parent = first_client
        .start_with_operation_key(parent_spec.clone(), parent_key.clone())
        .await
        .expect("start persistent parent");
    let child = first_client
        .fork_with_operation_key(
            parent.id,
            ForkPlan::LevelB {
                spec: child_spec.clone(),
            },
            child_key.clone(),
        )
        .await
        .expect("create persistent Level B child");
    wait_terminal(&first_client, child.id).await;
    first.kill_and_wait();

    let second = Daemon::start(socket, &state_dir).await;
    let client = second.client();
    let retried_parent = client
        .start_with_operation_key(parent_spec, parent_key)
        .await
        .expect("recovered Start key returns original Run");
    assert_eq!(retried_parent.id, parent.id);
    assert!(matches!(
        retried_parent.state,
        RunState::Interrupted {
            reason: InterruptionReason::DaemonRestart
        }
    ));

    let retried_child = client
        .fork_with_operation_key(parent.id, ForkPlan::LevelB { spec: child_spec }, child_key)
        .await
        .expect("existing child resolves before historical parent rejection");
    assert_eq!(retried_child.id, child.id);
    assert_invalid_state(
        &client
            .fork_with_operation_key(
                parent.id,
                ForkPlan::LevelB {
                    spec: shell_spec("exit 0"),
                },
                CreateOperationKey::new("fresh-level-b-after-restart").unwrap(),
            )
            .await,
    );
    assert_eq!(client.list().await.expect("list recovered Runs").len(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[allow(
    clippy::too_many_lines,
    reason = "one public lifecycle binds exact keys, healthy retained control and real cold recovery"
)]
async fn retirement_seals_exact_key_preserves_retained_run_and_survives_cold_restart() {
    let directory = TempDir::new().unwrap();
    let state = directory.path().join("state");
    let socket = directory.path().join("ctxmux.sock");
    let mut first = Daemon::start(socket.clone(), &state).await;
    let client = first.client();
    let retired = CreateOperationKey::new("Retired original key").unwrap();
    assert!(matches!(
        client
            .observe_creation_retirement(retired.clone())
            .await
            .unwrap()
            .1,
        CreationRetirementObservation::NotRetired { .. }
    ));
    assert!(
        matches!(client.retire_creation(retired.clone()).await.unwrap().1, CreationRetirement::Retired { operation_key } if operation_key == retired)
    );
    // The existing v1 observation wire keeps exactly its original meaning.
    assert!(matches!(
        client.observe_creation(retired.clone()).await.unwrap().1,
        ctxmux_protocol::CreationObservation::NotRetained { .. }
    ));
    let spec = RunSpec {
        program: "/bin/cat".to_owned(),
        args: vec![],
        ..shell_spec("")
    };
    let rejected = client
        .start_with_operation_key(
            RunSpec {
                program: "/bin/true".to_owned(),
                ..spec.clone()
            },
            retired.clone(),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(rejected, ClientError::Protocol { code: ErrorCode::CreationRetired, creation_failure: Some(failure), .. }
        if failure.operation_key == retired && failure.disposition == CommandDisposition::NotApplied)
    );
    assert!(client.list().await.unwrap().is_empty());
    assert!(matches!(
        client.retire_creation(retired.clone()).await.unwrap().1,
        CreationRetirement::Retired { .. }
    ));

    let retained_key = CreateOperationKey::new("retained original").unwrap();
    let original = client
        .start_with_operation_key(spec.clone(), retained_key.clone())
        .await
        .unwrap();
    let result = client
        .retire_creation(retained_key.clone())
        .await
        .unwrap()
        .1;
    assert!(
        matches!(result, CreationRetirement::Retained { run, operation_key } if run.id == original.id && run.pid == original.pid && operation_key == retained_key)
    );
    client
        .input(original.id, b"still-healthy\n".to_vec())
        .await
        .unwrap();
    assert!(client.status(original.id).await.unwrap().state.is_running());
    let fork = client
        .fork_with_operation_key(original.id, ForkPlan::LevelA, retired.clone())
        .await
        .unwrap_err();
    assert!(matches!(
        fork,
        ClientError::Protocol {
            code: ErrorCode::CreationRetired,
            ..
        }
    ));
    // Byte-exact keys do not erase another key's independent ability to start.
    let neighbor = client
        .start_with_operation_key(
            spec.clone(),
            CreateOperationKey::new("retired original key").unwrap(),
        )
        .await
        .unwrap();
    let stop = client.prepare_stop(original.id).await.unwrap();
    client.stop(stop).await.unwrap();
    let stop = client.prepare_stop(neighbor.id).await.unwrap();
    client.stop(stop).await.unwrap();
    let terminal = client.status(original.id).await.unwrap();
    assert!(!terminal.state.is_running());
    let runtime = client.runtime_info().await.unwrap();
    first.kill_and_wait();
    let second = Daemon::start(socket, &state).await;
    let restarted = second.client();
    let recovered_runtime = restarted.runtime_info().await.unwrap();
    assert_eq!(recovered_runtime.runtime_id, runtime.runtime_id);
    assert_ne!(
        recovered_runtime.daemon_instance_id,
        runtime.daemon_instance_id
    );
    let recovered = restarted.status(original.id).await.unwrap();
    assert_eq!(recovered.pid, original.pid);
    assert_eq!(recovered.state, terminal.state);
    assert!(
        matches!(restarted.observe_creation_retirement(retired.clone()).await.unwrap().1, CreationRetirementObservation::Retired { operation_key } if operation_key == retired)
    );
    let rejected = restarted
        .start_with_operation_key(spec, retired)
        .await
        .unwrap_err();
    assert!(matches!(
        rejected,
        ClientError::Protocol {
            code: ErrorCode::CreationRetired,
            ..
        }
    ));
}

// Small hot allowance forces real cache transitions without a large workload.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sparse_hot_replay_preserves_two_original_runs_and_cold_history() {
    async fn committed(client: &Client, id: RunId, bytes: u64) {
        timeout(Duration::from_secs(5), async {
            loop {
                if client.status(id).await.unwrap().durable_output_bytes == Some(bytes) {
                    return;
                }
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("original bytes commit");
    }
    async fn exact_replay(client: &Client, id: RunId, expected: &[u8]) {
        let (view, snapshot) = client.attach(id, 0).await.unwrap();
        assert_eq!(replay_bytes(&snapshot.replay.chunks), expected);
        assert!(
            !snapshot.replay.truncated,
            "hot eviction cannot truncate durable history"
        );
        if snapshot.run.state.is_running() {
            view.detach().await.unwrap();
        }
    }
    let temp = TempDir::new().unwrap();
    let state = temp.path().join("state");
    let socket = temp.path().join("runtime.sock");
    let policy = json!({"hot_output_bytes":1024});
    let mut daemon = Daemon::start_with_policy(socket.clone(), &state, policy.clone()).await;
    let first_client = daemon.client();
    let second_client = daemon.client();
    let first = first_client
        .start(shell_spec(
            "stty -echo -icanon min 1 -onlcr; printf ready; exec cat",
        ))
        .await
        .unwrap();
    let second = second_client
        .start(shell_spec(
            "stty -echo -icanon min 1 -onlcr; printf ready; exec cat",
        ))
        .await
        .unwrap();
    for id in [first.id, second.id] {
        committed(&first_client, id, 5).await;
    }
    let mut expected_first = b"ready".to_vec();
    expected_first.extend_from_slice(&vec![b'A'; 4096]);
    let mut expected_second = b"ready".to_vec();
    expected_second.extend_from_slice(&vec![b'B'; 4096]);
    first_client
        .input(first.id, vec![b'A'; 4096])
        .await
        .unwrap();
    committed(&first_client, first.id, 4101).await;
    second_client
        .input(second.id, vec![b'B'; 4096])
        .await
        .unwrap();
    committed(&second_client, second.id, 4101).await;
    let rows = first_client.list().await.unwrap();
    assert!(rows.iter().map(|r| r.retained_output_bytes).sum::<u64>() <= 1024);
    assert_eq!(
        rows.iter()
            .find(|r| r.id == first.id)
            .unwrap()
            .retained_output_bytes,
        0
    );
    exact_replay(&first_client, first.id, &expected_first).await;
    exact_replay(&second_client, second.id, &expected_second).await;
    first_client
        .input(first.id, b"again".to_vec())
        .await
        .unwrap();
    expected_first.extend_from_slice(b"again");
    committed(&first_client, first.id, 4106).await;
    exact_replay(&first_client, first.id, &expected_first).await;
    for original in [&first, &second] {
        let current = second_client.status(original.id).await.unwrap();
        assert_eq!(current.pid, original.pid);
        assert!(current.state.is_running());
        second_client.stop_once(original.id).await.unwrap();
        wait_terminal(&second_client, original.id).await;
    }
    daemon.kill_and_wait();
    let recovered = Daemon::start_with_policy(socket, &state, policy).await;
    let client = recovered.client();
    assert_eq!(client.list().await.unwrap().len(), 2);
    exact_replay(&client, first.id, &expected_first).await;
    exact_replay(&client, second.id, &expected_second).await;
}

impl Daemon {
    async fn start(socket: PathBuf, state_dir: &Path) -> Self {
        Self::start_with_policy(socket, state_dir, json!({})).await
    }

    async fn start_with_policy(socket: PathBuf, state_dir: &Path, policy: Value) -> Self {
        Self::start_with_policy_and_patience(socket, state_dir, policy, Duration::from_secs(10))
            .await
    }

    async fn start_with_policy_and_patience(
        socket: PathBuf,
        state_dir: &Path,
        policy: Value,
        patience: Duration,
    ) -> Self {
        let _permit = daemon_spawn_permit().await;
        let child = Command::new(env!("CARGO_BIN_EXE_ctxmuxd"))
            .arg("--socket")
            .arg(&socket)
            .arg("--state-dir")
            .arg(state_dir)
            .arg("--resource-limits")
            .arg(policy.to_string())
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn persistent ctxmuxd");
        let mut daemon = Self { child, socket };
        daemon.wait_ready_for(patience).await;
        daemon
    }

    fn client(&self) -> Client {
        Client::new(self.socket.clone())
    }

    async fn wait_ready_for(&mut self, patience: Duration) {
        let deadline = Instant::now() + scaled(patience);
        loop {
            if self.client().ping().await.is_ok() {
                return;
            }
            if let Some(status) = self.child.try_wait().expect("poll persistent ctxmuxd") {
                let stderr = std::io::read_to_string(self.child.stderr.take().unwrap()).unwrap();
                panic!(
                    "persistent ctxmuxd exited before readiness: {status}
{stderr}"
                );
            }
            assert!(
                Instant::now() < deadline,
                "persistent ctxmuxd did not become ready"
            );
            sleep(Duration::from_millis(20)).await;
        }
    }

    fn kill_and_wait(&mut self) {
        if self
            .child
            .try_wait()
            .expect("poll ctxmuxd before kill")
            .is_none()
        {
            self.child.kill().expect("kill ctxmuxd");
        }
        self.child.wait().expect("reap ctxmuxd");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retained_history_does_not_block_public_start_finalize_or_restart() {
    let temp = TempDir::new().unwrap();
    let state_dir = temp.path().join("state");
    let socket = temp.path().join("ctxmux.sock");
    // Each immutable specification fits its own write allowance. Their total
    // legitimately exceeds it; retained history is not one output transaction.
    let policy = json!({ "wal_checkpoint_bytes": 128 * 1024 });
    let mut first = Daemon::start_with_policy(socket.clone(), &state_dir, policy.clone()).await;
    let client = first.client();
    let runtime = client.runtime_info().await.unwrap();
    let mut originals = Vec::new();
    for ordinal in 0..32 {
        let body = format!("saved-{ordinal}");
        let mut spec = shell_spec(&format!("printf '{body}'"));
        spec.env
            .insert("RETAINED_SPECIFICATION".to_owned(), "x".repeat(16 * 1024));
        let key = CreateOperationKey::new(format!("retained-history-{ordinal}")).unwrap();
        let run = timeout(
            scaled(Duration::from_secs(10)),
            client.start_with_operation_key(spec.clone(), key.clone()),
        )
        .await
        .expect("unrelated retained specifications cannot strand Start")
        .expect("each current specification fits its own durable admission");
        let ended = wait_terminal(&client, run.id).await;
        assert_eq!(ended.durable_output_bytes, Some(body.len() as u64));
        assert_eq!(ended.first_available_byte, 0);
        originals.push((run.id, spec, key, body));
    }
    assert_eq!(
        client.runtime_info().await.unwrap().daemon_instance_id,
        runtime.daemon_instance_id
    );
    // A further independent lifecycle exercises the already nonempty store.
    let live = client
        .start(shell_spec(
            "stty -echo; printf ready; read line; printf '%s' \"$line\"",
        ))
        .await
        .unwrap();
    timeout(scaled(Duration::from_secs(5)), async {
        while client.status(live.id).await.unwrap().latest_output_bytes < 5 {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the original shell disables echo before input");
    client
        .input(live.id, b"continued\n".to_vec())
        .await
        .unwrap();
    let ended = wait_terminal(&client, live.id).await;
    assert_eq!(ended.durable_output_bytes, Some(14));
    first.kill_and_wait();

    let second = Daemon::start_with_policy(socket, &state_dir, policy).await;
    let recovered = second.client();
    assert_eq!(
        recovered.runtime_info().await.unwrap().runtime_id,
        runtime.runtime_id
    );
    assert_eq!(recovered.list().await.unwrap().len(), originals.len() + 1);
    for (id, spec, key, body) in originals {
        let same = recovered
            .start_with_operation_key(spec.clone(), key)
            .await
            .unwrap();
        assert_eq!(
            same.id, id,
            "cold creation-key recovery retains the original identity"
        );
        assert_eq!(same.spec, Some(spec));
        assert!(matches!(same.state, RunState::Exited { code: 0, .. }));
        assert_eq!(same.durable_output_bytes, Some(body.len() as u64));
        let (_attachment, saved) = recovered.attach(id, 0).await.unwrap();
        assert_eq!(saved.replay.first_available_byte, 0);
        assert!(!saved.replay.truncated);
        assert_eq!(replay_bytes(&saved.replay.chunks), body.as_bytes());
    }
    let (_attachment, saved) = recovered.attach(live.id, 0).await.unwrap();
    assert_eq!(replay_bytes(&saved.replay.chunks), b"readycontinued");
}

#[tokio::test]
async fn persistent_remove_withdraws_key_and_preserves_original_neighbor() {
    let temp = TempDir::new().unwrap();
    let state_dir = temp.path().join("state");
    let socket = temp.path().join("ctxmux.sock");
    let mut daemon = Daemon::start(socket.clone(), &state_dir).await;
    let client = daemon.client();
    let key = CreateOperationKey::new("removed-original").unwrap();
    let spec = shell_spec("printf retired");
    let retired = client
        .start_with_operation_key(spec.clone(), key.clone())
        .await
        .unwrap();
    let retired_terminal = wait_terminal(&client, retired.id).await;
    assert_eq!(retired_terminal.durable_output_bytes, Some(7));

    let neighbor = client
        .start(shell_spec(
            "stty -echo; printf ready; read line; printf '%s' \"$line\"",
        ))
        .await
        .unwrap();
    let end = Instant::now() + scaled(Duration::from_secs(5));
    loop {
        if client
            .status(neighbor.id)
            .await
            .unwrap()
            .latest_output_bytes
            == 5
        {
            break;
        }
        assert!(Instant::now() < end, "original neighbor reached READY");
        sleep(Duration::from_millis(5)).await;
    }

    client.remove(retired.id).await.unwrap();
    assert!(matches!(
        client.status(retired.id).await,
        Err(ClientError::Protocol {
            code: ErrorCode::RunNotFound,
            ..
        })
    ));
    assert_eq!(client.status(neighbor.id).await.unwrap().pid, neighbor.pid);
    let continued = client
        .input(neighbor.id, b"continued\n".to_vec())
        .await
        .unwrap();
    assert_eq!(
        continued.receipt.range.end_byte - continued.receipt.range.start_byte,
        10
    );
    wait_terminal(&client, neighbor.id).await;

    let replacement = client.start_with_operation_key(spec, key).await.unwrap();
    assert_ne!(replacement.id, retired.id);
    wait_terminal(&client, replacement.id).await;
    daemon.kill_and_wait();
    let recovered = Daemon::start(socket, &state_dir).await;
    let observer = recovered.client();
    assert!(matches!(
        observer.status(retired.id).await,
        Err(ClientError::Protocol {
            code: ErrorCode::RunNotFound,
            ..
        })
    ));
    let (_view, saved) = observer.attach(neighbor.id, 0).await.unwrap();
    assert_eq!(replay_bytes(&saved.replay.chunks), b"readycontinued");
    assert!(observer.status(replacement.id).await.is_ok());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(
    clippy::too_many_lines,
    reason = "one archived population and the same original Runtime across cold restarts"
)]
async fn durable_history_above_the_previous_cap_is_read_on_demand() {
    let temp = TempDir::new().unwrap();
    let state_dir = temp.path().join("state");
    let socket = temp.path().join("ctxmux.sock");
    let mut original = Daemon::start(socket.clone(), &state_dir).await;
    let client = original.client();
    let runtime = client.runtime_info().await.unwrap();
    let mut spec = shell_spec("printf 'retained-output'");
    spec.env
        .insert("STORED_CONTEXT".to_owned(), "上下文".repeat(174));
    let key = CreateOperationKey::new("recorded-original").unwrap();
    let primary = client
        .start_with_operation_key(spec.clone(), key.clone())
        .await
        .unwrap();
    wait_terminal(&client, primary.id).await;
    original.kill_and_wait();

    // Seed the current schema from a real committed Run. The cold records carry
    // immutable launch metadata and no replay. The original PTY row owns bytes.
    let mut reader = rusqlite::Connection::open(state_dir.join("state.sqlite3")).unwrap();
    let transaction = reader.transaction().unwrap();
    transaction
        .execute(
            "WITH RECURSIVE archived(n) AS (
             VALUES(1) UNION ALL SELECT n + 1 FROM archived WHERE n < 50000
         )
         INSERT INTO runs(id, creation_key, spec_json, lineage_json, state_kind, state_json,
             source_epoch, pid, durable_first_available_byte,
             replay_truncated, metadata_bytes, created_at_ms, updated_at_ms, terminal_at_ms)
         SELECT printf('00000000-0000-4000-8000-%012x', n), printf('archived-key-%08d', n),
             spec_json, lineage_json, state_kind, state_json, source_epoch, NULL, 0, 0,
             metadata_bytes - length(creation_key) + length(printf('archived-key-%08d', n)),
             created_at_ms, updated_at_ms, terminal_at_ms
         FROM archived, runs WHERE id = ?1",
            [primary.id.to_string()],
        )
        .unwrap();
    transaction
        .execute(
            "INSERT INTO replay_owners(id, retained_run_id)
             SELECT id, id FROM runs WHERE id != ?1",
            [primary.id.to_string()],
        )
        .unwrap();
    transaction.commit().unwrap();
    let (rows, bytes): (i64, i64) = reader
        .query_row(
            "SELECT count(*), sum(metadata_bytes) FROM runs",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(rows, 50_001);
    assert!(
        bytes > 64 * 1024 * 1024,
        "fixture must cross the previous default"
    );
    drop(reader);

    let started_at = Instant::now();
    let mut daemon = Daemon::start_with_policy_and_patience(
        socket.clone(),
        &state_dir,
        json!({}),
        Duration::from_secs(45),
    )
    .await;
    let started_in = started_at.elapsed();
    let client = daemon.client();
    let first_page_at = Instant::now();
    let first_page = client.list_page(None, Some(2)).await.unwrap();
    let first_page_in = first_page_at.elapsed();
    let first_id: RunId = "00000000-0000-4000-8000-000000000001".parse().unwrap();
    let last_id: RunId = "00000000-0000-4000-8000-00000000c350".parse().unwrap();
    assert_eq!(first_page.runs.len(), 2);
    assert_eq!(first_page.runs[0].id, first_id);
    assert_eq!(first_page.next_cursor, Some(first_page.runs[1].id));
    assert_eq!(first_page.runs[0].retained_output_bytes, 0);
    let last = client.status(last_id).await.unwrap();
    assert_eq!(last.spec.as_ref(), Some(&spec));
    assert_eq!(last.latest_output_bytes, 0);
    let original_info = client.status(primary.id).await.unwrap();
    assert_eq!(original_info.first_available_byte, 0);
    assert_eq!(original_info.durable_output_bytes, Some(15));
    let same = client
        .start_with_operation_key(spec.clone(), key)
        .await
        .unwrap();
    assert_eq!(same.id, primary.id);
    assert_eq!(same.spec.as_ref(), Some(&spec));
    let mut different = spec.clone();
    different.env.insert("EXTRA".to_owned(), "value".to_owned());
    let last_key = CreateOperationKey::new("archived-key-00050000").unwrap();
    assert_archive_error(
        &client
            .start_with_operation_key(different, last_key)
            .await
            .unwrap_err(),
        ErrorCode::CreationConflict,
    );
    assert_eq!(
        client
            .runtime_info()
            .await
            .unwrap()
            .capabilities
            .get(ctxmux_protocol::RUNTIME_CAPABILITY_NATIVE_LIST_LIVE),
        Some(&1),
    );
    assert!(
        client
            .list_live_page(None, None)
            .await
            .unwrap()
            .runs
            .is_empty()
    );
    let live_a = client
        .start(shell_spec("stty -echo; printf 'live-a'; read line"))
        .await
        .unwrap();
    let live_b = client
        .start(shell_spec("stty -echo; printf 'live-b'; read line"))
        .await
        .unwrap();
    let mut expected_live = [live_a.id, live_b.id];
    expected_live.sort_unstable();
    let first_live = client.list_live_page(None, Some(1)).await.unwrap();
    assert_eq!(first_live.runs[0].id, expected_live[0]);
    assert_eq!(first_live.next_cursor, Some(expected_live[0]));
    let second_live = client
        .list_live_page(first_live.next_cursor, Some(1))
        .await
        .unwrap();
    assert_eq!(second_live.runs[0].id, expected_live[1]);
    assert_eq!(second_live.next_cursor, None);
    for live in [live_a, live_b] {
        client.stop_once(live.id).await.unwrap();
        wait_terminal(&client, live.id).await;
    }
    assert!(
        client
            .list_live_page(None, None)
            .await
            .unwrap()
            .runs
            .is_empty()
    );
    let (attachment, saved) = client.attach(primary.id, 0).await.unwrap();
    assert_eq!(replay_bytes(&saved.replay.chunks), b"retained-output");
    drop(attachment);

    let fork = client.fork(primary.id, ForkPlan::LevelA).await.unwrap();
    let fork = wait_terminal(&client, fork.id).await;
    assert_eq!(fork.spec, Some(spec));
    assert_eq!(
        fork.lineage.as_ref().map(|lineage| lineage.parent),
        Some(primary.id)
    );
    let added = client.start(shell_spec("printf 'fresh'")).await.unwrap();
    assert_eq!(
        wait_terminal(&client, added.id).await.durable_output_bytes,
        Some(5)
    );
    client.remove(last_id).await.unwrap();
    assert_archive_error(
        &client.status(last_id).await.unwrap_err(),
        ErrorCode::RunNotFound,
    );
    daemon.kill_and_wait();

    let restarted = Daemon::start_with_policy_and_patience(
        socket,
        &state_dir,
        json!({}),
        Duration::from_secs(45),
    )
    .await;
    let client = restarted.client();
    assert_eq!(
        client.runtime_info().await.unwrap().runtime_id,
        runtime.runtime_id
    );
    let enumerated = client.list().await.unwrap();
    assert_eq!(enumerated.len(), usize::try_from(rows + 3).unwrap());
    assert!(enumerated.iter().any(|run| run.id == primary.id));
    assert!(enumerated.iter().all(|run| run.retained_output_bytes == 0));
    assert_archive_error(
        &client.status(last_id).await.unwrap_err(),
        ErrorCode::RunNotFound,
    );
    eprintln!(
        "archive rows={rows}, metadata bytes={bytes}, cold readiness={started_in:?}, first page={first_page_in:?}"
    );
}

fn assert_archive_error(error: &ClientError, expected: ErrorCode) {
    assert!(
        matches!(error, ClientError::Protocol { code, .. } if *code == expected),
        "{error:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn state_conversion_cli_publishes_only_complete_replay_and_keeps_the_source() {
    let tmp = TempDir::new().unwrap();
    let source = tmp.path().join("old");
    let destination = tmp.path().join("converted");
    let socket = tmp.path().join("ctxmux.sock");
    let mut original = Daemon::start(socket.clone(), &source).await;
    let client = original.client();
    let runtime = client.runtime_info().await.unwrap();
    let output = b"schema-six-history";
    let run = client
        .start(shell_spec("printf schema-six-history"))
        .await
        .unwrap();
    assert_eq!(
        wait_terminal(&client, run.id).await.durable_output_bytes,
        Some(output.len() as u64),
    );
    original.kill_and_wait();

    let database = source.join("state.sqlite3");
    let raw = seed_schema_six_from_committed_runs(&source, &[(run.id, output.len())]);
    assert_eq!(std::fs::read(&raw).unwrap(), output);
    let before = std::fs::read(&database).unwrap();
    let convert = |to: &Path| convert_state_cli(&source, to);

    let lock = std::fs::File::open(source.join("state.lock")).unwrap();
    lock.try_lock().unwrap();
    assert!(!convert(&destination).status.success());
    assert!(!destination.exists());
    drop(lock);

    let result = convert(&destination);
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let receipt: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
    assert_eq!(receipt["runtime_id"], runtime.runtime_id.to_string());
    assert_eq!(receipt["retained_bytes"], output.len());
    assert_eq!(std::fs::read(&database).unwrap(), before);
    assert_eq!(std::fs::read(&raw).unwrap(), output);
    assert!(!convert(&destination).status.success());

    let mut current = Daemon::start(socket.clone(), &destination).await;
    let client = current.client();
    let observed = client.runtime_info().await.unwrap();
    assert_eq!(observed.runtime_id, runtime.runtime_id);
    assert_ne!(observed.daemon_instance_id, runtime.daemon_instance_id);
    let (reader, saved) = client.attach(run.id, 0).await.unwrap();
    assert_eq!(replay_bytes(&saved.replay.chunks), output);
    drop(reader);
    let new_run = client.start(shell_spec("printf fresh")).await.unwrap();
    wait_terminal(&client, new_run.id).await;
    current.kill_and_wait();
    let restarted = Daemon::start(socket, &destination).await;
    let client = restarted.client();
    assert_eq!(
        client.runtime_info().await.unwrap().runtime_id,
        runtime.runtime_id
    );
    for (id, expected) in [
        (run.id, output.as_slice()),
        (new_run.id, b"fresh".as_slice()),
    ] {
        let (_reader, saved) = client.attach(id, 0).await.unwrap();
        assert_eq!(replay_bytes(&saved.replay.chunks), expected);
    }

    std::fs::write(&raw, b"").unwrap();
    let incomplete = tmp.path().join("incomplete");
    let failed = convert(&incomplete);
    assert!(!failed.status.success());
    assert!(String::from_utf8_lossy(&failed.stderr).contains("source replay is truncated"));
    assert!(!incomplete.exists());
    assert_eq!(std::fs::read(database).unwrap(), before);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn state_conversion_rejects_overlapping_source_replay_and_accepts_adjacency() {
    let tmp = TempDir::new().unwrap();
    let source = tmp.path().join("old");
    let destination = tmp.path().join("converted");
    let socket = tmp.path().join("ctxmux.sock");
    let mut original = Daemon::start(socket.clone(), &source).await;
    let client = original.client();
    let first = client.start(shell_spec("printf ABCDEFGH")).await.unwrap();
    let peer = client.start(shell_spec("printf WXYZ")).await.unwrap();
    assert_eq!(
        wait_terminal(&client, first.id).await.durable_output_bytes,
        Some(8)
    );
    assert_eq!(
        wait_terminal(&client, peer.id).await.durable_output_bytes,
        Some(4)
    );
    original.kill_and_wait();

    let database = source.join("state.sqlite3");
    let raw = seed_schema_six_from_committed_runs(&source, &[(first.id, 8), (peer.id, 4)]);
    let payload = b"ABCDEFGHWXYZ";
    std::fs::write(&raw, payload).unwrap();
    let replay_file = raw.file_name().unwrap().to_str().unwrap();
    let legacy = rusqlite::Connection::open(&database).unwrap();
    legacy
        .execute(
            "UPDATE replay_chunks SET end_byte=4, data_bytes=4 WHERE ordinal=1",
            [],
        )
        .unwrap();
    legacy
        .execute(
            "INSERT INTO replay_chunks VALUES(3,?1,4,8,?2,4,4)",
            rusqlite::params![first.id.to_string(), replay_file],
        )
        .unwrap();
    drop(legacy);

    let set_coordinate = |file, offset, ordinal| {
        rusqlite::Connection::open(&database)
            .unwrap()
            .execute(
                "UPDATE replay_chunks SET data_file=?1,data_offset=?2 WHERE ordinal=?3",
                rusqlite::params![file, offset, ordinal],
            )
            .unwrap();
    };
    let assert_refusal = |error: &str| {
        let before = std::fs::read(&database).unwrap();
        let rejected = convert_state_cli(&source, &destination);
        assert!(
            !rejected.status.success(),
            "published an overlapping source range"
        );
        assert!(
            String::from_utf8_lossy(&rejected.stderr).contains(error),
            "{}",
            String::from_utf8_lossy(&rejected.stderr)
        );
        assert!(!destination.exists());
        assert_eq!(std::fs::read(&database).unwrap(), before);
        assert_eq!(std::fs::read(&raw).unwrap(), payload);
    };
    // The first case aliases a complete range in one Run. The second is a
    // partial overlap between two Runs. Both have valid logical windows.
    for (ordinal, overlap, correct) in [(3_i64, 0_i64, 4_i64), (2, 6, 8)] {
        set_coordinate(replay_file, overlap, ordinal);
        assert_refusal("source replay extents overlap");
        set_coordinate(replay_file, correct, ordinal);
    }

    let alias = raw.with_file_name("alias.bin");
    std::fs::hard_link(&raw, &alias).unwrap();
    set_coordinate("alias.bin", 0, 2);
    assert_refusal("aliases another generation");
    assert_eq!(std::fs::read(alias).unwrap(), payload);
    set_coordinate(replay_file, 8, 2);

    // Consecutive physical ranges are valid even when ordinal order differs
    // from file order. Both original Run IDs retain their exact bytes.
    let accepted = convert_state_cli(&source, &destination);
    assert!(
        accepted.status.success(),
        "{}",
        String::from_utf8_lossy(&accepted.stderr)
    );
    let receipt: serde_json::Value = serde_json::from_slice(&accepted.stdout).unwrap();
    assert_eq!(receipt["retained_bytes"], payload.len());
    let converted = Daemon::start(socket, &destination).await;
    for (run, expected) in [(first, b"ABCDEFGH".as_slice()), (peer, b"WXYZ".as_slice())] {
        let (_, snapshot) = converted.client().attach(run.id, 0).await.unwrap();
        assert_eq!(replay_bytes(&snapshot.replay.chunks), expected);
    }
}

fn convert_state_cli(source: &Path, destination: &Path) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_ctxmuxd"))
        .arg("convert-state")
        .arg(source)
        .arg(destination)
        .output()
        .unwrap()
}

// Keep a real Run's committed metadata and Raw while projecting the legacy
// tables in this test-owned copy. Packaged old daemons are exercised separately.
fn seed_schema_six_from_committed_runs(source: &Path, runs: &[(RunId, usize)]) -> PathBuf {
    let database = source.join("state.sqlite3");
    let replay_file = {
        let connection = rusqlite::Connection::open(&database).unwrap();
        let replay_file: String = connection
            .query_row("SELECT replay_file FROM runtime_meta", [], |row| row.get(0))
            .unwrap();
        connection
            .execute_batch(
                "PRAGMA journal_mode=DELETE; PRAGMA page_size=4096; VACUUM;
             DROP TABLE replay_groups; DROP TABLE replay_owners;
             ALTER TABLE runs ADD COLUMN durable_output_bytes INTEGER NOT NULL DEFAULT 0;
             ALTER TABLE runs ADD COLUMN replay_bytes INTEGER NOT NULL DEFAULT 0;
             CREATE TABLE replay_chunks (
                 ordinal INTEGER PRIMARY KEY, run_id TEXT, start_byte INTEGER,
                 end_byte INTEGER, data_file TEXT, data_offset INTEGER, data_bytes INTEGER
             );
             PRAGMA user_version=6; UPDATE runtime_meta SET schema_version=6;",
            )
            .unwrap();
        let mut offset = 0;
        for (index, (run, output_bytes)) in runs.iter().enumerate() {
            let ordinal = i64::try_from(index + 1).unwrap();
            let id = run.to_string();
            let bytes = i64::try_from(*output_bytes).unwrap();
            connection
                .execute(
                    "UPDATE runs SET durable_output_bytes=?1, replay_bytes=?1 WHERE id=?2",
                    rusqlite::params![bytes, &id],
                )
                .unwrap();
            connection
                .execute(
                    "INSERT INTO replay_chunks VALUES(?1,?2,0,?3,?4,?5,?3)",
                    rusqlite::params![ordinal, &id, bytes, &replay_file, offset],
                )
                .unwrap();
            offset += bytes;
        }
        replay_file
    };
    source.join("replay").join(replay_file)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(
    clippy::too_many_lines,
    reason = "one continuous real producer and independent lifecycle across actual restart"
)]
async fn global_retention_pressure_preserves_public_lifecycle_progress() {
    let temp = TempDir::new().unwrap();
    let state_dir = temp.path().join("state");
    let socket = temp.path().join("ctxmux.sock");
    let replay_allowance = 16 * 1024;
    let policy = json!({ "wal_checkpoint_bytes": 128 * 1024,
        "durable_replay_bytes": replay_allowance, "durable_run_output_bytes": replay_allowance });
    let mut first = Daemon::start_with_policy(socket.clone(), &state_dir, policy.clone()).await;
    let client = first.client();
    let pattern = b"0123456789abcdef";
    let producer = client
        .start(shell_spec(
            "stty -echo; while :; do printf 0123456789abcdef; done",
        ))
        .await
        .unwrap();
    timeout(scaled(Duration::from_secs(10)), async {
        while client
            .status(producer.id)
            .await
            .unwrap()
            .durable_output_bytes
            .unwrap_or(0)
            <= replay_allowance * 4
        {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("real output crosses the shared retention allowance");
    let before = client.status(producer.id).await.unwrap();
    let interactive = timeout(
        scaled(Duration::from_secs(5)),
        client.start(shell_spec(
            "stty -echo; printf ready; read line; printf '%s' \"$line\"",
        )),
    )
    .await
    .expect("continuous retained output cannot monopolize independent Start")
    .unwrap();
    timeout(scaled(Duration::from_secs(5)), async {
        while client
            .status(interactive.id)
            .await
            .unwrap()
            .latest_output_bytes
            < 5
        {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("independent real PTY output continues under retention pressure");
    timeout(
        scaled(Duration::from_secs(5)),
        client.input(interactive.id, b"done\n".to_vec()),
    )
    .await
    .expect("independent input remains available")
    .unwrap();
    let interactive_end =
        wait_terminal_within(&client, interactive.id, Duration::from_secs(5)).await;
    assert_eq!(interactive_end.durable_output_bytes, Some(9));
    let after = client.status(producer.id).await.unwrap();
    assert_eq!(after.pid, before.pid);
    assert!(
        after.durable_output_bytes > before.durable_output_bytes,
        "the original output debt settles while the independent lifecycle progresses"
    );
    timeout(
        scaled(Duration::from_secs(5)),
        client.stop_once(producer.id),
    )
    .await
    .expect("original Stop reaches terminal publication under retention pressure")
    .unwrap();
    let producer_end = wait_terminal(&client, producer.id).await;
    assert_eq!(
        producer_end.durable_output_bytes,
        Some(producer_end.latest_output_bytes)
    );
    let (_, observed) = client.observe_storage(producer.id).await.unwrap();
    let persistence = observed.persistence.unwrap();
    assert!(persistence.first_failure.is_none());
    assert!(!persistence.actor_stopped);
    first.kill_and_wait();

    let second = Daemon::start_with_policy(socket, &state_dir, policy).await;
    let recovered = second.client();
    let original = recovered.status(producer.id).await.unwrap();
    assert_eq!(original.spec, producer.spec);
    assert_eq!(
        original.durable_output_bytes,
        producer_end.durable_output_bytes
    );
    let (_attachment, saved) = recovered.attach(producer.id, 0).await.unwrap();
    assert!(
        saved.replay.truncated,
        "actual global pressure must retire a confirmed prefix"
    );
    assert!(saved.replay.first_available_byte > 0);
    let bytes = replay_bytes(&saved.replay.chunks);
    assert_eq!(
        bytes.len() as u64,
        original.latest_output_bytes - saved.replay.first_available_byte
    );
    for (offset, byte) in bytes.iter().enumerate() {
        let position = (saved.replay.first_available_byte + offset as u64) % pattern.len() as u64;
        assert_eq!(
            *byte,
            pattern[usize::try_from(position).unwrap()],
            "retained bytes preserve exact original order"
        );
    }
    let (_attachment, reply) = recovered.attach(interactive.id, 0).await.unwrap();
    assert_eq!(reply.run.durable_output_bytes, Some(9));
    assert_eq!(
        replay_bytes(&reply.replay.chunks),
        b"readydone"[usize::try_from(reply.replay.first_available_byte).unwrap()..]
    );
    let later = recovered.start(shell_spec("printf later")).await.unwrap();
    assert_eq!(
        wait_terminal(&recovered, later.id)
            .await
            .durable_output_bytes,
        Some(5)
    );
}

impl Drop for Daemon {
    fn drop(&mut self) {
        self.kill_and_wait();
    }
}

fn shell_spec(script: &str) -> RunSpec {
    RunSpec {
        program: "/bin/sh".to_owned(),
        args: vec!["-c".to_owned(), script.to_owned()],
        cwd: None,
        env: BTreeMap::new(),
        initial_size: TerminalSize::default(),
        declared_inputs: Vec::new(),
        terminal_replies: None,
    }
}

#[path = "../src/persistence/replay_coordinates.rs"]
mod replay_coordinates;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replay_commit_boundary_recovers_a_retried_copy_and_accepts_new_output() {
    let temp = TempDir::new().unwrap();
    let state = temp.path().join("state");
    let socket = temp.path().join("ctxmux.sock");
    let key = CreateOperationKey::new("retried-replay-copy").unwrap();
    let spec = shell_spec("printf prefixABCD");
    let mut first = Daemon::start(socket.clone(), &state).await;
    let original = first.client().runtime_info().await.unwrap();
    let run = first
        .client()
        .start_with_operation_key(spec.clone(), key.clone())
        .await
        .unwrap();
    assert_eq!(
        wait_terminal(&first.client(), run.id)
            .await
            .durable_output_bytes,
        Some(10)
    );
    first.kill_and_wait();

    // Model a copied batch whose rollback left a duplicate before the
    // committed retry. Only the indexed copy spans the last two groups.
    {
        let mut db = rusqlite::Connection::open(state.join("state.sqlite3")).unwrap();
        let file: String = db
            .query_row("SELECT replay_file FROM runtime_meta", [], |row| row.get(0))
            .unwrap();
        let slot: i64 = db
            .query_row(
                "SELECT owner_slot FROM replay_owners WHERE retained_run_id=?1",
                [run.id.to_string()],
                |row| row.get(0),
            )
            .unwrap();
        let slot = u64::try_from(slot).unwrap();
        let path = state.join("replay").join(&file);
        assert_eq!(std::fs::read(&path).unwrap(), b"prefixABCD");
        std::fs::write(&path, b"prefixABCDABCDtail").unwrap();
        std::fs::File::open(path).unwrap().sync_all().unwrap();
        let tx = db.transaction().unwrap();
        tx.execute("DELETE FROM replay_groups", []).unwrap();
        for (ordinal, start, physical, bytes) in [(1, 0, 0, 6), (2, 6, 10, 1), (3, 7, 11, 3)] {
            let coordinates = replay_coordinates::encode(
                physical,
                [replay_coordinates::Extent { slot, start, bytes }],
            )
            .unwrap();
            tx.execute(
                "INSERT INTO replay_groups(ordinal,data_file,physical_end,coordinates) VALUES (?1,?2,?3,?4)",
                rusqlite::params![ordinal, &file, i64::try_from(physical + bytes).unwrap(), coordinates],
            ).unwrap();
        }
        tx.commit().unwrap();
    }
    let mut second = Daemon::start(socket.clone(), &state).await;
    let client = second.client();
    let same = client
        .start_with_operation_key(spec.clone(), key.clone())
        .await
        .unwrap();
    assert_eq!(same.id, run.id);
    assert_eq!(
        replay_bytes(&client.attach(run.id, 0).await.unwrap().1.replay.chunks),
        b"prefixABCD"
    );
    let other = client.start(shell_spec("printf neighbor")).await.unwrap();
    assert_eq!(
        wait_terminal(&client, other.id).await.durable_output_bytes,
        Some(8)
    );
    second.kill_and_wait();
    let third = Daemon::start(socket, &state).await;
    let client = third.client();
    let current = client.runtime_info().await.unwrap();
    assert_eq!(current.runtime_id, original.runtime_id);
    assert_ne!(current.daemon_instance_id, original.daemon_instance_id);
    assert_eq!(
        client.start_with_operation_key(spec, key).await.unwrap().id,
        run.id
    );
    assert_eq!(
        replay_bytes(&client.attach(run.id, 6).await.unwrap().1.replay.chunks),
        b"ABCD"
    );
    assert_eq!(
        replay_bytes(&client.attach(other.id, 0).await.unwrap().1.replay.chunks),
        b"neighbor"
    );
}

/// Construct fragmentation only in this stopped, test-owned historical Run.
/// Its original public identity/spec remain canonical; startup must validate
/// the same schema and exact replay geometry before any new public consumer.
fn seed_fragmented_history(state_dir: &Path, id: RunId, extents: i64) {
    let mut connection = rusqlite::Connection::open(state_dir.join("state.sqlite3")).unwrap();
    let file: String = connection
        .query_row(
            "SELECT replay_file FROM runtime_meta WHERE singleton=1",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let slot: i64 = connection
        .query_row(
            "SELECT owner_slot FROM replay_owners WHERE retained_run_id=?1",
            [id.to_string()],
            |row| row.get(0),
        )
        .unwrap();
    let slot = u64::try_from(slot).unwrap();
    let path = state_dir.join("replay").join(&file);
    std::fs::write(&path, vec![b'x'; usize::try_from(extents).unwrap()]).unwrap();
    std::fs::File::open(&path).unwrap().sync_all().unwrap();
    let transaction = connection.transaction().unwrap();
    let owners: i64 = transaction
        .query_row("SELECT count(*) FROM replay_owners", [], |row| row.get(0))
        .unwrap();
    assert_eq!(owners, 1, "seed touches one original test-owned Run");
    transaction
        .execute("DELETE FROM replay_groups", [])
        .unwrap();
    {
        let mut insert = transaction.prepare(
            "INSERT INTO replay_groups(ordinal,data_file,physical_end,coordinates) VALUES (?1,?2,?1,?3)"
        ).unwrap();
        for byte in 0..extents {
            let start = u64::try_from(byte).unwrap();
            let group = replay_coordinates::encode(
                start,
                [replay_coordinates::Extent {
                    slot,
                    start,
                    bytes: 1,
                }],
            )
            .unwrap();
            insert
                .execute(rusqlite::params![byte + 1, &file, group])
                .unwrap();
        }
    }
    transaction.commit().unwrap();
    connection
        .execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replay_range_cold_restart_preserves_original_keys_and_public_bytes() {
    let temp = TempDir::new().unwrap();
    let state_dir = temp.path().join("state");
    let socket = temp.path().join("ctxmux.sock");
    // Force cold history reads as well as bounded startup hot-tail loading.
    let policy = json!({"hot_output_bytes": 64, "run_output_bytes": 64});
    let key = CreateOperationKey::new("replay-range-original").unwrap();
    let spec = shell_spec("printf x");
    let mut first = Daemon::start_with_policy(socket.clone(), &state_dir, policy.clone()).await;
    let before = first.client().runtime_info().await.unwrap();
    let run = first
        .client()
        .start_with_operation_key(spec.clone(), key.clone())
        .await
        .unwrap();
    let ended = wait_terminal(&first.client(), run.id).await;
    assert_eq!(ended.durable_output_bytes, Some(1));
    first.kill_and_wait();
    let extents = 32_768_i64;
    seed_fragmented_history(&state_dir, run.id, extents);

    let second = Daemon::start_with_policy(socket, &state_dir, policy).await;
    let client = second.client();
    let after = client.runtime_info().await.unwrap();
    assert_eq!(after.runtime_id, before.runtime_id);
    assert_ne!(after.daemon_instance_id, before.daemon_instance_id);
    let same = client.start_with_operation_key(spec, key).await.unwrap();
    assert_eq!(same.id, run.id);
    assert_eq!(same.spec, run.spec);
    assert_eq!(same.state, ended.state);
    assert_eq!(
        same.durable_output_bytes,
        Some(u64::try_from(extents).unwrap())
    );
    assert_eq!(same.current_size, None);
    assert!(matches!(
        same.native_service.as_ref().unwrap().owner,
        ctxmux_protocol::NativeOwnerStatus::Stopped {
            reason: ctxmux_protocol::NativeServiceFailure::Historical,
        }
    ));
    for from in [0, 137, u64::try_from(extents).unwrap() - 13] {
        let (_, snapshot) = client.attach(run.id, from).await.unwrap();
        assert_eq!(
            snapshot.replay.latest_output_bytes,
            u64::try_from(extents).unwrap()
        );
        assert!(snapshot.replay.first_available_byte <= from);
        assert!(
            !snapshot.replay.truncated,
            "hot-cache eviction is not durable truncation"
        );
        assert_eq!(
            replay_bytes(&snapshot.replay.chunks),
            vec![b'x'; usize::try_from(u64::try_from(extents).unwrap() - from).unwrap()]
        );
    }
    let independent = client
        .start(shell_spec(
            "stty -echo; printf ready; read line; printf '%s' \"$line\"",
        ))
        .await
        .unwrap();
    timeout(scaled(Duration::from_secs(5)), async {
        while client
            .status(independent.id)
            .await
            .unwrap()
            .latest_output_bytes
            < 5
        {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    client
        .input(independent.id, b"done\n".to_vec())
        .await
        .unwrap();
    assert_eq!(
        wait_terminal(&client, independent.id)
            .await
            .durable_output_bytes,
        Some(9)
    );
    let (_, snapshot) = client.attach(independent.id, 0).await.unwrap();
    assert_eq!(replay_bytes(&snapshot.replay.chunks), b"readydone");
    assert_eq!(client.list().await.unwrap().len(), 2);
    println!(
        "replay range public proof: cold Runtime identity, original key/Run, exact history and independent PTY input/output"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(
    clippy::too_many_lines,
    reason = "one original fragmented history and public independent lifecycle across real restarts"
)]
async fn fragmented_retention_yields_to_public_independent_start_and_finalize() {
    let temp = TempDir::new().unwrap();
    let state_dir = temp.path().join("state");
    let socket = temp.path().join("ctxmux.sock");
    let extents = 121_733;
    let payload = 70_013;
    let policy = json!({"wal_checkpoint_bytes": 1024 * 1024,
        "durable_replay_bytes": extents, "durable_run_output_bytes": extents});
    let mut seed = Daemon::start_with_policy(socket.clone(), &state_dir, policy.clone()).await;
    let history_key = CreateOperationKey::new("original-fragmented-history").unwrap();
    let history = seed
        .client()
        .start_with_operation_key(shell_spec("printf x"), history_key.clone())
        .await
        .unwrap();
    wait_terminal(&seed.client(), history.id).await;
    seed.kill_and_wait();
    seed_fragmented_history(&state_dir, history.id, extents);
    let mut first = Daemon::start_with_policy(socket.clone(), &state_dir, policy.clone()).await;
    let client = first.client();
    let saved_history = client.status(history.id).await.unwrap();
    assert_eq!(saved_history.spec, history.spec);
    assert_eq!(
        saved_history.durable_output_bytes,
        Some(u64::try_from(extents).unwrap())
    );
    let producer_key = CreateOperationKey::new("fragmented-retirement-producer").unwrap();
    let producer = client
        .start_with_operation_key(
            shell_spec(r"stty -echo; head -c 70013 /dev/zero | tr '\000' y; read end"),
            producer_key.clone(),
        )
        .await
        .unwrap();
    timeout(scaled(Duration::from_secs(5)), async {
        loop {
            let info = client.status(producer.id).await.unwrap();
            if info.latest_output_bytes == payload && info.durable_output_bytes == Some(0) {
                break;
            }
            assert!(
                info.durable_output_bytes.unwrap_or(0) < payload,
                "fixture must observe original unsettled debt"
            );
            sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("real output is offered before its fragmented retirement commits");
    let interactive = timeout(
        scaled(Duration::from_secs(5)),
        client.start(shell_spec(
            "stty -echo; printf ready; read line; printf '%s' \"$line\"",
        )),
    )
    .await
    .expect("page-boundary maintenance yields to independent public Start")
    .unwrap();
    timeout(scaled(Duration::from_secs(5)), async {
        while client
            .status(interactive.id)
            .await
            .unwrap()
            .latest_output_bytes
            < 5
        {
            sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("independent real PTY produces ready bytes");
    client
        .input(interactive.id, b"done\n".to_vec())
        .await
        .unwrap();
    let interactive_end =
        wait_terminal_within(&client, interactive.id, Duration::from_secs(5)).await;
    assert_eq!(interactive_end.durable_output_bytes, Some(9));
    assert!(
        client
            .status(producer.id)
            .await
            .unwrap()
            .durable_output_bytes
            .unwrap()
            < payload,
        "independent Start/input/Finalize must finish while original retirement is still unsettled"
    );
    client.input(producer.id, b"end\n".to_vec()).await.unwrap();
    let producer_end = timeout(scaled(Duration::from_secs(10)), async {
        loop {
            let info = client.status(producer.id).await.unwrap();
            if !info.state.is_running() {
                break info;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    let Ok(producer_end) = producer_end else {
        panic!(
            "original producer did not finalize: status={:?}; storage={:?}",
            client.status(producer.id).await,
            client.observe_storage(producer.id).await
        );
    };
    assert_eq!(producer_end.durable_output_bytes, Some(payload));
    let (_, storage) = client.observe_storage(producer.id).await.unwrap();
    let persistence = storage.persistence.unwrap();
    assert_eq!(persistence.queued_append_commands, 0);
    assert!(persistence.first_failure.is_none());
    assert!(!persistence.actor_stopped);
    first.kill_and_wait();
    let second = Daemon::start_with_policy(socket, &state_dir, policy).await;
    let recovered = second.client();
    let original = recovered
        .start_with_operation_key(shell_spec("printf x"), history_key)
        .await
        .unwrap();
    assert_eq!(original.id, history.id);
    let producer_again = recovered
        .start_with_operation_key(producer.spec.unwrap(), producer_key)
        .await
        .unwrap();
    assert_eq!(producer_again.id, producer.id);
    assert_eq!(producer_again.durable_output_bytes, Some(payload));
    let (_, original_bytes) = recovered.attach(history.id, 0).await.unwrap();
    assert!(original_bytes.replay.truncated);
    assert_eq!(original_bytes.replay.first_available_byte, payload + 9);
    assert_eq!(
        replay_bytes(&original_bytes.replay.chunks),
        vec![b'x'; usize::try_from(extents).unwrap() - usize::try_from(payload + 9).unwrap()]
    );
    let (_, producer_bytes) = recovered.attach(producer.id, 0).await.unwrap();
    assert_eq!(
        replay_bytes(&producer_bytes.replay.chunks),
        vec![b'y'; usize::try_from(payload).unwrap()]
    );
    let (_, reply) = recovered.attach(interactive.id, 0).await.unwrap();
    assert_eq!(replay_bytes(&reply.replay.chunks), b"readydone");
}

const ORDINARY_TERMINAL_WAIT: Duration = Duration::from_secs(10);
const RETAINED_REPLAY_TERMINAL_WAIT: Duration = Duration::from_secs(30);

async fn wait_terminal(client: &Client, id: RunId) -> RunInfo {
    wait_terminal_within(client, id, ORDINARY_TERMINAL_WAIT).await
}

async fn wait_terminal_within(client: &Client, id: RunId, budget: Duration) -> RunInfo {
    timeout(scaled(budget), async {
        loop {
            let info = client.status(id).await.expect("read Run status");
            if !info.state.is_running() {
                return info;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("Run reaches terminal state")
}

fn assert_live_ready_service(
    service: &ctxmux_protocol::NativeServiceSnapshot,
    initial_size: TerminalSize,
) {
    assert!(
        service.revision > 0,
        "live service events report an actual transition"
    );
    assert!(
        matches!(
            service.owner,
            ctxmux_protocol::NativeOwnerStatus::Starting {}
                | ctxmux_protocol::NativeOwnerStatus::Serving {}
        ),
        "the original Native owner must initialize or serve before READY: {service:?}",
    );
    assert!(
        matches!(
            service.output,
            ctxmux_protocol::NativeOutputStatus::Pending {}
                | ctxmux_protocol::NativeOutputStatus::Serving {}
                | ctxmux_protocol::NativeOutputStatus::Backpressured {}
        ),
        "the original READY output remains available: {service:?}",
    );
    assert!(matches!(
        service.input.phase,
        ctxmux_protocol::NativeInputPhase::Open {}
    ));
    assert_eq!(
        service.input.completed_input_bytes,
        Some(0),
        "no input precedes READY"
    );
    assert_eq!(service.input.current_size, Some(initial_size));
    assert_eq!(service.input.unsettled_commands, 0);
    assert_eq!(service.input.unsettled_request_bytes, 0);
    assert_eq!(service.input.active_confirmed_bytes, 0);
    assert!(!service.input.write_blocked);
    assert!(
        service.terminal_fault.is_none(),
        "READY derivation must not fail: {service:?}"
    );
}

async fn terminal_event(attachment: &mut Attachment) -> RunEvent {
    timeout(scaled(Duration::from_secs(5)), async {
        loop {
            match attachment
                .next_event()
                .await
                .expect("read recovered attachment event")
                .expect("terminal event precedes attachment close")
            {
                event @ (RunEvent::Exited { .. } | RunEvent::Interrupted { .. }) => return event,
                RunEvent::Output { .. } => {}
                RunEvent::ServiceChanged { service } => {
                    panic!("recovered historical Run cannot publish live Native service transitions: {service:?}")
                }
                RunEvent::Gap { latest_output_bytes, .. } => panic!("unexpected recovered gap at {latest_output_bytes}"),
                RunEvent::Tmux { event } => panic!("unexpected recovered tmux event: {event:?}"),
                RunEvent::Resized { size, .. } => {
                    panic!("a recovered Run has no live PTY to confirm a resize: {size:?}")
                }
                RunEvent::ObservationDiscontinuity => {
                    panic!("unexpected recovered observation discontinuity")
                }
            }
        }
    })
    .await
    .expect("recovered terminal event arrives")
}

fn assert_invalid_state<T: std::fmt::Debug>(result: &Result<T, ClientError>) {
    match result {
        Err(ClientError::Protocol {
            code: ErrorCode::InvalidRunState,
            ..
        }) => {}
        Err(ClientError::ControlRejected { failure })
            if failure.error.code == ErrorCode::InvalidRunState => {}
        _ => panic!("expected invalid_run_state, got {result:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn exited_run_recovers_metadata_replay_terminal_controls_and_level_a_fork() {
    let temp = TempDir::new().expect("create persistence fixture directory");
    let state_dir = temp.path().join("state");
    let socket = temp.path().join("ctxmux.sock");
    let mut first = Daemon::start(socket.clone(), &state_dir).await;
    let first_client = first.client();
    let parent = first_client
        .start(shell_spec("printf 'persisted-output'"))
        .await
        .expect("start durable parent");
    let initial_durable_head = parent
        .durable_output_bytes
        .expect("persistent Start reports a durable cursor");
    assert!(
        initial_durable_head <= parent.latest_output_bytes,
        "the dynamic Start snapshot cannot report durable output beyond its live head"
    );
    let exited = wait_terminal(&first_client, parent.id).await;
    assert!(matches!(exited.state, RunState::Exited { code: 0, .. }));
    assert_eq!(
        exited.durable_output_bytes,
        Some(exited.latest_output_bytes)
    );
    assert!(exited.latest_output_bytes > 0);
    first.kill_and_wait();

    let second = Daemon::start(socket, &state_dir).await;
    let client = second.client();
    let recovered = client
        .status(parent.id)
        .await
        .expect("status recovered parent");
    assert_eq!(recovered.id, parent.id);
    assert_eq!(recovered.spec, parent.spec);
    assert_eq!(recovered.lineage, None);
    assert_eq!(recovered.state, exited.state);
    assert_eq!(
        recovered.latest_output_bytes,
        exited.durable_output_bytes.unwrap()
    );
    assert_eq!(
        recovered.durable_output_bytes,
        Some(recovered.latest_output_bytes)
    );

    let (mut attachment, snapshot) = client
        .attach(parent.id, 0)
        .await
        .expect("attach recovered parent");
    assert_eq!(replay_bytes(&snapshot.replay.chunks), b"persisted-output");
    assert_eq!(snapshot.replay.first_available_byte, 0);
    assert_eq!(
        snapshot.replay.latest_output_bytes,
        b"persisted-output".len() as u64
    );
    let (_, suffix) = client
        .attach(parent.id, 4)
        .await
        .expect("attach recovered parent from an interior byte cursor");
    assert_eq!(replay_bytes(&suffix.replay.chunks), b"isted-output");
    assert_eq!(
        suffix.replay.chunks.first().map(|chunk| chunk.start_byte),
        Some(4)
    );
    assert!(matches!(
        terminal_event(&mut attachment).await,
        RunEvent::Exited {
            state: RunState::Exited { code: 0, .. }
        }
    ));
    assert_invalid_state(&client.input(parent.id, b"never".to_vec()).await);
    assert_invalid_state(
        &client
            .resize(parent.id, TerminalSize { cols: 90, rows: 30 })
            .await,
    );
    let parent_stop = client
        .prepare_stop(parent.id)
        .await
        .expect("prepare recovered parent Stop");
    assert_invalid_state(&client.stop(parent_stop).await);
    assert_invalid_state(&client.interrupt(parent.id).await);

    let child = client
        .fork(parent.id, ForkPlan::LevelA)
        .await
        .expect("Level A fork recovered parent");
    assert_ne!(child.id, parent.id);
    assert_eq!(child.spec, parent.spec);
    assert_eq!(
        child.lineage,
        Some(ctxmux_protocol::RunLineage {
            parent: parent.id,
            fidelity: ForkFidelity::LevelA,
        })
    );
    let _ = wait_terminal(&client, child.id).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(
    clippy::too_many_lines,
    reason = "one causal fixture joins persistent cold replacement, stale-PID safety, and identity evidence"
)]
async fn running_record_becomes_interrupted_without_adopting_or_signalling_its_pid() {
    let temp = TempDir::new().expect("create stale PID fixture directory");
    let state_dir = temp.path().join("state");
    let socket = temp.path().join("ctxmux.sock");
    let mut first = Daemon::start(socket.clone(), &state_dir).await;
    let first_client = first.client();
    let first_runtime = first_client
        .runtime_info()
        .await
        .expect("read first Runtime identity");
    assert_runtime_identity(&first_runtime, RuntimeIdPersistence::StateDir);
    let live = first_client
        .start(shell_spec(
            "trap '' HUP TERM; printf 'stale-pid-sentinel'; exec /bin/sleep 60",
        ))
        .await
        .expect("start HUP-ignoring sentinel");
    let sentinel_pid = live.pid.expect("sentinel has a PID");
    timeout(scaled(Duration::from_secs(5)), async {
        loop {
            let info = first_client
                .status(live.id)
                .await
                .expect("read live status");
            if info.durable_output_bytes.is_some_and(|head| head > 0) {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("sentinel output reaches durable cursor");
    first.kill_and_wait();
    assert!(process_is_alive(sentinel_pid));

    let mut unrelated = Command::new("/bin/sleep")
        .arg("60")
        .spawn()
        .expect("start unrelated PID sentinel");
    let unrelated_pid = unrelated.id();
    let database = state_dir.join("state.sqlite3");
    let connection = rusqlite::Connection::open(&database).expect("open stale PID state");
    connection
        .execute(
            "UPDATE runs SET pid = ?2 WHERE id = ?1 AND state_kind = 'running'",
            rusqlite::params![live.id.to_string(), unrelated_pid],
        )
        .expect("replace stored PID with unrelated live process");
    drop(connection);
    assert!(process_is_alive(unrelated_pid));

    let second = Daemon::start(socket, &state_dir).await;
    let client = second.client();
    let replacement_runtime = client
        .runtime_info()
        .await
        .expect("read replacement Runtime identity");
    assert_runtime_identity(&replacement_runtime, RuntimeIdPersistence::StateDir);
    assert_eq!(replacement_runtime.runtime_id, first_runtime.runtime_id);
    assert_ne!(
        replacement_runtime.daemon_instance_id,
        first_runtime.daemon_instance_id
    );
    let recovered = client
        .status(live.id)
        .await
        .expect("status interrupted Run");
    assert_eq!(
        recovered.state,
        RunState::Interrupted {
            reason: InterruptionReason::DaemonRestart
        }
    );
    assert_eq!(recovered.pid, None);
    assert_eq!(
        recovered.durable_output_bytes,
        Some(recovered.latest_output_bytes)
    );
    assert_invalid_state(&client.input(live.id, b"never".to_vec()).await);
    assert_invalid_state(
        &client
            .resize(live.id, TerminalSize { cols: 81, rows: 25 })
            .await,
    );
    let live_stop = client
        .prepare_stop(live.id)
        .await
        .expect("prepare recovered live Stop");
    assert_invalid_state(&client.stop(live_stop).await);
    assert_invalid_state(&client.interrupt(live.id).await);
    assert_invalid_state(
        &client
            .fork(
                live.id,
                ForkPlan::LevelB {
                    spec: shell_spec("exit 0"),
                },
            )
            .await,
    );
    assert!(process_is_alive(sentinel_pid));
    assert!(process_is_alive(unrelated_pid));

    let (mut attachment, snapshot) = client
        .attach(live.id, 0)
        .await
        .expect("attach interrupted Run");
    assert_eq!(replay_bytes(&snapshot.replay.chunks), b"stale-pid-sentinel");
    assert_eq!(
        terminal_event(&mut attachment).await,
        RunEvent::Interrupted {
            reason: InterruptionReason::DaemonRestart
        }
    );
    assert!(process_is_alive(sentinel_pid));
    assert!(process_is_alive(unrelated_pid));
    kill_process(sentinel_pid);
    unrelated.kill().expect("kill unrelated PID sentinel");
    unrelated.wait().expect("reap unrelated PID sentinel");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn persisted_replay_prunes_to_the_exact_per_run_budget_and_recovers_the_tail() {
    const RETENTION_BYTES: usize = 4 * 1024 * 1024;
    let temp = TempDir::new().expect("create durable retention fixture directory");
    let state_dir = temp.path().join("state");
    let socket = temp.path().join("ctxmux.sock");
    let policy =
        json!({"run_output_bytes": RETENTION_BYTES, "durable_run_output_bytes": RETENTION_BYTES});
    let mut first = Daemon::start_with_policy(socket.clone(), &state_dir, policy.clone()).await;
    let client = first.client();
    let run = client
        .start(shell_spec(
            "dd if=/dev/zero bs=8192 count=528 2>/dev/null | tr '\\000' Z",
        ))
        .await
        .expect("start output retention Run");
    let exited = wait_terminal_within(&client, run.id, RETAINED_REPLAY_TERMINAL_WAIT).await;
    assert_eq!(
        exited.durable_output_bytes,
        Some(exited.latest_output_bytes)
    );
    assert!(exited.first_available_byte > 1);
    let (_, live_snapshot) = client
        .attach(run.id, 0)
        .await
        .expect("attach retained live-daemon tail");
    let live_bytes = replay_bytes(&live_snapshot.replay.chunks);
    assert!(live_snapshot.replay.truncated);
    assert!(live_bytes.len() <= RETENTION_BYTES);
    assert!(live_bytes.iter().all(|byte| *byte == b'Z'));
    first.kill_and_wait();

    let second = Daemon::start_with_policy(socket, &state_dir, policy).await;
    let (_, recovered_snapshot) = second
        .client()
        .attach(run.id, 0)
        .await
        .expect("attach recovered retained tail");
    let recovered_bytes = replay_bytes(&recovered_snapshot.replay.chunks);
    // Hot cache and durable retention use independent owners, but equal
    // policies retain the exact same suffix; packing cannot justify extra loss.
    assert_eq!(live_bytes.len(), RETENTION_BYTES);
    assert_eq!(recovered_bytes.len(), RETENTION_BYTES);
    assert_eq!(
        recovered_bytes, live_bytes,
        "cold recovery preserves every funded byte"
    );
    assert_eq!(
        recovered_snapshot.replay.latest_output_bytes,
        exited.latest_output_bytes
    );
    assert_eq!(
        recovered_snapshot.replay.first_available_byte,
        live_snapshot.replay.first_available_byte
    );
    assert_eq!(
        recovered_snapshot.replay.first_available_byte,
        exited.latest_output_bytes - RETENTION_BYTES as u64
    );
    assert!(recovered_snapshot.replay.truncated);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn prior_schema_without_replay_column_is_rejected_without_mutating_data() {
    let temp = TempDir::new().unwrap();
    let current_state = temp.path().join("current");
    let current = Daemon::start(temp.path().join("current.sock"), &current_state).await;
    let current_schema: i64 = rusqlite::Connection::open_with_flags(
        current_state.join("state.sqlite3"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap()
    .pragma_query_value(None, "user_version", |row| row.get(0))
    .unwrap();
    drop(current);

    let _permit = daemon_spawn_permit().await;
    let state_dir = temp.path().join("state");
    std::fs::create_dir(&state_dir).unwrap();
    std::fs::set_permissions(&state_dir, std::fs::Permissions::from_mode(0o700)).unwrap();
    let database = state_dir.join("state.sqlite3");
    let connection = rusqlite::Connection::open(&database).unwrap();
    std::fs::set_permissions(&database, std::fs::Permissions::from_mode(0o600)).unwrap();
    connection
        .set_db_config(
            rusqlite::config::DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE,
            true,
        )
        .unwrap();
    connection
        .execute_batch(
            "PRAGMA journal_mode=WAL;
         PRAGMA user_version=4;
         CREATE TABLE runtime_meta (
             singleton INTEGER PRIMARY KEY,
             schema_version INTEGER NOT NULL,
             runtime_id TEXT NOT NULL,
             current_epoch TEXT NOT NULL
         );
         INSERT INTO runtime_meta VALUES
         (1, 4, '00000000-0000-4000-8000-000000000001', '00000000-0000-4000-8000-000000000002');
         CREATE TABLE retained_evidence (bytes BLOB NOT NULL);
         INSERT INTO retained_evidence VALUES (X'00FF1B5B313B3248');",
        )
        .unwrap();
    drop(connection);
    let original = std::fs::read(&database).unwrap();
    let wal = state_dir.join("state.sqlite3-wal");
    let original_wal = std::fs::read(&wal).unwrap();
    let socket = temp.path().join("ctxmux.sock");
    let output = Command::new(env!("CARGO_BIN_EXE_ctxmuxd"))
        .arg("--socket")
        .arg(&socket)
        .arg("--state-dir")
        .arg(&state_dir)
        .output()
        .expect("run selected daemon against an older format");
    assert!(!output.status.success());
    let error = String::from_utf8(output.stderr).unwrap();
    assert!(
        error.contains(&format!(
            "unsupported ctxmux state schema 4; expected {current_schema}"
        )),
        "{error}"
    );
    assert!(!error.contains("no such column"), "{error}");
    assert!(
        !socket.exists(),
        "unsupported state must never publish service"
    );
    assert_eq!(
        std::fs::read(&database).unwrap(),
        original,
        "refusal must preserve the exact database, including opaque retained bytes"
    );
    assert_eq!(
        std::fs::read(wal).unwrap(),
        original_wal,
        "refusal must preserve the WAL that identifies the saved schema and contains its committed data"
    );
    assert!(
        std::fs::read_dir(state_dir.join("replay"))
            .unwrap()
            .next()
            .is_none(),
        "refusal must not create a current-format replay generation"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn state_lock_and_unknown_schema_fail_before_socket_publication() {
    let temp = TempDir::new().expect("create state ownership fixture directory");
    let state_dir = temp.path().join("state");
    let socket = temp.path().join("owner.sock");
    let owner = Daemon::start(socket, &state_dir).await;
    assert_eq!(
        std::fs::metadata(&state_dir)
            .expect("read state directory metadata")
            .permissions()
            .mode()
            & 0o777,
        0o700
    );
    for name in [
        "state.lock",
        "state.sqlite3",
        "state.sqlite3-wal",
        "state.sqlite3-shm",
    ] {
        let path = state_dir.join(name);
        assert!(path.is_file(), "{name} is a regular state file");
        assert_eq!(
            std::fs::metadata(path)
                .expect("read state file metadata")
                .permissions()
                .mode()
                & 0o777,
            0o600,
            "{name} is owner-only"
        );
    }
    let contender_socket = temp.path().join("contender.sock");
    let contender = Command::new(env!("CARGO_BIN_EXE_ctxmuxd"))
        .arg("--socket")
        .arg(&contender_socket)
        .arg("--state-dir")
        .arg(&state_dir)
        .output()
        .expect("run second state owner");
    assert!(!contender.status.success());
    assert!(
        String::from_utf8_lossy(&contender.stderr).contains("already in use"),
        "unexpected contender stderr: {}",
        String::from_utf8_lossy(&contender.stderr)
    );
    assert!(!contender_socket.exists());
    drop(owner);

    let database = state_dir.join("state.sqlite3");
    let connection = rusqlite::Connection::open(&database).expect("open stopped state database");
    connection
        .pragma_update(None, "user_version", 1_i64)
        .expect("write prior unsupported schema version");
    drop(connection);
    let version_socket = temp.path().join("version.sock");
    let version = Command::new(env!("CARGO_BIN_EXE_ctxmuxd"))
        .arg("--socket")
        .arg(&version_socket)
        .arg("--state-dir")
        .arg(&state_dir)
        .output()
        .expect("run daemon against prior schema");
    assert!(!version.status.success());
    assert!(String::from_utf8_lossy(&version.stderr).contains("unsupported ctxmux state schema"));
    assert!(!version_socket.exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn invalid_persisted_creation_key_fails_before_socket_publication() {
    let temp = TempDir::new().expect("create creation-key corruption fixture");
    let state_dir = temp.path().join("state");
    let socket = temp.path().join("ctxmux.sock");
    let mut first = Daemon::start(socket, &state_dir).await;
    let run = first
        .client()
        .start(shell_spec("exit 0"))
        .await
        .expect("create corruption source Run");
    wait_terminal(&first.client(), run.id).await;
    first.kill_and_wait();

    let database = state_dir.join("state.sqlite3");
    rusqlite::Connection::open(database)
        .expect("open creation-key state")
        .execute(
            "UPDATE runs SET creation_key = '' WHERE id = ?1",
            [run.id.to_string()],
        )
        .expect("write empty creation key");
    let failed_socket = temp.path().join("failed.sock");
    let output = rejected_persistent_daemon(&failed_socket, &state_dir);
    assert!(String::from_utf8_lossy(&output.stderr).contains("corrupt"));
    assert!(!failed_socket.exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn corrupt_replay_generation_fails_closed_without_partial_run_exposure() {
    let temp = TempDir::new().expect("create corrupt generation fixture directory");
    let state_dir = temp.path().join("state");
    let socket = temp.path().join("ctxmux.sock");
    let mut first = Daemon::start(socket, &state_dir).await;
    let client = first.client();
    let run = client
        .start(shell_spec("printf 'atomic-generation'"))
        .await
        .expect("start corruption source Run");
    let exited = wait_terminal(&client, run.id).await;
    assert!(exited.latest_output_bytes > 0);
    first.kill_and_wait();

    let database = state_dir.join("state.sqlite3");
    let connection = rusqlite::Connection::open(&database).expect("open state for corruption");
    connection
        .execute(
            "UPDATE replay_groups SET physical_end=physical_end+1
             WHERE ordinal=(SELECT min(ordinal) FROM replay_groups)",
            [],
        )
        .expect("create parseable mixed replay generation");
    drop(connection);
    let failed_socket = temp.path().join("failed.sock");
    let failed = Command::new(env!("CARGO_BIN_EXE_ctxmuxd"))
        .arg("--socket")
        .arg(&failed_socket)
        .arg("--state-dir")
        .arg(&state_dir)
        .output()
        .expect("run daemon against mixed generation");
    assert!(!failed.status.success());
    assert!(String::from_utf8_lossy(&failed.stderr).contains("corrupt"));
    assert!(!failed_socket.exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn semantically_invalid_native_specs_fail_before_socket_or_sibling_publication() {
    let temp = TempDir::new().expect("create invalid spec fixture directory");
    let state_dir = temp.path().join("state");
    let socket = temp.path().join("ctxmux.sock");
    let mut first = Daemon::start(socket, &state_dir).await;
    let client = first.client();
    let corrupted = client
        .start(shell_spec("printf 'corrupted-source'"))
        .await
        .expect("start corruption source Run");
    let sibling = client
        .start(shell_spec("printf 'valid-sibling'"))
        .await
        .expect("start valid sibling Run");
    wait_terminal(&client, corrupted.id).await;
    wait_terminal(&client, sibling.id).await;
    first.kill_and_wait();

    let database = state_dir.join("state.sqlite3");
    let original_json: String = rusqlite::Connection::open(&database)
        .expect("open state for spec fixture")
        .query_row(
            "SELECT spec_json FROM runs WHERE id = ?1",
            [corrupted.id.to_string()],
            |row| row.get(0),
        )
        .expect("read original native spec");
    let original: Value = serde_json::from_str(&original_json).expect("parse original native spec");

    let mut empty_program = original.clone();
    empty_program["program"] = json!("");
    let mut zero_columns = original.clone();
    zero_columns["initial_size"]["cols"] = json!(0);
    let mut zero_rows = original.clone();
    zero_rows["initial_size"]["rows"] = json!(0);
    let mut empty_reference = original.clone();
    empty_reference["declared_inputs"] = json!([{ "kind": "workspace", "reference": "" }]);

    let cases = [
        ("null", "null".to_owned(), "invalid spec for"),
        (
            "empty-program",
            serde_json::to_string(&empty_program).expect("encode empty program"),
            "Run program must not be empty",
        ),
        (
            "zero-columns",
            serde_json::to_string(&zero_columns).expect("encode zero columns"),
            "terminal rows and columns must be greater than zero",
        ),
        (
            "zero-rows",
            serde_json::to_string(&zero_rows).expect("encode zero rows"),
            "terminal rows and columns must be greater than zero",
        ),
        (
            "empty-reference",
            serde_json::to_string(&empty_reference).expect("encode empty reference"),
            "Run input references must not be empty",
        ),
    ];

    for (label, spec_json, expected) in cases {
        rewrite_persisted_spec(&database, corrupted.id, &spec_json);
        let failed_socket = temp.path().join(format!("failed-{label}.sock"));
        let output = rejected_persistent_daemon(&failed_socket, &state_dir);
        assert!(
            String::from_utf8_lossy(&output.stderr).contains("corrupt"),
            "unexpected {label} startup error: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(
            String::from_utf8_lossy(&output.stderr).contains(expected),
            "{label} failed through the wrong invariant: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(
            !failed_socket.exists(),
            "{label} published a socket exposing the valid sibling"
        );
        let rejected_client = Client::new(&failed_socket);
        assert!(matches!(
            rejected_client.list().await,
            Err(ClientError::Connect { .. })
        ));
        assert!(matches!(
            rejected_client.attach(sibling.id, 0).await,
            Err(ClientError::Connect { .. })
        ));
    }

    rewrite_persisted_spec(&database, corrupted.id, &original_json);
    let recovered_socket = temp.path().join("recovered.sock");
    let recovered = Daemon::start(recovered_socket, &state_dir).await;
    let recovered_runs = recovered
        .client()
        .list()
        .await
        .expect("list repaired fixture state");
    assert!(recovered_runs.iter().any(|run| run.id == corrupted.id));
    assert!(recovered_runs.iter().any(|run| run.id == sibling.id));
}

#[test]
fn unsafe_state_directory_and_sidecar_paths_fail_before_socket_publication() {
    let temp = TempDir::new().expect("create unsafe state path fixture directory");

    let insecure = temp.path().join("insecure");
    std::fs::create_dir(&insecure).expect("create insecure state directory");
    std::fs::set_permissions(&insecure, std::fs::Permissions::from_mode(0o755))
        .expect("set insecure state directory mode");
    assert_startup_rejected(
        &temp.path().join("insecure.sock"),
        &insecure,
        "permissions must be exactly 0700",
    );

    let real = temp.path().join("real");
    std::fs::create_dir(&real).expect("create real state directory");
    std::fs::set_permissions(&real, std::fs::Permissions::from_mode(0o700))
        .expect("protect real state directory");
    let linked = temp.path().join("linked");
    symlink(&real, &linked).expect("create state directory symlink");
    assert_startup_rejected(&temp.path().join("linked.sock"), &linked, "not a symlink");

    let sidecar_state = temp.path().join("sidecar-state");
    std::fs::create_dir(&sidecar_state).expect("create sidecar state directory");
    std::fs::set_permissions(&sidecar_state, std::fs::Permissions::from_mode(0o700))
        .expect("protect sidecar state directory");
    let unrelated = temp.path().join("unrelated-database");
    std::fs::write(&unrelated, b"unrelated").expect("write unrelated sidecar target");
    symlink(&unrelated, sidecar_state.join("state.sqlite3"))
        .expect("create database sidecar symlink");
    assert_startup_rejected(
        &temp.path().join("sidecar.sock"),
        &sidecar_state,
        "regular file",
    );
    assert_eq!(
        std::fs::read(unrelated).expect("read untouched sidecar target"),
        b"unrelated"
    );
}

fn process_is_alive(pid: u32) -> bool {
    Command::new("/bin/kill")
        .arg("-0")
        .arg(pid.to_string())
        .status()
        .is_ok_and(|status| status.success())
}

fn rewrite_persisted_spec(database: &Path, id: RunId, spec_json: &str) {
    let connection = rusqlite::Connection::open(database).expect("open state to rewrite spec");
    let updated = connection
        .execute(
            "UPDATE runs
             SET metadata_bytes = metadata_bytes - length(CAST(spec_json AS BLOB)) + ?3,
                 spec_json = ?2
             WHERE id = ?1",
            rusqlite::params![
                id.to_string(),
                spec_json,
                i64::try_from(spec_json.len()).expect("fixture spec length fits SQLite")
            ],
        )
        .expect("rewrite persisted native spec and metadata accounting");
    assert_eq!(updated, 1);
}

fn rejected_persistent_daemon(socket: &Path, state_dir: &Path) -> std::process::Output {
    let mut child = Command::new(env!("CARGO_BIN_EXE_ctxmuxd"))
        .arg("--socket")
        .arg(socket)
        .arg("--state-dir")
        .arg(state_dir)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn rejected persistent daemon");
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if child
            .try_wait()
            .expect("poll rejected persistent daemon")
            .is_some()
        {
            let output = child
                .wait_with_output()
                .expect("collect rejected persistent daemon output");
            assert!(!output.status.success());
            return output;
        }
        if socket.exists() || Instant::now() >= deadline {
            let _ = child.kill();
            let output = child
                .wait_with_output()
                .expect("reap unexpectedly live persistent daemon");
            panic!(
                "invalid state did not fail before socket publication: status={} stderr={}",
                output.status,
                String::from_utf8_lossy(&output.stderr)
            );
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn kill_process(pid: u32) {
    let status = Command::new("/bin/kill")
        .arg("-KILL")
        .arg(pid.to_string())
        .status()
        .expect("kill test-owned stale PID sentinel");
    assert!(status.success());
}

fn assert_startup_rejected(socket: &Path, state_dir: &Path, expected: &str) {
    let output = Command::new(env!("CARGO_BIN_EXE_ctxmuxd"))
        .arg("--socket")
        .arg(socket)
        .arg("--state-dir")
        .arg(state_dir)
        .output()
        .expect("run daemon against unsafe state path");
    assert!(!output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains(expected),
        "unexpected startup failure: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(!socket.exists());
}

/// Real filesystem fault and real PTY, then a different daemon process reads
/// the original committed bytes. Restoring the same inode is the only repair.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(
    clippy::too_many_lines,
    reason = "one real owner and its cold successor prove both original path and permission restoration"
)]
async fn removable_replay_path_recovers_same_live_owner_and_cold_process() {
    use ctxmux_protocol::StorageTransactionOutcome;
    use std::fs;
    for permission_fault in [false, true] {
        let temp = TempDir::new().unwrap();
        let state = temp.path().join("state");
        let socket = temp.path().join("ctxmux.sock");
        let mut first = Daemon::start(socket.clone(), &state).await;
        let client = first.client();
        let identity = client.runtime_info().await.unwrap();
        let original = client
            .start(shell_spec(
                "stty -echo; printf before; read go; printf pending; read done; printf final",
            ))
            .await
            .unwrap();
        timeout(scaled(Duration::from_secs(5)), async {
            while client
                .status(original.id)
                .await
                .unwrap()
                .durable_output_bytes
                != Some(6)
            {
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        let replay = state.join("replay");
        let held = state.join("held-original-replay");
        if permission_fault {
            fs::set_permissions(&replay, fs::Permissions::from_mode(0o0)).unwrap();
        } else {
            fs::rename(&replay, &held).unwrap();
        }
        client.input(original.id, b"go\n".to_vec()).await.unwrap();
        timeout(scaled(Duration::from_secs(5)), async {
            loop {
                let (_, observed) = client.observe_storage(original.id).await.unwrap();
                let persistence = observed.persistence.unwrap();
                if let Some(failure) = persistence.storage_failure {
                    assert!(persistence.first_failure.is_none());
                    assert!(persistence.queued_append_commands > 0);
                    assert_eq!(persistence.committed_output_bytes, 6);
                    assert_eq!(persistence.offered_output_bytes, 13);
                    assert_eq!(
                        failure.transaction_outcome,
                        StorageTransactionOutcome::NotCommitted
                    );
                    assert_eq!(
                        failure.system_errno,
                        Some(if permission_fault { 13 } else { 2 })
                    );
                    break;
                }
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("real filesystem failure must retain accepted output");
        // Repeat observations through a sustained fault; they must neither retry
        // the client's input nor silently release actor debt.
        sleep(Duration::from_millis(200)).await;
        assert_eq!(client.status(original.id).await.unwrap().pid, original.pid);
        assert!(
            client
                .list()
                .await
                .unwrap()
                .iter()
                .any(|run| run.id == original.id)
        );
        if permission_fault {
            fs::set_permissions(&replay, fs::Permissions::from_mode(0o700)).unwrap();
        } else {
            fs::rename(&held, &replay).unwrap();
        }
        timeout(scaled(Duration::from_secs(5)), async {
            loop {
                let (_, observed) = client.observe_storage(original.id).await.unwrap();
                let persistence = observed.persistence.unwrap();
                if persistence.committed_output_bytes == 13 && persistence.storage_failure.is_none()
                {
                    assert_eq!(persistence.queued_append_commands, 0);
                    break;
                }
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("same owner converges after original path repair without resending");
        assert_eq!(client.runtime_info().await.unwrap(), identity);
        assert_eq!(client.status(original.id).await.unwrap().pid, original.pid);
        let second = client
            .start(shell_spec(
                "stty -echo; printf second; read done; printf ok",
            ))
            .await
            .unwrap();
        timeout(scaled(Duration::from_secs(5)), async {
            while client.status(second.id).await.unwrap().durable_output_bytes != Some(6) {
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        client.input(second.id, b"done\n".to_vec()).await.unwrap();
        wait_terminal(&client, second.id).await;
        client.input(original.id, b"done\n".to_vec()).await.unwrap();
        let ended = wait_terminal(&client, original.id).await;
        assert_eq!(ended.durable_output_bytes, Some(18));
        let (_, snapshot) = client.attach(original.id, 0).await.unwrap();
        assert_eq!(replay_bytes(&snapshot.replay.chunks), b"beforependingfinal");
        first.kill_and_wait();
        let reopened = Daemon::start(socket, &state).await;
        let cold = reopened.client();
        let saved = cold.status(original.id).await.unwrap();
        assert_eq!(saved.id, original.id);
        assert_eq!(saved.spec, original.spec);
        assert_eq!(saved.durable_output_bytes, Some(18));
        let (_, snapshot) = cold.attach(original.id, 0).await.unwrap();
        assert_eq!(replay_bytes(&snapshot.replay.chunks), b"beforependingfinal");
        let (_, snapshot) = cold.attach(second.id, 0).await.unwrap();
        assert_eq!(replay_bytes(&snapshot.replay.chunks), b"secondok");
    }
}
