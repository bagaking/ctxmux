use std::{
    collections::BTreeMap,
    io::{self, Read},
    os::unix::net::UnixStream,
    sync::{Arc, mpsc},
    time::{Duration, Instant},
};

use ctxmux_protocol::{NativeOutputStatus, RunEvent, RunId, RunState, TerminalSize};

use super::{NativeRunOwner, start_public_echo_run};
use crate::{NativeWaitFailure, Run, native_control::NativeControlOwner};

// The stopped empty reactor leaves the real wake stream under the test's
// authority. No background Run or elapsed poll interval can generate a byte.
fn deferral_wake_fixture() -> (Arc<Run>, UnixStream) {
    let mut owner = NativeRunOwner::default();
    owner
        .shutdown(Instant::now() + Duration::from_secs(2))
        .unwrap();
    let (wake, reader) = super::super::OwnerWake::pair().unwrap();
    Arc::get_mut(&mut owner.inner).unwrap().wake = wake;
    let id = RunId::new();
    let control = NativeControlOwner::new_for_wait_test(id, owner.owner_wake());
    let run = Run::new_native(
        crate::NativeSpawnConfig {
            clipboard_key: None,
            id,
            spec: ctxmux_protocol::RunSpec {
                terminal_replies: None,
                program: "/bin/cat".to_owned(),
                args: Vec::new(),
                cwd: None,
                env: BTreeMap::new(),
                initial_size: TerminalSize::default(),
                declared_inputs: Vec::new(),
            },
            lineage: None,
            persistence_mode: crate::PersistenceMode::PersistentCapable,
            input_drains: crate::native_control::InputDrainGate::default(),
            native_runs: owner,
            terminal_publications: crate::TerminalPublicationOwner::default(),
            wait_failure: NativeWaitFailure::default(),
            qualification_stats: crate::qualification_stats::QualificationStats::default(),
            retention_budget: crate::RetentionBudget::production(),
        },
        id,
        None,
        control,
    );
    (run, reader.socket)
}

fn assert_no_wake(reader: &mut UnixStream) {
    let result = reader.read(&mut [0]);
    assert!(
        result.is_err_and(|error| error.kind() == io::ErrorKind::WouldBlock),
        "an unrelated release woke the reactor"
    );
}

fn assert_target_wakes(reader: &mut UnixStream) {
    let mut byte = [0];
    assert_eq!(reader.read(&mut byte).unwrap(), 1);
    assert_eq!(byte, [1]);
    assert_no_wake(reader);
}

#[test]
fn unrelated_unlock_preserves_output_deferral() {
    let (run, mut reader) = deferral_wake_fixture();
    let held = run.lock_owner(&run.output);
    assert_eq!(run.try_output_turn().err().unwrap().pressure(), Some(true));
    assert_no_wake(&mut reader);
    drop(held);
    assert_target_wakes(&mut reader);
}

#[test]
fn unrelated_unlock_preserves_binding_deferral() {
    let (run, mut reader) = deferral_wake_fixture();
    let held = run.lock_owner(&run.persistence);
    assert_eq!(run.try_output_turn().err().unwrap().pressure(), Some(true));
    assert_no_wake(&mut reader);
    drop(held);
    assert_target_wakes(&mut reader);
}

#[test]
fn unrelated_unlock_preserves_transition_deferral() {
    let (run, mut reader) = deferral_wake_fixture();
    let held = run.lock_owner(&run.persistence_transition);
    assert_eq!(run.try_output_turn().err().unwrap().pressure(), Some(true));
    drop(run.lock_owner(&run.output));
    assert_no_wake(&mut reader);
    drop(held);
    assert_target_wakes(&mut reader);
}

#[tokio::test]
#[allow(
    clippy::too_many_lines,
    reason = "one physical PTY fixture verifies shared-journal backpressure, service, and exact bytes"
)]
async fn shared_journal_wait_keeps_service_and_original_pty_bytes() {
    use super::super::{
        OutputPause, OwnerDiagnostics, OwnerWake, PollFdBuffer, poll_outputs, read_ready_outputs,
    };

    let owner = NativeRunOwner::default();
    let commands = super::borrow_owner_commands(&owner);
    let (run, mut registration) = super::capture_registration(&owner, &commands, || {
        super::spawn_actual_run(
            &owner,
            "stty raw -echo; printf ORIGINAL; exec /bin/cat",
            NativeWaitFailure::default(),
            crate::PersistenceMode::PersistentCapable,
        )
    });
    let state = tempfile::tempdir().unwrap();
    let (persistence, _) = crate::Persistence::open(state.path().join("state")).unwrap();
    let committed = persistence
        .insert_start(
            &ctxmux_protocol::CreateOperationKey::new("journal-wait").unwrap(),
            &run.persistence_start_info(),
        )
        .unwrap();
    let (wake, mut wake_reader) = OwnerWake::pair().unwrap();
    run.install_committed_persistence(committed.durable.clone());
    committed.durable.register_output_wake(wake.clone());
    run.activate_persistence_after_publication();
    persistence.barrier().unwrap();
    run.native_owner_ready();

    let child = registration
        .child
        .replace(crate::PendingChild::new(Box::new(super::WatchingChild)))
        .unwrap();
    let mut entries = [registration.into_entry()];
    let timeout = super::super::Timespec::try_from(Duration::from_secs(2)).unwrap();
    let wait_readable = |entry: &super::super::NativeEntry| {
        let reader = &entry.output.as_ref().unwrap().reader;
        let mut fds = [super::super::PollFd::new(
            reader,
            super::super::PollFlags::IN,
        )];
        assert_eq!(super::super::poll(&mut fds, Some(&timeout)).unwrap(), 1);
        assert!(fds[0].revents().contains(super::super::PollFlags::IN));
    };
    wait_readable(&entries[0]);
    let signal_driven = std::sync::atomic::AtomicBool::new(false);
    let diagnostics = OwnerDiagnostics::default();
    let resources = crate::ResourceLimits::DEFAULT;
    let mut descriptors = PollFdBuffer::default();
    let mut poll_turn = |entries: &mut [_]| {
        poll_outputs(
            entries,
            &mut wake_reader,
            (&signal_driven, None),
            &diagnostics,
            resources,
            &mut descriptors,
            (Vec::new(), 0),
        )
        .unwrap()
    };
    let mut ready = poll_turn(&mut entries);
    let mut fair_start = 0;
    let mut read_turn = |entries: &mut [_], ready: &mut _| {
        read_ready_outputs(entries, ready, resources, &mut fair_start, || Ok(false)).unwrap();
    };
    let journal = run.durable_output().unwrap().published();
    let held = crate::mutex_lock(journal);
    read_turn(&mut entries, &mut ready);
    assert!(entries[0].output.as_ref().unwrap().pause == Some(OutputPause::ReadableJournal));
    assert_eq!(run.info().latest_output_bytes, 0);
    assert!(matches!(
        run.info().native_service.unwrap().output,
        NativeOutputStatus::Serving {}
    ));

    wake.wake();
    let retry = poll_turn(&mut entries);
    assert!(!retry.entries[0].0);
    assert!(matches!(
        run.info().native_service.unwrap().output,
        NativeOutputStatus::Serving {}
    ));

    run.native_output_pressure(Some(true));
    wake.wake();
    let retry = poll_turn(&mut entries);
    assert!(!retry.entries[0].0);
    assert!(matches!(
        run.info().native_service.unwrap().output,
        NativeOutputStatus::Backpressured {}
    ));

    drop(held);
    wake.wake();
    let ready_after_wake = poll_turn(&mut entries);
    assert!(ready_after_wake.owner_woken && ready_after_wake.entries[0].0);
    assert_eq!(
        run.info().latest_output_bytes,
        0,
        "control still goes first"
    );
    entries[0].output.as_mut().unwrap().pause = Some(OutputPause::ReadableJournal);
    // The persistence wake is independent of the read qualification. With no
    // control wake pending, use the already readable PTY under the fresh turn.
    let (_quiet, mut quiet_reader) = OwnerWake::pair().unwrap();
    let mut retry = |entries: &mut [_]| {
        poll_outputs(
            entries,
            &mut quiet_reader,
            (&signal_driven, None),
            &diagnostics,
            resources,
            &mut PollFdBuffer::default(),
            (Vec::new(), 0),
        )
        .unwrap()
    };
    assert!(
        !retry(&mut entries).entries[0].0,
        "one output turn was already used"
    );
    assert_eq!(
        ctxmux_client::replay_bytes(&run.lock_owner(&run.output).replay(0).chunks),
        b"ORIGINAL"
    );
    persistence.barrier().unwrap();
    assert_eq!(run.info().durable_output_bytes, Some(8));
    // A stale readable hint on a live but drained PTY is consumed on the
    // first nonblocking attempt. It cannot keep polling an empty read.
    entries[0].output.as_mut().unwrap().pause = Some(OutputPause::ReadableJournal);
    assert!(!retry(&mut entries).entries[0].0);
    assert!(entries[0].output.as_ref().unwrap().pause.is_none());
    assert_eq!(run.info().latest_output_bytes, 8);
    assert!(matches!(
        run.info().native_service.unwrap().output,
        NativeOutputStatus::Serving {}
    ));

    let first = b"first";
    let next = b"second";
    let enqueue = |entry: &super::super::NativeEntry, key, offset, data: &[u8]| {
        entry
            .control
            .begin_recoverable_input(
                ctxmux_protocol::InputOperationKey::new(key).unwrap(),
                offset,
                data.to_vec(),
            )
            .unwrap()
    };
    let source = enqueue(&entries[0], "before-deferral", 0, first);
    entries[0]
        .control
        .progress_input(resources.input_turn_commands, resources.input_turn_bytes);
    let receipt_timeout = Duration::from_secs(2);
    let written = tokio::time::timeout(receipt_timeout, source.resolve())
        .await
        .unwrap()
        .unwrap();
    assert_eq!((written.start_byte, written.end_byte), (0, 5));
    wait_readable(&entries[0]);
    let mut first_echo = retry(&mut entries);
    assert!(first_echo.entries[0].0, "the real child has bytes to read");
    let held = crate::mutex_lock(journal);
    read_turn(&mut entries, &mut first_echo);
    assert!(entries[0].output.as_ref().unwrap().pause == Some(OutputPause::ReadableJournal));
    drop(held);

    let pending = enqueue(&entries[0], "already-pending", 5, next);
    let mut recovered = retry(&mut entries);
    assert_eq!(
        run.info().latest_output_bytes,
        8,
        "an already-registered input must share the normal input-before-output turn"
    );
    assert_eq!(recovered.entries[0], (true, true));
    read_turn(&mut entries, &mut recovered);
    let receipt = tokio::time::timeout(receipt_timeout, pending.resolve())
        .await
        .unwrap()
        .unwrap();
    assert_eq!((receipt.start_byte, receipt.end_byte), (5, 11));
    let expected = b"ORIGINALfirstsecond";
    let deadline = Instant::now() + Duration::from_secs(2);
    while run.info().latest_output_bytes < expected.len() as u64 {
        assert!(
            Instant::now() < deadline,
            "the real PTY must echo both inputs"
        );
        let mut ready = retry(&mut entries);
        read_turn(&mut entries, &mut ready);
    }
    assert_eq!(
        ctxmux_client::replay_bytes(&run.lock_owner(&run.output).replay(0).chunks),
        expected
    );
    persistence.barrier().unwrap();
    assert_eq!(run.info().durable_output_bytes, Some(expected.len() as u64));
    drop(child);
}

async fn wait_for_live_bytes(
    view: &ctxmux_client::Attachment,
    start: u64,
    expected: &[u8],
) -> Result<(), tokio::time::error::Elapsed> {
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut received = Vec::new();
        while received.len() < expected.len() {
            match view.next_event().await.unwrap().unwrap() {
                RunEvent::Output { chunk, .. } => {
                    assert_eq!(chunk.start_byte, start + received.len() as u64);
                    received.extend(chunk.data);
                    assert_eq!(chunk.end_byte, start + received.len() as u64);
                    assert!(expected.starts_with(&received));
                }
                RunEvent::ServiceChanged { .. } => {}
                event => panic!("unexpected output event: {event:?}"),
            }
        }
    })
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shared_hot_replay_wakes_a_quiet_peer_after_commit() {
    for cache_bytes in [1_usize, 1024] {
        check_shared_hot_replay_wake(cache_bytes).await;
    }
}

#[allow(
    clippy::too_many_lines,
    reason = "one held commit, two original PTYs and both replay windows share a fixture"
)]
async fn check_shared_hot_replay_wake(cache_bytes: usize) {
    let state = tempfile::tempdir().unwrap();
    let resources = crate::ResourceLimits {
        hot_output_bytes: cache_bytes as u64,
        run_output_bytes: cache_bytes,
        ..crate::ResourceLimits::DEFAULT
    };
    let (persistence, recovered) =
        crate::Persistence::open_with_resources(state.path().join("state"), resources, None)
            .unwrap();
    let manager = Arc::new(crate::RunManager::persistent(
        persistence.clone(),
        recovered,
    ));
    let server = crate::tests::InProcessServer::start(manager);
    let client = &server.client;
    let timeout = Duration::from_secs(5);
    let mut runs = Vec::new();
    for (index, repeat) in [cache_bytes, 1].into_iter().enumerate() {
        let ready = state.path().join(format!("ready-{index}"));
        let run = client
            .start(ctxmux_protocol::RunSpec {
                terminal_replies: None,
                program: "/usr/bin/python3".to_owned(),
                args: vec![
                    "-u".to_owned(),
                    "-c".to_owned(),
                    concat!(
                        "import os, sys, tty\n",
                        "tty.setraw(0)\n",
                        "ready, repeat = sys.argv[1:3]\n",
                        "open(ready, 'xb').close()\n",
                        "while data := os.read(0, 1):\n",
                        " assert os.write(1, data * int(repeat)) == int(repeat)\n",
                        " open(ready + '.wrote', 'ab').close()\n",
                    )
                    .to_owned(),
                    ready.to_str().unwrap().to_owned(),
                    repeat.to_string(),
                ],
                cwd: None,
                env: BTreeMap::new(),
                initial_size: TerminalSize::default(),
                declared_inputs: Vec::new(),
            })
            .await
            .unwrap();
        tokio::time::timeout(timeout, async {
            while !ready.exists() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("the original PTY entered raw mode without consuming hot output");
        let (view, snapshot) = client.attach(run.id, 0).await.unwrap();
        assert_eq!(snapshot.replay.latest_output_bytes, 0);
        runs.push((run, view));
    }
    let [(first, first_view), (peer, peer_view)] = &runs[..] else {
        unreachable!("fixture has two real PTYs");
    };
    // Start can leave an empty Append collecting a batch. The pause hook
    // fires only at batch entry, so settle both starts before arming it.
    persistence.barrier().unwrap();
    let first_payload = vec![b'a'; cache_bytes];
    let (reached, release) = persistence.pause_next_append();
    client.input(first.id, b"a".to_vec()).await.unwrap();
    if tokio::task::spawn_blocking(move || reached.recv_timeout(timeout))
        .await
        .unwrap()
        .is_err()
    {
        let wrote = state.path().join("ready-0.wrote").exists();
        let status = client.status(first.id).await.unwrap();
        panic!(
            "original append did not reach the held commit, PTY write returned={wrote}, cache={cache_bytes}: {status:?}"
        );
    }
    wait_for_live_bytes(first_view, 0, &first_payload)
        .await
        .expect("the producer's original attachment sees the complete cache-filling burst");
    assert_eq!(
        client.status(first.id).await.unwrap().durable_output_bytes,
        Some(0)
    );

    let applied = client.input(peer.id, b"b".to_vec()).await.unwrap();
    assert_eq!((applied.run.id, applied.run.pid), (peer.id, peer.pid));
    tokio::time::timeout(timeout, async {
        loop {
            match peer_view.next_event().await.unwrap().unwrap() {
                RunEvent::ServiceChanged { service }
                    if matches!(service.output, NativeOutputStatus::Backpressured {}) =>
                {
                    break;
                }
                RunEvent::ServiceChanged { .. } => {}
                event => panic!("the peer crossed the unfunded PTY read boundary: {event:?}"),
            }
        }
    })
    .await
    .expect("the quiet peer waits on the first Run's cache funding");
    let paused = client.status(peer.id).await.unwrap();
    assert_eq!(
        (paused.latest_output_bytes, paused.durable_output_bytes),
        (0, Some(0))
    );

    release.send(()).unwrap();
    // No RPC, input, or unrelated output can trigger another Native turn here.
    if wait_for_live_bytes(peer_view, 0, b"b").await.is_err() {
        let first = client.status(first.id).await.unwrap();
        let peer = client.status(peer.id).await.unwrap();
        panic!(
            "the original quiet peer did not receive its exact byte after commit, cache={cache_bytes}: producer={first:?}, peer={peer:?}"
        );
    }
    persistence.barrier().unwrap();
    for (run, payload) in [(first, first_payload.as_slice()), (peer, b"b".as_slice())] {
        let status = client.status(run.id).await.unwrap();
        assert_eq!((status.id, status.pid), (run.id, run.pid));
        assert!(status.state.is_running());
        assert_eq!(status.durable_output_bytes, Some(payload.len() as u64));
        let (_, snapshot) = client.attach(run.id, 0).await.unwrap();
        assert_eq!(
            ctxmux_client::replay_bytes(&snapshot.replay.chunks),
            payload
        );
    }
    for (run, view) in runs {
        view.detach().await.unwrap();
        client.stop_once(run.id).await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_output_deferral_preserves_two_real_runs() {
    let state = tempfile::tempdir().unwrap();
    let (persistence, recovered) = crate::Persistence::open(state.path().join("state")).unwrap();
    let manager = Arc::new(crate::RunManager::persistent(
        persistence.clone(),
        recovered,
    ));
    let server = crate::tests::InProcessServer::start(Arc::clone(&manager));
    let (first, first_view) = start_public_echo_run(&server.client, b"A").await;
    let (neighbor, neighbor_view) = start_public_echo_run(&server.client, b"B").await;
    persistence.barrier().unwrap();

    let original = manager.get(first.id).unwrap();
    let (locked, reached) = tokio::sync::oneshot::channel();
    let (resume, release) = mpsc::channel::<()>();
    let holder = std::thread::spawn(move || {
        let _binding = original.lock_owner(&original.persistence);
        let _ = locked.send(());
        let _ = release.recv();
    });
    tokio::time::timeout(Duration::from_secs(5), reached)
        .await
        .unwrap()
        .unwrap();
    let receipt = server
        .client
        .input(first.id, b"first".to_vec())
        .await
        .unwrap();
    assert_eq!((receipt.run.id, receipt.run.pid), (first.id, first.pid));
    assert_eq!(receipt.receipt.range.start_byte, 1);
    assert_eq!(receipt.receipt.range.end_byte, 6);
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match first_view.next_event().await.unwrap().unwrap() {
                RunEvent::ServiceChanged { service }
                    if matches!(service.output, NativeOutputStatus::Backpressured {}) =>
                {
                    break;
                }
                RunEvent::ServiceChanged { .. } => {}
                event => panic!("output reached the view before the binding unlocked: {event:?}"),
            }
        }
    })
    .await
    .expect("real reader reached the held binding");

    let receipt = server
        .client
        .input(neighbor.id, b"neighbor".to_vec())
        .await
        .unwrap();
    assert_eq!(
        (receipt.run.id, receipt.run.pid),
        (neighbor.id, neighbor.pid)
    );
    assert_eq!(receipt.receipt.range.start_byte, 1);
    assert_eq!(receipt.receipt.range.end_byte, 9);
    wait_for_live_bytes(&neighbor_view, 6, b"neighbor")
        .await
        .expect("the neighbor receives its exact bytes");

    drop(resume);
    holder.join().unwrap();
    wait_for_live_bytes(&first_view, 6, b"first")
        .await
        .expect("the original attachment receives its exact bytes");

    for (run, view) in [(first, first_view), (neighbor, neighbor_view)] {
        let owner = manager.get(run.id).unwrap();
        view.detach().await.unwrap();
        let stopped = server.client.stop_once(run.id).await.unwrap().run;
        assert_eq!((stopped.id, stopped.pid), (run.id, run.pid));
        assert!(matches!(stopped.state, RunState::Exited { .. }));
        assert!(owner.child_reaped());
        drop(owner);
        let retained = server.client.status(run.id).await.unwrap();
        assert_eq!(
            (retained.id, retained.pid, retained.state),
            (stopped.id, stopped.pid, stopped.state)
        );
    }
}
