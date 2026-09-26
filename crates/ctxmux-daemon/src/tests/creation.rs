use super::*;
use crate::ResourceLimits;
use crate::creation::RunRegistry;
use crate::native_control::InputDrainGate;
use ctxmux_protocol::{ForkFidelity, RunId, RunInfo, RunLineage};
use std::collections::{HashSet, VecDeque};

/// The executable Rust test owns an isolated real daemon for SDK/CLI failures.
#[test]
fn creation_failure_public_subprocess() {
    let Some(directory) = std::env::var_os("CTXMUX_CREATION_TEST_DIR") else {
        return;
    };
    let directory = std::path::PathBuf::from(directory);
    let before_commit = std::env::var_os("CTXMUX_CREATION_BEFORE_COMMIT").is_some();
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let (persistence, recovered) = Persistence::open(directory.join("state")).unwrap();
            let (hook, _reached) = creation_hook(CreationHookPoint::AfterSpawn, false);
            let manager = Arc::new(RunManager {
                creation_hook: Some(Arc::clone(&hook)),
                ..RunManager::persistent(persistence.clone(), recovered)
            });
            let server = InProcessServer::start(manager);
            if before_commit {
                persistence.fail_next_start_before_commit();
            } else {
                persistence.hold_start_outcome_observation_for_test();
                persistence.fail_next_insert_after_commit();
            }
            std::fs::write(
                directory.join("ready.json"),
                serde_json::to_vec(
                    &serde_json::json!({"socketPath": server.directory.path().join("ctxmux.sock")}),
                )
                .unwrap(),
            )
            .unwrap();
            tokio::time::timeout(Duration::from_secs(30), async {
                while !directory.join("release").exists() {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
            assert_eq!(
                hook.physical_spawn_count(),
                1,
                "all retries and prelaunch refusals retain one physical launch"
            );
            persistence.release_start_commit_probe_for_test();
            for run in server.manager.list_all() {
                if run.state.is_running() {
                    server.manager.get(run.id).unwrap().stop().await.unwrap();
                }
            }
            server
                .manager
                .shutdown_owned_controls(Duration::from_secs(5))
                .unwrap();
        });
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(
    clippy::too_many_lines,
    reason = "one real two-Run FIFO and cold-recovery proof keeps its causal queue interleaving explicit"
)]
async fn hot_tail_finalize_fences_interleaved_real_run_prefixes() {
    let temp = tempfile::tempdir().unwrap();
    let state_dir = temp.path().join("state");
    let resources = ResourceLimits {
        // The parked writer holds both original same-boot output slots.
        // Fund those slots and the three outstanding bytes on the busiest
        // Run while preserving the original durable retention limits.
        hot_output_bytes: 2 * crate::native_runtime::OUTPUT_READ_BUFFER_BYTES as u64,
        run_output_bytes: b"123".len(),
        durable_replay_bytes: Some(2),
        durable_run_output_bytes: Some(1),
        ..ResourceLimits::DEFAULT
    };
    let (persistence, recovered) =
        Persistence::open_with_resources(state_dir.clone(), resources, None).unwrap();
    let server = InProcessServer::start(Arc::new(RunManager::persistent(
        persistence.clone(),
        recovered,
    )));
    let mut runs = Vec::new();
    for name in ["a", "b"] {
        let ready = temp.path().join(name);
        let spec = RunSpec {
            program: "/bin/sh".to_owned(),
            args: vec![
                "-c".to_owned(),
                concat!(
                    "stty -echo -icanon min 1 time 0; : > \"$1\"; ",
                    "while IFS= read -r line; do printf '%s' \"$line\"; ",
                    "[ \"$line\" != Z ] || exit 0; done"
                )
                .to_owned(),
                "ctxmux-fifo-fixture".to_owned(),
                ready.to_string_lossy().into_owned(),
            ],
            ..long_running_spec()
        };
        let run = server.client.start(spec).await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while !ready.exists() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        runs.push(run);
    }
    persistence.barrier().unwrap();
    let first = server.manager.get(runs[0].id).unwrap();
    let second = server.manager.get(runs[1].id).unwrap();
    let (view_a, _) = server.client.attach(runs[0].id, 0).await.unwrap();
    let (view_b, _) = server.client.attach(runs[1].id, 0).await.unwrap();
    let (paused, release) = persistence.pause_next_append();
    server
        .client
        .input(runs[0].id, b"1\n".to_vec())
        .await
        .unwrap();
    paused.recv_timeout(Duration::from_secs(5)).unwrap();
    // A1 is in the paused actor. A2, B1, A3, B2 are accepted in exactly
    // this order. B2 exits, so lifecycle priority must find B1 through A2,
    // without then allowing the batch collector to overtake A2 with A3.
    for (run, bytes, head) in [
        (&first, b"2\n", 2),
        (&second, b"b\n", 1),
        (&first, b"3\n", 3),
        (&second, b"Z\n", 2),
    ] {
        server.client.input(run.id, bytes.to_vec()).await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if run.info().latest_output_bytes == head
                    && run
                        .lock_owner(&run.persistence)
                        .active()
                        .unwrap()
                        .next_replay_start()
                        == head
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }
    assert_eq!(second.info().durable_output_bytes, Some(0));
    release.send(()).unwrap();
    wait_for_exit(&server.client, runs[1].id).await;
    assert!(!persistence.is_failed());
    assert_eq!(second.info().durable_output_bytes, Some(2));
    for (view, expected) in [(&view_a, b"123".as_slice()), (&view_b, b"bZ".as_slice())] {
        let mut bytes = Vec::new();
        let mut cursor = 0;
        tokio::time::timeout(Duration::from_secs(5), async {
            while bytes.len() < expected.len() {
                match view.next_event().await.unwrap().unwrap() {
                    RunEvent::Output { chunk, .. } => {
                        assert_eq!(chunk.start_byte, cursor);
                        cursor = chunk.end_byte;
                        bytes.extend(chunk.data);
                    }
                    RunEvent::ServiceChanged { .. } => {}
                    event => panic!(
                        "original bytes precede every terminal or pressure marker: {event:?}"
                    ),
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(bytes, expected);
        assert_eq!(cursor, expected.len() as u64);
    }
    view_a.detach().await.unwrap();
    drop(view_b);
    assert_eq!(first.info().pid, runs[0].pid);
    assert_eq!(second.info().pid, runs[1].pid);
    first.stop().await.unwrap();
    wait_for_exit(&server.client, runs[0].id).await;
    assert_eq!(first.info().durable_output_bytes, Some(3));
    drop(first);
    drop(second);
    server.abort_and_wait().await;
    drop(persistence);
    let (_reopened, recovered) =
        Persistence::open_with_resources(state_dir, resources, None).unwrap();
    for (id, head, tail) in [
        (runs[0].id, 3, b"3".as_slice()),
        (runs[1].id, 2, b"Z".as_slice()),
    ] {
        let run = recovered.iter().find(|run| run.info.id == id).unwrap();
        assert_eq!(run.info.durable_output_bytes, Some(head));
        assert!(!run.info.state.is_running());
        assert_eq!(replay_bytes(&run.replay.chunks), tail);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn daemon_shutdown_fences_and_drains_a_cancelled_creation_owner() {
    let (server, hook, mut reached) = creation_hooked_server();
    let manager = Arc::clone(&server.manager);
    let marker = server.directory.path().join("shutdown-creation-starts.log");
    let (operation_key, same_stripe_key) = colliding_operation_keys(&manager);
    let spec = marker_spec(&marker, true);
    let request_manager = Arc::clone(&manager);
    let request_key = operation_key.clone();
    let request_spec = spec.clone();
    let requester = tokio::spawn(async move {
        request_manager
            .create(request_key, CreationRequest::Start { spec: request_spec })
            .await
    });
    tokio::time::timeout(Duration::from_secs(5), reached.recv())
        .await
        .expect("creation reaches the post-publication owner barrier")
        .expect("creation barrier remains connected");
    let original = manager
        .list_all()
        .into_iter()
        .next()
        .expect("the active creation published one Run");
    let same_stripe_marker = server.directory.path().join("shutdown-stripe-waiter.log");
    let mut same_stripe_waiter = Box::pin(manager.create(
        same_stripe_key,
        CreationRequest::Start {
            spec: marker_spec(&same_stripe_marker, false),
        },
    ));
    assert!(
        tokio::time::timeout(Duration::from_millis(20), same_stripe_waiter.as_mut())
            .await
            .is_err(),
        "same-stripe unbound request waits behind the active owner"
    );

    requester.abort();
    assert!(
        requester
            .await
            .expect_err("the requester loses its response")
            .is_cancelled()
    );

    let shutdown_manager = Arc::clone(&manager);
    let shutdown = tokio::task::spawn_blocking(move || {
        shutdown_manager.shutdown_owned_controls(Duration::from_secs(5))
    });
    tokio::time::timeout(Duration::from_secs(1), async {
        while !manager.creation_flights.is_fenced() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("shutdown fences creation before waiting for its active owner");

    assert!(
        !shutdown.is_finished(),
        "shutdown returned while the cancelled request's creation owner was active"
    );

    hook.release();

    let same_stripe_error = same_stripe_waiter
        .await
        .expect_err("shutdown rejects the pre-fence unbound stripe waiter");
    assert_eq!(same_stripe_error.code, ErrorCode::BackendUnavailable);
    assert_eq!(manager.list_all().len(), 1, "stripe waiter spawned no Run");
    shutdown
        .await
        .expect("shutdown owner task remains live")
        .expect("creation and tmux owners drain within the shared deadline");
    let retried = manager
        .create(operation_key, CreationRequest::Start { spec })
        .await
        .expect("the retained mapping remains resolvable after the fence");
    assert_eq!((retried.id, retried.pid), (original.id, original.pid));
    assert_eq!(
        wait_for_marker_pids(&marker, 1).await,
        vec![original.pid.expect("native Run has one PID")]
    );
    manager
        .get(original.id)
        .expect("resolve shutdown fixture Run")
        .stop()
        .await
        .expect("stop shutdown fixture Run");
    wait_for_run_terminal_async(&manager.get(original.id).unwrap()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn memory_only_output_does_not_take_durable_transition_locks() {
    let run = Run::spawn(
        long_running_spec(),
        None,
        PersistenceMode::MemoryOnly,
        InputDrainGate::default(),
    )
    .expect("spawn memory-only output fixture");
    let transition = mutex_lock(&run.persistence_transition);
    let state = mutex_lock(&run.state);
    let persistence = mutex_lock(&run.persistence);
    let output_run = Arc::clone(&run);
    let (completed_tx, completed_rx) = std::sync::mpsc::sync_channel(0);
    let output = std::thread::spawn(move || {
        output_run.record_output(b"memory-only-fast-path".to_vec());
        completed_tx
            .send(())
            .expect("report memory-only output completion");
    });

    completed_rx
        .recv_timeout(Duration::from_secs(1))
        .expect("memory-only output bypasses durable transition locks");
    drop(persistence);
    drop(state);
    drop(transition);
    output.join().expect("memory-only output worker joins");
    assert_eq!(
        replay_bytes(&mutex_lock(&run.output).replay(0).chunks),
        b"memory-only-fast-path"
    );

    run.stop().await.expect("stop memory-only output fixture");
    wait_for_run_terminal(&run);
    wait_for_direct_run_workers(&run);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn memory_capacity_rejects_before_spawn_then_replaces_one_quiescent_terminal_run() {
    let (manager, creation_hook) = capacity_test_manager(1);
    let temp = tempfile::tempdir().expect("create memory capacity fixture");
    let first_marker = temp.path().join("first.log");
    let rejected_marker = temp.path().join("rejected.log");
    let replacement_marker = temp.path().join("replacement.log");
    let first_key = CreateOperationKey::new("memory-capacity-first").unwrap();
    let first_spec = marker_spec(&first_marker, true);
    let first = manager
        .create(
            first_key.clone(),
            CreationRequest::Start {
                spec: first_spec.clone(),
            },
        )
        .await
        .expect("fill the one-record Registry");
    assert_eq!(wait_for_marker_pids(&first_marker, 1).await.len(), 1);

    let mut invalid_spec = marker_spec(&rejected_marker, false);
    invalid_spec.program.clear();
    let invalid_start = manager
        .create(
            CreateOperationKey::new("memory-capacity-invalid-start").unwrap(),
            CreationRequest::Start {
                spec: invalid_spec.clone(),
            },
        )
        .await
        .expect_err("invalid Start is rejected before Registry capacity admission");
    assert_eq!(invalid_start.code, ErrorCode::InvalidRequest);
    let invalid_level_b = manager
        .create(
            CreateOperationKey::new("memory-capacity-invalid-level-b").unwrap(),
            CreationRequest::Fork {
                parent: first.id,
                plan: ForkPlan::LevelB { spec: invalid_spec },
            },
        )
        .await
        .expect_err("invalid Level B materialization precedes Registry capacity admission");
    assert_eq!(invalid_level_b.code, ErrorCode::InvalidRequest);
    assert!(read_marker_pids(&rejected_marker).is_empty());

    let rejected = manager
        .create(
            CreateOperationKey::new("memory-capacity-rejected").unwrap(),
            CreationRequest::Start {
                spec: marker_spec(&rejected_marker, false),
            },
        )
        .await
        .expect_err("a live retained Run cannot fund replacement");
    assert_eq!(rejected.code, ErrorCode::RunCapacity);
    assert!(read_marker_pids(&rejected_marker).is_empty());
    assert_valid_fork_rejected_before_spawn(&manager, &creation_hook, first.id, &first_marker)
        .await;
    assert_eq!(manager.list_all().len(), 1);

    stop_run_and_wait(&manager, first.id).await;
    wait_for_run_workers(&manager).await;

    let terminal_pin = manager
        .get(first.id)
        .expect("pin the terminal candidate across admission");
    let pinned_rejection = manager
        .create(
            CreateOperationKey::new("memory-capacity-pinned").unwrap(),
            CreationRequest::Start {
                spec: marker_spec(&rejected_marker, false),
            },
        )
        .await
        .expect_err("a pinned terminal Run cannot be collected");
    assert_eq!(pinned_rejection.code, ErrorCode::RunCapacity);
    assert!(read_marker_pids(&rejected_marker).is_empty());
    drop(terminal_pin);

    let replacement = manager
        .create(
            CreateOperationKey::new("memory-capacity-replacement").unwrap(),
            CreationRequest::Start {
                spec: marker_spec(&replacement_marker, false),
            },
        )
        .await
        .expect("replace the exact quiescent terminal Run");
    assert_ne!(replacement.id, first.id);
    assert_eq!(manager.list_all().len(), 1);
    assert_eq!(manager.list_all()[0].id, replacement.id);
    assert_eq!(
        manager.info(first.id).unwrap_err().code,
        ErrorCode::RunNotFound
    );
    assert_eq!(wait_for_marker_pids(&replacement_marker, 1).await.len(), 1);
    wait_for_run_terminal_async(&manager.get(replacement.id).unwrap()).await;
    wait_for_run_workers(&manager).await;

    let recreated = manager
        .create(first_key, CreationRequest::Start { spec: first_spec })
        .await
        .expect("the removed exact key may elect one new Run");
    assert_ne!(recreated.id, first.id);
    assert_eq!(manager.list_all().len(), 1);
    assert_eq!(wait_for_marker_pids(&first_marker, 2).await.len(), 2);
    stop_run_and_wait(&manager, recreated.id).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn registry_pressure_keeps_the_slot_until_detached_native_descriptors_close() {
    let manager = Arc::new(RunManager::with_instance_stats_and_resources(
        ctxmux_protocol::DaemonInstanceId::new(),
        crate::qualification_stats::QualificationStats::default(),
        crate::ResourceLimits {
            live_runs: Some(1),
            ..crate::ResourceLimits::default()
        },
    ));
    let server = InProcessServer::start(Arc::clone(&manager));
    let started = server.client.start(long_running_spec()).await.unwrap();
    let run = manager.pin(started.id).unwrap();
    let control = run.native_control().unwrap().clone();

    // Hold the PTY owners until a later Native turn confirms the entry and
    // retirement callback have both finished.
    server.client.stop_once(started.id).await.unwrap();
    assert!(control.entry_retired());
    assert!(manager.native_runs.handoff_ready(started.id).unwrap());
    assert!(control.master_raw_fd().is_some());
    drop(control);

    // Hold the exact interleaving after collection detaches handles and before
    // it drops them outside the Registry lock. Pressure may now race to fund
    // the next Start with a single available physical slot.
    let detached = run.detach_collection_resources().unwrap().unwrap();
    assert!(run.native_control().unwrap().master_raw_fd().is_none());
    let concurrent = manager
        .registry
        .reserve_memory_publication(RunId::new(), None, 256);
    assert!(
        concurrent.is_err_and(|error| error.code == ErrorCode::RunCapacity),
        "Registry pressure released the physical slot before its detached PTY closed"
    );

    drop(detached);
    let successor = manager
        .registry
        .reserve_memory_publication(RunId::new(), None, 256)
        .expect("closing the original PTY funds the successor in the same slot");
    drop(successor);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn removing_a_terminal_run_frees_a_slot_that_a_capacity_rejected_start_then_uses() {
    let (manager, _hook) = capacity_test_manager(1);
    let temp = tempfile::tempdir().expect("create removal capacity fixture");
    let first_marker = temp.path().join("first.log");
    let rejected_marker = temp.path().join("rejected.log");
    let replacement_marker = temp.path().join("replacement.log");
    let first_key = CreateOperationKey::new("removal-first").unwrap();
    let first = manager
        .create(
            first_key.clone(),
            CreationRequest::Start {
                spec: marker_spec(&first_marker, true),
            },
        )
        .await
        .expect("fill the one-record Registry");
    assert_eq!(wait_for_marker_pids(&first_marker, 1).await.len(), 1);

    // A live retained Run cannot be removed and cannot fund a replacement, so
    // the second Start is still refused before spawn.
    assert_eq!(
        manager.remove(first.id).await.unwrap_err().code,
        ErrorCode::InvalidRunState
    );
    let rejected = manager
        .create(
            CreateOperationKey::new("removal-rejected").unwrap(),
            CreationRequest::Start {
                spec: marker_spec(&rejected_marker, false),
            },
        )
        .await
        .expect_err("a live retained Run leaves no free slot");
    assert_eq!(rejected.code, ErrorCode::RunCapacity);
    assert!(read_marker_pids(&rejected_marker).is_empty());

    stop_run_and_wait(&manager, first.id).await;
    wait_for_run_workers(&manager).await;

    // Removal returns the slot to the budget: the retained count drops to zero,
    // which is a net release that admission-triggered replacement can never
    // produce (replacement is net-zero and only elects a candidate under
    // pressure). A subsequent Start now admits a brand-new Run, not a replacement
    // of the removed one.
    manager
        .remove(first.id)
        .await
        .expect("remove the quiescent terminal Run");
    assert!(manager.list_all().is_empty());
    assert_eq!(
        manager.info(first.id).unwrap_err().code,
        ErrorCode::RunNotFound
    );

    let replacement = manager
        .create(
            CreateOperationKey::new("removal-replacement").unwrap(),
            CreationRequest::Start {
                spec: marker_spec(&replacement_marker, false),
            },
        )
        .await
        .expect("the freed slot admits a fresh Start");
    assert_ne!(replacement.id, first.id);
    assert_eq!(manager.list_all().len(), 1);
    assert_eq!(wait_for_marker_pids(&replacement_marker, 1).await.len(), 1);
    wait_for_run_terminal_async(&manager.get(replacement.id).unwrap()).await;
    wait_for_run_workers(&manager).await;

    // The removed key is unbound and elects an ordinary new Run on reuse.
    manager
        .remove(replacement.id)
        .await
        .expect("free the slot again before reusing the first key");
    let reused = manager
        .create(
            first_key,
            CreationRequest::Start {
                spec: marker_spec(&first_marker, false),
            },
        )
        .await
        .expect("the removed exact key elects one ordinary new Run");
    assert_ne!(reused.id, first.id);
    assert_eq!(wait_for_marker_pids(&first_marker, 2).await.len(), 2);
    wait_for_run_terminal_async(&manager.get(reused.id).unwrap()).await;
    wait_for_run_workers(&manager).await;
    manager
        .remove(reused.id)
        .await
        .expect("remove the final terminal Run");
    assert!(manager.list_all().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn removing_an_absent_or_already_removed_run_is_idempotent_run_not_found() {
    let (manager, _hook) = capacity_test_manager(1);
    let never_created = RunId::new();
    assert_eq!(
        manager.remove(never_created).await.unwrap_err().code,
        ErrorCode::RunNotFound,
        "removing an unknown id is a clean idempotent RunNotFound"
    );

    let temp = tempfile::tempdir().expect("create idempotent removal fixture");
    let marker = temp.path().join("run.log");
    let run = manager
        .create(
            CreateOperationKey::new("idempotent-removal").unwrap(),
            CreationRequest::Start {
                spec: marker_spec(&marker, false),
            },
        )
        .await
        .expect("create the removal target");
    wait_for_run_terminal_async(&manager.get(run.id).unwrap()).await;
    wait_for_run_workers(&manager).await;

    manager
        .remove(run.id)
        .await
        .expect("first removal reclaims the terminal Run");
    assert_eq!(
        manager.remove(run.id).await.unwrap_err().code,
        ErrorCode::RunNotFound,
        "a second removal of the same id is idempotent, never a forced re-teardown"
    );
    assert!(manager.list_all().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn removing_an_attached_terminal_run_is_refused_without_forced_teardown() {
    let manager = Arc::new(RunManager {
        registry: RunRegistry::with_record_capacity(1),
        ..RunManager::default()
    });
    let temp = tempfile::tempdir().expect("create attached removal fixture");
    let marker = temp.path().join("attached-removal.log");
    let run = manager
        .create(
            CreateOperationKey::new("attached-removal").unwrap(),
            CreationRequest::Start {
                spec: marker_spec(&marker, false),
            },
        )
        .await
        .expect("start the attachment target");
    wait_for_run_terminal_async(&manager.get(run.id).unwrap()).await;
    wait_for_run_workers(&manager).await;

    // A live attachment guard holds an `Arc<Run>` and raises the attachment
    // count, so the terminal Run is no longer collectable. Removal must refuse
    // rather than force the guard off. (This is exactly what an in-flight public
    // Attach or any other lookup pin does; the guard is the deterministic form.)
    let pinned = manager.get(run.id).expect("pin the terminal Run");
    let (attachment_guard, subscription) = pinned.subscribe();

    let refused = manager
        .remove(run.id)
        .await
        .expect_err("an attached Run cannot be removed");
    assert_eq!(refused.code, ErrorCode::BackendUnavailable);
    assert_eq!(
        manager
            .info(run.id)
            .expect("attached Run stays retained")
            .id,
        run.id,
        "a refused removal leaves the Run fully intact"
    );

    drop(subscription);
    drop(attachment_guard);
    drop(pinned);
    wait_for_run_workers(&manager).await;
    manager
        .remove(run.id)
        .await
        .expect("the detached terminal Run is removable");
    assert!(manager.list_all().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn persistent_removal_deletes_the_exact_durable_unit_and_survives_restart() {
    let temp = tempfile::tempdir().expect("create persistent removal fixture");
    let state_dir = temp.path().join("state");
    let marker = temp.path().join("starts.log");
    let (persistence, recovered) =
        Persistence::open_with_test_limits(state_dir.clone(), 1, 64 * 1024 * 1024)
            .expect("open tiny persistence store");
    assert!(recovered.is_empty());
    let manager = Arc::new(RunManager {
        registry: RunRegistry::with_record_capacity(1),
        ..RunManager::persistent(persistence, recovered)
    });
    let removed_key = CreateOperationKey::new("persistent-removed").unwrap();
    let removed = manager
        .create(
            removed_key.clone(),
            CreationRequest::Start {
                spec: marker_spec(&marker, false),
            },
        )
        .await
        .expect("create the removal target");
    wait_for_run_terminal_async(&manager.get(removed.id).unwrap()).await;
    wait_for_run_workers(&manager).await;
    assert_persistent_run_key_present(&state_dir, removed.id, &removed_key);

    manager
        .remove(removed.id)
        .await
        .expect("remove the exact durable Run");
    assert!(manager.list_all().is_empty());
    assert_eq!(
        manager.info(removed.id).unwrap_err().code,
        ErrorCode::RunNotFound
    );
    assert_persistent_run_key_absent(&state_dir, removed.id, &removed_key);

    // The freed slot admits a fresh persistent Run that must itself survive
    // restart, proving the removal did not corrupt the store.
    let kept_key = CreateOperationKey::new("persistent-kept").unwrap();
    let kept = manager
        .create(
            kept_key.clone(),
            CreationRequest::Start {
                spec: short_lived_spec(),
            },
        )
        .await
        .expect("the freed slot admits a fresh persistent Start");
    assert_ne!(kept.id, removed.id);
    wait_for_run_terminal_async(&manager.get(kept.id).unwrap()).await;
    wait_for_run_workers(&manager).await;
    assert_persistent_run_key_present(&state_dir, kept.id, &kept_key);
    drop(manager);

    // Restart recovers only the kept Run: the removed row is durably gone, so a
    // restarted daemon holds one record, not two, and the removed key is free.
    let (persistence, recovered) =
        Persistence::open_with_test_limits(state_dir.clone(), 1, 64 * 1024 * 1024)
            .expect("reopen tiny persistence store");
    assert_eq!(recovered.len(), 1);
    assert_eq!(recovered[0].info.id, kept.id);
    assert_eq!(&recovered[0].operation_key, &kept_key);
    let restarted = Arc::new(RunManager::persistent(persistence, recovered));
    assert!(
        restarted.get(removed.id).is_err(),
        "the removed Run does not return after restart"
    );
    assert_eq!(
        restarted
            .list_all()
            .iter()
            .map(|run| run.id)
            .collect::<Vec<_>>(),
        vec![kept.id]
    );
    assert_persistent_run_key_absent(&state_dir, removed.id, &removed_key);
    assert_persistent_run_key_present(&state_dir, kept.id, &kept_key);
    drop(restarted);
}

async fn assert_valid_fork_rejected_before_spawn(
    manager: &Arc<RunManager>,
    creation_hook: &CreationTestHook,
    parent: RunId,
    parent_marker: &std::path::Path,
) {
    let error = manager
        .create(
            CreateOperationKey::new("memory-capacity-rejected-fork").unwrap(),
            CreationRequest::Fork {
                parent,
                plan: ForkPlan::LevelA,
            },
        )
        .await
        .expect_err("a valid Fork reserves capacity before launching its child");
    assert_eq!(error.code, ErrorCode::RunCapacity);
    assert_eq!(
        creation_hook.physical_spawn_count(),
        1,
        "capacity rejection cannot launch a hidden fork child"
    );
    assert_eq!(read_marker_pids(parent_marker).len(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn projected_memory_record_blocks_a_second_physical_start_before_publication() {
    let (hook, mut reached) = creation_hook(CreationHookPoint::AfterSpawn, true);
    let manager = Arc::new(RunManager {
        registry: RunRegistry::with_record_capacity(1),
        creation_hook: Some(Arc::clone(&hook)),
        ..RunManager::default()
    });
    let temp = tempfile::tempdir().expect("create projected capacity fixture");
    let first_marker = temp.path().join("first.log");
    let rejected_marker = temp.path().join("rejected.log");
    let first_key = CreateOperationKey::new("projected-first").unwrap();
    let rejected_key = operation_key_on_other_stripe(&manager, &first_key, "projected-second");
    let first_manager = Arc::clone(&manager);
    let first = tokio::spawn(async move {
        first_manager
            .create(
                first_key,
                CreationRequest::Start {
                    spec: marker_spec(&first_marker, true),
                },
            )
            .await
    });
    tokio::time::timeout(Duration::from_secs(5), reached.recv())
        .await
        .expect("first creation reaches post-spawn barrier")
        .expect("first creation barrier remains connected");
    assert!(manager.list_all().is_empty());

    let rejected = manager
        .create(
            rejected_key,
            CreationRequest::Start {
                spec: marker_spec(&rejected_marker, false),
            },
        )
        .await
        .expect_err("the first projected record consumes the only capacity");
    assert_eq!(rejected.code, ErrorCode::RunCapacity);
    assert!(read_marker_pids(&rejected_marker).is_empty());

    hook.release();
    let first = first
        .await
        .expect("first creation owner task remains live")
        .expect("first projected Run publishes");
    assert_eq!(manager.list_all().len(), 1);
    manager
        .get(first.id)
        .unwrap()
        .stop()
        .await
        .expect("stop projected capacity fixture");
    wait_for_run_terminal_async(&manager.get(first.id).unwrap()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn public_client_observes_collecting_and_removed_matrix_and_reuses_exact_key() {
    let (hook, mut reached) = creation_hook(CreationHookPoint::AfterSpawn, false);
    let manager = Arc::new(RunManager {
        registry: RunRegistry::with_record_capacity(1),
        creation_hook: Some(Arc::clone(&hook)),
        ..RunManager::default()
    });
    let server = InProcessServer::start(Arc::clone(&manager));
    let temp = tempfile::tempdir().expect("create collection fence fixture");
    let first_marker = temp.path().join("first.log");
    let replacement_marker = temp.path().join("replacement.log");
    let rejected_marker = temp.path().join("rejected.log");
    let (first_key, replacement_key) = distinct_operation_keys(&manager);
    let fork_key = operation_key_on_other_stripe(&manager, &replacement_key, "collecting-fork");
    let rejected_key =
        operation_key_on_other_stripe(&manager, &replacement_key, "collecting-start");
    let first_spec = marker_spec(&first_marker, false);
    let first = server
        .client
        .start_with_operation_key(first_spec.clone(), first_key.clone())
        .await
        .expect("publish collection candidate");
    wait_for_exit(&server.client, first.id).await;
    wait_for_run_workers(&manager).await;

    hook.arm();
    let replacement_client = server.client.clone();
    let replacement_spec = marker_spec(&replacement_marker, false);
    let replacement_request = replacement_spec.clone();
    let replacement = tokio::spawn(async move {
        replacement_client
            .start_with_operation_key(replacement_request, replacement_key)
            .await
    });
    tokio::time::timeout(Duration::from_secs(5), reached.recv())
        .await
        .expect("replacement reaches post-spawn barrier")
        .expect("replacement barrier remains connected");

    assert_collecting_public_matrix(
        &server,
        first.id,
        &first_spec,
        &first_key,
        fork_key,
        &rejected_marker,
        rejected_key,
    )
    .await;

    hook.release();
    let replacement = replacement
        .await
        .expect("replacement owner task remains live")
        .expect("replacement publishes");
    let retained = server.client.list().await.unwrap();
    assert_eq!(retained.len(), 1);
    assert_eq!(retained[0].id, replacement.id);
    assert_removed_public_matrix(&server, first.id).await;
    assert_eq!(wait_for_marker_pids(&replacement_marker, 1).await.len(), 1);
    wait_for_exit(&server.client, replacement.id).await;
    wait_for_run_workers(&manager).await;

    let recreated = server
        .client
        .start_with_operation_key(first_spec, first_key)
        .await
        .expect("removed exact key may elect one new physical Run");
    assert_ne!(recreated.id, first.id);
    let retained = server.client.list().await.unwrap();
    assert_eq!(retained.len(), 1);
    assert_eq!(retained[0].id, recreated.id);
    assert_eq!(wait_for_marker_pids(&first_marker, 2).await.len(), 2);
    wait_for_exit(&server.client, recreated.id).await;
    wait_for_run_workers(&manager).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multiple_terminal_candidates_replace_earliest_run_and_its_exact_key() {
    let manager = Arc::new(RunManager {
        registry: RunRegistry::with_record_capacity(2),
        ..RunManager::default()
    });
    let temp = tempfile::tempdir().expect("create ordered collection fixture");
    let first_spec = marker_spec(&temp.path().join("first.log"), false);
    let second_spec = marker_spec(&temp.path().join("second.log"), false);
    let replacement_spec = marker_spec(&temp.path().join("replacement.log"), false);
    let first_key = CreateOperationKey::new("ordered-candidate-first").unwrap();
    let second_key = CreateOperationKey::new("ordered-candidate-second").unwrap();

    let first = manager
        .create(
            first_key.clone(),
            CreationRequest::Start {
                spec: first_spec.clone(),
            },
        )
        .await
        .expect("publish first terminal candidate");
    wait_for_run_terminal_async(&manager.get(first.id).unwrap()).await;
    wait_for_run_workers(&manager).await;
    let second = manager
        .create(
            second_key.clone(),
            CreationRequest::Start {
                spec: second_spec.clone(),
            },
        )
        .await
        .expect("publish second terminal candidate");
    wait_for_run_terminal_async(&manager.get(second.id).unwrap()).await;
    wait_for_run_workers(&manager).await;

    let replacement = manager
        .create(
            CreateOperationKey::new("ordered-candidate-replacement").unwrap(),
            CreationRequest::Start {
                spec: replacement_spec,
            },
        )
        .await
        .expect("replace the earliest terminal candidate");

    assert_eq!(
        manager.info(first.id).unwrap_err().code,
        ErrorCode::RunNotFound
    );
    assert_eq!(manager.info(second.id).unwrap().id, second.id);
    assert!(
        manager
            .registry
            .resolve_creation_info(&first_key, &CreationRequest::Start { spec: first_spec },)
            .expect("resolve removed exact key")
            .is_none()
    );
    assert_eq!(
        manager
            .registry
            .resolve_creation_info(&second_key, &CreationRequest::Start { spec: second_spec },)
            .expect("resolve later candidate exact key")
            .expect("later candidate key remains bound")
            .id,
        second.id
    );
    assert_eq!(
        manager
            .list_all()
            .into_iter()
            .map(|run| run.id)
            .collect::<HashSet<_>>(),
        HashSet::from([second.id, replacement.id])
    );
    wait_for_run_terminal_async(&manager.get(replacement.id).unwrap()).await;
    wait_for_run_workers(&manager).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_reservations_stay_bounded_under_reverse_publication() {
    let (hook, mut reached) = creation_hook(CreationHookPoint::AfterSpawn, false);
    let manager = Arc::new(RunManager {
        registry: RunRegistry::with_record_capacity(2),
        creation_hook: Some(Arc::clone(&hook)),
        ..RunManager::default()
    });
    let temp = tempfile::tempdir().expect("create projected-capacity fixture");
    let initial_marker = temp.path().join("initial.log");
    let delayed_marker = temp.path().join("delayed.log");
    let replacement_marker = temp.path().join("replacement.log");
    let rejected_marker = temp.path().join("rejected.log");
    let initial = manager
        .create(
            CreateOperationKey::new("projected-capacity-initial").unwrap(),
            CreationRequest::Start {
                spec: marker_spec(&initial_marker, false),
            },
        )
        .await
        .expect("publish the initial terminal candidate");
    wait_for_run_terminal_async(&manager.get(initial.id).unwrap()).await;
    wait_for_run_workers(&manager).await;

    let delayed_key = CreateOperationKey::new("projected-capacity-delayed").unwrap();
    let replacement_key =
        operation_key_on_other_stripe(&manager, &delayed_key, "projected-capacity-replacement");
    let rejected_key =
        operation_key_on_other_stripe(&manager, &delayed_key, "projected-capacity-rejected");
    hook.arm();
    let delayed_manager = Arc::clone(&manager);
    let delayed = tokio::spawn(async move {
        delayed_manager
            .create(
                delayed_key,
                CreationRequest::Start {
                    spec: marker_spec(&delayed_marker, true),
                },
            )
            .await
    });
    tokio::time::timeout(Duration::from_secs(5), reached.recv())
        .await
        .expect("delayed publication reaches its post-spawn barrier")
        .expect("delayed publication barrier remains connected");

    let replacement = manager
        .create(
            replacement_key,
            CreationRequest::Start {
                spec: marker_spec(&replacement_marker, true),
            },
        )
        .await
        .expect("a self-funded reservation may publish before an older ticket");
    assert_eq!(manager.list_all().len(), 1);
    assert_eq!(manager.list_all()[0].id, replacement.id);
    assert_eq!(
        manager.info(initial.id).unwrap_err().code,
        ErrorCode::RunNotFound
    );

    let rejected = manager
        .create(
            rejected_key,
            CreationRequest::Start {
                spec: marker_spec(&rejected_marker, false),
            },
        )
        .await
        .expect_err("another ticket cannot borrow the delayed ticket's projection");
    assert_eq!(rejected.code, ErrorCode::RunCapacity);
    assert!(read_marker_pids(&rejected_marker).is_empty());

    hook.release();
    let delayed = delayed
        .await
        .expect("delayed creation task remains live")
        .expect("the older reservation publishes after its self-funded successor");
    let retained: HashSet<_> = manager.list_all().into_iter().map(|run| run.id).collect();
    assert_eq!(retained, HashSet::from([delayed.id, replacement.id]));

    for id in [delayed.id, replacement.id] {
        manager
            .get(id)
            .expect("pin retained live Run")
            .stop()
            .await
            .expect("stop retained projected-capacity fixture");
        wait_for_run_terminal_async(&manager.get(id).unwrap()).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failed_replacement_restores_candidate_and_tmux_admission_checks_capacity_first() {
    let (manager, creation_hook) = capacity_test_manager(1);
    let first_key = CreateOperationKey::new("restored-candidate").unwrap();
    let first_spec = short_lived_spec();
    let first = manager
        .create(
            first_key.clone(),
            CreationRequest::Start {
                spec: first_spec.clone(),
            },
        )
        .await
        .expect("publish candidate restored after abort");
    wait_for_run_terminal_async(&manager.get(first.id).unwrap()).await;
    wait_for_run_workers(&manager).await;

    let failed = manager
        .create(
            CreateOperationKey::new("failed-replacement").unwrap(),
            CreationRequest::Start {
                spec: RunSpec {
                    program: "/ctxmux/definitely/missing".to_owned(),
                    ..short_lived_spec()
                },
            },
        )
        .await
        .expect_err("spawn failure aborts the publication reservation");
    assert_eq!(failed.code, ErrorCode::SpawnFailed);
    assert_eq!(manager.info(first.id).unwrap().id, first.id);
    assert_eq!(
        manager
            .create(first_key, CreationRequest::Start { spec: first_spec })
            .await
            .expect("candidate key remains bound after abort")
            .id,
        first.id
    );

    let live = manager
        .create(
            CreateOperationKey::new("live-after-restored-candidate").unwrap(),
            CreationRequest::Start {
                spec: long_running_spec(),
            },
        )
        .await
        .expect("replace the restored terminal candidate with a live Run");
    let server = InProcessServer::start(Arc::clone(&manager));
    let tmux_error = server
        .client
        .import_tmux("/ctxmux/definitely/missing.sock", "%0")
        .await
        .expect_err("public tmux import reserves capacity before discovery or Control startup");
    assert_protocol_code(tmux_error, ErrorCode::RunCapacity);
    assert_eq!(
        creation_hook.tmux_import_start_count(),
        0,
        "capacity rejection cannot enter tmux discovery or Control startup"
    );
    assert_eq!(
        manager.list_all().len(),
        1,
        "rejected import publishes no Run"
    );
    manager
        .get(live.id)
        .unwrap()
        .stop()
        .await
        .expect("stop live capacity fixture");
    wait_for_run_terminal_async(&manager.get(live.id).unwrap()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fresh_level_a_fork_materializes_then_releases_its_parent_before_reservation() {
    let manager = Arc::new(RunManager {
        registry: RunRegistry::with_record_capacity(1),
        ..RunManager::default()
    });
    let parent = manager
        .create(
            CreateOperationKey::new("collectible-fork-parent").unwrap(),
            CreationRequest::Start {
                spec: short_lived_spec(),
            },
        )
        .await
        .expect("publish fork parent");
    wait_for_run_terminal_async(&manager.get(parent.id).unwrap()).await;
    wait_for_run_workers(&manager).await;

    let child_key = CreateOperationKey::new("child-replacing-parent").unwrap();
    let child_request = CreationRequest::Fork {
        parent: parent.id,
        plan: ForkPlan::LevelA,
    };
    let child = manager
        .create(child_key.clone(), child_request.clone())
        .await
        .expect("fork materialization does not pin its parent through admission");
    assert_eq!(
        child.lineage,
        Some(RunLineage {
            parent: parent.id,
            fidelity: ForkFidelity::LevelA,
        })
    );
    assert_eq!(
        manager.info(parent.id).unwrap_err().code,
        ErrorCode::RunNotFound
    );
    assert_eq!(manager.list_all().len(), 1);
    assert_eq!(manager.list_all()[0].id, child.id);
    assert_eq!(
        manager
            .create(child_key, child_request)
            .await
            .expect("matching child retry resolves before collected-parent lookup")
            .id,
        child.id
    );
    assert_eq!(
        manager
            .create(
                CreateOperationKey::new("fresh-child-after-parent-removal").unwrap(),
                CreationRequest::Fork {
                    parent: parent.id,
                    plan: ForkPlan::LevelA,
                },
            )
            .await
            .expect_err("a fresh Fork cannot resolve a collected parent")
            .code,
        ErrorCode::RunNotFound
    );
    wait_for_run_terminal_async(&manager.get(child.id).unwrap()).await;
}

fn colliding_operation_keys(manager: &RunManager) -> (CreateOperationKey, CreateOperationKey) {
    // 65 distinct keys guarantee a pair across the production owner's 64 stripes.
    let keys = (0..65)
        .map(|index| CreateOperationKey::new(format!("shutdown-stripe-{index}")).unwrap())
        .collect::<Vec<_>>();
    for (index, left) in keys.iter().enumerate() {
        if let Some(right) = keys[index + 1..]
            .iter()
            .find(|right| manager.registry.shares_creation_stripe(left, right))
        {
            return (left.clone(), right.clone());
        }
    }
    unreachable!("pigeonhole principle guarantees a collision pair")
}

fn distinct_operation_keys(manager: &RunManager) -> (CreateOperationKey, CreateOperationKey) {
    let first = CreateOperationKey::new("collection-fence-first").unwrap();
    for index in 0..64 {
        let candidate =
            CreateOperationKey::new(format!("collection-fence-replacement-{index}")).unwrap();
        if !manager.registry.shares_creation_stripe(&first, &candidate) {
            return (first, candidate);
        }
    }
    unreachable!("64 random-hash stripes include a distinct candidate")
}

fn operation_key_on_other_stripe(
    manager: &RunManager,
    reference: &CreateOperationKey,
    prefix: &str,
) -> CreateOperationKey {
    for index in 0..64 {
        let candidate = CreateOperationKey::new(format!("{prefix}-{index}")).unwrap();
        if !manager
            .registry
            .shares_creation_stripe(reference, &candidate)
        {
            return candidate;
        }
    }
    unreachable!("64 random-hash stripes include a key on another stripe")
}

#[test]
fn durable_terminal_handoff_finalizes_when_binding_precedes_publication() {
    let temp = tempfile::tempdir().expect("create binding-first state directory");
    let state_dir = temp.path().join("state");
    let (persistence, recovered) =
        Persistence::open(&state_dir).expect("open binding-first persistence");
    assert!(recovered.is_empty());
    let (reached_tx, reached_rx) = std::sync::mpsc::sync_channel(0);
    let (release_tx, release_rx) = std::sync::mpsc::sync_channel(0);
    let run = Run::spawn_with_wait_hook(
        short_lived_spec(),
        PersistenceMode::PersistentCapable,
        move || {
            reached_tx
                .send(())
                .expect("report terminal publication barrier");
            release_rx.recv().expect("release terminal publication");
        },
    )
    .expect("spawn binding-first Run");
    reached_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("waiter reaches binding-first barrier");

    let committed = persistence
        .insert_start(
            &CreateOperationKey::new("binding-before-terminal").unwrap(),
            &run.persistence_start_info(),
        )
        .expect("commit binding-first start");
    run.install_committed_persistence(committed.durable.clone());
    run.activate_persistence_after_publication();
    assert!(run.info().state.is_running());
    release_tx.send(()).expect("release binding-first waiter");
    wait_for_run_terminal(&run);
    assert_eq!(run.info().state, clean_exit());
    let sentinel = insert_persistence_sentinel(&persistence, &run, "binding-first-sentinel");
    let run_id = run.id;
    wait_for_direct_run_workers(&run);

    drop(committed);
    drop(run);
    persistence.assert_exclusive_owner();
    drop(persistence);
    let (reopened, recovered) = Persistence::open(state_dir).expect("reopen binding-first state");
    assert_eq!(recovered.len(), 2);
    assert_recovered_exit(&recovered, run_id);
    assert_recovered_exit(&recovered, sentinel);
    drop(reopened);
}

#[test]
fn durable_terminal_handoff_keeps_an_already_drained_result_until_activation() {
    // Isolate the persistence owner. A real child with no output stream
    // supplies a completed wait, independently of platform PTY EOF semantics.
    let spec = short_lived_spec();
    let mut child = Command::new(&spec.program)
        .args(&spec.args)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let id = RunId::new();
    let owner = NativeRuntimeOwner::default();
    let control = NativeControlOwner::new_for_wait_test(id, owner.owner_wake());
    let state = crate::exit_state(&child.wait().unwrap().into());
    assert_eq!(state, clean_exit());
    control.mark_reaped();
    control.mark_closed();
    let run = Run::new_native(
        crate::NativeSpawnConfig {
            clipboard_key: None,
            id,
            spec,
            lineage: None,
            persistence_mode: PersistenceMode::PersistentCapable,
            input_drains: InputDrainGate::default(),
            native_runs: owner,
            terminal_publications: TerminalPublicationOwner::default(),
            wait_failure: NativeWaitFailure::default(),
            qualification_stats: crate::QualificationStats::default(),
            retention_budget: crate::RetentionBudget::production(),
        },
        id,
        Some(child.id()),
        control,
    );
    run.publish_terminal(state.clone());
    wait_for_pending_persistence_terminal(&run);
    finish_terminal_before_binding(run, &state, b"");
}

#[test]
fn durable_terminal_handoff_finalizes_when_publication_precedes_binding() {
    let (reached_tx, reached_rx) = std::sync::mpsc::sync_channel(0);
    let (release_tx, release_rx) = std::sync::mpsc::sync_channel(0);
    let run = Run::spawn_with_wait_hook(
        short_lived_spec(),
        PersistenceMode::PersistentCapable,
        move || {
            reached_tx.send(()).expect("report terminal-first barrier");
            release_rx
                .recv()
                .expect("release terminal-first publication");
        },
    )
    .expect("spawn terminal-first Run");
    reached_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("waiter reaches terminal-first barrier");
    assert!(run.child_reaped());
    let deferred = run
        .native_runs
        .as_ref()
        .unwrap()
        .observe_unbound_drain(run.id);
    release_tx.send(()).expect("release terminal-first waiter");

    // Linux can prove a silent close before binding. Darwin reports the
    // same readiness for EOF and a readable tail, so the native owner
    // must keep the original exit and reader until journal admission.
    if cfg!(target_os = "linux") {
        wait_for_pending_persistence_terminal(&run);
    } else {
        assert_eq!(
            deferred.recv_timeout(Duration::from_secs(5)).unwrap(),
            clean_exit()
        );
        assert!(!run.persistence_terminal_is_pending());
    }
    finish_terminal_before_binding(run, &clean_exit(), b"");
}

#[test]
fn durable_terminal_handoff_preserves_every_byte_written_before_binding() {
    // A Darwin slave can block in close until its output is read. Prove
    // the complete write independently of reap, then activate the original
    // reader. Requiring the waiter first would depend on a forbidden read.
    let directory = tempfile::tempdir().unwrap();
    let written = directory.path().join("written");
    let run = Run::spawn(
        RunSpec {
            args: vec![
                "-c".into(),
                r#"printf 'original-tail\000\377' && printf done > "$1"; exit 37"#.into(),
                "original-tail".into(),
                written.to_string_lossy().into_owned(),
            ],
            ..short_lived_spec()
        },
        None,
        PersistenceMode::PersistentCapable,
        InputDrainGate::default(),
    )
    .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while !matches!(
        run.info().native_service.unwrap().output,
        ctxmux_protocol::NativeOutputStatus::Backpressured {}
    ) || !std::fs::read(&written).is_ok_and(|bytes| bytes == b"done")
    {
        assert!(
            Instant::now() < deadline,
            "unbound reader must defer the original tail"
        );
        std::thread::yield_now();
    }
    assert!(!run.persistence_terminal_is_pending());
    finish_terminal_before_binding(
        run,
        &RunState::Exited {
            code: 37,
            signal: None,
        },
        b"original-tail\x00\xff",
    );
}

fn finish_terminal_before_binding(run: Arc<Run>, state: &RunState, tail: &[u8]) {
    let temp = tempfile::tempdir().expect("create terminal-first state directory");
    let state_dir = temp.path().join("state");
    let (persistence, recovered) =
        Persistence::open(&state_dir).expect("open terminal-first persistence");
    assert!(recovered.is_empty());
    let original_pid = run.pid.unwrap();
    assert!(run.info().state.is_running());
    assert_eq!(run.info().latest_output_bytes, 0);
    let handed_to_persistence = run.persistence_terminal_is_pending();
    let key = CreateOperationKey::new("terminal-before-binding").unwrap();
    let committed = persistence
        .insert_start(&key, &run.persistence_start_info())
        .expect("commit a creation-time Running row after fast exit");
    run.install_committed_persistence(committed.durable.clone());
    assert!(run.info().state.is_running());
    assert_eq!(run.persistence_terminal_is_pending(), handed_to_persistence);
    assert_eq!(run.info().latest_output_bytes, 0);
    run.activate_persistence_after_publication();
    wait_for_run_terminal(&run);
    assert!(run.child_reaped());
    assert_eq!(&run.info().state, state);
    assert_eq!(run.info().durable_output_bytes, Some(tail.len() as u64));
    let replay = run.lock_owner(&run.output).replay(0);
    assert!(!replay.truncated);
    assert_eq!(replay_bytes(&replay.chunks), tail);
    let sentinel = insert_persistence_sentinel(&persistence, &run, "terminal-first-sentinel");
    let run_id = run.id;
    wait_for_direct_run_workers(&run);

    drop(committed);
    drop(run);
    persistence.assert_exclusive_owner();
    drop(persistence);
    let (reopened, recovered) = Persistence::open(state_dir).expect("reopen terminal-first state");
    assert_eq!(recovered.len(), 2);
    let saved = recovered.iter().find(|row| row.info.id == run_id).unwrap();
    assert_eq!(saved.operation_key, key);
    assert_eq!(saved.info.pid, Some(original_pid));
    assert_eq!(&saved.info.state, state);
    assert_eq!(saved.info.durable_output_bytes, Some(tail.len() as u64));
    assert_eq!(saved.source_gap_after_byte, None);
    assert!(!saved.replay.truncated);
    assert_eq!(replay_bytes(&saved.replay.chunks), tail);
    assert_recovered_exit(&recovered, sentinel);
    drop(reopened);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn list_includes_a_cold_orphan_after_startup_normalization() {
    let temp = tempfile::tempdir().unwrap();
    let state_dir = temp.path().join("state");
    let id = RunId::new();
    {
        // Leave only a committed running row. Cold startup must convert it to
        // interrupted before deciding whether the resident directory suffices.
        let (persistence, _) = Persistence::open(&state_dir).unwrap();
        let spec = short_lived_spec();
        let start = crate::MaterializedCreation {
            clipboard_key: None,
            request: CreationRequest::Start { spec: spec.clone() },
            spec,
            lineage: None,
        };
        let key = CreateOperationKey::new("cold-orphan").unwrap();
        let committed = persistence
            .insert_start(&key, &start.persistence_start_info(id))
            .unwrap();
        assert!(committed.post_commit_error.is_none());
    }
    let (persistence, recovered) =
        Persistence::open_with_run_owners(state_dir, ResourceLimits::DEFAULT, None, HashSet::new())
            .unwrap();
    assert!(recovered.is_empty(), "cold history has no resident owner");
    let server = InProcessServer::start(Arc::new(RunManager::persistent(persistence, recovered)));
    let page = server.client.list_page(None, Some(1)).await.unwrap();
    assert_eq!(page.runs.len(), 1);
    assert_eq!(page.runs[0].id, id);
    assert_eq!(
        page.runs[0].state,
        RunState::Interrupted {
            reason: InterruptionReason::DaemonRestart,
        }
    );
    assert_eq!(page.next_cursor, None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn list_pages_keep_a_parked_terminal_run_and_a_live_run() {
    let temp = tempfile::tempdir().unwrap();
    let (persistence, recovered) = Persistence::open(temp.path().join("state")).unwrap();
    let server = InProcessServer::start(Arc::new(RunManager::persistent(persistence, recovered)));
    let live = server.client.start(long_running_spec()).await.unwrap();
    let finished = server.client.start(short_lived_spec()).await.unwrap();
    wait_for_exit(&server.client, finished.id).await;
    tokio::time::timeout(Duration::from_secs(5), async {
        while server.manager.registry.info(finished.id).is_some() {
            server.manager.registry.park_terminal_runs();
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the terminal Run leaves the resident directory");

    let first = server.client.list_page(None, Some(1)).await.unwrap();
    assert_eq!(first.runs.len(), 1);
    assert_eq!(first.next_cursor, Some(first.runs[0].id));
    let last = server
        .client
        .list_page(first.next_cursor, Some(1))
        .await
        .unwrap();
    assert_eq!(last.runs.len(), 1);
    assert_eq!(last.next_cursor, None);
    let mut expected = [(live.id, RunState::Running), (finished.id, clean_exit())];
    expected.sort_unstable_by_key(|(id, _)| *id);
    for (run, (id, state)) in first.runs.iter().chain(&last.runs).zip(expected) {
        assert_eq!(run.id, id);
        assert_eq!(run.state, state);
    }
    server
        .client
        .stop(fresh_stop(&server.client, live.id).await)
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[allow(
    clippy::too_many_lines,
    reason = "one continuous paused-finalize fixture proves all unrelated production owner lanes"
)]
async fn durable_finalize_keeps_reads_responsive_and_late_output_memory_only() {
    let temp = tempfile::tempdir().expect("create finalize response fixture");
    let state_dir = temp.path().join("state");
    let (persistence, recovered) =
        Persistence::open(&state_dir).expect("open finalize response persistence");
    assert!(recovered.is_empty());
    let manager = Arc::new(RunManager::persistent(persistence.clone(), recovered));
    let server = InProcessServer::start(Arc::clone(&manager));
    let run = server
        .client
        .start(long_running_spec())
        .await
        .expect("start finalize response Run");
    let control_run = server
        .client
        .start(long_running_spec())
        .await
        .expect("start independent control Run before finalize");
    let signal_run = server
        .client
        .start(long_running_spec())
        .await
        .expect("start independent signal Run before finalize");
    let recorded = manager.get(run.id).expect("resolve finalize response Run");
    let (event_guard, mut events) = recorded.subscribe();
    let initial_head = recorded.info().latest_output_bytes;
    let (finalize_reached, finalize_release) = persistence.pause_next_finalize();

    let stop_operation = fresh_stop(&server.client, run.id).await;
    let stop = tokio::spawn({
        let client = server.client.clone();
        async move { client.stop(stop_operation).await }
    });
    finalize_reached
        .recv_timeout(Duration::from_secs(5))
        .expect("persistence actor reaches finalize barrier");

    tokio::time::timeout(
        Duration::from_secs(1),
        server.client.input(control_run.id, b"still-live".to_vec()),
    )
    .await
    .expect("another Run input is not blocked by finalize")
    .expect("another Run input reaches its PTY");
    tokio::time::timeout(
        Duration::from_secs(1),
        server
            .client
            .resize(control_run.id, TerminalSize { rows: 31, cols: 99 }),
    )
    .await
    .expect("another Run resize is not blocked by finalize")
    .expect("another Run resize reaches its PTY");
    tokio::time::timeout(
        Duration::from_secs(1),
        server.client.interrupt(signal_run.id),
    )
    .await
    .expect("another Run Signal is not blocked by finalize")
    .expect("another Run Signal reaches its owner");
    let control_stop = fresh_stop(&server.client, control_run.id).await;
    let control_stop = tokio::spawn({
        let client = server.client.clone();
        async move { client.stop(control_stop).await }
    });

    let registration_before = manager.native_runs.diagnostic_snapshot().registrations;
    let registration_id = RunId::new();
    let registration_control =
        NativeControlOwner::new_for_wait_test(registration_id, manager.native_runs.owner_wake());
    let registration_failure = NativeWaitFailure::default();
    let registration_run = Run::new_native_for_owner_test(
        registration_id,
        registration_control.clone(),
        manager.native_runs.clone(),
        registration_failure.clone(),
    );
    manager
        .native_runs
        .register_for_test(
            &registration_run,
            Box::new(WaitFailingChild(Arc::new(WaitFailureCounts::default()))),
            crate::native_session::NativeSession::from_child_pid(42)
                .unwrap()
                .with_leader_probe_for_test(Arc::new(|| Ok(false))),
            registration_control.clone(),
            registration_failure,
            || {},
        )
        .map_err(|error| error.into_parts().0)
        .expect("submit production registration during finalize");
    tokio::time::timeout(Duration::from_secs(1), async {
        while manager.native_runs.diagnostic_snapshot().registrations <= registration_before {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("native registration remains responsive during finalize");

    assert_finalize_reads_responsive(&server, run.id, initial_head).await;
    record_late_output_after_finalize(&recorded, &finalize_release).await;
    stop.await
        .expect("Stop waiter remains live while finalization is paused")
        .expect("Stop returns after terminal publication");
    control_stop
        .await
        .expect("independent Stop waiter remains live during the parked finalize")
        .expect("independent Stop returns after its terminal publication");

    let mut service_revision = 0;
    let terminal = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let envelope = events.receiver.recv().await.expect("read terminal event");
            match envelope
                .event()
                .expect("funded event without pressure")
                .into_owned()
            {
                RunEvent::ServiceChanged { service } => {
                    assert!(
                        service.revision > service_revision,
                        "service snapshots stay ordered"
                    );
                    assert_eq!(
                        service.owner,
                        ctxmux_protocol::NativeOwnerStatus::Serving {}
                    );
                    service_revision = service.revision;
                }
                event => break event,
            }
        }
    })
    .await
    .expect("terminal event arrives after finalize");
    assert!(matches!(terminal, RunEvent::Exited { .. }));
    let late = tokio::time::timeout(Duration::from_secs(5), events.receiver.recv())
        .await
        .expect("late output remains broadcast")
        .expect("read late output event")
        .event()
        .expect("funded late output without pressure")
        .into_owned();
    assert!(matches!(
        late,
        RunEvent::Output { chunk, .. } if chunk.data == b"late-after-terminal"
    ));
    let status = server
        .client
        .status(run.id)
        .await
        .expect("read terminal status");
    assert!(!status.state.is_running());
    assert_eq!(
        status.latest_output_bytes,
        initial_head + b"late-after-terminal".len() as u64
    );
    assert_eq!(status.durable_output_bytes, Some(initial_head));
    let (_, late_snapshot) = server
        .client
        .attach(run.id, initial_head)
        .await
        .expect("late memory output remains replayable");
    assert_eq!(
        replay_bytes(&late_snapshot.replay.chunks),
        b"late-after-terminal"
    );
    assert!(!persistence.is_failed());
    let sentinel = insert_persistence_sentinel(&persistence, &recorded, "late-output-sentinel");
    assert!(!persistence.is_failed());
    assert_ne!(sentinel, run.id);
    if server
        .client
        .status(signal_run.id)
        .await
        .is_ok_and(|status| status.state.is_running())
    {
        let stop_operation = fresh_stop(&server.client, signal_run.id).await;
        server
            .client
            .stop(stop_operation)
            .await
            .expect("stop signal responsiveness fixture");
    }
    drop(events);
    drop(event_guard);
    assert!(
        recorded.collection_ordinal().is_none(),
        "a released worker and a Run with uncommitted memory replay have distinct owners"
    );
    drop(recorded);
    drop(registration_run);
    drop(registration_control);
    wait_for_run_workers(&manager).await;
    server.abort_and_wait().await;
    // Cancellation is scheduled, not synchronous destruction. The listener
    // and short-lived public connection tasks must release their manager before
    // the persistence actor can relinquish the state lock.
    tokio::time::timeout(Duration::from_secs(5), async {
        while Arc::strong_count(&manager) != 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("fixture connections release their manager before cold reopening");
    drop(manager);
    drop(persistence);

    let (reopened, recovered) = Persistence::open(state_dir).expect("reopen late-output state");
    let durable = recovered
        .iter()
        .find(|candidate| candidate.info.id == run.id)
        .expect("original Run remains durable");
    assert!(!durable.info.state.is_running());
    assert_eq!(durable.info.latest_output_bytes, initial_head);
    assert_eq!(durable.info.durable_output_bytes, Some(initial_head));
    assert!(durable.replay.chunks.is_empty());
    assert_recovered_exit(&recovered, sentinel);
    drop(reopened);
}

/// `remove` waits out the terminal publication a reaped Run is owed.
///
/// The load-based siblings in `tests/native_lifecycle.rs` assert the same
/// property by making the persistence actor busy, which only reaches the window
/// when the host cooperates. This parks the actor exactly, so the wait is either
/// there or the test is red -- deleting `await_reaped_publication` from `remove`
/// makes this fail with `InvalidRunState` rather than time out.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn remove_waits_for_the_publication_a_reaped_run_is_owed() {
    let temp = tempfile::tempdir().expect("create parked-publication fixture");
    let (persistence, recovered) =
        Persistence::open(temp.path().join("state")).expect("open parked-publication persistence");
    let manager = Arc::new(RunManager::persistent(persistence.clone(), recovered));
    let server = InProcessServer::start(Arc::clone(&manager));
    let run = server
        .client
        .start(long_running_spec())
        .await
        .expect("start the Run whose publication is parked");
    let (finalize_reached, finalize_release) = persistence.pause_next_finalize();

    let stop_operation = fresh_stop(&server.client, run.id).await;
    let stop = tokio::spawn({
        let client = server.client.clone();
        async move { client.stop(stop_operation).await }
    });
    finalize_reached
        .recv_timeout(Duration::from_secs(5))
        .expect("persistence actor reaches the finalize barrier");

    let mut stop = stop;
    assert!(
        tokio::time::timeout(Duration::from_millis(200), &mut stop)
            .await
            .is_err(),
        "Stop waits for the parked publication instead of returning a false success"
    );

    drop(finalize_release);
    tokio::time::timeout(Duration::from_secs(5), stop)
        .await
        .expect("Stop completes once publication lands")
        .expect("Stop task remains live")
        .expect("Stop accepts the published Run");
    server
        .client
        .remove(run.id)
        .await
        .expect("remove sees terminal state immediately after Stop");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stalled_durable_publication_does_not_consume_cleanup_admission() {
    let temp = tempfile::tempdir().expect("create stalled-publication fixture");
    let (persistence, recovered) =
        Persistence::open(temp.path().join("state")).expect("open persistence");
    let manager = Arc::new(RunManager::persistent(persistence.clone(), recovered));
    let server = InProcessServer::start(Arc::clone(&manager));
    let mut runs = Vec::new();
    for _ in 0..16 {
        runs.push(
            server
                .client
                .start(long_running_spec())
                .await
                .expect("start Run"),
        );
    }
    let (reached, release) = persistence.pause_next_finalize();
    let stops = runs
        .iter()
        .map(|run| {
            let client = server.client.clone();
            let id = run.id;
            tokio::spawn(async move { client.stop_once(id).await })
        })
        .collect::<Vec<_>>();
    reached
        .recv_timeout(Duration::from_secs(5))
        .expect("first finalize is stalled");
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if runs
                .iter()
                .all(|run| manager.get(run.id).is_ok_and(|run| run.child_reaped()))
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("all stopped children are reaped while publication is stalled");
    for run in &runs {
        assert!(
            server
                .client
                .status(run.id)
                .await
                .unwrap()
                .state
                .is_running()
        );
    }
    drop(release);
    tokio::time::timeout(Duration::from_secs(5), async {
        for stop in stops {
            stop.await
                .expect("Stop waiter remains live while finalize is stalled")
                .expect("Stop returns after terminal publication");
        }
        for run in &runs {
            server
                .client
                .remove(run.id)
                .await
                .expect("remove finalized Run");
        }
    })
    .await
    .expect("all terminal publications converge after storage resumes");
    assert!(!persistence.is_failed());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn active_durable_finalize_cannot_extend_native_owner_shutdown() {
    let temp = tempfile::tempdir().expect("create finalize shutdown fixture");
    let (persistence, recovered) =
        Persistence::open(temp.path().join("state")).expect("open finalize shutdown persistence");
    let manager = Arc::new(RunManager::persistent(persistence.clone(), recovered));
    let server = InProcessServer::start(Arc::clone(&manager));
    let run = server
        .client
        .start(long_running_spec())
        .await
        .expect("start finalize shutdown Run");
    let (finalize_reached, finalize_release) = persistence.pause_next_finalize();
    let stop_operation = fresh_stop(&server.client, run.id).await;
    let stop = tokio::spawn({
        let client = server.client.clone();
        async move { client.stop(stop_operation).await }
    });
    finalize_reached
        .recv_timeout(Duration::from_secs(5))
        .expect("terminal finalizer reaches persistence barrier");

    let started = Instant::now();
    manager
        .native_runs
        .shutdown(Instant::now() + Duration::from_millis(250))
        .expect("owner shutdown detaches an active durable finalizer");
    assert!(
        started.elapsed() < Duration::from_millis(250),
        "active finalizer escaped the native owner shutdown deadline"
    );
    finalize_release
        .send(())
        .expect("release detached terminal finalizer");
    tokio::time::timeout(Duration::from_secs(5), stop)
        .await
        .expect("Stop completes after detached finalizer resumes")
        .expect("Stop waiter remains live")
        .expect("Stop returns terminal truth");
    let retained = server.client.status(run.id).await.unwrap();
    assert_eq!((retained.id, retained.pid), (run.id, run.pid));
    assert!(matches!(retained.state, RunState::Exited { .. }));
    drop(server);
}

async fn assert_finalize_reads_responsive(
    server: &InProcessServer,
    run_id: ctxmux_protocol::RunId,
    initial_head: u64,
) {
    let status = tokio::time::timeout(Duration::from_secs(1), server.client.status(run_id))
        .await
        .expect("status remains responsive during finalize")
        .expect("read status during finalize");
    assert!(status.state.is_running());
    let listed = tokio::time::timeout(Duration::from_secs(1), server.client.list())
        .await
        .expect("list remains responsive during finalize")
        .expect("list during finalize");
    assert!(
        listed
            .iter()
            .find(|candidate| candidate.id == run_id)
            .expect("finalizing Run remains listed")
            .state
            .is_running()
    );
    assert_eq!(listed.len(), 3);
    let mut cursor = None;
    for (index, expected) in listed.iter().enumerate() {
        let page = tokio::time::timeout(
            Duration::from_secs(1),
            server.client.list_page(cursor, Some(1)),
        )
        .await
        .expect("resident pagination remains responsive during finalize")
        .unwrap();
        assert_eq!(page.runs.len(), 1);
        assert_eq!(page.runs[0].id, expected.id);
        cursor = page.next_cursor;
        assert_eq!(cursor, (index + 1 < listed.len()).then_some(expected.id));
    }
    let (attachment, snapshot) = tokio::time::timeout(
        Duration::from_secs(1),
        server.client.attach(run_id, initial_head),
    )
    .await
    .expect("attach remains responsive during finalize")
    .expect("attach during finalize");
    assert!(snapshot.run.state.is_running());
    drop(attachment);
}

async fn record_late_output_after_finalize(
    run: &Arc<Run>,
    finalize_release: &std::sync::mpsc::SyncSender<()>,
) {
    let late_run = Arc::clone(run);
    let (late_started_tx, late_started_rx) = std::sync::mpsc::channel();
    let (late_done_tx, late_done_rx) = std::sync::mpsc::channel();
    let late_output = tokio::task::spawn_blocking(move || {
        late_started_tx
            .send(())
            .expect("report late output attempt");
        late_run.record_output(b"late-after-terminal".to_vec());
        late_done_tx
            .send(())
            .expect("report late output completion");
    });
    assert!(
        late_started_rx.recv_timeout(Duration::from_secs(5)).is_ok(),
        "late output owner starts"
    );
    assert!(
        matches!(
            late_done_rx.recv_timeout(Duration::from_millis(50)),
            Err(std::sync::mpsc::RecvTimeoutError::Timeout)
        ),
        "late output bypassed the in-flight terminal transition gate"
    );
    finalize_release
        .send(())
        .expect("release persistence finalize barrier");
    late_output.await.expect("late output owner completes");
    late_done_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("late output completes after terminal transition");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn committed_creation_survives_a_post_commit_failure_and_restart() {
    let temp = tempfile::tempdir().expect("create post-commit failure fixture");
    let state_dir = temp.path().join("state");
    let marker = temp.path().join("starts.log");
    let (persistence, recovered) =
        Persistence::open(&state_dir).expect("open post-commit persistence");
    assert!(recovered.is_empty());
    persistence.fail_next_insert_after_commit();
    let manager = Arc::new(RunManager::persistent(persistence.clone(), recovered));
    let operation_key = CreateOperationKey::new("committed-postcheck-failure").unwrap();
    let spec = marker_spec(&marker, true);

    let error = manager
        .create(
            operation_key.clone(),
            CreationRequest::Start { spec: spec.clone() },
        )
        .await
        .expect_err("post-commit check remains visible to the first caller");
    assert_eq!(error.code, ErrorCode::Persistence);
    assert!(persistence.is_failed());
    let published = manager.list_all();
    assert_eq!(published.len(), 1);
    let original = published[0].clone();
    let original_pid = original.pid.expect("committed Run has one child PID");
    assert_eq!(wait_for_marker_pids(&marker, 1).await, vec![original_pid]);

    let retried = manager
        .create(
            operation_key.clone(),
            CreationRequest::Start { spec: spec.clone() },
        )
        .await
        .expect("retry resolves the committed registry entry");
    assert_eq!((retried.id, retried.pid), (original.id, original.pid));
    let mut conflict = spec.clone();
    conflict.args.push("different".to_owned());
    let conflict = manager
        .create(
            operation_key.clone(),
            CreationRequest::Start { spec: conflict },
        )
        .await
        .expect_err("committed key rejects a different request");
    assert_eq!(conflict.code, ErrorCode::CreationConflict);
    assert_eq!(wait_for_marker_pids(&marker, 1).await, vec![original_pid]);
    let run = manager.get(original.id).expect("resolve committed Run");
    run.stop().await.expect("stop committed Run");
    wait_for_run_terminal_async(&run).await;
    let terminal = run.info().state;
    assert!(matches!(terminal, RunState::Exited { .. }));
    drop(run);
    wait_for_run_workers(&manager).await;
    drop(manager);
    drop(persistence);

    let connection =
        rusqlite::Connection::open(state_dir.join("state.sqlite3")).expect("inspect committed row");
    let rows: i64 = connection
        .query_row(
            "SELECT count(*) FROM runs WHERE id = ?1 AND creation_key = ?2",
            rusqlite::params![original.id.to_string(), operation_key.as_str()],
            |row| row.get(0),
        )
        .expect("count committed Run/key row");
    assert_eq!(rows, 1);
    drop(connection);

    let (persistence, recovered) =
        Persistence::open(&state_dir).expect("reopen committed postcheck state");
    assert_eq!(recovered.len(), 1);
    assert_eq!(recovered[0].operation_key, operation_key);
    assert_eq!(recovered[0].info.id, original.id);
    assert_eq!(recovered[0].info.state, terminal);
    let restarted = Arc::new(RunManager::persistent(persistence, recovered));
    let retry_after_restart = restarted
        .create(operation_key, CreationRequest::Start { spec })
        .await
        .expect("restart retry resolves the durable Run/key");
    assert_eq!(retry_after_restart.id, original.id);
    assert_eq!(wait_for_marker_pids(&marker, 1).await, vec![original_pid]);
}

// The exec-in-place upgrade drains, extracts, then calls `Persistence::barrier`
// before `execve` so the incoming image resumes on a persisted cursor that
// covers every byte read before extract (invariant f04, no replay gap). The two
// tests below pin the barrier primitive directly — its Ok path (a clean slot
// flushes prior appends durable) and, critically, its Err path (a poisoned slot
// is surfaced so `perform_exec_upgrade` fail-stops instead of exec-ing into a
// replay gap). The end-to-end re-exec proof (A13) exercises only the happy path,
// so without these the f04 error-surfacing branch would ship untested.

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn barrier_flushes_prior_appends_before_returning() {
    let temp = tempfile::tempdir().expect("create barrier ok-path fixture");
    let state_dir = temp.path().join("state");
    let marker = temp.path().join("starts.log");
    let (persistence, recovered) =
        Persistence::open(&state_dir).expect("open barrier ok-path persistence");
    assert!(recovered.is_empty());
    let manager = Arc::new(RunManager::persistent(persistence.clone(), recovered));
    let created = manager
        .create(
            CreateOperationKey::new("barrier-ok-path").unwrap(),
            CreationRequest::Start {
                spec: marker_spec(&marker, true),
            },
        )
        .await
        .expect("start a running persistent Run");
    let run = manager.get(created.id).expect("resolve the running Run");

    // Record output on the reader's behalf, then barrier. FIFO ordering means
    // the Append is enqueued before `Command::Barrier`, so when barrier returns
    // the durable cursor already covers every byte recorded up to this mark.
    run.record_output(b"barrier-covers-these-bytes".to_vec());
    let mark = run.info().latest_output_bytes;
    persistence
        .barrier()
        .expect("clean-slot barrier commits and returns Ok");
    assert!(
        run.info().durable_output_bytes.unwrap_or(0) >= mark,
        "barrier must not return until every prior append is durable (mark {mark})"
    );
    assert!(!persistence.is_failed());

    run.stop().await.expect("stop barrier ok-path Run");
    wait_for_run_terminal_async(&manager.get(created.id).unwrap()).await;
    drop(run);
    wait_for_run_workers(&manager).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn barrier_surfaces_a_poisoned_slot_so_the_upgrade_fail_stops() {
    let temp = tempfile::tempdir().expect("create barrier err-path fixture");
    let state_dir = temp.path().join("state");
    let marker = temp.path().join("starts.log");
    let (persistence, recovered) =
        Persistence::open(&state_dir).expect("open barrier err-path persistence");
    assert!(recovered.is_empty());
    // Arm a post-commit failure so the Run publishes but the shared failure slot
    // is poisoned — exactly the state the barrier must refuse to clear.
    persistence.fail_next_insert_after_commit();
    let manager = Arc::new(RunManager::persistent(persistence.clone(), recovered));
    let error = manager
        .create(
            CreateOperationKey::new("barrier-err-path").unwrap(),
            CreationRequest::Start {
                spec: marker_spec(&marker, true),
            },
        )
        .await
        .expect_err("post-commit failure is visible to the creating caller");
    assert_eq!(error.code, ErrorCode::Persistence);
    assert!(persistence.is_failed());
    let original = manager
        .list_all()
        .into_iter()
        .next()
        .expect("Run published");

    // The f04 guard: a barrier over a poisoned slot returns Err, which is what
    // makes `perform_exec_upgrade` fail-stop rather than exec into a replay gap.
    let barrier = persistence.barrier();
    let Err(crate::PersistenceError::RetainedFailure {
        message,
        detail: Some(detail),
    }) = barrier
    else {
        panic!("barrier must retain the original typed failure, got {barrier:?}");
    };
    assert_eq!(
        message,
        "ctxmux durable state rejected a mutation: injected failure after durable Run creation commit"
    );
    assert_eq!(
        detail,
        ctxmux_protocol::StorageFailure {
            stage: Some(ctxmux_protocol::StorageFailureStage::Start),
            sqlite_primary_code: None,
            sqlite_extended_code: None,
            system_errno: None,
            transaction_outcome: ctxmux_protocol::StorageTransactionOutcome::Committed,
        }
    );

    manager
        .get(original.id)
        .expect("resolve poisoned-slot Run")
        .stop()
        .await
        .expect("stop poisoned-slot Run");
    wait_for_run_terminal_async(&manager.get(original.id).unwrap()).await;
    wait_for_run_workers(&manager).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn persistent_capacity_requires_explicit_removal_of_the_exact_run_and_key() {
    let temp = tempfile::tempdir().expect("create collection fixture");
    let state_dir = temp.path().join("state");
    let marker = temp.path().join("starts.log");
    let (persistence, recovered) =
        Persistence::open_with_test_limits(state_dir.clone(), 1, 64 * 1024 * 1024)
            .expect("open tiny persistence store");
    assert!(recovered.is_empty());
    let manager = Arc::new(RunManager {
        registry: RunRegistry::with_record_capacity(1),
        ..RunManager::persistent(persistence, recovered)
    });
    let operation_key = CreateOperationKey::new("collected-key").unwrap();
    let spec = marker_spec(&marker, false);
    let first = manager
        .create(
            operation_key.clone(),
            CreationRequest::Start { spec: spec.clone() },
        )
        .await
        .expect("create collection candidate");
    wait_for_retained_terminal(&manager, first.id).await;
    assert_eq!(
        wait_for_marker_pids(&marker, 1).await,
        vec![first.pid.unwrap()]
    );
    wait_for_run_workers(&manager).await;

    let replacement_key = CreateOperationKey::new("retained-replacement").unwrap();
    let rejected = manager
        .create(
            replacement_key.clone(),
            CreationRequest::Start {
                spec: short_lived_spec(),
            },
        )
        .await
        .expect_err("a full durable store retains its original history");
    assert_eq!(rejected.code, ErrorCode::RunCapacity);
    assert_persistent_run_key_present(&state_dir, first.id, &operation_key);
    assert_eq!(manager.public_info(first.id).await.unwrap().pid, first.pid);
    manager.remove(first.id).await.unwrap();
    let replacement = manager
        .create(
            replacement_key.clone(),
            CreationRequest::Start {
                spec: short_lived_spec(),
            },
        )
        .await
        .expect("explicit removal frees capacity for the original rejected key");
    wait_for_retained_terminal(&manager, replacement.id).await;
    wait_for_run_workers(&manager).await;
    assert_eq!(
        manager.public_info(first.id).await.unwrap_err().code,
        ErrorCode::RunNotFound
    );
    assert_only_listed_run(&manager, replacement.id).await;
    assert_persistent_run_key_absent(&state_dir, first.id, &operation_key);
    assert_persistent_run_key_present(&state_dir, replacement.id, &replacement_key);

    manager.remove(replacement.id).await.unwrap();
    let recreated = manager
        .create(
            operation_key.clone(),
            CreationRequest::Start { spec: spec.clone() },
        )
        .await
        .expect("the removed exact key elects a new same-epoch Run");
    assert_ne!(recreated.id, first.id);
    wait_for_retained_terminal(&manager, recreated.id).await;
    wait_for_run_workers(&manager).await;
    let pids = wait_for_marker_pids(&marker, 2).await;
    assert_eq!(pids, vec![first.pid.unwrap(), recreated.pid.unwrap()]);
    let retried = manager
        .create(
            operation_key.clone(),
            CreationRequest::Start { spec: spec.clone() },
        )
        .await
        .expect("same-epoch retry converges without another process");
    assert_eq!(retried.id, recreated.id);
    assert_eq!(wait_for_marker_pids(&marker, 2).await, pids);
    assert_eq!(
        manager.public_info(replacement.id).await.unwrap_err().code,
        ErrorCode::RunNotFound
    );
    assert_only_listed_run(&manager, recreated.id).await;
    assert_persistent_run_key_absent(&state_dir, replacement.id, &replacement_key);
    assert_persistent_run_key_present(&state_dir, recreated.id, &operation_key);
    drop(manager);
    assert_persistent_replacement_restart(
        &state_dir,
        [first.id, replacement.id],
        recreated.id,
        &operation_key,
        &spec,
        &marker,
        &pids,
    )
    .await;
}

async fn assert_persistent_replacement_restart(
    state_dir: &std::path::Path,
    removed: [RunId; 2],
    retained: RunId,
    operation_key: &CreateOperationKey,
    spec: &RunSpec,
    marker: &std::path::Path,
    pids: &[u32],
) {
    let (persistence, recovered) =
        Persistence::open_with_test_limits(state_dir.to_path_buf(), 1, 64 * 1024 * 1024)
            .expect("reopen tiny persistence store");
    assert_eq!(recovered.len(), 1);
    assert_eq!(recovered[0].info.id, retained);
    assert_eq!(&recovered[0].operation_key, operation_key);
    let restarted = Arc::new(RunManager::persistent(persistence, recovered));
    for id in removed {
        assert_eq!(
            restarted.public_info(id).await.unwrap_err().code,
            ErrorCode::RunNotFound
        );
    }
    let recovered_retry = restarted
        .create(
            operation_key.clone(),
            CreationRequest::Start { spec: spec.clone() },
        )
        .await
        .expect("restart retry resolves the exact recovered Run/key");
    assert_eq!(recovered_retry.id, retained);
    assert_eq!(wait_for_marker_pids(marker, 2).await, pids);
    assert_only_listed_run(&restarted, retained).await;
}

async fn assert_only_listed_run(manager: &RunManager, expected: RunId) {
    let (runs, next) = manager.list_public(None, None).await.unwrap();
    assert_eq!(
        runs.iter().map(|run| run.id).collect::<Vec<_>>(),
        [expected]
    );
    assert!(next.is_none());
}

const TURNOVER_RECORDS: usize = 4;
const TURNOVER_WINDOWS: usize = 3;

struct TurnoverRun {
    id: RunId,
    operation_key: CreateOperationKey,
    spec: RunSpec,
    payload: Vec<u8>,
}

#[derive(Debug, Eq, PartialEq)]
struct TurnoverTuple {
    id: RunId,
    operation_key: String,
    state: RunState,
    lineage: Option<RunLineage>,
    first_available_byte: u64,
    latest_output_bytes: u64,
    durable_output_bytes: Option<u64>,
    truncated: bool,
    replay: Vec<u8>,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn retained_state_converges_across_three_turnover_windows_and_restart() {
    for persistent in [false, true] {
        let temp = tempfile::tempdir().expect("create retained turnover fixture");
        let state_dir = temp.path().join("state");
        let marker = temp.path().join("physical-starts.log");
        let (creation_hook, _reached) = creation_hook(CreationHookPoint::AfterSpawn, false);
        let mut manager = if persistent {
            let (persistence, recovered) = Persistence::open_with_test_limits(
                state_dir.clone(),
                TURNOVER_RECORDS as u64,
                64 * 1024 * 1024,
            )
            .expect("open reduced persistent turnover store");
            assert!(recovered.is_empty());
            Arc::new(RunManager {
                registry: RunRegistry::with_record_capacity(TURNOVER_RECORDS),
                creation_hook: Some(Arc::clone(&creation_hook)),
                ..RunManager::persistent(persistence, recovered)
            })
        } else {
            Arc::new(RunManager {
                registry: RunRegistry::with_record_capacity(TURNOVER_RECORDS),
                creation_hook: Some(Arc::clone(&creation_hook)),
                ..RunManager::default()
            })
        };
        let mode = if persistent { "persistent" } else { "memory" };
        let mut retained = VecDeque::new();

        for index in 0..TURNOVER_RECORDS {
            retained.push_back(
                create_turnover_run(&manager, &creation_hook, &marker, mode, index).await,
            );
        }
        assert_turnover_boundary(
            &manager,
            &retained,
            &creation_hook,
            &marker,
            persistent,
            false,
        )
        .await;

        for window in 0..TURNOVER_WINDOWS {
            for offset in 0..TURNOVER_RECORDS {
                let index = TURNOVER_RECORDS * (window + 1) + offset;
                let oldest = retained
                    .pop_front()
                    .expect("one oldest Run leaves the window");
                if persistent {
                    manager.remove(oldest.id).await.unwrap();
                }
                retained.push_back(
                    create_turnover_run(&manager, &creation_hook, &marker, mode, index).await,
                );
            }
            assert_turnover_boundary(
                &manager,
                &retained,
                &creation_hook,
                &marker,
                persistent,
                false,
            )
            .await;

            if persistent && window == 1 {
                let before_restart = turnover_tuples(&manager, &retained).await;
                drop(manager);
                let (persistence, recovered) = Persistence::open_with_test_limits(
                    state_dir.clone(),
                    TURNOVER_RECORDS as u64,
                    64 * 1024 * 1024,
                )
                .expect("restart reduced persistent turnover store");
                assert_eq!(recovered.len(), TURNOVER_RECORDS);
                let restarted = Arc::new(RunManager {
                    creation_hook: Some(Arc::clone(&creation_hook)),
                    ..RunManager::persistent(persistence, recovered)
                });
                restarted
                    .registry
                    .set_record_capacity_for_test(TURNOVER_RECORDS);
                manager = restarted;
                assert_eq!(turnover_tuples(&manager, &retained).await, before_restart);
                assert_turnover_boundary(&manager, &retained, &creation_hook, &marker, true, true)
                    .await;
            }
        }
    }
}

async fn create_turnover_run(
    manager: &Arc<RunManager>,
    creation_hook: &CreationTestHook,
    marker: &std::path::Path,
    mode: &str,
    index: usize,
) -> TurnoverRun {
    let payload = format!("ctxmux-{mode}-turnover-{index:03}").into_bytes();
    let spec = turnover_spec(marker, &payload);
    let operation_key = CreateOperationKey::new(format!("turnover:{mode}:{index:03}")).unwrap();
    let physical_spawns_before = creation_hook.physical_spawn_count();
    let info = manager
        .create(
            operation_key.clone(),
            CreationRequest::Start { spec: spec.clone() },
        )
        .await
        .expect("publish turnover Run");
    assert_eq!(
        creation_hook.physical_spawn_count(),
        physical_spawns_before + 1,
        "one fresh creation owns exactly one physical spawn"
    );
    wait_for_retained_terminal(manager, info.id).await;
    wait_for_run_workers(manager).await;
    assert_eq!(
        wait_for_marker_pids(marker, physical_spawns_before + 1)
            .await
            .len(),
        physical_spawns_before + 1
    );
    TurnoverRun {
        id: info.id,
        operation_key,
        spec,
        payload,
    }
}

async fn assert_turnover_boundary(
    manager: &Arc<RunManager>,
    retained: &VecDeque<TurnoverRun>,
    creation_hook: &CreationTestHook,
    marker: &std::path::Path,
    persistent: bool,
    recovered: bool,
) {
    assert_eq!(retained.len(), TURNOVER_RECORDS);
    let (runs, next) = manager.list_public(None, None).await.unwrap();
    assert_eq!(runs.len(), TURNOVER_RECORDS);
    assert!(next.is_none());
    assert_eq!(
        runs.into_iter().map(|info| info.id).collect::<HashSet<_>>(),
        retained.iter().map(|run| run.id).collect::<HashSet<_>>()
    );
    let physical_spawns_before_retries = creation_hook.physical_spawn_count();
    for expected in retained {
        let info = manager
            .public_info(expected.id)
            .await
            .expect("retained Run is visible");
        assert!(!info.state.is_running());
        if persistent {
            assert_eq!(info.durable_output_bytes, Some(info.latest_output_bytes));
        }
        let (run, archive) = manager
            .pin_for_read(expected.id)
            .await
            .expect("pin retained turnover Run");
        if recovered {
            assert!(
                run.incarnation_control.is_none(),
                "recovered terminal Run has no current-incarnation control authority"
            );
        }
        assert_eq!(
            replay_bytes(
                &run.attachment_replay_page(0, info.latest_output_bytes)
                    .await
                    .unwrap()
                    .chunks
            ),
            expected.payload
        );
        drop(run);
        drop(archive);
        let retried = manager
            .create(
                expected.operation_key.clone(),
                CreationRequest::Start {
                    spec: expected.spec.clone(),
                },
            )
            .await
            .expect("same-key turnover retry resolves retained Run");
        assert_eq!(retried.id, expected.id);
    }
    assert_eq!(
        creation_hook.physical_spawn_count(),
        physical_spawns_before_retries,
        "same-key retry wave starts no physical child"
    );
    assert_eq!(
        read_marker_pids(marker).len(),
        creation_hook.physical_spawn_count()
    );
}

async fn turnover_tuples(
    manager: &RunManager,
    retained: &VecDeque<TurnoverRun>,
) -> Vec<TurnoverTuple> {
    let mut tuples = Vec::with_capacity(retained.len());
    for expected in retained {
        let info = manager
            .public_info(expected.id)
            .await
            .expect("retained tuple is visible");
        let (run, _archive) = manager
            .pin_for_read(expected.id)
            .await
            .expect("pin retained tuple Run");
        let replay = run
            .attachment_replay_page(0, info.latest_output_bytes)
            .await
            .unwrap();
        tuples.push(TurnoverTuple {
            id: info.id,
            operation_key: expected.operation_key.as_str().to_owned(),
            state: info.state,
            lineage: info.lineage,
            first_available_byte: replay.first_available_byte,
            latest_output_bytes: replay.latest_output_bytes,
            durable_output_bytes: info.durable_output_bytes,
            truncated: replay.truncated,
            replay: replay_bytes(&replay.chunks),
        });
    }
    tuples.sort_by_key(|tuple| tuple.id.to_string());
    tuples
}

fn turnover_spec(marker: &std::path::Path, payload: &[u8]) -> RunSpec {
    RunSpec {
        program: "/bin/sh".to_owned(),
        args: vec![
            "-c".to_owned(),
            "printf '%s\\n' \"$$\" >> \"$CTXMUX_CREATION_MARKER\"; \
             printf '%s' \"$CTXMUX_TURNOVER_PAYLOAD\""
                .to_owned(),
        ],
        cwd: None,
        env: BTreeMap::from([
            (
                "CTXMUX_CREATION_MARKER".to_owned(),
                marker.to_string_lossy().into_owned(),
            ),
            (
                "CTXMUX_TURNOVER_PAYLOAD".to_owned(),
                String::from_utf8(payload.to_vec()).expect("turnover payload is ASCII"),
            ),
        ]),
        initial_size: TerminalSize::default(),
        declared_inputs: Vec::new(),
        terminal_replies: None,
    }
}

fn short_lived_spec() -> RunSpec {
    RunSpec {
        program: "/bin/sh".to_owned(),
        args: vec!["-c".to_owned(), "exit 0".to_owned()],
        cwd: None,
        env: BTreeMap::new(),
        initial_size: TerminalSize::default(),
        declared_inputs: Vec::new(),
        terminal_replies: None,
    }
}

fn wait_for_run_terminal(run: &Arc<Run>) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while run.info().state.is_running() {
        assert!(
            Instant::now() < deadline,
            "Run did not publish terminal state"
        );
        std::thread::yield_now();
    }
}

fn wait_for_pending_persistence_terminal(run: &Arc<Run>) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !run.persistence_terminal_is_pending() {
        assert!(
            Instant::now() < deadline,
            "Run did not retain its unpublished terminal result"
        );
        std::thread::yield_now();
    }
}

fn insert_persistence_sentinel(
    persistence: &Persistence,
    source: &Run,
    label: &str,
) -> ctxmux_protocol::RunId {
    let mut info = source.persistence_start_info();
    info.id = ctxmux_protocol::RunId::new();
    let operation_key = CreateOperationKey::new(label).expect("valid sentinel key");
    let committed = persistence
        .insert_start(&operation_key, &info)
        .expect("terminal handoff leaves persistence actor healthy");
    assert!(committed.post_commit_error.is_none());
    committed.durable.finalize(
        info.id,
        info.pid.expect("native sentinel retains a historical PID"),
        OutputReplay {
            chunks: Vec::new(),
            first_available_byte: 0,
            latest_output_bytes: 0,
            truncated: false,
        },
        clean_exit(),
    );
    info.id
}

fn assert_recovered_exit(recovered: &[RecoveredRun], id: ctxmux_protocol::RunId) {
    assert_eq!(
        recovered
            .iter()
            .find(|run| run.info.id == id)
            .expect("sentinel or primary Run recovers")
            .info
            .state,
        clean_exit()
    );
}

fn wait_for_direct_run_workers(run: &Arc<Run>) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while Arc::strong_count(run) != 1 {
        assert!(
            Instant::now() < deadline,
            "native output and waiter workers retained the direct Run"
        );
        std::thread::yield_now();
    }
}

async fn wait_for_run_terminal_async(run: &Arc<Run>) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while run.info().state.is_running() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("Run publishes terminal state");
}

async fn wait_for_retained_terminal(manager: &RunManager, id: RunId) {
    let (run, _archive) = manager.pin_for_read(id).await.expect("pin retained Run");
    wait_for_run_terminal_async(&run).await;
}

async fn stop_run_and_wait(manager: &RunManager, id: RunId) {
    manager
        .get(id)
        .expect("pin live Run for stop")
        .stop()
        .await
        .expect("stop live Run");
    wait_for_run_terminal_async(&manager.get(id).unwrap()).await;
}

async fn wait_for_run_workers(manager: &RunManager) {
    let runs = manager.registry.snapshot();
    tokio::time::timeout(Duration::from_secs(5), async {
        while runs.iter().any(|run| {
            Arc::strong_count(run) != 2
                    || run.is_running()
                    || run
                        .native_control()
                        .is_ok_and(|control| control.closed_quiescence_result().is_err())
                    // A final completion can still briefly upgrade its Weak
                    // after publication. Await retirement in the native owner,
                    // rather than mistaking a momentary Arc count for its fence.
                    || !manager.native_runs.handoff_ready(run.id).is_ok_and(|ready| ready)
        }) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("native output and waiter workers release their Run owners");
}

const fn clean_exit() -> RunState {
    RunState::Exited {
        code: 0,
        signal: None,
    }
}

fn assert_protocol_code(error: ClientError, expected: ErrorCode) {
    match error {
        ClientError::Protocol { code, .. } => assert_eq!(code, expected),
        other => panic!("expected {expected:?} protocol error, got {other:?}"),
    }
}

fn assert_control_not_applied(error: ClientError, expected: ErrorCode) {
    match error {
        ClientError::ControlRejected { failure } => {
            assert_eq!(failure.error.code, expected);
            assert_eq!(failure.disposition, CommandDisposition::NotApplied);
        }
        other => panic!("expected {expected:?} not-applied control rejection, got {other:?}"),
    }
}

async fn assert_collecting_public_matrix(
    server: &InProcessServer,
    id: RunId,
    spec: &RunSpec,
    operation_key: &CreateOperationKey,
    fork_key: CreateOperationKey,
    rejected_marker: &std::path::Path,
    rejected_key: CreateOperationKey,
) {
    assert_eq!(server.client.status(id).await.unwrap().id, id);
    let retained = server.client.list().await.unwrap();
    assert_eq!(retained.len(), 1);
    assert_eq!(retained[0].id, id);
    let Err(attach_error) = server.client.attach(id, 0).await else {
        panic!("Collecting Run must reject Attach");
    };
    assert_protocol_code(attach_error, ErrorCode::BackendUnavailable);
    assert_control_not_applied(
        server
            .client
            .input(id, b"x".to_vec())
            .await
            .expect_err("Collecting Run rejects short control"),
        ErrorCode::BackendUnavailable,
    );
    assert_control_not_applied(
        server
            .client
            .resize(id, TerminalSize { cols: 81, rows: 25 })
            .await
            .expect_err("Collecting Run rejects Resize"),
        ErrorCode::BackendUnavailable,
    );
    let stop_operation = fresh_stop(&server.client, id).await;
    assert_control_not_applied(
        server
            .client
            .stop(stop_operation)
            .await
            .expect_err("Collecting Run rejects Stop"),
        ErrorCode::BackendUnavailable,
    );
    assert_protocol_code(
        server
            .client
            .fork_with_operation_key(id, ForkPlan::LevelA, fork_key)
            .await
            .expect_err("Collecting Run rejects a fresh Fork"),
        ErrorCode::BackendUnavailable,
    );
    assert_protocol_code(
        server
            .client
            .start_with_operation_key(spec.clone(), operation_key.clone())
            .await
            .expect_err("Collecting key rejects its matching Start"),
        ErrorCode::BackendUnavailable,
    );
    assert_protocol_code(
        server
            .client
            .start_with_operation_key(long_running_spec(), operation_key.clone())
            .await
            .expect_err("Collecting key rejects a conflicting Start"),
        ErrorCode::CreationConflict,
    );
    assert_protocol_code(
        server
            .client
            .start_with_operation_key(marker_spec(rejected_marker, false), rejected_key)
            .await
            .expect_err("projected replacement leaves no second capacity slot"),
        ErrorCode::RunCapacity,
    );
    assert!(
        read_marker_pids(rejected_marker).is_empty(),
        "capacity rejection happens before physical spawn"
    );
}

async fn assert_removed_public_matrix(server: &InProcessServer, id: RunId) {
    assert_protocol_code(
        server
            .client
            .status(id)
            .await
            .expect_err("removed Run rejects Status"),
        ErrorCode::RunNotFound,
    );
    let Err(attach_error) = server.client.attach(id, 0).await else {
        panic!("removed Run must reject Attach");
    };
    assert_protocol_code(attach_error, ErrorCode::RunNotFound);
    assert_control_not_applied(
        server
            .client
            .input(id, b"x".to_vec())
            .await
            .expect_err("removed Run rejects short control"),
        ErrorCode::RunNotFound,
    );
    assert_control_not_applied(
        server
            .client
            .resize(id, TerminalSize { cols: 81, rows: 25 })
            .await
            .expect_err("removed Run rejects Resize"),
        ErrorCode::RunNotFound,
    );
    let stop_operation = fresh_stop(&server.client, id).await;
    assert_control_not_applied(
        server
            .client
            .stop(stop_operation)
            .await
            .expect_err("removed Run rejects Stop"),
        ErrorCode::RunNotFound,
    );
    assert_protocol_code(
        server
            .client
            .fork(id, ForkPlan::LevelA)
            .await
            .expect_err("removed Run rejects a fresh Fork"),
        ErrorCode::RunNotFound,
    );
}

fn creation_hooked_server() -> (
    InProcessServer,
    Arc<CreationTestHook>,
    mpsc::UnboundedReceiver<()>,
) {
    let (hook, reached_rx) = creation_hook(CreationHookPoint::AfterPublication, true);
    let manager = Arc::new(RunManager {
        creation_hook: Some(Arc::clone(&hook)),
        ..RunManager::default()
    });
    (InProcessServer::start(manager), hook, reached_rx)
}

pub(crate) fn creation_hook(
    point: CreationHookPoint,
    armed: bool,
) -> (Arc<CreationTestHook>, mpsc::UnboundedReceiver<()>) {
    let (reached_tx, reached_rx) = mpsc::unbounded_channel();
    let hook = Arc::new(CreationTestHook {
        point,
        armed: AtomicBool::new(armed),
        physical_spawns: AtomicUsize::new(0),
        tmux_import_starts: AtomicUsize::new(0),
        reached: reached_tx,
        released: Mutex::new(false),
        release: std::sync::Condvar::new(),
        captured_runs: Mutex::new(Vec::new()),
    });
    (hook, reached_rx)
}

fn capacity_test_manager(record_capacity: usize) -> (Arc<RunManager>, Arc<CreationTestHook>) {
    let (hook, _reached) = creation_hook(CreationHookPoint::AfterSpawn, false);
    let manager = Arc::new(RunManager {
        registry: RunRegistry::with_record_capacity(record_capacity),
        creation_hook: Some(Arc::clone(&hook)),
        ..RunManager::default()
    });
    (manager, hook)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn recoverable_stop_collection_blocks_in_flight_and_reuses_key_after_exact_removal() {
    let (manager, _hook) = capacity_test_manager(1);
    let server = InProcessServer::start(Arc::clone(&manager));
    let marker = server
        .directory
        .path()
        .join("recoverable-stop-collection.log");
    let first = server
        .client
        .start(term_ignoring_marker_spec(&marker))
        .await
        .expect("start the only retained Stop candidate");
    assert_eq!(
        wait_for_marker_pids(&marker, 1).await,
        [first.pid.expect("native Stop candidate has a PID")]
    );

    let operation = fresh_stop(&server.client, first.id).await;
    let stop_client = server.client.clone();
    let stop_operation = operation.clone();
    let stopping = tokio::spawn(async move { stop_client.stop(stop_operation).await });

    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            if manager
                .registry
                .handoff_stop_operations()
                .is_err_and(|failure| failure.contains("pending recoverable Stop"))
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("recoverable Stop reaches daemon-owned settlement");

    let rejected = server
        .client
        .start(short_lived_spec())
        .await
        .expect_err("an in-flight Stop settlement cannot be collected");
    assert_protocol_code(rejected, ErrorCode::RunCapacity);
    assert_eq!(
        server.client.list().await.unwrap()[0].id,
        first.id,
        "failed replacement leaves the exact Stop owner retained"
    );

    let settled = stopping
        .await
        .expect("Stop settlement task remains live")
        .expect("Stop reaches one terminal result");
    assert_eq!(settled.receipt.disposition, StopDisposition::Forced);
    wait_for_run_terminal_async(&manager.get(first.id).unwrap()).await;
    wait_for_run_workers(&manager).await;

    let replacement = server
        .client
        .start(long_running_spec())
        .await
        .expect("settled Stop candidate can fund exact replacement");
    assert_protocol_code(
        server
            .client
            .status(first.id)
            .await
            .expect_err("collected Stop Run is no longer retained"),
        ErrorCode::RunNotFound,
    );

    let reused = RecoverableStop {
        id: replacement.id,
        ..operation
    };
    let replacement_stop = server
        .client
        .stop(reused)
        .await
        .expect("exact collection releases the old Stop key for a new Run");
    assert_eq!(replacement_stop.run.id, replacement.id);
    wait_for_run_terminal_async(&manager.get(replacement.id).unwrap()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_creation_retries_publish_exactly_one_run() {
    let server = InProcessServer::start(Arc::new(RunManager::default()));
    let marker = server.directory.path().join("concurrent-starts.log");
    let spec = marker_spec(&marker, true);
    let unrelated = UnrelatedProcess::spawn();
    let operation_key = CreateOperationKey::new("concurrent-public-start").unwrap();
    let barrier = Arc::new(Barrier::new(33));
    let mut attempts = Vec::new();
    for _ in 0..32 {
        let client = server.client.clone();
        let operation_key = operation_key.clone();
        let barrier = Arc::clone(&barrier);
        let spec = spec.clone();
        attempts.push(tokio::spawn(async move {
            barrier.wait().await;
            client.start_with_operation_key(spec, operation_key).await
        }));
    }
    barrier.wait().await;

    let mut runs = Vec::new();
    for attempt in attempts {
        runs.push(
            attempt
                .await
                .expect("creation task remains live")
                .expect("same canonical request converges"),
        );
    }
    let first = runs.first().expect("at least one creation result");
    assert!(runs.iter().all(|run| run.id == first.id));
    assert!(runs.iter().all(|run| run.pid == first.pid));
    assert_eq!(
        server
            .client
            .list()
            .await
            .unwrap()
            .into_iter()
            .map(|run| run.id.to_string())
            .collect::<BTreeSet<_>>(),
        BTreeSet::from([first.id.to_string()])
    );
    let pid = first.pid.expect("native Run exposes its PID");
    assert_eq!(wait_for_marker_pids(&marker, 1).await, vec![pid]);
    assert!(process_exists(pid), "the one published child remains live");
    assert!(process_exists(unrelated.pid()));
    let stop_operation = fresh_stop(&server.client, first.id).await;
    server
        .client
        .stop(stop_operation)
        .await
        .expect("stop one Run");
    assert!(process_exists(unrelated.pid()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn response_loss_retry_returns_the_published_run_without_respawn() {
    let (server, hook, mut reached) = creation_hooked_server();
    let marker = server.directory.path().join("response-loss-starts.log");
    let spec = marker_spec(&marker, true);
    let unrelated = UnrelatedProcess::spawn();
    let operation_key = CreateOperationKey::new("lost-start-response").unwrap();
    let client = server.client.clone();
    let first_key = operation_key.clone();
    let first_spec = spec.clone();
    let first =
        tokio::spawn(async move { client.start_with_operation_key(first_spec, first_key).await });
    tokio::time::timeout(Duration::from_secs(5), reached.recv())
        .await
        .expect("creation reaches post-publication response barrier")
        .expect("creation barrier remains connected");
    let published = server
        .client
        .list()
        .await
        .expect("published Run is visible before response");
    assert_eq!(published.len(), 1);
    let original = published[0].clone();

    first.abort();
    assert!(
        first
            .await
            .expect_err("lost response task is cancelled")
            .is_cancelled()
    );
    let retry_client = server.client.clone();
    let retry_key = operation_key.clone();
    let retry_spec = spec.clone();
    let retry = tokio::spawn(async move {
        retry_client
            .start_with_operation_key(retry_spec, retry_key)
            .await
    });
    tokio::task::yield_now().await;
    assert!(
        !retry.is_finished(),
        "same-key retry bypassed the held creation stripe"
    );
    hook.release();

    let retried = retry
        .await
        .expect("retry task remains live")
        .expect("retry resolves the published Run");
    assert_eq!(retried.id, original.id);
    assert_eq!(retried.pid, original.pid);
    assert_eq!(
        server
            .client
            .list()
            .await
            .unwrap()
            .into_iter()
            .map(|run| run.id.to_string())
            .collect::<BTreeSet<_>>(),
        BTreeSet::from([retried.id.to_string()])
    );
    assert_eq!(
        wait_for_marker_pids(&marker, 1).await,
        vec![retried.pid.expect("native Run PID")]
    );
    assert!(process_exists(retried.pid.expect("native Run PID")));
    assert!(process_exists(unrelated.pid()));
    let stop_operation = fresh_stop(&server.client, retried.id).await;
    server
        .client
        .stop(stop_operation)
        .await
        .expect("stop retried Run");
    assert!(process_exists(unrelated.pid()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn conflicting_creation_key_reuse_is_typed_and_does_not_spawn() {
    let server = InProcessServer::start(Arc::new(RunManager::default()));
    let marker = server.directory.path().join("conflict-starts.log");
    let spec = marker_spec(&marker, true);
    let unrelated = UnrelatedProcess::spawn();
    let operation_key = CreateOperationKey::new("typed-creation-conflict").unwrap();
    let original = server
        .client
        .start_with_operation_key(spec.clone(), operation_key.clone())
        .await
        .expect("start conflict owner");
    let mut conflict_spec = spec;
    conflict_spec.args.push("different".to_owned());
    let error = server
        .client
        .start_with_operation_key(conflict_spec, operation_key)
        .await
        .expect_err("different request conflicts");
    assert!(matches!(
        error,
        ClientError::Protocol {
            code: ErrorCode::CreationConflict,
            ..
        }
    ));
    assert_eq!(
        server
            .client
            .list()
            .await
            .unwrap()
            .into_iter()
            .map(|run| run.id.to_string())
            .collect::<BTreeSet<_>>(),
        BTreeSet::from([original.id.to_string()])
    );
    assert_eq!(
        wait_for_marker_pids(&marker, 1).await,
        vec![original.pid.expect("original PID")]
    );
    assert!(process_exists(original.pid.expect("original PID")));
    assert!(process_exists(unrelated.pid()));
    let stop_operation = fresh_stop(&server.client, original.id).await;
    server
        .client
        .stop(stop_operation)
        .await
        .expect("stop original Run");
    assert!(process_exists(unrelated.pid()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_unpublished_creation_does_not_consume_the_key() {
    let server = InProcessServer::start(Arc::new(RunManager::default()));
    let operation_key = CreateOperationKey::new("retry-after-failed-spawn").unwrap();
    let mut missing = long_running_spec();
    missing.program = "/ctxmux/fixture/does-not-exist".to_owned();
    let error = server
        .client
        .start_with_operation_key(missing, operation_key.clone())
        .await
        .expect_err("missing executable rejects creation");
    assert!(matches!(
        error,
        ClientError::Protocol {
            code: ErrorCode::SpawnFailed,
            ..
        }
    ));
    assert!(server.client.list().await.unwrap().is_empty());

    let retried = server
        .client
        .start_with_operation_key(long_running_spec(), operation_key)
        .await
        .expect("uncommitted failure releases its key");
    assert_eq!(server.client.list().await.unwrap().len(), 1);
    let stop_operation = fresh_stop(&server.client, retried.id).await;
    server
        .client
        .stop(stop_operation)
        .await
        .expect("stop retry Run");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn creation_owner_panic_after_spawn_transfers_cleanup_and_preserves_key_safety() {
    let temp = tempfile::tempdir().expect("create panic rollback fixture");
    let marker = temp.path().join("panic-after-spawn.log");
    let (hook, mut reached) = creation_hook(CreationHookPoint::PanicAfterSpawn, true);
    let manager = Arc::new(RunManager {
        creation_hook: Some(Arc::clone(&hook)),
        ..RunManager::default()
    });
    let unrelated = UnrelatedProcess::spawn();
    let operation_key = CreateOperationKey::new("panic-after-spawn-owner").unwrap();
    let spec = marker_spec(&marker, true);
    let request_manager = Arc::clone(&manager);
    let request_key = operation_key.clone();
    let request_spec = spec.clone();
    let request = tokio::spawn(async move {
        request_manager
            .create(request_key, CreationRequest::Start { spec: request_spec })
            .await
    });

    wait_for_spawned_marker(&mut reached, &marker, 1).await;
    let rejected_pid = read_marker_pids(&marker)[0];
    assert!(process_exists(rejected_pid));
    hook.release();

    let error = request
        .await
        .expect("request task observes the creation owner result")
        .expect_err("panicked creation owner cannot publish a Run");
    assert_eq!(error.code, ErrorCode::Internal);
    assert!(manager.list_all().is_empty());
    assert_eq!(manager.unpublished_cleanups.unresolved_count(), 1);
    assert_eq!(manager.unpublished_cleanups.owned_count(), 1);
    let retry = manager
        .create(
            operation_key.clone(),
            CreationRequest::Start { spec: spec.clone() },
        )
        .await
        .expect_err("matching retry remains fenced by the captured cleanup owner");
    assert_eq!(retry.code, ErrorCode::BackendUnavailable);
    let mut conflicting = spec.clone();
    conflicting.args.push("different".to_owned());
    let conflict = manager
        .create(
            operation_key.clone(),
            CreationRequest::Start { spec: conflicting },
        )
        .await
        .expect_err("conflicting retry observes the same exact-key fence");
    assert_eq!(conflict.code, ErrorCode::CreationConflict);
    assert_eq!(read_marker_pids(&marker), vec![rejected_pid]);
    hook.release_captured_runs();
    wait_for_rejected_children_reaped(&manager, &marker).await;
    assert_eq!(manager.unpublished_cleanups.owned_count(), 0);
    assert!(process_exists(unrelated.pid()));

    let retried = manager
        .create(
            operation_key.clone(),
            CreationRequest::Start { spec: spec.clone() },
        )
        .await
        .expect("same key is reusable only after the panicked child is reaped");
    let pids = wait_for_marker_pids(&marker, 2).await;
    assert_eq!(pids[0], rejected_pid);
    assert_eq!(pids[1], retried.pid.expect("retried Run has a child PID"));
    assert!(!process_exists(rejected_pid));
    assert!(process_exists(pids[1]));
    let converged = manager
        .create(operation_key, CreationRequest::Start { spec })
        .await
        .expect("matching retry converges on the one replacement process");
    assert_eq!(converged.id, retried.id);
    assert_eq!(wait_for_marker_pids(&marker, 2).await, pids);

    manager
        .get(retried.id)
        .expect("resolve replacement Run")
        .stop()
        .await
        .expect("stop replacement Run");
    wait_for_run_terminal_async(&manager.get(retried.id).unwrap()).await;
    assert!(process_exists(unrelated.pid()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn persistent_commit_unwind_never_restores_the_registry_reservation() {
    for (index, point) in [
        CreationHookPoint::PanicAfterPersistentCommit,
        CreationHookPoint::PanicBeforePersistentRegistryConsume,
    ]
    .into_iter()
    .enumerate()
    {
        let fixture = trigger_persistent_commit_unwind(index, point).await;
        assert_persistent_commit_unwind_converges(index, fixture).await;
    }
}

struct PersistentCommitUnwindFixture {
    _temp: tempfile::TempDir,
    state_dir: std::path::PathBuf,
    marker: std::path::PathBuf,
    persistence: Persistence,
    hook: Arc<CreationTestHook>,
    manager: Arc<RunManager>,
    old: RunInfo,
    old_key: CreateOperationKey,
    old_spec: RunSpec,
    operation_key: CreateOperationKey,
    spec: RunSpec,
    committed_pid: u32,
}

async fn trigger_persistent_commit_unwind(
    index: usize,
    point: CreationHookPoint,
) -> PersistentCommitUnwindFixture {
    let temp = tempfile::tempdir().expect("create committed unwind fixture");
    let state_dir = temp.path().join(format!("state-{index}"));
    let marker = temp.path().join(format!("committed-unwind-{index}.log"));
    let (persistence, recovered) =
        Persistence::open_with_test_limits(state_dir.clone(), 2, 64 * 1024 * 1024)
            .expect("open committed unwind persistence");
    assert!(recovered.is_empty());
    let (hook, mut reached) = creation_hook(point, false);
    let manager = Arc::new(RunManager {
        registry: RunRegistry::with_record_capacity(2),
        creation_hook: Some(Arc::clone(&hook)),
        ..RunManager::persistent(persistence.clone(), recovered)
    });
    let old_key = CreateOperationKey::new(format!("old-before-unwind-{index}")).unwrap();
    let old_spec = short_lived_spec();
    let old = manager
        .create(
            old_key.clone(),
            CreationRequest::Start {
                spec: old_spec.clone(),
            },
        )
        .await
        .expect("retain one older terminal Run");
    wait_for_retained_terminal(&manager, old.id).await;
    wait_for_run_workers(&manager).await;
    hook.arm();
    let operation_key = CreateOperationKey::new(format!("committed-unwind-{index}")).unwrap();
    let spec = marker_spec(&marker, true);
    let request_manager = Arc::clone(&manager);
    let request_key = operation_key.clone();
    let request_spec = spec.clone();
    let mut request = tokio::spawn(async move {
        request_manager
            .create(request_key, CreationRequest::Start { spec: request_spec })
            .await
    });
    tokio::select! {
        () = wait_for_spawned_marker(&mut reached, &marker, 1) => {},
        result = &mut request => panic!("creation returned before the post-spawn barrier: {result:?}"),
    }
    let committed_pid = read_marker_pids(&marker)[0];
    hook.release();
    let error = request
        .await
        .expect("request task observes committed owner unwind")
        .expect_err("committed owner unwind cannot report publication success");
    assert_eq!(error.code, ErrorCode::Internal);
    PersistentCommitUnwindFixture {
        _temp: temp,
        state_dir,
        marker,
        persistence,
        hook,
        manager,
        old,
        old_key,
        old_spec,
        operation_key,
        spec,
        committed_pid,
    }
}

#[allow(
    clippy::too_many_lines,
    reason = "one exact reservation is observed across unwind, shutdown and cold reopen"
)]
async fn assert_persistent_commit_unwind_converges(
    index: usize,
    fixture: PersistentCommitUnwindFixture,
) {
    let PersistentCommitUnwindFixture {
        _temp,
        state_dir,
        marker,
        persistence,
        hook,
        manager,
        old,
        old_key,
        old_spec,
        operation_key,
        spec,
        committed_pid,
    } = fixture;
    let original = manager.public_info(old.id).await.unwrap();
    assert_eq!((original.id, original.pid), (old.id, old.pid));
    assert!(!original.state.is_running());
    assert!(matches!(
        mutex_lock(&manager.pending_persistence).as_slice(),
        [crate::PendingPersistence::Fenced {
            pending: Some(_),
            ..
        }]
    ));
    assert!(manager.incarnation_failure.message().is_none());
    assert!(!manager.creation_flights.is_fenced());
    assert!(
        process_exists(committed_pid),
        "publication unwind preserves the original live child"
    );
    let old_retry = manager
        .create(old_key.clone(), CreationRequest::Start { spec: old_spec })
        .await
        .expect("original older history remains separately observable");
    assert_eq!((old_retry.id, old_retry.pid), (old.id, old.pid));
    let retry = manager
        .create(
            operation_key.clone(),
            CreationRequest::Start { spec: spec.clone() },
        )
        .await
        .expect_err("known COMMIT unwind retains the exact new-key fence");
    assert_eq!(retry.code, ErrorCode::BackendUnavailable);
    let unrelated = manager
        .create(
            CreateOperationKey::new(format!("unrelated-after-commit-{index}")).unwrap(),
            CreationRequest::Start {
                spec: short_lived_spec(),
            },
        )
        .await
        .expect_err("the original reserved record still consumes its exact capacity");
    assert_eq!(unrelated.code, ErrorCode::RunCapacity);
    assert_eq!(read_marker_pids(&marker), vec![committed_pid]);
    assert_persistent_run_key_present(&state_dir, old.id, &old_key);
    assert_eq!(persistent_key_count(&state_dir, &operation_key), 1);
    hook.release_captured_runs();
    let shutdown = manager
        .shutdown_owned_controls(Duration::from_millis(150))
        .unwrap_err();
    assert!(
        shutdown
            .to_string()
            .contains("original Run creation or durable mutation")
    );
    assert!(manager.creation_flights.is_fenced());
    drop(manager);
    tokio::time::timeout(Duration::from_secs(5), async {
        while process_exists(committed_pid) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    persistence.assert_exclusive_owner();
    drop(persistence);

    let (persistence, recovered) =
        Persistence::open(&state_dir).expect("restart resolves committed unwind from SQLite");
    assert_eq!(recovered.len(), 2);
    assert!(
        recovered
            .iter()
            .any(|row| row.operation_key == old_key && row.info.id == old.id)
    );
    let original = recovered
        .iter()
        .find(|row| row.operation_key == operation_key)
        .unwrap();
    assert_ne!(original.info.id, old.id);
    assert_eq!(
        original.info.state,
        RunState::Interrupted {
            reason: InterruptionReason::DaemonRestart
        }
    );
    let recovered_id = original.info.id;
    let restarted = Arc::new(RunManager::persistent(persistence, recovered));
    let converged = restarted
        .create(operation_key, CreationRequest::Start { spec })
        .await
        .expect("restart retry resolves the one durably committed Run");
    assert_eq!(converged.id, recovered_id);
    assert_eq!(read_marker_pids(&marker), vec![committed_pid]);
}

fn persistent_key_count(state_dir: &std::path::Path, key: &CreateOperationKey) -> i64 {
    let connection = rusqlite::Connection::open(state_dir.join("state.sqlite3"))
        .expect("inspect committed replacement row");
    connection
        .query_row(
            "SELECT count(*) FROM runs WHERE creation_key = ?1 COLLATE BINARY",
            [key.as_str()],
            |row| row.get(0),
        )
        .expect("count the committed replacement key")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn persistent_capacity_rejects_before_spawn_without_consuming_key() {
    let temp = tempfile::tempdir().expect("create capacity fixture");
    let marker = temp.path().join("capacity-starts.log");
    let (persistence, recovered) =
        Persistence::open_with_test_limits(temp.path().join("state"), 16, 4 * 1024)
            .expect("open metadata-bounded persistence");
    assert!(recovered.is_empty());
    let manager = Arc::new(RunManager::persistent(persistence.clone(), recovered));
    let sentinel = UnrelatedProcess::spawn();
    let operation_key = CreateOperationKey::new("capacity-rejected-owner").unwrap();
    let error = manager
        .create(
            operation_key.clone(),
            CreationRequest::Start {
                spec: oversized_hup_ignoring_marker_spec(&marker),
            },
        )
        .await
        .expect_err("oversized metadata rejects before physical spawn");
    assert_eq!(error.code, ErrorCode::RunCapacity);
    assert!(error.message.contains("metadata"));
    assert_eq!(
        error.creation_failure,
        Some(ctxmux_protocol::CreationFailure {
            operation_key: operation_key.clone(),
            disposition: ctxmux_protocol::CommandDisposition::NotApplied,
        })
    );
    assert!(read_marker_pids(&marker).is_empty());
    assert!(manager.list_all().is_empty());
    assert_eq!(manager.unpublished_cleanups.unresolved_count(), 0);
    assert_eq!(manager.unpublished_cleanups.owned_count(), 0);
    assert!(!persistence.is_failed());
    assert!(process_exists(sentinel.pid()));

    let smaller_spec = marker_spec(&marker, false);
    let admitted = manager
        .create(
            operation_key.clone(),
            CreationRequest::Start {
                spec: smaller_spec.clone(),
            },
        )
        .await
        .expect("a pre-spawn rejection leaves its exact key reusable");
    wait_for_run_terminal_async(&manager.get(admitted.id).unwrap()).await;
    wait_for_run_workers(&manager).await;
    let pids = wait_for_marker_pids(&marker, 1).await;
    assert_eq!(pids, vec![admitted.pid.expect("admitted Run has a PID")]);
    let retried = manager
        .create(operation_key, CreationRequest::Start { spec: smaller_spec })
        .await
        .expect("matching retry converges on the one admitted physical Run");
    assert_eq!(retried.id, admitted.id);
    assert_eq!(wait_for_marker_pids(&marker, 1).await, pids);
    assert!(!persistence.is_failed());
    assert!(process_exists(sentinel.pid()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rejected_persistent_fork_cleans_only_the_unpublished_child() {
    let temp = tempfile::tempdir().expect("create rejected fork fixture");
    let marker = temp.path().join("rejected-forks.log");
    let (persistence, recovered) =
        Persistence::open_with_test_limits(temp.path().join("state"), 16, 64 * 1024 * 1024)
            .expect("open rollback fixture persistence");
    let (hook, mut reached) = creation_hook(CreationHookPoint::AfterSpawnWithRunHold, false);
    let manager = Arc::new(RunManager {
        creation_hook: Some(Arc::clone(&hook)),
        ..RunManager::persistent(persistence.clone(), recovered)
    });
    let parent = manager
        .create(
            CreateOperationKey::new("fork-parent").unwrap(),
            CreationRequest::Start {
                spec: RunSpec {
                    program: "/bin/sh".into(),
                    args: vec![
                        "-c".into(),
                        "stty -echo; printf ROOT; IFS= read -r x; printf '%s' \"$x\"; exec cat"
                            .into(),
                    ],
                    ..long_running_spec()
                },
            },
        )
        .await
        .expect("publish a small live parent");
    let sentinel = UnrelatedProcess::spawn();
    let operation_key = CreateOperationKey::new("rejected-fork-owner").unwrap();
    let mut spec = hup_ignoring_marker_spec(&marker);
    // The marker now proves startup bytes are already in the private PTY.
    spec.args[1].insert_str(0, "printf PRIVATE; ");
    persistence.fail_next_start_before_commit();
    hook.arm();
    let fork_manager = Arc::clone(&manager);
    let fork_key = operation_key.clone();
    let fork_spec = spec.clone();
    let fork = tokio::spawn(async move {
        fork_manager
            .create(
                fork_key,
                CreationRequest::Fork {
                    parent: parent.id,
                    plan: ForkPlan::LevelB { spec: fork_spec },
                },
            )
            .await
    });
    wait_for_spawned_marker(&mut reached, &marker, 1).await;
    hook.release();
    let error = fork
        .await
        .expect("fork owner task remains live")
        .expect_err("injected pre-COMMIT failure rejects the unpublished fork");
    assert_eq!(
        error.creation_failure,
        Some(ctxmux_protocol::CreationFailure {
            operation_key: operation_key.clone(),
            disposition: ctxmux_protocol::CommandDisposition::Unknown,
        }),
        "a child demonstrably ran before its transaction was rolled back"
    );
    assert_pending_rollback(&error);
    assert_eq!(
        manager
            .list_all()
            .iter()
            .map(|run| run.id)
            .collect::<Vec<_>>(),
        vec![parent.id]
    );
    assert_eq!(manager.unpublished_cleanups.unresolved_count(), 1);
    assert!(
        manager
            .get(parent.id)
            .unwrap()
            .has_continuation_authority()
            .expect("observe retained parent authority")
    );
    assert!(process_exists(parent.pid.unwrap()));
    assert!(process_exists(sentinel.pid()));
    assert!(!persistence.is_failed());
    hook.release_captured_runs();
    wait_for_rejected_children_reaped(&manager, &marker).await;
    retry_rolled_back_fork(&manager, parent.id, operation_key, spec, &marker).await;
    let original = manager.get(parent.id).unwrap();
    assert_eq!(original.pid, parent.pid);
    wait_for_exact_startup_output(&original, b"ROOT").await;
    original.input(b"-neighbor\n".to_vec()).await.unwrap();
    wait_for_exact_startup_output(&original, b"ROOT-neighbor").await;
    original.stop().await.unwrap();
    manager
        .shutdown_owned_controls(Duration::from_secs(5))
        .unwrap();
    assert!(process_exists(sentinel.pid()));
}

async fn retry_rolled_back_fork(
    manager: &Arc<RunManager>,
    parent: RunId,
    operation_key: CreateOperationKey,
    spec: RunSpec,
    marker: &std::path::Path,
) {
    let original_pid = read_marker_pids(marker)[0];
    let replacement = manager
        .create(
            operation_key,
            CreationRequest::Fork {
                parent,
                plan: ForkPlan::LevelB { spec },
            },
        )
        .await
        .expect("the original key admits a new fork after confirmed rollback");
    assert_eq!(
        wait_for_marker_pids(marker, 2).await,
        [original_pid, replacement.pid.unwrap()]
    );
    let replacement = manager.get(replacement.id).unwrap();
    wait_for_exact_startup_output(&replacement, b"PRIVATE").await;
    replacement.stop().await.unwrap();
}

async fn wait_for_exact_startup_output(run: &Run, expected: &[u8]) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while run.output.snapshot().latest_output_bytes < expected.len() as u64 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("original child output becomes visible");
    assert_eq!(
        replay_bytes(&mutex_lock(&run.output).replay(0).chunks),
        expected
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn before_commit_unwind_retires_private_output_only_after_original_rollback() {
    for deferred in [false, true] {
        let temp = tempfile::tempdir().unwrap();
        let marker = temp.path().join("children");
        let (persistence, recovered) = Persistence::open(temp.path().join("state")).unwrap();
        let (hook, mut reached) = creation_hook(CreationHookPoint::PanicAfterSpawn, true);
        let manager = Arc::new(RunManager {
            creation_hook: Some(Arc::clone(&hook)),
            ..RunManager::persistent(persistence.clone(), recovered)
        });
        let key = CreateOperationKey::new("unwind-private-output").unwrap();
        let mut spec = marker_spec(&marker, true);
        spec.args[1].insert_str(0, "printf ORIGINAL; ");
        let request = CreationRequest::Start { spec };
        let creation = tokio::spawn({
            let manager = manager.clone();
            let key = key.clone();
            let request = request.clone();
            async move { manager.create(key, request).await }
        });
        wait_for_spawned_marker(&mut reached, &marker, 1).await;
        let original_pid = read_marker_pids(&marker)[0];
        if deferred {
            persistence.hold_original_rollback_for_test();
        }
        hook.release();
        assert!(creation.await.unwrap().is_err());
        if deferred {
            {
                let pending = mutex_lock(&manager.pending_persistence);
                let [
                    crate::PendingPersistence::Admission {
                        pending: Some(original),
                        receipt,
                        ..
                    },
                ] = pending.as_slice()
                else {
                    panic!("original undecided creation must retain its private owner");
                };
                assert_ne!(receipt.disposition(), crate::StartDisposition::NotCommitted);
                assert!(original.run().output_publication.get().is_none());
            }
            persistence.release_original_rollback_for_test();
            tokio::time::timeout(Duration::from_secs(5), async {
                while !mutex_lock(&manager.pending_persistence).is_empty() {
                    manager.advance_pending_persistence();
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("the original actor confirms its rollback");
        }
        wait_for_rejected_children_reaped(&manager, &marker).await;
        let admitted = manager.create(key, request).await.unwrap();
        assert_eq!(
            wait_for_marker_pids(&marker, 2).await,
            [original_pid, admitted.pid.unwrap()]
        );
        let replacement = manager.get(admitted.id).unwrap();
        wait_for_exact_startup_output(&replacement, b"ORIGINAL").await;
        replacement.stop().await.unwrap();
        manager
            .shutdown_owned_controls(Duration::from_secs(5))
            .unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_reports_an_exact_unresolved_cleanup_fence() {
    let temp = tempfile::tempdir().expect("create cleanup shutdown fixture");
    let marker = temp.path().join("shutdown-cleanup.log");
    let (persistence, recovered) =
        Persistence::open_with_test_limits(temp.path().join("state"), 16, 64 * 1024 * 1024)
            .expect("open rollback fixture persistence");
    persistence.fail_next_start_before_commit();
    let (hook, mut reached) = creation_hook(CreationHookPoint::AfterSpawnWithRunHold, true);
    let manager = Arc::new(RunManager {
        creation_hook: Some(Arc::clone(&hook)),
        ..RunManager::persistent(persistence, recovered)
    });
    let operation_key = CreateOperationKey::new("shutdown-unresolved-owner").unwrap();
    let request_manager = Arc::clone(&manager);
    let request_key = operation_key.clone();
    let request_marker = marker.clone();
    let request = tokio::spawn(async move {
        request_manager
            .create(
                request_key,
                CreationRequest::Start {
                    spec: hup_ignoring_marker_spec(&request_marker),
                },
            )
            .await
    });
    wait_for_spawned_marker(&mut reached, &marker, 1).await;
    hook.release();
    let error = request
        .await
        .expect("creation task remains live")
        .expect_err("injected pre-COMMIT failure rejects the unpublished start");
    assert_pending_rollback(&error);
    assert_eq!(manager.unpublished_cleanups.unresolved_count(), 1);
    let error = manager
        .shutdown_owned_controls(Duration::ZERO)
        .expect_err("zero-budget shutdown reports the unresolved cleanup");
    let ServerError::Shutdown { failures } = error else {
        panic!("cleanup failure uses the shutdown aggregate");
    };
    let original_id = {
        let captured = crate::mutex_lock(&hook.captured_runs);
        assert_eq!(captured.len(), 1);
        captured[0].id
    };
    assert!(!failures.contains(operation_key.as_str()));
    assert!(failures.contains(&format!("unpublished Run {original_id} exact-key fence")));
    assert!(
        failures.contains("child waiter has not yet proven reap")
            || failures.contains("reader, waiter, or external owners")
            || failures.contains(&format!("Run {original_id} native control cleanup retains")),
        "shutdown reports the exact unresolved cleanup owner: {failures}"
    );
    hook.release_captured_runs();
    wait_for_rejected_children_reaped(&manager, &marker).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn new_key_admission_prunes_reaped_fences_across_all_old_keys() {
    let temp = tempfile::tempdir().expect("create cross-key cleanup fixture");
    let marker = temp.path().join("cross-key-cleanups.log");
    let (persistence, recovered) =
        Persistence::open_with_test_limits(temp.path().join("state"), 16, 64 * 1024 * 1024)
            .expect("open rollback fixture persistence");
    let (hook, mut reached) = creation_hook(CreationHookPoint::AfterSpawnWithRunHold, true);
    let manager = Arc::new(RunManager {
        creation_hook: Some(Arc::clone(&hook)),
        ..RunManager::persistent(persistence.clone(), recovered)
    });

    for index in 0..8 {
        if index != 0 {
            hook.arm();
        }
        persistence.fail_next_start_before_commit();
        let request_manager = Arc::clone(&manager);
        let request_marker = marker.clone();
        let request = tokio::spawn(async move {
            request_manager
                .create(
                    CreateOperationKey::new(format!("stale-cleanup-{index}")).unwrap(),
                    CreationRequest::Start {
                        spec: hup_ignoring_marker_spec(&request_marker),
                    },
                )
                .await
        });
        wait_for_spawned_marker(&mut reached, &marker, index + 1).await;
        hook.release();
        let error = request
            .await
            .expect("creation task remains live")
            .expect_err("injected pre-COMMIT failure rejects the unpublished start");
        assert_pending_rollback(&error);
    }
    assert_eq!(read_marker_pids(&marker).len(), 8);
    assert_eq!(manager.unpublished_cleanups.unresolved_count(), 8);
    assert_eq!(manager.unpublished_cleanups.owned_count(), 8);
    wait_for_captured_runs_backend_quiescent(&hook).await;
    assert_marker_pids_gone(&marker);
    hook.release_captured_runs();

    let ninth = manager
        .create(
            CreateOperationKey::new("new-key-after-eight-reaps").unwrap(),
            CreationRequest::Start {
                spec: short_lived_spec(),
            },
        )
        .await
        .expect("new-key admission prunes completed old-key fences");
    wait_for_run_terminal_async(&manager.get(ninth.id).unwrap()).await;
    assert!(!persistence.is_failed());
    wait_for_rejected_children_reaped(&manager, &marker).await;
    assert_eq!(manager.unpublished_cleanups.owned_count(), 0);
}

async fn wait_for_captured_runs_backend_quiescent(hook: &CreationTestHook) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while !hook.captured_runs_are_backend_quiescent() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("captured unpublished Runs reach Backend-local quiescence");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn eight_pending_cleanup_owners_reject_a_ninth_key_before_spawn() {
    let temp = tempfile::tempdir().expect("create pending cleanup bound fixture");
    let marker = temp.path().join("ninth-cleanup-launch.log");
    let manager = Arc::new(RunManager::default());
    let request = CreationRequest::Start {
        spec: long_running_spec(),
    };
    let mut pending = Vec::new();
    for index in 0..8 {
        let key = CreateOperationKey::new(format!("pending-cleanup-{index}")).unwrap();
        manager
            .unpublished_cleanups
            .resolve_fence(&key, &request)
            .unwrap();
        let reservation = manager.unpublished_cleanups.reserve(&key).unwrap();
        let run = Run::spawn(
            long_running_spec(),
            None,
            PersistenceMode::MemoryOnly,
            manager.native_input_drains.clone(),
        )
        .expect("spawn real pending cleanup child");
        reservation.transfer(
            request.clone(),
            Arc::clone(&run),
            "fixture pending cleanup".to_owned(),
        );
        pending.push(run);
    }
    assert_eq!(manager.unpublished_cleanups.unresolved_count(), 8);
    assert_eq!(manager.unpublished_cleanups.owned_count(), 8);

    let error = manager
        .create(
            CreateOperationKey::new("ninth-pending-cleanup").unwrap(),
            CreationRequest::Start {
                spec: marker_spec(&marker, true),
            },
        )
        .await
        .expect_err("ninth key is rejected before physical launch");
    assert_eq!(error.code, ErrorCode::BackendUnavailable);
    assert!(read_marker_pids(&marker).is_empty());
    assert!(manager.list_all().is_empty());

    for run in &pending {
        run.stop()
            .await
            .expect("stop pending cleanup fixture child");
        wait_for_run_terminal_async(run).await;
    }
    drop(pending);
    wait_for_unpublished_cleanups(&manager, 0).await;
    assert_eq!(manager.unpublished_cleanups.owned_count(), 0);
}

fn marker_spec(marker: &std::path::Path, keep_running: bool) -> RunSpec {
    let script = if keep_running {
        "printf '%s\\n' \"$$\" >> \"$CTXMUX_CREATION_MARKER\"; exec /bin/cat"
    } else {
        "printf '%s\\n' \"$$\" >> \"$CTXMUX_CREATION_MARKER\""
    };
    RunSpec {
        program: "/bin/sh".to_owned(),
        args: vec!["-c".to_owned(), script.to_owned()],
        cwd: None,
        env: BTreeMap::from([(
            "CTXMUX_CREATION_MARKER".to_owned(),
            marker.to_string_lossy().into_owned(),
        )]),
        initial_size: TerminalSize::default(),
        declared_inputs: Vec::new(),
        terminal_replies: None,
    }
}

fn hup_ignoring_marker_spec(marker: &std::path::Path) -> RunSpec {
    RunSpec {
        program: "/bin/sh".to_owned(),
        args: vec![
            "-c".to_owned(),
            "trap '' HUP; printf '%s\\n' \"$$\" >> \"$CTXMUX_CREATION_MARKER\"; exec /bin/sleep 30"
                .to_owned(),
        ],
        cwd: None,
        env: BTreeMap::from([(
            "CTXMUX_CREATION_MARKER".to_owned(),
            marker.to_string_lossy().into_owned(),
        )]),
        initial_size: TerminalSize::default(),
        declared_inputs: Vec::new(),
        terminal_replies: None,
    }
}

fn term_ignoring_marker_spec(marker: &std::path::Path) -> RunSpec {
    RunSpec {
        program: "/bin/sh".to_owned(),
        args: vec![
            "-c".to_owned(),
            "trap '' TERM; printf '%s\\n' \"$$\" >> \"$CTXMUX_CREATION_MARKER\"; exec /bin/sleep 30"
                .to_owned(),
        ],
        cwd: None,
        env: BTreeMap::from([(
            "CTXMUX_CREATION_MARKER".to_owned(),
            marker.to_string_lossy().into_owned(),
        )]),
        initial_size: TerminalSize::default(),
        declared_inputs: Vec::new(),
        terminal_replies: None,
    }
}

fn oversized_hup_ignoring_marker_spec(marker: &std::path::Path) -> RunSpec {
    let mut spec = hup_ignoring_marker_spec(marker);
    spec.env
        .insert("CTXMUX_OVERSIZED_METADATA".to_owned(), "x".repeat(8 * 1024));
    spec
}

fn assert_persistent_run_key_absent(
    state_dir: &std::path::Path,
    id: RunId,
    operation_key: &CreateOperationKey,
) {
    let connection = rusqlite::Connection::open(state_dir.join("state.sqlite3"))
        .expect("open persistent exact-replacement fixture");
    let id_rows: i64 = connection
        .query_row(
            "SELECT count(*) FROM runs WHERE id = ?1",
            [id.to_string()],
            |row| row.get(0),
        )
        .expect("count persistent Run identity");
    let key_rows: i64 = connection
        .query_row(
            "SELECT count(*) FROM runs WHERE creation_key = ?1 COLLATE BINARY",
            [operation_key.as_str()],
            |row| row.get(0),
        )
        .expect("count persistent creation key");
    assert_eq!((id_rows, key_rows), (0, 0));
}

fn assert_persistent_run_key_present(
    state_dir: &std::path::Path,
    id: RunId,
    operation_key: &CreateOperationKey,
) {
    let connection = rusqlite::Connection::open(state_dir.join("state.sqlite3"))
        .expect("open persistent exact-replacement fixture");
    let exact_rows: i64 = connection
        .query_row(
            "SELECT count(*) FROM runs WHERE id = ?1 AND creation_key = ?2 COLLATE BINARY",
            rusqlite::params![id.to_string(), operation_key.as_str()],
            |row| row.get(0),
        )
        .expect("count exact persistent Run/key unit");
    assert_eq!(exact_rows, 1);
}

fn assert_pending_rollback(error: &ProtocolError) {
    assert_eq!(error.code, ErrorCode::Persistence);
    assert!(error.message.contains("rollback pending"));
    assert!(error.message.contains("exact creation key remains fenced"));
}

async fn wait_for_spawned_marker(
    reached: &mut mpsc::UnboundedReceiver<()>,
    marker: &std::path::Path,
    expected: usize,
) {
    tokio::time::timeout(Duration::from_secs(5), reached.recv())
        .await
        .expect("creation reaches the post-spawn barrier")
        .expect("creation barrier remains connected");
    let _ = wait_for_marker_pids(marker, expected).await;
}

fn read_marker_pids(marker: &std::path::Path) -> Vec<u32> {
    fs::read_to_string(marker)
        .unwrap_or_default()
        .lines()
        .map(|line| line.parse::<u32>().expect("marker records a child PID"))
        .collect()
}

fn assert_marker_pids_gone(marker: &std::path::Path) {
    for pid in read_marker_pids(marker) {
        assert!(
            !process_exists(pid),
            "rejected unpublished child PID {pid} remains live after waiter reap"
        );
    }
}

async fn wait_for_unpublished_cleanups(manager: &RunManager, expected: usize) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if manager.unpublished_cleanups.unresolved_count() == expected {
                return;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap_or_else(|error| {
        let pending = manager.unpublished_cleanups.wait_until(Instant::now());
        panic!("expected {expected} unpublished cleanups: {error}; remaining: {pending:?}");
    });
}

async fn wait_for_rejected_children_reaped(manager: &RunManager, marker: &std::path::Path) {
    wait_for_unpublished_cleanups(manager, 0).await;
    assert_marker_pids_gone(marker);
}

async fn wait_for_marker_pids(marker: &std::path::Path, expected: usize) -> Vec<u32> {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let content = fs::read_to_string(marker).unwrap_or_default();
            let pids = content
                .lines()
                .map(|line| line.parse::<u32>().expect("marker records a child PID"))
                .collect::<Vec<_>>();
            if pids.len() == expected {
                return pids;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("marker reaches the expected execution count")
}

struct UnrelatedProcess(std::process::Child);

impl UnrelatedProcess {
    fn spawn() -> Self {
        Self(
            Command::new("/bin/sleep")
                .arg("30")
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .expect("spawn unrelated process sentinel"),
        )
    }

    fn pid(&self) -> u32 {
        self.0.id()
    }
}

impl Drop for UnrelatedProcess {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// A program that passes the pre-flight `access(X_OK)` check but whose `execve`
/// fails must still be reported as `SpawnFailed`, not as a started Run.
///
/// This is a distinct path from a missing or non-executable program, which
/// `CommandBuilder::search_path` rejects before ever forking — that case is
/// covered by `failed_replacement_restores_candidate_and_tmux_admission_checks_
/// capacity_first`, and it passed even while this one was broken. The gap was
/// the *post*-fork failure: `portable-pty`'s `close_random_fds` used to close
/// the descriptor std uses to carry the child's `execve` errno back to the
/// parent, so a child that never ran was reported as a healthy Run and the
/// caller only discovered otherwise by noticing the Run had already exited.
///
/// A script with an unresolvable interpreter is the smallest way to reach that
/// state: the file itself is present and executable, so pre-flight passes, and
/// the kernel then fails the exec because the `#!` interpreter does not exist.
///
/// The control case is not optional. It runs the same fixture shape with a
/// working interpreter, so a fixture that could not spawn *anything* — a bad
/// temp dir, a missing exec bit, a lost mount — fails loudly here instead of
/// masquerading as proof that exec failures are detected.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failing_execve_is_reported_as_spawn_failed_rather_than_a_started_run() {
    let temp = tempfile::tempdir().expect("create exec-failure fixture");

    let control = temp.path().join("control.sh");
    std::fs::write(&control, "#!/bin/sh\nexit 0\n").expect("write control script");
    set_executable(&control);

    let doomed = temp.path().join("doomed.sh");
    std::fs::write(&doomed, "#!/ctxmux/no/such/interpreter\nexit 0\n")
        .expect("write bad-interpreter script");
    set_executable(&doomed);

    // Both files are present and executable, so neither is rejected before the
    // fork. Assert that rather than trusting it: if the exec bit failed to
    // stick, the "failure" below would prove nothing about execve.
    for path in [&control, &doomed] {
        let mode = std::os::unix::fs::MetadataExt::mode(
            &std::fs::metadata(path).expect("fixture script is readable"),
        );
        assert_ne!(
            mode & 0o111,
            0,
            "fixture {} must be executable for the pre-flight check to pass",
            path.display()
        );
    }

    let manager = Arc::new(RunManager::default());
    let script_spec = |path: &std::path::Path| RunSpec {
        program: path.to_string_lossy().into_owned(),
        args: Vec::new(),
        cwd: None,
        env: BTreeMap::new(),
        initial_size: TerminalSize::default(),
        declared_inputs: Vec::new(),
        terminal_replies: None,
    };

    let started = manager
        .create(
            CreateOperationKey::new("execfail-control").unwrap(),
            CreationRequest::Start {
                spec: script_spec(&control),
            },
        )
        .await
        .expect("a script with a working interpreter still spawns");
    wait_for_run_terminal_async(&manager.get(started.id).unwrap()).await;

    let failure = manager
        .create(
            CreateOperationKey::new("execfail-bad-interpreter").unwrap(),
            CreationRequest::Start {
                spec: script_spec(&doomed),
            },
        )
        .await
        .expect_err("a child whose execve fails is not a started Run");
    assert_eq!(failure.code, ErrorCode::SpawnFailed);

    // The failed creation must leave nothing behind: the control Run is the
    // only Run the manager ever published.
    let published: Vec<_> = manager.list_all().into_iter().map(|run| run.id).collect();
    assert_eq!(published, vec![started.id]);
}

fn set_executable(path: &std::path::Path) {
    use std::os::unix::fs::PermissionsExt;
    let mut perms = std::fs::metadata(path)
        .expect("read fixture permissions")
        .permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(path, perms).expect("make fixture executable");
}

/// A host that has run out of pty devices is at capacity, not broken. The
/// caller must be told to back off and retry, which `SpawnFailed` explicitly
/// does not say.
///
/// The two errnos are not interchangeable trivia: Linux reports `ENOSPC` and
/// macOS reports `ENXIO`, both measured directly (a `devpts` instance capped at
/// 4, and the default `kern.tty.ptmx_max=511`). Only one of them is real on any
/// given test host, so both are asserted here rather than in an integration
/// test that could exercise at most one.
#[test]
fn pty_exhaustion_is_a_capacity_refusal_on_both_platforms() {
    for errno in [rustix::io::Errno::NOSPC, rustix::io::Errno::NXIO] {
        let error = anyhow::Error::new(std::io::Error::from_raw_os_error(errno.raw_os_error()))
            .context("failed to openpty");
        let classified = crate::pty_open_error(&error);
        assert_eq!(
            classified.code,
            ErrorCode::RunCapacity,
            "{errno:?} means the host is full, not that the request is bad"
        );
        // The operator still needs the underlying cause; a capacity code must
        // not swallow the errno text that says which ceiling was hit.
        assert!(
            classified.message.contains("failed to openpty"),
            "capacity message dropped its cause: {}",
            classified.message
        );
    }
}

/// The control case. Without it, a classifier that returned `RunCapacity` for
/// every openpty failure would pass the test above -- and would tell a caller
/// to keep retrying a pty that will never open.
#[test]
fn other_pty_failures_remain_spawn_failures() {
    for errno in [
        rustix::io::Errno::IO,
        rustix::io::Errno::PERM,
        rustix::io::Errno::NOENT,
        rustix::io::Errno::MFILE,
    ] {
        let error = anyhow::Error::new(std::io::Error::from_raw_os_error(errno.raw_os_error()))
            .context("failed to openpty");
        let classified = crate::pty_open_error(&error);
        assert_eq!(
            classified.code,
            ErrorCode::SpawnFailed,
            "{errno:?} is not a capacity condition"
        );
    }
}

/// An openpty failure with no `io::Error` anywhere in its chain must not be
/// guessed at. This is the path taken if the vendored crate ever stops
/// attaching the errno as a source -- it degrades to `SpawnFailed` rather than
/// silently classifying by accident.
#[test]
fn a_pty_failure_without_an_errno_is_not_treated_as_capacity() {
    let error = anyhow::Error::msg("failed to openpty: something unstructured");
    assert_eq!(crate::pty_open_error(&error).code, ErrorCode::SpawnFailed);
}
