use std::path::Path;

use super::creation::creation_hook;
use super::*;
use ctxmux_protocol::{CreationObservation, StorageTransactionOutcome};

fn shell(command: &str) -> RunSpec {
    RunSpec {
        program: "/bin/sh".to_owned(),
        args: vec!["-c".to_owned(), command.to_owned()],
        ..long_running_spec()
    }
}

async fn observe_original(client: &Client, key: &CreateOperationKey) -> RunInfo {
    tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            match client.observe_creation(key.clone()).await {
                Ok((_, CreationObservation::Retained { run, .. })) => return *run,
                Err(ClientError::Protocol {
                    code: ErrorCode::BackendUnavailable,
                    ..
                }) => {}
                other => panic!("original creation identity was lost: {other:?}"),
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("original creation settles without another Start")
}

async fn wait_for_probes(persistence: &Persistence) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while persistence.start_commit_probe_attempts_for_test() < 2 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("same owner retries its exact witness while unavailable");
}

fn original_pending(manager: &RunManager) -> Arc<Run> {
    let pending = mutex_lock(&manager.pending_persistence);
    assert_eq!(pending.len(), 1);
    let crate::PendingPersistence::Creation(original) = &pending[0] else {
        panic!("spawned original continuation is retained");
    };
    Arc::clone(original.pending.run())
}

pub(super) async fn expect_private_output(run: &Run, expected: &[u8]) {
    let owner = run.durable_output().expect("original staged journal");
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            {
                let journal = mutex_lock(owner.published());
                if replay_bytes(&journal.chunks(run.id, 0).unwrap()) == expected {
                    assert!(journal.recovered_runs().any(|(id, epoch, private)| {
                        id == run.id && epoch == owner.epoch() && private
                    }));
                    assert_eq!(owner.committed(), 0);
                    assert_eq!(owner.offered(), 0);
                    return;
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("original raw bytes are privately sealed while publication is unavailable");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unknown_start_old_and_new_settle_original_live_and_terminal_runs() {
    for committed in [false, true] {
        for ended in [false, true] {
            original_start_case(committed, ended).await;
        }
    }
}

#[allow(
    clippy::too_many_lines,
    reason = "one real fault-to-publication lifecycle proves original effects, controls and cold state"
)]
async fn original_start_case(committed: bool, ended: bool) {
    let directory = tempfile::tempdir().unwrap();
    let state = directory.path().join("state");
    let (persistence, recovered) = Persistence::open(&state).unwrap();
    let (hook, _) = creation_hook(CreationHookPoint::AfterSpawn, false);
    let manager = Arc::new(RunManager {
        creation_hook: Some(Arc::clone(&hook)),
        ..RunManager::persistent(persistence.clone(), recovered)
    });
    let server = InProcessServer::start(Arc::clone(&manager));
    let parent = server
        .client
        .start(shell("stty -echo -onlcr; printf 'ready\\n'; exec cat"))
        .await
        .unwrap();
    expect_original_raw(&server.client, &parent, b"ready\n").await;
    persistence.hold_start_commit_probe_for_test(committed);
    let key = CreateOperationKey::new("original-unconfirmed").unwrap();
    let spec = shell(if ended {
        "stty -echo -onlcr; printf 'original\\n'; exit 7"
    } else {
        "stty -echo -onlcr; printf 'original\\n'; exec cat"
    });
    let error = server
        .client
        .start_with_operation_key(spec.clone(), key.clone())
        .await
        .unwrap_err();
    let ClientError::Protocol {
        creation_failure: Some(creation),
        storage_failure: Some(storage),
        ..
    } = error
    else {
        panic!("original effect and storage facts must reach the public client");
    };
    assert_eq!(creation.operation_key, key);
    assert_eq!(creation.disposition, CommandDisposition::Unknown);
    assert_eq!(
        storage.transaction_outcome,
        StorageTransactionOutcome::Unknown
    );
    wait_for_probes(&persistence).await;
    let original = original_pending(&manager);
    let identity = original.info();
    let pid = identity.pid.unwrap();
    assert_eq!(hook.physical_spawn_count(), 2);
    assert_eq!(manager.creation_flights.active_count(), 1);
    assert!(!manager.creation_flights.is_fenced());
    assert!(manager.incarnation_failure.message().is_none());
    assert!(matches!(
        server.client.observe_creation(key.clone()).await,
        Err(ClientError::Protocol {
            code: ErrorCode::BackendUnavailable,
            ..
        })
    ));
    server
        .client
        .input(parent.id, b"healthy\n".to_vec())
        .await
        .unwrap();
    expect_original_raw(&server.client, &parent, b"ready\nhealthy\n").await;
    if ended {
        tokio::time::timeout(Duration::from_secs(5), async {
            while process_exists(pid) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
    } else {
        assert!(
            process_exists(pid),
            "unknown commit never kills the original healthy child"
        );
    }
    expect_private_output(&original, b"original\n").await;
    assert!(
        !manager.registry.try_is_published(identity.id).unwrap(),
        "private byte capture must leave the original key unpublished"
    );
    assert!(server.client.attach(identity.id, 0).await.is_err());
    assert_eq!(hook.physical_spawn_count(), 2);
    persistence.release_start_commit_probe_for_test();
    let observed = observe_original(&server.client, &key).await;
    assert_eq!((observed.id, observed.pid), (identity.id, identity.pid));
    let replayed = server
        .client
        .start_with_operation_key(spec, key.clone())
        .await
        .unwrap();
    assert_eq!((replayed.id, replayed.pid), (identity.id, identity.pid));
    expect_original_raw(&server.client, &observed, b"original\n").await;
    tokio::time::timeout(Duration::from_secs(5), async {
        while server
            .client
            .status(observed.id)
            .await
            .unwrap()
            .durable_output_bytes
            != Some(b"original\n".len() as u64)
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("original private bytes settle without another write to the PTY");
    if ended {
        assert!(matches!(
            observed.native_service.as_ref().unwrap().input.phase,
            ctxmux_protocol::NativeInputPhase::Closed {}
        ));
        // RunState is the durable terminal-publication contract. The already
        // closed Native input lane does not wait for that storage receipt.
        let terminal = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let current = server.client.status(observed.id).await.unwrap();
                if !current.state.is_running() {
                    break current;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(
            terminal.state,
            RunState::Exited {
                code: 7,
                signal: None
            }
        );
    } else {
        assert!(observed.state.is_running());
        server
            .client
            .input(observed.id, b"continued\n".to_vec())
            .await
            .unwrap();
        expect_original_raw(&server.client, &observed, b"original\ncontinued\n").await;
        server
            .client
            .stop(fresh_stop(&server.client, observed.id).await)
            .await
            .unwrap();
    }
    assert_eq!(
        hook.physical_spawn_count(),
        2,
        "reconciliation does not spawn"
    );
    server
        .client
        .stop(fresh_stop(&server.client, parent.id).await)
        .await
        .unwrap();
    manager
        .shutdown_owned_controls(Duration::from_secs(5))
        .unwrap();
    assert_eq!(manager.creation_flights.active_count(), 0);
    assert!(mutex_lock(&manager.pending_persistence).is_empty());
    let runtime = manager.runtime_id;
    drop(original);
    server.abort_and_wait().await;
    drop(manager);
    persistence.barrier().unwrap();
    drop(persistence);
    let (cold, recovered) = Persistence::open(&state).unwrap();
    assert_eq!(cold.runtime_id(), runtime);
    let retained = recovered
        .iter()
        .find(|item| item.operation_key == key)
        .unwrap();
    assert_eq!(
        (retained.info.id, retained.info.pid),
        (identity.id, identity.pid)
    );
    assert!(!retained.info.state.is_running());
    assert_eq!(
        replay_bytes(&retained.replay.chunks),
        if ended {
            b"original\n".as_slice()
        } else {
            b"original\ncontinued\n".as_slice()
        }
    );
}

async fn start_unconfirmed_shutdown_child(
    manager: &RunManager,
    client: &Client,
    persistence: &Persistence,
    root: &Path,
    command: &str,
) -> (CreateOperationKey, Arc<Run>) {
    persistence.hold_start_commit_probe_for_test(true);
    let key = CreateOperationKey::new("shutdown-original").unwrap();
    let mut spec = shell(command);
    spec.cwd = Some(root.to_string_lossy().into_owned());
    client
        .start_with_operation_key(spec, key.clone())
        .await
        .unwrap_err();
    let original = original_pending(manager);
    tokio::time::timeout(Duration::from_secs(5), async {
        let ready = root.join("original-ready");
        while !ready.exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the original child completed its fixture before shutdown");
    (key, original)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_keeps_original_pending_child_and_never_reopens_admission() {
    let directory = tempfile::tempdir().unwrap();
    let state = directory.path().join("state");
    let (persistence, recovered) = Persistence::open(&state).unwrap();
    let manager = Arc::new(RunManager::persistent(persistence.clone(), recovered));
    let server = InProcessServer::start(Arc::clone(&manager));
    let neighbor = server.client.start(long_running_spec()).await.unwrap();
    let (key, original) = start_unconfirmed_shutdown_child(
        &manager,
        &server.client,
        &persistence,
        directory.path(),
        "stty -echo -onlcr; printf 'held\\n'; : > original-ready; exec cat",
    )
    .await;
    let identity = original.info();
    let shutdown_manager = Arc::clone(&manager);
    let shutdown = tokio::task::spawn_blocking(move || {
        shutdown_manager.shutdown_owned_controls(Duration::from_secs(8))
    });
    tokio::time::timeout(Duration::from_secs(5), async {
        while !manager.creation_flights.is_fenced() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    persistence.release_start_commit_probe_for_test();
    shutdown.await.unwrap().unwrap();

    let observed = observe_original(&server.client, &key).await;
    assert_eq!((observed.id, observed.pid), (identity.id, identity.pid));
    assert!(
        !observed.state.is_running(),
        "shutdown owes the real terminal state"
    );
    assert_eq!(observed.durable_output_bytes, Some(5));
    assert!(!process_exists(identity.pid.unwrap()));
    expect_original_raw(&server.client, &observed, b"held\n").await;
    assert!(
        server
            .client
            .status(neighbor.id)
            .await
            .unwrap()
            .state
            .is_running()
    );
    assert!(matches!(
        server.client.start(long_running_spec()).await,
        Err(ClientError::Protocol {
            code: ErrorCode::BackendUnavailable,
            ..
        })
    ));
    server.client.stop_once(neighbor.id).await.unwrap();
    drop(original);
    server.abort_and_wait().await;
    drop(manager);
    drop(persistence);

    let (_, recovered) = Persistence::open(state).unwrap();
    let retained = recovered
        .iter()
        .find(|run| run.operation_key == key)
        .unwrap();
    assert_eq!(
        (retained.info.id, retained.info.pid),
        (identity.id, identity.pid)
    );
    assert_eq!(retained.info.state, observed.state);
    assert_eq!(replay_bytes(&retained.replay.chunks), b"held\n");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_reports_the_original_owner_when_its_terminal_commit_cannot_settle() {
    let directory = tempfile::tempdir().unwrap();
    let (persistence, recovered) = Persistence::open(directory.path().join("state")).unwrap();
    let manager = Arc::new(RunManager::persistent(persistence.clone(), recovered));
    let server = InProcessServer::start(Arc::clone(&manager));
    let (key, original) = start_unconfirmed_shutdown_child(
        &manager,
        &server.client,
        &persistence,
        directory.path(),
        ": > original-ready; exit 7",
    )
    .await;
    let identity = original.info();
    tokio::time::timeout(Duration::from_secs(5), async {
        while !original.native_control().unwrap().entry_retired() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the original exited before its durable publication starts");
    let (finalize_reached, finalize_release) = persistence.pause_next_finalize();
    persistence.release_start_commit_probe_for_test();
    tokio::task::spawn_blocking(move || finalize_reached.recv_timeout(Duration::from_secs(5)))
        .await
        .unwrap()
        .expect("the original publication worker is waiting on its own terminal transaction");
    assert_eq!(manager.creation_flights.active_count(), 1);
    let still_running = observe_original(&server.client, &key).await;
    assert_eq!(
        (still_running.id, still_running.pid),
        (identity.id, identity.pid)
    );
    assert_eq!(still_running.durable_output_bytes, Some(0));
    assert!(still_running.state.is_running());
    let mut originals = BTreeMap::new();
    manager.advance_shutdown_creations(&mut originals);
    let owned = &originals[&identity.id];
    assert!(
        !owned.cleanup_pending,
        "this published child is already reaped"
    );
    assert!(owned.terminal_pending, "its original commit is still owed");

    let shutdown_manager = Arc::clone(&manager);
    let shutdown = tokio::task::spawn_blocking(move || {
        shutdown_manager.shutdown_owned_controls(Duration::from_millis(200))
    })
    .await
    .unwrap();
    let Err(ServerError::Shutdown { failures }) = shutdown else {
        panic!("shutdown failed to report the original unfinished terminal: {shutdown:?}");
    };
    assert!(
        failures.contains(&format!(
            "Run {}: timed out waiting for original Native cleanup and durable terminal",
            identity.id
        )),
        "{failures}"
    );
    finalize_release.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let observed = observe_original(&server.client, &key).await;
            assert_eq!((observed.id, observed.pid), (identity.id, identity.pid));
            if !observed.state.is_running() {
                assert_eq!(
                    observed.state,
                    RunState::Exited {
                        code: 7,
                        signal: None
                    }
                );
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the original mutation can still settle after shutdown refused");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_leaves_a_published_original_with_a_finished_worker_running() {
    let directory = tempfile::tempdir().unwrap();
    let (persistence, recovered) = Persistence::open(directory.path().join("state")).unwrap();
    let manager = Arc::new(RunManager::persistent(persistence.clone(), recovered));
    let server = InProcessServer::start(Arc::clone(&manager));
    let (key, original) = start_unconfirmed_shutdown_child(
        &manager,
        &server.client,
        &persistence,
        directory.path(),
        "stty -echo -onlcr; printf 'held\\n'; : > original-ready; exec cat",
    )
    .await;
    let identity = original.info();
    // Hold the server's next reaper tick so the test owns the stale-marker edge.
    server.abort_and_wait().await;
    persistence.release_start_commit_probe_for_test();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let committed = mutex_lock(&manager.pending_persistence).iter().any(|entry| {
                matches!(entry, crate::PendingPersistence::Creation(pending)
                    if pending.receipt.disposition() == crate::persistence::StartDisposition::Committed)
            });
            if committed {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the exact original commit must settle");
    {
        let _activation = original.lock_owner(&original.persistence_transition);
        manager.advance_pending_persistence();
        assert!(
            mutex_lock(&manager.pending_persistence)
                .iter()
                .any(|entry| {
                    matches!(entry, crate::PendingPersistence::PublishingCreation { id, worker, .. }
                if *id == identity.id && !worker.is_finished())
                })
        );
    }
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let retired = mutex_lock(&manager.pending_persistence)
                .iter()
                .any(|entry| {
                    matches!(entry, crate::PendingPersistence::PublishingCreation { id, worker, .. }
                    if *id == identity.id && worker.is_finished())
                });
            if retired {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the real publication worker finishes and leaves its marker");
    let published = manager.info(identity.id).unwrap();
    assert_eq!(published.pid, identity.pid);
    assert!(published.state.is_running());

    let shutdown_manager = Arc::clone(&manager);
    tokio::task::spawn_blocking(move || {
        shutdown_manager.shutdown_owned_controls(Duration::from_secs(5))
    })
    .await
    .unwrap()
    .unwrap();
    let server = InProcessServer::start(Arc::clone(&manager));
    let observed = observe_original(&server.client, &key).await;
    assert_eq!((observed.id, observed.pid), (identity.id, identity.pid));
    assert!(
        observed.state.is_running(),
        "the published original is outside shutdown cleanup"
    );
    assert!(process_exists(identity.pid.unwrap()));
    server
        .client
        .input(identity.id, b"next\n".to_vec())
        .await
        .unwrap();
    expect_original_raw(&server.client, &observed, b"held\nnext\n").await;
    server.client.stop_once(identity.id).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_propagates_the_original_terminal_actor_error() {
    let directory = tempfile::tempdir().unwrap();
    let (persistence, recovered) = Persistence::open(directory.path().join("state")).unwrap();
    let manager = Arc::new(RunManager::persistent(persistence.clone(), recovered));
    let server = InProcessServer::start(Arc::clone(&manager));
    let (key, original) = start_unconfirmed_shutdown_child(
        &manager,
        &server.client,
        &persistence,
        directory.path(),
        ": > original-ready; exec cat",
    )
    .await;
    let identity = original.info();
    let (finalize_reached, finalize_release) = persistence.pause_next_finalize();
    let shutdown_manager = Arc::clone(&manager);
    let shutdown = tokio::task::spawn_blocking(move || {
        shutdown_manager.shutdown_owned_controls(Duration::from_secs(8))
    });
    tokio::time::timeout(Duration::from_secs(5), async {
        while !manager.creation_flights.is_fenced() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    persistence.release_start_commit_probe_for_test();
    tokio::task::spawn_blocking(move || finalize_reached.recv_timeout(Duration::from_secs(5)))
        .await
        .unwrap()
        .expect("the original child is reaped and its terminal mutation reaches the actor");
    persistence.cancel_storage_waits();
    finalize_release.send(()).unwrap();

    let Err(ServerError::Shutdown { failures }) = shutdown.await.unwrap() else {
        panic!("a canceled original terminal commit must fail shutdown");
    };
    assert!(
        failures.contains(&format!(
            "Run {} durable terminal: ctxmux persistence actor stopped",
            identity.id,
        )),
        "{failures}"
    );
    let observed = observe_original(&server.client, &key).await;
    assert_eq!((observed.id, observed.pid), (identity.id, identity.pid));
    assert!(
        !observed.state.is_running(),
        "physical state remains independently visible"
    );
    assert_eq!(observed.durable_output_bytes, Some(0));
    assert!(!process_exists(identity.pid.unwrap()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_retains_a_busy_original_native_owner_at_its_deadline() {
    let directory = tempfile::tempdir().unwrap();
    let (persistence, recovered) = Persistence::open(directory.path().join("state")).unwrap();
    let manager = Arc::new(RunManager::persistent(persistence.clone(), recovered));
    let server = InProcessServer::start(Arc::clone(&manager));
    let (key, original) = start_unconfirmed_shutdown_child(
        &manager,
        &server.client,
        &persistence,
        directory.path(),
        "stty -echo -onlcr; printf 'held\\n'; : > original-ready; exec cat",
    )
    .await;
    let identity = original.info();
    let (held, acquired) = tokio::sync::oneshot::channel();
    let (release, waiting) = std::sync::mpsc::channel();
    let holder = tokio::task::spawn_blocking(move || {
        let control = original.native_control().unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        let _turn = loop {
            if let Some(turn) = control.try_turn() {
                break turn;
            }
            assert!(
                Instant::now() < deadline,
                "the real Native state turn must be held"
            );
            std::thread::yield_now();
        };
        held.send(()).unwrap();
        waiting.recv().unwrap();
    });
    acquired.await.unwrap();
    let shutdown_manager = Arc::clone(&manager);
    let shutdown = tokio::task::spawn_blocking(move || {
        shutdown_manager.shutdown_owned_controls(Duration::from_millis(200))
    });
    let finished = tokio::time::timeout(Duration::from_secs(5), shutdown).await;
    release.send(()).unwrap();
    holder.await.unwrap();
    persistence.release_start_commit_probe_for_test();

    let Err(ServerError::Shutdown { failures }) = finished
        .expect("a busy Native control turn must never block the shutdown deadline")
        .unwrap()
    else {
        panic!("shutdown must report the original owner whose cleanup is still pending");
    };
    assert!(
        failures.contains(&format!("Run {}:", identity.id)),
        "{failures}"
    );
    let observed = observe_original(&server.client, &key).await;
    assert_eq!((observed.id, observed.pid), (identity.id, identity.pid));
    assert!(observed.state.is_running());
    expect_original_raw(&server.client, &observed, b"held\n").await;
    server.client.stop_once(identity.id).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_preserves_the_live_public_run_while_its_worker_is_activating() {
    let directory = tempfile::tempdir().unwrap();
    let (persistence, recovered) = Persistence::open(directory.path().join("state")).unwrap();
    let manager = Arc::new(RunManager::persistent(persistence.clone(), recovered));
    let server = InProcessServer::start(Arc::clone(&manager));
    let (key, original) = start_unconfirmed_shutdown_child(
        &manager,
        &server.client,
        &persistence,
        directory.path(),
        "stty -echo -onlcr; printf 'held\\n'; : > original-ready; exec cat",
    )
    .await;
    let identity = original.info();
    let (held, acquired) = tokio::sync::oneshot::channel();
    let (release, waiting) = std::sync::mpsc::channel();
    let held_original = Arc::clone(&original);
    let holder = tokio::task::spawn_blocking(move || {
        // Activation reads this Raw owner after publishing the Run and key.
        let _output = held_original.lock_owner(&held_original.output);
        held.send(()).unwrap();
        waiting.recv().unwrap();
    });
    acquired.await.unwrap();
    persistence.release_start_commit_probe_for_test();
    let public = observe_original(&server.client, &key).await;
    assert_eq!((public.id, public.pid), (identity.id, identity.pid));
    assert!(public.state.is_running());
    assert_eq!(manager.creation_flights.active_count(), 1);
    assert!(!original.child_reaped());

    let shutdown_manager = Arc::clone(&manager);
    let shutdown = tokio::task::spawn_blocking(move || {
        shutdown_manager.shutdown_owned_controls(Duration::from_millis(200))
    })
    .await
    .unwrap();
    release.send(()).unwrap();
    holder.await.unwrap();
    let Err(ServerError::Shutdown { failures }) = shutdown else {
        panic!("the intentionally held creation flight remains unfinished");
    };
    assert!(
        failures.contains("original Run creation or durable mutation"),
        "{failures}"
    );
    let observed = observe_original(&server.client, &key).await;
    assert_eq!((observed.id, observed.pid), (identity.id, identity.pid));
    assert!(observed.state.is_running());
    assert!(process_exists(identity.pid.unwrap()));
    server
        .client
        .input(identity.id, b"next\n".to_vec())
        .await
        .unwrap();
    expect_original_raw(&server.client, &observed, b"held\nnext\n").await;
    assert!(!failures.contains(&identity.id.to_string()), "{failures}");
    server.client.stop_once(identity.id).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failed_spawn_abort_recovers_its_original_admission_without_stopping_neighbor() {
    let directory = tempfile::tempdir().unwrap();
    let (persistence, recovered) = Persistence::open(directory.path().join("state")).unwrap();
    let manager = Arc::new(RunManager::persistent(persistence.clone(), recovered));
    let server = InProcessServer::start(Arc::clone(&manager));
    let parent = server
        .client
        .start(shell("stty -echo -onlcr; printf 'ready\\n'; exec cat"))
        .await
        .unwrap();
    expect_original_raw(&server.client, &parent, b"ready\n").await;
    persistence.hold_original_rollback_for_test();
    let key = CreateOperationKey::new("failed-before-exec").unwrap();
    let error = server
        .client
        .start_with_operation_key(
            RunSpec {
                program: directory
                    .path()
                    .join("no-such-program")
                    .to_string_lossy()
                    .into_owned(),
                ..long_running_spec()
            },
            key.clone(),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(error, ClientError::Protocol { storage_failure: Some(ref storage), .. }
        if storage.transaction_outcome == StorageTransactionOutcome::Unknown)
    );
    assert!(matches!(
        &mutex_lock(&manager.pending_persistence)[0],
        crate::PendingPersistence::Admission { .. }
    ));
    assert!(manager.incarnation_failure.message().is_none());
    assert!(!manager.creation_flights.is_fenced());
    assert!(matches!(
        server.client.observe_creation(key.clone()).await,
        Err(ClientError::Protocol {
            code: ErrorCode::BackendUnavailable,
            ..
        })
    ));
    server
        .client
        .input(parent.id, b"healthy\n".to_vec())
        .await
        .unwrap();
    expect_original_raw(&server.client, &parent, b"ready\nhealthy\n").await;
    persistence.release_original_rollback_for_test();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Ok((_, CreationObservation::NotRetained { .. })) =
                server.client.observe_creation(key.clone()).await
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("proven old abort releases only its original reservation");
    assert_eq!(manager.creation_flights.active_count(), 0);
    assert_eq!(
        (server.client.status(parent.id).await.unwrap()).pid,
        parent.pid
    );
    let later = server.client.start(shell("exit 0")).await.unwrap();
    assert_ne!(later.id, parent.id);
    server
        .client
        .stop(fresh_stop(&server.client, parent.id).await)
        .await
        .unwrap();
}

/// The actual serving loop is exercised in its own process by the SDK/CLI test.
#[test]
fn public_recovery_subprocess() {
    let Some(directory) = std::env::var_os("CTXMUX_CREATION_RECOVERY_DIR") else {
        return;
    };
    let directory = std::path::PathBuf::from(directory);
    let committed = std::env::var_os("CTXMUX_CREATION_RECOVERY_OLD").is_none();
    tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap().block_on(async {
        let (persistence, recovered) = Persistence::open(directory.join("state")).unwrap();
        let (hook, _) = creation_hook(CreationHookPoint::AfterSpawn, false);
        let manager = Arc::new(RunManager { creation_hook: Some(Arc::clone(&hook)), ..RunManager::persistent(persistence.clone(), recovered) });
        let server = InProcessServer::start(Arc::clone(&manager));
        let parent = server.client.start(shell("stty -echo -onlcr; printf 'ready\\n'; exec cat")).await.unwrap();
        expect_original_raw(&server.client, &parent, b"ready\n").await;
        persistence.hold_start_commit_probe_for_test(committed);
        std::fs::write(directory.join("ready.json"), serde_json::to_vec(&serde_json::json!({"socketPath":server.directory.path().join("ctxmux.sock"),"parent":parent})).unwrap()).unwrap();
        tokio::time::timeout(Duration::from_secs(45), async {
            while !directory.join("release").exists() { tokio::time::sleep(Duration::from_millis(10)).await; }
        }).await.unwrap();
        let attempts = persistence.start_commit_probe_attempts_for_test();
        persistence.release_start_commit_probe_for_test();
        std::fs::write(directory.join("released.json"), serde_json::to_vec(&serde_json::json!({"probeAttempts":attempts})).unwrap()).unwrap();
        tokio::time::timeout(Duration::from_secs(45), async {
            while !directory.join("finish").exists() { tokio::time::sleep(Duration::from_millis(10)).await; }
        }).await.unwrap();
        for run in manager.list_all() {
            if run.state.is_running() { server.client.stop(fresh_stop(&server.client, run.id).await).await.unwrap(); }
        }
        manager.shutdown_owned_controls(Duration::from_secs(5)).unwrap();
        assert_eq!(hook.physical_spawn_count(), 2, "one healthy neighbor and one original child only");
        persistence.barrier().unwrap();
    });
}
