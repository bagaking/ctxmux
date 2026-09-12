use super::creation::creation_hook;
use super::*;
use ctxmux_protocol::{
    CreationRetirement, CreationRetirementObservation, RUNTIME_CAPABILITY_CREATION_RETIREMENT,
};

fn key(value: &str) -> CreateOperationKey {
    CreateOperationKey::new(value).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[allow(
    clippy::too_many_lines,
    reason = "one public lifecycle binds exact keys, healthy retained control and real cold recovery"
)]
async fn retirement_seals_exact_key_preserves_retained_run_and_survives_cold_restart() {
    let directory = tempfile::tempdir().unwrap();
    let state = directory.path().join("state");
    let (persistence, recovered) = Persistence::open(&state).unwrap();
    let server = InProcessServer::start(Arc::new(RunManager::persistent(
        persistence.clone(),
        recovered,
    )));
    let retired = key("Retired original key");
    assert!(matches!(
        server
            .client
            .observe_creation_retirement(retired.clone())
            .await
            .unwrap()
            .1,
        CreationRetirementObservation::NotRetired { .. }
    ));
    assert!(
        matches!(server.client.retire_creation(retired.clone()).await.unwrap().1, CreationRetirement::Retired { operation_key } if operation_key == retired)
    );
    // The existing v1 observation wire keeps exactly its original meaning.
    assert!(matches!(
        server
            .client
            .observe_creation(retired.clone())
            .await
            .unwrap()
            .1,
        ctxmux_protocol::CreationObservation::NotRetained { .. }
    ));
    let spec = RunSpec {
        program: "/bin/cat".to_owned(),
        args: vec![],
        ..long_running_spec()
    };
    let rejected = server
        .client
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
    assert!(server.manager.list_all().is_empty());
    assert!(matches!(
        server
            .client
            .retire_creation(retired.clone())
            .await
            .unwrap()
            .1,
        CreationRetirement::Retired { .. }
    ));

    let retained_key = key("retained original");
    let original = server
        .client
        .start_with_operation_key(spec.clone(), retained_key.clone())
        .await
        .unwrap();
    let result = server
        .client
        .retire_creation(retained_key.clone())
        .await
        .unwrap()
        .1;
    assert!(
        matches!(result, CreationRetirement::Retained { run, operation_key } if run.id == original.id && run.pid == original.pid && operation_key == retained_key)
    );
    server
        .client
        .input(original.id, b"still-healthy\n".to_vec())
        .await
        .unwrap();
    assert!(
        server
            .client
            .status(original.id)
            .await
            .unwrap()
            .state
            .is_running()
    );
    let fork = server
        .client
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
    let neighbor = server
        .client
        .start_with_operation_key(spec, key("retired original key"))
        .await
        .unwrap();
    server
        .client
        .stop(fresh_stop(&server.client, original.id).await)
        .await
        .unwrap();
    server
        .client
        .stop(fresh_stop(&server.client, neighbor.id).await)
        .await
        .unwrap();
    let runtime = server.client.runtime_info().await.unwrap();
    server.abort_and_wait().await;
    drop(persistence);
    let (persistence, recovered) = Persistence::open(&state).unwrap();
    let restarted =
        InProcessServer::start(Arc::new(RunManager::persistent(persistence, recovered)));
    assert_eq!(
        restarted.client.runtime_info().await.unwrap().runtime_id,
        runtime.runtime_id
    );
    assert!(
        matches!(restarted.client.observe_creation_retirement(retired.clone()).await.unwrap().1, CreationRetirementObservation::Retired { operation_key } if operation_key == retired)
    );
    let rejected = restarted
        .client
        .start_with_operation_key(long_running_spec(), retired)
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

#[tokio::test]
async fn retirement_is_optional_and_memory_only_runtime_keeps_its_existing_capabilities() {
    let server = InProcessServer::start(Arc::new(RunManager::default()));
    let runtime = server.client.runtime_info().await.unwrap();
    assert!(
        !runtime
            .capabilities
            .contains_key(RUNTIME_CAPABILITY_CREATION_RETIREMENT)
    );
    assert!(matches!(
        server.client.retire_creation(key("memory")).await,
        Err(ClientError::UnsupportedCapability { .. })
    ));
    assert!(matches!(
        server
            .client
            .observe_creation_retirement(key("memory"))
            .await,
        Err(ClientError::UnsupportedCapability { .. })
    ));
    let original = server.client.start(long_running_spec()).await.unwrap();
    server
        .client
        .stop(fresh_stop(&server.client, original.id).await)
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn retirement_unknown_old_new_reconciles_only_original_actor_and_preserves_healthy_controls()
{
    for committed in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let (persistence, recovered) = Persistence::open(directory.path().join("state")).unwrap();
        let server = InProcessServer::start(Arc::new(RunManager::persistent(
            persistence.clone(),
            recovered,
        )));
        let healthy = server.client.start(long_running_spec()).await.unwrap();
        persistence.barrier().unwrap();
        persistence.hold_maintenance_commit_probe_for_test(committed);
        let original = key(if committed {
            "unknown-new"
        } else {
            "unknown-old"
        });
        let failed = server
            .client
            .retire_creation(original.clone())
            .await
            .unwrap_err();
        let observed = server
            .client
            .observe_creation_retirement(original.clone())
            .await;
        assert!(
            observed.is_err(),
            "retirement failed with {failed:?}; read was {observed:?}; committed={committed}"
        );
        server
            .client
            .input(healthy.id, b"original-controls\n".to_vec())
            .await
            .unwrap();
        assert!(
            server
                .client
                .status(healthy.id)
                .await
                .unwrap()
                .state
                .is_running()
        );
        assert!(
            server
                .client
                .start_with_operation_key(long_running_spec(), original.clone())
                .await
                .is_err()
        );
        persistence.release_maintenance_commit_probe_for_test();
        let observed = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Ok((_, observation)) = server
                    .client
                    .observe_creation_retirement(original.clone())
                    .await
                {
                    break observation;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("original actor resolves the exact fence without resending retirement");
        assert_eq!(
            matches!(observed, CreationRetirementObservation::Retired { .. }),
            committed
        );
        if !committed {
            assert!(
                matches!(
                    server
                        .client
                        .retire_creation(original.clone())
                        .await
                        .unwrap()
                        .1,
                    CreationRetirement::Retired { .. }
                ),
                "exact Old can continue the same authorized forward-fence intent"
            );
            assert!(matches!(
                server
                    .client
                    .observe_creation_retirement(original.clone())
                    .await
                    .unwrap()
                    .1,
                CreationRetirementObservation::Retired { .. }
            ));
        }
        assert_eq!(server.manager.list_all().len(), 1);
        server
            .client
            .stop(fresh_stop(&server.client, healthy.id).await)
            .await
            .unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn retirement_refuses_unpublished_original_creation_without_killing_it() {
    let directory = tempfile::tempdir().unwrap();
    let (persistence, recovered) = Persistence::open(directory.path().join("state")).unwrap();
    let server = InProcessServer::start(Arc::new(RunManager::persistent(
        persistence.clone(),
        recovered,
    )));
    persistence.hold_start_commit_probe_for_test(true);
    let original = key("unpublished original");
    assert!(
        server
            .client
            .start_with_operation_key(long_running_spec(), original.clone())
            .await
            .is_err()
    );
    assert!(matches!(
        server.client.retire_creation(original.clone()).await,
        Err(ClientError::Protocol {
            code: ErrorCode::BackendUnavailable,
            ..
        })
    ));
    persistence.release_start_commit_probe_for_test();
    let run = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Ok((_, ctxmux_protocol::CreationObservation::Retained { run, .. })) =
                server.client.observe_creation(original.clone()).await
            {
                break run;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(run.state.is_running());
    assert!(matches!(
        server.client.retire_creation(original).await.unwrap().1,
        CreationRetirement::Retained { .. }
    ));
    server
        .client
        .stop(fresh_stop(&server.client, run.id).await)
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_retirement_retries_commit_one_original_row_without_any_run() {
    let directory = tempfile::tempdir().unwrap();
    let state = directory.path().join("state");
    let (persistence, recovered) = Persistence::open(&state).unwrap();
    let server = InProcessServer::start(Arc::new(RunManager::persistent(persistence, recovered)));
    let original = key("concurrent original fence");
    let mut tasks = Vec::new();
    for _ in 0..8 {
        let client = server.client.clone();
        let original = original.clone();
        tasks.push(tokio::spawn(async move {
            client.retire_creation(original).await.unwrap().1
        }));
    }
    for task in tasks {
        assert!(
            matches!(task.await.unwrap(), CreationRetirement::Retired { operation_key } if operation_key == original)
        );
    }
    assert!(server.manager.list_all().is_empty());
    let connection = rusqlite::Connection::open(state.join("state.sqlite3")).unwrap();
    let count: i64 = connection
        .query_row(
            "SELECT count(*) FROM creation_retirements WHERE operation_key=?1 COLLATE BINARY",
            [original.as_str()],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(count, 1);
}

async fn retirement_gap_wait_for_admitted_requests(manager: &RunManager, expected: usize) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let active = mutex_lock(&manager.upgrade_requests.inner.state).active;
            if active == expected {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the real public request gate exposes the overlapping admitted requests");
}

// These focused proofs exercise the already-shipped Native owner through the
// public client. Barriers stop physical creation or its original persistence
// actor; a missing list row is never substituted for exact cleanup authority.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn retirement_gap_cleanup_transfer_without_registry_reservation_keeps_exact_key_unknown() {
    let directory = tempfile::tempdir().unwrap();
    let (persistence, recovered) = Persistence::open(directory.path().join("state")).unwrap();
    let (hook, mut reached) = creation_hook(CreationHookPoint::AfterSpawnWithRunHold, true);
    let manager = Arc::new(RunManager {
        creation_hook: Some(Arc::clone(&hook)),
        ..RunManager::persistent(persistence.clone(), recovered)
    });
    let server = InProcessServer::start(Arc::clone(&manager));
    let original = key("transferred cleanup exact key");
    persistence.fail_next_start_before_commit();
    let client = server.client.clone();
    let request_key = original.clone();
    let start = tokio::spawn(async move {
        client
            .start_with_operation_key(long_running_spec(), request_key)
            .await
    });
    tokio::time::timeout(Duration::from_secs(5), reached.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(hook.physical_spawn_count(), 1);
    hook.release();
    assert!(
        start.await.unwrap().is_err(),
        "the rejected child transfers to original cleanup ownership"
    );
    assert!(
        matches!(
            manager.registry.observe_creation(&original).unwrap(),
            ctxmux_protocol::CreationObservation::NotRetained { .. }
        ),
        "this proof must reach cleanup after the original Registry reservation is gone"
    );
    assert_eq!(manager.unpublished_cleanups.unresolved_count(), 1);
    assert_eq!(manager.unpublished_cleanups.owned_count(), 1);
    let retirement = server.client.retire_creation(original.clone()).await;
    assert!(
        matches!(
            retirement,
            Err(ClientError::Protocol {
                code: ErrorCode::BackendUnavailable,
                ..
            })
        ),
        "an exact transferred cleanup owner must refuse retirement even without a Registry reservation: {retirement:?}"
    );
    assert!(matches!(
        server
            .client
            .observe_creation_retirement(original.clone())
            .await
            .unwrap()
            .1,
        CreationRetirementObservation::NotRetired { .. }
    ));
    assert_eq!(manager.unpublished_cleanups.unresolved_count(), 1);
    assert_eq!(hook.physical_spawn_count(), 1);
    hook.release_captured_runs();
    assert!(
        manager
            .unpublished_cleanups
            .wait_until(Instant::now() + Duration::from_secs(5))
            .is_empty()
    );
    assert!(
        matches!(server.client.retire_creation(original.clone()).await.unwrap().1,
        CreationRetirement::Retired { operation_key } if operation_key == original)
    );
    assert!(manager.list_all().is_empty());
    assert_eq!(
        hook.physical_spawn_count(),
        1,
        "retirement never launches another child"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn retirement_gap_start_first_spawn_barrier_preserves_the_original_retained_run() {
    let directory = tempfile::tempdir().unwrap();
    let (persistence, recovered) = Persistence::open(directory.path().join("state")).unwrap();
    let (hook, mut reached) = creation_hook(CreationHookPoint::AfterSpawn, true);
    let manager = Arc::new(RunManager {
        creation_hook: Some(Arc::clone(&hook)),
        ..RunManager::persistent(persistence, recovered)
    });
    let server = InProcessServer::start(Arc::clone(&manager));
    let original = key("overlap start first");
    let client = server.client.clone();
    let start_key = original.clone();
    let start = tokio::spawn(async move {
        client
            .start_with_operation_key(long_running_spec(), start_key)
            .await
    });
    tokio::time::timeout(Duration::from_secs(5), reached.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        hook.physical_spawn_count(),
        1,
        "Start owns the key after an actual physical spawn"
    );
    let client = server.client.clone();
    let retire_key = original.clone();
    let retirement = tokio::spawn(async move { client.retire_creation(retire_key).await });
    retirement_gap_wait_for_admitted_requests(&manager, 2).await;
    let still_pending = !retirement.is_finished();
    hook.release();
    assert!(
        still_pending,
        "retirement cannot overtake the Start-held exact key stripe"
    );
    let run = start.await.unwrap().unwrap();
    let retained = retirement.await.unwrap().unwrap().1;
    assert!(
        matches!(retained, CreationRetirement::Retained { operation_key, run: original_run }
        if operation_key == original && original_run.id == run.id && original_run.pid == run.pid)
    );
    assert!(matches!(
        server
            .client
            .observe_creation_retirement(original)
            .await
            .unwrap()
            .1,
        CreationRetirementObservation::NotRetired { .. }
    ));
    server
        .client
        .input(run.id, b"same-original-run\n".to_vec())
        .await
        .unwrap();
    assert_eq!(server.client.status(run.id).await.unwrap().pid, run.pid);
    assert_eq!(hook.physical_spawn_count(), 1);
    server
        .client
        .stop(fresh_stop(&server.client, run.id).await)
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn retirement_gap_retire_first_actor_barrier_rejects_overlapping_start_before_spawn() {
    let directory = tempfile::tempdir().unwrap();
    let (persistence, recovered) = Persistence::open(directory.path().join("state")).unwrap();
    let (hook, _) = creation_hook(CreationHookPoint::AfterSpawn, false);
    let manager = Arc::new(RunManager {
        creation_hook: Some(Arc::clone(&hook)),
        ..RunManager::persistent(persistence.clone(), recovered)
    });
    let server = InProcessServer::start(Arc::clone(&manager));
    let healthy = server.client.start(long_running_spec()).await.unwrap();
    persistence.barrier().unwrap();
    let (actor_reached, actor_release) = persistence.pause_next_append();
    server
        .client
        .input(healthy.id, b"pause-original-actor\n".to_vec())
        .await
        .unwrap();
    tokio::time::timeout(
        Duration::from_secs(5),
        tokio::task::spawn_blocking(move || actor_reached.recv().unwrap()),
    )
    .await
    .unwrap()
    .unwrap();
    retirement_gap_wait_for_admitted_requests(&manager, 0).await;
    let original = key("overlap retire first");
    let client = server.client.clone();
    let retire_key = original.clone();
    let retirement = tokio::spawn(async move { client.retire_creation(retire_key).await });
    retirement_gap_wait_for_admitted_requests(&manager, 1).await;
    // With the sole actor held at its real Append barrier, only this retirement
    // can own this otherwise unused key. Observe that lock before issuing Start.
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if tokio::time::timeout(
                Duration::from_millis(25),
                manager.registry.lock_creation(&original),
            )
            .await
            .is_err()
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let client = server.client.clone();
    let start_key = original.clone();
    let start = tokio::spawn(async move {
        client
            .start_with_operation_key(
                RunSpec {
                    program: "/bin/true".to_owned(),
                    ..long_running_spec()
                },
                start_key,
            )
            .await
    });
    retirement_gap_wait_for_admitted_requests(&manager, 2).await;
    let still_pending = !start.is_finished();
    actor_release.send(()).unwrap();
    assert!(
        still_pending,
        "Start waits while retirement owns the exact key and original actor command"
    );
    assert!(matches!(retirement.await.unwrap().unwrap().1,
        CreationRetirement::Retired { operation_key } if operation_key == original));
    let rejected = start.await.unwrap().unwrap_err();
    assert!(
        matches!(rejected, ClientError::Protocol { code: ErrorCode::CreationRetired, creation_failure: Some(failure), .. }
        if failure.operation_key == original && failure.disposition == CommandDisposition::NotApplied)
    );
    assert_eq!(
        hook.physical_spawn_count(),
        1,
        "only the unrelated healthy Run was physically started"
    );
    assert_eq!(manager.list_all().len(), 1);
    server
        .client
        .input(healthy.id, b"healthy-after-overlap\n".to_vec())
        .await
        .unwrap();
    server
        .client
        .stop(fresh_stop(&server.client, healthy.id).await)
        .await
        .unwrap();
}
