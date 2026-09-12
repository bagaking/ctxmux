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
