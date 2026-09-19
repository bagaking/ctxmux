#[cfg(target_os = "macos")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires an explicitly bound older real daemon image"]
async fn actual_old_target_is_refused_before_extract_and_private_runs_keep_acknowledging() {
    assert!(
        std::env::var_os("CTXMUX_TEST_UPGRADE_TARGET").is_some(),
        "bind the exact older image"
    );
    let server = crate::tests::InProcessServer::start(Arc::new(
        crate::RunManager::with_instance_stats_and_resources(
            ctxmux_protocol::DaemonInstanceId::new(),
            crate::QualificationStats::default(),
            ResourceLimits::DEFAULT,
        ),
    ));
    let mut runs = Vec::new();
    for _ in 0..2 {
        runs.push(server.client.start(ctxmux_protocol::RunSpec {
            terminal_replies: None,
            program: "/bin/sh".to_owned(),
            args: vec!["-c".to_owned(), "stty -echo; while IFS= read -r line; do printf 'ACK:%s\\n' \"$line\"; done".to_owned()],
            cwd: None, env: std::collections::BTreeMap::new(),
            initial_size: ctxmux_protocol::TerminalSize::default(), declared_inputs: Vec::new(),
        }).await.unwrap());
    }
    let state = tempfile::tempdir().unwrap();
    std::fs::set_permissions(state.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let refusal = crate::prepare_exec_upgrade(
        state.path(),
        &crate::launch_executable_path(false).map_err(|error| error.to_string()),
    )
    .unwrap_err();
    let mut observations = Vec::new();
    for (index, run) in runs.iter().enumerate() {
        let before = server.client.status(run.id).await.unwrap();
        let (attachment, snapshot) = server.client.attach(run.id, 0).await.unwrap();
        let expected = format!("ACK:preflight-{index}");
        server
            .client
            .input(run.id, format!("preflight-{index}\n").into_bytes())
            .await
            .unwrap();
        let mut bytes: Vec<u8> = snapshot
            .replay
            .chunks
            .iter()
            .flat_map(|chunk| chunk.data.iter().copied())
            .collect();
        let mut cursor = snapshot.replay.latest_output_bytes;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while !String::from_utf8_lossy(&bytes).contains(&expected) {
            match tokio::time::timeout_at(deadline, attachment.next_event())
                .await
                .unwrap()
                .unwrap()
                .unwrap()
            {
                ctxmux_protocol::RunEvent::Output { chunk, .. } => {
                    assert_eq!(
                        chunk.start_byte, cursor,
                        "original ordered output continues"
                    );
                    cursor = chunk.end_byte;
                    bytes.extend(chunk.data);
                }
                ctxmux_protocol::RunEvent::ServiceChanged { .. } => {}
                event => panic!("private Run continuity failed: {event:?}"),
            }
        }
        let after = server.client.status(run.id).await.unwrap();
        attachment.detach().await.unwrap();
        observations.push((before, after, bytes, expected));
    }
    for run in &runs {
        server
            .client
            .stop(crate::tests::fresh_stop(&server.client, run.id).await)
            .await
            .unwrap();
    }
    let reason = match refusal {
        crate::UpgradeAbort::BeforeExtract(crate::ServerError::Shutdown { failures }) => failures,
        crate::UpgradeAbort::BeforeExtract(error) => {
            panic!("wrong reversible preflight refusal: {error}")
        }
        crate::UpgradeAbort::Restored(error) | crate::UpgradeAbort::AfterExtract(error) => {
            panic!("unexpected refusal after parking: {error}")
        }
    };
    assert!(
        reason.contains("accepts handoff schema")
            && reason.contains(crate::handoff::HANDOFF_SCHEMA)
    );
    assert_eq!(observations.len(), 2);
    for (before, after, bytes, expected) in observations {
        assert_eq!(before.id, after.id);
        assert_eq!(before.pid, after.pid);
        assert!(before.state.is_running() && after.state.is_running());
        assert!(String::from_utf8_lossy(&bytes).contains(&expected));
        eprintln!(
            "old_target_rejected={reason}; before={before:?}; after={after:?}; ack={expected}"
        );
    }
}
