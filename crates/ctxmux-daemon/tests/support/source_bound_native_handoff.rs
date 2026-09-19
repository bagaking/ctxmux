#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "source-bound gate supplies the actually rebuilt original v9 Native binary"]
async fn socket_publication_original_v9_refuses_selected_format_before_extract_with_two_live_runs()
{
    let baseline =
        std::env::var_os("CTXMUX_PUBLICATION_V9_NATIVE").expect("gate supplies original v9 Native");
    let selected = ctxmux_test_support::fixture_executable();
    let token = ctxmux_daemon::handoff_version_token();
    let schema = token.strip_prefix("handoff ").unwrap();
    qualify_incompatible_target(
        Path::new(&baseline),
        selected,
        "ctxmux.daemon-handoff.v9",
        schema,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "source-bound gate supplies the actual previous persistent format binary"]
async fn each_format_refuses_the_other_live_image_before_extract() {
    let baseline = std::env::var_os("CTXMUX_PRIOR_STATE_FORMAT_DAEMON")
        .expect("gate supplies the previous state-format daemon");
    let baseline = Path::new(&baseline);
    let selected = std::env::var_os("CTXMUX_SELECTED_STATE_FORMAT_DAEMON")
        .expect("gate supplies the selected state-format daemon");
    let selected = Path::new(&selected);
    let token = ctxmux_daemon::handoff_version_token();
    let schema = token.strip_prefix("handoff ").unwrap();
    let previous = "ctxmux.daemon-handoff.v18";
    qualify_incompatible_target(baseline, selected, previous, schema).await;
    qualify_incompatible_target(selected, baseline, schema, previous).await;
}

async fn qualify_incompatible_target(
    source: &Path,
    target: &Path,
    written_schema: &str,
    accepted_schema: &str,
) {
    let _permit = daemon_spawn_permit().await;
    let directory = Arc::new(tempfile::tempdir().unwrap());
    let route = directory.path().join("native-route");
    copy_fixture_image(source, &route);
    let socket = directory.path().join("ctxmux.sock");
    let mut child = Command::new(&route)
        .arg("--socket")
        .arg(&socket)
        .arg("--state-dir")
        .arg(directory.path().join("state"))
        .env(
            "CTXMUX_FIXTURE_NATIVE_TARGET",
            env!("CARGO_BIN_EXE_ctxmuxd"),
        )
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let stderr = TestDaemon::drain_stderr(&mut child);
    let mut daemon =
        TestDaemon::from_spawned_with_stderr(child, Arc::clone(&directory), socket, Some(stderr))
            .await;
    let original_runtime = daemon.client.runtime_info().await.unwrap();
    let original_pid = daemon.child.id();
    let mut runs = Vec::new();
    let mut views = Vec::new();
    for _ in 0..2 {
        let run = daemon.client.start(interactive_shell()).await.unwrap();
        let (mut view, snapshot) = daemon.client.attach(run.id, 0).await.unwrap();
        let mut bytes = replay_bytes(&snapshot.replay.chunks);
        let mut cursor = snapshot.replay.latest_output_bytes;
        wait_for_output(&mut view, &mut bytes, &mut cursor, b"READY").await;
        views.push((view, bytes, cursor));
        runs.push(run);
    }
    let replacement = directory.path().join("next-image");
    copy_fixture_image(target, &replacement);
    std::fs::rename(replacement, &route).unwrap();
    daemon.sighup();
    let refusal = daemon
        .wait_stderr_line(
            "exec target rejected before any live Run was risked",
            5,
            "the original daemon must refuse the incompatible image before extraction",
        )
        .await;
    assert!(refusal.contains(&format!("writes {written_schema}")));
    assert!(refusal.contains(&format!("accepts handoff schema {accepted_schema}")));
    assert_eq!(daemon.child.id(), original_pid);
    assert!(daemon.child.try_wait().unwrap().is_none());
    assert_eq!(
        daemon.client.runtime_info().await.unwrap(),
        original_runtime
    );
    for (index, run) in runs.iter().enumerate() {
        assert_eq!(daemon.client.status(run.id).await.unwrap().pid, run.pid);
        assert!(process_exists(run.pid.unwrap()));
        let (view, bytes, cursor) = &mut views[index];
        view.input(b"schema-refusal-retains-owner\n".to_vec())
            .await
            .unwrap();
        wait_for_output(view, bytes, cursor, b"OUT:schema-refusal-retains-owner").await;
        stop_run(&daemon.client, run.id).await;
    }
}
