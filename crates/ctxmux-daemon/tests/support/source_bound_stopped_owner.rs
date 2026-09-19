#[tokio::test]
#[ignore = "proof runner supplies a private source copy with a completed owner thread"]
async fn stopped_owner_public_start_is_rejected_before_child_launch() {
    let daemon = Daemon::new().await;
    let client = Client::new(daemon.socket.clone());
    // The private source copy completes its real owner thread at construction.
    sleep(Duration::from_millis(100)).await;
    let marker = daemon.directory.path().join("child-launched");
    let mut request = spec("A", &daemon);
    request.args = vec![
        "-c".into(),
        "import sys;open(sys.argv[1],'w').write('launched')".into(),
        marker.display().to_string(),
    ];
    let error = client.start(request).await.unwrap_err();
    assert!(
        matches!(
            error,
            ctxmux_client::ClientError::Protocol {
                code: ctxmux_protocol::ErrorCode::BackendUnavailable,
                ..
            }
        ),
        "{error:?}"
    );
    assert!(
        error
            .to_string()
            .contains("daemon-wide native owner stopped")
    );
    sleep(Duration::from_millis(100)).await;
    assert!(!marker.exists(), "rejected owner must not run a child");
    assert_eq!(
        client.list().await.unwrap(),
        Vec::<ctxmux_protocol::RunSummary>::new()
    );
    println!(
        "PRIVATE_OUTPUT_OWNER_START_RECEIPT {}",
        serde_json::json!({
        "actualPublicStart":true,"code":"backend_unavailable","ownerStopped":true,"childMarkerAbsent":true,
        "daemonPid":daemon.child.id(),"productionControls":[]})
    );
}
