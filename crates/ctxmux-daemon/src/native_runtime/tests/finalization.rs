use std::{collections::BTreeMap, sync::Arc, time::Duration};

use ctxmux_client::Client;
use ctxmux_protocol::{RunInfo, RunSpec, RunState, StopDisposition, TerminalSize};

use crate::{
    Persistence, RunManager, mutex_lock,
    tests::{InProcessServer, expect_original_raw, wait_for_exit},
};

pub(in crate::native_runtime) enum Fault {
    RefuseOnce,
    DisconnectLane,
}

pub(super) async fn start_shell(client: &Client) -> RunInfo {
    let run = client
        .start(RunSpec {
            terminal_replies: None,
            program: "/bin/sh".into(),
            args: vec![
                "-c".into(),
                r#"stty raw -echo; trap 'exit 23' TERM; printf READY
IFS= read -r line; printf '%s\000' "$line"
if [ "$line" = original ]; then exit 37; fi
IFS= read -r rest"#
                    .into(),
            ],
            cwd: None,
            env: BTreeMap::new(),
            initial_size: TerminalSize::default(),
            declared_inputs: Vec::new(),
        })
        .await
        .unwrap();
    assert!(run.pid.is_some());
    expect_original_raw(client, &run, b"READY").await;
    run
}

pub(super) async fn input(client: &Client, run: &RunInfo, bytes: &[u8]) {
    let receipt = client.input(run.id, bytes.to_vec()).await.unwrap();
    assert_eq!(receipt.run.pid, run.pid);
    let range = receipt.receipt.range;
    assert_eq!((range.start_byte, range.end_byte), (0, bytes.len() as u64));
}

async fn check_terminal(client: &Client, run: &RunInfo, bytes: &[u8], code: u32) {
    let saved = client.status(run.id).await.unwrap();
    assert_eq!((saved.id, saved.pid), (run.id, run.pid));
    assert_eq!(saved.state, RunState::Exited { code, signal: None });
    assert_eq!(saved.durable_output_bytes, Some(bytes.len() as u64));
    expect_original_raw(client, run, bytes).await;
}

async fn check_finalizer(fault: Fault) {
    let directory = tempfile::tempdir().unwrap();
    let state = directory.path().join("state");
    let (store, recovered) = Persistence::open(&state).unwrap();
    let server = InProcessServer::start(Arc::new(RunManager::persistent(store.clone(), recovered)));
    let client = &server.client;
    let original = start_shell(client).await;
    let neighbor = start_shell(client).await;
    assert_ne!(original.pid, neighbor.pid);

    let injection = &server.manager.native_runs.inner.diagnostics.finalizer_fault;
    *mutex_lock(injection) = Some((original.id, fault));
    let (reached, release) = store.pause_next_finalize();
    input(client, &original, b"original\n").await;
    reached
        .recv_timeout(Duration::from_secs(5))
        .expect("the returned exit reaches the original durable owner");
    assert!(mutex_lock(injection).is_none());
    assert!(server.manager.pin(original.id).unwrap().child_reaped());
    assert!(server.manager.incarnation_failure.message().is_none());

    // Hold the original database finalize while the neighbor actually echoes.
    // An inline retry in the PTY owner would stall the public input or output.
    tokio::time::timeout(Duration::from_secs(5), async {
        input(client, &neighbor, b"neighbor\n").await;
        expect_original_raw(client, &neighbor, b"READYneighbor\0").await;
    })
    .await
    .expect("the neighbor stays usable while durable publication waits");
    release.send(()).unwrap();
    wait_for_exit(client, original.id).await;
    let stop = client.stop_once(neighbor.id).await.unwrap();
    assert_eq!(stop.receipt.disposition, StopDisposition::Graceful);
    wait_for_exit(client, neighbor.id).await;

    let expected = [
        (&original, b"READYoriginal\0".as_slice(), 37),
        (&neighbor, b"READYneighbor\0".as_slice(), 23),
    ];
    for (run, bytes, code) in expected {
        check_terminal(client, run, bytes, code).await;
    }
    server
        .manager
        .shutdown_owned_controls(Duration::from_secs(5))
        .unwrap();
    server.abort_and_wait().await;
    store.assert_exclusive_owner();
    drop(store);

    let (cold, recovered) = Persistence::open(&state).unwrap();
    assert_eq!(recovered.len(), 2);
    let cold = InProcessServer::start(Arc::new(RunManager::persistent(cold, recovered)));
    for (run, bytes, code) in expected {
        check_terminal(&cold.client, run, bytes, code).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn refused_terminal_publication_keeps_original_exit_and_neighbor() {
    check_finalizer(Fault::RefuseOnce).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disconnected_finalizer_lane_keeps_original_exit_and_neighbor() {
    check_finalizer(Fault::DisconnectLane).await;
}
