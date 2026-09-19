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
            id,
            spec: ctxmux_protocol::RunSpec {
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
    (run, reader)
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

async fn expect_live_bytes(view: &ctxmux_client::Attachment, start: u64, expected: &[u8]) {
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut received = Vec::new();
        while received.len() < expected.len() {
            match view.next_event().await.unwrap().unwrap() {
                RunEvent::Output { chunk } => {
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
    .expect("original attachment receives the exact bytes");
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
    expect_live_bytes(&neighbor_view, 6, b"neighbor").await;

    drop(resume);
    holder.join().unwrap();
    expect_live_bytes(&first_view, 6, b"first").await;

    for (run, view) in [(first, first_view), (neighbor, neighbor_view)] {
        view.detach().await.unwrap();
        let stopped = server.client.stop_once(run.id).await.unwrap().run;
        assert_eq!((stopped.id, stopped.pid), (run.id, run.pid));
        assert!(matches!(stopped.state, RunState::Exited { .. }));
        assert!(manager.get(run.id).unwrap().child_reaped());
    }
}
