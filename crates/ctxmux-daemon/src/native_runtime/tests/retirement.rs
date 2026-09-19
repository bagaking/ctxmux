use std::{
    sync::{Arc, mpsc},
    time::Duration,
};

use ctxmux_protocol::{RunId, RunState, TerminalSize};
use tokio::sync::oneshot;

use super::{super::OwnerDiagnostics, start_public_echo_run};

pub(in crate::native_runtime) struct RetirementHold {
    run_id: RunId,
    reached: oneshot::Sender<()>,
    release: mpsc::Receiver<()>,
}

pub(in crate::native_runtime) fn hold_retirement(diagnostics: &OwnerDiagnostics, run_id: RunId) {
    let hold =
        crate::mutex_lock(&diagnostics.retirement_hold).take_if(|hold| hold.run_id == run_id);
    if let Some(hold) = hold {
        let _ = hold.reached.send(());
        let _ = hold.release.recv();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retired_run_metadata_does_not_delay_another_runs_public_stop() {
    let manager = Arc::new(crate::RunManager::default());
    let server = crate::tests::InProcessServer::start(Arc::clone(&manager));
    let first = server
        .client
        .start(ctxmux_protocol::RunSpec {
            program: "/bin/sh".to_owned(),
            args: vec![
                "-c".to_owned(),
                "stty raw -echo; printf READY; IFS= read -r line; printf '%s' \"$line\"".to_owned(),
            ],
            cwd: None,
            env: std::collections::BTreeMap::new(),
            initial_size: TerminalSize::default(),
            declared_inputs: Vec::new(),
            terminal_replies: None,
        })
        .await
        .unwrap();
    let (first_view, initial) = server.client.attach(first.id, 0).await.unwrap();
    let (second, _second_view) = start_public_echo_run(&server.client, b"neighbour").await;
    let run = manager.pin(first.id).unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while run.info().latest_output_bytes < 5 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let (reached, retired) = tokio::sync::oneshot::channel();
    let (resume_owner, release) = mpsc::channel();
    *crate::mutex_lock(&manager.native_runs.inner.diagnostics.retirement_hold) =
        Some(RetirementHold {
            run_id: first.id,
            reached,
            release,
        });
    server
        .client
        .input(first.id, b"retiring\n".to_vec())
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), retired)
        .await
        .unwrap()
        .unwrap();
    assert!(!run.is_running());
    let mut raw = ctxmux_client::replay_bytes(&initial.replay.chunks);
    tokio::time::timeout(Duration::from_secs(2), async {
        use ctxmux_protocol::RunEvent;
        loop {
            match first_view.next_event().await.unwrap() {
                Some(RunEvent::Output { chunk, .. }) => raw.extend(chunk.data),
                Some(RunEvent::ServiceChanged { .. }) => {}
                Some(RunEvent::Exited {
                    state: RunState::Exited { .. },
                }) => return,
                event => panic!("unexpected event before the original Run retired: {event:?}"),
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(raw, b"READYretiring");
    drop(first_view);

    let (locked, held) = tokio::sync::oneshot::channel();
    let (resume_metadata, release_metadata) = mpsc::channel::<()>();
    let holder = std::thread::spawn(move || {
        let _state = crate::mutex_lock(&run.state);
        locked.send(()).unwrap();
        let _ = release_metadata.recv();
    });
    held.await.unwrap();
    resume_owner.send(()).unwrap();

    let client = server.client.clone();
    let mut second_stop = tokio::spawn(async move { client.stop_once(second.id).await });
    // Outlast the original 250 ms Stop admission window while A's
    // metadata is held. Keep the exact B operation live on both outcomes.
    let while_held = tokio::time::timeout(Duration::from_secs(1), &mut second_stop).await;
    drop(resume_metadata);
    holder.join().unwrap();
    let finished_while_held = while_held.is_ok();
    let first_attempt = match while_held {
        Ok(join) => join.unwrap(),
        Err(_) => second_stop.await.unwrap(),
    };
    if first_attempt.as_ref().is_err_and(|error| {
        error.control_disposition() == Some(ctxmux_protocol::CommandDisposition::NotApplied)
    }) {
        server.client.stop_once(second.id).await.unwrap();
    }
    assert!(
        finished_while_held && first_attempt.is_ok(),
        "Run B's original public Stop was blocked by retired Run A's metadata: {first_attempt:?}"
    );
    let stopped = first_attempt.unwrap().run;
    assert_eq!((stopped.id, stopped.pid), (second.id, second.pid));
    assert!(matches!(stopped.state, RunState::Exited { .. }));
}
