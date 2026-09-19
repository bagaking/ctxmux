//! Public Rust clients consume the native writer's exact ordinary Input ranges.
use ctxmux_client::{Client, replay_bytes};
use ctxmux_protocol::{
    AppliedInputRange, RUNTIME_CAPABILITY_NATIVE_INPUT_RANGE, RunId, RunSpec, TerminalSize,
};
use std::{
    collections::BTreeMap,
    process::{Child, Command, Stdio},
    time::Duration,
};
use tokio::time::{sleep, timeout};

struct PrivateDaemon(Child);
impl Drop for PrivateDaemon {
    fn drop(&mut self) {
        if self.0.try_wait().unwrap().is_none() {
            let _ = Command::new("kill")
                .args(["-INT", &self.0.id().to_string()])
                .status();
            self.0.wait().unwrap();
        }
    }
}

#[tokio::test]
async fn ordinary_input_ranges_belong_to_each_native_command() {
    let directory = tempfile::tempdir().unwrap();
    let socket = directory.path().join("runtime.sock");
    let (_daemon, first) = start_daemon(&socket).await;
    let identity = first.runtime_info().await.unwrap();
    assert_eq!(
        identity
            .capabilities
            .get(RUNTIME_CAPABILITY_NATIVE_INPUT_RANGE),
        Some(&1)
    );
    let second = Client::new(socket);
    let run = first
        .start(RunSpec {
            program: "/bin/sh".into(),
            args: vec!["-c".into(), "stty raw -echo; printf READY; exec cat".into()],
            cwd: Some(directory.path().to_string_lossy().into_owned()),
            env: BTreeMap::new(),
            initial_size: TerminalSize { cols: 80, rows: 24 },
            declared_inputs: vec![],
            terminal_replies: None,
        })
        .await
        .unwrap();
    expect_output(&first, run.id, b"READY").await;
    let initial = first.input(run.id, b"a".to_vec()).await.unwrap();
    assert_eq!(
        initial.receipt.range,
        AppliedInputRange {
            start_byte: 0,
            end_byte: 1
        }
    );
    let (left, right) = tokio::join!(
        first.input(run.id, b"bc".to_vec()),
        second.input(run.id, "界".as_bytes().to_vec())
    );
    let left = left.unwrap().receipt.range;
    let right = right.unwrap().receipt.range;
    assert_eq!(left.end_byte - left.start_byte, 2);
    assert_eq!(right.end_byte - right.start_byte, 3);
    let mut ordered = [left, right];
    ordered.sort_by_key(|range| range.start_byte);
    assert_eq!(ordered[0].start_byte, 1);
    assert_eq!(ordered[0].end_byte, ordered[1].start_byte);
    assert_eq!(ordered[1].end_byte, 6);
    let (view, _) = first.attach(run.id, 0).await.unwrap();
    assert_eq!(
        view.input(b"z".to_vec()).await.unwrap().receipt.range,
        AppliedInputRange {
            start_byte: 6,
            end_byte: 7
        }
    );
    let empty = AppliedInputRange {
        start_byte: 7,
        end_byte: 7,
    };
    assert_eq!(view.input(vec![]).await.unwrap().receipt.range, empty);
    assert_eq!(
        second.input(run.id, vec![]).await.unwrap().receipt.range,
        empty
    );
    let late = second.status(run.id).await.unwrap();
    assert_eq!(late.applied_input_bytes, Some(7));
    assert_eq!(late.pid, run.pid);
    assert!(late.state.is_running());
    assert_eq!(
        initial.receipt.range.end_byte, 1,
        "later cursors cannot rewrite original receipts"
    );
    let mut expected = b"READYa".to_vec();
    if left.start_byte < right.start_byte {
        expected.extend_from_slice("bc界".as_bytes());
    } else {
        expected.extend_from_slice("界bc".as_bytes());
    }
    expected.push(b'z');
    expect_output(&second, run.id, &expected).await;
    view.detach().await.unwrap();
    first
        .stop(first.prepare_stop(run.id).await.unwrap())
        .await
        .unwrap();
    println!(
        "ORDINARY_INPUT_RANGES_OK initial={:?} left={left:?} right={right:?} empty={empty:?}",
        initial.receipt.range
    );
}

async fn expect_output(client: &Client, run: RunId, expected: &[u8]) {
    timeout(Duration::from_secs(5), async {
        loop {
            let (view, snapshot) = client.attach(run, 0).await.unwrap();
            view.detach().await.unwrap();
            let actual = replay_bytes(&snapshot.replay.chunks);
            if actual.len() >= expected.len() {
                assert_eq!(actual, expected);
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

async fn start_daemon(socket: &std::path::Path) -> (PrivateDaemon, Client) {
    let binary = std::env::var_os("CTXMUX_INPUT_RANGE_DAEMON")
        .unwrap_or_else(|| env!("CARGO_BIN_EXE_ctxmuxd").into());
    let daemon = PrivateDaemon(
        Command::new(&binary)
            .arg("--socket")
            .arg(socket)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap(),
    );
    let first = Client::new(socket.to_path_buf());
    timeout(Duration::from_secs(10), async {
        loop {
            if first.runtime_info().await.is_ok() {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    (daemon, first)
}
