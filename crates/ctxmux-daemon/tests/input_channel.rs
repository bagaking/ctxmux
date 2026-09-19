//! Public Rust input-only consumers exercise the existing native command owner.
use ctxmux_client::{Client, ClientError};
use ctxmux_protocol::{CommandDisposition, ErrorCode, RunId, RunSpec, TerminalSize};
use std::{
    collections::BTreeMap,
    process::{Child, Command, Stdio},
    time::Duration,
};
use tempfile::TempDir;
use tokio::time::{sleep, timeout};

struct Daemon {
    child: Child,
    directory: TempDir,
    client: Client,
}
impl Daemon {
    async fn start(limits: &str) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let socket = directory.path().join("r.sock");
        let child = Command::new(env!("CARGO_BIN_EXE_ctxmuxd"))
            .arg("--socket")
            .arg(&socket)
            .arg("--resource-limits")
            .arg(limits)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap();
        let client = Client::new(socket);
        timeout(Duration::from_secs(10), async {
            while client.runtime_info().await.is_err() {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        Self {
            child,
            directory,
            client,
        }
    }
    async fn run(&self, script: &str) -> RunId {
        self.client
            .start(RunSpec {
                program: "/bin/sh".into(),
                args: vec!["-c".into(), script.into()],
                cwd: Some(self.directory.path().to_string_lossy().into_owned()),
                env: BTreeMap::new(),
                initial_size: TerminalSize::default(),
                declared_inputs: vec![],
                terminal_replies: None,
            })
            .await
            .unwrap()
            .id
    }
    async fn stop(&self, id: RunId) {
        self.client
            .stop(self.client.prepare_stop(id).await.unwrap())
            .await
            .unwrap();
    }
}
impl Drop for Daemon {
    fn drop(&mut self) {
        if self.child.try_wait().unwrap().is_none() {
            let status = Command::new("kill")
                .args(["-INT", &self.child.id().to_string()])
                .status()
                .unwrap();
            assert!(status.success());
            self.child.wait().unwrap();
        }
    }
}

#[tokio::test]
async fn input_channel_public_rust_preserves_target_and_retires_without_output() {
    let daemon = Daemon::start("{}").await;
    let run = daemon.run("read first; read second").await;
    let input = daemon.client.open_input(run).await.unwrap();
    assert_eq!(input.snapshot().id, run);
    assert_eq!(input.snapshot().attachments, 0);
    assert_eq!(
        input.runtime().capabilities.get("native.input_channel"),
        Some(&1)
    );
    assert_eq!(
        input
            .wait_writable(usize::MAX)
            .await
            .unwrap_err()
            .control_disposition(),
        Some(CommandDisposition::NotApplied)
    );
    input.wait_writable(2).await.unwrap();
    let (first, second) = tokio::join!(input.input(b"a\n".to_vec()), input.input(b"b\n".to_vec()));
    let first = first.unwrap();
    let second = second.unwrap();
    assert_eq!(
        (
            first.command_id.get(),
            first.receipt.range.start_byte,
            first.receipt.range.end_byte
        ),
        (1, 0, 2)
    );
    assert_eq!(
        (
            second.command_id.get(),
            second.receipt.range.start_byte,
            second.receipt.range.end_byte
        ),
        (2, 2, 4)
    );
    timeout(Duration::from_secs(5), input.closed())
        .await
        .expect("original cold terminal notification closes input wire");
    assert_eq!(
        input
            .input(vec![1])
            .await
            .unwrap_err()
            .control_disposition(),
        Some(CommandDisposition::NotApplied)
    );
    let live = daemon.run("read line").await;
    let closed = daemon.client.open_input(live).await.unwrap();
    closed.close();
    closed.closed().await;
    assert!(daemon.client.status(live).await.unwrap().state.is_running());
    daemon.stop(live).await;
}

#[tokio::test]
async fn input_channel_keeps_native_queue_refusal_not_applied_without_replay() {
    let daemon = Daemon::start(r#"{"input_queue_commands":1}"#).await;
    let run = daemon.run("stty raw -echo; printf READY; sleep 30").await;
    timeout(Duration::from_secs(5), async {
        while daemon.client.status(run).await.unwrap().latest_output_bytes < 5 {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let input = daemon.client.open_input(run).await.unwrap();
    let first = input.input(vec![b'x'; 65536]);
    tokio::pin!(first);
    let second = async {
        timeout(Duration::from_secs(5), async {
            loop {
                let status = daemon.client.status(run).await.unwrap();
                let service = status.native_service.unwrap();
                if service.input.unsettled_commands == 1 && service.input.active_confirmed_bytes > 0
                {
                    break;
                }
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        let error = input.input(vec![b'y']).await.unwrap_err();
        assert!(
            matches!(error, ClientError::ControlRejected { failure } if failure.disposition == CommandDisposition::NotApplied && failure.error.code == ErrorCode::ControlBackpressure)
        );
        assert!(daemon.client.status(run).await.unwrap().state.is_running());
        daemon.stop(run).await;
    };
    let (original, ()) = tokio::join!(&mut first, second);
    assert_eq!(
        original.unwrap_err().control_disposition(),
        Some(CommandDisposition::Unknown)
    );
    timeout(Duration::from_secs(5), input.closed())
        .await
        .unwrap();
}
