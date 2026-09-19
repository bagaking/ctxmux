use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    process::Command,
    time::Duration,
};

use ctxmux_client::Client;
use ctxmux_protocol::{DaemonInstanceId, RunSpec, TerminalSize};
use ctxmux_test_support::scaled;

/// Budget for one daemon activation or Run observation to arrive. Scaled by
/// `CTXMUX_TEST_TIME_SCALE` so a contended machine does not fail readiness that
/// a correct daemon would meet when the host is idle.
fn deadline() -> Duration {
    scaled(Duration::from_secs(15))
}

struct SpawnedSocket {
    socket: PathBuf,
}

impl Drop for SpawnedSocket {
    fn drop(&mut self) {
        terminate_daemon_for_socket(&self.socket);
    }
}

fn ctxmux_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_ctxmux"))
}

fn ctxmuxd_bin() -> PathBuf {
    let path = ctxmux_bin().with_file_name("ctxmuxd");
    assert!(
        path.is_file(),
        "ctxmuxd must be built next to ctxmux at {}",
        path.display()
    );
    path
}

fn terminate_daemon_for_socket(socket: &Path) {
    let pattern = format!("ctxmuxd --socket {}", socket.display());
    let Ok(output) = Command::new("pgrep").arg("-f").arg(&pattern).output() else {
        return;
    };
    for pid in String::from_utf8_lossy(&output.stdout).split_whitespace() {
        let _ = Command::new("kill").arg("-TERM").arg(pid).status();
    }
}

fn ping(socket: &Path) -> std::process::Output {
    let _ = ctxmuxd_bin();
    Command::new(ctxmux_bin())
        .arg("--socket")
        .arg(socket)
        .arg("ping")
        .env_remove("CTXMUX_SOCKET")
        .output()
        .expect("run ctxmux ping")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ping_starts_a_sibling_daemon_when_nothing_is_listening() {
    let directory = tempfile::tempdir().expect("create auto-start fixture directory");
    let socket = directory.path().join("ctxmux.sock");
    let _guard = SpawnedSocket {
        socket: socket.clone(),
    };
    assert!(
        !socket.exists(),
        "auto-start fixture must not pre-create the socket"
    );

    let output = ping(&socket);
    assert!(
        output.status.success(),
        "ctxmux ping should start ctxmuxd: status={:?} stdout={} stderr={}",
        output.status.code(),
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&output.stdout).trim(), "ok");

    Client::new(&socket)
        .ping()
        .await
        .expect("spawned ctxmuxd should still answer after the CLI exits");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ping_reuses_an_already_listening_daemon() {
    let directory = tempfile::tempdir().expect("create reuse fixture directory");
    let socket = directory.path().join("ctxmux.sock");
    let server = tokio::spawn(ctxmux_daemon::serve(socket.clone()));
    let client = Client::new(&socket);
    let instance = tokio::time::timeout(deadline(), async {
        loop {
            if let Ok(instance) = client.daemon_instance().await {
                return instance;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("in-process daemon accepts connections");

    let output = ping(&socket);
    assert!(
        output.status.success(),
        "ctxmux ping against a live daemon failed: stderr={}",
        String::from_utf8_lossy(&output.stderr)
    );

    let after: DaemonInstanceId = client
        .daemon_instance()
        .await
        .expect("live daemon remains reachable");
    assert_eq!(
        instance, after,
        "CLI ping must reuse the listening daemon instead of replacing it"
    );

    server.abort();
    let _ = server.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stop_replays_a_caller_retained_operation_and_prints_its_disposition() {
    let directory = tempfile::tempdir().expect("create recoverable Stop CLI fixture");
    let socket = directory.path().join("ctxmux.sock");
    let marker = directory.path().join("stop-marker");
    let server = tokio::spawn(ctxmux_daemon::serve(socket.clone()));
    let client = Client::new(&socket);
    let daemon_instance = tokio::time::timeout(deadline(), async {
        loop {
            if let Ok(instance) = client.daemon_instance().await {
                return instance;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("in-process daemon accepts recoverable Stop connections");
    let run = client
        .start(RunSpec {
            program: "/bin/sh".to_owned(),
            args: vec![
                "-c".to_owned(),
                concat!(
                    "trap 'printf \"stop\\n\" >> \"$1\"; exit 0' TERM; ",
                    "printf 'ready\\n' > \"$1\"; ",
                    "while IFS= read -r _line; do :; done"
                )
                .to_owned(),
                "ctxmux-cli-recoverable-stop".to_owned(),
                marker.to_string_lossy().into_owned(),
            ],
            cwd: Some(directory.path().to_string_lossy().into_owned()),
            env: BTreeMap::new(),
            initial_size: TerminalSize::default(),
            declared_inputs: Vec::new(),
            terminal_replies: None,
        })
        .await
        .expect("start CLI recoverable Stop fixture");
    tokio::time::timeout(deadline(), async {
        loop {
            if std::fs::read_to_string(&marker).is_ok_and(|value| value == "ready\n") {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("fixture installs its TERM trap");

    let incomplete = Command::new(ctxmux_bin())
        .arg("--socket")
        .arg(&socket)
        .args(["stop", "--operation-key", "cli-retained-stop"])
        .arg(run.id.to_string())
        .output()
        .expect("run incomplete recoverable Stop CLI command");
    assert!(!incomplete.status.success());
    assert!(String::from_utf8_lossy(&incomplete.stderr).contains("must be supplied together"));

    for attempt in 1..=2 {
        let output = Command::new(ctxmux_bin())
            .arg("--socket")
            .arg(&socket)
            .args(["stop", "--daemon-instance"])
            .arg(daemon_instance.to_string())
            .args(["--operation-key", "cli-retained-stop"])
            .arg(run.id.to_string())
            .output()
            .expect("run retained recoverable Stop CLI command");
        assert!(
            output.status.success(),
            "recoverable Stop attempt {attempt} failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(
            String::from_utf8_lossy(&output.stdout).contains("stop=graceful"),
            "recoverable Stop attempt {attempt} omitted disposition: {}",
            String::from_utf8_lossy(&output.stdout)
        );
    }
    assert_eq!(
        std::fs::read_to_string(&marker).expect("read CLI Stop marker"),
        "ready\nstop\n"
    );

    server.abort();
    let _ = server.await;
}

#[test]
fn unknown_command_does_not_start_a_daemon() {
    let directory = tempfile::tempdir().expect("create unknown-command fixture directory");
    let socket = directory.path().join("ctxmux.sock");
    let output = Command::new(ctxmux_bin())
        .arg("--socket")
        .arg(&socket)
        .arg("nope")
        .env_remove("CTXMUX_SOCKET")
        .output()
        .expect("run ctxmux with an unknown command");
    assert!(
        !output.status.success(),
        "unknown command should fail: stdout={}",
        String::from_utf8_lossy(&output.stdout)
    );
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("unknown command"),
        "stderr={}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(!socket.exists(), "unknown commands must not spawn ctxmuxd");
}

#[test]
fn version_does_not_start_a_daemon() {
    let directory = tempfile::tempdir().expect("create version fixture directory");
    let socket = directory.path().join("ctxmux.sock");
    let output = Command::new(ctxmux_bin())
        .env("CTXMUX_SOCKET", &socket)
        .arg("--version")
        .output()
        .expect("run ctxmux --version");
    assert!(
        output.status.success(),
        "ctxmux --version failed: stderr={}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        !socket.exists(),
        "--version must not spawn ctxmuxd or create the socket"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ping_uses_the_runtime_dir_default_when_no_socket_is_supplied() {
    let runtime = tempfile::tempdir().expect("create runtime-dir fixture");
    let socket = runtime.path().join("ctxmux").join("ctxmux.sock");
    let _guard = SpawnedSocket {
        socket: socket.clone(),
    };

    let output = Command::new(ctxmux_bin())
        .env("XDG_RUNTIME_DIR", runtime.path())
        .env_remove("CTXMUX_SOCKET")
        .arg("ping")
        .output()
        .expect("run ctxmux ping with default socket");
    assert!(
        output.status.success(),
        "default-socket ping failed: status={:?} stdout={} stderr={}",
        output.status.code(),
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&output.stdout).trim(), "ok");
    assert!(
        socket.exists(),
        "CLI should publish the default runtime-dir socket"
    );

    Client::new(&socket)
        .ping()
        .await
        .expect("default-socket daemon should remain reachable");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn closed_cli_listing_pipe_exits_cleanly_and_preserves_the_run() {
    use std::os::{fd::OwnedFd, unix::net::UnixStream};
    use std::process::Stdio;
    let directory = tempfile::tempdir().unwrap();
    let socket = directory.path().join("ctxmux.sock");
    let server = tokio::spawn(ctxmux_daemon::serve(socket.clone()));
    let client = Client::new(&socket);
    tokio::time::timeout(deadline(), async {
        while client.ping().await.is_err() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let run = client
        .start(RunSpec {
            program: "/bin/cat".to_owned(),
            args: vec![],
            cwd: None,
            env: BTreeMap::new(),
            initial_size: TerminalSize::default(),
            declared_inputs: Vec::new(),
            terminal_replies: None,
        })
        .await
        .unwrap();
    let (reader, writer) = UnixStream::pair().unwrap();
    drop(reader); // No reader exists before the CLI can issue its first write.
    let writer: OwnedFd = writer.into();
    let output = Command::new(ctxmux_bin())
        .arg("--socket")
        .arg(&socket)
        .arg("list")
        .stdout(Stdio::from(writer))
        .stderr(Stdio::piped())
        .output()
        .unwrap();
    let status = client.status(run.id).await.unwrap();
    client.stop_once(run.id).await.unwrap();
    server.abort();
    let _ = server.await;
    assert!(
        output.status.success(),
        "closed listing pipe: {:?}, {}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        output.stderr.is_empty(),
        "normal consumer closure emitted an error"
    );
    assert!(
        status.state.is_running(),
        "CLI stdout closure terminated the Run"
    );
    assert_eq!(status.pid, run.pid);
}

#[test]
fn creation_observation_never_activates_an_absent_explicit_endpoint() {
    let directory = tempfile::tempdir().unwrap();
    let socket = directory.path().join("observe.sock");
    let _guard = SpawnedSocket {
        socket: socket.clone(),
    };
    let result = Command::new(ctxmux_bin())
        .args(["--socket"])
        .arg(&socket)
        .args(["creation", "original-key"])
        .env_remove("CTXMUX_SOCKET")
        .output()
        .unwrap();
    assert!(!result.status.success());
    assert!(
        !socket.exists(),
        "a read-only key lookup must not create a listener"
    );
}

#[test]
fn creation_observation_requires_an_explicit_endpoint_without_activation() {
    let directory = tempfile::tempdir().unwrap();
    let _guard = SpawnedSocket {
        socket: directory.path().join("ctxmux/ctxmux.sock"),
    };
    let result = Command::new(ctxmux_bin())
        .args(["creation", "original-key"])
        .env_remove("CTXMUX_SOCKET")
        .env("XDG_RUNTIME_DIR", directory.path())
        .output()
        .unwrap();
    assert!(!result.status.success());
    assert!(String::from_utf8_lossy(&result.stderr).contains("explicit"));
    assert!(!directory.path().join("ctxmux/ctxmux.sock").exists());
}
