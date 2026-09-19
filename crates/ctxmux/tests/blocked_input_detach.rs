//! A disposable CLI view must leave a blocked Run without fabricating its input result.
use ctxmux_client::{Client, ClientError};
use ctxmux_protocol::{CommandDisposition, RunId, RunSpec, RunState, TerminalSize};
use portable_pty::{Child, CommandBuilder, PtyPair, PtySize, native_pty_system};
use std::{
    collections::BTreeMap,
    io::{Read, Write},
    path::Path,
    sync::{Arc, Mutex},
    thread,
    time::{Duration, Instant},
};

type Observed = Arc<Mutex<Vec<u8>>>;

fn cli_pty() -> (PtyPair, Observed, thread::JoinHandle<()>) {
    let pair = native_pty_system()
        .openpty(PtySize {
            rows: 24,
            cols: 80,
            pixel_width: 0,
            pixel_height: 0,
        })
        .unwrap();
    let mut reader = pair.master.try_clone_reader().unwrap();
    let observed = Arc::new(Mutex::new(Vec::new()));
    let bytes = Arc::clone(&observed);
    let task = thread::spawn(move || {
        let mut buffer = [0; 4096];
        loop {
            match reader.read(&mut buffer) {
                Ok(0) | Err(_) => return,
                Ok(count) => bytes.lock().unwrap().extend_from_slice(&buffer[..count]),
            }
        }
    });
    (pair, observed, task)
}

fn paused_raw_spec() -> RunSpec {
    python_spec(concat!(
        "import os,termios,signal\n",
        "a=termios.tcgetattr(0);a[3]&=~(termios.ICANON|termios.ECHO)\n",
        "termios.tcsetattr(0,termios.TCSANOW,a)\n",
        "os.write(1,b'WAIT')\n",
        "while True: signal.pause()\n",
    ))
}

fn python_spec(script: &str) -> RunSpec {
    RunSpec {
        program: "/usr/bin/python3".to_owned(),
        args: vec!["-u".to_owned(), "-c".to_owned(), script.to_owned()],
        cwd: None,
        env: BTreeMap::new(),
        initial_size: TerminalSize { rows: 24, cols: 80 },
        declared_inputs: Vec::new(),
        terminal_replies: None,
    }
}

async fn wait_input(client: &Client, id: RunId, commands: usize) {
    let result = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let service = client.status(id).await.unwrap().native_service.unwrap();
            if service.input.write_blocked && service.input.unsettled_commands >= commands {
                assert!(service.input.active_confirmed_bytes > 0);
                return;
            }
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert!(
        result.is_ok(),
        "expected {commands} pending inputs; actual status: {:?}",
        client.status(id).await
    );
}

async fn wait_ready(client: &Client, id: RunId) {
    tokio::time::timeout(Duration::from_secs(5), async {
        let (view, snapshot) = client.attach(id, 0).await.unwrap();
        let mut bytes = ctxmux_client::replay_bytes(&snapshot.replay.chunks);
        while bytes.len() < b"WAIT".len() {
            match view.next_event().await.unwrap().unwrap() {
                ctxmux_protocol::RunEvent::Output { chunk, .. } => {
                    bytes.extend_from_slice(&chunk.data);
                }
                ctxmux_protocol::RunEvent::ServiceChanged { .. }
                | ctxmux_protocol::RunEvent::Resized { .. } => {}
                event => panic!("child output ended before WAIT: {event:?}"),
            }
        }
        assert_eq!(bytes, b"WAIT");
        view.detach().await.unwrap();
    })
    .await
    .expect("real child has disabled canonical input and echo before the workload");
}

fn wait_cli(child: &mut dyn Child) -> Option<portable_pty::ExitStatus> {
    let until = Instant::now() + Duration::from_secs(5);
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            return Some(status);
        }
        if Instant::now() >= until {
            return None;
        }
        thread::sleep(Duration::from_millis(10));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn controlling_pty_detach_exposes_unconfirmed_input_without_waiting_for_blocked_run() {
    check_blocked_exit(BlockedInputWorkload::Single, ViewExit::Detach).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn controlling_pty_detach_reports_all_seventeen_paced_input_bytes() {
    check_blocked_exit(BlockedInputWorkload::Paced, ViewExit::Detach).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn controlling_pty_detach_preserves_input_disposition_at_local_saturation() {
    check_blocked_exit(BlockedInputWorkload::Saturated, ViewExit::Detach).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn controlling_pty_disconnect_preserves_the_error_and_all_seventeen_unsent_bytes() {
    check_blocked_exit(BlockedInputWorkload::Paced, ViewExit::Disconnect).await;
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ViewExit {
    Detach,
    Disconnect,
}

// Bridge both readiness and attach so dropping the relay interrupts just
// this CLI view. The Run, its original writer and the inspection client stay live.
fn forward_view(path: &Path, upstream: &Path) -> tokio::task::JoinHandle<()> {
    let listener = tokio::net::UnixListener::bind(path).unwrap();
    let upstream = upstream.to_path_buf();
    tokio::spawn(async move {
        let mut links = tokio::task::JoinSet::new();
        loop {
            let (mut view, _) = listener.accept().await.unwrap();
            let mut original = tokio::net::UnixStream::connect(&upstream).await.unwrap();
            links.spawn(async move {
                let _ = tokio::io::copy_bidirectional(&mut view, &mut original).await;
            });
        }
    })
}

enum BlockedInputWorkload {
    Single,
    Paced,
    Saturated,
}

async fn write_blocked_workload(
    workload: BlockedInputWorkload,
    writer: &mut dyn Write,
) -> (usize, usize) {
    match workload {
        BlockedInputWorkload::Single => (0, 0),
        BlockedInputWorkload::Paced => {
            for _ in 0..17 {
                writer.write_all(b"p").unwrap();
                writer.flush().unwrap();
                tokio::time::sleep(Duration::from_millis(30)).await;
            }
            (17, 0)
        }
        BlockedInputWorkload::Saturated => {
            let buffered = 16 * 1025;
            let rejected = 257;
            writer.write_all(&vec![b'p'; buffered + rejected]).unwrap();
            writer.flush().unwrap();
            (buffered, rejected)
        }
    }
}

async fn check_blocked_exit(workload: BlockedInputWorkload, exit: ViewExit) {
    let directory = tempfile::tempdir().unwrap();
    let socket = directory.path().join("ctxmux.sock");
    let server = tokio::spawn(ctxmux_daemon::serve(socket.clone()));
    let client = Client::new(&socket);
    tokio::time::timeout(Duration::from_secs(5), async {
        while client.ping().await.is_err() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let runtime = client.runtime_info().await.unwrap();
    let run = client.start(paused_raw_spec()).await.unwrap();
    wait_ready(&client, run.id).await;
    let blocked_client = client.clone();
    let blocked =
        tokio::spawn(async move { blocked_client.input(run.id, vec![b'a'; 256 * 1024]).await });
    wait_input(&client, run.id, 1).await;
    let (pair, observed, reader) = cli_pty();
    let baseline = pair.master.get_termios().unwrap();
    let mut writer = pair.master.take_writer().unwrap();
    let mut command = CommandBuilder::new(env!("CARGO_BIN_EXE_ctxmux"));
    command.arg("--socket");
    let view = directory.path().join("view.sock");
    let relay = (exit == ViewExit::Disconnect).then(|| forward_view(&view, &socket));
    command.arg(if relay.is_some() { &view } else { &socket });
    command.arg("attach");
    command.arg(run.id.to_string());
    let mut cli = pair.slave.spawn_command(command).unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while pair.master.get_termios().unwrap() == baseline {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    writer.write_all(b"x").unwrap();
    writer.flush().unwrap();
    wait_input(&client, run.id, 2).await;
    let (buffered, rejected) = write_blocked_workload(workload, writer.as_mut()).await;
    if let Some(relay) = relay {
        relay.abort();
        assert!(relay.await.unwrap_err().is_cancelled());
    } else {
        writer.write_all(&[2]).unwrap();
        writer.flush().unwrap();
        tokio::time::sleep(Duration::from_millis(30)).await;
        writer.write_all(b"d").unwrap();
        writer.flush().unwrap();
    }
    let detached = wait_cli(&mut *cli);
    let alive = client.status(run.id).await.unwrap();
    assert_eq!(alive.pid, run.pid);
    assert_eq!(alive.state, RunState::Running);
    assert_eq!(client.runtime_info().await.unwrap(), runtime);
    let stop = client.prepare_stop(run.id).await.unwrap();
    client.stop(stop).await.unwrap();
    let original = tokio::time::timeout(Duration::from_secs(5), blocked)
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(original, Err(ClientError::ControlRejected { failure })
        if failure.disposition == CommandDisposition::Unknown && failure.confirmed_input_bytes.is_some_and(|prefix| prefix > 0))
    );
    if detached.is_none() {
        let _ = wait_cli(&mut *cli);
    }
    let status = detached.expect("CLI must exit before Stop releases the blocked input");
    assert_eq!(status.success(), exit == ViewExit::Detach);
    assert_eq!(pair.master.get_termios().unwrap(), baseline);
    drop(writer);
    drop(pair.slave);
    drop(pair.master);
    reader.join().unwrap();
    let output = String::from_utf8_lossy(&observed.lock().unwrap()).into_owned();
    if exit == ViewExit::Disconnect {
        // Either the pending command or the event stream may observe EOF first.
        assert!(
            output.contains("the attachment transport terminated")
                || output.contains("ctxmux daemon closed the connection"),
            "the transport error must survive input reporting: {output:?}"
        );
    }
    assert_detach_report(&output, buffered, rejected);
    server.abort();
    let _ = server.await;
}

fn assert_detach_report(output: &str, buffered: usize, rejected: usize) {
    assert_eq!(
        output.matches("unconfirmed input result").count(),
        1,
        "{output:?}"
    );
    assert_eq!(
        output.contains("locally buffered input bytes were not sent"),
        buffered != 0,
        "{output:?}",
    );
    if buffered != 0 {
        assert!(
            output.contains(&format!(
                "ctxmux: {buffered} locally buffered input bytes were not sent (not_applied)"
            )),
            "{output:?}",
        );
    }
    assert_eq!(
        output.contains("input bytes were rejected locally"),
        rejected != 0,
        "{output:?}",
    );
    if rejected != 0 {
        assert!(
            output.contains(&format!("ctxmux: {rejected} input bytes were rejected locally after the input buffer filled (not_applied)")),
            "{output:?}",
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn controlling_pty_large_healthy_paste_waits_for_room_without_losing_bytes() {
    let directory = tempfile::tempdir().unwrap();
    let socket = directory.path().join("ctxmux.sock");
    let server = tokio::spawn(ctxmux_daemon::serve(socket.clone()));
    let client = Client::new(&socket);
    tokio::time::timeout(Duration::from_secs(5), async {
        while client.ping().await.is_err() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    // The workload crosses the entire local queue repeatedly while the
    // original PTY drains. Check every byte at the child rather than counting
    // CLI writes that may still be held in either terminal.
    let paste_bytes = 256 * 1024;
    let script = format!(
        concat!(
            "import os,time,tty\n",
            "tty.setraw(0)\n",
            "os.write(1,b'WAIT')\n",
            "remaining={}\n",
            "while remaining:\n",
            " data=os.read(0,min(1024,remaining))\n",
            " assert data and data == b'p'*len(data)\n",
            " remaining-=len(data)\n",
            " time.sleep(.005)\n",
            "os.write(1,b'PASTED')\n",
        ),
        paste_bytes
    );
    let run = client.start(python_spec(&script)).await.unwrap();
    wait_ready(&client, run.id).await;
    let (pair, observed, reader) = cli_pty();
    let baseline = pair.master.get_termios().unwrap();
    let mut writer = pair.master.take_writer().unwrap();
    let mut command = CommandBuilder::new(env!("CARGO_BIN_EXE_ctxmux"));
    command.args([
        "--socket",
        socket.to_str().unwrap(),
        "attach",
        &run.id.to_string(),
    ]);
    let mut cli = pair.slave.spawn_command(command).unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while pair.master.get_termios().unwrap() == baseline {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let mut paste = tokio::task::spawn_blocking(move || {
        let written = writer.write_all(&vec![b'p'; paste_bytes]);
        (writer, written)
    });
    let written = tokio::time::timeout(Duration::from_secs(10), &mut paste).await;
    let finished = wait_cli(&mut *cli);
    if finished.is_none() {
        cli.kill().unwrap();
        cli.wait().unwrap();
    }
    let restored = pair.master.get_termios().unwrap();
    drop(pair.slave);
    drop(pair.master);
    reader.join().unwrap();
    // The controlling PTY writer's Drop sends newline and VEOF. Keep that
    // fixture input out of the measured paste and let the real reader exit.
    let (writer, written) = written
        .expect("healthy paste releases queue credit")
        .unwrap();
    written.unwrap();
    drop(writer);
    assert!(
        finished
            .expect("the original reader receives the full paste")
            .success()
    );
    assert_eq!(restored, baseline);
    let output = String::from_utf8_lossy(&observed.lock().unwrap()).into_owned();
    assert!(output.contains("PASTED"), "{output:?}");
    assert!(!output.contains("local input buffer filled"), "{output:?}");
    assert!(
        !output.contains("input bytes were rejected locally"),
        "{output:?}"
    );
    let state = client.status(run.id).await.unwrap();
    assert_eq!(state.applied_input_bytes, Some(paste_bytes as u64));
    assert!(matches!(state.state, RunState::Exited { code: 0, .. }));
    server.abort();
    let _ = server.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn atomic_data_and_detach_never_silently_discard_locally_queued_input() {
    let directory = tempfile::tempdir().unwrap();
    let socket = directory.path().join("ctxmux.sock");
    let server = tokio::spawn(ctxmux_daemon::serve(socket.clone()));
    let client = Client::new(&socket);
    tokio::time::timeout(Duration::from_secs(5), async {
        while client.ping().await.is_err() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let runtime = client.runtime_info().await.unwrap();
    let run = client.start(paused_raw_spec()).await.unwrap();
    wait_ready(&client, run.id).await;
    let mut failures = Vec::new();
    for trial in 0..16 {
        let before = client
            .status(run.id)
            .await
            .unwrap()
            .native_service
            .unwrap()
            .input
            .completed_input_bytes
            .unwrap();
        let (pair, observed, reader) = cli_pty();
        let baseline = pair.master.get_termios().unwrap();
        let mut writer = pair.master.take_writer().unwrap();
        let mut command = CommandBuilder::new(env!("CARGO_BIN_EXE_ctxmux"));
        command.arg("--socket");
        command.arg(&socket);
        command.arg("attach");
        command.arg(run.id.to_string());
        let mut cli = pair.slave.spawn_command(command).unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while pair.master.get_termios().unwrap() == baseline {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        writer.write_all(b"x\x02d").unwrap();
        writer.flush().unwrap();
        let detached = wait_cli(&mut *cli);
        assert!(
            detached
                .expect("atomic detach exits within original deadline")
                .success()
        );
        let current = client.status(run.id).await.unwrap();
        let after = current
            .native_service
            .unwrap()
            .input
            .completed_input_bytes
            .unwrap();
        assert_eq!(current.pid, run.pid);
        assert_eq!(client.runtime_info().await.unwrap(), runtime);
        assert_eq!(pair.master.get_termios().unwrap(), baseline);
        drop(writer);
        drop(pair.slave);
        drop(pair.master);
        reader.join().unwrap();
        let text = String::from_utf8_lossy(&observed.lock().unwrap()).into_owned();
        if after != before + 1
            && !text.contains("unconfirmed input result")
            && !text.contains("1 locally buffered input bytes were not sent (not_applied)")
        {
            failures.push(format!(
                "trial {trial}: no confirmed byte or truthful input result: {text:?}"
            ));
        }
        if text.contains("1 locally buffered input bytes were not sent (not_applied)")
            && after != before
        {
            failures.push(format!(
                "trial {trial}: unsubmitted local bytes were confirmed"
            ));
        }
    }
    let stop = client.prepare_stop(run.id).await.unwrap();
    client.stop(stop).await.unwrap();
    server.abort();
    let _ = server.await;
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}
