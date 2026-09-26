//! Actual public attachment through a private native PTY, not an emulator-only gate.
use ctxmux_client::{Client, replay_bytes};
use ctxmux_protocol::{
    AppliedInputRange, AttachedSnapshot, RunEvent, RunId, RunInfo, RunSpec, TerminalContinuation,
    TerminalDefaultColors, TerminalReadPosition, TerminalReplyOutcome, TerminalReplyProfile,
    TerminalReplyReceipt, TerminalSize,
};
use futures_util::future::join_all;
use std::{
    collections::BTreeMap,
    io::{BufRead, BufReader},
    process::{Child, Command, Stdio},
    sync::{Arc, Mutex},
    time::Duration,
};
use tempfile::TempDir;
use tokio::time::{sleep, timeout};

struct Daemon {
    child: Child,
    directory: TempDir,
    client: Client,
    logs: Arc<Mutex<Vec<String>>>,
}
impl Daemon {
    async fn new(persistent: bool) -> Self {
        Self::with_resources(persistent, None).await
    }

    async fn with_resources(persistent: bool, resources: Option<&str>) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let socket = directory.path().join("ctxmux.sock");
        let mut command = Command::new(env!("CARGO_BIN_EXE_ctxmuxd"));
        command.arg("--socket").arg(&socket);
        if let Some(resources) = resources {
            command.arg("--resource-limits").arg(resources);
        }
        if persistent {
            command
                .arg("--state-dir")
                .arg(directory.path().join("state"));
        }
        let mut child = command
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let stderr = child.stderr.take().unwrap();
        let logs = Arc::new(Mutex::new(Vec::new()));
        let captured = Arc::clone(&logs);
        std::thread::spawn(move || {
            for line in BufReader::new(stderr).lines() {
                captured.lock().unwrap().push(line.unwrap());
            }
        });
        let mut result = Self {
            child,
            directory,
            client: Client::new(socket),
            logs,
        };
        let mut last_error = None;
        let startup = timeout(Duration::from_secs(5), async {
            loop {
                match result.client.list().await {
                    Ok(_) => break,
                    Err(error) => last_error = Some(error),
                }
                if let Some(status) = result.child.try_wait().expect("poll owned daemon") {
                    panic!(
                        "owned daemon exited before readiness: {status}; last request: {last_error:?}; stderr: {:?}",
                        result.logs.lock().unwrap()
                    );
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
        assert!(
            startup.is_ok(),
            "original five-second readiness deadline expired; owned pid {}; exit {:?}; socket exists {}; last request {last_error:?}; stderr {:?}",
            result.child.id(),
            result
                .child
                .try_wait()
                .expect("poll owned daemon after deadline"),
            result.client.socket_path().exists(),
            result.logs.lock().unwrap()
        );
        result
    }
    async fn wait_log(&self, needle: &str) {
        self.wait_log_count(needle, 1).await;
    }
    async fn wait_log_count(&self, needle: &str, count: usize) {
        timeout(Duration::from_secs(10), async {
            loop {
                if self
                    .logs
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|line| line.contains(needle))
                    .count()
                    >= count
                {
                    return;
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
    }
    fn sighup(&self) {
        assert!(
            Command::new("kill")
                .arg("-HUP")
                .arg(self.child.id().to_string())
                .status()
                .unwrap()
                .success()
        );
    }
    async fn stop_run(&self, id: RunId) {
        let operation = self.client.prepare_stop(id).await.unwrap();
        self.client.stop(operation).await.unwrap();
    }
}
impl Drop for Daemon {
    fn drop(&mut self) {
        // Only the subprocess created by this fixture; no global PID lookup.
        if self.child.try_wait().unwrap().is_none() {
            let delivered = Command::new("kill")
                .arg("-INT")
                .arg(self.child.id().to_string())
                .status()
                .unwrap();
            assert!(delivered.success());
            for _ in 0..100 {
                if self.child.try_wait().unwrap().is_some() {
                    return;
                }
                std::thread::sleep(Duration::from_millis(20));
            }
            self.child.kill().unwrap();
            self.child.wait().unwrap();
            panic!("private daemon failed bounded graceful cleanup");
        }
    }
}
fn spec(alternate: bool) -> RunSpec {
    let source = format!(
        r"
import os,termios
attrs=termios.tcgetattr(0);attrs[3]&=~(termios.ICANON|termios.ECHO)
attrs[6][termios.VMIN]=1;attrs[6][termios.VTIME]=0
termios.tcsetattr(0,termios.TCSANOW,attrs)
os.write(1,b''.join(('ROW%03d\r\n'%i).encode() for i in range(30)))
if {alternate}: os.write(1,b'\x1b[?1049h\x1b[?1003h\x1b[?1006h')
os.write(1,b'\x1b[HFRAME'+b'\x1b[1;1Hframe'*450000+b'\x1b[2;1H\x1b[1;2mREADY\x1b[22m')
while True:
 b=os.read(0,1)
 if not b: break
 if b==b'x': os.write(1,b'\x1b[?1049lTAIL')
 if b==b'p': os.write(1,b'\x1b[3;')
 if b==b'z': os.write(1,b'4HZ')
 if b==b'q': break
",
        alternate = if alternate { "True" } else { "False" }
    );
    RunSpec {
        program: "/usr/bin/python3".into(),
        args: vec!["-u".into(), "-c".into(), source],
        cwd: None,
        env: BTreeMap::new(),
        initial_size: TerminalSize { rows: 4, cols: 12 },
        declared_inputs: Vec::new(),
        terminal_replies: None,
    }
}

fn on_demand_reader_spec() -> RunSpec {
    RunSpec {
        program: "/usr/bin/python3".into(),
        args: vec![
            "-u".into(),
            "-c".into(),
            r"
import os,time,tty
tty.setraw(0)
for _ in range(256):
    os.write(1,b'lowercase-stream-')
os.write(1,b'\x1b[5')
time.sleep(.02)
os.write(1,b'n')
reply=bytearray()
while len(reply)<4:
    reply.extend(os.read(0,4-len(reply)))
if bytes(reply)==b'\x1b[0n':
    os.write(1,b'REPLY_SEEN')
manual=bytearray()
while True:
    byte=os.read(0,1)
    if not byte or byte==b'!':
        break
    manual.extend(byte)
os.write(1,b'ECHO:'+manual)
while True:
    time.sleep(1)
"
            .into(),
        ],
        cwd: None,
        env: BTreeMap::new(),
        initial_size: TerminalSize { rows: 24, cols: 80 },
        declared_inputs: Vec::new(),
        terminal_replies: Some(TerminalReplyProfile::NativeDsrDa),
    }
}
async fn wait_ready(client: &Client, id: RunId) {
    timeout(Duration::from_secs(10), async {
        loop {
            let status = client.status(id).await.unwrap();
            if status.latest_output_bytes > 4 * 1024 * 1024 {
                let (view, snapshot) = client.attach_terminal(id, 0).await.unwrap();
                let parser = restore(&snapshot);
                view.detach().await.unwrap();
                if parser.screen().contents().contains("READY") {
                    return;
                }
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}
fn restore(snapshot: &AttachedSnapshot) -> vt100::Parser {
    assert!(
        matches!(&snapshot.terminal, TerminalContinuation::BasicVt { .. }),
        "new byte0 native Run must have a known seed: {:?}",
        snapshot.terminal
    );
    let TerminalContinuation::BasicVt {
        checkpoint,
        resizes,
    } = &snapshot.terminal
    else {
        unreachable!()
    };
    assert_eq!(checkpoint.run_id, snapshot.run.id);
    assert_eq!(
        usize::try_from(checkpoint.restore_bytes).expect("restore bytes fit the fixture host"),
        snapshot.terminal_restore.len()
    );
    // This consumer retention is the original fixture policy, not a Run
    // capacity requirement. Honor temporary restore geometry before live data.
    let history_rows = 10_000;
    let restore_history = checkpoint
        .restore_scrollback_rows
        .map_or(history_rows, |rows| {
            usize::try_from(rows).expect("restore history fits the fixture host")
        });
    let split = usize::try_from(checkpoint.resize_after_restore_bytes)
        .expect("restore boundary fits the fixture host");
    assert!(split <= snapshot.terminal_restore.len());
    let mut parser = vt100::Parser::new(
        checkpoint.restore_size.rows,
        checkpoint.restore_size.cols,
        restore_history,
    );
    parser.process(&snapshot.terminal_restore[..split]);
    assert!(
        parser.is_ground(),
        "prefix ends at a complete restore boundary"
    );
    parser.set_scrollback_limit(history_rows);
    parser.set_size(checkpoint.size.rows, checkpoint.size.cols);
    parser.process(&snapshot.terminal_restore[split..]);
    assert!(
        parser.is_ground(),
        "final suffix ends at a complete restore boundary"
    );
    let mut geometry = resizes.iter().peekable();
    let mut cursor = checkpoint.through_byte;
    for chunk in &snapshot.replay.chunks {
        assert_eq!(chunk.start_byte, cursor);
        while cursor < chunk.end_byte {
            while let Some(resize) = geometry.peek().filter(|r| r.through_byte == cursor) {
                parser.set_size(resize.size.rows, resize.size.cols);
                geometry.next();
            }
            let end = geometry
                .peek()
                .map_or(chunk.end_byte, |r| r.through_byte.min(chunk.end_byte));
            parser.process(
                &chunk.data[usize::try_from(cursor - chunk.start_byte)
                    .expect("replay start fits this chunk")
                    ..usize::try_from(end - chunk.start_byte).expect("replay end fits this chunk")],
            );
            cursor = end;
        }
    }
    for resize in geometry {
        assert_eq!(resize.through_byte, cursor);
        parser.set_size(resize.size.rows, resize.size.cols);
    }
    assert_eq!(cursor, snapshot.replay.latest_output_bytes);
    parser
}
#[tokio::test]
async fn native_normal_history_survives_raw_eviction_and_new_attachment() {
    // The fixture writes beyond 4 MiB. Make eviction independent of the
    // production budget so it cannot turn into an ordinary replay test.
    let resources = serde_json::json!({ "run_output_bytes": 4 * 1024 * 1024 });
    let daemon = Daemon::with_resources(false, Some(&resources.to_string())).await;
    let run = daemon.client.start(spec(false)).await.unwrap();
    wait_ready(&daemon.client, run.id).await;
    let (view, snapshot) = daemon.client.attach_terminal(run.id, 0).await.unwrap();
    assert!(snapshot.run.first_available_byte > 0);
    assert!(
        snapshot.replay.chunks.is_empty(),
        "complete-state attach must not send unrelated old raw bytes"
    );
    let mut parser = restore(&snapshot);
    assert!(!parser.screen().alternate_screen());
    parser.set_scrollback(10_000);
    assert!(
        parser.screen().contents().contains("ROW000"),
        "true retained normal rows missing"
    );
    view.detach().await.unwrap();
    let (raw, raw_snapshot) = daemon.client.attach(run.id, 0).await.unwrap();
    assert_eq!(raw_snapshot.terminal, TerminalContinuation::NotRequested);
    assert!(raw_snapshot.terminal_restore.is_empty());
    assert!(!raw_snapshot.replay.chunks.is_empty());
    assert!(raw_snapshot.replay.truncated);
    raw.detach().await.unwrap();
    assert_eq!(daemon.client.status(run.id).await.unwrap().pid, run.pid);
    daemon.stop_run(run.id).await;
}
#[tokio::test]
async fn long_live_history_restores_the_current_screen_and_continues_the_original_run() {
    const REPAINTS: usize = 1_100_000;
    const REPAINT: &[u8] = b"\x1b[1;1Hsample\x1b[K";
    const VISIBLE: &[u8] = b"\x1b[2;1HCURRENT-SCREEN";
    const CARRY: &[u8] = b"\x1b[3;";
    const REPLY: &[u8] = b"4HZ";
    let output_head = (REPAINT.len() * REPAINTS + VISIBLE.len()) as u64;
    // The original attach exceeded 32 MiB when the embedding consumer sent
    // the same history as both text and Base64. Even the lower bound of
    // those two representations crosses it here.
    assert!(output_head + output_head.div_ceil(3) * 4 > 32 * 1024 * 1024);
    let daemon = Daemon::new(true).await;
    let mut fixture = spec(false);
    fixture.initial_size.cols = 24;
    fixture.args[2] = format!(
        r"
import os,sys,tty
tty.setraw(0)
sys.stdout.buffer.write(b'\x1b[1;1Hsample\x1b[K'*{REPAINTS}+b'\x1b[2;1HCURRENT-SCREEN')
sys.stdout.buffer.flush()
assert os.read(0,1)==b'p'
os.write(1,b'\x1b[3;')
assert os.read(0,1)==b'z'
os.write(1,b'4HZ')
os.read(0,1)
"
    );
    let original = daemon.client.start(fixture).await.unwrap();
    let client = &daemon.client;
    let wait_head = |head| async move {
        timeout(Duration::from_secs(30), async {
            loop {
                let info = client.status(original.id).await.unwrap();
                assert_eq!(info.pid, original.pid);
                if info.latest_output_bytes == head {
                    break;
                }
                assert!(info.latest_output_bytes < head && info.state.is_running());
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("private PTY reaches its declared output boundary");
    };
    wait_head(output_head).await;
    let (first, initial) = client.attach_terminal(original.id, 0).await.unwrap();
    assert_eq!(initial.run.pid, original.pid);
    assert!(initial.replay.chunks.is_empty());
    assert_eq!(initial.replay.latest_output_bytes, output_head);
    assert!(
        restore(&initial)
            .screen()
            .contents()
            .contains("CURRENT-SCREEN")
    );
    first.input(b"p".to_vec()).await.unwrap();
    first.detach().await.unwrap();

    let carry_head = output_head + CARRY.len() as u64;
    wait_head(carry_head).await;
    let (resumed, continuation) = client.attach_terminal(original.id, 0).await.unwrap();
    assert_eq!(continuation.run.pid, original.pid);
    assert_eq!(replay_bytes(&continuation.replay.chunks), CARRY);
    let mut screen = restore(&continuation);
    let receipt = resumed.input(b"z".to_vec()).await.unwrap().receipt;
    assert_eq!(receipt.range.end_byte - receipt.range.start_byte, 1);
    let end = carry_head + REPLY.len() as u64;
    timeout(Duration::from_secs(5), async {
        let mut next = carry_head;
        while next < end {
            if let RunEvent::Output { chunk, .. } = resumed.next_event().await.unwrap().unwrap() {
                assert_eq!(chunk.start_byte, next);
                let start = usize::try_from(next - carry_head).unwrap();
                let limit = usize::try_from(chunk.end_byte - carry_head).unwrap();
                assert_eq!(chunk.data, REPLY[start..limit]);
                screen.process(&chunk.data);
                next = chunk.end_byte;
            }
        }
    })
    .await
    .expect("live output follows the same terminal seed and raw tail");
    assert_eq!(screen.screen().cell(2, 3).unwrap().contents(), "Z");
    resumed.detach().await.unwrap();

    let (reader, snapshot) = client.attach(original.id, 0).await.unwrap();
    assert!(!snapshot.replay.truncated);
    let raw = replay_bytes(&snapshot.replay.chunks);
    let (repeated, suffix) = raw.split_at(REPAINT.len() * REPAINTS);
    assert!(
        repeated
            .chunks_exact(REPAINT.len())
            .all(|row| row == REPAINT)
    );
    assert_eq!(suffix, [VISIBLE, CARRY, REPLY].concat());
    reader.detach().await.unwrap();
    daemon.stop_run(original.id).await;
}

#[tokio::test]
async fn native_alternate_sgr_and_normal_history_survive_new_attachment() {
    let daemon = Daemon::new(false).await;
    let run = daemon.client.start(spec(true)).await.unwrap();
    wait_ready(&daemon.client, run.id).await;
    let (view, snapshot) = daemon.client.attach_terminal(run.id, 0).await.unwrap();
    let mut parser = restore(&snapshot);
    assert!(parser.screen().alternate_screen());
    assert_eq!(
        parser.screen().mouse_protocol_mode(),
        vt100::MouseProtocolMode::AnyMotion
    );
    assert_eq!(
        parser.screen().mouse_protocol_encoding(),
        vt100::MouseProtocolEncoding::Sgr
    );
    assert!(parser.screen().contents().contains("READY"));
    assert!(parser.screen().cell(1, 0).unwrap().faint());
    assert!(parser.screen().cell(1, 0).unwrap().bold());
    let before = daemon.client.status(run.id).await.unwrap();
    let receipt = view.input(b"x".to_vec()).await.unwrap();
    let range = receipt.receipt.range;
    assert_eq!(range.end_byte - range.start_byte, 1);
    timeout(Duration::from_secs(5), async {
        while daemon
            .client
            .status(run.id)
            .await
            .unwrap()
            .latest_output_bytes
            == before.latest_output_bytes
        {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    view.detach().await.unwrap();
    let (next, next_snapshot) = daemon.client.attach_terminal(run.id, 0).await.unwrap();
    parser = restore(&next_snapshot);
    assert!(!parser.screen().alternate_screen());
    parser.set_scrollback(10_000);
    assert!(parser.screen().contents().contains("ROW000"));
    assert_eq!(next_snapshot.run.pid, run.pid);
    next.detach().await.unwrap();
    daemon.stop_run(run.id).await;
}

#[tokio::test]
async fn native_same_byte_resizes_and_partial_control_tail_keep_one_ordered_fence() {
    let daemon = Daemon::new(false).await;
    let run = daemon.client.start(spec(false)).await.unwrap();
    wait_ready(&daemon.client, run.id).await;
    let (view, initial) = daemon.client.attach_terminal(run.id, 0).await.unwrap();
    let fence = initial.replay.latest_output_bytes;
    view.input(b"p".to_vec()).await.unwrap();
    timeout(Duration::from_secs(5), async {
        while daemon
            .client
            .status(run.id)
            .await
            .unwrap()
            .latest_output_bytes
            != fence + 4
        {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    view.resize(TerminalSize { rows: 5, cols: 14 })
        .await
        .unwrap();
    view.resize(TerminalSize { rows: 6, cols: 15 })
        .await
        .unwrap();
    view.detach().await.unwrap();
    let (next, snapshot) = daemon.client.attach_terminal(run.id, 0).await.unwrap();
    let TerminalContinuation::BasicVt {
        checkpoint,
        resizes,
    } = &snapshot.terminal
    else {
        panic!("no complete preceding seed")
    };
    assert_eq!(checkpoint.through_byte, fence);
    assert_eq!(
        snapshot
            .replay
            .chunks
            .iter()
            .flat_map(|c| c.data.iter())
            .copied()
            .collect::<Vec<_>>(),
        b"\x1b[3;"
    );
    assert_eq!(resizes.len(), 2);
    assert_eq!(resizes[0].through_byte, fence + 4);
    assert_eq!(resizes[1].through_byte, fence + 4);
    assert_eq!(resizes[1].resize_revision, resizes[0].resize_revision + 1);
    let mut parser = restore(&snapshot);
    assert_eq!(parser.screen().size(), (6, 15));
    assert!(parser.screen().cell(1, 0).unwrap().faint());
    assert!(
        !parser.is_ground(),
        "partial original CSI must remain carry, not a fake complete seed"
    );
    parser.process(b"4HZ");
    assert!(parser.is_ground());
    assert_eq!(parser.screen().cell(2, 3).unwrap().contents(), "Z");
    next.detach().await.unwrap();
    daemon.stop_run(run.id).await;
}
#[tokio::test]
async fn native_planned_exec_keeps_known_state_same_daemon_pid_child_pty_and_input() {
    let mut daemon = Daemon::new(true).await;
    let run = daemon.client.start(spec(true)).await.unwrap();
    wait_ready(&daemon.client, run.id).await;
    let daemon_pid = daemon.child.id();
    let (old, before) = daemon.client.attach_terminal(run.id, 0).await.unwrap();
    old.resize(TerminalSize { rows: 5, cols: 14 })
        .await
        .unwrap();
    old.resize(TerminalSize { rows: 6, cols: 15 })
        .await
        .unwrap();
    let other = daemon.client.start(seed_pressure_spec()).await.unwrap();
    daemon.sighup();
    daemon
        .wait_log("adopted inherited listener for handoff")
        .await;
    timeout(Duration::from_secs(5), async {
        loop {
            match old.next_event().await {
                Ok(None) | Err(_) => break,
                Ok(Some(_)) => {}
            }
        }
    })
    .await
    .unwrap();
    assert!(daemon.child.try_wait().unwrap().is_none());
    assert_eq!(daemon.child.id(), daemon_pid);
    let (view, after) = daemon.client.attach_terminal(run.id, 0).await.unwrap();
    assert_eq!(after.run.pid, before.run.pid);
    assert_eq!(after.run.id, before.run.id);
    let parser = restore(&after);
    assert_eq!(parser.screen().size(), (6, 15));
    assert!(parser.screen().alternate_screen());
    assert_eq!(
        parser.screen().mouse_protocol_encoding(),
        vt100::MouseProtocolEncoding::Sgr
    );
    assert_eq!(
        parser.screen().mouse_protocol_mode(),
        vt100::MouseProtocolMode::AnyMotion
    );
    assert!(parser.screen().contents().contains("READY"));
    assert!(parser.screen().cell(1, 0).unwrap().faint());
    let (second, second_snapshot) = daemon.client.attach_terminal(other.id, 0).await.unwrap();
    assert_eq!(second_snapshot.run.pid, other.pid);
    let range = second.input(b"z".to_vec()).await.unwrap().receipt.range;
    assert_eq!(range.end_byte - range.start_byte, 1);
    second.detach().await.unwrap();
    let range = view.input(b"x".to_vec()).await.unwrap().receipt.range;
    assert_eq!(range.end_byte - range.start_byte, 1);
    timeout(Duration::from_secs(5), async {
        while daemon
            .client
            .status(run.id)
            .await
            .unwrap()
            .latest_output_bytes
            == after.replay.latest_output_bytes
        {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    view.detach().await.unwrap();
    let (last, final_snapshot) = daemon.client.attach_terminal(run.id, 0).await.unwrap();
    let mut parser = restore(&final_snapshot);
    assert!(!parser.screen().alternate_screen());
    parser.set_scrollback(10_000);
    assert!(parser.screen().contents().contains("ROW000"));
    last.detach().await.unwrap();
    daemon.stop_run(run.id).await;
    daemon.stop_run(other.id).await;
}
#[tokio::test]
async fn planned_exec_keeps_acknowledged_resizes_when_only_disk_retains_the_original_tail() {
    check_retained_resize(None).await;
    check_retained_resize(Some(TerminalReplyProfile::NativeDsrDa)).await;
}

async fn check_output_seam(client: &Client, id: RunId, expected: &[u8]) {
    let early = client.read_output_range(id, 1, 5).await.unwrap();
    assert_eq!(early.chunk.unwrap().data, b"EADY");
    let end = expected.len() as u64;
    let mut from = end - 8;
    let mut saved = Vec::new();
    while from < end {
        let page = client.read_output_range(id, from, end).await.unwrap();
        assert!(!page.truncated);
        let chunk = page.chunk.unwrap();
        from = chunk.end_byte;
        saved.extend(chunk.data);
    }
    assert_eq!(saved, &expected[expected.len() - 8..]);
}

async fn check_retained_resize(profile: Option<TerminalReplyProfile>) {
    let tail = b"\x1b]0;an unfinished title that crosses the short hot window";
    let expected = [b"READY".as_slice(), tail].concat();
    for hot in [expected.len(), b"READY".len()] {
        let limits = serde_json::json!({
            "run_output_bytes": hot, "durable_run_output_bytes": expected.len() + 1
        });
        let daemon = Daemon::with_resources(true, Some(&limits.to_string())).await;
        let client = &daemon.client;
        let mut launch = seed_pressure_spec();
        launch.terminal_replies = profile;
        let run = client.start(launch).await.unwrap();
        let peer = client.start(seed_pressure_spec()).await.unwrap();
        wait_for_committed_output(client, run.id, 5).await;
        let (view, anchor) = client.attach_terminal(run.id, 0).await.unwrap();
        assert_eq!(restore(&anchor).screen().contents(), "READY");
        view.input(tail.to_vec()).await.unwrap();
        wait_for_committed_output(client, run.id, expected.len() as u64).await;
        check_output_seam(client, run.id, &expected).await;
        let size = TerminalSize { rows: 5, cols: 14 };
        view.resize(size).await.unwrap();
        let (check, before) = client.attach(run.id, 0).await.unwrap();
        assert_eq!(before.resize_revision, 1);
        assert_eq!(before.run.current_size, Some(size));
        check.detach().await.unwrap();
        view.detach().await.unwrap();

        daemon.sighup();
        daemon
            .wait_log("adopted inherited listener for handoff")
            .await;
        let (view, after) = client.attach(run.id, 0).await.unwrap();
        assert_eq!(after.run.pid, run.pid);
        assert_eq!(after.run.current_size, Some(size));
        assert_eq!(after.replay.first_available_byte, 0);
        assert!(!after.replay.truncated);
        assert_eq!(original_bytes(&after), expected);
        let (terminal, restored) = client.attach_terminal(run.id, 0).await.unwrap();
        let mut parser = restore(&restored);
        assert_eq!(parser.screen().size(), (size.rows, size.cols));
        assert!(!parser.is_ground());
        parser.process(b"\x07Z");
        assert_eq!(parser.screen().contents(), "READYZ");
        terminal.detach().await.unwrap();
        let next = TerminalSize { rows: 6, cols: 15 };
        view.resize(next).await.unwrap();
        let (event_size, event_revision) = timeout(Duration::from_secs(5), async {
            loop {
                if let Some(ctxmux_protocol::RunEvent::Resized {
                    size,
                    resize_revision,
                    ..
                }) = view.next_event().await.unwrap()
                {
                    break (size, resize_revision);
                }
            }
        })
        .await
        .unwrap();
        view.input(b"!".to_vec()).await.unwrap();
        client.input(peer.id, b"P".to_vec()).await.unwrap();
        wait_for_committed_output(client, run.id, expected.len() as u64 + 1).await;
        wait_for_committed_output(client, peer.id, 6).await;
        let (peer_view, peer_after) = client.attach(peer.id, 0).await.unwrap();
        assert_eq!(peer_after.run.pid, peer.pid);
        assert_eq!(original_bytes(&peer_after), b"READYP");
        peer_view.detach().await.unwrap();
        view.detach().await.unwrap();
        daemon.stop_run(run.id).await;
        daemon.sighup();
        daemon
            .wait_log_count("adopted inherited listener for handoff", 2)
            .await;
        let (history, saved) = client.attach_terminal(run.id, 0).await.unwrap();
        assert_eq!(saved.resize_revision, 2);
        assert_eq!(saved.run.current_size, Some(next));
        let mut parser = restore(&saved);
        assert_eq!(parser.screen().size(), (next.rows, next.cols));
        assert!(!parser.is_ground());
        parser.process(b"\x07Z");
        assert_eq!(parser.screen().contents(), "READYZ");
        assert!(!saved.run.state.is_running());
        drop(history);
        client.input(peer.id, b"Q".to_vec()).await.unwrap();
        wait_for_committed_output(client, peer.id, 7).await;
        daemon.stop_run(peer.id).await;
        assert_eq!(
            (after.resize_revision, event_size, event_revision),
            (1, next, 2)
        );
    }
}

async fn wait_for_committed_output(client: &Client, id: RunId, head: u64) {
    timeout(Duration::from_secs(5), async {
        while client.status(id).await.unwrap().durable_output_bytes != Some(head) {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

fn original_bytes(snapshot: &AttachedSnapshot) -> Vec<u8> {
    snapshot
        .replay
        .chunks
        .iter()
        .flat_map(|chunk| chunk.data.iter().copied())
        .collect()
}

async fn capture_read_positions(
    daemon: &Daemon,
    runs: &[RunInfo],
    marker_head: u64,
) -> Vec<TerminalReadPosition> {
    timeout(Duration::from_secs(10), async {
        loop {
            let mut settled = true;
            for run in runs {
                let status = daemon.client.status(run.id).await.unwrap();
                let (_, replies) = daemon
                    .client
                    .observe_terminal_replies(run.id, 0)
                    .await
                    .unwrap();
                settled &= status.latest_output_bytes == marker_head
                    && replies.through_output_byte == marker_head
                    && replies.replies.len() == 1
                    && matches!(
                        replies.replies[0].outcome,
                        TerminalReplyOutcome::Applied { .. }
                    );
            }
            if settled {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("all split queries receive one owned reply and marker");

    let initial = join_all(
        runs.iter()
            .map(|run| daemon.client.read_terminal(run.id, None)),
    )
    .await
    .into_iter()
    .map(|result| result.expect("initial on-demand terminal read"))
    .collect::<Vec<_>>();
    let mut positions = Vec::with_capacity(runs.len());
    for (run, result) in runs.iter().zip(&initial) {
        assert_eq!(result.snapshot.run.id, run.id);
        assert_eq!(result.snapshot.run.pid, run.pid);
        assert!(!result.snapshot.replay.truncated);
        assert!(result.snapshot.replay.chunks.is_empty());
        let position = result
            .next_position
            .expect("continuous initial read has a next position");
        assert_eq!(position.through_byte, marker_head);
        positions.push(position);
    }
    positions
}

async fn echo_after_read(daemon: &Daemon, runs: &[RunInfo], echoed_head: u64) {
    let writes = join_all(
        runs.iter()
            .map(|run| daemon.client.input(run.id, b"slow!".to_vec())),
    )
    .await;
    for write in writes {
        let write = write.expect("write original manual input");
        assert_eq!(
            write.receipt.range,
            AppliedInputRange {
                start_byte: 4,
                end_byte: 9
            }
        );
    }
    timeout(Duration::from_secs(5), async {
        loop {
            let mut all_at_head = true;
            for run in runs {
                all_at_head &= daemon
                    .client
                    .status(run.id)
                    .await
                    .unwrap()
                    .latest_output_bytes
                    == echoed_head;
            }
            if all_at_head {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("all original Runs echo the manual input");
}

async fn check_positioned_replay(
    daemon: &Daemon,
    runs: &[RunInfo],
    positions: &[TerminalReadPosition],
    echoed_head: u64,
) {
    let slow = join_all(
        runs.iter()
            .zip(positions.iter().copied())
            .map(|(run, position)| daemon.client.read_terminal(run.id, Some(position))),
    )
    .await
    .into_iter()
    .map(|result| result.expect("slow reader catches up by cursor"))
    .collect::<Vec<_>>();
    for (run, result) in runs.iter().zip(&slow) {
        assert_eq!(result.snapshot.run.id, run.id);
        assert!(!result.snapshot.replay.truncated);
        assert_eq!(original_bytes(&result.snapshot), b"ECHO:slow");
        let next = result
            .next_position
            .expect("continuous catch-up has a next position");
        assert_eq!(next.through_byte, echoed_head);
    }

    let repeated = daemon
        .client
        .read_terminal(runs[0].id, Some(positions[0]))
        .await
        .expect("switch back and replay from the old cursor");
    assert_eq!(original_bytes(&repeated.snapshot), b"ECHO:slow");
    assert_eq!(
        repeated
            .next_position
            .expect("replayed continuous read has a next position")
            .through_byte,
        echoed_head
    );
    let caught_up = daemon
        .client
        .read_terminal(
            runs[0].id,
            Some(slow[0].next_position.expect("retain the caught-up cursor")),
        )
        .await
        .expect("read from the caught-up cursor");
    assert!(original_bytes(&caught_up.snapshot).is_empty());
    assert_eq!(
        caught_up
            .next_position
            .expect("empty continuous read has a stable cursor")
            .through_byte,
        echoed_head
    );

    let (live, reconstruction) = daemon
        .client
        .attach_terminal_read(runs[0].id, caught_up.next_position)
        .await
        .unwrap();
    assert_eq!(original_bytes(&reconstruction), b"ECHO:slow");
    assert_eq!(
        reconstruction.replay.chunks[0].start_byte,
        positions[0].through_byte
    );
    assert!(
        restore(&reconstruction)
            .screen()
            .contents()
            .contains("ECHO:slow")
    );
    live.detach().await.unwrap();
}

#[tokio::test]
async fn on_demand_terminal_reads_preserve_order_identity_and_single_reply_owner() {
    let daemon = Daemon::new(false).await;
    let runs = join_all((0..4).map(|_| daemon.client.start(on_demand_reader_spec())))
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let query_head = (256 * b"lowercase-stream-".len() + b"\x1b[5n".len()) as u64;
    let marker_head = query_head + b"REPLY_SEEN".len() as u64;
    let positions = capture_read_positions(&daemon, &runs, marker_head).await;
    let echoed_head = marker_head + b"ECHO:slow".len() as u64;
    echo_after_read(&daemon, &runs, echoed_head).await;
    for (run, position) in runs.iter().zip(&positions) {
        let page = daemon
            .client
            .read_terminal_delta(run.id, *position)
            .await
            .unwrap();
        assert_eq!(page.chunk.unwrap().data, b"ECHO:slow");
        let next = page.terminal.unwrap().next_position;
        assert_eq!(next.through_byte, echoed_head);
        let raw = daemon
            .client
            .read_output_range(run.id, query_head - 4, query_head)
            .await
            .unwrap();
        assert_eq!(raw.chunk.unwrap().data, b"\x1b[5n");
        assert!(raw.terminal.is_none());
        assert!(
            daemon
                .client
                .read_terminal_delta(run.id, next)
                .await
                .unwrap()
                .chunk
                .is_none()
        );
    }
    check_positioned_replay(&daemon, &runs, &positions, echoed_head).await;

    timeout(Duration::from_secs(5), async {
        loop {
            let mut all_detached = true;
            for run in &runs {
                all_detached &= daemon.client.status(run.id).await.unwrap().attachments == 0;
            }
            if all_detached {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("on-demand readers leave no retained live attachment");
    for run in runs {
        let (_, final_replies) = daemon
            .client
            .observe_terminal_replies(run.id, 0)
            .await
            .unwrap();
        assert_eq!(final_replies.replies.len(), 1);
        assert_eq!(final_replies.applied_input_bytes, 9);
        assert_eq!(final_replies.replies[0].query_end_byte, query_head);
        assert_eq!(daemon.client.status(run.id).await.unwrap().pid, run.pid);
        daemon.stop_run(run.id).await;
    }
}

#[tokio::test]
async fn native_checkpoint_file_failure_refuses_exec_before_extract_and_keeps_old_service() {
    let daemon = Daemon::new(true).await;
    let run = daemon.client.start(spec(true)).await.unwrap();
    wait_ready(&daemon.client, run.id).await;
    let (view, before) = daemon.client.attach_terminal(run.id, 0).await.unwrap();
    let base = daemon.directory.path().join("state/terminal-checkpoints");
    std::fs::create_dir_all(&base).unwrap();
    let path = base.join(format!("{}.json", run.id));
    // Obstruct only this derived file, after its raw output has settled. A
    // directory cannot be atomically overwritten by the checkpoint writer.
    for _ in 0..20 {
        if path.is_file() {
            std::fs::remove_file(&path).unwrap();
        }
        match std::fs::create_dir(&path) {
            Ok(()) => break,
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                sleep(Duration::from_millis(10)).await;
            }
            Err(error) => panic!("private obstruction failed: {error}"),
        }
    }
    assert!(
        path.is_dir(),
        "private checkpoint obstruction must exist before upgrade"
    );
    daemon.sighup();
    daemon.wait_log("aborted before").await;
    assert_eq!(daemon.client.status(run.id).await.unwrap().pid, run.pid);
    let range = view.input(b"x".to_vec()).await.unwrap().receipt.range;
    assert_eq!(range.end_byte - range.start_byte, 1);
    timeout(Duration::from_secs(5), async {
        while daemon
            .client
            .status(run.id)
            .await
            .unwrap()
            .latest_output_bytes
            == before.replay.latest_output_bytes
        {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    view.detach().await.unwrap();
    daemon.stop_run(run.id).await;
}

#[tokio::test]
#[allow(
    clippy::too_many_lines,
    reason = "one live PTY transcript fixes both reply and ordinary input ranges across two upgrade attempts"
)]
async fn native_reply_exec_refusal_preserves_live_query_and_input_order() {
    // Fund the ordinary handoff envelope but deliberately underfund the
    // live terminal archive. The same configured daemon can retry after
    // the opt-in Run has been closed and no longer needs its parser.
    let mut daemon = Daemon::with_resources(true, Some(r#"{"handoff_bytes":4096}"#)).await;
    let daemon_pid = daemon.child.id();
    let original_runtime = daemon.client.runtime_info().await.unwrap();
    let mut launch = seed_pressure_spec();
    launch.initial_size = TerminalSize { rows: 24, cols: 80 };
    launch.terminal_replies = Some(TerminalReplyProfile::NativeDsrDa);
    launch.args[2] = r"
import os, tty
tty.setraw(0)
os.write(1, b'READY')
commands = {b'a': b'\x1b[c', b's': b'\x1b[3;7H\x1b[6', b'f': b'n'}
while byte := os.read(0, 1):
    os.write(1, commands.get(byte, byte))
"
    .into();
    let run = daemon.client.start(launch).await.unwrap();
    let other = daemon.client.start(seed_pressure_spec()).await.unwrap();
    expect_raw_output(&daemon.client, run.id, b"READY").await;
    expect_raw_output(&daemon.client, other.id, b"READY").await;
    let (view, _) = daemon.client.attach(run.id, 0).await.unwrap();
    let (neighbour, _) = daemon.client.attach(other.id, 0).await.unwrap();

    assert_eq!(
        view.input(b"a".to_vec()).await.unwrap().receipt.range,
        AppliedInputRange {
            start_byte: 0,
            end_byte: 1,
        }
    );
    expect_raw_output(&daemon.client, run.id, b"READY\x1b[c\x1b[?1;2c").await;
    let (_, before) = daemon
        .client
        .observe_terminal_replies(run.id, 0)
        .await
        .unwrap();
    assert_eq!(before.process_id, run.pid.unwrap());
    assert_eq!(
        before.replies,
        [TerminalReplyReceipt {
            query_end_byte: 8,
            query_start_byte: None,
            outcome: TerminalReplyOutcome::Applied {
                applied_range: AppliedInputRange {
                    start_byte: 1,
                    end_byte: 8,
                },
            },
        }]
    );

    assert_eq!(
        view.input(b"s".to_vec()).await.unwrap().receipt.range,
        AppliedInputRange {
            start_byte: 8,
            end_byte: 9,
        }
    );
    let split = b"READY\x1b[c\x1b[?1;2c\x1b[3;7H\x1b[6";
    expect_raw_output(&daemon.client, run.id, split).await;

    daemon.sighup();
    daemon
        .wait_log("handoff exceeds handoff_bytes; upgrade remains reversible")
        .await;
    assert!(daemon.child.try_wait().unwrap().is_none());
    assert_eq!(daemon.child.id(), daemon_pid);
    assert_eq!(
        daemon.client.runtime_info().await.unwrap(),
        original_runtime
    );
    assert_eq!(daemon.client.status(run.id).await.unwrap().pid, run.pid);
    assert_eq!(daemon.client.status(other.id).await.unwrap().pid, other.pid);
    let (_, at_split) = daemon
        .client
        .observe_terminal_replies(run.id, 0)
        .await
        .unwrap();
    assert_eq!(at_split.through_output_byte, split.len() as u64);
    assert_eq!(at_split.applied_input_bytes, 9);
    assert_eq!(at_split.replies, before.replies);

    assert_eq!(
        view.input(b"f".to_vec()).await.unwrap().receipt.range,
        AppliedInputRange {
            start_byte: 9,
            end_byte: 10,
        }
    );
    let completed = b"READY\x1b[c\x1b[?1;2c\x1b[3;7H\x1b[6n\x1b[3;7R";
    expect_raw_output(&daemon.client, run.id, completed).await;
    let (_, after) = daemon
        .client
        .observe_terminal_replies(run.id, 0)
        .await
        .unwrap();
    assert_eq!(after.process_id, before.process_id);
    assert_eq!(after.applied_input_bytes, 16);
    assert_eq!(after.replies.len(), 2);
    assert_eq!(after.replies[0], before.replies[0]);
    assert_eq!(
        after.replies[1],
        TerminalReplyReceipt {
            query_end_byte: split.len() as u64 + 1,
            query_start_byte: None,
            outcome: TerminalReplyOutcome::Applied {
                applied_range: AppliedInputRange {
                    start_byte: 10,
                    end_byte: 16,
                },
            },
        }
    );
    let manual_reply_shaped = b"\x1b[9;10R";
    assert_eq!(
        view.input(manual_reply_shaped.to_vec())
            .await
            .unwrap()
            .receipt
            .range,
        AppliedInputRange {
            start_byte: 16,
            end_byte: 23,
        }
    );
    expect_raw_output(
        &daemon.client,
        run.id,
        &[completed.as_slice(), manual_reply_shaped].concat(),
    )
    .await;
    let (_, final_replies) = daemon
        .client
        .observe_terminal_replies(run.id, 0)
        .await
        .unwrap();
    assert_eq!(final_replies.replies, after.replies);
    assert_eq!(final_replies.applied_input_bytes, 23);
    assert_eq!(
        neighbour.input(b"z".to_vec()).await.unwrap().receipt.range,
        AppliedInputRange {
            start_byte: 0,
            end_byte: 1,
        }
    );
    expect_raw_output(&daemon.client, other.id, b"READYz").await;

    view.detach().await.unwrap();
    neighbour.detach().await.unwrap();
    daemon.stop_run(run.id).await;
    let (_, closed_before) = daemon
        .client
        .observe_terminal_replies(run.id, 0)
        .await
        .unwrap();
    assert_eq!(closed_before, final_replies);
    daemon.sighup();
    daemon
        .wait_log("adopted inherited listener for handoff")
        .await;
    let (_, closed_after) = daemon
        .client
        .observe_terminal_replies(run.id, 0)
        .await
        .unwrap();
    assert_eq!(
        closed_after, closed_before,
        "same-incarnation closed reply evidence disappeared"
    );
    assert_eq!(daemon.child.id(), daemon_pid);
    assert_eq!(
        daemon.client.runtime_info().await.unwrap(),
        original_runtime
    );
    assert_eq!(daemon.client.status(other.id).await.unwrap().pid, other.pid);
    assert_eq!(
        daemon
            .client
            .input(other.id, b"w".to_vec())
            .await
            .unwrap()
            .receipt
            .range,
        AppliedInputRange {
            start_byte: 1,
            end_byte: 2,
        }
    );
    expect_raw_output(&daemon.client, other.id, b"READYzw").await;
    daemon.stop_run(other.id).await;
}

#[tokio::test]
#[allow(
    clippy::too_many_lines,
    reason = "the same transcript binds the parser cut, original PID, and ordered input across actual exec"
)]
async fn native_active_reply_owner_survives_exec_mid_query() {
    use ctxmux_protocol::{InputCursorPolicy, InputOperationKey, RecoverableInput};

    let daemon = Daemon::new(true).await;
    let runtime = daemon.client.runtime_info().await.unwrap();
    let mut launch = seed_pressure_spec();
    launch.initial_size = TerminalSize { rows: 4, cols: 9 };
    launch.terminal_replies = Some(TerminalReplyProfile::NativeDsrDa);
    launch.args[2] = r"
import os, tty
tty.setraw(0)
os.write(1, b'READY')
commands = {
    b'a': b'\x1b[c',
    b'g': b'\x1b[?47h\x1b[2;4r\x1b[?6h\x1b[1;4H\x1b[2;34m\x1b7\x1b[2;8HT',
    b's': b'\x1b[?47l\x1b[0m\x1b[3;5H\x1b[6',
    b'f': b'n',
    b'r': b'\x1b[?47h\x1b[2;4r\x1b8\x1b[6n\x1b[1;2HZ',
}
while byte := os.read(0, 1):
    os.write(1, commands.get(byte, byte))
"
    .into();
    let run = daemon.client.start(launch).await.unwrap();
    let neighbour = daemon.client.start(seed_pressure_spec()).await.unwrap();
    expect_raw_output(&daemon.client, neighbour.id, b"READY").await;
    expect_raw_output(&daemon.client, run.id, b"READY").await;
    let command = |key, expected_byte, cursor_policy, byte| RecoverableInput {
        daemon_instance: runtime.daemon_instance_id,
        operation_key: InputOperationKey::new(key).unwrap(),
        id: run.id,
        expected_byte,
        cursor_policy,
        data: vec![byte],
    };
    let first = command("historical-query", 0, InputCursorPolicy::Exact, b'a');
    let original_receipt = daemon
        .client
        .recoverable_input(first.clone())
        .await
        .unwrap();
    assert_eq!(
        original_receipt.receipt,
        AppliedInputRange {
            start_byte: 0,
            end_byte: 1
        }
    );
    let (view, _) = daemon.client.attach(run.id, 0).await.unwrap();
    let mut raw = b"READY\x1b[c\x1b[?1;2c".to_vec();
    expect_raw_output(&daemon.client, run.id, &raw).await;
    assert_eq!(
        view.input(b"g".to_vec()).await.unwrap().receipt.range,
        AppliedInputRange {
            start_byte: 8,
            end_byte: 9
        }
    );
    raw.extend_from_slice(b"\x1b[?47h\x1b[2;4r\x1b[?6h\x1b[1;4H\x1b[2;34m\x1b7\x1b[2;8HT");
    expect_raw_output(&daemon.client, run.id, &raw).await;
    view.resize(TerminalSize { rows: 4, cols: 6 })
        .await
        .unwrap();
    assert_eq!(
        view.input(b"s".to_vec()).await.unwrap().receipt.range,
        AppliedInputRange {
            start_byte: 9,
            end_byte: 10
        }
    );
    raw.extend_from_slice(b"\x1b[?47l\x1b[0m\x1b[3;5H\x1b[6");
    let cut = raw.len() as u64;
    expect_raw_output(&daemon.client, run.id, &raw).await;
    let (_, before) = daemon
        .client
        .observe_terminal_replies(run.id, 0)
        .await
        .unwrap();
    assert_eq!(before.through_output_byte, cut);
    assert_eq!(before.replies.len(), 1);
    assert_eq!(before.applied_input_bytes, 10);

    daemon.sighup();
    daemon
        .wait_log("adopted inherited listener for handoff")
        .await;
    assert_eq!(daemon.client.runtime_info().await.unwrap(), runtime);
    assert_eq!(daemon.client.status(run.id).await.unwrap().pid, run.pid);
    assert_eq!(
        daemon.client.status(neighbour.id).await.unwrap().pid,
        neighbour.pid
    );
    expect_raw_output(&daemon.client, run.id, &raw).await;
    let (_, adopted) = daemon
        .client
        .observe_terminal_replies(run.id, 0)
        .await
        .unwrap();
    assert_eq!(adopted, before);
    assert_eq!(
        daemon
            .client
            .recoverable_input(first)
            .await
            .unwrap()
            .receipt,
        original_receipt.receipt
    );
    assert_eq!(
        daemon
            .client
            .input(neighbour.id, b"z".to_vec())
            .await
            .unwrap()
            .receipt
            .range,
        AppliedInputRange {
            start_byte: 0,
            end_byte: 1
        }
    );
    expect_raw_output(&daemon.client, neighbour.id, b"READYz").await;

    let (view, _) = daemon.client.attach(run.id, cut).await.unwrap();
    assert_eq!(
        view.input(b"f".to_vec()).await.unwrap().receipt.range,
        AppliedInputRange {
            start_byte: 10,
            end_byte: 11
        }
    );
    raw.extend_from_slice(b"n\x1b[3;5R");
    expect_raw_output(&daemon.client, run.id, &raw).await;
    let (_, completed) = daemon
        .client
        .observe_terminal_replies(run.id, cut)
        .await
        .unwrap();
    assert_eq!(
        completed.replies,
        [TerminalReplyReceipt {
            query_end_byte: cut + 1,
            query_start_byte: None,
            outcome: TerminalReplyOutcome::Applied {
                applied_range: AppliedInputRange {
                    start_byte: 11,
                    end_byte: 17
                },
            },
        }]
    );
    let follow = command(
        "after-reply",
        11,
        InputCursorPolicy::AllowTerminalReplies,
        b'x',
    );
    assert_eq!(
        daemon
            .client
            .recoverable_input(follow)
            .await
            .unwrap()
            .receipt,
        AppliedInputRange {
            start_byte: 17,
            end_byte: 18
        }
    );
    raw.push(b'x');

    view.resize(TerminalSize { rows: 4, cols: 9 })
        .await
        .unwrap();
    assert_eq!(
        view.input(b"r".to_vec()).await.unwrap().receipt.range,
        AppliedInputRange {
            start_byte: 18,
            end_byte: 19
        }
    );
    raw.extend_from_slice(b"\x1b[?47h\x1b[2;4r\x1b8\x1b[6n\x1b[1;2HZ\x1b[2;4R");
    expect_raw_output(&daemon.client, run.id, &raw).await;
    let (_, reports) = daemon
        .client
        .observe_terminal_replies(run.id, 0)
        .await
        .unwrap();
    assert_eq!(reports.process_id, run.pid.unwrap());
    assert_eq!(reports.replies.len(), 3);
    assert_eq!(reports.replies[0], before.replies[0]);
    assert_eq!(reports.replies[1], completed.replies[0]);
    assert_eq!(reports.applied_input_bytes, 25);
    let (terminal, snapshot) = daemon.client.attach_terminal(run.id, 0).await.unwrap();
    let parser = restore(&snapshot);
    let screen = parser.screen();
    assert!(screen.alternate_screen());
    assert_eq!(screen.cell(2, 7).unwrap().contents(), "T");
    let saved_style = screen.cell(1, 1).unwrap();
    assert_eq!(saved_style.contents(), "Z");
    assert!(saved_style.faint());
    assert_eq!(saved_style.fgcolor(), vt100::Color::Idx(4));
    terminal.detach().await.unwrap();
    view.detach().await.unwrap();
    daemon.stop_run(run.id).await;
    daemon.stop_run(neighbour.id).await;
}

#[tokio::test]
async fn native_exec_refuses_geometry_drift_until_the_owner_confirms_resize() {
    let daemon = Daemon::new(true).await;
    let mut launch = seed_pressure_spec();
    launch.terminal_replies = Some(TerminalReplyProfile::NativeDsrDa);
    launch.args[2] = r"
import fcntl, os, struct, termios, tty
tty.setraw(0)
os.write(1, b'READY')
while byte := os.read(0, 1):
    if byte == b'g':
        fcntl.ioctl(0, termios.TIOCSWINSZ, struct.pack('HHHH', 3, 17, 0, 0))
        os.write(1, b'SIZE')
    elif byte == b'q':
        os.write(1, b'\x1b[c')
    else:
        os.write(1, byte)
"
    .into();
    let run = daemon.client.start(launch).await.unwrap();
    expect_raw_output(&daemon.client, run.id, b"READY").await;
    let (view, _) = daemon.client.attach(run.id, 0).await.unwrap();
    view.input(b"g".to_vec()).await.unwrap();
    expect_raw_output(&daemon.client, run.id, b"READYSIZE").await;

    daemon.sighup();
    daemon
        .wait_log("terminal geometry differs from its live PTY at handoff")
        .await;
    assert_eq!(daemon.client.status(run.id).await.unwrap().pid, run.pid);
    view.input(b"q".to_vec()).await.unwrap();
    expect_raw_output(&daemon.client, run.id, b"READYSIZE\x1b[c\x1b[?1;2c").await;
    view.resize(TerminalSize { rows: 3, cols: 17 })
        .await
        .unwrap();

    daemon.sighup();
    daemon
        .wait_log("adopted inherited listener for handoff")
        .await;
    assert_eq!(daemon.client.status(run.id).await.unwrap().pid, run.pid);
    daemon.client.input(run.id, b"q".to_vec()).await.unwrap();
    expect_raw_output(
        &daemon.client,
        run.id,
        b"READYSIZE\x1b[c\x1b[?1;2c\x1b[c\x1b[?1;2c",
    )
    .await;
    daemon.stop_run(run.id).await;
}

#[tokio::test]
#[allow(
    clippy::too_many_lines,
    reason = "the same two real PTYs prove the allowed gap, exact retry and refusals"
)]
async fn recoverable_input_only_crosses_own_applied_terminal_replies() {
    use ctxmux_client::ClientError;
    use ctxmux_protocol::{
        CommandDisposition, ErrorCode, InputCursorPolicy, InputOperationKey, RecoverableInput,
    };

    let daemon = Daemon::new(false).await;
    let mut launch = seed_pressure_spec();
    launch.terminal_replies = Some(TerminalReplyProfile::NativeDsrDa);
    launch.args[2] = r"
import os, tty
tty.setraw(0)
os.write(1, b'READY')
while byte := os.read(0, 1):
    os.write(1, b'\x1b[c\x1b[3;7H\x1b[6n' if byte == b'a' else byte)
"
    .into();
    let run = daemon.client.start(launch).await.unwrap();
    let neighbour = daemon.client.start(seed_pressure_spec()).await.unwrap();
    expect_raw_output(&daemon.client, run.id, b"READY").await;
    expect_raw_output(&daemon.client, neighbour.id, b"READY").await;
    let instance = daemon.client.daemon_instance().await.unwrap();
    let operation = |key, id, expected_byte, cursor_policy, byte| RecoverableInput {
        daemon_instance: instance,
        operation_key: InputOperationKey::new(key).unwrap(),
        id,
        expected_byte,
        cursor_policy,
        data: vec![byte],
    };
    let first = operation("phase-one", run.id, 0, InputCursorPolicy::Exact, b'a');
    let second = operation(
        "phase-two",
        run.id,
        1,
        InputCursorPolicy::AllowTerminalReplies,
        b'b',
    );
    assert_eq!(
        daemon
            .client
            .recoverable_input(first)
            .await
            .unwrap()
            .receipt,
        AppliedInputRange {
            start_byte: 0,
            end_byte: 1
        }
    );
    let exchange = b"\x1b[c\x1b[3;7H\x1b[6n\x1b[?1;2c\x1b[3;7R";
    let mut original_output = [b"READY".as_slice(), exchange].concat();
    expect_raw_output(&daemon.client, run.id, &original_output).await;
    let (_, observed) = daemon
        .client
        .observe_terminal_replies(run.id, 0)
        .await
        .unwrap();
    assert_eq!(observed.process_id, run.pid.unwrap());
    assert_eq!(observed.applied_input_bytes, 14);
    assert_eq!(
        observed
            .replies
            .iter()
            .map(|reply| reply.outcome.clone())
            .collect::<Vec<_>>(),
        [
            TerminalReplyOutcome::Applied {
                applied_range: AppliedInputRange {
                    start_byte: 1,
                    end_byte: 8
                }
            },
            TerminalReplyOutcome::Applied {
                applied_range: AppliedInputRange {
                    start_byte: 8,
                    end_byte: 14
                }
            }
        ]
    );

    let assert_rejected = |error, code| {
        let ClientError::ControlRejected { failure } = error else {
            panic!("expected typed input rejection, got {error:?}");
        };
        assert_eq!(failure.error.code, code);
        assert_eq!(failure.disposition, CommandDisposition::NotApplied);
    };
    let strict = operation("strict", run.id, 1, InputCursorPolicy::Exact, b'x');
    assert_rejected(
        daemon.client.recoverable_input(strict).await.unwrap_err(),
        ErrorCode::InputCursorMismatch,
    );
    let accepted = daemon
        .client
        .recoverable_input(second.clone())
        .await
        .unwrap();
    assert_eq!(
        accepted.receipt,
        AppliedInputRange {
            start_byte: 14,
            end_byte: 15
        }
    );
    let retry_client = Client::new(daemon.directory.path().join("ctxmux.sock"));
    assert_eq!(
        retry_client
            .recoverable_input(second.clone())
            .await
            .unwrap()
            .receipt,
        accepted.receipt
    );
    let changed_policy = RecoverableInput {
        cursor_policy: InputCursorPolicy::Exact,
        ..second
    };
    assert_rejected(
        retry_client
            .recoverable_input(changed_policy)
            .await
            .unwrap_err(),
        ErrorCode::InputOperationConflict,
    );

    // The two later replies cannot cover the intervening ordinary write.
    daemon.client.input(run.id, b"a".to_vec()).await.unwrap();
    original_output.push(b'b');
    original_output.extend_from_slice(exchange);
    expect_raw_output(&daemon.client, run.id, &original_output).await;
    let gap = operation(
        "human-gap",
        run.id,
        15,
        InputCursorPolicy::AllowTerminalReplies,
        b'x',
    );
    assert_rejected(
        retry_client.recoverable_input(gap).await.unwrap_err(),
        ErrorCode::InputCursorMismatch,
    );
    daemon
        .client
        .input(neighbour.id, b"h".to_vec())
        .await
        .unwrap();
    let cross_run = operation(
        "other-run",
        neighbour.id,
        0,
        InputCursorPolicy::AllowTerminalReplies,
        b'x',
    );
    assert_rejected(
        retry_client.recoverable_input(cross_run).await.unwrap_err(),
        ErrorCode::InputCursorMismatch,
    );
    assert_eq!(daemon.client.status(run.id).await.unwrap().pid, run.pid);
    assert_eq!(
        daemon.client.status(neighbour.id).await.unwrap().pid,
        neighbour.pid
    );
    expect_raw_output(&daemon.client, run.id, &original_output).await;
    expect_raw_output(&daemon.client, neighbour.id, b"READYh").await;
    daemon.stop_run(run.id).await;
    daemon.stop_run(neighbour.id).await;
}

fn split_color_query_spec() -> (RunSpec, TerminalDefaultColors) {
    let mut launch = seed_pressure_spec();
    let starting = TerminalDefaultColors {
        foreground: [0x12, 0x34, 0x56],
        background: [0xab, 0xcd, 0xef],
    };
    launch.terminal_replies = Some(TerminalReplyProfile::XtermSixelWithDefaultColors(starting));
    launch.args[2] = r"
import os, tty
tty.setraw(0)
def expect(expected):
    data = b''
    while len(data) < len(expected):
        part = os.read(0, len(expected) - len(data))
        assert part
        data += part
    assert data == expected, (data, expected)
os.write(1, b'READY\x1b]10;?;?\x07')
expect(b'\x1b]10;rgb:1212/3434/5656\x1b\\\x1b]11;rgb:abab/cdcd/efef\x1b\\')
os.write(1, b'INITIAL')
expect(b's')
os.write(1, b'\x1b]11;#336699\x07\x1b]10;?;?\x1b')
expect(b'f')
os.write(1, b'\\')
expect(b'\x1b]10;rgb:2020/3030/4040\x1b\\\x1b]11;rgb:3333/6666/9999\x1b\\')
os.write(1, b'FINISHED')
expect(b'x')
os.write(1, b'\x1b]111\x07\x1b]11;?\x18\x1b]11;?\x07')
expect(b'\x1b]11;rgb:1010/2020/3030\x1b\\')
os.write(1, b'RESET')
expect(b'z')
os.write(1, b'CONFIRMED')
"
    .into();
    (launch, starting)
}

async fn expect_clean_exit(client: &Client, id: RunId) {
    timeout(Duration::from_secs(5), async {
        loop {
            match client.status(id).await.unwrap().state {
                ctxmux_protocol::RunState::Running => sleep(Duration::from_millis(10)).await,
                terminal => {
                    break assert_eq!(
                        terminal,
                        ctxmux_protocol::RunState::Exited {
                            code: 0,
                            signal: None
                        }
                    );
                }
            }
        }
    })
    .await
    .unwrap();
}

async fn attached_colors(
    client: &Client,
    id: RunId,
    after_byte: u64,
) -> (u64, Option<TerminalDefaultColors>) {
    let (view, snapshot) = client.attach_terminal(id, after_byte).await.unwrap();
    view.detach().await.unwrap();
    (
        snapshot.replay.latest_output_bytes,
        snapshot.terminal_default_colors,
    )
}

#[tokio::test]
async fn host_color_update_fences_a_split_native_query_across_exec() {
    let daemon = Daemon::new(true).await;
    let runtime = daemon.client.runtime_info().await.unwrap();
    let (launch, starting) = split_color_query_spec();
    let run = daemon.client.start(launch).await.unwrap();
    let mut raw = b"READY\x1b]10;?;?\x07INITIAL".to_vec();
    expect_raw_output(&daemon.client, run.id, &raw).await;
    let send = |key| daemon.client.input(run.id, vec![key]);
    assert_eq!((send(b's').await.unwrap()).receipt.range.start_byte, 50);
    raw.extend_from_slice(b"\x1b]11;#336699\x07");
    let query_start = raw.len() as u64;
    raw.extend_from_slice(b"\x1b]10;?;?\x1b");
    let cut = raw.len() as u64;
    expect_raw_output(&daemon.client, run.id, &raw).await;
    let observe = || daemon.client.observe_terminal_replies(run.id, 0);
    let (_, before) = observe().await.unwrap();
    assert_eq!(before.through_output_byte, cut);
    assert_eq!(before.applied_input_bytes, 51);
    assert_eq!(before.replies.len(), 1);
    assert_eq!(before.replies[0].query_start_byte, Some(5));
    assert_eq!(before.replies[0].query_end_byte, 14);

    let attach_colors = |after_byte| attached_colors(&daemon.client, run.id, after_byte);
    let effective = TerminalDefaultColors {
        background: [0x33, 0x66, 0x99],
        ..starting
    };
    assert_eq!(attach_colors(cut).await, (cut, Some(effective)));

    let host_colors = TerminalDefaultColors {
        foreground: [0x20, 0x30, 0x40],
        background: [0x10, 0x20, 0x30],
    };
    assert!(matches!(
        daemon
            .client
            .set_terminal_default_colors(run.id, cut - 1, host_colors)
            .await
            .unwrap_err(),
        ctxmux_client::ClientError::Protocol {
            code: ctxmux_protocol::ErrorCode::OutputCursorMismatch,
            ..
        }
    ));
    assert_eq!(attach_colors(cut).await, (cut, Some(effective)));
    let updated = TerminalDefaultColors {
        background: effective.background,
        ..host_colors
    };
    assert_eq!(
        daemon
            .client
            .set_terminal_default_colors(run.id, cut, host_colors)
            .await
            .unwrap(),
        updated
    );
    assert_eq!(attach_colors(cut).await, (cut, Some(updated)));

    daemon.sighup();
    daemon
        .wait_log("adopted inherited listener for handoff")
        .await;
    assert_eq!(daemon.client.runtime_info().await.unwrap(), runtime);
    assert_eq!(daemon.client.status(run.id).await.unwrap().pid, run.pid);
    expect_raw_output(&daemon.client, run.id, &raw).await;
    assert_eq!(observe().await.unwrap().1, before);
    assert_eq!(attach_colors(cut).await, (cut, Some(updated)));

    assert_eq!((send(b'f').await.unwrap()).receipt.range.start_byte, 51);
    raw.extend_from_slice(b"\\FINISHED");
    expect_raw_output(&daemon.client, run.id, &raw).await;
    let (_, after) = daemon
        .client
        .observe_terminal_replies(run.id, cut)
        .await
        .unwrap();
    assert_eq!(
        after.replies,
        [TerminalReplyReceipt {
            query_start_byte: Some(query_start),
            query_end_byte: cut + 1,
            outcome: TerminalReplyOutcome::Applied {
                applied_range: AppliedInputRange {
                    start_byte: 52,
                    end_byte: 102
                }
            },
        }]
    );
    assert_eq!((send(b'x').await.unwrap()).receipt.range.start_byte, 102);
    raw.extend_from_slice(b"\x1b]111\x07\x1b]11;?\x18\x1b]11;?\x07RESET");
    expect_raw_output(&daemon.client, run.id, &raw).await;
    let reset_cut = raw.len() as u64;
    assert_eq!(
        attach_colors(reset_cut).await,
        (reset_cut, Some(host_colors))
    );
    assert_eq!((send(b'z').await.unwrap()).receipt.range.start_byte, 128);
    raw.extend_from_slice(b"CONFIRMED");
    expect_raw_output(&daemon.client, run.id, &raw).await;
    assert_eq!(observe().await.unwrap().1.replies.len(), 3);
    expect_clean_exit(&daemon.client, run.id).await;
}

#[tokio::test]
async fn native_color_snapshot_survives_eviction_of_the_raw_setting() {
    let daemon = Daemon::with_resources(false, Some(r#"{"run_output_bytes":65536}"#)).await;
    let mut launch = seed_pressure_spec();
    launch.terminal_replies = Some(TerminalReplyProfile::XtermSixelWithDefaultColors(
        TerminalDefaultColors {
            foreground: [0xff; 3],
            background: [0; 3],
        },
    ));
    launch.args[2] = r"
import os, sys, tty
tty.setraw(0)
pending = memoryview(b'\x1b]11;#112233\x07' + b'x' * 131072 + b'READY')
while pending:
    pending = pending[os.write(1, pending):]
assert os.read(0, 1) == b'q'
os.write(1, b'\x1b]11;?\x07')
expected = b'\x1b]11;rgb:1111/2222/3333\x1b\\'
assert sys.stdin.buffer.read(len(expected)) == expected
os.write(1, b'VERIFIED')
os.read(0, 1)
"
    .into();
    let run = daemon.client.start(launch).await.unwrap();
    let color_set_bytes = b"\x1b]11;#112233\x07".len() as u64;
    let head = color_set_bytes + 131_072 + 5;
    timeout(Duration::from_secs(5), async {
        while daemon
            .client
            .status(run.id)
            .await
            .unwrap()
            .latest_output_bytes
            < head
        {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let (view, raw) = daemon.client.attach(run.id, 0).await.unwrap();
    view.detach().await.unwrap();
    assert!(raw.replay.truncated);
    assert!(raw.replay.first_available_byte >= color_set_bytes);
    assert!(replay_bytes(&raw.replay.chunks).ends_with(b"READY"));
    let (view, terminal) = daemon.client.attach_terminal(run.id, head).await.unwrap();
    assert_eq!(terminal.replay.latest_output_bytes, head);
    assert_eq!(
        terminal.terminal_default_colors,
        Some(TerminalDefaultColors {
            foreground: [0xff; 3],
            background: [0x11, 0x22, 0x33],
        })
    );
    view.detach().await.unwrap();
    daemon.client.input(run.id, b"q".to_vec()).await.unwrap();
    let verified = b"\x1b]11;?\x07VERIFIED";
    timeout(Duration::from_secs(5), async {
        while daemon
            .client
            .status(run.id)
            .await
            .unwrap()
            .latest_output_bytes
            < head + verified.len() as u64
        {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let (view, raw) = daemon.client.attach(run.id, head).await.unwrap();
    assert_eq!(replay_bytes(&raw.replay.chunks), verified);
    view.detach().await.unwrap();
    daemon.stop_run(run.id).await;
}

async fn expect_raw_output(client: &Client, id: RunId, expected: &[u8]) {
    timeout(Duration::from_secs(5), async {
        while client.status(id).await.unwrap().latest_output_bytes < expected.len() as u64 {
            sleep(Duration::from_millis(10)).await;
        }
        let (view, snapshot) = client.attach(id, 0).await.unwrap();
        view.detach().await.unwrap();
        assert_eq!(snapshot.terminal_default_colors, None);
        assert_eq!(replay_bytes(&snapshot.replay.chunks), expected);
    })
    .await
    .unwrap();
}

fn seed_pressure_spec() -> RunSpec {
    let mut launch = spec(false);
    launch.args = vec![
        "-u".into(),
        "-c".into(),
        r"
import os,termios
attrs=termios.tcgetattr(0);attrs[3]&=~(termios.ICANON|termios.ECHO)
attrs[6][termios.VMIN]=1;attrs[6][termios.VTIME]=0
termios.tcsetattr(0,termios.TCSANOW,attrs)
os.write(1,b'READY')
while True:
 b=os.read(0,1)
 if not b: break
 os.write(1,b)
"
        .into(),
    ];
    launch
}

#[tokio::test]
async fn terminal_attach_uses_the_retained_original_tail_across_hot_eviction() {
    const HOT_BYTES: usize = 4096;
    const SMALL_TAIL: usize = 128 * 1024;
    const LONG_TAIL: usize = 16 * 1024 * 1024;
    const LONG_HOT_BYTES: usize = LONG_TAIL / 16;
    let prefix = b"READY\x1b]0;";
    // Retain the original floor cases. The long unfinished control keeps a
    // safe checkpoint behind more than one hosted response can carry.
    for (size, hot_bytes, durable_bytes, allowed) in [
        (SMALL_TAIL, HOT_BYTES, SMALL_TAIL, 10),
        (SMALL_TAIL, HOT_BYTES, HOT_BYTES, 10),
        (LONG_TAIL, LONG_HOT_BYTES, LONG_TAIL, 30),
    ] {
        let mut output = prefix.to_vec();
        output.extend((0..size - prefix.len()).map(|i| b'a' + u8::try_from(i % 26).unwrap()));
        let head = u64::try_from(output.len()).unwrap();
        let limits = serde_json::json!({
            "run_output_bytes": hot_bytes, "durable_run_output_bytes": durable_bytes
        });
        let daemon = Daemon::with_resources(true, Some(&limits.to_string())).await;
        let run = daemon
            .client
            .start(RunSpec {
                args: vec![
                    "-c".into(),
                    r"import sys,tty
tty.setraw(0)
prefix=b'READY\x1b]0;'
sys.stdout.buffer.write(prefix + bytes(97 + i % 26 for i in range(int(sys.argv[1]) - len(prefix))))
sys.stdout.buffer.flush()
sys.stdin.buffer.read(1)"
                        .into(),
                    output.len().to_string(),
                ],
                ..spec(false)
            })
            .await
            .unwrap();
        timeout(Duration::from_secs(allowed), async {
            loop {
                let info = daemon.client.status(run.id).await.unwrap();
                if info.durable_output_bytes == Some(head) && info.first_available_byte > 0 {
                    break;
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();

        let (raw, bytes) = daemon.client.attach(run.id, 0).await.unwrap();
        let floor = usize::try_from(bytes.replay.first_available_byte).unwrap();
        assert_eq!(floor, output.len() - durable_bytes);
        let collected = |snapshot: &AttachedSnapshot| {
            snapshot
                .replay
                .chunks
                .iter()
                .flat_map(|chunk| chunk.data.iter().copied())
                .collect::<Vec<_>>()
        };
        assert_eq!(collected(&bytes), output[floor..]);
        raw.detach().await.unwrap();
        if floor == 0 {
            let (view, snap) = daemon.client.attach_terminal(run.id, head).await.unwrap();
            assert_eq!(snap.run.pid, run.pid);
            let mut parser = restore(&snap);
            assert_eq!(collected(&snap), output);
            assert!(!parser.is_ground());
            parser.process(b"\x07Z");
            assert_eq!(parser.screen().contents(), "READYZ");
            view.detach().await.unwrap();
        } else {
            for cursor in [floor - 1, floor, floor + 1, output.len()] {
                let (view, snap) = daemon
                    .client
                    .attach_terminal(run.id, u64::try_from(cursor).unwrap())
                    .await
                    .unwrap();
                assert_eq!(snap.run.pid, run.pid);
                assert_eq!(
                    snap.terminal,
                    TerminalContinuation::Unavailable {
                        reason: ctxmux_protocol::TerminalCheckpointUnavailableReason::TailEvicted
                    }
                );
                assert!(snap.terminal_restore.is_empty());
                assert_eq!(collected(&snap), output[cursor.max(floor)..]);
                assert_eq!(snap.replay.truncated, cursor < floor);
                view.detach().await.unwrap();
            }
        }
        daemon.stop_run(run.id).await;
    }
}

#[tokio::test]
async fn native_local_seed_pressure_preserves_two_original_runs_and_raw_controls() {
    use ctxmux_client::{ClientError, TerminalSeedLimits, TerminalSeedResourceError};
    use ctxmux_protocol::RunEvent;

    let daemon = Daemon::new(false).await;
    let runtime = daemon.client.runtime_info().await.unwrap();
    let launch = seed_pressure_spec();
    let first = daemon.client.start(launch.clone()).await.unwrap();
    let second = daemon.client.start(launch).await.unwrap();
    timeout(Duration::from_secs(5), async {
        for run in [&first, &second] {
            while daemon
                .client
                .status(run.id)
                .await
                .unwrap()
                .latest_output_bytes
                != 5
            {
                sleep(Duration::from_millis(10)).await;
            }
        }
    })
    .await
    .unwrap();
    let limited = daemon
        .client
        .clone()
        .with_terminal_seed_limits(TerminalSeedLimits { restore_bytes: 0 });
    let (raw, before) = limited.attach(first.id, 0).await.unwrap();
    let (other, other_before) = daemon.client.attach(second.id, 0).await.unwrap();
    for snapshot in [&before, &other_before] {
        assert_eq!(
            snapshot
                .replay
                .chunks
                .iter()
                .flat_map(|chunk| chunk.data.iter())
                .copied()
                .collect::<Vec<_>>(),
            b"READY"
        );
    }
    assert!(matches!(limited.attach_terminal(first.id, 0).await,
        Err(ClientError::TerminalSeedResource(TerminalSeedResourceError::RestoreLimit { requested_bytes, limit_bytes: 0 })) if requested_bytes > 0));
    for (view, original) in [(&raw, &first), (&other, &second)] {
        let range = view.input(b"Z".to_vec()).await.unwrap().receipt.range;
        assert_eq!(range.end_byte - range.start_byte, 1);
        timeout(Duration::from_secs(5), async {
            loop {
                if let Some(RunEvent::Output { chunk, .. }) = view.next_event().await.unwrap() {
                    assert_eq!(chunk.start_byte, 5);
                    assert_eq!(chunk.end_byte, 6);
                    assert_eq!(chunk.data, b"Z");
                    break;
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(
            daemon.client.status(original.id).await.unwrap().pid,
            original.pid
        );
    }
    let (restored, snapshot) = daemon.client.attach_terminal(first.id, 0).await.unwrap();
    assert_eq!(snapshot.run.id, first.id);
    assert_eq!(snapshot.run.pid, first.pid);
    assert!(restore(&snapshot).screen().contents().contains("READYZ"));
    restored.detach().await.unwrap();
    other.input(vec![3]).await.unwrap();
    timeout(Duration::from_secs(5), async {
        loop {
            if matches!(
                other.next_event().await.unwrap(),
                Some(RunEvent::Exited { .. })
            ) {
                break;
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(limited.runtime_info().await.unwrap(), runtime);
    assert_eq!(daemon.client.runtime_info().await.unwrap(), runtime);
    raw.detach().await.unwrap();
    daemon.stop_run(first.id).await;
}

#[tokio::test]
async fn unattached_device_status_uses_the_original_run_and_exact_byte_range() {
    let daemon = Daemon::new(false).await;
    let mut launch = seed_pressure_spec();
    launch.terminal_replies = Some(TerminalReplyProfile::XtermSixelIdentity);
    launch.args[2] = r"
import os, tty
tty.setraw(0)
os.write(1, b'READY\x1b[5n')
while byte := os.read(0, 1):
    os.write(1, byte)
"
    .into();
    let run = daemon.client.start(launch).await.unwrap();
    let raw = b"READY\x1b[5n\x1b[0n";
    timeout(Duration::from_secs(5), async {
        loop {
            let status = daemon.client.status(run.id).await.unwrap();
            assert_eq!(status.pid, run.pid);
            assert_eq!(status.attachments, 0);
            if status.latest_output_bytes >= raw.len() as u64 {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("status reply reaches the original unattached PTY");
    expect_raw_output(&daemon.client, run.id, raw).await;
    let (_, observation) = daemon
        .client
        .observe_terminal_replies(run.id, 0)
        .await
        .unwrap();
    assert_eq!(observation.process_id, run.pid.unwrap());
    assert_eq!(observation.applied_input_bytes, 4);
    assert_eq!(
        observation.replies,
        [TerminalReplyReceipt {
            query_start_byte: None,
            query_end_byte: 9,
            outcome: TerminalReplyOutcome::Applied {
                applied_range: AppliedInputRange {
                    start_byte: 0,
                    end_byte: 4
                }
            }
        }]
    );
    daemon.stop_run(run.id).await;
}

#[tokio::test]
async fn archive_and_exec_preserve_zero_input_coverage_and_confirmed_geometry() {
    let limits = r#"{"input_queue_bytes":1,"input_result_entries":1}"#;
    let daemon = Daemon::with_resources(true, Some(limits)).await;
    let client = &daemon.client;
    let original = client.runtime_info().await.unwrap();
    let release = daemon.directory.path().join("exit");
    let size = TerminalSize {
        cols: 101,
        rows: 37,
    };
    let mut histories = Vec::new();
    for (data, first) in [
        (b"ABCD".as_slice(), 0),
        (b"\x1b[5n", 0),
        (b"\x1b[5n\x1b[5n", 4),
    ] {
        let mut launch = seed_pressure_spec();
        launch.terminal_replies = Some(TerminalReplyProfile::NativeDsrDa);
        launch.args = vec![
            "-c".into(),
            r"
import os, sys, time, tty
tty.setraw(0)
os.write(1, sys.argv[1].encode())
while not os.path.exists(sys.argv[2]):
    time.sleep(.01)
"
            .into(),
            String::from_utf8(data.to_vec()).unwrap(),
            release.to_str().unwrap().into(),
        ];
        let run = client.start(launch).await.unwrap();
        wait_for_committed_output(client, run.id, data.len() as u64).await;
        client.resize(run.id, size).await.unwrap();
        let (_, live) = client.observe_terminal_replies(run.id, 0).await.unwrap();
        assert_eq!(live.applied_input_bytes, 0);
        assert_eq!(live.through_output_byte, data.len() as u64);
        assert_eq!(live.covers_after_output_byte, first);
        if data == b"ABCD" {
            assert!(live.replies.is_empty());
        } else {
            assert_eq!(
                live.replies,
                [TerminalReplyReceipt {
                    query_start_byte: None,
                    query_end_byte: data.len() as u64,
                    outcome: TerminalReplyOutcome::NotApplied {},
                }]
            );
        }
        histories.push((run, live, data));
    }
    std::fs::write(&release, []).unwrap();
    for round in 0..=1 {
        // Observe the actual archive boundary before reading a receipt
        // repopulates the resident cache.
        timeout(Duration::from_secs(5), async {
            loop {
                let runs = client.list().await.unwrap();
                if runs.len() == histories.len()
                    && runs
                        .iter()
                        .all(|r| !r.state.is_running() && r.retained_output_bytes == 0)
                {
                    break;
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        if round == 1 {
            daemon.sighup();
            daemon
                .wait_log("adopted inherited listener for handoff")
                .await;
        }
        for (run, live, data) in &histories {
            let info = client.status(run.id).await.unwrap();
            assert_eq!(info.pid, run.pid);
            assert_eq!(info.current_size, Some(size));
            let (identity, observation) = client.observe_terminal_replies(run.id, 0).await.unwrap();
            assert_eq!(identity, original);
            assert_eq!(&observation, live);
            let (history, snapshot) = client.attach(run.id, 0).await.unwrap();
            assert!(!snapshot.run.state.is_running());
            assert_eq!(original_bytes(&snapshot), *data);
            drop(history);
            assert_eq!(
                client.status(run.id).await.unwrap().current_size,
                Some(size)
            );
        }
    }
}
