use std::{
    collections::{BTreeMap, VecDeque},
    env,
    ffi::OsString,
    future::Future,
    io::{self, IsTerminal, Read, Write},
    path::PathBuf,
    pin::Pin,
    process::ExitCode,
    str::FromStr,
    sync::{Arc, Condvar, Mutex},
    thread,
    time::Duration,
};

use crossterm::terminal::{disable_raw_mode, enable_raw_mode, size as terminal_size};
use ctxmux_client::{Client, ClientError};
use ctxmux_protocol::{
    CommandDisposition, CreateOperationKey, DaemonInstanceId, ForkFidelity, ForkPlan,
    PROTOCOL_VERSION, RecoverableStop, RunBackendKind, RunEvent, RunId, RunInfo, RunSpec, RunState,
    RunSummary, StopDisposition, StopOperationKey, TerminalSize,
};
use tokio::{
    signal::unix::{SignalKind, signal},
    sync::{Notify, oneshot},
};

mod daemon;
mod terminal_presentation;
use terminal_presentation::PendingCarry;

fn usage() -> &'static str {
    "ctxmux — context-aware local Run multiplexer

usage: ctxmux [--socket <path>] <command>
       ctxmux --help
       ctxmux --version

Run a process:
  start [--json] [--terminal-replies <profile-json>] [--operation-key <key>] [--cwd <path>] [--cols <n>] [--rows <n>] -- <program> [args...]
  attach <run-id> [after-byte]    Follow output. Press Ctrl-b d to detach.
  list                         List Runs in this Runtime.
  status <run-id>               Inspect a Run and its output bounds.
  stop [--daemon-instance <uuid> --operation-key <key>] <run-id>
  remove <run-id>               Reclaim an already stopped Run.
  fork [--json] [--operation-key <key>] <run-id>

Drive a live Run:
  input <run-id> <text>
  input <run-id> --stdin
  resize <run-id> <cols> <rows>
  interrupt <run-id>

Observe tmux panes:
  tmux-list <tmux-socket>
  tmux-import <tmux-socket> <pane-id>

Inspect a Runtime and creation receipts:
  ping
  runtime
  diagnostics
  storage <run-id>
  creation <key>
  creation-retire <key>
  creation-retirement <key>

CTXMUX_SOCKET may be used instead of --socket. By default, ctxmux uses the
socket under $XDG_RUNTIME_DIR/ctxmux or in the system temporary directory.
Run commands start ctxmuxd if needed. Creation receipt commands require an
explicit socket and use only the Runtime already listening. A not_retained
receipt still requires checking the original operation before retrying."
}

// One socket round trip per invocation, and `attach` multiplexes with
// `select!` rather than `tokio::spawn`. A worker pool buys nothing and is
// sized by host CPUs: on a 64-core host the default flavor costs 4.65 ms of
// thread spawning against 0.90 ms here, paid four times over a churn cycle.
#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            let _ = writeln!(io::stderr().lock(), "ctxmux: {error}");
            ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<(), String> {
    let mut args = env::args_os().skip(1).collect::<Vec<_>>();
    if args.first().is_some_and(|arg| arg == "--version") {
        print_stdout(format_args!(
            "ctxmux {} (protocol {})",
            env!("CARGO_PKG_VERSION"),
            PROTOCOL_VERSION
        ))?;
        return Ok(());
    }

    let explicit_socket = args.first().is_some_and(|arg| arg == "--socket")
        || env::var_os("CTXMUX_SOCKET").is_some_and(|value| !value.is_empty());
    let socket = take_socket(&mut args)?;
    let command = take_string(&mut args, "command")?;
    if (args.is_empty() && is_help(&command))
        || (command == "start"
            && matches!(args.as_slice(), [arg] if arg.to_str().is_some_and(is_help)))
    {
        print_stdout(format_args!("{}", usage()))?;
        return Ok(());
    }
    if !matches!(
        command.as_str(),
        "ping"
            | "runtime"
            | "diagnostics"
            | "storage"
            | "creation"
            | "creation-retire"
            | "creation-retirement"
            | "start"
            | "tmux-list"
            | "tmux-import"
            | "fork"
            | "list"
            | "status"
            | "remove"
            | "input"
            | "resize"
            | "interrupt"
            | "attach"
            | "stop"
    ) {
        return Err(format!("unknown command {command:?}\n\n{}", usage()));
    }
    if matches!(
        command.as_str(),
        "creation" | "creation-retire" | "creation-retirement"
    ) {
        if !explicit_socket {
            return Err(format!(
                "{command} requires an explicit --socket or CTXMUX_SOCKET; no daemon was started"
            ));
        }
    } else {
        daemon::ensure_listening(&socket).await?;
    }
    let client = Client::new(socket);
    dispatch_command(&client, &command, args).await
}

fn is_help(argument: &str) -> bool {
    matches!(argument, "-h" | "--help")
}

async fn dispatch_command(
    client: &Client,
    command: &str,
    mut args: Vec<OsString>,
) -> Result<(), String> {
    match command {
        "ping" => {
            ensure_empty(&args)?;
            client.ping().await.map_err(|error| error.to_string())?;
            print_stdout(format_args!("ok"))?;
        }
        "runtime" => {
            ensure_empty(&args)?;
            let runtime = client
                .runtime_info()
                .await
                .map_err(|error| error.to_string())?;
            print_stdout(format_args!(
                "{}",
                serde_json::to_string(&runtime)
                    .map_err(|error| format!("failed to encode Runtime identity: {error}"))?
            ))?;
        }
        "diagnostics" => {
            ensure_empty(&args)?;
            let diagnostics = client
                .diagnostics()
                .await
                .map_err(|error| error.to_string())?;
            print_stdout(format_args!(
                "{}",
                serde_json::to_string(&diagnostics)
                    .map_err(|error| format!("failed to encode diagnostics: {error}"))?
            ))?;
        }
        "storage" => {
            let id = take_run_id(&mut args)?;
            ensure_empty(&args)?;
            let (runtime, observation) = client
                .observe_storage(id)
                .await
                .map_err(|error| error.to_string())?;
            print_stdout(format_args!(
                "{}",
                serde_json::to_string(&serde_json::json!({
                    "runtime": runtime,
                    "observation": observation,
                }))
                .map_err(|error| format!("failed to encode storage observation: {error}"))?
            ))?;
        }
        "creation" => creation(client, args).await?,
        "creation-retire" | "creation-retirement" => {
            creation_retirement(client, command, args).await?;
        }
        "start" => start(client, args).await?,
        "tmux-list" => tmux_list(client, args).await?,
        "tmux-import" => tmux_import(client, args).await?,
        "fork" => fork(client, args).await?,
        "list" => {
            ensure_empty(&args)?;
            // The client pages internally, so the CLI keeps its whole-fleet
            // listing without knowing about cursors.
            for run in client.list().await.map_err(|error| error.to_string())? {
                if !print_summary(&run)? {
                    break;
                }
            }
        }
        "status" => {
            let id = take_run_id(&mut args)?;
            ensure_empty(&args)?;
            let run = client.status(id).await.map_err(|error| error.to_string())?;
            print_run(&run)?;
        }
        "remove" => {
            let id = take_run_id(&mut args)?;
            ensure_empty(&args)?;
            client.remove(id).await.map_err(|error| error.to_string())?;
            print_stdout(format_args!("{id}\tremoved"))?;
        }
        "input" => input(client, args).await?,
        "resize" => resize(client, args).await?,
        "interrupt" => {
            let id = take_run_id(&mut args)?;
            ensure_empty(&args)?;
            let accepted = client
                .interrupt(id)
                .await
                .map_err(|error| error.to_string())?;
            print_run(&accepted.run)?;
        }
        "attach" => attach(client, args).await?,
        "stop" => stop(client, args).await?,
        _ => unreachable!("known commands are enumerated before connect-or-spawn"),
    }
    Ok(())
}

fn take_socket(args: &mut Vec<OsString>) -> Result<PathBuf, String> {
    if args.first().is_some_and(|arg| arg == "--socket") {
        args.remove(0);
        let value = args
            .first()
            .cloned()
            .ok_or_else(|| format!("--socket requires a path\n\n{}", usage()))?;
        args.remove(0);
        return Ok(PathBuf::from(value));
    }
    Ok(env::var_os("CTXMUX_SOCKET").map_or_else(daemon::default_socket_path, PathBuf::from))
}

async fn creation_retirement(
    client: &Client,
    command: &str,
    mut args: Vec<OsString>,
) -> Result<(), String> {
    let key = CreateOperationKey::new(take_string(&mut args, "creation key")?)
        .map_err(|error| error.to_string())?;
    ensure_empty(&args)?;
    let value = if command == "creation-retire" {
        let (runtime, retirement) = client
            .retire_creation(key)
            .await
            .map_err(|error| error.to_string())?;
        serde_json::json!({ "runtime": runtime, "retirement": retirement })
    } else {
        let (runtime, observation) = client
            .observe_creation_retirement(key)
            .await
            .map_err(|error| error.to_string())?;
        serde_json::json!({ "runtime": runtime, "observation": observation })
    };
    print_stdout(format_args!(
        "{}",
        serde_json::to_string(&value).map_err(|error| error.to_string())?
    ))?;
    Ok(())
}

async fn creation(client: &Client, mut args: Vec<OsString>) -> Result<(), String> {
    let key = CreateOperationKey::new(take_string(&mut args, "creation key")?)
        .map_err(|error| error.to_string())?;
    ensure_empty(&args)?;
    let (runtime, observation) = client
        .observe_creation(key)
        .await
        .map_err(|error| error.to_string())?;
    print_stdout(format_args!(
        "{}",
        serde_json::to_string(&serde_json::json!({
            "runtime": runtime, "observation": observation,
        }))
        .map_err(|error| format!("failed to encode creation observation: {error}"))?
    ))?;

    Ok(())
}

async fn start(client: &Client, mut args: Vec<OsString>) -> Result<(), String> {
    let mut json = false;
    let mut cwd = env::current_dir()
        .map_err(|error| format!("failed to read current directory: {error}"))?
        .to_string_lossy()
        .into_owned();
    let mut size = TerminalSize::default();
    let mut terminal_replies = None;
    let mut operation_key = None;
    while let Some(flag) = args.first() {
        if flag == "--" {
            args.remove(0);
            break;
        }
        match flag.to_str() {
            Some("--json") => {
                args.remove(0);
                json = true;
            }
            Some("--operation-key") => {
                args.remove(0);
                set_operation_key(&mut operation_key, &mut args)?;
            }
            Some("--cwd") => {
                args.remove(0);
                cwd = take_string(&mut args, "working directory")?;
            }
            Some("--terminal-replies") => {
                args.remove(0);
                let profile = take_string(&mut args, "terminal reply profile")?;
                terminal_replies = Some(
                    serde_json::from_str(&profile)
                        .map_err(|error| format!("invalid terminal reply profile: {error}"))?,
                );
            }
            Some("--cols") => {
                args.remove(0);
                size.cols = take_number(&mut args, "columns")?;
            }
            Some("--rows") => {
                args.remove(0);
                size.rows = take_number(&mut args, "rows")?;
            }
            _ => break,
        }
    }
    let program = take_string(&mut args, "program")?;
    let command_args = args
        .into_iter()
        .map(|value| os_string(value, "program argument"))
        .collect::<Result<Vec<_>, _>>()?;
    let result = client
        .start_with_operation_key(
            RunSpec {
                program,
                args: command_args,
                cwd: Some(cwd),
                env: BTreeMap::default(),
                initial_size: size,
                declared_inputs: Vec::new(),
                terminal_replies,
            },
            operation_key.unwrap_or_else(CreateOperationKey::random),
        )
        .await;
    let run = creation_result(result, json)?;
    if json {
        print_creation_json(&serde_json::json!({ "run": run }))?;
    } else {
        print_stdout(format_args!("{}", run.id))?;
    }
    Ok(())
}

async fn fork(client: &Client, mut args: Vec<OsString>) -> Result<(), String> {
    let mut operation_key = None;
    let mut json = false;
    while let Some(flag) = args.first() {
        match flag.to_str() {
            Some("--operation-key") => {
                args.remove(0);
                set_operation_key(&mut operation_key, &mut args)?;
            }
            Some("--json") => {
                args.remove(0);
                json = true;
            }
            _ => break,
        }
    }
    let parent = take_run_id(&mut args)?;
    ensure_empty(&args)?;
    let result = client
        .fork_with_operation_key(
            parent,
            ForkPlan::LevelA,
            operation_key.unwrap_or_else(CreateOperationKey::random),
        )
        .await;
    let run = creation_result(result, json)?;
    if json {
        print_creation_json(&serde_json::json!({ "run": run }))?;
    } else {
        print_run(&run)?;
    }
    Ok(())
}

fn creation_result(
    result: Result<RunInfo, ctxmux_client::ClientError>,
    json: bool,
) -> Result<RunInfo, String> {
    result.map_err(|error| {
        if json {
            let value = if let ctxmux_client::ClientError::Protocol { code, message, creation_failure, storage_failure } = &error {
                serde_json::json!({ "error": ctxmux_protocol::ProtocolError {
                    code: *code, message: message.clone(), creation_failure: creation_failure.clone(), storage_failure: storage_failure.clone(),
                } })
            } else {
                // A transport/local failure supplies no daemon creation receipt.
                serde_json::json!({ "transport_error": error.to_string() })
            };
            if let Err(output_error) = print_creation_json(&value) {
                return format!("{error}; {output_error}");
            }
        }
        error.to_string()
    })
}

fn print_creation_json(value: &serde_json::Value) -> Result<(), String> {
    print_stdout(format_args!("{value}")).map(|_| ())
}

fn set_operation_key(
    operation_key: &mut Option<CreateOperationKey>,
    args: &mut Vec<OsString>,
) -> Result<(), String> {
    if operation_key.is_some() {
        return Err("--operation-key may be supplied only once".to_owned());
    }
    let value = take_string(args, "Run creation operation key")?;
    *operation_key = Some(CreateOperationKey::new(value).map_err(|error| error.to_string())?);
    Ok(())
}

async fn tmux_list(client: &Client, mut args: Vec<OsString>) -> Result<(), String> {
    let socket = take_string(&mut args, "tmux socket")?;
    ensure_empty(&args)?;
    let (version, panes) = client
        .discover_tmux(socket)
        .await
        .map_err(|error| error.to_string())?;
    for pane in panes {
        if !print_stdout(format_args!(
            "{}\tsession={}\twindow={}\tpid={}\tsize={}x{}\ttmux={}",
            pane.pane_id,
            pane.session_id,
            pane.window_id,
            pane.pane_pid,
            pane.size.cols,
            pane.size.rows,
            version
        ))? {
            break;
        }
    }
    Ok(())
}

async fn tmux_import(client: &Client, mut args: Vec<OsString>) -> Result<(), String> {
    let socket = take_string(&mut args, "tmux socket")?;
    let pane_id = take_string(&mut args, "tmux pane id")?;
    ensure_empty(&args)?;
    let run = client
        .import_tmux(socket, pane_id)
        .await
        .map_err(|error| error.to_string())?;
    print_run(&run)?;
    Ok(())
}

async fn input(client: &Client, mut args: Vec<OsString>) -> Result<(), String> {
    let id = take_run_id(&mut args)?;
    let data = if args.first().is_some_and(|arg| arg == "--stdin") {
        args.remove(0);
        ensure_empty(&args)?;
        let mut data = Vec::new();
        io::stdin()
            .read_to_end(&mut data)
            .map_err(|error| format!("failed to read stdin: {error}"))?;
        data
    } else {
        let data = take_string(&mut args, "input text")?.into_bytes();
        ensure_empty(&args)?;
        data
    };
    client
        .input(id, data)
        .await
        .map_err(|error| error.to_string())?;
    Ok(())
}

async fn resize(client: &Client, mut args: Vec<OsString>) -> Result<(), String> {
    let id = take_run_id(&mut args)?;
    let cols = take_number(&mut args, "columns")?;
    let rows = take_number(&mut args, "rows")?;
    ensure_empty(&args)?;
    client
        .resize(id, TerminalSize { cols, rows })
        .await
        .map_err(|error| error.to_string())?;
    Ok(())
}

async fn stop(client: &Client, mut args: Vec<OsString>) -> Result<(), String> {
    let mut daemon_instance = None;
    let mut operation_key = None;
    while let Some(flag) = args.first().and_then(|value| value.to_str()) {
        match flag {
            "--daemon-instance" => {
                args.remove(0);
                if daemon_instance.is_some() {
                    return Err("--daemon-instance may be supplied only once".to_owned());
                }
                daemon_instance = Some(
                    take_string(&mut args, "daemon instance")?
                        .parse::<DaemonInstanceId>()
                        .map_err(|error| format!("invalid daemon instance: {error}"))?,
                );
            }
            "--operation-key" => {
                args.remove(0);
                if operation_key.is_some() {
                    return Err("--operation-key may be supplied only once".to_owned());
                }
                operation_key = Some(
                    take_string(&mut args, "Stop operation key")?
                        .parse::<StopOperationKey>()
                        .map_err(|error| error.to_string())?,
                );
            }
            _ => break,
        }
    }
    let id = take_run_id(&mut args)?;
    ensure_empty(&args)?;
    let accepted = match (daemon_instance, operation_key) {
        // No retained key to honour: the incarnation can be read off the Stop's
        // own connection instead of spending a round trip to fetch it first.
        (None, None) => client.stop_once(id).await,
        (Some(daemon_instance), Some(operation_key)) => {
            client
                .stop(RecoverableStop {
                    daemon_instance,
                    operation_key,
                    id,
                })
                .await
        }
        _ => {
            return Err(
                "--daemon-instance and --operation-key must be supplied together".to_owned(),
            );
        }
    }
    .map_err(|error| error.to_string())?;
    let disposition = match accepted.receipt.disposition {
        StopDisposition::Graceful => "graceful",
        StopDisposition::Forced => "forced",
    };
    if !print_stdout(format_args!("stop={disposition}"))? {
        return Ok(());
    }
    print_run(&accepted.run)?;
    Ok(())
}

fn present_initial_output(
    snapshot: &ctxmux_protocol::AttachedSnapshot,
    physical_terminal: bool,
    after_byte: u64,
    stdout: &mut impl Write,
    recovery: &mut OutputRecovery,
) -> Result<PendingCarry, String> {
    let mut carry = if physical_terminal {
        terminal_presentation::write_history(snapshot, stdout)
            .map_err(|error| format!("failed to write terminal history: {error}"))?
    } else {
        for chunk in &snapshot.replay.chunks {
            stdout
                .write_all(&chunk.data)
                .map_err(|error| format!("failed to write output: {error}"))?;
        }
        recovery.raw_cursor = Some(
            snapshot
                .replay
                .chunks
                .last()
                .map_or(after_byte, |chunk| chunk.end_byte),
        );
        PendingCarry::default()
    };
    if physical_terminal
        && snapshot
            .run
            .spec
            .as_ref()
            .is_some_and(|spec| spec.terminal_replies.is_some())
    {
        carry.use_native_replies();
    }
    Ok(carry)
}

async fn attach(client: &Client, mut args: Vec<OsString>) -> Result<(), String> {
    let id = take_run_id(&mut args)?;
    let after_byte = if args.is_empty() {
        0
    } else {
        take_number(&mut args, "output byte cursor")?
    };
    ensure_empty(&args)?;
    let physical_terminal = io::stdout().is_terminal();
    let interactive = physical_terminal && io::stdin().is_terminal();
    let (attachment, snapshot) = if physical_terminal {
        client.attach_terminal(id, after_byte).await
    } else {
        client.attach(id, after_byte).await
    }
    .map_err(|error| error.to_string())?;
    if snapshot.replay.truncated {
        eprintln!(
            "ctxmux: output before byte {} is no longer retained",
            snapshot.replay.first_available_byte
        );
    }
    let running = snapshot.run.state.is_running();
    let _raw_mode = (interactive && running)
        .then(RawModeGuard::enable)
        .transpose()?;
    let mut stdout = io::stdout().lock();
    let mut recovery = OutputRecovery {
        run_id: id,
        raw_cursor: None,
    };
    let mut carry = present_initial_output(
        &snapshot,
        physical_terminal,
        after_byte,
        &mut stdout,
        &mut recovery,
    )?;
    stdout
        .flush()
        .map_err(|error| format!("failed to flush output: {error}"))?;
    if !running {
        return Ok(());
    }
    if !interactive {
        let followed = follow_output(&attachment, &mut stdout, &mut carry, &mut recovery).await;
        return followed.and(carry.finish(&mut stdout).map_err(|error| error.to_string()));
    }
    let mut input = TerminalInput::default();
    let followed = follow_terminal(
        &attachment,
        &snapshot.run,
        &mut stdout,
        &mut carry,
        &mut recovery,
        &mut input,
    )
    .await;
    // Freeze input before any fallible presentation or detach work. Even an
    // error ending the view must report what happened to the caller's bytes.
    let unsettled = input.close();
    let finished = carry.finish(&mut stdout).map_err(|error| error.to_string());
    if let Some(unsettled) = unsettled {
        attachment.close();
        let reported = unsettled.report(&mut io::stderr().lock());
        return followed.map(|_| ()).and(finished).and(reported);
    }
    let exit = followed?;
    finished?;
    match exit {
        TerminalExit::Detach => attachment.detach().await.map_err(|error| error.to_string()),
        TerminalExit::Ended => Ok(()),
    }
}

/// The Raw cursor advances only after original bytes have been written and
/// flushed. A screen paint cannot acknowledge a Raw history prefix.
struct OutputRecovery {
    run_id: RunId,
    raw_cursor: Option<u64>,
}

enum TerminalExit {
    Detach,
    Ended,
}

#[derive(Default)]
struct TerminalInput<'a> {
    queue: Arc<TerminalInputQueue>,
    pending: Option<PendingTerminalInput<'a>>,
}

struct UnsettledInput {
    may_have_been_sent: bool,
    not_sent_bytes: usize,
    rejected_bytes: u64,
}

impl UnsettledInput {
    fn report(self, stderr: &mut impl Write) -> Result<(), String> {
        if self.may_have_been_sent {
            writeln!(stderr,
                "ctxmux: closed view with an unconfirmed input result; do not replay it automatically")
                .map_err(|error| format!("failed to report unconfirmed input: {error}"))?;
        }
        if self.not_sent_bytes > 0 {
            writeln!(
                stderr,
                "ctxmux: {} locally buffered input bytes were not sent (not_applied)",
                self.not_sent_bytes
            )
            .map_err(|error| format!("failed to report unsent input: {error}"))?;
        }
        if self.rejected_bytes > 0 {
            writeln!(stderr,
                "ctxmux: {} input bytes were rejected locally after the input buffer filled (not_applied)", self.rejected_bytes)
                .map_err(|error| format!("failed to report rejected input: {error}"))?;
        }
        Ok(())
    }
}

type PendingInput<'a> = Pin<Box<dyn Future<Output = Result<(), ClientError>> + 'a>>;

struct PendingTerminalInput<'a> {
    future: PendingInput<'a>,
    bytes: usize,
    attempted: bool,
}

impl TerminalInput<'_> {
    fn close(self) -> Option<UnsettledInput> {
        let (queued, rejected_bytes) = self.queue.close();
        let may_have_been_sent = self.pending.as_ref().is_some_and(|input| input.attempted);
        let not_sent_bytes = queued
            + self
                .pending
                .filter(|input| !input.attempted)
                .map_or(0, |input| input.bytes);
        (may_have_been_sent || not_sent_bytes > 0 || rejected_bytes > 0).then_some(UnsettledInput {
            may_have_been_sent,
            not_sent_bytes,
            rejected_bytes,
        })
    }
}

async fn follow_terminal<'a>(
    attachment: &'a ctxmux_client::Attachment,
    run: &RunInfo,
    stdout: &mut io::StdoutLock<'_>,
    carry: &mut PendingCarry,
    recovery: &mut OutputRecovery,
    input: &mut TerminalInput<'a>,
) -> Result<TerminalExit, String> {
    let input_enabled = run.capabilities.input;
    let mut applied_size = apply_initial_terminal_size(attachment, run).await?;
    let reader_queue = input_enabled.then(|| Arc::clone(&input.queue));
    let (terminal_tx, mut terminal_rx) = oneshot::channel();
    let mut saturation_reported = false;
    thread::Builder::new()
        .name("ctxmux-terminal-input".to_owned())
        .spawn(move || read_terminal_input(reader_queue.as_deref(), terminal_tx))
        .map_err(|error| format!("failed to start terminal input: {error}"))?;
    let mut resize_signal = applied_size
        .map(|_| signal(SignalKind::window_change()))
        .transpose()
        .map_err(|error| format!("failed to watch terminal resize: {error}"))?;

    loop {
        tokio::select! {
            event = attachment.next_event() => {
                let Some(event) = event.map_err(|error| error.to_string())? else {
                    return Ok(TerminalExit::Ended);
                };
                if !write_event(event, stdout, carry, recovery)? {
                    return Ok(TerminalExit::Ended);
                }
            }
            settled = async {
                match &mut input.pending {
                    Some(input) => {
                        input.attempted = true;
                        input.future.as_mut().await
                    }
                    None => std::future::pending().await,
                }
            } => {
                if let Err(error) = settled {
                    if error.control_disposition() == Some(CommandDisposition::NotApplied) {
                        input.pending = None;
                    }
                    return Err(error.to_string());
                }
                input.pending = None;
            }
            terminal = &mut terminal_rx => {
                if let Ok(TerminalInputEnd::Error(error)) = terminal {
                    return Err(error);
                }
                return Ok(TerminalExit::Detach);
            }
            data = input.queue.next(), if input_enabled && input.pending.is_none() => {
                input.pending = Some(PendingTerminalInput {
                    bytes: data.len(),
                    attempted: false,
                    future: Box::pin(async move {
                        attachment.input(data).await.map(|_| ())
                    }),
                });
            }
            () = input.queue.saturated.notified(), if !saturation_reported => {
                saturation_reported = true;
                let _ = writeln!(io::stderr().lock(),
                    "ctxmux: local input buffer filled. Further input is rejected in this view. Press Ctrl-b d to detach.");
            }
            resized = async {
                match &mut resize_signal {
                    Some(signal) => signal.recv().await,
                    None => std::future::pending().await,
                }
            } => {
                if resized.is_none() {
                    return Err("terminal resize signal stream closed".to_owned());
                }
                let size = current_terminal_size(
                    applied_size.expect("resize signal exists only with an applied size"),
                )?;
                let accepted = attachment
                    .resize(size)
                    .await
                    .map_err(|error| error.to_string())?;
                applied_size = Some(accepted.receipt.applied_size);
            }
        }
    }
}

async fn apply_initial_terminal_size(
    attachment: &ctxmux_client::Attachment,
    run: &RunInfo,
) -> Result<Option<TerminalSize>, String> {
    if !run.capabilities.resize {
        return Ok(None);
    }
    let requested = current_terminal_size(
        run.spec
            .as_ref()
            .map_or(TerminalSize::default(), |spec| spec.initial_size),
    )?;
    let accepted = attachment
        .resize(requested)
        .await
        .map_err(|error| error.to_string())?;
    Ok(Some(accepted.receipt.applied_size))
}

async fn follow_output(
    attachment: &ctxmux_client::Attachment,
    stdout: &mut io::StdoutLock<'_>,
    carry: &mut PendingCarry,
    recovery: &mut OutputRecovery,
) -> Result<(), String> {
    while let Some(event) = attachment
        .next_event()
        .await
        .map_err(|error| error.to_string())?
    {
        if !write_event(event, stdout, carry, recovery)? {
            return Ok(());
        }
    }
    Ok(())
}

fn write_event(
    event: RunEvent,
    stdout: &mut impl Write,
    carry: &mut PendingCarry,
    recovery: &mut OutputRecovery,
) -> Result<bool, String> {
    match event {
        RunEvent::Output { chunk, terminal_query_end_bytes, terminal_reply_projection } => {
            carry
                .write_output(&chunk, terminal_query_end_bytes.as_deref(), terminal_reply_projection.as_ref(), stdout)
                .and_then(|()| stdout.flush())
                .map_err(|error| format!("failed to write output: {error}"))?;
            if let Some(cursor) = &mut recovery.raw_cursor {
                *cursor = chunk.end_byte;
            }
            Ok(true)
        }
        RunEvent::Exited { .. } | RunEvent::Interrupted { .. } => Ok(false),
        RunEvent::ServiceChanged { service } => {
            // Diagnostics stay off the byte-exact PTY output stream. Lifecycle
            // remains independent: unavailable I/O does not manufacture Exited.
            if matches!(service.owner, ctxmux_protocol::NativeOwnerStatus::Stopped { .. })
                || matches!(service.output, ctxmux_protocol::NativeOutputStatus::Unavailable { .. })
                || matches!(service.input.phase, ctxmux_protocol::NativeInputPhase::Unavailable { .. })
                || service.terminal_fault.is_some()
            {
                let _ = writeln!(io::stderr().lock(), "ctxmux: native service {}",
                    serde_json::to_string(&service).map_err(|error| error.to_string())?);
            }
            Ok(true)
        }
        RunEvent::Resized { size, .. } => {
            // Another Client may have resized this Run. A physical terminal is
            // not a daemon-owned emulator and cannot recreate that geometry.
            if io::stdout().is_terminal() && current_terminal_size(size)? != size {
                let _ = writeln!(io::stderr().lock(), "ctxmux: Run geometry is {}x{}; local terminal geometry differs", size.cols, size.rows);
            }
            Ok(true)
        }
        RunEvent::Tmux { .. } => Ok(true),
        RunEvent::ObservationDiscontinuity => Err(
            "attachment lost one or more non-output observations; output replay cannot reconstruct their semantics"
                .to_owned(),
        ),
        RunEvent::Gap {
            latest_output_bytes,
            causes,
        } => {
            let causes = serde_json::to_string(&causes).map_err(|error| error.to_string())?;
            let id = recovery.run_id;
            let resume = match recovery.raw_cursor {
                Some(cursor) => format!(
                    "Raw output was written through byte {cursor} (exclusive). To read the retained suffix, use ctxmux attach {id} {cursor} with the same socket and pipe or redirect stdout."
                ),
                None => format!(
                    "Open a fresh terminal view with ctxmux attach {id} using the same socket."
                ),
            };
            Err(format!(
                "attachment output/view gap at daemon byte {latest_output_bytes} (causes={causes}). {resume}"
            ))
        }
    }
}

fn current_terminal_size(fallback: TerminalSize) -> Result<TerminalSize, String> {
    let (cols, rows) =
        terminal_size().map_err(|error| format!("failed to read terminal size: {error}"))?;
    Ok(normalize_terminal_size(cols, rows, fallback))
}

const fn normalize_terminal_size(cols: u16, rows: u16, fallback: TerminalSize) -> TerminalSize {
    if cols == 0 || rows == 0 {
        fallback
    } else {
        TerminalSize { cols, rows }
    }
}

const TERMINAL_INPUT_READ_BYTES: usize = 1024;
const TERMINAL_INPUT_CHUNK_BYTES: usize = TERMINAL_INPUT_READ_BYTES + 1;
// Fund sixteen full reads, including a held prefix byte, independently of how
// many times stdin returns a shorter read. The in-flight request is separate.
const TERMINAL_INPUT_BUFFER_BYTES: usize = 16 * TERMINAL_INPUT_CHUNK_BYTES;
// A healthy paste can release queue credit before one quarter-second
// interactive wait elapses. The deadline bounds how long the local reader
// defers reading a potential detach while the Run cannot take its input.
const TERMINAL_INPUT_ROOM_WAIT: Duration = Duration::from_millis(250);

#[derive(Default)]
struct TerminalInputQueue {
    state: Mutex<TerminalInputBuffer>,
    available: Notify,
    room: Condvar,
    saturated: Notify,
}

#[derive(Default)]
struct TerminalInputBuffer {
    bytes: VecDeque<u8>,
    // The single stdin reader can hold one routed block while it waits for
    // credit. Closing the queue must account for it before waking that reader.
    waiting_bytes: usize,
    rejected_bytes: u64,
    closed: bool,
}

impl TerminalInputQueue {
    fn enqueue(&self, bytes: &[u8], wait_for_room: bool) -> bool {
        let mut state = self.state.lock().expect("terminal input buffer");
        if wait_for_room {
            state.waiting_bytes = bytes.len();
            (state, _) = self
                .room
                .wait_timeout_while(state, TERMINAL_INPUT_ROOM_WAIT, |state| {
                    !state.closed
                        && state.rejected_bytes == 0
                        && TERMINAL_INPUT_BUFFER_BYTES - state.bytes.len() < bytes.len()
                })
                .expect("terminal input buffer");
            state.waiting_bytes = 0;
        }
        if state.closed {
            return false;
        }
        let accepted = if state.rejected_bytes == 0 {
            bytes
                .len()
                .min(TERMINAL_INPUT_BUFFER_BYTES - state.bytes.len())
        } else {
            // Keep reading local controls, but never submit a suffix once an
            // earlier byte was rejected.
            0
        };
        let rejected = bytes.len() - accepted;
        let first_rejection = rejected != 0 && state.rejected_bytes == 0;
        state.bytes.extend(&bytes[..accepted]);
        state.rejected_bytes = state.rejected_bytes.saturating_add(rejected as u64);
        drop(state);
        if accepted != 0 {
            self.available.notify_one();
        }
        if first_rejection {
            self.saturated.notify_one();
        }
        true
    }

    async fn next(&self) -> Vec<u8> {
        loop {
            let data = {
                let mut state = self.state.lock().expect("terminal input buffer");
                let count = state.bytes.len().min(TERMINAL_INPUT_CHUNK_BYTES);
                (count != 0).then(|| state.bytes.drain(..count).collect())
            };
            if let Some(data) = data {
                self.room.notify_one();
                return data;
            }
            self.available.notified().await;
        }
    }

    fn close(&self) -> (usize, u64) {
        let mut state = self.state.lock().expect("terminal input buffer");
        state.closed = true;
        let unsent = state.bytes.len() + std::mem::take(&mut state.waiting_bytes);
        state.bytes.clear();
        let rejected = state.rejected_bytes;
        drop(state);
        self.room.notify_one();
        (unsent, rejected)
    }
}

enum TerminalInputEnd {
    Detach,
    Closed,
    Error(String),
}

fn read_terminal_input(
    queue: Option<&TerminalInputQueue>,
    terminal: oneshot::Sender<TerminalInputEnd>,
) {
    let mut stdin = io::stdin().lock();
    let mut buffer = [0; TERMINAL_INPUT_READ_BYTES];
    let mut router = PrefixRouter::default();
    loop {
        match stdin.read(&mut buffer) {
            Ok(0) => {
                if let Some(queue) = queue
                    && let Some(data) = router.finish()
                    && !queue.enqueue(&data, false)
                {
                    return;
                }
                let _ = terminal.send(TerminalInputEnd::Closed);
                return;
            }
            Ok(read) => {
                let (data, detach) = router.route(&buffer[..read]);
                if !data.is_empty()
                    && let Some(queue) = queue
                    && !queue.enqueue(&data, !detach)
                {
                    return;
                }
                if detach {
                    let _ = terminal.send(TerminalInputEnd::Detach);
                    return;
                }
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => {
                let _ = terminal.send(TerminalInputEnd::Error(format!(
                    "failed to read terminal input: {error}"
                )));
                return;
            }
        }
    }
}

#[derive(Default)]
struct PrefixRouter {
    prefix: bool,
}

impl PrefixRouter {
    fn route(&mut self, input: &[u8]) -> (Vec<u8>, bool) {
        let mut output = Vec::with_capacity(input.len());
        for &byte in input {
            if self.prefix {
                self.prefix = false;
                if byte == b'd' {
                    return (output, true);
                }
                output.extend_from_slice(&[0x02, byte]);
            } else if byte == 0x02 {
                self.prefix = true;
            } else {
                output.push(byte);
            }
        }
        (output, false)
    }

    fn finish(&mut self) -> Option<Vec<u8>> {
        self.prefix.then(|| {
            self.prefix = false;
            vec![0x02]
        })
    }
}

struct RawModeGuard;

impl RawModeGuard {
    fn enable() -> Result<Self, String> {
        enable_raw_mode()
            .map_err(|error| format!("failed to enable terminal raw mode: {error}"))?;
        Ok(Self)
    }
}

impl Drop for RawModeGuard {
    fn drop(&mut self) {
        let _ = disable_raw_mode();
    }
}

fn take_run_id(args: &mut Vec<OsString>) -> Result<RunId, String> {
    let value = take_string(args, "Run id")?;
    RunId::from_str(&value).map_err(|error| format!("invalid Run id {value:?}: {error}"))
}

fn take_number<T>(args: &mut Vec<OsString>, label: &str) -> Result<T, String>
where
    T: FromStr,
    T::Err: std::fmt::Display,
{
    let value = take_string(args, label)?;
    value
        .parse()
        .map_err(|error| format!("invalid {label} {value:?}: {error}"))
}

fn take_string(args: &mut Vec<OsString>, label: &str) -> Result<String, String> {
    let value = args
        .first()
        .cloned()
        .ok_or_else(|| format!("missing {label}\n\n{}", usage()))?;
    args.remove(0);
    os_string(value, label)
}

fn os_string(value: OsString, label: &str) -> Result<String, String> {
    value
        .into_string()
        .map_err(|_| format!("{label} must be valid UTF-8"))
}

fn ensure_empty(args: &[OsString]) -> Result<(), String> {
    if args.is_empty() {
        Ok(())
    } else {
        Err(format!("unexpected arguments: {args:?}\n\n{}", usage()))
    }
}

/// Render a Run's lifecycle state as one operator-facing token.
fn format_run_state(state: &RunState) -> String {
    match state {
        RunState::Running => "running".to_owned(),
        RunState::Exited { code, signal } => match signal {
            Some(signal) => format!("exited({code}, {signal})"),
            None => format!("exited({code})"),
        },
        RunState::Interrupted { reason } => format!("interrupted({reason:?})"),
    }
}

// A closed downstream pipe is a normal consumer boundary. Propagate every
// other write failure, and unwind normally so terminal/attachment guards run.
fn print_stdout(arguments: std::fmt::Arguments<'_>) -> Result<bool, String> {
    print_line(&mut io::stdout().lock(), arguments)
}

fn print_line(writer: &mut impl Write, arguments: std::fmt::Arguments<'_>) -> Result<bool, String> {
    match writeln!(writer, "{arguments}") {
        Ok(()) => Ok(true),
        Err(error) if error.kind() == io::ErrorKind::BrokenPipe => Ok(false),
        Err(error) => Err(format!("failed to write stdout: {error}")),
    }
}

/// Print one thin `list` row.
///
/// A `list` page carries [`RunSummary`] values, not full `RunInfo`, so this
/// deliberately omits lineage and the durable head that `status` still shows —
/// those live on the fat per-Run record. It keeps the run id first so scripts
/// and the CLI smoke test can still find a Run by grepping the listing.
fn print_summary(run: &RunSummary) -> Result<bool, String> {
    let backend = match run.backend {
        RunBackendKind::Native => "native",
        RunBackendKind::Tmux => "tmux",
    };
    print_stdout(format_args!(
        "{}\t{}\tpid={}\tbackend={}\tattachments={}\thead={}\tretained={}",
        run.id,
        format_run_state(&run.state),
        run.pid
            .map_or_else(|| "unknown".to_owned(), |pid| pid.to_string()),
        backend,
        run.attachments,
        run.latest_output_bytes,
        // Distinct from `head=` on purpose. `head=` is a lifetime total that
        // only grows; `retained=` is what this Run holds right now, and summing
        // it across a listing is how an external harness checks the daemon's
        // fleet-wide retention cap without needing the daemon's own counter.
        run.retained_output_bytes,
    ))
}

fn print_run(run: &RunInfo) -> Result<bool, String> {
    let state = format_run_state(&run.state);
    let lineage = run.lineage.as_ref().map_or_else(
        || "root".to_owned(),
        |lineage| {
            let fidelity = match lineage.fidelity {
                ForkFidelity::LevelA => "level_a",
                ForkFidelity::LevelB => "level_b",
            };
            format!("{}:{fidelity}", lineage.parent)
        },
    );
    let backend = match &run.backend {
        ctxmux_protocol::RunBackend::Native => "native".to_owned(),
        ctxmux_protocol::RunBackend::Tmux { pane_id, .. } => format!("tmux:{pane_id}"),
    };
    print_stdout(format_args!(
        "{}\t{}\tpid={}\tbackend={}\tlineage={}\tattachments={}\thead={}\tdurable_head={}\tsize={}\tnative_service={}",
        run.id,
        state,
        run.pid
            .map_or_else(|| "unknown".to_owned(), |pid| pid.to_string()),
        backend,
        lineage,
        run.attachments,
        run.latest_output_bytes,
        run.durable_output_bytes
            .map_or_else(|| "memory-only".to_owned(), |seq| seq.to_string()),
        // The owner-confirmed size, not `spec.initial_size`: a Run started at 80x24 and
        // resized to 200x87 reports 200x87 here. "unknown" is a real answer --
        // no owner can confirm a tmux pane or a recovered Run -- so it is not
        // filled in from the spec.
        format_current_size(run.current_size),
        serde_json::to_string(&run.native_service).map_err(|error| error.to_string())?
    ))
}

fn format_current_size(size: Option<TerminalSize>) -> String {
    size.map_or_else(
        || "unknown".to_owned(),
        |size| format!("{}x{}", size.cols, size.rows),
    )
}

#[cfg(test)]
mod tests {
    use ctxmux_protocol::{RunEvent, TerminalSize};

    #[test]
    fn closing_input_counts_the_routed_read_waiting_for_room_exactly_once() {
        let input = super::TerminalInput::default();
        let queued = super::TERMINAL_INPUT_BUFFER_BYTES;
        let waiting = b"already read";
        assert!(input.queue.enqueue(&vec![b'a'; queued], false));
        let queue = input.queue.clone();
        let reader = std::thread::spawn(move || queue.enqueue(waiting, true));
        // Observe the actual wait under the queue lock rather than assuming
        // that writing to a PTY is evidence that the CLI has read its bytes.
        while input.queue.state.lock().unwrap().waiting_bytes == 0 {
            assert!(!reader.is_finished(), "reader never waited for room");
            std::thread::yield_now();
        }
        let report = input.close().expect("unsent terminal input");
        assert!(
            !reader.join().unwrap(),
            "the read cannot enter a closed queue"
        );
        assert!(!report.may_have_been_sent);
        assert_eq!(report.not_sent_bytes, queued + waiting.len());
        assert_eq!(report.rejected_bytes, 0);
    }

    #[tokio::test]
    async fn terminal_input_rejects_a_suffix_even_after_buffer_space_returns() {
        let queue = super::TerminalInputQueue::default();
        let funded = super::TERMINAL_INPUT_BUFFER_BYTES;
        let chunk = super::TERMINAL_INPUT_CHUNK_BYTES;
        assert!(queue.enqueue(&vec![b'a'; funded - 1], false));
        assert!(queue.enqueue(b"bREJECTED", false));
        queue.saturated.notified().await;
        assert_eq!(queue.next().await, vec![b'a'; chunk]);
        assert!(queue.enqueue(b"SUFFIX", true));
        for _ in 1..(funded / chunk - 1) {
            assert_eq!(queue.next().await, vec![b'a'; chunk]);
        }
        let mut last = vec![b'a'; chunk - 1];
        last.push(b'b');
        assert_eq!(queue.next().await, last);
        assert_eq!(queue.close(), (0, 14));
        assert!(!queue.enqueue(b"closed", true));
    }

    use super::{
        PrefixRouter, format_current_size, normalize_terminal_size, print_line, write_event,
    };

    #[test]
    fn stdout_pipe_closure_is_distinct_from_other_write_failures() {
        struct FailedWriter(std::io::ErrorKind);
        impl std::io::Write for FailedWriter {
            fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
                Err(std::io::Error::from(self.0))
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        assert!(
            !print_line(
                &mut FailedWriter(std::io::ErrorKind::BrokenPipe),
                format_args!("one row")
            )
            .unwrap()
        );
        assert!(
            print_line(
                &mut FailedWriter(std::io::ErrorKind::PermissionDenied),
                format_args!("one row")
            )
            .unwrap_err()
            .contains("failed to write stdout")
        );
        let mut bytes = Vec::new();
        assert!(print_line(&mut bytes, format_args!("run\thead=1")).unwrap());
        assert_eq!(bytes, b"run\thead=1\n");
    }

    #[test]
    fn status_reports_the_confirmed_size_and_admits_when_there_is_none() {
        assert_eq!(
            format_current_size(Some(TerminalSize {
                cols: 200,
                rows: 87
            })),
            "200x87"
        );
        // A Run nobody can ask -- an imported tmux pane, or one recovered
        // without a live PTY -- says so rather than echoing its requested size.
        assert_eq!(format_current_size(None), "unknown");
    }

    fn route_with_partitions(input: &[u8], boundary_mask: usize) -> (Vec<u8>, bool) {
        let mut router = PrefixRouter::default();
        let mut output = Vec::new();
        let mut start = 0;
        let mut detached = false;

        for boundary in 1..input.len() {
            if boundary_mask & (1 << (boundary - 1)) == 0 {
                continue;
            }
            let (data, detach) = router.route(&input[start..boundary]);
            output.extend(data);
            if detach {
                detached = true;
                return (output, detached);
            }
            start = boundary;
        }

        let (data, detach) = router.route(&input[start..]);
        output.extend(data);
        detached |= detach;
        if !detached && let Some(data) = router.finish() {
            output.extend(data);
        }
        (output, detached)
    }

    fn assert_all_partitions(input: &[u8], expected: (&[u8], bool)) {
        let partition_count = 1usize << input.len().saturating_sub(1);
        for boundary_mask in 0..partition_count {
            let actual = route_with_partitions(input, boundary_mask);
            assert_eq!(
                actual,
                (expected.0.to_vec(), expected.1),
                "partition mask {boundary_mask:#b} changed routing for {input:?}"
            );
        }
    }

    #[test]
    fn terminal_prefix_detaches_without_forwarding_the_control_sequence() {
        let mut router = PrefixRouter::default();
        assert_eq!(router.route(&[b'a', 0x02]), (vec![b'a'], false));
        assert_eq!(router.route(b"d"), (Vec::new(), true));
    }

    #[test]
    fn terminal_prefix_forwards_non_detach_sequences_losslessly() {
        let mut router = PrefixRouter::default();
        assert_eq!(router.route(&[0x02, b'x']), (vec![0x02, b'x'], false));
        assert_eq!(router.finish(), None);
    }

    #[test]
    fn terminal_prefix_routing_is_identical_across_every_read_partition_and_eof() {
        // CLI-03: the complete partition set is small enough to enumerate;
        // no randomized property framework or OS read timing is needed.
        assert_all_partitions(b"plain", (b"plain", false));
        assert_all_partitions(
            &[b'a', 0x02, b'x', b'z'],
            (&[b'a', 0x02, b'x', b'z'], false),
        );
        assert_all_partitions(&[b'a', 0x02], (&[b'a', 0x02], false));
        assert_all_partitions(&[b'a', 0x02, b'd'], (b"a", true));
        assert_all_partitions(&[b'a', 0x02, b'd', b'z'], (b"a", true));
        assert_all_partitions(&[0x02, 0x02], (&[0x02, 0x02], false));

        let mut router = PrefixRouter::default();
        assert_eq!(router.route(&[0x02]), (Vec::new(), false));
        assert_eq!(router.finish(), Some(vec![0x02]));
        assert_eq!(router.finish(), None);
    }

    #[test]
    fn zero_sized_client_terminal_keeps_the_run_size() {
        let fallback = TerminalSize { cols: 80, rows: 24 };
        assert_eq!(normalize_terminal_size(0, 0, fallback), fallback);
        assert_eq!(
            normalize_terminal_size(120, 40, fallback),
            TerminalSize {
                cols: 120,
                rows: 40,
            }
        );
    }

    #[test]
    fn raw_and_terminal_gaps_have_distinct_recovery_instructions() {
        let id = ctxmux_protocol::RunId::new();
        let mut raw = super::OutputRecovery {
            run_id: id,
            raw_cursor: Some(40),
        };
        let mut output = Vec::new();
        let mut carry = super::PendingCarry::default();
        assert!(
            write_event(
                RunEvent::Output {
                    terminal_reply_projection: None,
                    terminal_query_end_bytes: None,
                    chunk: ctxmux_protocol::OutputChunk {
                        start_byte: 40,
                        end_byte: 43,
                        data: b"abc".to_vec(),
                    },
                },
                &mut output,
                &mut carry,
                &mut raw,
            )
            .unwrap()
        );
        assert_eq!(output, b"abc");
        let gap = RunEvent::Gap {
            latest_output_bytes: 200,
            causes: ctxmux_protocol::OutputGapCauses::SUBSCRIBER_LAG,
        };
        let error = write_event(gap.clone(), &mut output, &mut carry, &mut raw).unwrap_err();
        assert!(error.contains("daemon byte 200"));
        assert!(error.contains(&format!("ctxmux attach {id} 43")));

        let mut terminal = super::OutputRecovery {
            run_id: id,
            raw_cursor: None,
        };
        let error = write_event(gap, &mut output, &mut carry, &mut terminal).unwrap_err();
        assert!(error.contains(&format!("ctxmux attach {id} using")));
        assert!(!error.contains("Raw output was written"));
    }

    #[test]
    fn cli_fails_closed_on_non_output_observation_discontinuity() {
        let error = write_event(
            RunEvent::ObservationDiscontinuity,
            &mut Vec::new(),
            &mut super::PendingCarry::default(),
            &mut super::OutputRecovery {
                run_id: ctxmux_protocol::RunId::new(),
                raw_cursor: Some(0),
            },
        )
        .expect_err("CLI cannot repair non-output semantics with byte replay");
        assert!(error.contains("non-output observations"));
        assert!(error.contains("cannot reconstruct"));
    }
}
