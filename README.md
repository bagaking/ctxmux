# ctxmux

**Start a process in one client. Pick it up in another.**

tmux multiplexes terminals. ctxmux multiplexes **Runs**—with context intact.
A Run is a local process with an ID, a terminal and a retained output history.
Close your terminal, restart your editor or disconnect an SDK client. The
daemon keeps the native process alive so you can return to the same shell,
test or dev server.

[Quick start](#standalone-quick-start) · [TypeScript SDK](packages/sdk/README.md) · [Benchmarks](#benchmarks) · [Contributing](CONTRIBUTING.md)

Pre-alpha · Unix · Rust CLI and daemon · Optional TypeScript SDK · [Apache 2.0](LICENSE)

## Standalone quick start

From a checkout with Rust 1.96, build the CLI and daemon together. No Node.js
or editor is required. This demo uses a checkout-local socket. The CLI
starts `ctxmuxd` on demand.

```bash
cargo build --locked -p ctxmux -p ctxmux-daemon
export CTXMUX_SOCKET=target/ctxmux.sock
run_id=$(target/debug/ctxmux start -- sh)
target/debug/ctxmux attach "$run_id"
```

Inside the new shell, run `echo $$` to print its PID. Press **Ctrl-b**, then
**d** to detach. Back in the launching terminal, inspect and reattach.

```bash
target/debug/ctxmux status "$run_id"
target/debug/ctxmux attach "$run_id"
```

Run `echo $$` again. The PID is the same. Type `exit` to end the shell.
If you closed the launching terminal, select the same socket from the
checkout and use `target/debug/ctxmux list` to find your Run ID.

> **Terminals are views. Runs are durable.** The shell survives client
> disconnects. [Persistence](#keep-history-across-restarts) keeps committed
> history across a daemon restart. It cannot revive a process that has exited.

## Pick a view

| What you need                           | How to get it                                                                                                                                                                                       |
| --------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| An interactive terminal                 | `attach` in a terminal restores a presentation. Use **Ctrl-b d** to leave it running.                                                                                                               |
| A byte stream for a script              | Redirect `attach` or pipe it to a consumer. After a gap, resume with `attach <run-id> <after-byte>` on the same Runtime. [CLI behavior](docs/architecture/choices/008-crossterm-interactive-cli.md) |
| A fixed output range or a hidden screen | [Read a page](packages/sdk/README.md#read-without-subscribing) without keeping a subscription open.                                                                                                 |
| A pane already owned by tmux            | [Import a read-only view](#read-only-tmux-import) through tmux Control Mode.                                                                                                                        |

<details>
<summary>Answer terminal queries before the first view attaches</summary>

By default the presentation answers terminal queries. If a native program
needs answers before the first view attaches, choose a
[reply profile](docs/protocol.md#native-color-and-query-profile) at launch.
Supply the foreground and background RGB values for that presentation.

```bash
target/debug/ctxmux start --terminal-replies '{"xterm_sixel_with_default_colors":{"foreground":[171,205,239],"background":[18,52,86]}}' -- sh
```

The profile lasts for the Run. CLI Start grants no clipboard access.

</details>

### Read-only tmux import

Use a memory-only Runtime. Select the server socket and choose a pane ID
from the listing.

```bash
target/debug/ctxmux tmux-list "$tmux_socket"
target/debug/ctxmux tmux-import "$tmux_socket" "$pane_id"
```

Attach to the returned Run ID as usual. Detaching leaves the pane running.
tmux owns the pane. Input, resize, stop and fork through ctxmux are rejected.
See [pane identity and limitations](packages/sdk/README.md#discover-and-observe-a-tmux-owned-pane).

## Embedding

The CLI and SDK use the same local protocol. An editor can inspect a shell
started by the CLI, attach to it and later close just its own view. With the
private `@ctxmux/sdk` package and the socket from the quick start, pass a
live Run ID to this function.

```ts
import { CtxmuxClient, type RunId } from "@ctxmux/sdk";

const client = new CtxmuxClient({ socketPath: "target/ctxmux.sock" });

export async function inspectShell(id: RunId) {
  const view = await client.attach(id);
  try {
    return view.snapshot.run.pid;
  } finally {
    await view.detach();
  }
}
```

The [SDK guide](packages/sdk/README.md) covers starting a Run, reading
events and keeping input independent of a view. A PTY write receipt tells
you which bytes were applied. Only the application inside the Run can say
whether it accepted a command or a prompt.

### Fence dispatch to one Runtime

For automation, retain the identity from a trusted connection. Require it
and the capabilities you need on the connection that carries the operation.
A mismatch fails locally before dispatch. See the
[endpoint example](packages/sdk/README.md#inspect-the-runtime-endpoint).
Rust clients use `Client::with_expected_runtime_identity` and
`Client::with_required_capabilities`.

<details>
<summary>Retry CLI operations after losing a response</summary>

Use `start --json` or `fork --json` to preserve typed failures. A process may
have launched even if a database transaction failed. Keep the operation key
and check the [creation receipt](docs/protocol.md#retry-safe-run-creation)
before retrying. [Retiring a key](docs/protocol.md#exact-persistent-creation-retirement)
permanently fences an uncertain creation.

For a one-off Stop, run `target/debug/ctxmux stop "$run_id"`. For a retry
after a lost response, save the daemon instance from `target/debug/ctxmux runtime`
and choose a unique operation key **before the first attempt**. Repeat the
same command with both values unchanged.

```bash
target/debug/ctxmux stop --daemon-instance "$daemon_id" \
  --operation-key "$stop_key" "$run_id"
```

A completed Stop reports `stop=graceful` or `stop=forced` for the entire
owned process session. See the [Stop contract](docs/protocol.md#recoverable-native-stop).

</details>

## Keep history across restarts

Start a persistent daemon on a separate socket in one terminal. This
example stores data under `target` for a disposable trial. For long-lived
Runs choose a private state directory outside the build tree.

```bash
target/debug/ctxmuxd --socket target/history.sock --state-dir target/ctxmux-state
```

From a second terminal in the same checkout, select that socket. Look for
`state_dir` in `runtimeIdPersistence`.

```bash
export CTXMUX_SOCKET=target/history.sock
target/debug/ctxmux runtime
```

- **Orderly shutdown.** `SIGINT` drains admitted changes and stops published
  native Runs. If Stop or storage settlement is uncertain, the daemon keeps
  serving. Inspect `ctxmux storage <run-id>` and retry after settlement.
- **Unexpected exit.** On cold start, previously running Runs recover as
  interrupted. Committed output and confirmed exit state remain available.
- **Planned upgrade.** Persistent mode supports `SIGHUP` for a compatible
  in-place handoff. Existing attachments close. Reconnect from the last
  observed cursor. Check the [handoff rules](docs/protocol.md#pre-stable-format-fence)
  before replacing either binary.

**Upgrading an existing installation?** The local 0.1.1 package pairs the
CLI, daemon and private SDK on protocol 32. Earlier daemons can use an
incompatible handoff format even on protocol 32. Keep the original daemon
serving and follow the [upgrade notes](docs/releases/0.1.1.md).

## Configuration: choose persistence, then use the defaults

Ordinary use requires no tuning. Select the Runtime with `--socket` or
`CTXMUX_SOCKET`. The default is `$XDG_RUNTIME_DIR/ctxmux/ctxmux.sock`
when available, otherwise a socket in the system temporary directory.

| Setting                | Default                           | Scope                                                                                      |
| ---------------------- | --------------------------------- | ------------------------------------------------------------------------------------------ |
| `--state-dir`          | Memory only                       | Retain committed history across cold restarts when a directory is supplied.                |
| `hot_output_bytes`     | 1 GiB                             | In-memory replay across all Runs. Other daemon memory is separate.                         |
| `durable_replay_bytes` | Derived from filesystem resources | Logical replay bytes. Allow extra disk space for the database, checkpoints and compaction. |

History is a moving window. Reclamation reports truncation and the first
available byte. It preserves retained Run identity and confirmed output
offsets. PTYs, file descriptors, metadata and disk space can still run out.
An explicit quota cannot guarantee physical writes.

To set 128 MiB of hot replay and 4 GiB of durable replay, include the
following flag **when starting** the persistent daemon.

```bash
target/debug/ctxmuxd --socket target/history.sock --state-dir target/ctxmux-state \
  --resource-limits '{"hot_output_bytes":134217728,"durable_replay_bytes":4294967296}'
```

The flag overrides `CTXMUX_RESOURCE_LIMITS`. Omitted fields use defaults.
Connecting to a running daemon leaves its policy unchanged. Planned exec
preserves it. The SDK uses `resourceLimits` during
[activation](packages/sdk/README.md#resource-configuration).

<details>
<summary>How control limits protect Stop under input pressure</summary>

The [advanced resource policy](docs/architecture/choices/019-resource-policy-and-honest-qualification.md#user-configuration-contract)
covers every control. In particular, `control_state_bytes` funds two pools
of 128 MiB each by default, allocated on demand. Input and terminal replies
share one. Stop, Resize and Signal share the other. Input pressure leaves
Stop capacity intact, but a full lifecycle pool can refuse a new Stop.

</details>

## Benchmarks

[Throughput and latency analysis](docs/reviews/reader-throughput.md) shows
how setup time changes the result and why a busy shared observer can report
seconds of delay. See the [earlier protocol comparison](docs/reviews/protocol-32-benchmark.md)
for the tmux baseline and the [benchmark standard](docs/benchmark-standard.md#public-terminal-probe-and-desktop-echo)
for the distinction between a protocol probe and a visible keystroke.
These are measurements of specific builds and workloads.

## Docs

If a Run behaves unexpectedly, include the CLI and daemon versions,
the smallest reproducer and what you expected to survive a disconnect.
Remove private output before sharing a trace.

[Vision](docs/vision.md) · [Architecture](docs/architecture.md) ·
[Local protocol](docs/protocol.md) · [Roadmap](docs/roadmap.md) ·
[Build a local package](docs/release.md) · [Contribute](CONTRIBUTING.md)
