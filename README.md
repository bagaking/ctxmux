# ctxmux

> Terminals are views. Runs are durable.

tmux multiplexes terminals. ctxmux multiplexes **Runs**—local processes that
keep running after you close the client.

You can use it by itself. The daemon and CLI are enough. No Node, no SDK, and
no editor. Pre-alpha, Unix only. `ctxmux` starts `ctxmuxd` when nothing is listening.

**0.1.1** pairs the CLI, daemon and private TypeScript SDK on protocol 32.
[Release notes](docs/releases/0.1.1.md) cover local packaging and upgrades.
Keep a running protocol 31 daemon in place. It cannot transfer live Runs to
protocol 32.

## Standalone quick start

```bash
cargo build --locked -p ctxmux -p ctxmux-daemon
run_id=$(target/debug/ctxmux start -- sh)
target/debug/ctxmux attach "$run_id"
```

Type `Ctrl-b d` to detach and leave the shell running. Reattach with
`target/debug/ctxmux attach "$run_id"` to see its current screen. Type `exit` in the
shell to end it. Run `target/debug/ctxmux --help` to see the commands.

For byte-exact output, pipe or redirect `attach`. After a gap the CLI reports
the resume cursor for the Raw bytes it wrote. Reattach to the same socket to
read the retained suffix. A terminal view instead opens a fresh presentation.
See the [CLI attach contract](docs/architecture/choices/008-crossterm-interactive-cli.md).

For a new Native Run that needs terminal answers before any view attaches,
select a [reply profile](docs/protocol.md#native-color-and-query-profile)
at Start. Supply the presentation's foreground and background as RGB bytes.

```bash
target/debug/ctxmux start --terminal-replies '{"xterm_sixel_with_default_colors":{"foreground":[171,205,239],"background":[18,52,86]}}' -- sh
```

Omitting the option leaves answers to the presentation. The choice lasts
for the Run. CLI Start grants no clipboard access.

Scripts can use `start --json` or `fork --json` to receive the Run or the original
typed failure, including available creation and storage facts. A failed database
transaction can follow a physical launch; follow the
[creation receipt contract](docs/protocol.md#retry-safe-run-creation) before retrying.
To permanently fence an uncertain creation key, use the separate
[creation retirement procedure](docs/protocol.md#exact-persistent-creation-retirement).

Other commands:

```bash
target/debug/ctxmux list
target/debug/ctxmux status "$run_id"
target/debug/ctxmux stop "$run_id"
```

The short form generates a fresh one-shot Stop identity. When a script must
recover after losing the CLI response, retain the daemon instance from
`ctxmux runtime` and supply one operation key; retry the exact same command:

```bash
target/debug/ctxmux stop \
  --daemon-instance <daemon-instance-uuid> \
  --operation-key deployment-stop-42 \
  "$run_id"
```

Both recovery flags are required together. A successful invocation prints
`stop=graceful` or `stop=forced` from the daemon-owned complete-session receipt.

To keep committed Run history across a daemon restart, start a persistent
Runtime in one terminal.

```bash
target/debug/ctxmuxd --socket target/ctxmux.sock --state-dir target/ctxmux-state
```

Once the socket exists, select it from a second terminal in the same checkout.
The Runtime reports `state_dir` in `runtimeIdPersistence`.

```bash
export CTXMUX_SOCKET=target/ctxmux.sock
target/debug/ctxmux runtime
```

On explicit `SIGINT`, the daemon drains admitted mutations and stops its
published Native Runs. Persistent Runs keep their confirmed exit state and
output across a cold start. If the daemon cannot confirm Stop or durable
settlement, it keeps serving. Use `ctxmux storage <run-id>` to inspect storage
pressure and the committed offset, then send another `SIGINT` after settlement.
During an upgrade, `SIGINT` requests the same cold shutdown if cancellation
wins the final transfer decision.

After an unexpected daemon exit, a previously running Run recovers as
interrupted. In persistent mode, `SIGHUP` requests an exec-in-place
upgrade. Check the [handoff contract](docs/protocol.md#pre-stable-format-fence)
before replacing either executable. On a successful handoff, the daemon PID, listener, child PID,
PTY control, ordered output cursor, and recoverable-Input retry truth continue
in the incoming image. Existing attachment connections close. Clients can
reconnect from their last observed output cursor. Qualify any offline
conversion on a copy before changing a deployment.

## Configuration: choose persistence, then use the defaults

The CLI activates a memory-only daemon by default. Ordinary use requires no
resource tuning.

| Choice                 | Default                                                              | When to change it                                                                                                                                             |
| ---------------------- | -------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Socket                 | `$XDG_RUNTIME_DIR/ctxmux/ctxmux.sock`, otherwise a process-temp path | Select another Runtime with `--socket` or `CTXMUX_SOCKET`.                                                                                                    |
| Persistent state       | Memory-only                                                          | Start `ctxmuxd` with `--state-dir <path>` to retain committed history across cold restart.                                                                    |
| Hot output history     | 1 GiB shared across Runs                                             | Optionally set `hot_output_bytes` to change the in-memory raw replay allowance. This is not a whole-daemon memory limit.                                      |
| Durable output history | Derived from available filesystem resources                          | Optionally set `durable_replay_bytes` to reserve a smaller logical output-history allowance. Database, checkpoints and compaction need additional disk space. |

For example, a persistent daemon with 128 MiB of hot replay and a 4 GiB durable
replay quota:

```bash
target/debug/ctxmuxd \
  --socket target/ctxmux.sock \
  --state-dir target/ctxmux-state \
  --resource-limits '{"hot_output_bytes":134217728,"durable_replay_bytes":4294967296}'
```

History budgets retain a recent window, not permanent archival. Reclamation
reports the actual first available byte and truncation; it preserves retained
Run identity and confirmed byte heads. There is no fixed default Run-count
ceiling or independent 4 MiB per-Run history ceiling. Host FD/PTY availability,
metadata funding and other owner budgets still constrain admission. Actual
storage pressure can prevent new writes even below an explicit history quota.

The advanced `control_state_bytes` setting funds two independent pools.
Input and terminal replies share one pool. Stop, Resize and Signal share
the other. Each defaults to 128 MiB on demand, so combined admission can
reach 256 MiB. A full Input pool cannot consume Stop capacity. A full
lifecycle pool can still refuse a new Stop before it takes effect.

Resource settings apply **when a daemon starts**. `--resource-limits` overrides
`CTXMUX_RESOURCE_LIMITS`; omitted fields use defaults. Connecting to an existing
daemon does not reconfigure it, and a planned exec carries its established
policy. The SDK uses the same startup policy through `activateRuntime`'s
`resourceLimits` option.

Worker counts, queue sizes, WAL staging and handoff budgets are advanced owner
controls, not ordinary setup requirements. The advanced interface has 28 fields;
Input and diagnostic handoff quotas have been removed because their original
control owner already funds that state. Omitted observation memory follows the
selected worker width. Further interface reduction and terminal-memory funding
remain open architecture work. An explicitly small `handoff_bytes` allowance can
refuse planned exec before ownership transfer; the original Runs and exact
receipts remain available. See the complete current
[resource policy](docs/architecture/choices/019-resource-policy-and-honest-qualification.md)
and the [source audit](docs/reviews/runtime-defense-and-configuration-audit.md).

## Product boundary

Use ctxmux when a shell, server, script, or coding agent needs to survive the
client that launched it. The daemon owns each native Run's identity, process,
PTY, lifecycle, and retained output. After a client disconnects, another client
can reconnect to the same Runtime, attach to the original Run by ID, and
read from a retained byte offset. The tmux adapter observes an existing pane
through public Control Mode. tmux keeps ownership of that pane.

An embedding product can give the same Run a terminal view or associate it
with an Agent session. For example, ctxmux can report the bytes written to a
PTY. The product needs evidence from the Provider to say that an Agent
accepted a prompt. See the [runtime ownership contract](docs/architecture.md#standalone-runtime-boundary).

## Embedding

The TypeScript SDK talks to the same daemon over the same protocol as the CLI.
Use it when a host process should drive Runs; use the CLI when you want to
operate them yourself. This example uses the explicit socket from the
persistent Runtime above. To start the daemon from TypeScript, see
[SDK activation](packages/sdk/README.md#activate-a-local-runtime).

```ts
import { CtxmuxClient, createOperationKey, defineRun } from "@ctxmux/sdk";

const client = new CtxmuxClient({ socketPath: "target/ctxmux.sock" });
const run = await client.start(defineRun("sh"), createOperationKey());
const attachment = await client.attach(run.id);
```

After an output gap, an SDK client can reattach from the last observed byte
cursor to read the retained suffix. See the [SDK guide](packages/sdk/README.md).

### Fence dispatch to one Runtime

Automation that must not mutate a replacement Runtime should retain the exact
`RuntimeIdentity` observed on a trusted connection and require it on later
business calls:

```ts
import {
  CtxmuxClient,
  RUNTIME_CAPABILITY_NATIVE_RECOVERABLE_STOP,
} from "@ctxmux/sdk";

const socketPath = "target/ctxmux.sock";
const observed = await new CtxmuxClient({ socketPath }).runtimeInfo();
const guarded = new CtxmuxClient({
  socketPath,
  expectedRuntimeIdentity: observed,
  requiredCapabilities: {
    [RUNTIME_CAPABILITY_NATIVE_RECOVERABLE_STOP]: 1,
  },
});

await guarded.list();
```

The TypeScript and Rust clients compare the complete expected identity and
capability requirements against Hello on the same connection that would carry
the Request or Attach frame. A mismatch returns a typed client-local error and
sends no business frame. `runtimeInfo()` remains a raw diagnostic path; the
Rust equivalents are `Client::with_expected_runtime_identity` and
`Client::with_required_capabilities`.

## Read-only tmux import

```bash
target/debug/ctxmux tmux-list <tmux-socket>
target/debug/ctxmux tmux-import <tmux-socket> %0
target/debug/ctxmux attach <imported-run-id>
```

Import binds one pane identity at that moment. Input, resize, stop, and fork
are rejected. Closing the ctxmux client leaves the tmux pane running.
`Ctrl-b d` still detaches the local view. Import is memory-only and is rejected
when the daemon runs with `--state-dir`. Details live in
[Architecture](docs/architecture.md) and [Protocol](docs/protocol.md).

## Docs

- [Product vision](docs/vision.md) explains which work belongs in ctxmux.
- [Architecture](docs/architecture.md) defines owners and recovery guarantees.
- [Local protocol](docs/protocol.md) specifies client operations and wire behavior.
- [Roadmap](docs/roadmap.md) lists milestones and their acceptance criteria.
- [Protocol 32 benchmark results](docs/reviews/protocol-32-benchmark.md) report the measured builds and outstanding limits.
- [Benchmark standard](docs/benchmark-standard.md#public-terminal-probe-and-desktop-echo) distinguishes shared capture, independent probes, and desktop echo.
- [Contributing](CONTRIBUTING.md)
