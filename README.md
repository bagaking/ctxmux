# ctxmux

> Terminals are views. Runs are durable.

tmux multiplexes terminals. ctxmux multiplexes **Runs**—local processes that
keep running after you close the client.

You can use it by itself. The daemon and CLI are enough. No Node, no SDK, and
no editor. Unix only. `ctxmux` starts `ctxmuxd` when nothing is listening.

## Standalone quick start

```bash
cargo build --workspace
run_id=$(target/debug/ctxmux start -- sh)
target/debug/ctxmux attach "$run_id"
```

That attach is a real terminal session. Type as usual. `Ctrl-b d` detaches.
The shell keeps running. `ctxmux attach "$run_id"` comes back to the current
screen; it does not replay the CSI history of every redraw.

The CLI uses `$XDG_RUNTIME_DIR/ctxmux/ctxmux.sock` when that directory is set,
otherwise a process-temp path. `--socket` or `CTXMUX_SOCKET` selects a
different daemon. Closing the CLI never stops the Run; only `stop` (or daemon
exit, in memory-only mode) does.

Scripts can use `start --json` or `fork --json` to receive the Run or the original
typed failure, including available creation and storage facts. A failed database
transaction can follow a physical launch; follow the
[creation receipt contract](docs/protocol.md#retry-safe-run-creation) before retrying.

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

To keep historical Run metadata across daemon restart, start the daemon
yourself with `--state-dir`:

```bash
target/debug/ctxmuxd --socket target/ctxmux.sock --state-dir target/ctxmux-state
export CTXMUX_SOCKET=target/ctxmux.sock
```

A cold restart or crash does not adopt live PTY control; a previously running
Run is reported as interrupted. In persistent mode, an intentional `SIGHUP`
instead performs an exec-in-place upgrade: the daemon PID, listener, child PID,
PTY control, ordered output cursor, and recoverable-Input retry truth continue
in the incoming image. Existing attachment connections close and reconnect
from their last observed output cursor.

## Configuration: choose persistence, then use the defaults

**Ordinary use requires no resource tuning.** The CLI chooses its socket and
activates a memory-only daemon. Choose `--state-dir` when you need historical
Run identity and committed output after a cold restart; choose `--socket` only
when selecting a different Runtime. Persistence does not preserve live process
control across a crash or host reboot.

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

## Why this exists

A shell, coding agent, or dev server should not die with the window that
launched it. The durable object is the Run: process, PTY, identity, retained
output, and lifecycle. Terminals, editors, CLIs, and automations are
replaceable views.

ctxmux is not an Agent Harness. It does not plan work, schedule agents, or
judge results. It is also not a tmux clone: the tmux adapter observes one
existing pane through public Control Mode and does not take ownership of it.

## Product boundary

ctxmux is a complete Runtime product, not an internal service that requires an
editor or Agent framework. Its daemon, CLI, protocol, and SDK form one
standalone surface for arbitrary commands. Embedding products may add Provider
catalogs, Agent sessions, permissions, semantic events, orchestration, or UI,
but those layers remain clients of ctxmux and are never prerequisites for the
daemon or CLI.

The ownership test is straightforward:

- a fact belongs to ctxmux when it is valid for shells, servers, tests, scripts,
  and Agents, and only the PTY, process, Backend, or daemon owner can prove it;
- a claim belongs to the embedding product when it requires understanding a
  Provider, Agent session, permission, message, task, workspace policy, or UI.

ctxmux can prove that bytes crossed the PTY write boundary and that an owned
process scope exited. It cannot prove that an Agent accepted a prompt, finished
a task, or preserved a provider conversation. See the normative split in
[Architecture](docs/architecture.md#standalone-runtime-boundary).

## Embedding

The TypeScript SDK talks to the same daemon over the same protocol as the CLI.
Use it when a host process should drive Runs; use the CLI when you want to
operate them yourself.

```ts
import { CtxmuxClient, createOperationKey, defineRun } from "@ctxmux/sdk";

const client = new CtxmuxClient({ socketPath: "target/ctxmux.sock" });
const run = await client.start(defineRun("sh"), createOperationKey());
const attachment = await client.attach(run.id);
```

See [`packages/sdk/README.md`](packages/sdk/README.md).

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

- [Vision](docs/vision.md)
- [Architecture](docs/architecture.md)
- [Local protocol](docs/protocol.md)
- [Roadmap](docs/roadmap.md)
- [Contributing](CONTRIBUTING.md)

## Status

Pre-alpha. The daemon owns a real native PTY Run. The CLI and SDK are both
clients of that Run. Interactive attach reconstructs the current screen;
the versioned protocol carries raw PTY bytes as strict padded base64 on
the JSON wire and exposes decoded `Uint8Array` chunks to SDK callers. A
raw-output `Gap` can be recovered by reattaching from the caller's last observed byte cursor; a
non-output observation discontinuity ends that attachment because byte replay
cannot restore the missing semantics. Persistent mode recovers committed
history after cold restart, retains accepted write debt under storage pressure
while preserving reads and healthy controls, and preserves live PTY control across a planned
exec-in-place `SIGHUP` upgrade. Crash-time adoption and host-reboot process
continuity remain unsupported.

To permanently retire an uncertain creation key in its original persistent
Runtime, use `ctxmux --socket <path> creation-retire <key>`. A retained result
returns the original Run without stopping it; a retired result seals the key
against future Start/Fork. After a lost response, use the separate read-only
`creation-retirement <key>` command. Neither command activates a daemon. The
optional SDK methods are `retireCreation(key)` and
`observeCreationRetirement(key)`; memory-only endpoints report unsupported.
See [the exact retirement contract](docs/protocol.md#exact-persistent-creation-retirement)
for uncertainty, permanent storage cost and format activation.
