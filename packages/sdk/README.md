# `@ctxmux/sdk`

TypeScript client for one local ctxmux daemon. It has no runtime dependencies
on Electron, React, an editor, or the Rust implementation.

Use the private `@ctxmux/sdk` 0.1.1 archive with the protocol 32 binaries from
the same [local artifact set](../../docs/release.md). Read the archive path
and SHA-256 from `manifest.json` before installing. Hosts that pin a file
dependency must update both the filename and lockfile integrity.
See the [upgrade notes](../../docs/releases/0.1.1.md) before connecting to an
existing Runtime.

| Goal                                    | Start here                                                                                                                    |
| --------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------- |
| Launch or reuse a daemon                | [Activate a local Runtime](#activate-a-local-runtime)                                                                         |
| Target a known daemon                   | [Inspect and fence the endpoint](#inspect-the-runtime-endpoint)                                                               |
| Copy bytes or refresh a hidden terminal | [Read without subscribing](#read-without-subscribing)                                                                         |
| Follow a live process                   | [Attach to a Run](#attach-to-a-run)                                                                                           |
| Handle a lost response                  | [Start or Fork](#recover-a-creation-result) · [Input](#recover-a-native-input-result) · [Stop](#recover-a-native-stop-result) |
| Drive a Run independently of its view   | [Ordered Input](#independent-ordered-input)                                                                                   |

## Connect and start a Run

Use the socket of a running `ctxmuxd`. If you do not already have a Runtime,
start one with [SDK activation](#activate-a-local-runtime) or the
[standalone daemon instructions](../../README.md#standalone-quick-start).

```ts
import {
  CtxmuxClient,
  CtxmuxCommandError,
  CtxmuxUnsupportedCapabilityError,
  RUNTIME_CAPABILITY_NATIVE_RECOVERABLE_STOP,
  RUNTIME_CAPABILITY_NATIVE_START,
  RUNTIME_CAPABILITY_PERSISTENT_STATE,
  createOperationKey,
  defineRun,
  inputOperationKey,
  stopOperationKey,
} from "@ctxmux/sdk";

const client = new CtxmuxClient({
  socketPath: "target/ctxmux.sock",
  requiredCapabilities: { [RUNTIME_CAPABILITY_NATIVE_START]: 1 },
});
const operationKey = createOperationKey(); // retain until disposition is known
const run = await client.start(
  defineRun("sh", {
    cwd: process.cwd(),
    initialSize: { cols: 120, rows: 40 },
  }),
  operationKey,
);
```

`CtxmuxClient` is a stateless connector. Calls such as `start`, `list`,
`status`, `fork`, `input`, `resize`, and `stop` use short-lived protocol connections.
Closing the SDK process does not stop a daemon-owned Run.

## Inspect the Runtime endpoint

```ts
const runtime = await client.runtimeInfo();
console.log(
  runtime.daemonInstanceId,
  runtime.runtimeId,
  runtime.runtimeIdPersistence,
  runtime.buildId,
  runtime.protocolGeneration,
  runtime.platform,
  runtime.arch,
  runtime.capabilities,
);
```

`runtimeId` names the logical Runtime. `runtimeIdPersistence` is `daemon` when
that identity lasts one memory-only daemon lifetime and `state_dir` when the
selected state directory preserves it. Persistent cold replacement keeps the
Runtime ID while changing `daemonInstanceId`; memory-only cold replacement
changes both; a validated planned exec keeps both.

`buildId` is an opaque daemon-authored label that may change on exec. Compare
it exactly; do not parse it or treat it as a commit, binary hash, signature, or
attestation. `platform` and `arch` use Rust serving-build vocabulary from
`std::env::consts`: an Apple Silicon macOS build reports `macos` and `aarch64`,
not Node's `darwin` and `arm64`. These are build facts, not host probes.

The flat capability record declares the highest fully implemented version for
each exact endpoint key. The complete initial catalog, mode availability, and
safe-integer domain are owned by [the protocol contract](../../docs/protocol.md#connection-state).
An absent key is unsupported; an advertised version satisfies a requirement
only when it is greater than or equal to the requested version.

Identity and capability requirements are local to one client and are checked
against Hello on the same connection before a business Request or Attach
frame. Retain the exact `RuntimeIdentity` returned by a trusted connection and
pass it as `expectedRuntimeIdentity` to fence later dispatch without a
`runtimeInfo()` preflight race. `runtimeInfo()` itself remains raw inspection,
so a different live Runtime can still be diagnosed:

```ts
const inspector = new CtxmuxClient({ socketPath: "target/ctxmux.sock" });
const observed = await inspector.runtimeInfo();
const persistentClient = new CtxmuxClient({
  socketPath: "target/ctxmux.sock",
  expectedRuntimeIdentity: observed,
  requiredCapabilities: { [RUNTIME_CAPABILITY_PERSISTENT_STATE]: 1 },
});

const current = await persistentClient.runtimeInfo(); // ignores local requirements
try {
  await persistentClient.list(); // requirements apply before dispatch
} catch (error) {
  if (error instanceof CtxmuxUnsupportedCapabilityError) {
    console.error(
      error.code, // "unsupported_capability"
      error.capability,
      error.requiredVersion,
      error.advertisedVersion, // undefined when absent
    );
  }
}
```

On a Runtime that advertises `native.list_live`, use
`listLive(signal?)` or `listLivePage(after, limit, signal?)` to enumerate
current live owners. Use `status(runId, { signal })` to resolve a known Run
even after it leaves the live set. A caller can abort those observes by closing
its own connection. Use `list()` to read the retained catalogue.

Keys are compared exactly; the SDK does not whitelist, normalize, infer them
from an operation, or send them on the wire. A mismatch closes before business
dispatch and never authorizes fallback. Raw inspection still validates the
wire shape and protocol generation. Endpoint capabilities do not guarantee
that a particular Run, target, external tmux server, or caller plan is usable.
`run.capabilities` remains the per-Run Backend truth, while Integration
detection and materialization capabilities remain host-local Integration truth.

## Activate a local Runtime

Use `activateRuntime` (or its `connectOrActivate` alias) when the embedding
application wants one explicit connect-or-spawn transaction. The helper accepts
the daemon `executable`, a caller-owned Unix `socketPath`, and optional
`stateDir`, `env`, `deadline`/`timeoutMs`, and `childDisposition` values. It
never chooses a binary, downloads anything, edits global configuration, or
falls back to SSH. `env` is an overlay copied for the child; it does not mutate
`process.env`.

```ts
import {
  activateRuntime,
  CtxmuxActivationConflictError,
  CtxmuxActivationError,
} from "@ctxmux/sdk";

const activation = await activateRuntime({
  executable: "target/debug/ctxmuxd",
  socketPath: "target/ctxmux.sock",
  stateDir: "target/ctxmux-state",
  timeoutMs: 30_000,
  childDisposition: "detached",
  requiredCapabilities: { "native.start": 1 },
});

const run = await activation.client.start({
  program: "sh",
  args: ["-c", "printf 'hello\\n'; sleep 30"],
  cwd: null,
  env: {},
  initial_size: { cols: 80, rows: 24 },
  declared_inputs: [],
});

await activation.dispose(); // client-only: the daemon and Run remain alive
```

Activation first `lstat`s the target without following symlinks, probes an
existing socket with the public versioned Hello, and reuses it only when
the requested Runtime identity/build/capabilities match. An inactive Unix
socket is treated as stale; the daemon performs its own identity-checked socket
cleanup. If a launch is needed, the helper passes `--readiness-fd 3` and waits
for the daemon's `ctxmux.daemon-ready.v1` record. It then requires the record's
`daemon_instance` to equal the `daemonInstanceId` in a public Hello before
returning. Concurrent launchers therefore converge on the Runtime that proves
both conditions rather than relying on a delay.

A launcher that fails is still followed by a search for the activator that won
the socket path, because a loser must reuse the Runtime that beat it. That
search reads the socket path as evidence: a path that exists but does not yet
serve Hello means a winner is mid-handshake and keeps the caller's full
deadline, while a path nothing has bound is bounded by a short grace window.
A launcher that simply crashed is therefore reported as `launcher_exited` when
the crash is observed rather than when the deadline expires, and a winner that
binds inside that window is still found and reused.

The returned `RuntimeActivation` exposes the selected `client`, immutable
`runtime` identity, `spawned`, `childPid`, `socketPath`, and `disposed` state.
`dispose()` only releases the SDK handle. The Node process may exit while the
detached daemon owns its Runs; a later clean `CtxmuxClient` can reconnect and
replay the same Run. Call `shutdown()` (or `dispose({ shutdown: true })`) only
when this activation spawned the daemon. A reused activation cannot terminate
an existing daemon. Once readiness and Hello establish the spawned daemon's
identity, shutdown sends SIGINT and waits up to 30 seconds for the daemon to
stop its Runs, finish persistence, and exit with code zero. On timeout or
unsuccessful exit it reports `cleanup_failed`. A daemon that is still serving
keeps ownership of its Runs, and callers can retry shutdown through the same
handle. Socket cleanup checks the proven device/inode identity and a final
liveness probe.

Failures are typed `CtxmuxActivationError` values. `CtxmuxActivationTargetError`
reports an ordinary file, directory, symlink, permission boundary, or target
race; `CtxmuxActivationConflictError` reports identity, build, capability,
protocol, or probe conflicts; `CtxmuxActivationLaunchError` reports spawn and
early-exit failures; and `CtxmuxActivationReadinessError` reports timeout,
malformed/closed readiness, or readiness/Hello disagreement. These errors fail
closed: an incompatible live endpoint is left running, and an ordinary file,
symlink, stale replacement, or unrelated socket is never unlinked by the SDK.
The helper owns only the child it started and has no credential, Electron,
plugin-discovery, Provider, or remote-runtime policy.

An activation deadline limits one wait. It never kills a still-live daemon.
When a spawned owner's selection remains unconfirmed, the typed error's
`pending` property exposes a `RuntimeActivationPending` handle with the original
`childPid` and `socketPath`. Keep that handle and call `pending.wait({ timeoutMs })`
to continue the same readiness observation; do not launch another daemon.
Partial readiness records and late completion survive the first wait. Success
still requires the original record and matching Hello. Malformed or mismatched
records remain explicit errors, without terminating a possibly healthy owner.

```ts
try {
  await activateRuntime(options);
} catch (error) {
  if (!(error instanceof CtxmuxActivationError) || !error.pending) throw error;
  // Present the unconfirmed state while the original daemon continues.
  const activation = await error.pending.wait({ timeoutMs: 30_000 });
  await activation.client.ping();
}
```

`pending.dispose()` leaves the daemon and observation alive and unreferenced;
neither prevents the caller process from exiting. `pending.shutdown()` or
`pending.dispose({ shutdown: true })` explicitly terminates only the child that
this activation spawned. If the endpoint has published a socket, shutdown
waits for the original launcher to exit after SIGINT. A failed readiness observation alone
cannot prove socket ownership, so cleanup leaves an unproven socket in place. A launcher that
has actually exited keeps the existing typed failure and concurrent-winner
selection behavior. The wire protocol and CLI are unchanged.

Pending and selected handles share one activation owner. Explicit shutdown
through either handle closes later and in-flight selection; it cannot return a
cached success after that shutdown. Both handles expose `observation` and
`onObservation(listener)`. Subscription immediately delivers the current
snapshot and returns an unsubscribe function. The snapshot separates the
original child's exit, readiness publication or rejection, bounded stderr,
diagnostic-channel failure, last unsuccessful selection observation, confirmed
selection, and explicit shutdown intent. A missing exit is not proof of health;
a published readiness record is not proof of matching Hello. A failed selection
does not prevent another wait, successful selection clears `selectionFailure`,
and an older wait cannot overwrite that success with a late failure.

```ts
const stopObserving = pending.onObservation((observation) => {
  // Render these facts; a late "published" can wake another pending.wait().
  // Only that completed wait grants a selected identity-fenced client.
  renderStartup(observation);
});
const activation = await pending.wait({
  timeoutMs: 5_000,
  signal: readerAbort.signal,
});
stopObserving();
```

`activateRuntime` and `pending.wait` accept `signal`. Aborting ends only that
reader with `observation_cancelled`, releases its timers and subscriptions, and
retains a spawned child's pending handle and original readiness observation.
Other readers and Runs continue. For separate bounded read-only discovery,
`client.runtimeInfo(signal)` uses the same cancellable public Hello connection;
it does not grant startup provenance or spawn a replacement. Listener exceptions
cannot change the activation owner or another subscriber; hosts should handle
their own presentation errors.

### Resource configuration

Omit `resourceLimits` for ordinary activation. Select `stateDir` when historical
Run identity and committed output must survive cold restart. Resource policy is
applied only when this activation starts a daemon; it does not reconfigure a
Runtime that is already serving.

When the host needs an explicit raw-history allowance, use the two aggregate
history fields:

```ts
const activation = await activateRuntime({
  executable: "target/debug/ctxmuxd",
  socketPath: "target/ctxmux.sock",
  stateDir: "target/ctxmux-state",
  resourceLimits: {
    hot_output_bytes: 134_217_728,
    durable_replay_bytes: 4_294_967_296,
  },
});
```

The two fields limit retained replay bytes. A reader can encounter
truncation as history moves forward. See the
[root configuration guide](../../README.md#configuration-choose-persistence-then-use-the-defaults)
for defaults and activation, and the
[resource policy](../../docs/architecture/choices/019-resource-policy-and-honest-qualification.md#user-configuration-contract)
for advanced fields, admission and pressure.

## Recover a creation result

`start` and `fork` accept an optional caller-retained creation operation key.
While the resulting Run is retained, an exact same-key request returns its current
`RunInfo` instead of spawning another process. Different semantics return
`creation_conflict`. Keys are byte-exact, non-empty, well-formed JavaScript
strings whose UTF-8 encoding is at most 128 bytes. Lone UTF-16 surrogates are
rejected instead of being silently replaced during UTF-8 encoding. Keys last
only with the Run in its memory or persistent retention class; they are not
Session IDs, tags, credentials, or a global exactly-once claim. A call that
omits the key gets a fresh UUID and therefore cannot be manually retried after
an uncertain response.

A rejected request may expose `CtxmuxProtocolError.creationFailure` with the
exact `operation_key` and `disposition`. `not_applied` proves this dispatch was
refused before launch; `unknown` preserves possible process effects, including
a child launched before its database transaction rolled back. Optional
`storageFailure` independently preserves the storage stage, engine codes,
system errno and transaction outcome. Missing facts are not negative receipts.
The SDK never resends creation automatically. A lost response does not itself
prove that a retained mapping exists, and a later `not_applied` response cannot
erase an earlier unknown result for a reused key. See the
[creation failure contract](../../docs/protocol.md#retry-safe-run-creation)
for retention and physical-effect boundaries.

## Recover a native Input result

Retain the complete operation until its disposition is known. If the response
is lost, a fresh client can retry that exact operation against the same daemon
incarnation without writing the bytes a second time:

```ts
const current = await client.status(run.id);
if (current.applied_input_bytes === null) {
  throw new Error("Run has no current native Input cursor");
}

const operation = {
  daemonInstance: await client.daemonInstance(),
  operationKey: inputOperationKey(),
  runId: run.id,
  expectedByte: current.applied_input_bytes,
  data: "continue\n",
};

const reconnected = new CtxmuxClient({ socketPath: "target/ctxmux.sock" });
const { receipt } = await reconnected.recoverableInput(operation);
console.log(receipt.start_byte, receipt.end_byte);
```

The operation is recoverable only while its bounded Run-local result remains
retained and the original daemon incarnation is still serving. Use a fresh key
for each new logical Input. `receipt` proves the exact half-open byte range
applied at the daemon-owned PTY write boundary; it does not prove that the
target process read, understood, acknowledged, or replied to those bytes.

## Recover a native Stop result

Prepare and retain the complete operation before sending Stop. `prepareStop`
checks `native.recoverable_stop: 1`, captures the exact daemon incarnation, and
does not mutate the Run:

```ts
const stopOperation = await client.prepareStop(run.id, stopOperationKey());

try {
  const { receipt } = await client.stop(stopOperation);
  console.log(receipt.disposition); // "graceful" or "forced"
} catch (error) {
  if (
    !(error instanceof CtxmuxCommandError) ||
    error.disposition !== "unknown"
  ) {
    throw error;
  }
  // Transport loss made the first response unknown; keep the operation.
  const replacement = new CtxmuxClient({
    socketPath: "target/ctxmux.sock",
    requiredCapabilities: {
      [RUNTIME_CAPABILITY_NATIVE_RECOVERABLE_STOP]: 1,
    },
  });
  const { receipt } = await replacement.stop(stopOperation);
  console.log(receipt.disposition);
}
```

The same key and Run join an in-flight Stop or replay its retained receipt. A
different key for that Run, or the same key for another retained Run, throws
`CtxmuxCommandError` with `stop_operation_conflict` before mutation. The record
lasts until the exact Run is collected and survives a validated planned exec;
it does not survive a cold daemon replacement. A new daemon therefore rejects
the old operation with `daemon_instance_mismatch` instead of guessing whether
an old process was stopped.

An attachment uses the same retained operation:

```ts
const attachment = await client.attach(run.id);
const stopOperation = await client.prepareStop(run.id);
const { receipt, commandId } = await attachment.stop(stopOperation);
```

`commandId` correlates the result on that attachment only. If the connection
loses the result, retry `client.stop(stopOperation)` with a fresh client; never
turn the attachment command ID into a retry key.

If the Run may already be terminal and the caller needs both the retained Stop
receipt and a fresh attachment, carry the operation in the initial composite
request:

```ts
const { attachment, stop } = await client.attachRecoverableStop(stopOperation);
console.log(stop.receipt.disposition);
for await (const event of attachment.events()) {
  // retained replay is in attachment.snapshot; this stream ends after terminal
}
```

Ordinary `attach()` stays observation-only and reaches EOF after its one
terminal event. It never waits for a possible later Stop command. The explicit
composite is the race-free path when recovery intent must exist before that EOF.

## Discover and observe a tmux-owned pane

Supply the server socket (`tmuxSocket`) and the user's chosen pane
(`selectedPaneId`) to a memory-only Runtime.

```ts
const { tmuxVersion, panes } = await client.discoverTmux(tmuxSocket);
const pane = panes.find((item) => item.pane_id === selectedPaneId);
if (!pane) throw new Error("selected pane unavailable");

const run = await client.importTmux(pane.socket_path, pane.pane_id);
const attachment = await client.attach(run.id);

console.log(tmuxVersion, run.backend, run.capabilities);
for await (const event of attachment.events()) {
  if (event.type === "output") {
    process.stdout.write(event.chunk.data);
  }
}
```

One imported Run represents the selected pane at its complete import identity:
server epoch, session, window, pane, and pane PID. `tmuxVersion` and the
backend's `tmux_version` are reported by the selected server; the daemon checks
the local client executable separately. Target relocation, respawn, death, or
server replacement interrupts the Run rather than silently following it.

The server/session/window/pane fields live in `run.backend`; the pane PID
observed at import is `run.pid`. For tmux that PID is identity evidence, not
ctxmux process authority. A linked pane may appear in multiple discovery rows;
the daemon rejects an ambiguous socket and pane ID pair.

The tmux slice is read-only and memory-only. `run.spec` is `null`; input,
resize, stop, and both fork levels are unsupported. Replay is
`raw_since_import`, its initial snapshot is truncated, and a later tmux source
pause remains visible as raw-output gap/truncated replay. A live attachment
that actually loses a tmux observation receives cursor-free
`observation_discontinuity` and ends; a later attachment starts a new
observation boundary and does not claim to restore the missing semantics. ctxmux does not call
`capture-pane` to synthesize the missing prefix. Detaching the SDK or stopping
the ctxmux daemon closes only ctxmux's Control Mode client, not the tmux-owned
pane, session, or server.

This pre-stable adapter is implemented, and its real TypeScript,
controlling-PTY CLI, and pause/late-replay gates pass locally. It does not
become release-qualified until the required Ubuntu minimum and macOS current
server-version lanes also pass.

## Bind an Integration explicitly

```ts
import { CtxmuxClient, registerIntegration } from "@ctxmux/sdk";
import { shellIntegration } from "@ctxmux/sdk/integrations";

const client = new CtxmuxClient({ socketPath: "target/ctxmux.sock" });
const shell = registerIntegration(client, shellIntegration);
const run = await shell.start({
  args: ["-i"],
  cwd: process.cwd(),
});
```

Registration binds one imported module to the existing raw client. It performs
no package discovery and owns no Run state. The returned Run remains available
through `client.status`, `client.attach`, and the rest of the raw SDK even if
the Integration observer or its host disappears.
The packaged `@ctxmux/sdk/integrations` subpath contains only the Provider-neutral
shell conformance Integration. Agent- or vendor-specific Integrations belong to
the embedding product that imports them.
Registered `start` and `forkLevelB` accept one narrow optional object containing
`detection` inputs and `operationKey`. They pass the key unchanged to the
generic Run client; the Integration does not own or reinterpret creation
identity.

The Integration contract is Provider-neutral. Agent products keep Provider
session identifiers, semantic replay parsing, permissions, Agent status, and
native resume construction in their own Provider modules. A Level B-capable
host binds provenance to the exact parent and supplies a complete generic
replacement `RunSpec`; ctxmux executes that plan and records lineage. Missing
provenance fails before mutation and never becomes a Level A request.

`forkLevelB` reports fail-closed host-boundary errors as exported structured
classes. `IntegrationUnavailableError` carries the unavailable detection,
`IntegrationCapabilityError` names an undeclared capability,
`IntegrationProvenanceError.reason` is `missing` or `wrong_source`, and
`IntegrationMaterializationError.reason` is `missing_planner` or
`invalid_plan`. None of these paths invokes the raw fork operation: the binding
validates a private data copy of the Level B plan before the daemon
handshake. The copy must carry a complete executable `RunSpec`. The
binding captures the parent Run ID at the start of each fork and observer.
Attachment evidence retains the attached Run ID for both replay and live output
even if callers edit their public snapshots. The daemon also rejects an
invalid raw fork without creating a Run.

## Read without subscribing

Choose the operation by what your client still has. For a live stream,
[attach](#attach-to-a-run). For a one-shot read, require `output.page`
version 1 on the connection. An older build can share the same protocol
generation and lack this capability.

### Copy a fixed interval

Keep the upper bound fixed. A short page can end at a storage boundary.
Only advance the cursor after the sink accepts the bytes. If a page is
truncated, report the missing interval and preserve the last good cursor.

```ts
import {
  CtxmuxClient,
  RUNTIME_CAPABILITY_OUTPUT_PAGE,
  type RunId,
  type TerminalReadPosition,
  type TerminalSize,
} from "@ctxmux/sdk";

const reader = new CtxmuxClient({
  socketPath: "target/ctxmux.sock",
  requiredCapabilities: { [RUNTIME_CAPABILITY_OUTPUT_PAGE]: 1 },
});

async function copyRange(
  id: RunId,
  after: number,
  through: number,
  write: (offset: number, bytes: Uint8Array) => Promise<void>,
) {
  for (;;) {
    const page = await reader.readOutputRange(id, after, through);
    if (page.truncated) return { complete: false, after, through };
    if (!page.chunk) return { complete: true, after, through };
    await write(after, page.chunk.data);
    after = page.chunk.end_byte;
    if (after === through) return { complete: true, after, through };
  }
}
```

### Update a screen you still hold

Apply one page per turn. A resize can arrive at the same byte offset as
the previous page's end. Process resizes in order even on a byte-empty
page. This example uses the reader above and a synchronous renderer with
terminal replies disabled during replay.

```ts
async function updateScreen(
  id: RunId,
  position: TerminalReadPosition,
  screen: { feed(bytes: Uint8Array): void; resize(size: TerminalSize): void },
) {
  const page = await reader.readTerminalDelta(id, position);
  if (page.truncated || !page.terminal) throw new Error("restore the screen");
  const bytes = page.chunk?.data ?? new Uint8Array();
  let cursor = 0;
  for (const resize of page.terminal.resizes) {
    const fence = resize.through_byte - page.after_byte;
    if (cursor < fence) screen.feed(bytes.subarray(cursor, fence));
    screen.resize(resize.size);
    cursor = fence;
  }
  if (cursor < bytes.length) screen.feed(bytes.subarray(cursor));
  return page.terminal.next_position;
}
```

Save the returned position with the updated screen. Yield before polling
again. Each call sees a fresh head. If the renderer fails partway through,
discard the partial screen. Use `attachTerminalRead(id, savedPosition)`
to restore the last good position. On `terminal_read_unavailable` the
old position cannot be assumed valid. Surface the discontinuity before
starting a fresh view. See the [page contract](../../docs/protocol.md#one-shot-output-pages)
for retention, geometry and cancellation.

## Attach to a Run

```ts
const attachment = await client.attach(run.id);

const input = await attachment.input("printf 'hello\\n'\n");
const resize = await attachment.resize({ cols: 100, rows: 30 });
console.log(input.commandId, input.receipt.range);
console.log(resize.commandId, resize.receipt.applied_size);

for await (const event of attachment.events()) {
  if (event.type === "output") {
    process.stdout.write(event.chunk.data);
  }
}
```

An `Attachment` owns one persistent client connection, not the Run. Use
`detach()` for a clean protocol detach or `close()` to simulate an abrupt client
disconnect. `detach()` resolves after the daemon acknowledges `Detached`;
`close()` returns immediately without sending that frame. Both leave a live Run
running. `stop(operation)` explicitly terminates it.

On a live attachment, `input()`, `resize()`, `interrupt()`, and
`stop(operation)` allocate a
connection-local command ID and resolve only after the daemon returns the
matching owner receipt. One background receive pump demultiplexes command
results from Run events, so a slow event consumer cannot steal an acknowledgement
or block control correlation. Pending controls are bounded to 64 commands, of
which at most 32 may be input, with at most 1 MiB of raw input pending; this
keeps capacity available for resize, interrupt, and stop.

An input receipt contains `range: { start_byte, end_byte }`: the original
writer's half-open applied byte interval. Its length equals the encoded payload
length; empty ordinary input returns an empty interval without writing bytes.
This proves the complete payload reached the daemon-owned PTY write boundary,
not that the child consumed or interpreted it. A later Run snapshot may include
other writers, and replies can arrive out of interval order; neither is used to
reconstruct or monotonically validate this command's range. Require
`native.input_range: 1` to rely on byte intervals. A resize
receipt contains the size read back from the owning PTY, which may differ from
the request. An interrupt receipt proves the native owner delivered `SIGINT` to
the Run's current foreground process group. A stop receipt reports `graceful`
or `forced` only after the direct child is reaped and the complete owned POSIX
session is empty; the final `exited` event remains a later publication fact.

`CtxmuxClient.input()`, `resize()`, `interrupt()`, and `stop(operation)` expose
the same typed receipts
as `{ run, receipt }` over short-lived connections. A rejected control throws
`CtxmuxCommandError` with `not_applied` or `unknown`. If a sent command loses its
unique result, the SDK reports `unknown`, closes that attachment when required,
and never reconnects or guesses from a command ID. Callers must not
automatically retry uncertain ordinary input, resize, or interrupt. Recoverable
Stop is retried only by resending its complete retained operation. `detach()`
first fences new commands, waits for every pending
result, sends `Detach`, and resolves only after the daemon acknowledgement.

`attach(id, afterByte)` resumes ordered output after the last observed cumulative byte cursor.
Inspect `attachment.snapshot.replay.truncated` and `first_available_byte` to
know which bytes remain. [The replay contract](../../docs/protocol.md#output-and-reconnect)
defines the retention window and safe-integer cursor range. The SDK rejects
values above `Number.MAX_SAFE_INTEGER` before a cursor can round silently.

The daemon sends a metadata-only `attached` header followed by bounded ordered
replay events. `attach()` reassembles those frames before it resolves, so the
public snapshot shape stays unchanged even when retained history exceeds the
1 MiB per-frame transport ceiling.

The generated wire type is `AttachedHeader`, which cannot contain replay
chunks. `AttachedSnapshot` is the SDK result after reassembly, not a legal
first-frame payload.

Every daemon frame is runtime-validated before generated TypeScript types are
exposed. Malformed JSON, invalid UTF-8, duplicate object members, invalid nested
variants, and unsafe cursor integers fail closed with a boundary error.
Live events are queued under fixed count and byte budgets. Raw-output delivery
loss may be coalesced into an explicit `gap`. A cursor-free
`observation_discontinuity` instead reports missing non-output semantics; tmux
and other non-output events are never disguised as replayable byte loss, and
terminal lifecycle gets an independent reserved slot.

When the reader receives an observation discontinuity or terminal event,
the attachment rejects new controls locally as `not_applied` before assigning
a command ID. It keeps reading results for commands already sent. A `gap`
alone leaves controls available. The separate input channel is unaffected.

A rejected command can confirm at most the number of bytes in that Input.
Other commands cannot confirm input bytes, even zero. An impossible prefix
invalidates the result. The SDK closes that connection and marks unresolved
commands `unknown`, preserving earlier valid results. It never replays input.

## Independent ordered Input

`client.openInput(runId)` opens an input-only connection and returns an
`InputChannel`. Its `snapshot` is the original same-connection RunInfo, and
`runtime` is that connection's Hello identity. Both getters return detached
copies. Qualify the original target before sending input; current writability
and the applied range remain native writer facts, not snapshot predictions.

```ts
const input = await client.openInput(runId);
const original = input.snapshot;
const runtime = input.runtime;
// Check the caller's original Run/cwd/runtime binding and authorization here.
await input.waitWritable(Buffer.byteLength(text, "utf8"), abortSignal);
// Recheck any caller-owned binding/authorization changed during the wait.
const result = input.input(text); // enters the existing socket write owner now
// A following admitted input need not wait for result to complete.
console.log((await result).receipt.range);
input.close();
await input.closed;
```

`waitWritable` observes the existing 64-command/1 MiB raw pending-byte window;
it neither reserves capacity nor retains input data. Callers serialize their
own admission decisions. Unlike an output Attachment, this input-only owner has
no 32-input reserve for resize/stop. Actual `input()` still validates local
capacity and the exact JSON frame, and native backpressure remains an explicit
rejection. No timer, payload queue or automatic retry is added. Aborting a
capacity wait rejects it as `not_applied`; closing or losing an issued command
preserves its original `unknown` outcome when no unique result was received.

`closed` resolves on local close, transport loss or original Run terminal
retirement, separately from pending command results. Output detach/view failure
cannot close this input wire, and closing it does not stop the Run. Require
`native.input_channel: 1`. Use the separate APIs for recoverable Input,
Resize, Signal and Stop. Rust exposes the equivalent
`Client::open_input`, immutable `snapshot()`/`runtime()` borrows,
`wait_writable`, `input`, `close` and `closed` methods.

## Protocol source of truth

Types under `src/generated` are generated from `ctxmux-protocol` with `ts-rs`.
Run `scripts/generate-protocol-types.sh` from the repository root after changing
Rust wire types. `scripts/check-protocol-types.sh` verifies that committed
declarations have not drifted.

`npm run test:creation-failure` at the repository root builds the actual Native
failure fixture, CLI and SDK. It checks before- and after-COMMIT process effects,
exact operation receipts, and original unknown Start/Fork recovery through
independent Node/CLI readers and a real daemon restart. It also builds a separate
SDK mutation that drops the owner facts. Source and executable identities are
recorded under `target/`.
