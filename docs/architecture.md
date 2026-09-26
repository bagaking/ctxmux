# Architecture

ctxmux makes a Run durable by keeping its runtime ownership in one local daemon. Terminals, CLIs, SDKs, editors, and automations are replaceable views over that Run.

This page is the architecture entrypoint. It distinguishes shipped behavior from target design, follows the important end-to-end paths, and links every critical technical decision to its own record.

## Current guarantees and target boundaries

Current guarantees are deliberately narrower than the product vision.

| Area             | Current                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         | Target or open                                                                                                                   |
| ---------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------- |
| Run lifetime     | A native child survives client disconnects. Optional `--state-dir` mode recovers historical Run state and committed replay after cold restart and preserves live PTY control across a planned exec-in-place `SIGHUP` upgrade. Existing attachments reconnect.                                                                                                                                                                                                                                                                                                                                                                                                                                                                   | Crash-time PTY adoption and host-reboot process continuity remain unsupported.                                                   |
| Transport        | Versioned NDJSON over a Unix socket. The CLI uses `$XDG_RUNTIME_DIR/ctxmux/ctxmux.sock` (else a process-temp path) and starts `ctxmuxd` when nothing is listening; other clients still select the socket explicitly.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            | Windows transport and multi-daemon discovery are open.                                                                           |
| Clients          | Rust CLI and dependency-free TypeScript SDK share the versioned public protocol defined in [the protocol contract](protocol.md), including strict padded base64 PTY output on the wire (decoded once to `Uint8Array` in the SDK), a daemon-authored RuntimeIdentity, daemon-incarnation fencing, recoverable native Input and Stop, foreground-group Interrupt, correlated attachment controls, typed owner receipts, explicit non-output observation discontinuity, client-driven removal of terminated Runs, and the shared memory-only/persistent retained-Run capacity boundary. Public Rust and TypeScript clients may additionally enforce local capability requirements; CLI readiness remains raw and requirement-free. | Other SDKs appear only for a real client requirement.                                                                            |
| Attach           | Retained raw bytes plus ordered live events; interactive CLI reconstructs the current screen, then follows live bytes with raw mode and `Ctrl-b d`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             | Multi-writer policy remains open.                                                                                                |
| Input recovery   | A native operation adds same-incarnation retry, exact applied-input byte ranges, a bounded Run-local result ledger, and a daemon-instance fence. The cursor and complete settled ledger cross a planned exec-in-place upgrade with the preserved instance. Attachment command IDs remain connection-local; ordinary Input result loss remains unknown.                                                                                                                                                                                                                                                                                                                                                                          | Cold-restart exactly-once and semantic acknowledgement remain above or outside ctxmux.                                           |
| Stop recovery    | One caller-retained operation joins or replays the complete-session Stop receipt across connection loss. A Runtime-global key binding and one per-Run record fence conflicts before mutation, survive planned exec, and end at exact Run collection.                                                                                                                                                                                                                                                                                                                                                                                                                                                                            | Cold-restart exactly-once and recoverable Resize/Interrupt remain unsupported.                                                   |
| Backends         | Native `portable-pty`; an implemented read-only public-Control-Mode tmux pane adapter with required version-lane qualification pending. An owner-host Runtime is reached by forwarding the same socket over the caller's system OpenSSH, so it is an endpoint rather than a third Backend; its minimal vertical, its probeable client-side endpoint contract, and its partition and mixed-capability qualification against a real SSH boundary are delivered.                                                                                                                                                                                                                                                                   | Wider tmux control and other Backends require separate evidence.                                                                 |
| Integrations     | Explicit Provider-neutral Integration binding and a shell Integration are part of the Runtime embedding surface.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                | Provider-specific sessions, semantic replay, native resume, working-state, permission, and A2A policy live in embedding clients. |
| Context and fork | Level A clones a declared `RunSpec`; the Runtime executes an explicitly caller-materialized Level B `RunSpec` and records lineage and the executed plan class. Missing Level B provenance fails closed without Level A fallback.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                | Provider-neutral derivation metadata remains open; provider session recovery is outside the Runtime.                             |
| Runtime identity | Every compatible Hello reports the exact camelCase RuntimeIdentity: logical Runtime ID and persistence class, daemon-instance retry fence, serving build and Rust target facts, exact protocol generation, and a flat numeric capability record. Persistent cold replacement preserves only the Runtime ID; planned exec preserves Runtime and daemon identities.                                                                                                                                                                                                                                                                                                                                                               | Host identity, credentials, Provider identity, endpoint discovery, and capability negotiation are outside this contract.         |
| Persistence      | Optional `--state-dir` mode recovers historical metadata, lineage, terminal state, committed replay, and Runtime identity and supports planned exec-in-place live continuity; default mode remains memory-only.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 | Schema migration and online history management are open.                                                                         |

“Durable” always includes client churn. With persistent mode it additionally
includes the declared historical recovery class across cold daemon restart and
live ownership continuity across a planned exec-in-place upgrade. It does not
include crash-time process adoption, host-reboot process continuity, or schema
migration.

## System and ownership model

### System boundary

The daemon is the only process that owns ctxmux Run identity, replay, and
attachment state. It owns native children directly; an imported tmux Run
references runtime state that tmux continues to own.

```text
CLI                  TypeScript host              future editor / automation
 |                         |                                  |
 +----------- public versioned protocol / SDK ----------------+
                              |
                    Unix domain socket (v25)
                              |
                    long-lived ctxmux daemon
                    - RunManager / RunRegistry / Run identity
                    - PTY / child / input writer
                    - lifecycle / output / replay
                    - attachment event delivery
                              |
                    native Backend ---------------- ctxmux-owned PTY child
                    tmux pane adapter ------------- tmux-owned server / pane
                    (required version-lane qualification pending)
```

A client may create, observe, control, or stop a Run. Socket closure removes one attachment; it never means “stop the Run.” This boundary keeps editor restarts, CLI exits, and Integration-host exits from becoming accidental process supervisors.

### Runtime domain model

`RuntimeIdentity` is daemon-authored endpoint and serving-build truth, not Run
metadata. It separates the logical Runtime/store lineage and its explicit
`daemon` or `state_dir` persistence class, current daemon incarnation, opaque
build label, Rust target OS and architecture, exact protocol generation, and a
flat version-number capability record. Persistent cold replacement keeps the
Runtime ID and changes the daemon instance; memory-only cold replacement
changes both; validated planned exec keeps both while build facts may change.
Build facts are diagnostics, not source, binary, host, or credential
attestation.

The daemon advertises only fully implemented endpoint capabilities. These do
not override `RunInfo.capabilities`, current Run state, target identity,
caller-supplied plan validity, external tmux availability, or Integration
capabilities. The exact catalog, mode availability, and numeric domain have one
public owner in [the protocol contract](protocol.md#connection-state).

Runtime identity expectations and capability requirements are client-local
policy. The Rust and TypeScript clients validate Hello on the same connection,
compare the complete caller-retained identity followed by exact key/version
pairs, and only then send a business Request or Attach frame. A mismatch sends
no business frame. The daemon owns no capability negotiation; raw identity and
readiness paths remain available for diagnostics. This is typed endpoint
inspection, not Provider discovery or a dynamic registry.

### Run domain model

`RunSpec` is the launch contract for native Runs: program, arguments, optional
working directory, selected environment additions, initial terminal size, and
ordered opaque workspace, artifact, or context references. An imported tmux
Run has no launch spec because tmux already owns its pane and process.
`RunInfo` exposes identity, immediate parent and actual fork fidelity when
present, Backend identity and capabilities, PID when available, lifecycle
state, retained-output cursors, optional committed `durable_output_bytes`,
optional owner-confirmed `current_size`, and attachment count. `current_size`
is the live PTY geometry the owning terminal last confirmed, distinct from the
launch spec's initial terminal size, which never changes. Only an owner that
can confirm a size reports one: an imported tmux pane is sized by tmux and a
recovered historical Run has no live PTY, so both report `null` rather than
echoing a size ctxmux is not in a position to observe. For an imported tmux
Run, `RunInfo.pid` is the pane PID
observed at import and participates in the target fence; it is not daemon-owned
process authority and ctxmux never signals it.

The implemented lifecycle has three observable states:

```text
start accepted
     |
  running -- owned session becomes empty --> exited(code, signal?)
     |
     +-- interrupt foreground group --> running
     +-- stop quiesces session --> exited(code, signal?)
     |
     +-- later daemon epoch --> interrupted(daemon_restart)
```

`portable-pty` establishes each native child as a POSIX session leader before
exec. The waiter retains the actual child handle and owns that session identity.
It observes terminal state with non-reaping `waitid`; the waitable leader remains
an incarnation anchor until every descendant is gone, and only then is reaped.
On macOS, `interrupt` asks the retained PTY master to generate `SIGINT`; the tty
driver selects its current foreground process group atomically without changing
the Run phase. `stop` fences later controls, sends `SIGTERM` to revalidated
session members, escalates remaining members to `SIGKILL`, reaps the direct
child, and returns only after the session is empty. Its receipt names whether
the graceful or forced phase completed cleanup. A successful Stop response is
also joined to public `Exited` publication, so a caller that lists or removes
immediately after success observes terminal truth. If durable publication
exceeds the bounded visibility grace, Stop returns an explicit unknown result
while retaining its operation key for later confirmation; the process cleanup
is never repeated. A descendant that creates a new session deliberately crosses
this POSIX ownership boundary. In persistent mode a new daemon epoch converts prior `running` rows to `interrupted {
daemon_restart }`, clears their PID, and exposes no live control. Terminal Runs
remain retained under metadata funding and an optional operator record quota. At
pressure the Registry fences exact fully quiescent candidates; persistent COMMIT removes the
same Runs, replay, and byte-exact keys before publishing the successor.

If native non-reaping status observation fails before yielding a child status, ctxmux does not
pretend the Run exited. It stops polling, transfers the real child handle into
an irreversible native fail-stop owner, closes that Run's live controls, fences
new physical launches, and fails the serving daemon incarnation; `ctxmuxd`
then exits. The Run remains running-but-uncontrollable and ineligible for
same-epoch collection; persistent restart uses the existing `daemon_restart`
reconciliation.

### Ownership split

| Owner        | Responsibilities                                                                                                                                                                                                     |
| ------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Runtime core | Run identity and capabilities, native launch and PTY ownership, tmux observation clients, ordered raw output, attachment and reconnect behavior, public errors, and the persistence required by declared guarantees. |
| tmux         | Imported server, session, window, pane, PTY, process, layout, persistence, and their native lifecycle.                                                                                                               |
| Integration  | Provider-neutral detection, structured launch or RunRecipe materialization, capability declaration, and optional host-local observation. Provider session and resume semantics belong to a higher client.            |
| Client       | Terminal rendering, editing UI, user workflow, multi-Run composition, Agent scheduling and evaluation, and Crucible or MapReduce policy.                                                                             |

## Components and stable boundaries

Each package has one reason to change.

| Component         | Responsibility                                                                                                                                   | Must not own                                        |
| ----------------- | ------------------------------------------------------------------------------------------------------------------------------------------------ | --------------------------------------------------- |
| `ctxmux-protocol` | Rust wire types, RuntimeIdentity shape and capability vocabulary, generation constant, frame limit, serialization, and TypeScript export.        | Live processes or client policy.                    |
| `ctxmux-client`   | Rust connector, client-local Runtime identity/capability requirements, request lifecycle, attachment connection, and typed public errors.        | Daemon state.                                       |
| `ctxmux-daemon`   | RuntimeIdentity advertisement, Unix listener, Run manager, PTYs, children, replay, events, and socket lifecycle.                                 | Agent-specific semantics or UI.                     |
| `ctxmux`          | Human CLI, raw terminal mode, resize forwarding, detach prefix, and connect-or-spawn of `ctxmuxd`.                                               | Direct access to daemon internals.                  |
| `ctxmux-remote`   | One supervised system-OpenSSH `StreamLocal` forward to an owner-host daemon socket, its caller-private local socket, and their bounded cleanup.  | Protocol bytes, identity proof, or lifecycle truth. |
| `@ctxmux/sdk`     | Node connector, client-local Runtime identity/capability requirements, request and attachment APIs, and explicit host-local Integration binding. | Electron, React, an editor, or Run ownership.       |

### Stable boundary

The stable product boundary is the local protocol, not a Rust ABI or Node
native addon. Rust and TypeScript clients can evolve independently while
exercising the same daemon path. The CLI remains a consumer of the public Rust
client rather than a daemon-internal shortcut.

### Standalone runtime boundary

The daemon, CLI, protocol, and SDK form one independently releasable local
Runtime. Their acceptance cannot depend on an editor, Agent harness, provider
CLI, or another repository. A clean installation must be able to activate or
connect to a compatible daemon, start an arbitrary command, detach and
reattach, apply input and resize, replay ordered output or report a gap, wait
for lifecycle change, stop the owned process scope, and inspect the runtime and
Run identity exposed by the current protocol.

Authoritative Run revisions and timestamps, lost-wakeup-safe wait helpers, and
an embeddable activation helper belong to this boundary. Until the
current-guarantees table marks them shipped, they remain target capabilities
rather than implied behavior. Runtime identity and typed capability reporting
are already part of the shipped public boundary above.

The dependency direction is one-way:

```text
standalone CLI          SDK host          editor / Agent product
      |                    |                       |
      +---------- public protocol / SDK ----------+
                              |
                           ctxmuxd
                              |
                    PTY / process / replay
```

`ctxmuxd` never imports or calls an embedding product. A Run remains operable
when an Integration host, editor, or Agent client exits.

Use this ownership test for new capabilities:

> A fact belongs to ctxmux when it is valid for shells, servers, tests,
> benchmarks, scripts, and Agents, and only the PTY, process, Backend, or daemon
> owner can prove it. A claim belongs to the embedding product when it requires
> understanding a Provider, Agent session, permission, message, task, workspace
> policy, or UI.

| ctxmux owns                                                                                       | Embedding products own                                                                                |
| ------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------- |
| Runtime endpoint and daemon-incarnation identity                                                  | Provider installation, detection, configuration, and catalog                                          |
| Run identity, lifecycle, timestamps, revision, and owner receipts                                 | Agent session identity, provider-native identity, and semantic resume policy                          |
| PTY/process ownership, ordered bytes, replay, gaps, input, resize, interrupt, and stop            | Prompt readiness, message parsing, permissions, tool calls, Agent status, and evidence interpretation |
| Persistence, retention, attachment, reconnect, and transport reachability                         | Worktree/context selection, product artifacts, scheduling, collaboration, and UI                      |
| Generic `RunSpec`, declared references, lineage, and execution of an explicit fork or resume plan | Provider-specific provenance derivation and materialization of native launch, fork, or resume plans   |
| CLI and SDK activation of a compatible daemon                                                     | Product packaging, account/authentication policy, and product endpoint selection                      |

Runtime evidence must not be promoted into a semantic claim by naming alone.

| Runtime can prove                                   | Runtime cannot prove                                           |
| --------------------------------------------------- | -------------------------------------------------------------- |
| bytes crossed the PTY write boundary                | the target interpreted them as a submitted prompt              |
| ordered output bytes were observed                  | an output fragment is a complete Agent message                 |
| the owned process scope exited or was interrupted   | the Agent completed its task successfully                      |
| one declared Run plan derived from another          | a provider conversation retained its meaning or hidden context |
| an endpoint is reachable, replaced, or unverifiable | an unreachable remote Run has exited                           |

For example, AgentMux Core owns the Session and its binding to a current
Run. The Provider supplies the native conversation. A UI region displays a
view. Reopening the view, reconnecting to the original Run, and resuming the
Provider conversation each require evidence from their respective owner.
If observation fails, the client retains the original identities and the
unknown outcome. A missing view gives it no evidence that the process exited
or that an input should be sent again.

## Core scenarios and end-to-end paths

The key paths converge in the daemon rather than duplicating runtime logic in each client.

### Start a native Run

1. The CLI ensures a daemon is listening (reusing one, or starting sibling
   `ctxmuxd` at the requested or default socket), then the CLI or SDK
   constructs a `RunSpec`, retains or generates one bounded creation operation
   key, and opens a Unix-socket connection.
2. The connection exchanges an exact protocol-generation handshake.
3. `Request::Start` reaches the daemon-private creation owner. A fixed,
   asynchronously acquired key stripe serializes only possible key collisions;
   a retained matching mapping returns the original Run before launch.
4. Only an unbound leader waits on the `creation_workers` Tokio semaphore
   (default eight simultaneous physical launches). The 64 key stripes bound collision state;
   they are not a 64-thread launch limit. Cancellation while awaiting admission
   releases the key stripe and creates no flight or thread.
5. An admitted leader claims a creation flight and reserves one of the same
   configured private rollback-owner slots. In memory-only mode it also preallocates
   the new `RunId` and reserves one Registry publication; at capacity that
   reservation fences and compacts one exact quiescent terminal candidate or
   returns `run_capacity`. It then starts one named, short-lived OS thread that
   owns the semaphore permit, key stripe, request, manager, both reservations,
   and flight guard through launch and publication. Existing cleanup fences can
   exhaust rollback ownership and reject here before spawn. The result returns
   over a Tokio one-shot channel; cancellation after dispatch drops only the
   receiver, so it cannot release the key or abandon a physical launch. No
   persistent blocking-worker pool or custom execution queue is retained for
   this path.
6. The daemon validates the spec, opens a PTY, prepares every fallible reader
   and writer view, and only then spawns the child. It constructs one private
   native-control facade and publication owner, then registers the owned child
   and nonblocking output reader with the single daemon-wide native owner.
   Blocking cleanup and durable finalization use independent configured workers;
   no permanent per-Run reader or waiter thread is required.
7. Native creation therefore has no post-spawn, pre-owner fallible setup
   boundary. In persistent mode the single store actor commits the complete
   running row and byte-exact operation key in one transaction. Failure before
   `COMMIT` requests cleanup from the waiter that exclusively owns the child
   handle. Child
   terminal-and-reaped is necessary but does not reopen the key: reader,
   waiter, control, input, and Run owners must also be quiescent. Otherwise one
   daemon-private cleanup owner bounded by configured creation slots retains the
   unpublished Run and an exact-key fence without retaining its random stripe
   or launch permit. The same transfer covers worker-setup failure and creation
   owner unwind. Successful `COMMIT` is the point of no return: even if a
   physical-file postcheck then latches persistence, the manager binds
   persistence and stores `Arc<Run>` plus the key mapping under one
   `RunRegistry` write before returning that error. A retry therefore resolves
   the committed Run instead of spawning again. Closing the request connection
   cannot drop the Run or roll back a published mapping.

### Import a tmux-owned pane

1. A public client selects one explicit tmux socket and discovers live panes.
   Import first acquires the same configured physical-publication flight and
   cleanup owner used by native creation, then preallocates its `RunId` and
   reserves memory-only Registry capacity before starting a Control Mode child.
   A failed import releases the slot only after Control child, reader, waiter,
   and writer cleanup completes; otherwise bounded shutdown reports the
   transferred cleanup owner.
2. The daemon separately validates the tmux client executable and the selected
   server version, then starts a public read-only Control Mode client.
3. Before publication, the Control connection binds the complete import tuple:
   socket path, server PID/start time, session ID, window ID, pane ID, and pane
   PID. The Run represents that pane at that identity; it does not represent a
   whole session or mutable layout.
   If tmux links expose the same pane ID through multiple session/window rows,
   import fails as ambiguous rather than choosing one by row order.
4. tmux keeps ownership of the server, PTY, pane process, layout, and
   persistence. ctxmux owns only its Control client, retained post-import raw
   bytes, and attachment fan-out.
5. Relocation, respawn, pane death, server replacement, or Control transcript
   corruption interrupts the Run explicitly instead of silently following or
   reclassifying the target.
6. Imported Runs are memory-only and read-only. Persistent import, input,
   resize, stop, and fork fail as unsupported capabilities.

### Attach, disconnect, and reattach

1. An attachment uses a dedicated long-lived connection and names `after_byte`.
2. The daemon subscribes to live events before taking the replay snapshot. This closes the replay/live race.
3. The daemon sends an `Attached` header containing `RunInfo`, replay cursors,
   and `truncated`, then streams each retained chunk as an ordered
   `RunEvent::Output` frame. This keeps every encoded frame below the 1 MiB
   transport ceiling even when total retained output is much larger.
4. Rust and TypeScript clients reassemble those bounded frames before returning
   the public snapshot. Live chunks already covered by that snapshot are
   deduplicated by cumulative byte range.
   If terminal state becomes authoritative in the subscribe/snapshot join
   window after an unreplayable tmux observation, the attachment emits
   `ObservationDiscontinuity` before its single snapshot-derived terminal event.
5. Clean detach returns `Detached`; abrupt socket closure drops the attachment guard. Both leave the Run in `RunManager`.
6. A later attachment resumes from its last observed byte cursor or detects that retained output was evicted.

The Run owns the live event cursor. Its journal funds, retires and appends
within one publication. The cursor is stamped from the retirement outcome
before the new event becomes visible to readers. Raw replay stays with the
output owner.

### Planned exec-in-place upgrade

1. Persistent-mode `SIGHUP` creates an owner-only, immediately unlinked handoff
   file and resolves the current executable before changing daemon admission.
   The original persistence owner establishes one read-only SQLite snapshot;
   the existing upgrade thread checks schema, database integrity and retained
   application/replay history using the same validators as recovery. The sole
   writer continues serving Append, Start, replay reads and terminal settlement,
   while the listener continues relaying child exits and persistence progress.
   This snapshot is a revocable dependency, not a second writer or durable cache.
   Before a required WAL checkpoint or destructive replay-file maintenance, the
   writer interrupts the audit and waits for its read connection to close; only
   that upgrade is cancelled, with its original WAL budgets intact. Ordinary
   append-only writes may continue during validation. On completion the owner
   rechecks its namespace and external SQLite data version. A known historical
   fault or external change refuses only this upgrade before request draining
   or descriptor extraction; it does not retire live Runs or latch a new
   runtime-wide storage failure. A later upgrade can validate repaired history.
2. One reversible request gate changes `Open -> Draining`. Already-admitted
   requests retain a permit through owner completion and response write;
   commands arriving on an existing attachment receive an explicit
   `backend_unavailable` / `not_applied` retry result. New mutations cannot
   cross the extraction boundary.
3. After the active count reaches zero, the daemon preflights every native Run
   together. Every lifecycle must still be watching and every input, child
   command, cursor, and bounded operation-ledger snapshot must be complete. Any
   failure here drops the fence and restores full service before ownership is
   relinquished.
4. The Native owner parks the original entries and pauses their readers while
   the upgrade offers outstanding output and waits for the durable barrier. A
   refused barrier or cancelled wait restores those same entries. The final
   cancel/exec gate commits transfer. The outgoing daemon then relinquishes the
   original handles, clears close-on-exec on the schema-v24 manifest, listener,
   state lock and PTY masters, and calls `execve`.
5. The incoming image reuses the Runtime ID, daemon instance, listener and state
   lock, reconciles only non-handed-off running rows, re-adopts the live masters
   and child wait authority, and restores each input cursor, complete settled
   Input ledger, and settled recoverable Stop records. It rebuilds build identity
   and the advertised capability record from the incoming image and active
   persistence mode. Existing attachment transports end; clients reconnect from
   their own output cursor. Unconfirmed restoration or failure after transfer
   commits is fail-stop. Recoverable endpoint publication follows the
   [publication owner contract](#socket-publication-and-identity).

For a native terminal whose checkpoint tail has left the hot replay cache, the
incoming image keeps the seed and ordered resizes when the original bytes are
still retained. The live Run rebuilds its parser one replay page at a time
after readoption. PTY admission and neighboring Runs do not wait for that
disk-backed tail. Terminal attachments can consume the same seed, resize events
and original replay while reconstruction is in progress. A missing range or
invalid checkpoint affects the derived terminal of its own Run.

The preflight contains faults already observable in the original store. It is
not an incoming-image rollback mechanism: cold and incoming recovery still run
their complete validation, and a new filesystem/I/O failure or external mutation
after preflight can still fail after the irreversible boundary. Writes performed
between preflight and extraction remain owned by the original persistence actor
and the existing durable barrier; no unvalidated alternate writer is introduced.

### Input, resize, output, and exit

Short-lived operations and attached frames use the same daemon-private native
control owner. Attachment `input`, `resize`, and `stop` frames carry a
connection-local command ID and receive a separate correlated result rather
than a Run event. Input acceptance reports the original writer's exact applied
byte range after the complete payload crossed the PTY write boundary. Ordinary
empty input reports an empty range without a write. The public
[receipt contract](protocol.md#control-correlation-and-owner-receipts) does not
infer ranges from later snapshots or response arrival order; resize acceptance reports `resize -> get_size` readback from
the owning PTY; stop acceptance remains distinct from the later `Exited`
event. A lost command-ID-only result has unknown disposition and is never
permission to replay an ordinary Input, Resize, Signal, or Stop operation.
Attachment command IDs remain correlation-only. A caller can recover an exact
retained Stop result only by retrying its complete Recoverable Stop operation
through Decision 017.

Input-only connections expose the same native command owner without an output
subscription. Their same-wire opening RunInfo lets embedding clients qualify
the exact Run before sending bytes; later inputs are admitted independently of
prior result completion. They share funded command/payload admission and
correlated receipts with Attachments, while their lifetime follows local/remote
close and the original Run's terminal notification. Output view lifetime has no
ownership over this connection. SDK capacity waiting carries only byte length
and wake notifications, leaving payload and authorization with the caller; see
the [input-only protocol](protocol.md#input-only-connections).

Decision 014 defines a separate recoverable short-lived Input operation. It
binds one caller key to the exact Run, daemon incarnation, non-empty byte
payload, and expected input byte cursor. A matching same-incarnation retry
return the original applied byte range without another PTY write; conflicting,
stale-cursor, evicted, or replacement-incarnation attempts fail closed. The
operation ledger is Run-local and bounded. It does not replace attachment
command correlation, make Resize or Signal recoverable, or claim that the child
read or interpreted the bytes. Decision 017 separately defines the narrower
recoverable complete-session Stop contract.

For [opted-in terminal replies](protocol.md#native-terminal-reply-ownership)
the reactor reserves the same Run's input owner before reading PTY bytes.
Contention disarms only that reader until the owner wakes it. Original output
is retained before derived dispatch. The live parser records classified
query offsets and submits replies to the existing FIFO before publishing the
event. A derived parser fault leaves raw output and neighboring Runs available.
For the color profile the same parser identifies contiguous live ranges.
It separates display cancellation at ESC from a completed source terminator.
The PTY owner retains host colors and application overrides. A separate
Run-local clipboard owner admits one authenticated host at an output cut
and accounts for pending payloads and settlement receipts. Only the host
can authorize a system write. A view or a replay never claims an effect.
The handoff captures the exact lexical and screen state of opted-in Runs.
Version 24 also carries color state, live provenance and clipboard receipts.
It cannot exchange live owners with the earlier generation-32 v23 writer.
It restores all transferred control funding before resuming any reader.

The success vocabulary is deliberately layered:

```text
admitted / pending                         # not a wire success receipt
  -> bytes_applied [start_byte, end_byte)  # ctxmux native Input owner
  -> acknowledged                         # Integration / target protocol
  -> replied or settled                    # Agent harness
```

Only admission through `bytes_applied` belongs to the runtime kernel. Agent
messages, delivery state, semantic acknowledgement, replies, task graphs, and
UI timelines remain outside the daemon.

Each Run defaults to 1,024 queued input commands and 4 MiB of queued input;
`input_queue_commands` and `input_queue_bytes` configure those independent bounds.
One Native reactor owns nonblocking PTY reads and writes. Per-Run FIFO input
queues are byte-funded before admission; `input_turn_commands` and
`input_turn_bytes` limit a fair turn, not a request or lifetime workload.
The reactor keeps its poll allocation between turns. Each turn borrows the
original descriptors and ends every borrow before recycling the storage.
Actual writability resumes a blocked Run while other Runs keep progressing.
There is no shared blocking input-worker pool or permanent per-Run input thread.
Confirmed short writes remain attached to the original command and receipt.

Public admission waits on actual lock-release notifications and owner-loss
facts. It holds no OS mutex across await. Attached commands preserve frame
admission order while receipts and output continue independently. Resize
acquires its derived-state owners before the physical ioctl; busy geometry
postpones only that request. Zero dimensions still fail before mutation.
The output turn obtains raw-admission ownership before reading a PTY, and
skips a busy Run until its actual owner unlocks. Metadata reads short raw/service
facts without acquiring a VT-export or PTY-control lock.

After child cleanup, the native owner drains readable or persistence-paused
output before publishing `Exited`. Its one-second deadline bounds an idle
surviving writer, rather than cutting off a finite readable tail; an idle cutoff
records a source gap. Arbitrarily delayed future output remains outside this
completion guarantee. An unbound persistent launch can settle once the original
Linux reader confirms an empty hangup. A readable final tail still waits for
Raw admission before it can be drained.

### Interactive CLI attach

The CLI writes replay first. When stdin and stdout are terminals, it applies the current size, enters raw mode through an RAII guard, reads terminal bytes on a blocking thread, forwards `SIGWINCH`, and interprets `Ctrl-b d` as detach. A non-TTY attach only follows output.

All view exits freeze local routing and settle pending input once. The CLI
reports any original view error together with sent but unconfirmed input and
unsent bytes, including a block waiting for queue space. It never retries them.

A checked-in controlling-PTY fixture starts the real CLI, observes raw terminal
mode, forwards input, propagates a master resize through `SIGWINCH`, detaches
with `Ctrl-b d`, compares the complete terminal attributes before and after,
and verifies that the same daemon-owned Run PID remains live. Catchable-signal,
daemon-loss, and unwind restoration paths remain broader qualification work.

### Cross-language client parity

The TypeScript SDK buffers fragmented or coalesced socket data into newline
frames, enforces the frame byte limit, applies bounded inbound backpressure,
and mirrors the Rust request and attachment operations. It runtime-validates
every nested generation-15 server variant before exposing it. Each Rust and
TypeScript Attachment has one inbound router: command results resolve a
bounded pending map while events enter a separately bounded delivery inbox, so
a slow event consumer does not create a competing socket reader or hide a
control receipt. Both clients exact-encode an outbound control before consuming
its attachment command ID; a deterministic local frame rejection is
`not_applied`, while a send whose completion is lost remains `unknown`. Each
Attachment admits only one pending event-consumer call, and daemon EOF after
one terminal event ends that event stream cleanly. Cross-client tests create
and retry Runs with retained keys, reconnect through another client, verify the
same identity and PID, and control the shared Run.

Generated TypeScript types prevent a second handwritten wire schema. Current `u64` fields are still emitted as JavaScript `number`, so the SDK rejects values outside the safe-integer range rather than exposing a rounded cursor. A future exact large-integer representation remains a protocol decision.

## Concurrency, ordering, and failure semantics

### P0 shared-owner failure containment

Accepted requirement; implementation and final qualification remain open under
Feature `f-22vcz84zn`. The
[P0 incident study](reviews/native-owner-failure-case-study.md) records
the observed failure and separates proven source defects from the unknown
first incident trigger.

A terminal is a derived view of a Run. Parsing, rendering, checkpoint export,
resize, and recovery of that view must not decide whether the daemon continues
reading a Run's original PTY bytes or servicing unrelated Runs. Original-byte
admission and ordering must survive a local derived-view fault; an unavailable
derived continuation must be explicit, with its supported raw path remaining
truthful. Recovery must not silently manufacture an equivalent terminal view.

The terminal row representation separates semantic width from the explicit
cell span. Exact default cells at either edge are implicit. Styled blanks,
explicit spaces, Unicode payloads, wide partners, wrap relations and retained
alternate physical cells remain explicit where required. Returning history to a
live viewport, drawing, editing and reflow preserve the same cell meaning,
including independent bold/faint intensity. Packed rendition and wide metadata
keep the existing Cell size. Attribute equality and serialization compare text
rendition separately from wide-cell geometry. This reduces representation cost
while preserving the retention policy and original bytes. Normal default-fill
resize keeps untouched cells implicit, including when a height change visits
historical rows. Wide-pair clipping follows the real semantic right edge.
Aggregate terminal allocations and export and recovery limits still require
independent qualification.

Child lifecycle, runtime-service availability, and view availability are
separate facts. `RunState::Running` does not prove that an input/output owner
still exists, and a static capability does not prove a particular operation
was applied. Every long-lived owner must publish its real exit/failure result
through the existing public observation boundary, with exact input operation
and byte boundaries retained where known. A transport fault cannot invent
an exited child or authorize replay of an unknown input.

The optional inherited startup readiness descriptor is a launcher observation
channel, not a Runtime lease. Once the listener and manager are initialized,
failure to write or flush its `ctxmux.daemon-ready.v1` receipt is diagnosed but
does not terminate the Runtime or remove its socket. The launcher cannot infer
readiness or ownership from a failed receipt; it may observe the existing public
Runtime identity and service. Invalid or conflicting inherited descriptor
arguments are still rejected before initialization.

Containment belongs at the sole daemon owner. A second runtime, client-owned
PTY reader, blanket restart, or one permanent thread per Run is not acceptance
of this contract. Any unavoidable pressure or unsupported recovery class is
reported explicitly. Both fault scope and resource cost require two real Runs
and public clients before a shared-owner change is qualified.

Shared raw-history reclamation indexes only Runs that currently retain hot
output, including historical terminal Runs. Output ownership updates weak
membership at the empty/nonempty boundary; first output, later output after
complete eviction and recovered output all join the same index. Empty history
and an earlier population peak do not add per-write scan work. The index does
not own Run lifecycle, change replay allowances or discard durable history.

Reclamation observes each candidate's attachment state and existing output
facts at most once per scan, then sorts those fixed keys. Ranking does not
acquire the terminal/output owner or notify its waiters.
Unattached candidates precede attached ones, known larger byte counts precede
smaller counts and busy/unknown counts, Run identity breaks ties, and the
triggering Run is last. Reclamation rechecks the actual output owner and
protected byte fence; an observation does not grant authority to drop bytes.
Cached keys use transient space proportional to participating Runs and avoid
repeated output try-locks and identity-string allocations during comparison.
This prevents a changing observation from invalidating the sort order; it
does not make a previously stopped native owner recoverable.

The entry guard checks actual Native owner completion before PTY creation,
registration and handoff. A finished owner rejects Start before launch.
Completion retains its stopped/unwound or observed syscall stage/errno and
publishes truthful per-Run
service facts independently of busy view/control locks. Child lifecycle remains
owned by actual wait authority. Local derived failures discard only that model;
raw admission precedes derivation. Shared diagnostics use one separately funded
writer and cannot block the reactor while reporting a failure.

These contracts are implemented in the joined development candidate. Its
complete same-candidate two-client recovery, resource-cost and AgentMux
acceptance is still required; narrower source and real-Run receipts must not be
reported as full qualification.

Long-lived daemon diagnostics use fallible stderr writes: a closed diagnostic
receiver cannot panic an owner or its caller. This contains diagnostic I/O
errors; it does not make a full, open stderr pipe nonblocking. Runtime service
facts and input results must have their own public observation owner, so a
diagnostic receiver cannot determine availability or conceal a real failure.

The important guarantees are behavioral, not implied by lock types.

- Output byte ranges are allocated under the output-log mutex before broadcast.
- Attachment subscribes before snapshot and suppresses live chunks whose byte range is already in replay.
- A slow attachment that loses raw output or unsent geometry receives `Gap { latest_output_bytes, causes }`; the client must reattach from its own last observed byte cursor. If the skipped interval contains a tmux observation, it receives cursor-free `ObservationDiscontinuity` and ends because byte replay cannot repair that semantic loss. A skipped terminal publication is reconstructed once from authoritative `RunState` before EOF rather than mislabeled as tmux observation loss.
- Attachment command IDs start at one and increase within one connection.
  They provide correlation, not deduplication. A non-increasing ID is fatal
  before mutation; reconnect starts a new ID scope and cannot settle old work.
- First-party Attachments retain at most 64 unresolved commands, including at
  most 32 input commands and 1 MiB of input data. Their configurable event
  inboxes use separate default 1 MiB payload and envelope windows rather than
  an event-count ceiling. Local output overflow becomes an
  ordered `Gap`; an unrepresentable non-output loss fails the attachment
  closed instead of being mislabeled as replayable output loss.
- `RunInfo` reads output and lifecycle under separate locks, so it is useful metadata rather than a transactional snapshot of every field.
- A native resize confirms the PTY read-back and publishes its `Resized` event
  under one owner lock, so concurrent resizes cannot be stored in one order and
  observed in another. A failed resize or an unreadable read-back publishes
  nothing and leaves the previously confirmed size in place.
- In persistent mode `durable_output_bytes` advances only after the store actor
  commits a contiguous replay batch. Live `latest_output_bytes` may be ahead.
  A persistent Native PTY takes bounded shared-memory credit before its read
  and seals the bytes before exposing them through either attachment view.
  On same-boot daemon replacement, the state-directory lock and original
  Runtime and Run identities authorize recovering the contiguous suffix into
  the existing replay path. The actor settles that suffix through the same
  disk batches and releases shared credit only after confirmed settlement.
  Shared pages vanish on host reboot. An ordinary confirmed creation keeps its
  PTY reader parked until Registry publication activates its durable binding.
  The actor [batches Appends](architecture/small-output-persistence-batching.md)
  before opening a store transaction. Live output publication proceeds independently.
  Lifecycle wakeups, FIFO barriers, and shutdown end collection early. Payload
  sync and SQLite `FULL` commit still own durable cursor advancement; storage
  stalls or retries can extend durable lag beyond the collection window.
- When a physical Start or Fork loses its COMMIT result or its confirmed
  publication unwinds, its original PTY may need to drain before the child can
  exit. The staged binding funds those bytes through the same hot allowance
  and journal under the original Run ID and epoch. Private capture leaves the
  offered and committed cursors unchanged. Attach and Append require the
  original Registry publication. Same-boot recovery matches sealed bytes to
  the exact retained row and epoch. If the original store proves both the Run
  row and replay owner absent, it returns only private journal slots. Missing
  or inconsistent ownership for ordinary retained output fails startup.
- Persistence-capable activation, output recording, and native terminal
  publication serialize through one daemon-private per-Run transition gate,
  then acquire output, state, and persistence in that order for short snapshots.
  Memory-only output takes only its output-log lock before broadcast. Durable
  append/finalize waits hold the transition gate but no public read-path lock.
  The initial append is queued before the binding becomes observable; during a
  durable finalize, status/list/attach continue to see `Running` until the
  receipt returns. Replay sync and SQLite commit still precede visible terminal
  state. Lifecycle removal may overtake queued appends after finalization;
  an append whose durable Run row has been deleted is discarded. Whether a fast
  child exits before or after activation, exactly one owner finalizes the
  committed running row as terminal. Output
  observed after terminal publication may enter incarnation-local replay and
  the internal broadcast channel, but it is not durable and is not guaranteed
  to an attachment after that attachment receives its terminal event.
- The Native owner starts separate cleanup and finalization worker groups before
  serving. `cleanup_workers` and `finalize_workers` each default to eight threads
  per daemon and take effect at startup. The PTY owner dispatches bounded work
  and applies its results. A group holds its original slot until the result is
  applied. Child cleanup requires its existing permit and terminal publication
  uses the separate finalization group. The PTY owner retains a reaped child's
  exit status until that group accepts it. A closed publication mailbox is
  replaced within the configured worker budget. While worker creation is
  under host pressure, the owner keeps serving the other Runs and schedules
  its next admission attempt. When Native control stops, it fences new work
  and continues settling reaped Runs with their original PTY and exit. An
  admitted cleanup worker can transfer its result after the control fence.
  The same output admission and journal credit govern the remaining reads.
  If activation or storage credit is pending, the original entry retains
  those bytes and checks again without relying on the failed wake endpoint.
  Proven rollback releases the private reader. For a committed Run, the
  finalizer publishes the original exit after the reader closes and the
  durable writer settles its output. A cleanup result without proof of reap
  retains the original child authority. The Run continues to expose the
  stopped control owner.
- Input, resize, and stop from multiple clients are accepted concurrently and
  serialize only at their owned resources. The current-incarnation native
  facade fences live authority as `Open -> Stopping -> Closed`; durable
  `RunState` is not used as permission to signal, write, or authorize a fresh
  Level B continuation. A product-level multi-writer or resize arbitration
  policy is not defined.
- A Native Run transfers its live permit with its detached PTY descriptors.
  The owner that closes the descriptors returns the permit after both close.
  Removal and replacement carry that ownership outside the Registry write
  lock. Concurrent resource reclamation sees the same transfer.
  On entry retirement the shared Native owner releases physical resources
  using the child reap and control quiescence. Reading public Run state
  remains part of Stop visibility and Registry collection.
- Start and Fork keys use fixed random-hashed async stripes. A leader resolves
  an existing match or conflict before dispatch, so duplicates occupy neither
  Tokio workers nor creation threads while the unique unbound request launches.
  Unbound leaders then wait asynchronously for one of the configured physical-launch permits; these Tokio semaphore waiters are not a product-level actor or custom
  queue. In memory-only mode an admitted leader then reserves one projected
  Registry record before spawn. At configured record or metadata pressure the same Registry
  write fences the earliest fully quiescent terminal candidate; a missing
  eligible candidate returns `run_capacity` before Backend mutation. A fresh
  Fork materializes its immutable parent input before this reservation and
  releases the parent pin, so admission never carries a hidden long-lived
  lookup owner. The retained Run and successful key mapping share one registry lock;
  a failed unpublished launch releases its private Run and exact-key fence only
  after the daemon-wide cleanup owner proves reap and all output, lifecycle, control,
  input, and Run owners are quiescent. A confirmed rollback allows the original
  Native reader to drain and discard private bytes in ordinary nonblocking
  turns, without publication or terminal replies. This lets children waiting
  for a PTY drain exit. The reader can retire on EOF or after the original
  child is reaped. An unresolved creation keeps
  its startup bytes and original exit with the Native entry through the
  transaction decision and activation. Until cleanup finishes, a matching retry reports
  temporary Backend unavailability, conflicting reuse reports
  `creation_conflict`, and unrelated keys can use released stripes and launch
  permits. A matching published Fork retry is resolved before current parent
  capability or lifecycle checks.
- Creation observation reads the existing Registry key mapping without a
  creation stripe, Backend work, persistence request or retention mutation.
  Its optional capability is operation-local. A retained result identifies
  that exact original Run; absence is only `not_retained`, never proof that
  creation was not applied. Unpublished reservations and collecting/removing
  owners keep their existing temporary-unavailability boundary. No permanent
  operation ledger, negative receipt or duplicate key index is maintained by
  this observation. The separate persistent retirement domain below owns its
  explicitly requested forward fences.
  Clients validate the echoed key together with the same connection's Hello
  identity; observation grants no lifecycle or input authority.
- Daemon shutdown first fences new unbound creation flights, then cleans up tmux
  control owners and drains already-started creation threads within one shared
  deadline. Fencing closes launch admission and wakes queued unbound waiters;
  matching retained-key lookups remain resolvable. After creation flights
  drain, shutdown also waits for transferred unpublished-child cleanup.
  For an original Native creation that shutdown observes while its durable
  publication is still private, success requires the original child to be reaped, its
  Native entry and cleanup ownership to retire, and its terminal state and
  final bytes to receive the original writer's commit confirmation. This
  uses the same deadline. The Registry publication boundary controls new
  cleanup requests. An already public child stays under ordinary Native
  ownership. If that child has been reaped while its original publication
  worker is still active, shutdown waits for its outstanding terminal
  confirmation. Failure names the original Run and its remaining ownership
  without echoing the caller-owned key. A
  creation thread has no hard-cancellation mechanism: if it exceeds the
  shutdown deadline, shutdown reports failure but cannot reap that detached
  thread independently. This does not turn shutdown into a general native
  process-tree policy.
- Planned upgrade uses a separate reversible request fence rather than shutdown
  admission. A permit covers dispatch, the owned mutation result, and the final
  response write. Drain timeout or all-owner preflight failure reopens service.
  When the Native owners are parked, the request gate stays sealed until their
  original owner confirms restoration or commits transfer for exec.
- Malformed or oversized transport frames can close the connection before a structured protocol error is sent. Explicit error categories cover validly decoded requests and lifecycle failures.
- Native Stop owns one `portable-pty`-created POSIX session. It terminates and
  revalidates every visible local, same-user, non-elevated member while the
  unreaped leader anchors the session ID, then reaps that leader, and reports
  failure unless that scope is empty. The member SID check and numeric signal
  are adjacent syscalls with no wait, lock, allocation, logging, or unrelated
  I/O between them; observation and permission uncertainty fail closed. POSIX
  still permits exit and PID reuse in that syscall gap, so this practical
  contract has a documented residual wrong-process TOCTOU rather than a
  zero-risk incarnation guarantee. Descendants that create another session are
  outside this declared ownership boundary.
- An explicit daemon `SIGINT` drains admitted requests and checks the writer's
  FIFO barrier within the same eight-second drain budget. An append inside
  its first storage retry must settle or report pressure before any Stop.
  The same Native session owners schedule Stop at the
  configured cleanup worker width and waits separately for terminal
  publication and durable receipts. Published writer pressure or unsettled
  terminal facts cause shutdown refusal. During an upgrade, a winning
  cancellation restores the parked owners before taking this same path.

## Backend and Integration remain independent

A Backend answers where and how a Run executes. An Integration answers what runs inside it and which extra context operations are honest.

The native PTY and tmux pane adapter are Backend implementations even though a
public Backend interface has not been extracted. Importing an existing tmux
pane is a distinct public runtime operation rather than an Integration or
plugin mechanism.

Integrations remain ordinary TypeScript modules exported by explicitly imported
packages; the provider-neutral contract and shell implementation remain in the
Runtime SDK. Agent-specific modules belong to the embedding product that owns
the Provider. The daemon does not discover packages, embed JavaScript, launch
plugin processes, or host a marketplace. If an Integration observer
disappears, the raw daemon-owned Run remains usable.

## Context, fork, and tmux targets

Fork fidelity is capability-declared.

- Level A copies only declared portable inputs. It never claims to clone hidden live-process state.
- Level B adds Integration-provided workspace, artifact, lineage, and native resume or fork information.
- Level C, arbitrary process-memory or undeclared-state cloning, is out of scope.

Level A is implemented by cloning the retained parent's complete immutable
`RunSpec`; references are recorded once in `RunSpec.declared_inputs`, while
`RunInfo.lineage` records only the immediate parent and actual fidelity. Level B
is a caller-materialized execution contract: the provider-neutral host boundary
must produce source-bound provenance and the exact `RunSpec` before raw fork.
Missing, unowned, copied, or cross-Run provenance returns a structured
unsupported result before planner or daemon mutation; it never falls back to
Level A. Provider event parsing, session identifiers, replay interpretation,
and native-resume commands are not daemon or generic SDK truth. Neither level
claims a workspace snapshot or owned artifact store.

tmux compatibility follows the public-adapter boundary. One imported Run maps
to one pane selected through the tmux executable and public Control Mode while
tmux remains its owner. The complete import tuple fails closed on target
change. `tmux_version` names the selected server version; client and server
compatibility are checked separately.

The adapter retains only raw bytes observed after import and marks the missing
prefix as truncated. A tmux pause or source loss remains visible to live and
late attachments; `capture-pane` is never presented as raw history. This slice
is read-only and memory-only, and unsupported native operations fail through
capability checks. It will not reproduce tmux's private socket protocol or
promise that an unmodified tmux client can attach to ctxmux.

## Security, durability, and resource boundaries

### Small user configuration and owner-derived execution policy

Accepted architecture direction: ordinary users choose the Runtime endpoint
and whether historical state persists. Resource tuning is optional. The
ordinary operator-facing history choices are the aggregate hot replay
allowance and an optional durable replay quota; these do not constitute a
whole-process memory or whole-directory disk limit. README is the entrypoint
for defaults, consequences, pressure and startup-only semantics.

Startup configuration and established policy have separate contracts.
`ResourceConfig` accepts sparse choices and resolves omissions exactly once
before owner creation. `ResourceLimits` is the complete immutable snapshot:
every field, including nullable quotas, is required when restoring a planned
exec. Missing saved policy is invalid handoff state, not permission to recompute
it from the incoming host. The shared field catalogue keeps these two schemas
aligned without parsing JSON a second time.

Read-only foreground observation is one implemented relation: omitted memory
follows the selected worker width at one maximum protocol frame per admitted
job, rather than the host's unrelated default width. An explicit lower budget
reduces each job's result allowance and can return budget-exhausted unknown;
a complete exec snapshot preserves either choice.

Execution settings must follow their actual owners. Worker widths, queue and
fairness work units, WAL staging and handoff encoding allowances should be
derived where their resource relation is known. An independent override needs
a legitimate workload and a user-relevant effect; a qualified fixture size or
an implementation convenience is insufficient. Reducing user choices must
preserve real owner funding and exact operation results, rather than merely
hiding existing knobs or silently moving limits elsewhere.

The durable correction has three parts: retain original bytes and actual
process authority before derived work; contain Run-local/view-local failures;
and distinguish current resource policy from structural integrity and durable
recovery. Each owner must maintain forward progress or truthful local pressure
without making an unrelated Run depend on its derived work. There is no new
supervisor, replacement Runtime or policy ledger.

The CLI/SDK accepts twenty-eight advanced resource fields. Handoff preserves
Input and Stop state under independent Input and lifecycle budgets.
Each pool uses the same configured per-pool limit and grows on demand.
Input traffic cannot consume Stop receipt capacity. Lifecycle operations
still compete with each other. The separate encoded-file allowance protects
staging and read memory and is preflighted before ownership extraction.
The private schema-v24 manifest carries the current listener's pathname
device/inode identity alongside its descriptor. Terminal
allocation/history/restore and some derived allowances remain unfinished
resource work. The [source-level defense and configuration audit](reviews/runtime-defense-and-configuration-audit.md)
records the dispositions and existing execution owners. This accepted direction
and the README update do not claim that the remaining interface reduction,
terminal allocation work or full recovery/scale qualification is complete.
The [runtime policy refactor](reviews/runtime-policy-refactor.md) records the
implemented boundaries and their local behavioral proof.

[Decision 019](architecture/choices/019-resource-policy-and-honest-qualification.md)
owns configurable resource policy. Live owners follow actual host descriptors
and PTYs plus optional operator quota; retained records independently fund
metadata and optional record quota. Both modes preserve exact candidate fencing,
fully quiescent collection and persistent delete-plus-insert COMMIT ownership.
Hot replay, live-event containers/payloads, control receipts, durable replay, database,
WAL and handoff each have explicit owners. Hot caches may be smaller than disk
history or empty; Attach pages available disk history through the public API.
Valid state exceeding policy is resource pressure, and startup preserves history.

The frozen 1/32/128 baseline and GC 128-record pressure/turnover contracts qualify
those explicit workloads. Their historical evidence does not set production
population limits or prove the revised implementation qualified at scale.

`reliability-budgets.json` freezes daemon CPU, peak and steady RSS, retained
bytes, and per-Run RSS/thread/fd slopes for idle and active 1/32/128 Run
workloads. Cleanup requires no live direct child or attachment and no transient
thread growth. Below memory-only capacity, retained terminal state remains
intentional; at capacity, replacement compacts the exact candidate's already
closed native descriptors before starting the successor. Qualification does not
subtract retained history or mislabel it as cleanup-owned leakage. On the
EOF-driven successful-Control path qualified below, an imported tmux Run instead
releases its incarnation-local Control stdin and stdout reader descriptors and
reaps its Control process before `Interrupted` becomes observable. Retaining its
historical Run record therefore has no per-terminal Control descriptor slope;
this cleanup does not imply Run GC.

### Socket publication and identity

One daemon publication owner keeps the current Unix listener and its bound
pathname device/inode guard together. The socket is created with mode `0600`.
Startup refuses ordinary files and symlinks and replaces a stale socket only
after revalidating identity and liveness immediately before unlink. Serving-time
repair instead binds only an absent name; it never borrows startup stale cleanup
or another listener's guard. An absent private parent is recreated with mode
`0700`, and an unsafe or foreign-owned namespace is refused.

A removed socket name or private parent, or resource pressure preventing a new
bind, is a publication failure rather than Run termination. The original owner
observes and retries with bounded, cancellable work independent of Run count;
unchanged failure diagnostics are deduplicated through the existing bounded
sink. It keeps the same RunManager, Runtime/daemon identities, PTYs, child PIDs,
ordered bytes, pending operations and already accepted streams. Rebinding a
listener does not restart those owners or replay an unknown input. New-client
reachability is established by the ordinary public Hello and Run operations,
not pathname existence, filesystem free space, a live PID or an old connection.
Native owns this endpoint only; an embedding client's control listener remains
that client's responsibility.

Planned exec uses the publication owner's current listener/guard pair and
rechecks its pathname identity before extraction. Its reversible history audit
must not suspend publication recovery. A missing or unverifiable original
pathname cancels only that upgrade and its audit, including cancellation before
the audit reader registers. The serving loop waits for the worker's actual
before/after-extraction result before the original publication owner may repair
the endpoint. It never replaces an already prepared listener or uses runtime
shutdown to cancel an optional upgrade; accepted streams and durable service
remain owned by the original Runtime. The required schema-v24
manifest carries both the descriptor and original pathname device/inode. An
incoming image cannot adopt guard authority from a foreign pathname, even if
that listener belongs to the same PID. A missing name is republished while the
already adopted original Runs are retained; readiness waits for safe publication.
Ordinary republish preserves accepted streams; exec retains its existing
connection-disconnect/reconnect contract and exact Run/output identities. Schema
mismatch is rejected before extraction, preserving the original serving owner;
only the [declared input formats](protocol.md#directional-handoff-qualification)
can transfer ownership, with separate qualification of both actual images.

Shutdown cancels further repair and removes a name only while it still matches
the current owner's guard; a substituted file, symlink or live listener remains
untouched. Pathname recheck and unlink are separate syscalls, not atomic
conditional deletion. Arbitrary hostile same-UID pathname exchanges and
attacker-writable parents remain outside that guarantee; authentication beyond
filesystem access and peer-credential policy is open. The active `LP-04`
wrong-case records actual name/parent loss and controlled publication pressure
separately; source-bound private qualification, not corpus registration or this
contract, establishes a selected candidate's delivered behavior.

### Persistent state and database capacity

Persistent mode validates and exclusively locks one owner-only state directory
before socket publication. One bundled SQLite connection on one actor thread
commits starts, replay coordinates, pruning/accounting, and terminal
transitions; replay payloads are synced to the active external generation
before their coordinates commit. Each output transaction owns one shared replay
file handle and its append offset across all participating Runs. Successful
writes advance that offset without a file-stat call per row; one payload sync
precedes the SQLite `synchronous=FULL` commit. Durable heads publish only after
a confirmed commit. Proven rollback permits tail truncation, while uncertain commit,
rollback or post-commit inspection preserves possibly indexed bytes for recovery.
The writer releases its handle before adaptive transaction reduction; its
destructor never decides commit disposition. Empty payload performs no replay
sync. The actor queue and output grants fund pending work; ordinary append
offers do not block the shared PTY reader when the queue is full. Uncertain
commit/rollback fences later durable mutations until the same owner establishes
the original outcome. Replay conflicts, integrity and owner-invariant failures
remain fenced. Persistence failure preserves accepted bytes, the protected
uncommitted suffix and the last confirmed durable head; it neither invents a
history Gap nor invalidates an intact live terminal model that has consumed
every ordered PTY byte. Actual
source discontinuity still discards that model; a missing model is not rebuilt
from a later screen or guessed state. Startup performs journal
recovery and exact schema/application validation against the schema-12 format
envelope, then uses bounded, restartable page-admitted transactions to
reconcile old running rows, preserve valid retained history under the configured policy, and finally
finish serving-epoch publication. Only after operational revalidation can the daemon
publish its socket. Recovered exited or interrupted Runs support list, status, replay
attach, and Level A fork; input, resize, stop, and recovered Level B fork fail
explicitly. The replacement daemon never opens, adopts, attaches to, or signals
a PID from durable metadata.

The active Raw write cursor is the highest committed physical end in the
actor's verified coordinate index, initially zero. A short file is corruption.
A failed write can leave a longer file. Before reusing that suffix, the actor
requires a settled transaction, the original file identity and an unchanged
external SQLite data version under writer exclusion. The normal append path
needs no additional SQL scan. A group starts at the cursor or the next 4 KiB
format boundary when that avoids touching a block from the preceding group.
Compaction packs retained Raw densely and voluntary packing must reclaim at
least as much space as it copies.

A retried copy can leave an unindexed span before the committed batch. Cold
validation accepts such a span in the active file only when it fits one Raw
transaction and is byte-identical to the contiguous whole groups immediately
following it. Comparison uses fixed buffers and reads only the suspect span
and its indexed counterpart. No unindexed byte enters the replay window.
Other unexplained active gaps, overlaps, short files and discontinuous logical
windows fail validation. Frozen files can have holes from group relocation.

One confirmed group row stores a canonical unsigned variable-length physical
start followed by a single checksummed Zstd frame of coordinates. The Raw
length bounds the number of extents and the decoded frame size. Readers seek
the original Raw ranges using the verified coordinate projection.

The persistence actor derives its replay lookup from the confirmed owner
bindings, retention floors and packed groups. Bounded reads, startup hot-tail
loading and idempotent byte comparison seek the exact Run's predecessor in
that lookup and read only overlapping Raw slices, including a clipped first
slice. Unrelated retained prefixes do not enlarge a warm range read.

A committed Run installs one in-memory persistence output binding. Its two
Run-local cursors refer to the actor's offered and committed bytes. It reaches
the shared capacity flag and same-boot journal through the same Runtime owner,
so public observations can use the committed cursor independently of the
mutable publication lock. Metadata admission measures the actual resident
binding and separate Native output owner, including its retry state.

Live-only enumeration pages the Registry's live ID index. Catalogue enumeration
can read the Registry alone when startup normalization found no historical
rows and the Registry has never parked an archive. Checking this and paging
under the same read lock keeps complete resident lists available during
finalization. Otherwise it reads thin SQLite rows and overlays current owners. Status, creation retries
and Level A fork read an exact row. Attach uses the selected checkpoint and
bounded replay pages.

The Registry retains live owners, unresolved writes and reads that still
pin a Run. After the original terminal commit, complete byte settlement,
backend quiescence and release of the last pin, it releases the full Run and
its hot output and creation index entry. The current daemon keeps compact
closed service and cursor facts, including the last confirmed size and both
terminal observation boundaries. A Run with coverage alone releases its
control queue. A retained Input, terminal reply or Stop receipt
continues to own its existing control funding. Planned exec transfers those
receipts with their exact durable Run IDs and keeps live PTYs attached to the
same child processes. Admission follows host FD and PTY funding, configured
limits and real SQLite or filesystem pressure.

Cold recovery checks every Run and the complete physical replay geometry once.
After normalization it rechecks all Run semantics, logical replay windows,
file bounds and operational invariants. Normalization changes lifecycle fields
and the epoch. A page-pressure retry reclaims detached replay first and can
remove complete confirmed prefix extents under the existing retention policy.
It cannot move or extend surviving coordinates. That preserves the
first non-overlap proof without a second global extent sort. The final check
holds a SQLite writer exclusion and rejects an intervening external commit
using the original connection's data version. This proof is local to startup,
not a durable validity cache.

The public persistence-recovery suite exercises the legitimate heavy-history
case with 50,001 durable records, exact spec and creation-key reads, the old
output range, live-only pagination, creation, fork, removal, and two
daemon instances. The same-daemon retirement test holds a real attachment
through terminal publication, then observes release of the Run and hot
replay while the original Input and Stop results remain available.

Sampling filesystem funding does not retire history or copy replay payload.
Cold recovery leaves optional compaction to the persistence actor's existing
idle turns, including fragmented single generations and interrupted migrations.
Each turn resamples funding, retires only a funded prefix when necessary, and
copies at most the existing maintenance work unit. Valid mixed generations
remain readable before compaction finishes; readiness does not depend on that
optional work. If an append needs that space first, it keeps its original
pending bytes and resumes after a funded retention or copy turn. Independent
metadata operations and confirmed replay can progress between turns. A small
Remove does not move retained Raw immediately. Idle removal cleanup starts a
new copy when it can reclaim at least as many bytes as it copies, or the store
already needs compaction to respect its resource limit.

Persistent Remove and admission-triggered exact replacement withdraw the Run,
its creation key, and its retained replay binding in a single page-admitted
SQLite commit. The published binding changes atomically. An unclassified
commit retains the exact mutation fence until the original connection proves
the outcome. The detached replay owner remains recorded until bounded
background transactions reclaim its coordinates. That durable record makes
reclamation restartable. Detached extents remain part of physical storage
accounting until reclaimed. Generation compaction drops their coordinates
without copying their payload and continues to protect retained Run bytes.
The same WAL and filesystem admission rules fund each reclamation turn.

A Raw append is one independently decodable group in SQLite. The group holds
an ordinal, a file generation, physical bounds and compact coordinates keyed
by the existing replay owner slots. It carries no Raw bytes. The published
ordinal survives a file move, so the original order is independent of where
compaction copies an extent. A stable owner slot cannot be retired while a
group still refers to it. Redundant replay heads and the old table of individual
extents are absent from this format.

One confirmed transaction advances only the affected projections, and unknown
outcomes keep their original group and Run-row witnesses until resolved. Prefix
retirement chooses ordered extents under the existing funding. After each Run
has one eligible retained extent, the remaining cut is shared by bytes across
their windows. No retirement changes a Run's confirmed head. No unknown
or rolled-back transaction advances a projection.

Durable identity, exact creation keys, immutable specs, lineage, terminal facts
and the last confirmed byte head are correctness requirements. Resource policy
must protect those facts and cold recovery, rather than obtaining an apparent
recovery by deleting Runs or starting an empty store. Provider Session identity
and semantic resume remain the embedding client's responsibility. Persistence
does not promise permanent retention of every output byte or cold-restart PTY
continuity.

`ResourceLimits::DEFAULT` in
[`resources.rs`](../crates/ctxmux-daemon/src/resources.rs) has no operator
ceiling for the main database or durable history. An explicit `database_bytes`
quota still funds SQLite pages; without it the serving connection retains
SQLite's actual engine page ceiling, not a fabricated unlimited-byte value.
Replay payload is external to SQLite. Its coordinate rows, uniqueness index and
partially occupied pages consume actual disk resources even below the logical
payload allowance. The former 384 MiB database / 256 MiB replay defaults could
therefore exhaust index funding without exceeding payload policy; increasing a
fixture cap does not prove that owner boundary safe.

Default replay funding follows the observed filesystem's available blocks plus
already allocated replay storage, after the existing append, WAL, SHM and
checkpoint work is funded. Three replay generations fund a source up to twice
the retained window and its packed replacement. Under pressure, the owner first
proves replacement scratch, atomically retires oldest confirmed prefixes and
physically compacts their storage. Explicit aggregate and per-Run quotas remain
independent operator limits. The same owner resolves this policy once per
transaction or maintenance turn, rather than per PTY byte. Observations are not
space reservations against unrelated writers; see
[resource policy](architecture/choices/019-resource-policy-and-honest-qualification.md#storage-and-recovery)
for the retained cost and unqualified memory boundaries.
A maintenance apply or page-proof error before `COMMIT` is not an uncertain
`COMMIT` result. The exclusive connection either confirms an active transaction
was explicitly rolled back, or proves SQLite already ended it without any
attempted commit. SQLite `FULL` can perform that automatic rollback; an extra
`ROLLBACK` reporting no active transaction must not replace the original typed
error with a global fatal fault. An attempted `COMMIT` still requires the exact
Old disposition proof described in the [persistent protocol](protocol.md#lifetime-and-persistent-mode);
unknown, New, hybrid or unreadable outcomes preserve possibly indexed data and
fence later mutations.

After a proven rollback, typed `FULL` and the connection's page count, free pages
and effective maximum identify configured page pressure separately from
external storage shortage. The same owner reclaims confirmed oldest replay
prefixes in bounded, spill-disabled maintenance transactions under its measured
WAL charge. Each commit preserves Run/key/spec/lifecycle metadata and the byte
head while atomically advancing the floor, accounting and truncation fact.
The existing prefix-retention contract also permits safely retiring a confirmed
last extent when necessary. An emptied retained window reports its floor at the
unchanged head and remains
explicitly truncated. Existing Replay/Gap facts never claim the retired prefix
is still available. Accepted but unconfirmed output is not a reclamation source.

The exact original allocating operation retries only after finite reclamation
progress or an actual funding change. Startup reconciliation, Start staging
before child readiness, append and finalize obey this boundary at the unchanged
configured cap. If no safe candidate can fund a Start, it is rejected before
physical launch with no published Run/key or child. Accepted output and finalize
work remain owned and funded in the existing bounded queue; the offered head is
not rewound, same-Run work cannot pass its debt, and a barrier cannot acknowledge
uncommitted work. Capacity blockage does not become a global integrity latch,
a tight retry loop, an unbounded second queue or a reason to disable authoritative
reads and healthy process controls. Actual child reap and durable terminal
confirmation remain separate facts when settlement cannot yet be saved.

Normal cumulative retained history must not turn an unrelated Run's append or
Start admission into a scan of every immutable specification. Aggregate accounting
belongs to the same transactional store owner and follows actual canonical row
changes and rollback; reconstruction uses validated saved state, without a second
durable registry or guessed zero totals. Read-only cache residency is not a WAL
write charge. Spill-disabled admission still proves the original dirty-write and
post-commit WAL bounds. Retention work must leave independent lifecycle and live
Run consumers able to progress while preserving accepted bytes, identities and
truthful floor/head/Gap facts. A progressing page continuation keeps its original
waiting admission; page continuations do not add queue funding. Proven capacity
shortage remains debt of the original Run and its accepted bytes, rather than
holding every waiting-message slot needed by authoritative reads or an exact
terminal removal that can restore funding. Returning that waiting slot never
ACKs terminal settlement or releases accepted Append credits. Independent Runs
share maintenance turns fairly, while an exact candidate replacement cannot overtake that Run's
original terminal settlement. Append barriers cover their prior accepted byte
prefix, without waiting for later unrelated lifecycle work.

Startup reconciliation and serving-epoch publication use the same measured
WAL baseline and transaction-growth proof. A committed WAL within the checkpoint
window need not be emptied before each startup batch. Spill-disabled staging,
FULL durability, both WAL bounds, restartable normalization, and the complete
application and operational checks before public readiness remain required.

External typed `DiskFull` or write-side storage pressure gets a bounded exact
retry after a proven rollback. Continued shortage becomes original ordered debt;
the actor keeps serving reads, lifecycle observation and healthy controls rather
than monopolizing the owner in an unchanged-resource retry loop. Unknown
filesystem funding also retains debt and explicitly refuses new writes. Valid
cold metadata/history remains readable without first reserving a future maximum
append window; optional compaction receiving a proven-old physical write failure
also defers while necessary startup mutations retain their actual page and
commit proofs. Idle pending compaction shares the same capacity-debt boundary:
unchanged funding does not repeat copy, sync or coordinate mutation. Shared durable debt appears through existing public native
`Backpressured` service state, including quiet Runs with their own accepted debt, and clears only after actual
settlement. Its reason stays separate from an unresolved transaction's original
failure or a permanent integrity fence. A
persistence client reconnect neither changes policy nor clears an uncertain
outcome fence; upgrade cannot extract healthy owners past unresolved work.

Removable open failures now retain the original SQLite result, extended code
and immediately sampled connection errno, or the original filesystem errno.
After a proven pre-commit refusal/rollback, missing original paths, corrected
permissions and descriptor exhaustion return to the same bounded debt owner.
The actor retries only after checking the original state directory, database,
lock, replay directory and active generation identities. It never opens an
empty replacement store. Non-space conditions use an owner deadline with
backoff from 50 ms to 1 s; client reads do not accelerate retries. Space pressure
still requires changed funding. A known non-removable errno, changed inode,
symlink or corrupt state remains fenced. `CANTOPEN` without a retained errno is
insufficient evidence for automatic recovery.

A held WAL reader also returns to the original debt queue after bounded
checkpoint attempts instead of monopolizing the actor through an outer retry
loop. Reads validate their actual replay-directory dependency; an unavailable
active destination does not deny a page still stored in an older generation.
Fatal and uncertain outcomes retain accepted output copies, queue funding and
terminal settlement under the original owner. From normal operation onward, the
native raw buffer protects every byte beyond the confirmed durable head, even
when the writer has accepted it. The offered head remains the incremental-send
cursor; it never authorizes eviction. This uses the existing raw buffer and
bounded grants, not an additional recovery copy. When that funded window fills,
only the affected producer pauses; confirmed settlement wakes the same reader.
No additional input or output event is required to resume it.
`storage_failure` reports the current structured blocking fault. The original
`first_failure` is retained until its precise transaction is reconciled; a
foreign owner, corrupt witness or unqualified fault remains fenced. Clearing a
fault does not acknowledge other queued debt: offered/committed heads and
terminal settlement retain their own original completion conditions.

The same `StateStore` now retains the exact old/new witness and continuation of
an uncertain transaction. Its bounded deadline first revalidates the original
physical namespace. If SQLite still holds the original uncommitted transaction,
only that transaction's rollback may complete before inspecting its outcome.
While such a private transaction remains active, durable Replay and checkpoint
reads report unavailable instead of exposing its uncommitted rows; live bytes,
process controls and in-memory observations remain available. Autocommit reads
then distinguish exact Old, New and hybrid/unknown. Neither free space nor a
client reconnect proves an outcome. No alternative database, migration, repair
store or full historical scan participates.

Old returns only the original work to its existing funded owner and permits
truncating only that transaction's unindexed payload. New settles only the
committed subtransaction: its original output/metadata counters and terminal
waiter, its published replay-generation identity, or its coordinate-migration
cursor. A committed maintenance step before an Append does not acknowledge the
Append. A finalized row is not finalized again. Source-file retirement waits
for its original migration cursor, and restoring connection settings remains
part of the original continuation even after a proven rollback. Reconciliation
wakes the existing native owner so quiet Runs can offer their protected suffix
without requiring another input or output event.

Creation keeps the original prepared SQL unit, receipt, publication reservation,
physical Run and cleanup owner. Exact New publishes that original live or
already-ended Run. After an authorized COMMIT, exact Old can resume the original
SQL publication; it cannot spawn again. An aborted or pre-ready transaction's
Old instead releases its original reservation. Original Abort completion keeps
its recovery receipt; loss of the actor is not represented as a live recovery
owner. Exact terminal removal uses the same transaction witness: New commits
its existing Registry removal guard, Old releases it, and neither result repeats
process effects. These persistence uncertainties do not close healthy Run
controls or fail the daemon incarnation. Shutdown still waits for the original
creation/removal continuations and reports unresolved ownership at its real
deadline rather than declaring success early.

A writer that exits has lost its transaction continuation; it cannot be treated
as a temporarily unreadable live actor. The existing storage observation exposes
`actor_stopped` and retains the original failure. This case is contained, not
automatically healed: no replacement actor, invented successful receipt or
cold-start normalization is permitted beneath still-running Native owners.
The Runtime and writer share the same state-lock guard. The writer's unwind
closes its connection but does not unlock that Runtime's namespace; only the
last Runtime owner releases it. Exec handoff still transfers that original
locked descriptor. A second daemon must refuse the same state directory while
any original Runtime owner remains.

Loss of a creation reply or publication unwind retains the original key,
reservation, physical child and creation flight. An irreducible owner does not
enter a retry loop or disable unrelated Native Input/Output/Stop. A missing
receipt does not prove NotCommitted. Accepted output remains in its original raw
owner under the committed cursor, including bytes whose actor queue was lost.
Shutdown requests the original child's cleanup and reports any unresolved
publication at its existing deadline; it does not silently release the fence.
Actual loss of Native wait/child authority remains its separate fatal boundary.

#### Exact creation retirement domain

The optional persistent retirement API seals one exact creation key after the
same key stripe verifies there is no retained Run, unpublished Registry
reservation or cleanup-owned child. A retained result returns that original
Run without controlling it. The original SQLite actor owns the sole permanent
fence table; there is no all-history in-memory projection or second store.
Every related new Start/Fork queries that owner before materialization and
again inside its pre-spawn staging transaction. Unrelated Runs do not acquire
this key's ownership or scan its history.

Only an explicit retirement initializes this domain. The original actor's
page-admitted transaction commits its application_id activation marker, exact
table/index and first key together. Startup accepts precisely the unconfigured
(zero marker and absent domain objects) or validated configured state. Enabled
but missing data is never treated as unconfigured. No existing core Run or replay row is
rewritten, converted, read through an alternative path or discarded; there is
no downgrade promise. The public protocol owns exact requests, results and
marker value. Existing healthy-exec preflight is unchanged and must recognize
the configured domain before adopting the store.

The original maintenance witness includes activation state and the exact key's
fence. Unknown COMMIT retains that witness in the same actor. Exact Old and New
settle only that original transaction, without replaying a process effect; hybrid/unreadable state stays fenced. Reads cannot initialize or repair
the domain. Logical key bytes share transactional metadata accounting, and
SQLite page/WAL/filesystem admission pays the physical cost. No quota pressure,
TTL or LRU removes a fence. An explicitly continued retirement intent is
monotonic and retry-safe in its original persistent Runtime/key scope: an
existing row is only returned; exact Old can be continued by that same intent.
A read does not continue it. Original Start/Fork effects are never replayed.
Memory-only mode does not advertise this capability.

#### Recoverability and antifragility

The page-admitted transaction owner distinguishes a typed SQLite `BUSY` at
`BEGIN IMMEDIATE` with an inactive connection from transaction uncertainty.
That refusal precedes its SQL body. It keeps original append/finalize bytes and
credits as pending work, preserving the engine codes without a fatal latch,
and uses the existing actor recheck/backoff to resume after the foreign writer
leaves. No replacement store, actor, Run or client Input is required. This
classification is local to transaction entry: active transactions, attempted
`COMMIT`, corruption and foreign-store identity retain their existing fences.

**可恢复、抗脆弱** are design requirements for the persistence owner. Recoverable
means that, after a removable fault ends, the original owner can establish the
outcome of its original work and resume the permitted operations without losing
identity or requiring live Runs to be destroyed. Antifragility here has a
concrete engineering meaning: a fault leaves enough evidence to improve the
fault model and an executable regression, so another fault in the same family
has a smaller, bounded effect. It does not mean disks cannot fill or that a
runtime can automatically repair arbitrary corruption.

The [persistent-failure case study](architecture/case-study-persistence-failure-latch.md)
shows an implementation gap at source `c997296`: an unclassified open failure
becomes a permanent string latch, and there is no qualified same-owner
reconciliation path. The following requirements are normative design principles. The implementation
and qualified boundaries are described above and in that case study; they do
not establish that an older live daemon has been upgraded or repaired. The
public protocol remains the authority for client-visible fields and effects.

- **Separate availability, transaction outcome and physical effects.** Record
  the storage condition and its scope, the original transaction's confirmed
  old/new/unknown disposition, and whether the exact process/control effect
  occurred. A failed database commit does not prove a child never ran; a live
  child does not prove its identity or output was saved. No error string,
  absent list entry, elapsed timeout or recovery policy grants replay of an
  unknown Start/Input.
- **Capture faults where their meaning is still available.** Preserve stage,
  affected store/Run/operation, engine and extended error code, available system
  error, transaction state and last confirmed progress. Missing evidence stays
  unknown. An I/O code by itself is neither a corruption verdict nor proof that
  retry is safe. First failure, current condition and recovery progress are
  different observations; a writable probe or another successful operation
  cannot clear the original unresolved outcome.
- **Make recovery an original-owner transition.** Reuse the single state lock,
  Runtime/Run identities and commit witnesses. If the connection must reopen,
  revalidate the same existing store and epoch without creating an empty
  database, adopting metadata PIDs or applying cold-start interruption to live
  Runs. Resolve the outstanding transaction and reconstruct accepted work from
  retained authoritative evidence before lifting its fence. A missing or
  inconsistent source remains isolated and observable. Corruption and unknown
  commit require their own evidence; neither is silently retried as pressure.
- **Conserve accepted work through failure.** Every accepted output range and
  lifecycle operation keeps one owner and its resource funding until confirmed
  settlement or an explicit, contractually permitted loss disposition. Offered
  and committed watermarks remain distinct. Queue cleanup, an empty queue,
  actor liveness or clearing a diagnostic cannot acknowledge bytes or forget
  finalization. Recovery must account for retained memory, indexed bytes,
  uncertain tails and actual gaps, rather than inventing contiguous replay.
- **Fence the smallest proven dependency.** A derived view or one Run's debt
  does not disable unrelated live controls and observations. An unresolved
  transaction in the shared database can legitimately fence that database's
  later mutations; represent that scope honestly. Once the connection and
  transaction boundary are sound, an independent Start need not wait for every
  Run's old output debt to drain if its own durable admission is funded. Keep
  same-Run ordering, exact-key effect fences, accepted-debt credits and fair
  progress. New admissions must not starve old debt. Separate scheduling and
  bounded maintenance within the existing owner before adding databases,
  processes or a second recovery authority.
- **Fund recovery as real work.** Admission and reclamation must account for
  necessary WAL, replay, directory, checkpoint and lifecycle-settlement work,
  including the scratch needed to release space. Filesystem free-space samples
  are not reservations against other writers. Recovery cannot depend on
  allocating an unbounded replacement, enlarging the original quota or deleting
  durable identities. Use bounded retry driven by actual progress or changed
  conditions, plus an explicit recheck path; retry exhaustion ends that active
  attempt, not the possibility of later recovery. Avoid unchanged-condition
  busy loops and public reads waiting behind all maintenance.
- **Declare the physical limit instead of silently changing the promise.**
  Indefinitely unavailable storage, finite memory, unrestricted output and
  complete lossless retention cannot all hold. Honor the existing retention
  contract and expose any allowed Gap with exact byte boundaries. Otherwise
  apply funded backpressure at the affected producer, without blocking the
  shared PTY reader from servicing other Runs. Never silently turn admitted
  durable identity/control into memory-only success. A new loss or backpressure
  policy needs an explicit product decision and behavioral proof.
- **Keep repair independent of the failed success path.** Same-owner recovery
  must not require a healthy persistence barrier merely to be entered. Planned
  upgrade still cannot discard outstanding work: degraded handoff is only
  supportable if the original debt, operations, failure evidence and actual
  live ownership can be transferred and validated. Removing preflight or
  restarting healthy Runs is not recovery. Safe repair of an already-latched
  old daemon must be qualified separately from prevention in a new build.
- **Expose original-operation results through the public boundary.** Native,
  CLI, SDK and embedding clients must retain confirmed dispositions and exact
  identities, with current storage pressure separate from the operation result.
  Observation must have explicit effect semantics: querying an unknown result
  cannot implicitly repeat a launch or input. A client may not bypass a real
  durable precondition merely because many of its services need ctxmux.
- **Turn each incident into a transferable proof.** Pair temporary and
  permanent faults, pre- and post-effect failures, repeated recovery failures,
  noisy and quiet Runs, and hot recovery followed by real cold restart. Restore
  resources in an isolated environment and prove original identity, retained
  bytes/Gap, operation outcome, independent-Run service and bounded cost.
  Include a near-miss where retry must remain refused. Record evidence, gaps
  and a regression for the fault family; a new error-specific branch or a test
  that only starts a fresh daemon does not establish antifragility.

## Technical decision index

Status is explicit so a target document cannot masquerade as shipped architecture.

| Decision                              | Status                                                         | Record                                                              |
| ------------------------------------- | -------------------------------------------------------------- | ------------------------------------------------------------------- |
| Rust and Tokio long-lived daemon      | accepted                                                       | [001](architecture/choices/001-rust-tokio-daemon.md)                |
| `portable-pty` native Backend         | accepted                                                       | [002](architecture/choices/002-portable-pty-native-backend.md)      |
| Unix socket and NDJSON protocol       | accepted for generation 18                                     | [003](architecture/choices/003-unix-socket-json-lines-protocol.md)  |
| Run lifecycle concurrency             | accepted, incomplete policy                                    | [004](architecture/choices/004-run-lifecycle-concurrency.md)        |
| Ordered bounded raw-output replay     | accepted                                                       | [005](architecture/choices/005-ordered-output-replay.md)            |
| Rust schema and TypeScript codegen    | accepted                                                       | [006](architecture/choices/006-rust-schema-ts-codegen.md)           |
| Node TypeScript SDK                   | accepted                                                       | [007](architecture/choices/007-node-typescript-sdk.md)              |
| `crossterm` interactive CLI           | accepted                                                       | [008](architecture/choices/008-crossterm-interactive-cli.md)        |
| Runtime persistence and recovery      | accepted and implemented                                       | [009](architecture/choices/009-runtime-persistence-recovery.md)     |
| Explicit TypeScript Integrations      | accepted                                                       | [010](architecture/choices/010-explicit-typescript-integrations.md) |
| Context, artifacts, lineage, and fork | accepted                                                       | [011](architecture/choices/011-context-artifact-lineage-fork.md)    |
| tmux Control Mode Backend             | accepted and implemented; version lanes pending                | [012](architecture/choices/012-tmux-control-mode-backend.md)        |
| Retained Run resource governance      | accepted, implemented, and qualified for the declared workload | [013](architecture/choices/013-retained-run-resource-governance.md) |
| Recoverable native Input              | accepted and implemented                                       | [014](architecture/choices/014-recoverable-input-operations.md)     |
| Exec-in-place upgrade continuity      | accepted and implemented in persistent mode                    | [015](architecture/choices/015-exec-in-place-upgrade-continuity.md) |
| Interrupted-Run derivation            | accepted                                                       | [016](architecture/choices/016-interrupted-run-derivation.md)       |
| Recoverable native Stop               | accepted and implemented                                       | [017](architecture/choices/017-recoverable-stop-operations.md)      |
| Remote endpoint over system OpenSSH   | accepted; vertical and client-side endpoint contract delivered | [018](architecture/choices/018-remote-endpoint-transport.md)        |

| Explicit resource policy and honest qualification | accepted and implemented; scale qualification remains separate | [019](architecture/choices/019-resource-policy-and-honest-qualification.md) |

## Risk-to-fixture traceability

Architecture claims become durable only when their known failure modes have a disposition.

Each decision record contains a `Wrong-case corpus（错题集）` section and a fixture mapping. The [architecture wrong-case casebook](architecture/casebook.md) is the cross-decision index. A retained case must identify its source, failure mechanism, ctxmux invariant, and one of these dispositions:

- active: an executable fixture runs in `scripts/check.sh`;
- covered: an existing test proves the invariant and is linked directly;
- future: the owning capability or deterministic seam is absent and its activation condition is explicit;
- characterization: the failure shape is retained while the product contract or oracle remains undecided;
- rejected: the case does not transfer to ctxmux, with a recorded reason.

The formal docs deliberately do not depend on the local research corpus that seeded these cases; that working material stays a developer-local aid. The retained cases and their dispositions live in tracked sources instead: `fixtures/wrong-cases.json` carries the machine-readable trace with external `source_refs`, and each decision record restates its cases inline. The point is to keep a checkable disposition for every failure mode rather than an untraceable list of web folklore.

The same discipline covers this repo's own measured performance/correctness rounds: the [`rNN-*` writeups](architecture/measured-rounds.md) are indexed with each round's one-line conclusion, disposition, whether its lesson has an executable guard, and — for rolled-back or refuted paths — a "do not retry" marker.

The [replay capacity and Stop completion case study](architecture/case-study-replay-stop-convergence.md)
connects the storage, worker-admission, and public-completion failures, including
the R36 assumption invalidated by the Stop-then-List reproduction.

The governing rule is compact: terminals are views, Runs are durable, and every stronger claim needs public-behavior evidence.

Current resource policy and qualification objective: [decision 019](architecture/choices/019-resource-policy-and-honest-qualification.md).
Replay payloads remain uncompressed. The [storage benchmark contract](replay-storage-benchmark.md)
owns the accepted evidence requirements for evaluating transaction-scoped sync,
index density and indexed lossless compression; the [local usage grounding](reviews/replay-storage-usage-grounding.md)
is observational input, not a shipped compression or recovery guarantee.
The [transaction sync qualification](reviews/transaction-replay-sync-qualification.md)
records the implemented raw-storage optimization, matched local results and
remaining resource and fleet qualification limits.

## Output delivery observations

One-shot output pages borrow the existing replay window without creating a
live receiver. The Run locks output once to validate a retained screen and
copy just the next page and its geometry. The durable reader resolves exact
original byte extents and limits file reads to those spans. The cold attachment
keeps the full checkpoint and ordered tail. Only the embedding client knows
whether its screen and selection still correspond to a saved position.
A read or replay never authorizes a terminal reply or other live host action.

Raw output, durable retention, live delivery, client-view retention, and rendered
terminal state are separate owners. Gap observations follow the existing live
event and attachment boundaries: no fault registry, periodic fleet poll, retry
worker, or replacement Run is introduced. A shared output owner reports its
own funding/source causes; connection lag and snapshot catch-up add their own
facts; a client reports its own dropped decoded output. Causes merge without
discarding earlier origins. A missed resize can invalidate a continuation view
at an unchanged byte head, so a Gap cannot imply an exact missing byte count.

Three shared cause revisions preserve markers across delivery retirement;
attachment causes do not add shared counters. Each observed Run funds one
Run-local shared delivery owner and actual receiver registry. One inline
envelope needs no heap-slot preallocation. A backlog grows only after funding
its actual container capacity and shared payload, including replacement overlap
and allocator-reported slot slack. Complete consumption or the last receiver's
departure releases unneeded backing; payload leases held by a receiver remain
charged. There is no fixed event-count retention ceiling. Funding pressure may
retire that Run's oldest delivery envelope, reports real output causes or
reconstructs current non-output facts from authoritative snapshots, and cannot
alter original replay or another Run's owner. Empty-queue waits register before
checking readiness, and owner closure wakes receivers after retained boundaries
drain. This is volatile delivery state, not durable original history.

SDK queued diagnostic metadata consumes its existing logical envelope
window, and a returned event belongs to the caller. Extra retention cost is
explicit; no queue, payload, replay or population policy is enlarged to conceal
pressure. Input receipts and child/Native-service facts remain independent of
view loss. The protocol document owns the public cause and recovery semantics.

The Rust client's existing event inbox can replace adjacent unconsumed service
snapshots that differ only by the same pending input's increasing confirmed
prefix. It reuses the funded slot without raising the payload or envelope
budget. Availability, blocking, geometry, fault, settlement and intervening
event boundaries remain ordered; receipts and raw byte replay are unchanged.
This client-owned reduction does not suppress daemon service facts or introduce
a write-quantum history guarantee. The protocol document specifies which
snapshot revisions a consumer may observe.

## One-shot native foreground observation

On macOS, one exact Run may be observed through `observeForeground({runId})` without input, resize, signal, Stop, reap or a new Run. The original NativeEntry/NativeSession and PTY control provide the root/SID/master scope; OS member reads remain outside the shared native turn. A result is `observed`, `unknown`, or `unsupported`. Only a complete revalidated group is observed. Process incarnation and exec generation are opaque strings, never PID/name/birth alone. The SDK carries RuntimeIdentity from the same connection. Provider or Agent identity remains above ctxmux.

The original owner fences beginning and completion against root incarnation, SID, foreground group, members and exec generations. A borrowed descriptor number cannot cross an asynchronous observation. An admitted OS worker keeps its concurrency slot until actual exit. Its result keeps the original byte permit through DTO ownership, encoding and the completed or failed send. Caller timeout is not cancellation of issued OS work. Pressure or uncertainty affects observation only, never healthy input/output or another Run. This one-shot does not advertise continuous exec/foreground notifications.

Observation policy belongs to the existing `ResourceLimits`: worker count defaults to one per four available logical CPUs, at least one, as a width heuristic rather than reserved CPU capacity. Default temporary bytes fund one `MAX_FRAME_BYTES` unit per worker; these are owned buffer capacities, not an allocator or RSS guarantee. Each job accounts for both member sets, retained process/path facts and encoded output before allocation. Darwin reads only the selected PGID into that funded capacity: a NULL libproc size query is not a group count and must not drive allocation. A full buffer, changed membership, missing clock evidence or unsupported physical identity yields unknown/unsupported without retry. The default 1000 ms Runtime wait is a configurable interactive objective, not a claim that every valid host read finishes within it. The independent SDK local read wait defaults to 30000 ms and closes only its own short connection. A timed-out worker still drains, retaining its physical funding.
