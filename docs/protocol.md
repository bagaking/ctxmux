# Local Protocol Generation 32

This document describes the currently implemented local daemon boundary. It is
pre-stable: obsolete contracts are replaced directly rather than preserved with
fallbacks or migrations.

## Transport

- Unix domain socket selected by the daemon operator, or by the first-party CLI
  default (`$XDG_RUNTIME_DIR/ctxmux/ctxmux.sock`, else a process-temp path).
  `ctxmuxd` still requires `--socket`. The CLI starts a sibling `ctxmuxd` when
  a known command needs the daemon and nothing is listening. The SDK does not.
  One 15-second CLI readiness window includes the initial connection and every
  later Hello probe. Expiry closes that reader and reports readiness unconfirmed;
  it never stops a daemon or treats an accepted but silent socket as permission
  to launch another owner. This window does not bound an already-dispatched Run
  operation.
- Socket permissions are set to owner read/write only.
- Each frame is one UTF-8 JSON value followed by a newline.
- A frame may not exceed 1 MiB. An inbound frame over the cap fails decoding and
  closes the connection. An outbound response the daemon cannot fit in the cap
  does not silently drop the socket: the daemon sends a `response_too_large`
  error frame the client can branch on. `list` avoids this case by construction
  through paged thin `RunSummary` rows; the fallback is the generic backstop for
  any response embedding caller-controlled data (for example a `RunInfo` whose
  `RunSpec` is large).
- Raw PTY bytes are strict padded standard-base64 strings on the wire.
  SDK clients decode them once to `Uint8Array` values before
  exposing events or applying byte-based queue limits.

If a requested socket path is an ordinary file or symlink rather than a socket,
the daemon refuses to replace it. A stale socket is removed only after verifying
that it is a socket and that no process accepts a connection there. Before
unlinking, the daemon rechecks the socket's device and inode and probes it a
second time; an observed replacement fails with `SocketTargetChanged` and is
left untouched.

The original serving daemon automatically repairs a missing socket name or
private parent under the [publication owner contract](architecture.md#socket-publication-and-identity).
It does not delete a substituted target or restart Runs. Existing accepted
attachments continue across ordinary republish; a new client uses the same
Hello, Status, Attach and control operations to confirm the original Runtime
and Runs. Resource failure or an unverified foreign target can delay fresh
connections while the original work remains alive. Existing bounded daemon
diagnostics report publication failure/recovery; there is no new generation-22
Run state or publication RPC. Old-stream usability and pathname reachability
remain separate observations. An embedding client's own control endpoint is
outside Native ownership.

## Connection state

A peer may probe the socket by connecting and closing without sending any bytes.
The daemon sends no reply. This probe establishes no Runtime identity.

The first frame must be `ClientFrame::Hello`. The daemon requires an exact
match with its wire generation. The Rust client and TypeScript SDK send their
protocol package’s `PROTOCOL_VERSION`. On mismatch the daemon returns
`version_mismatch` and closes the connection.

A matching generation establishes the wire contract. The `ServerFrame::Hello`
reply carries one Provider-neutral `RuntimeIdentity`:

```ts
type RuntimeIdentity = {
  daemonInstanceId: string;
  runtimeId: string;
  runtimeIdPersistence: "daemon" | "state_dir";
  buildId: string;
  protocolGeneration: number;
  platform: string;
  arch: string;
  capabilities: Record<string, number>;
};
```

These are the public camelCase wire, generated TypeScript, and CLI JSON names.
Rust uses ordinary snake_case identifiers internally. Missing or extra identity
fields, the obsolete snake_case shape, and the obsolete nested-boolean
capability shape fail closed; there is no alias or fallback.
`protocolGeneration` repeats the exact wire-generation fence; capability
versions are per-key contract versions, not another manifest schema version.

`runtimeId` names the logical Runtime or persistent-store lineage.
`runtimeIdPersistence` states its lifetime:

- `daemon`: a memory-only daemon allocates both `runtimeId` and
  `daemonInstanceId` at startup, so cold replacement changes both;
- `state_dir`: the selected state-directory lineage preserves `runtimeId`
  across cold replacement while the new daemon receives another
  `daemonInstanceId`; another state directory is another Runtime.

A validated planned exec preserves both identities. `runtimeId` is not derived
from the serving epoch and is distinct from a Run ID, daemon incarnation,
build, host, Provider, or credential identity.

`daemonInstanceId` is the live retry and authority fence. It is not a Run,
build, host, platform, Provider, credential, socket, PID, or durable process
identity. A persistent planned exec preserves it together with the complete
settled recoverable-Input ledger and cursor. Ordinary `input` retains the prior
receipt semantics: when its result is lost, callers must not retry it. The
separate `recoverable_input` operation below binds the original daemon instance
and can resolve its own lost response.

`buildId` is an opaque daemon-authored build label. The current implementation
derives it from the package version as `ctxmuxd/<CARGO_PKG_VERSION>`; clients
compare its exact bytes and must not parse that format. It may change when a
planned exec loads another image and is suitable only for equality and
diagnostics. It is not a Git commit, binary hash, signature, source
attestation, host identity, or authorization credential.

`platform` and `arch` are serving-build target facts copied exactly from
`std::env::consts::OS` and `std::env::consts::ARCH`. For example, an Apple
Silicon macOS build reports `macos` and `aarch64`, not the Node/release names
`darwin` and `arm64` and not a target triple. They do not probe or fingerprint
the host running the daemon.

`capabilities` is a flat record. Each value is the highest fully implemented
public contract version for that exact key. Both advertisements and client
requirements accept only numeric JavaScript-safe positive integer values in
`1..=9_007_199_254_740_991`; integer-valued JSON spellings such as `1`, `1.0`,
and `1e0` have the same value. Zero, negative, fractional, boolean, string,
`null`, array, nested-object, and overflow values fail closed. An absent key is
unsupported; neither `0` nor `false` represents absence.

The initial availability record is:

| Exact key                                  |  `daemon` | `state_dir` |
| ------------------------------------------ | --------: | ----------: |
| `native.start`                             |         1 |           1 |
| `native.list_live`                         |         1 |           1 |
| `native.terminal_read_position`            |         1 |           1 |
| `native.terminal_replies`                  |         5 |           5 |
| `native.clipboard`                         |         1 |           1 |
| `output.page`                              |         1 |           1 |
| `native.foreground_observation`            | 1 (macOS) |   1 (macOS) |
| `native.input_channel`                     |         1 |           1 |
| `native.input_range`                       |         1 |           1 |
| `native.recoverable_input`                 |         1 |           1 |
| `native.input_receipt`                     |         1 |           1 |
| `native.recoverable_stop`                  |         1 |           1 |
| `native.fork_level_a`                      |         1 |           1 |
| `native.execute_materialized_level_b`      |         1 |           1 |
| `tmux.discover`                            |         1 |           1 |
| `tmux.import`                              |         1 |      absent |
| `services.persistent_state`                |    absent |           1 |
| `services.creation_observation`            |         1 |           1 |
| `services.storage_observation`             |         1 |           1 |
| `services.creation_retirement`             |         — |           1 |
| `services.planned_exec_upgrade_continuity` |    absent |           1 |

An advertised endpoint capability does not promise that a particular Run,
target, external tmux server, or caller-supplied plan is currently usable.
`RunInfo.capabilities` remains the per-Run Backend truth, and Integration
capabilities remain host-process truth. No layer is inferred from another.

Rust and TypeScript clients may carry one caller-retained exact
`RuntimeIdentity` expectation plus a local exact-key capability requirement
record. Neither precondition crosses the wire or adds a negotiation frame:

```text
connect -> send ClientHello(protocol only) -> validate RuntimeIdentity
        -> compare expected identity -> compare capability requirements
        -> send Request or Attach
```

The identity comparison uses Hello on the same connection that would carry the
business frame. Any field or capability-record mismatch returns a typed local
identity-mismatch error and closes before dispatch, so a separate
`runtime_info`/`runtimeInfo()` preflight is not required and cannot create an
endpoint-replacement race.

An advertised version satisfies a requirement only when it is greater than or
equal to the required version. A missing key or lower version produces the
client-local typed `unsupported_capability` error, closes the connection before
any business frame, and never falls back. Keys are compared byte-exactly: the
clients do not whitelist, normalize, case-fold, map from operations, or infer
them from platform or executable state.

One published fact is deliberately not in the record above. Both public client
libraries export `REMOTE_ENDPOINT_CONTRACT_VERSION`, the version of the
owner-host endpoint contract that client implements: the forwarding argument
shape, the readiness rule, the reachability semantics, and the teardown
guarantees.

It is a client-side constant and never a capability key, because a daemon reached
through a forwarded socket observes an ordinary local connection and cannot tell
it apart from a same-machine caller. The side that forwards is the local side, so
it is the side that may state this. A consumer therefore probes two separately
owned facts: this constant for what its linked client can establish, and the
capability record above for what the owner-host daemon can do once reached. The
constant promises no host is reachable, no credentials work, no daemon is
listening, and no Run is controllable; those stay typed runtime failures.

Rust `ping` and `runtime_info`, TypeScript `runtimeInfo`, and CLI
connect-or-spawn readiness remain raw identity inspection paths. “Raw” bypasses
configured identity and capability requirements; framing, the exact identity shape,
and protocol generation are still validated. Generation 14 adds no
version-range or capability negotiation, endpoint discovery, dynamic registry,
Provider catalog, plugin discovery, or host/credential identity.

Changing the confirmed RuntimeIdentity fields or persistence discriminators,
the initial flat keys, the JavaScript-safe positive-integer version semantics,
the Rust target vocabulary, or the client-local pre-dispatch boundary requires
explicit user confirmation and a later reviewed Feature Tracker plan revision
before implementation.

After the handshake, a connection has one of three shapes:

1. A short-lived request receives one response or one explicit error.
2. An `attach` request receives one metadata snapshot header, zero or more
   ordered replay `output` events through the advertised replay head, then live
   Run events until detach, disconnect, Run exit, or daemon exit. Rust and
   TypeScript clients reassemble the replay events before returning their
   public attachment snapshot.
3. An `attach_recoverable_stop` request first resolves the explicitly carried
   Stop operation. Rejection returns one ordinary control response and closes.
   Acceptance receives the metadata header and ordered replay, then the
   ordinary accepted Stop response, followed by the same live or terminal event
   stream as `attach`.

Closing a client socket only removes that attachment. It does not stop the Run.

## Run operations

- `start`: create a PTY and spawn the declared command through one required
  creation operation key, then return Run metadata.
- `discover_tmux`: list live panes from one explicit tmux server socket after
  separately validating the client executable and selected server version.
- `import_tmux`: bind one discovered pane identity and publish a read-only,
  memory-only Run observed through public Control Mode.
- `fork`: create a child through one required creation operation key and an
  explicit Level A or Level B plan, then return metadata containing its
  immediate parent and actual fidelity.
- `list { after, limit }`: return one page of retained Runs as thin
  `RunSummary` rows (identity, backend kind, pid, state, output bytes,
  attachments — never the unbounded `RunSpec`), ordered by ascending `RunId`,
  plus a `next_cursor`. `after` is an exclusive `RunId` cursor (`null` starts at
  the first Run) and `limit` requests a page size the daemon clamps to
  `LIST_MAX_PAGE_RUNS` (512); `null` or `0` means that clamped maximum. A
  non-null `next_cursor` means more Runs may follow — reissue with `after` set
  to it — and `null` marks the end of the fleet. Paging over a fixed-shape row
  keeps a full-fleet enumeration inside the 1 MiB frame no matter how many Runs
  or how large their specs; the pre-generation-16 `list` returned every full
  `RunInfo` in one frame, which silently dropped the connection once the fleet
  exceeded the cap. A caller that needs a Run's spec, lineage, or capabilities
  reads its full `RunInfo` with `status`.
- `status`: return current metadata for one Run.
- `remove`: withdraw one already-terminal, unpinned Run, replying
  `removed { id }`. A running Run is refused `invalid_run_state`. An attached,
  pinned, still-collecting, or not-yet-quiescent Run is refused
  `backend_unavailable`. An unknown or already-removed id returns
  `run_not_found`. Removal checks the exact candidate and descriptor
  quiescence. In persistent mode the same bounded, spill-disabled SQLite commit
  used by admission-triggered exact replacement withdraws the Run and unbinds
  its replay owner. The Run leaves `list`, later requests for that id return
  `run_not_found`, its slot becomes available, and its creation key can elect a
  new Run. Detached replay coordinates are reclaimed in bounded background
  commits that resume after restart. Physical replay files are reclaimed by
  generation compaction under the existing storage limits.
- `input`: write raw bytes to a live Run's PTY.
- `recoverable_input`: write one non-empty caller-keyed native Input at an
  expected applied-input cursor, or recover its retained exact applied range
  after reconnect within the same daemon incarnation.
- `resize`: request new live PTY rows and columns and report the size read back
  from the owning PTY. Every applied resize also updates the Run's
  `current_size` and publishes one `resized` event to existing attachments.
- `signal { signal: interrupt }`: deliver `SIGINT` to the current foreground
  process group. On macOS the retained PTY master uses `TIOCSIG`, so the tty
  driver selects that group without a userspace numeric-PGID check/signal gap.
  Interrupt does not enter Stop or end Run ownership.
- `attach`: return retained output after a cumulative byte cursor and follow new
  output and exit events.
- `stop`: apply or recover one caller-keyed termination of every process in the
  daemon-owned native Run session. The
  waiter normally sends `SIGTERM`, waits for a bounded graceful phase, then
  sends `SIGKILL` to revalidated session members. If Stop is admitted after a
  receive poll but before the natural-exit fence, the waiter drains that queued
  command and reuses the same cleanup and reap proof. Success requires the
  direct child to be reaped and the session to be empty; the receipt reports
  `graceful` or `forced`. A descendant that deliberately enters another session
  leaves the Run ownership boundary and is not claimed by this POSIX session contract.
  Complete-session Stop supports local, same-user, non-elevated processes. The
  waiter keeps the session leader waitable, treats observation and permission
  uncertainty as failure, and performs each `kill` immediately after rechecking
  that numeric PID's SID. POSIX provides no portable incarnation handle for an
  arbitrary descendant, so exit and PID reuse between those two syscalls remain
  a small residual wrong-process TOCTOU; this contract does not claim zero risk.

An unclassified native child-status observation failure is daemon-fatal and
does not create a terminal Run event. The affected Run rejects further live
control with `backend_unavailable`; ctxmux retains the child handle without
signalling it and exits the daemon incarnation instead of polling, fabricating
an exit status, or permitting same-epoch collection. Persistent restart then
applies the ordinary `interrupted { daemon_restart }` reconciliation.

In persistent mode, recovered `exited` and `interrupted { reason:
daemon_restart }` Runs support `list`, `status`, `attach`, `remove`, and Level A
`fork`. They reject `input`, `resize`, `signal`, `stop`, and Level B `fork` with
`invalid_run_state`; a replacement daemon never turns a stored PID into live
process authority.

Tmux discovery remains available in persistent mode, but tmux import returns
`unsupported_capability`: ctxmux does not persist or recover Control Mode
ownership.

Unknown Runs, invalid dimensions, incompatible protocol versions, failed
process spawns, durable mutation failures, and operations against a terminal
Run are distinct public error categories. Unsupported or invalid behavior never
silently succeeds.

Generation 14 retains `run_capacity` for the global retained-Run admission
boundary owned by Decision 013. In memory-only mode it means no exact eligible
terminal replacement can satisfy projected record capacity and is returned
before native spawn or tmux Control startup. In persistent mode it also means
that no exact eligible terminal candidate set can satisfy projected record or
metadata capacity within the admitted SQLite page charge. Candidate Runs,
their replay and byte-exact keys, and the successor Run/key change in one
transaction; Backend or persistence failures remain their own error classes.

Every `RunSpec` includes `declared_inputs`, an ordered list of
opaque workspace, artifact, or context references. The daemon records these
references without dereferencing, copying, normalizing, or inferring ownership
from them. Ordinary `start` returns `lineage: null`.

Level A fork resolves the retained parent and clones its complete immutable
`RunSpec`, including `declared_inputs`. Level B requires a current-incarnation
native control owner that is still open, then executes one caller-materialized
`RunSpec` without merging it with or falling back to the parent. A same-epoch
exited or stopping parent and a recovered historical parent therefore reject a
fresh Level B request. Both variants publish the child only after native launch
succeeds. A Level B tag is not by itself proof that an external Integration
preserved richer state; the Integration capability gate and its behavioral
evidence own that claim.

### Live Run enumeration

`list_live` uses the same ascending Run ID cursor, page size, and thin
`runs` response as `list`. It enumerates current running owners from the
Runtime's live index. Persistent clients can restore a workspace by listing live
owners and calling `status` for the exact retained Run IDs they already know.
Use `list` for the retained catalogue. The Hello capability
`native.list_live: 1` advertises this request, and a walk can observe changes
between pages.

### Retry-safe Run creation

`observe_creation { operation_key }` reads the existing retained key mapping
without submitting a Start or Fork. Its optional `services.creation_observation`
version 1 capability is checked only for this operation. A `creation_observation`
response contains an `observation` with the exact echoed `operation_key` and
either `outcome: "retained"` plus the original current `run: RunInfo`, or
`outcome: "not_retained"`. The latter means no mapping is currently retained;
it is not a `not_applied`, never-dispatched or safe-retry receipt. An in-flight
creation may not yet have published its mapping, and removal can reclaim it.
An unpublished Registry reservation or a collecting/removing retained owner
returns the existing `backend_unavailable` error. Registry invariant failures
remain errors rather than absence.

This lookup does not acquire a creation stripe, dispatch Backend work, query
the persistence actor, prune state or activate a daemon. SDK receipts pair the
result with the Hello identity from the same connection and validate the
echoed key. The key is not authority to input, attach or stop a Run. The CLI
`ctxmux --socket <path> creation <key>` (or explicit `CTXMUX_SOCKET`) uses this
read-only endpoint; it never starts a daemon. This observation adds no
persistent records.

Every `start` and `fork` request carries one caller-owned
`CreateOperationKey`. It is a non-empty opaque UTF-8 string of at most 128
bytes. Equality is byte-exact: ctxmux does not trim, case-fold, or parse the key.
The key is returned only as a typed operation fact, never interpolated into error
messages. The key is not a `RunId`, Session identity, mutable tag,
owner credential, or attach target.

The daemon compares canonical typed requests after decoding and
default application, not raw JSON member order. A canonical Start is its exact
`RunSpec`. A canonical Fork is its parent `RunId` plus exact `ForkPlan`; Level A
therefore compares the parent and `level_a`, while Level B also compares its
materialized `RunSpec`. Ordered arguments and declared inputs remain ordered;
environment member order does not create a different request.

While the resulting Run remains retained, the same key and canonical request
return the current `RunInfo` for that original physical Run. Dynamic state,
output cursors, and attachment counts may have advanced since the first
response. Reusing the key for another Start or Fork returns
`creation_conflict` and creates no child. Lookup precedes current parent and
capability validation, so retrying an already-created Fork still converges
after its parent becomes historical or is no longer retained.

A spawn failure before a child exists does not consume its key. The daemon
prepares every fallible PTY reader and writer view before physical launch.
Immediately after launch it constructs native control and arms one private
publication owner before output/wait owner registration can fail or unwind.
A proven uncommitted persistence rejection asks the daemon-wide child owner
to clean up; only the final cleanup-owned `child.wait()` proves child reap, and the key
becomes reusable only after the output, lifecycle, control, input, and Run owners
are also quiescent. Until then the first request reports `persistence` with an
explicit rollback-pending detail, while setup failure or creation-owner unwind
reports its original error, and one bounded daemon-private cleanup owner
retains the unpublished Run plus an exact-key fence. A matching retry reports
`backend_unavailable`; different canonical reuse reports `creation_conflict`.
The fence publishes no Run, retains neither the random key stripe nor a launch
permit, and is reported by bounded shutdown. It is not a durable tombstone and
cannot survive daemon crash.

Durable `COMMIT` is the point of no return. If a post-commit physical-file
check fails, writes remain fenced until the original evidence can be checked,
and the first request reports
`persistence`, but the daemon still publishes the committed Run and key in its
registry; a same-key retry returns that Run rather than launching another
process. Likewise, failure to deliver a response does not roll back the Run or
mapping. In persistent mode the key is one required, byte-exact unique column
in the same Run row, so commit, recovery, retention eviction, and collection
bind or remove them together. Memory-only mappings last for the retained Run in
the current daemon epoch.

This is bounded retry convergence, not global exactly-once execution. After a
Run and its mapping are collected, the key may create a new Run. A daemon crash
before atomic persistent publication is still outside live process recovery;
ctxmux does not preserve a pending tombstone, adopt an unrecorded process, or
claim that such a process cannot have survived.

Generation 23 preserves creation failures in the existing top-level
`ProtocolError` envelope. Optional `creation_failure` contains the exact
`operation_key` and `disposition: "not_applied" | "unknown"`. It is independent
of `ControlFailure` and carries no input prefix. A proven pre-spawn durable
admission refusal is `not_applied`; a transaction rolled back **after physical
launch**, cleanup after launch, a committed publication whose response fails,
or unproven creation completion is `unknown`. These are physical-effect facts:
`storage_failure.transaction_outcome: "not_committed"` does not imply
`creation_failure.disposition: "not_applied"`. Neither a missing field nor an
absent list entry proves a negative. Unknown does not authorize another launch.
Retained committed keys continue to resolve the original Run.
An unresolved creation keeps its original Registry reservation, child and
creation funding while the persistence owner checks its retained transaction
evidence. Restored storage can complete that original publication, including a
child that already exited; no Start, Fork or input is resent. A proven old
database transaction after launch permits only completion of the original SQL
publication. A pre-launch transaction without commit authorization can instead
release its reservation after its rollback is proven. Neither recovery clears
an unrelated shutdown or native child-wait failure. The original response
remains unknown; subsequent read-only creation observation returns the settled
original Run when publication is complete. If the persistence actor stops or the
publication owner unwinds, the original unresolved key, child and reservation
remain fenced. This is containment, not a promise of same-incarnation recovery:
healthy retained Runs keep their existing Native control capabilities, and the
original operation remains unknown rather than authorizing a new Start.
The disposition describes this dispatched request, within the retained-key
contract above. It is not a timeless claim about every earlier use of a key.
A consumer already holding an unknown original result must not resend it to
obtain a later `not_applied` result and overwrite that uncertainty.

Rust `ClientError::Protocol` and TypeScript `CtxmuxProtocolError` retain these
facts (`creation_failure` / `creationFailure`, and `storage_failure` /
`storageFailure`). Both clients reject a failure naming a different creation
operation. Neither client retries a Start or Fork automatically. CLI
`start --json` and `fork --json` print one stdout object: `{ "run": RunInfo }`
on success or `{ "error": ProtocolError }` for a daemon rejection. A dispatched
request with a local/transport failure instead reports `{ "transport_error":
string }`, supplying no daemon disposition. Failures exit nonzero and retain
human-readable stderr. Argument/activation failures can occur before this
request-result output. Without `--json`, ordinary CLI presentation is unchanged.

### Exact persistent creation retirement

The optional `services.creation_retirement: 1` capability is advertised only in
persistent mode. `retire_creation { operation_key }` serializes with Start and
Fork on that exact key. Its `creation_retirement { retirement }` response is:

- `retained { operation_key, run }`: the original retained Run is returned, with
  no Stop, signal, replacement, input or change to its existing capabilities;
- `retired { operation_key }`: the original store has committed a permanent
  fence. No later Start or Fork with that byte-exact key can launch a child.

An unpublished reservation, collecting/removing Run or cleanup-owned physical
child leaves retirement unavailable. Absence from retained history does not
prove that the historical creation never happened. A retired result makes only
the forward fence promise. Reusing a retired key returns `creation_retired`
with the original key and `creation_failure.disposition = not_applied` for this
new request, without claiming that an older request was never applied.

`observe_creation_retirement { operation_key }` is a separate read-only request.
Its `creation_retirement_observation { observation }` carries the exact key and
`retired` or `not_retired`. It never creates a table or fence. An unresolved
original transaction remains unavailable until its sole actor establishes
exact Old or New. `not_retired` grants no permission to replay an unknown Start.
Retirement is a retry-safe monotonic intent scoped to the original persistent
Runtime identity and byte-exact key. A lost reply can be read through this
separate observation. An explicitly continued original intent may also resend
retirement: an existing fence returns its original row, retained Runs remain
retained, unknown physical owners remain unavailable, and an unresolved COMMIT
stays with its original actor witness. Exact Old permits the same intent to
continue; it never authorizes replaying an unknown Start or Fork. A read itself
never adopts or continues that intent. Callers retain the original Runtime
identity and validate Hello on the dispatch connection before every attempt. Existing `services.creation_observation: 1` and
its retained/not_retained wire remain unchanged.

Rust `Client::retire_creation` / `observe_creation_retirement`, SDK
`CtxmuxClient.retireCreation` / `observeCreationRetirement`, and CLI
`creation-retire <key>` / `creation-retirement <key>` use that same public
boundary. Each returns the Runtime identity from its dispatch connection and
validates the echoed key. Both CLI leaves require an explicit socket and never
activate a replacement Runtime. Memory-only endpoints explicitly reject the
new operations without affecting their ordinary Run capabilities.

The original SQLite actor initializes this optional domain only on the first
explicit retirement, atomically committing application_id `0x43585231` (ASCII
CXR1), the exact `creation_retirements` table/BINARY unique index and first fence.
Zero marker with no domain objects is unconfigured. An enabled marker with
missing, changed or invalid domain objects is corruption; it is never rebuilt.
Core Run and replay rows and their read paths are unchanged. This is native creation
of a new domain, not migration, dual storage, downgrade compatibility or repair
of an old store. Images that do not understand the configured domain are not
qualified replacement targets. The existing upgrade preflight remains intact.
Fences have no TTL, LRU or automatic collection. Their UTF-8 key bytes consume
the existing logical metadata allowance; actual SQLite pages, dirty writes,
WAL and filesystem work pass the original admission proof. Cold restart and
healthy planned exec preserve the same store, marker and fences. A capacity
refusal preserves existing data and does not manufacture a retired receipt.

### Recoverable native Input

`RunInfo.applied_input_bytes` is the checked byte cursor owned by a current
native Input writer. It is `null` for tmux and recovered historical Runs. Every
successful native Input path, including legacy short-lived and attachment
commands, advances this one cursor after complete `write_all` plus flush.

A recoverable request carries the Hello's original daemon instance, one
per-Run `InputOperationKey`, the Run, exact non-empty bytes, and the cursor
expected immediately before the write. Instance comparison precedes Run lookup.
The FIFO writer checks the cursor immediately before mutation, so two unique
operations cannot both consume the same range. Success returns
`input_applied { run, range: { start_byte, end_byte } }`. The returned Run is
the requested Run and its current cursor is at least `end_byte`; later FIFO
Input may have advanced it after this operation completed.

While an operation is pending or retained, an exact retry joins or returns the
same result; another payload or expected cursor with that key returns
`input_operation_conflict`. By default the Run-local ledger retains at most 256 entries and
1 MiB of request bytes. It is incarnation-local, not connection-local. A
planned exec-in-place upgrade carries its complete completed/unknown entries,
poisoned-lane state, and applied cursor in the validated handoff manifest; a
cold replacement does not. Only completed results can be evicted. A request
that cannot fit the ledger even after reclamation leaves them intact. Clients use a
fresh key for every new logical operation; an exact retry after eviction still
has an old expected cursor and returns `input_cursor_mismatch` without mutation.

Partial write, flush failure, or writer panic returns an `unknown` failure,
retains that keyed unknown result, and poisons the Input lane. No applied range
or cursor advance is invented. A cold replacement daemon returns
`daemon_instance_mismatch`; ctxmux never claims cross-crash exactly-once Input.

Generation 32 requires a frozen `cursor_policy`. With `exact`, the requested
cursor must equal the physical cursor. With `allow_terminal_replies`, only an
unbroken range of confirmed Native replies on the same Run can move the
physical start past the requested cursor. A different policy on a retry
conflicts with the retained operation. The result reports the actual applied
range. The read-only receipt lookup binds the original requested cursor and
returns that same physical range. Clients checking a logical operation must
also validate it against the original policy and payload.

#### Read-only recoverable Input receipts

`native.input_receipt: 1` advertises `observe_input_receipt { key }`. The key
contains the original `daemon_instance`, Run `id`, `operation_key`, and frozen
`expected_byte`. The request carries no payload and never enters the PTY
writer. The response echoes the key in `input_receipt { key, outcome }`.
The ledger and applied cursor are sampled under the same Native owner lock.

| Outcome state | Evidence available                                                                                                                                            |
| ------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `applied`     | The retained result contains the exact nonempty physical `range` of the original operation.                                                                   |
| `pending`     | The original keyed operation is admitted and has no settled result at the time of the read.                                                                   |
| `unknown`     | The owner retained a failure and any confirmed prefix. It cannot prove the complete write.                                                                    |
| `absent`      | The key has no retained result and the cursor has not passed the supplied original baseline. A completed write of this operation would have passed it.        |
| `unavailable` | The key has no retained result and the cursor has passed that baseline. A completed result may have been evicted, or another write may have moved the cursor. |

The daemon refuses the wrong incarnation before looking up the Run. A Run
without a retained Native owner has no observable ledger. A retained key
with a different original baseline returns `input_operation_conflict`.
The same key on another Run is an independent address. Store the original
full address before dispatch. A client applying a receipt to its own journal
checks the Run, key, byte length and original cursor policy. An `exact` range
must start at the expected byte. With `allow_terminal_replies` it may start
later under the confirmed-reply rule above. No observation grants permission
to replay input. Receipt
retention and planned exec handoff follow the existing ledger contract.
A terminal Run uses its existing retained incarnation owner, including after
the durable history registry releases the resident Run payload.

The TypeScript SDK exposes `observeInputReceipt({ daemonInstance, runId,
operationKey, expectedByte }, { signal })`. The Rust client accepts
`InputReceiptKey` in `observe_input_receipt`.

### Recoverable native Stop

Every native Stop carries one caller-retained operation:

```ts
type RecoverableStop = {
  daemon_instance: string;
  operation_key: string;
  id: string;
};
```

The caller first retains the current Hello's `daemonInstanceId`, one fresh
`StopOperationKey`, and the exact `RunId`. The key is an opaque, byte-exact,
non-empty UTF-8 string of at most 128 bytes. Instance validation precedes Run
lookup and mutation. A request naming another daemon incarnation returns
`daemon_instance_mismatch`; it never probes or stops the named Run.

The first admitted operation atomically binds its key and Run before native
Stop mutation. Concurrent or later retries with the same key and Run join the
in-flight result or replay the settled `stop { disposition }` receipt. This
works across short connections, attachment connections, response loss, and a
fresh client. The attachment command ID remains correlation-only; recovery
comes from resending the complete retained Stop operation.

An ordinary `attach` request remains observation-only. A terminal Run sends
its retained replay, exactly one terminal event, and EOF without waiting for a
possible later command. A caller that needs both fresh-client Stop recovery and
an attachment uses `attach_recoverable_stop`, carrying the complete retained
operation in the initial request. The daemon resolves that operation through
the same ledger while pinning its exact Run, then sends the attachment snapshot
and replay, the ordinary `control_accepted` Stop receipt, and the normal live or
terminal event stream. This explicit composite avoids both a lost-wakeup window
and an indefinitely retained terminal attachment.

A different key for a Run that already owns a Stop operation, or reuse of the
same key for another retained Run, returns `stop_operation_conflict` before
mutation. The Runtime retains at most one Stop record per retained Run and one
global key binding for that record. A `not_applied` owner result releases the
record; an accepted or `unknown` result remains replayable until that exact Run
is collected. Collection cannot cross an in-flight settlement and atomically
removes both the Run record and key binding; only after that boundary may the
same key identify a Stop for another Run.

A validated planned exec carries settled accepted and unknown Stop records
with the preserved daemon incarnation. Pending Stop settlement prevents the
reversible handoff from proceeding. A cold daemon replacement receives a new
incarnation and deliberately does not recover this ledger, so an old retained
operation fails at the instance fence. This is the narrow
`native.recoverable_stop: 1` contract, not a generic mutation framework,
cross-crash process adoption, or authorization mechanism.

### Input-only connections

Generation 25 adds `Request::OpenInput { id }` and
`ServerFrame::InputOpened { run }` (`native.input_channel: 1`). The opening
returns the original RunInfo on the same Hello-qualified connection before any
Input. It is read-only: it does not start a Run, subscribe to output, replay
bytes, restore a terminal, or increment the attachment count. tmux Runs retain
their read-only capability and cannot open this native input surface.

After opening, the connection accepts only the existing command-ID `Input`
frames and returns their original `CommandResult` frames. IDs start at 1 and
increase strictly per connection. No Resize, Signal, Stop or output frames are
added to this surface. Native admission preserves FIFO and reuses the existing
input payload, command-memory, writer and upgrade-request owners. Completion
is independent: a later input can reach the native owner before an earlier
result is delivered. Original writer ranges and rejected `not_applied` or
`unknown` outcomes retain the ordinary Input contract below; the channel never
replays an unresolved command.

The SDKs share their existing command receipt owner with Attachments. An input
channel uses the existing 64-command and 1 MiB raw pending-byte windows without
the Attachment-only 32-input reserve for other control kinds. TypeScript
`waitWritable(byteLength, signal?)` and Rust `wait_writable(byte_length)` observe
capacity without accepting, copying or queuing a payload, or reserving a slot.
Registration precedes the capacity check; actual result settlement and close
wake waiters. Callers retain their payload, recheck their target/authorization
when awakened, and call `input` in their own admission order. Final dispatch
still checks capacity and the exact encoded frame; a native capacity refusal
remains `not_applied` and does not trigger retry. Input uses JSON number arrays,
so length-only waiting rejects lengths whose shortest representation cannot
fit; actual byte values still undergo exact frame validation.

Closing a channel leaves its Run and already admitted writes intact. Unsent
capacity waits cancelled or closed locally are `not_applied`; sent commands
whose unique result is lost become `unknown`. `closed` reports connection
retirement independently of individual command results. The original Run's
terminal publication notification closes a cold input connection after pending
results settle, without an output reader, a later request or a polling task.
Output view detach, failure or replacement cannot close an independent input
wire. Public opening snapshots are copies or immutable borrows and cannot
change the channel's original target identity. Open connections still use OS
descriptors/tasks; this capability adds no global connection quota.

### Control correlation and owner receipts

Short-lived `input`, `resize`, and `stop` requests and the corresponding
persistent-attachment commands share one `ControlReceipt` contract. A
successful short-lived operation returns `control_accepted` with current Run
metadata and its receipt. A rejected short-lived control returns
`control_rejected` with a `ControlFailure`; other request classes continue to
use their ordinary response or top-level error frames.

Each attachment `input`, `resize`, or `stop` frame carries an
`AttachmentCommandId`, an unsigned 32-bit integer in `1..=4294967295`. The
first ID is one; each later ID is strictly greater, and gaps are allowed. The
daemon therefore needs to retain only the latest structurally valid ID it
observed per attachment, not an unbounded set. It returns a separate
`command_result` frame carrying the same ID and either an accepted receipt or a
rejected failure. Command results are not Run events: output, gap, Backend
observation, and terminal lifecycle remain on the event stream and cannot
consume a command promise accidentally.

An attachment command ID provides correlation only. It is not an idempotency
key, permission to retry, durable command identity, or deduplication record.
IDs reset when a new attachment connection is created. A non-increasing ID or a
first ID other than one is an attachment-fatal, pre-dispatch protocol violation:
the daemon applies no command for that frame, sends no `command_result` that
could be mistaken for an earlier occurrence of the same ID, and closes the
attachment. Zero is rejected by frame decoding. Once a structurally valid ID is
observed it is consumed before owner admission, so a command rejected for
backpressure, capability, or state cannot reuse that ID. Once the maximum ID is
consumed, the client waits for its pending results, detaches cleanly, and uses a
new attachment for future commands.

For each structurally and sequentially valid command, the daemon sends exactly
one `command_result` or the connection terminates. Reconnecting with only an
attachment command ID does not resolve whether a command whose result was lost
took effect. On EOF, transport error, or fatal protocol violation, the client
locally marks every command without its unique result as disposition unknown.
Uncertain ordinary Input, Resize, and Signal must not be replayed. Recoverable
Input and Recoverable Stop are separate, narrow operation contracts: their
complete caller-retained operations may be retried as specified above, but
their keys do not change attachment command-ID semantics or generalize recovery
to Resize or Signal.

Recoverable Input's per-Run key conflict guarantee lasts only while the
operation is pending or retained in its bounded result ledger; callers use a
fresh key for new logical operations. An evicted exact retry remains safe
because its original expected cursor is stale and fails before mutation.

Receipts name the precise owner boundary reached:

- `input { range: { start_byte, end_byte } }` carries the original writer's
  half-open applied interval in generation 24 (`native.input_range: 1`).
  Acceptance means the complete input reached the daemon-owned PTY write
  boundary; `end_byte - start_byte` equals that command's encoded byte length.
  Ordinary empty Input returns `[cursor, cursor)` without writing PTY bytes.
  A partial write is never accepted, and acceptance does not prove that the
  child read or interpreted the bytes. The range belongs to this command: a
  later `RunInfo.applied_input_bytes` may already include other writers and
  cannot reconstruct it. SDKs validate each correlated range independently;
  reply arrival order does not imply interval order. Losing an ordinary result
  remains unknown and never authorizes replay. Recoverable Input retains its
  separate nonempty operation, CAS and retained-result contract.
- `resize { applied_size }` is the terminal size read back from the owning PTY
  after resize. It lets clients detect and repair requested-versus-applied
  drift rather than treating the requested size as fact.
- `signal { signal }` proves the daemon's retained native PTY owner delivered
  the requested portable signal. On macOS the kernel selected the PTY's current
  foreground process group at the `TIOCSIG` mutation boundary.
- `stop { disposition }` proves the waiter reaped the direct child, observed
  the complete owned session empty, and the public terminal state is visible
  before the response is returned. `graceful` means no forced phase was needed,
  including an owner-ordered natural exit after Stop admission; `forced` means
  at least one session member required `SIGKILL`. Cleanup and durable
  finalization remain independently scheduled, so a slow store cannot consume
  cleanup admission. If terminal publication cannot be confirmed within the
  bounded visibility grace, the response is `unknown`; the caller retains the
  same operation key and retries it to confirm the postcondition without
  entering the physical Stop owner again.

Every wire `ControlFailure` carries `not_applied` or `unknown`. `not_applied` means
the command did not cross its mutation boundary. `unknown` means it may have
crossed that boundary, so retry must fail closed at the client unless the
operation has independent idempotency evidence. A partial PTY write, a resize
whose readback fails after mutation, or another daemon-observed ambiguous owner
failure may therefore be rejected as unknown. Transport loss has no wire
failure frame; it produces the separate client-local unknown result described
above.
The `control_backpressure` code reports bounded live-control admission failure
with `not_applied`; input saturation must not be represented as successful
acceptance or allowed to starve resize and stop.

Clients bind each control result to its originating command; attachment results
additionally bind its ID. An unknown or already-completed ID, duplicate result,
receipt-kind mismatch, input count other than the original data length, or zero
applied rows or columns is a daemon contract violation: the client closes the
attachment and marks every unresolved pending command, including the implicated
one, unknown. Ordinary decoded control failures use correlated
`control_rejected` or `command_result { rejected }`; top-level errors are
reserved for handshake, malformed frame, attachment sequencing, and other
pre-dispatch failures.

First-party clients exact-encode a control frame before consuming its
attachment command ID or admitting it to the writer. A local connect or encode
failure is therefore `not_applied`; a transport failure after send begins is
`unknown`. One Attachment permits one pending event-consumer call. After the
single terminal event is delivered, ordinary daemon EOF ends that event stream
cleanly even though any still-unresolved command result remains unknown.

Every `RunInfo` declares a Backend and its generic capabilities. Native Runs
have a `RunSpec` and daemon-owned child authority. Imported tmux Runs have no
launch spec and expose their import identity across `backend` plus `pid`:
`backend` carries the server/session/window/pane fields, while `RunInfo.pid` is
the pane PID observed at import. That tmux PID is identity evidence, not ctxmux
process authority, and ctxmux never signals it. Imported Runs advertise only
list/status/attach plus `raw_since_import` replay. Input, resize, stop, and both
fork levels fail with `unsupported_capability`; they never fall back to a
native operation.

## Imported tmux panes

One imported Run represents one pane selected at import time. It does not
represent a tmux session, window, or mutable layout. The import fence contains:

```text
explicit socket path
+ server PID and server start time
+ session ID
+ window ID
+ pane ID
+ pane PID
```

The selected server reports `tmux_version`; the local `tmux -V` client version
is a separate compatibility check. Import publishes the Run only after the
Control connection confirms the complete tuple. Pane relocation, relinking,
respawn, death, or server replacement—including replacement that reuses tmux
IDs—fails closed as a target change. Server loss is distinct from target
change.

A linked pane can appear in more than one discovery row with the same pane ID
but different session/window associations. Discovery preserves those public
associations. Generation 14 import accepts only socket path plus pane ID, so it
fails with `target_changed` unless that pair resolves to exactly one complete
tuple; it never chooses an association by row order.

Control Mode remains a public tmux boundary. ctxmux neither speaks the private
tmux client-server protocol nor asks clients to bypass the ctxmux protocol.
Control output is parsed as bounded framing plus octal-escaped byte payloads.
Empty LF and CRLF records remain records; a true EOF is distinct, and EOF in an
open command block is incomplete framing. Before readiness, malformed or
incomplete framing and invalid or unowned command results reject import with an
explicit Backend error, and no Run is published. After readiness, the same
faults interrupt the imported Run with `tmux_protocol_error`. A true EOF before
readiness rejects import. After readiness, natural control loss (EOF, `%exit`,
child exit or a failed periodic write) triggers one bounded public identity
query. A replaced socket, changed server epoch, missing/dead target or changed
or ambiguous target tuple interrupts the Run with `tmux_target_changed`.
An unavailable query or an intact target with a lost observation connection
interrupts it with `tmux_server_unavailable`; neither path reattaches. Shutdown
and confirmed protocol faults keep their own disposition. Control-client exit
alone is not evidence of server death. The adapter admits one pre-session attach bootstrap
result and keeps at most one identity probe plus one continue request pending.
Generation 14 does not claim general tmux command correlation beyond those bounded
serial operations.

Tmux owns the pane process and PTY throughout. Disconnecting ctxmux clients or
shutting down ctxmux closes only ctxmux-owned Control clients. A read-only CLI
attach still supports local `Ctrl-b d`; ordinary terminal bytes are not sent to
the pane.

## Output and reconnect

PTY output is divided into contiguous half-open cumulative byte ranges. An
omitted per-Run hot or durable replay quota follows its respective aggregate
budget; there is no independent default 4 MiB history ceiling. Explicit per-Run
quotas remain configurable, and aggregate pressure can evict old history.
An attachment supplies its last observed byte cursor and receives:

- retained bytes after that cursor, slicing the first range when it falls inside a retained chunk;
- the first retained byte and total output bytes allocated;
- a `truncated` flag when required output was already evicted;
- future ordered output, Backend observation, confirmed resize, raw-output gap,
  explicit observation discontinuity, and exit events.

The daemon subscribes an attachment before taking its replay snapshot and
deduplicates live events already covered by that snapshot. Before publishing an
exit event, it drains readable final output, including output paused for durable
backpressure. An idle surviving writer receives a one-second terminal drain
deadline; an idle cutoff records a source gap instead of claiming complete output.

Attachment command results are multiplexed beside these events but are not
part of replay and are never retained across reconnect. A client that permits
multiple in-flight commands must demultiplex the single inbound stream by
`AttachmentCommandId`; competing socket readers are outside the contract.

`RunInfo.durable_output_bytes` is `null` in memory-only mode. In persistent mode it
is the highest contiguous output byte committed by the store actor and may
lag the live `latest_output_bytes`. A same-host daemon restart in the same OS
boot recovers the retained disk window and the ordered Native output published
before disk commit. Reopened attachments can read that suffix while disk
persistence is unavailable. The durable cursor continues to describe the
last confirmed disk commit. Across a host reboot or power loss, the committed
disk window defines recovery. A late attachment receives either one `exited`
event or one `interrupted` event after replay reassembly.

A latched persistence failure leaves `durable_output_bytes` at its committed
head and marks the affected replay history as truncated. `TerminalContinuation`
may still be `basic_vt` when the live model has consumed all ordered source bytes
at the reported geometry. A history saving gap alone does not change that live
screen authority. Actual ordered-source discontinuity still yields an unknown
continuation; an already absent model is not reconstructed by this distinction.

Output persistence can [batch small Appends](architecture/small-output-persistence-batching.md)
across empty-queue intervals before opening a store transaction.
Live attachment delivery does not wait for that collection or commit. Lifecycle
requests and durable barriers end collection early; terminal output and terminal
state still commit before terminal publication. The collection window is not a
durability latency guarantee: queued work, sync, checkpoints, and storage retries
can make `durable_output_bytes` lag longer.

Terminal settlement first commits that Run's already accepted output prefix;
it gathers only that Run's queued appends, without waiting for a collection
window or placing unrelated Runs behind a global drain. Its final replay then
supplies the unaccepted tail. The hot and durable history floors are independent:
final replay can span an older prefix already committed and retired by storage.
Settlement omits that retired prefix, verifies every retained overlapping byte,
and commits the contiguous new suffix together with the terminal state. Generic
replay mutation, changed retained bytes, recoverable missing ranges, and unknown
COMMIT outcomes still fail closed. A recovered exited Run preserves its original
PID as historical identity; `native_service.owner = stopped { historical }` and
closed input/output distinguish that identity from live ownership.

Retained replay is not encoded into one potentially oversized JSON value. The
initial `attached` frame carries replay cursors and `truncated` with no retained
chunks; each retained chunk follows as one ordinary ordered `output` event.
Consequently the 1 MiB limit applies to each frame, while one attachment may
reassemble several MiB of bounded history.

The wire schema makes this distinction explicit: `AttachedHeader` contains an
`OutputReplayHeader` with no `chunks` field. `AttachedSnapshot` and
`OutputReplay` are client API types produced only after ordered reassembly; a
wire header containing `chunks` is invalid.

`Gap { latest_output_bytes, causes }` reports a delivery or continuation-view
discontinuity. Its required fixed cause set contains `live_event_pressure`,
`subscriber_lag`, `source_discontinuity`, `terminal_catchup`, `geometry_lag`,
`client_view_pressure`, and `unknown`. Each is a boolean; at least one must be
true. The original owner sets observed causes. An unclassified cause is
explicitly `unknown`; a client never infers a PTY failure from a byte head.
Generation 22 replaces the head-only wire shape. Earlier generations fail the
Hello fence; omitted causes are invalid rather than silently defaulted.

The shared live owner records event-funding and source-discontinuity causes.
Private per-cause revisions preserve those facts even when the marker itself
is retired from live delivery. A lagging connection adds `subscriber_lag`; a
terminal snapshot catch-up adds `terminal_catchup`. Missed confirmed geometry
adds `geometry_lag`, including when the byte head has not advanced. The Rust
and TypeScript inboxes add `client_view_pressure` only when their own view
cannot retain output, and union causes when merging markers. A marker does not
prove a permanently missing byte count or the child/PTY service state.

The daemon funds each observed Run's live delivery state and actual backlog
from the configured `live_event_bytes` allowance. It does not reserve a fixed
256-slot ring per Run or impose an event-count capacity. Container growth,
replacement overlap, actual slot capacity and shared payloads stay charged;
consumed backing is released, while payloads held by receivers remain funded.
Allocation pressure retires only that Run's live delivery envelopes and remains
separate from original output retention. An unfunded output becomes an exact
Gap; missed non-output facts use the existing authoritative snapshot and
discontinuity semantics. No new durable journal, public event sequence or
silent retry is introduced. Legitimate allowance changes are operating policy,
and the historical 256-event backlog is a regression example, not capacity.

`latest_output_bytes` is a reported head, not a received/delivered byte receipt
or a recovery cursor. The caller must reattach using its own last successfully
observed byte cursor. Replay then returns an exact retained continuation or
sets `truncated` when required history was evicted or the source could not
provide a continuous raw stream. Later output cannot erase an unresolved Gap.

TypeScript `AttachmentEvent` enriches Gap with `observation`; this is client
API metadata, not another wire field. It binds one generated attachment ID,
the exact Run, and `runtimeId`/`daemonInstanceId` from Hello on the same dispatch
connection. A manually constructed Attachment with no Hello reports null
Runtime identity. `origins` preserves daemon, client, or both. Observation and
API-delivery times are local wall-clock Unix milliseconds, not owner timestamps
or synchronized clocks. `receivedOutputHeadByte` follows actual decoded original
Output; `deliveredThroughByte` follows the contiguous available range handed out
by this API, including its initial replay. Received head is null before any
original Output is decoded; delivered head is null before a continuous original
prefix is handed out. A later disconnected suffix does not advance that prefix. Advertised header heads and synthetic
terminal seeds are not Output receipts. `requestedAfterByte` separately records
the caller baseline. `recoveryAfterByte` follows available replay and continuous
API delivery, or retains that caller baseline when empty. It never advances from
a header, synthetic seed, Gap, or output after an unresolved discontinuity;
a caller that commits processing later must retain its own earlier cursor.
Initial history truncation remains explicit in the attachment snapshot.

`missingOutputBytes` counts locally discarded decoded output only when the Gap
has no daemon origin and the count remains a safe integer. Otherwise it is null.
Mixed markers retain the local count separately, without assigning a fabricated
length to upstream loss. `localPressure` records actual payload/envelope refusal
and saturates explicitly. `queue` reports the sampled logical byte budgets,
retained bytes, and high water before marker admission; these are not V8 RSS.
The enriched queued marker consumes the existing envelope budget. If its facts
cannot fit, the view reports the existing typed observation-unavailable error
while the independent reader continues settling issued command results.

`ObservationDiscontinuity` is a separate, cursor-free fail-closed marker: one
or more non-output observations did not reach this attachment, and byte replay
cannot reconstruct their meaning. The daemon's private live-event stamp
distinguishes output-only broadcast lag from lag that crossed Native service or
tmux observations; it is delivery metadata, not a durable journal or a public
event sequence. The marker ends live observation delivery. It does not cancel
an admitted command or release its upgrade ownership: the connection retains
its pending command results through their real send and flush before closing.
Unadmitted commands are cancelled with explicit effect dispositions and their
funding is retained through refusal delivery, then released. An unexamined
recoverable Stop remains unknown because its key may already name an operation.
Further controls on that view explicitly require reattachment; they do not
claim that the Run or Backend died. An authoritative terminal event also waits
for pending command results. EOF or Detach retains its existing transport and
admitted-owner semantics. A new attachment establishes a new observation
boundary; it does not claim to recover prior non-output observations.
Local client view pressure is separate from malformed protocol and transport
failure. The Rust client drains its retained ordered observations, then exposes
a local discontinuity and `AttachmentObservationUnavailable`. It keeps the
reader and already sent command results alive, validates every later receipt
and lifecycle frame, and allows clean Detach. New controls fail locally with
`ObservationUnavailable` and `NotApplied`; reattachment establishes a fresh
observation boundary. A local pressure marker does not assert a daemon failure,
child exit, or recovery of the lost non-output observations. Output-only
pressure still reports an exact `Gap` rather than hiding bytes.

Rust `Client::with_attachment_event_limits` configures independent
`AttachmentEventLimits.payload_bytes` and `envelope_bytes` for each attachment.
Both default to one protocol-frame-sized operating window (1 MiB), allocated
lazily. Envelope accounting covers inbox state, retained event-slot capacity,
allocation slack and signal text. Its separate budget preserves the previously
accepted 1 MiB payload window; it does increase the maximum funded view backing
relative to the old 256-event envelope ceiling. Multiple attachments multiply
that possible cost. Allocator headers, initial snapshots, transport parsing,
application-owned returned events, and total process RSS need separate funding
or measurement; these limits do not claim a whole-process memory bound. The
historical 256-event count is a regression workload, not production capacity.

Imported tmux replay begins at the Control Mode import boundary. The initial
replay is therefore `truncated` even when no retained chunk has been evicted.
ctxmux does not call `capture-pane` to fill that prefix: a screen snapshot is
not raw ordered history. If tmux pauses delivery or the adapter detects another
source-side discontinuity, live attachments receive an output `Gap` and later
attachments remain output-truncated until their cursor is beyond that source
gap. `Paused` and `Continued` remain ordinary live observations when they are
delivered. Only attachment delivery that cannot preserve one of them—through
broadcast lag or a terminal subscribe/snapshot join—produces
`ObservationDiscontinuity`; no sticky Backend state or observation replay is
synthesized for a later attachment.

This byte log does not reconstruct the current screen of a full-screen TUI.
Interactive `ctxmux attach` reconstructs a client view from retained bytes and
paints one still frame; the protocol and non-interactive attach remain raw.

### Native terminal reply ownership

Start selects a `RunSpec.terminal_replies` profile before the first PTY byte.
The Rust and TypeScript clients check `native.terminal_replies` on the dispatch
connection. Version 1 covers the two string profiles below and reply observation.
The object profile and host color updates require version 5. This also applies
to profile selection in a materialized Level B spec. A failed capability check
sends no business request. Omitting the field keeps presentation ownership, including on
inherited generation-25 Runs. The profile is immutable. On the original
live PTY the parser answers seven-bit CSI requests at their exclusive byte
end in the ordered output stream. Both profiles answer `CSI 5 n` with
`CSI 0 n` and `CSI 6 n` with `CSI row ; col R` using one-based coordinates.

| Profile                | Primary DA (`CSI c`, `CSI 0 c`) | Secondary DA (`CSI > c`, `CSI > 0 c`) |
| ---------------------- | ------------------------------- | ------------------------------------- |
| `native_dsr_da`        | `CSI ? 1 ; 2 c`                 | Presentation                          |
| `xterm_sixel_identity` | `CSI ? 62 ; 4 ; 9 ; 22 c`       | `CSI > 0 ; 276 ; 0 c`                 |

These two profiles leave private cursor reports, string queries and clipboard
policy to the presentation. A host must qualify its presentation identity.
Each live `output` event on an opted-in Run can carry ordered absolute
`terminal_query_end_bytes`. At the physical presentation, cancel each
owned query by substituting CAN for the last byte. An empty array rules out only queries owned by the selected profile
within that live span. Missing classification leaves ownership unknown. Interactive
attach renders such bytes as an inert transcript, preserving keyboard input.
Raw output, piped attach and manually entered input stay byte-exact.
Historical replay never writes a reply.

`observe_terminal_replies { id, after_output_byte }` returns
`terminal_replies { observation }` with the original Run and process IDs,
coverage boundary `covers_after_output_byte`, `through_output_byte`,
`applied_input_bytes` and ordered query receipts. Replies share the original
input FIFO. Each receipt is pending, applied with the exact half-open input
range, known not applied, or unknown with any confirmed prefix. The Run's
control budget, result count and response frame bound retention. A coverage
gap never authorizes replay or a second reply owner.

Archiving a terminal Run keeps both coverage boundaries and retained outcomes
even when no input succeeded. Planned exec carries the last confirmed size and
revision of closed PTYs. The older v20 format provides only the revision for a
closed PTY, so a missing size stays unknown.

Planned exec preserves settled reply coverage and keyed input alongside the
live parser, including unfinished sequences and the confirmed geometry at
the exact output watermark. Missing proof, incompatible targets and funding
pressure refuse the transfer before extraction. Cold restart restores the
historical Run, with no live input or parser transfer.

#### Native color and query profile

Select `{"xterm_sixel_with_default_colors":{"foreground":[171,205,239],"background":[18,52,86]}}`
to extend `xterm_sixel_identity`. Each color is an RGB byte triple. The
original live Run answers even with zero readers. The following operations
use the original half-open output interval from ESC through completion.
Each query receipt adds `query_start_byte` to `query_end_byte`.

- `CSI ? 6 n` returns `CSI ? row ; col R` with one-based coordinates.
- The exact `DCS $ q m ST` returns `DCS 1 $ r 0 m ST` even when styled,
  matching the selected presentation. Other DECRQSS commands are outside
  the profile.
- OSC 10 takes foreground and optionally background. OSC 11 takes background.
  A slot accepts a hexadecimal color, an empty value to keep it, or `?` to
  query it. Replies use `OSC 10 ; rgb:rrrr/gggg/bbbb ST` or OSC 11. OSC 110
  and 111 clear the respective application override.

ST requires both ESC and backslash. OSC also accepts BEL. An incomplete,
cancelled or discontinuous string cannot authorize an action. An adopted
live parser can complete a contiguous original prefix across compatible exec.
A replay or restored display cannot supply this authority.

`set_terminal_default_colors { id, expected_output_byte, colors }` changes
the host palette only at that output head. A stale request returns
`output_cursor_mismatch`. The response `terminal_default_colors_set` carries
`through_byte` and `effective_colors`. Application overrides survive a host
change. A reset reveals the latest host value. Terminal snapshots expose
`terminal_default_colors` at the attachment cut.

Use Terminal or TerminalRead for interactive presentation. Apply the live
`terminal_reply_projection.cancel_bytes` offsets alongside the CSI offsets.
At each listed absolute byte replace BEL with CAN or insert CAN immediately
before ESC. Some emulators dispatch on ESC alone. This early cancellation
affects only the displayed copy. The source cursor always counts original
bytes. The CLI does this for interactive attach. Browser consumers can use
`TerminalReplyProjector` from `@ctxmux/sdk/terminal-reply-projector` once per
ordered stream. On a gap or missing classification, stop live rendering,
restore with effects disabled and reset the projector. Keep replay inert.
Raw streams omit string edits and can contain active escape sequences.

#### Exclusive live clipboard writes

`native.clipboard: 1` and the version 5 profile allow an embedding host to
use `start_with_clipboard { operation_key, spec, clipboard_key }`. The SDK
provides `clipboardKey()` and `startWithClipboard`. Keep this private UUID
in the host, outside the spec, renderer and logs. Creation retries must use
the same key. Ordinary Start and CLI Start grant no clipboard authority.

`open_clipboard { id, clipboard_key }` opens one connection for the original
Run. A wrong key returns `clipboard_unauthorized`. A concurrent claimant gets
`clipboard_busy`. The `clipboard_opened.through_byte` cut excludes earlier
and crossing commands. Only a complete live OSC 52 write beginning at or
after that cut may be offered. Reads (`?`) produce no action. Views must
disable local clipboard handlers for this profile, including during replay.
The daemon never accesses the OS clipboard.

The host receives `clipboard_action` with the original range, selection and
encoded field, validates the payload and applies its own user policy. Only
one action can await settlement. Send `clipboard_disposition` with that exact
range and `applied`, `not_applied` or `unknown`. Wait for `clipboard_settled`
before reading another. In the SDK use `openClipboard`, `next` and `settle`.
Disconnect after an offer leaves an unsettled effect unknown. Reopening
starts at a fresh cut and never redelivers old actions.

`observe_clipboard { id, clipboard_key, range }` returns the retained outcome
or null, plus `lost_through_byte` for coverage loss. Null never proves that
an effect is safe to repeat. Funding pressure can retire known receipts or
end capture with `control_backpressure`. Compatible exec preserves authority
and receipts, and the host reconnects. Cold restart grants no live channel.

#### When a presentation can suspend parsing

Decide separately for each original live Run. Check the same daemon, Run ID,
process ID, serving owner and immutable profile on the observed Run. Check the
actual queries and host actions required by the program. A runtime capability
describes available operations. It cannot upgrade an existing Run.

| Original Run                              | Coverage during suspension                                                                                                                            |
| ----------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------- |
| Presentation-owned or unknown profile     | Keep the presentation owner for any required interaction.                                                                                             |
| `native_dsr_da` or `xterm_sixel_identity` | Suspend only when the required interaction fits that exact CSI profile.                                                                               |
| `xterm_sixel_with_default_colors`         | Also covers private CPR, the exact SGR status request and the default-color operations above. Verify host palette updates at the original output cut. |
| Required OSC 52 writes                    | Additionally require the authorized live host channel, an eligible cut before the command and active policy handling independent of the view.         |

Other DECRQSS commands, mode reports (DECRQM), OSC 4 palette queries, OSC 12
cursor color and clipboard reads have no reply owner in these extensions.
A program that requires them or whose requirements are unknown has no general
suspension guarantee. An empty classifier array cannot establish that guarantee.
If identity, coverage, policy or the host channel becomes uncertain, withdraw
the guarantee. Observe outstanding outcomes on the original owner. Never
reissue a pending or unknown effect. A reconnect covers future complete
actions only. A replayed output page carries raw bytes, so disable automatic
answers and clipboard handlers before applying it. Keep input and confirmed
echo on the same original Run.

### Live terminal dimensions

`RunInfo.current_size` reports the dimensions the owning PTY last confirmed, and
is independent of `RunSpec.initial_size`. The spec records the size a Run was
_asked_ to start at and never changes; `current_size` is seeded from the owner's
read-back at creation and replaced by the read-back of each applied resize. A Run
started at 80x24 and resized to 200x87 therefore reports a `spec.initial_size` of
80x24 beside a
`current_size` of 200x87. Both `status` and the attachment snapshot carry it, so
a client that attaches after a resize learns the current geometry without
replaying any event.

Generation 17 renamed this field from `size` to `initial_size` and made it
required. The old name read as the Run's size and invited exactly the confusion
this section exists to correct: a consumer reaching for `spec.size` after a
resize gets launch geometry and reconstructs retained output at the wrong width.
Dropping the field's `default` is the other half — a peer that omits it is a peer
that never decided the geometry, and answering 80x24 on its behalf turns that
silence into a size no one chose. Both halves fail at the type level rather than
at runtime, so a consumer upgrading to 17 is told where to look.

It is the last size the owner confirmed, not a fresh reading taken per request,
so a Run that has exited keeps reporting the size its terminal last had rather
than reverting to `null`. That is a fact about the Run's history and stays true
after the PTY is gone, exactly as `applied_input_bytes` does.

Each applied resize also publishes one `resized { size }` event to existing
attachments, carrying the same read-back value the command's
`resize { applied_size }` receipt returns. The daemon stores the confirmed size
and publishes that event under one owner lock, so concurrent resizes are
ordered: two racing resizes can never be stored in one order and observed in
another. A resize that is rejected, or whose read-back the owner cannot
complete, publishes nothing and leaves the previously confirmed size standing:
there is no event, and no reported size, for dimensions no terminal
acknowledged. Like `input` and `signal`, an uncertain resize is not replayable.

The event stream is ordered but not lossless. An attachment that falls behind
can miss a confirmed `resized` in the daemon's live-event ring. Lag recovery
reports Gap with `subscriber_lag` and `geometry_lag`, even if no output bytes
advanced. This invalidates the continuation view without asserting raw-byte
loss. `RunInfo.current_size` remains authoritative; reconcile it through
`status` or reattachment. Lost non-reconstructable observations instead produce
`ObservationDiscontinuity`; those meanings remain separate.

`current_size` is `null` when no owner can confirm a size, which is a definite
answer rather than a missing one:

- an imported tmux pane is owned and resized by tmux. ctxmux observes it through
  public Control Mode and never resizes it (`resize` is refused with
  `unsupported_capability`), so a reported size would be an import-time
  observation dressed up as live truth. A tmux-backed Run never publishes
  `resized`.
- a historical Run recovered by a replacement daemon holds a stored spec but no
  live PTY to ask, exactly as with `applied_input_bytes`.
- a native Run whose PTY could not be read at creation. The read-back is not
  fatal to starting the Run, so the Run is live and resizable while its size is
  still unconfirmed; the first applied resize replaces the `null` with a
  confirmed pair.

This is one dimension pair, not terminal contents, and it does not weaken the
preceding paragraph. `current_size` does not record when a resize happened, does
not retain the sizes a Run passed through, and does not let a caller reconstruct
how a TUI was laid out at any earlier point in the Run. Reconstructing a past
screen would require the contents at that moment as well as its geometry, and
ctxmux retains no such thing. A client that needs historical geometry must
observe `resized` on a live attachment and retain it itself.

### Terminal reader positions

`native.terminal_read_position: 1` advertises the `terminal_read` attachment
view. Send it with `after_byte: 0`. A null position captures the live owner's
current read position, and an explicit position supplies the seed ID, confirmed
output byte offset, and resize revision. The response includes the seed and
original ordered tail needed to reconstruct the position. A missing seed or
unavailable tail returns `terminal_read_unavailable`; raw attachment remains
available. The live owner's reader tokens are ephemeral. The persisted
checkpoint preserves terminal replay geometry across planned exec.

An explicit position on the long-lived `terminal_read` attachment keeps the
original seed and ordered tail needed to reconstruct that reader position.
This preserves the existing continuation contract for consumers that rebuild a
terminal. A replay marked `truncated` does not authorize the reader to
manufacture a later position.

The Rust `Client::read_terminal` and TypeScript `CtxmuxClient.readTerminal`
helpers perform one bounded poll and close the view after the snapshot has
arrived. They return a next position only for a continuous replay and trim the
returned snapshot to bytes after the verified checkpoint read position. This
is a consumer-delivery optimization and does not claim that the daemon sent
fewer seed or replay bytes over the wire. The long-lived
`attach_terminal_read` and `attachTerminalRead` APIs remain available when a
consumer explicitly needs future live events. Neither reader API owns terminal
replies, and historical replay never writes one.

### One-shot output pages

Require `output.page` version 1 on the dispatch connection. Both operations
return a single `output_page { page }` response. The server never subscribes
to live events, publishes an attachment, sends a seed or performs terminal
actions for these reads. A missing capability is an explicit failure.
The SDK accepts an optional trailing `{ signal }` for either request.

- Rust `read_output_range` and SDK `readOutputRange(id, afterByte, throughByte)`
  send `read_output_range { id, after_byte, through_byte }`. Both offsets count
  original PTY bytes. A reversed interval is invalid. A successful page covers
  a contiguous prefix of the half-open interval. Keep the exclusive upper
  bound fixed when continuing at `chunk.end_byte`, even if the sampled head
  has advanced. The server reads at most one 64 KiB replay work unit and can
  end a page at the durable-to-memory boundary. Raw pages have `terminal: null`.
- Rust `read_terminal_delta` and SDK `readTerminalDelta(id, position)` send
  `read_terminal_delta { id, position }` for a screen the caller still holds.
  The original owner verifies the seed, byte and geometry fences together.
  `through_byte` is the head at this cut. Interleave the bytes with
  `terminal.resizes` in revision order at their absolute byte fences, including
  all resizes at either endpoint. Save `terminal.next_position` only after the
  entire page has been applied. Yield between pages. Each later request
  samples a new head and can include newer output and resizes, even a new
  revision at the preceding head. Never trim a later page to an earlier
  `through_byte` or drain in a loop until a moving writer stops. A fixed
  terminal target would need both a byte and a resize revision. This API
  promises one page per call. Expired or inconsistent positions return
  `terminal_read_unavailable`.

Every page echoes `id`, `after_byte` and `through_byte`. It carries the
serving window's `first_available_byte` and the Run's `latest_output_bytes`.
The former can be the hot floor even when an older durable interval remains
readable. For a missing prefix, source discontinuity or future upper bound,
raw reads return `truncated: true` and no chunk. Preserve the original interval
for a retry. A continuous empty interval also has `chunk: null`, with
`truncated: false`. Check geometry even on an empty hot page.

Align the saved reader position with the screen and any selection anchors.
For example, with seed 10, applied position 15 and head 20, a hot page starts
at 15. If the screen was discarded, use `attachTerminalRead` with the saved
position to restore the seed and bytes 10 through 15 before catching up to 20. Keep replay effects disabled throughout. Revalidate selection coordinates
against the restored screen and geometry. The daemon has no selection state.

## Lifetime and persistent mode

An embedding parent that starts `ctxmuxd` may add `--readiness-fd <fd>`. The
descriptor must be an inherited non-standard descriptor distinct from the
private qualification descriptor. ctxmux duplicates it with close-on-exec and,
only after the Unix listener is bound, mode `0600` is applied, and the socket
guard is armed, writes exactly one NDJSON record:

```json
{ "schema": "ctxmux.daemon-ready.v1", "daemon_instance": "<uuid>" }
```

The parent accepts bootstrap only when that instance equals the
`runtime.daemonInstanceId` in the public Hello from the selected socket. EOF,
invalid JSON, a different instance, a closed descriptor, or a receipt write failure leaves that parent's bootstrap unconfirmed. Failure to
write to the readiness observer does not retire the healthy Runtime: the daemon
retains its serving socket and original work and records a bounded diagnostic,
without pretending the receipt was delivered. The inherited channel proves
which spawned child published readiness. A socket response, PID, delay, filesystem receipt, binary
path, or matching protocol version does not. This is activation provenance,
not Run state, discovery, persistence, cross-user authentication, or a new wire
generation. Without the flag daemon startup is unchanged.

A caller's activation deadline bounds its observation, not the lifetime of the
spawned owner. The SDK retains a still-live child and its original readiness
observer when selection is unconfirmed, including malformed or mismatched
receipts. Its typed error exposes the original pending activation: another
bounded wait continues that observation without spawning a replacement, and
only an explicit shutdown terminates that child. A pending handle grants no
Run or Runtime capability. A terminal observer error remains an error; ordinary
public discovery is a separate operation and cannot substitute for provenance.
The observer and detached child do not keep the embedding process alive.
The SDK's pending and selected handles share that original activation owner,
including explicit shutdown and exact child-exit facts. Cancelling a caller's
wait releases only its reader, never the child or inherited receipt observer.
Its public observation snapshot separates receipt publication, selection,
diagnostics and process exit; receipt events can wake a new complete selection
but cannot replace matching Hello. A failed selection remains observable until
that same owner is successfully selected, without becoming a permanent gate.

Without `--state-dir`, Runs outlive CLI and SDK connections but not the daemon
process, and `SIGHUP` is a logged no-op. With `--state-dir
<dedicated-directory>`, one owner-only SQLite store recovers historical Run
identity, exact `RunSpec`, lineage, terminal state, and the committed bounded
replay window across cold daemon restart. A daemon restart on the same OS boot
also restores Native output published past that window. On intentional
`SIGHUP`, the daemon
instead performs an exec-in-place upgrade: its PID, state lock, live child and
PTY masters, Runtime ID, daemon instance, input cursors and
settled ledgers survive; the current listener is inherited, and publication
loss is repaired under the contract below. Attachments reconnect from their own
output cursors.

An explicit `SIGINT` cold shutdown drains admitted mutations and stops the
published Native Runs through their POSIX session owners before exiting. The
original terminal output and exit facts remain readable after cold start.
Before signalling live children, the daemon checks writer pressure and waits
for previously accepted appends to settle within the request drain budget.
Even when all Raw output is committed, the shared writer must still confirm
each terminal transaction. If Stop or durable settlement is unconfirmed, the
daemon keeps serving so the caller can inspect the original Runs. After
settlement, a fresh `SIGINT` requests shutdown again. This guarantee applies to
the Run's owned POSIX session. Unexpected daemon death and a recovered
`daemon_restart` interruption leave old process-group exit unconfirmed.
The serving daemon retains its executable route at startup, before a later
replacement can make Linux report its running image as deleted. A verified
absolute, relative or PATH symlink launch route selects the replacement at
upgrade time; startup resolution failure refuses the upgrade before extraction
and leaves the original Runs serving. Linux pins the native executable descriptor
through probe and exec, closing it in the incoming image; atomic replacement or
unlink of its install route during drain cannot redirect that attempt. A validated
handoff retains the outgoing owner's selected install route for the next upgrade.
This uses the kernel descriptor path in procfs, which must be available. It does
not freeze external in-place writes to the same file, changes to an ELF loader, or
host failures; those are outside this qualification. Other platforms continue
using path preflight and do not gain this concurrent-install guarantee.
Replacement routing and schema preflight
are prerequisites, not proof of cross-generation compatibility.

The incoming image reconstructs its build ID, `platform`, `arch`, and advertised
capability record from the new image and active persistence mode; they are not
handoff authority or attestation.

Before extraction, the daemon's upgrade request gate is reversible.
Before that gate closes, the original persistence owner lends one read-only
snapshot to the upgrade's history validator. The listener, live controls and
original durable writer keep serving. Required WAL funding or destructive replay
maintenance cancels this weak reader and waits for its connection to close;
only that upgrade is refused, without relaxing storage bounds. If the original
socket publication is lost or cannot be verified, the upgrade yields to the
same [publication owner](architecture.md#socket-publication-and-identity):
only the upgrade and its audit are cancelled, and publication repair waits for
the worker's actual ownership outcome. A historical
integrity failure or external store change refuses this upgrade with the original live owners intact,
as specified by the [planned exec contract](architecture.md#planned-exec-in-place-upgrade).
Incoming recovery still validates the complete store after transfer. Requests
already admitted retain their permit through owner completion and response
write, while later attachment commands receive an explicit retryable
`backend_unavailable` result with `not_applied`. Drain timeout, handoff-file
setup failure, or all-owner preflight failure restores normal admission. The
outgoing Native owner parks the original readers and child handles through the
durable barrier. An upgrade wait that is cancelled or refused restores those
entries and retains accepted output with its original writer. A SIGINT that
wins the final gate requests cold shutdown through the restored owners.
Unconfirmed restoration or a failure after transfer commits is fail-stop.
The schema-v24 handoff manifest carries the complete established
resource policy, live owners, last acknowledged resize revisions and retained
terminal Input receipts. A missing or invalid terminal seed leaves the
acknowledged revision intact for reattachment and subsequent resizes. The
manifest and every carried descriptor are validated, and manifest/control funding is
preflighted before extraction. Retained Input and Stop state including diagnostics
must each fit its original pool. Neither can borrow from the other at transfer.
An encoded-file budget refusal preserves original Runs and exact applied/unknown
receipts in the serving image. Known persistence failure rejects upgrade before
target probing or parking. Cancellation and exec serialize through one final
gate. Upgrade is requested by signal on this protocol generation.

The manifest requires the current listener descriptor paired with the original
bound pathname device/inode. The outgoing image validates that pair before
extraction; the incoming image never substitutes an independently replaced
path's identity. If the name or parent disappears across the final exec window,
it retains the adopted original Runs and repairs publication before readiness.
An unknown/foreign publication delays readiness without authorizing deletion or
a second Run owner. These publication conditions are distinct from corrupt
handoff/descriptor ownership, which remains fail-stop. Attachments reconnect
across exec; ordinary listener republish does not break their accepted streams.

### Directional handoff qualification

Generation 32 keeps the generation-25 schema-12 store. Its CLI and SDK require
an exact generation match on Hello. On a planned exec the original children
remain live, and old clients must reconnect with a matching SDK.

`ctxmuxd --version` prints two lines. The first advertises the product, protocol
and a readable legacy token for the original generation-25 preflight. The
second is the authoritative `ctxmux.handoff-contract.v1` JSON object. Each
`accepts` entry binds a source `protocol` to its emitted `handoff` format.
`stateSchema` applies to every entry. `writes` declares the outgoing format.

| Source protocol | Persistent schema | Emitted manifest          | Generation 32 accepts |
| --------------- | ----------------- | ------------------------- | --------------------- |
| 25              | 12                | ctxmux.daemon-handoff.v20 | Yes                   |
| 30              | 7                 | ctxmux.daemon-handoff.v20 | No                    |
| 31              | 12                | ctxmux.daemon-handoff.v22 | No                    |
| 32              | 12                | ctxmux.daemon-handoff.v23 | No                    |
| 32              | 12                | ctxmux.daemon-handoff.v24 | Yes                   |

Generation 32 v24 adds live source ranges, color state and clipboard receipts.
The previous v23 writer cannot transfer these facts. Keep v23 Runs on their
original owner. The same Hello generation does not qualify hot replacement.

Generation 31 images reused v22 for incompatible physical cursor rules.
Do not hot-swap them with generation 32 in either direction. A target probe
must exit successfully and close both output streams within two seconds.
Each stream is bounded by one protocol frame. Truncated declarations fail
before any live owner is extracted.

For a generation-25 source, installers must establish the actual source
image, storage generation and target declaration **before** requesting exec.
The legacy token alone cannot identify the store. Generation 32 requires a
matching target declaration before extracting any Run owner. An absent,
inconsistent or mismatched declaration refuses only that upgrade. This rules
out a reverse exec to a generation-25 daemon. Cold rollback also requires
independent evidence that the older implementation preserves every retained
fact. Applying any upgrade requires live qualification of both exact images.
Memory-only `SIGHUP` performs no upgrade.

A valid store at its configured main-database page ceiling follows the
[persistence owner contract](architecture.md#persistent-state-and-database-capacity)
for bounded replay-prefix reclamation, safe Start refusal, accepted debt and
cold reconciliation. Retention is observable through the existing exact replay
floor/head and truncation/Gap facts; it does not change the wire generation or
invent missing bytes. A policy-capacity refusal before Start readiness has no
physical child effect. Reads and healthy process controls retain their existing
scope even when a durable barrier cannot confirm pending work.

Replay payloads are append-only files under the state directory. SQLite owns
the active generation, retained Run membership and each Run's replay floor.
One coordinate group binds the original byte ranges of a confirmed Raw sync
to its file. Their logical order determines the head. A fully retired window
recovers with its head equal to the saved floor. Each group can be decoded,
rewritten, or removed independently. The writer syncs Raw before SQLite commits
the group, floor changes and any terminal transition.

The daemon verifies referenced file ranges at cold startup. Only committed
coordinates contribute replay bytes or advance the Raw write cursor. A proven
duplicate left by a retried copy contributes neither bytes nor a logical Gap.
The daemon truncates only unreferenced tails and removes only unreferenced
files. When compaction is
funded, a synced fresh file becomes active and the actor relocates eligible
groups in bounded transactions. Moving Raw preserves the original logical
order. The active file may receive fresh output while older groups are moved.
An uncertain maintenance
COMMIT fences later writes even when its underlying error resembles storage
pressure. The original store retains its exact old/new witness and the
transaction-specific settlement. A bounded owner check may finish only the
original still-active transaction's rollback before comparing committed state.
Proven old state returns only to the original pending storage work; proven new
state settles only that committed subtransaction. Hybrid, foreign or unreadable
state retains the fence and possibly indexed payload. Unchanged witness values
alone cannot prove a COMMIT. No Start, Input or Remove command is resent by
this reconciliation. Compaction precedes
append/finalize COMMIT and remains transparent to
protocol cursors. Its file budget includes the required source/destination
scratch overlap; the main-database ceiling is unchanged.

An apply or page-proof failure before a maintenance or startup `COMMIT` is
different from a lost `COMMIT` outcome. The exclusive connection's inactive
transaction proves SQLite already rolled it back; the original typed error is
preserved. A transaction that remains active must be explicitly rolled back and
confirmed inactive. A failed or unconfirmed rollback still fences writes. This
does not weaken the witness required to classify an attempted `COMMIT`.

An output append or terminal finalize receiving proven pre-COMMIT external
`DiskFull` gets a bounded exact retry; continued physical shortage becomes
original ordered debt. Filesystem observations do not reserve space or dismiss
a real write failure. Unavailable funding remains explicitly unknown. The
existing bounded queue preserves accepted debt without monopolizing the shared
actor; reads and healthy process controls keep serving and Barrier cannot
acknowledge uncommitted bytes. An actual filesystem funding change can retry the
same debt, including when the database is at its page ceiling. WAL checkpoint
busy retains its bounded-local-retry semantics. Non-transient I/O, replay
conflicts, integrity and uncertain COMMIT still latch persistence and refuse
later mutations.

A typed SQLite `BUSY` refusal at the page-admitted transaction's `BEGIN
IMMEDIATE`, with the original connection confirmed inactive, is temporary
writer contention. The original actor retains accepted append/finalize work
and its queue funding, exposes the original SQLite codes as current storage
failure, and rechecks through its existing bounded owner backoff. It does not
set the fatal first-failure latch. Releasing the foreign writer requires no
new Input to resume those bytes. This classification does not cover an active
transaction or a failed `COMMIT`; their original rollback and exact-outcome
rules still apply. An indefinitely held writer keeps affected durable work
pending while live controls and observations remain available.

Public native `Backpressured` and `ServiceChanged` expose durable capacity debt,
merged with existing PTY/memory pressure even for quiet live Runs with their own accepted debt. A small funding
change alone does not publish `Serving`; original debt must actually settle.
Waiting for the shared output journal lock postpones the PTY read. The public
service retains its previous pressure observation during the wait and still
reports outstanding durable debt.
Start without funds refuses before physical launch, with the capacity reason.
Confirmed history retirement is visible through existing floors/truncation/Gap;
nonfatal pressure is not inserted into the original fatal first-failure latch.

### Bounded storage observations

A Runtime advertising `services.storage_observation: 1` accepts
`{"type":"observe_storage","id":"<RunId>"}` and returns a
`storage_observation` response with `RunStorageObservation`. Rust
`Client::observe_storage`, SDK `CtxmuxClient.observeStorage(runId)` and CLI
`ctxmux storage <RunId>` validate the optional capability against the same
connection's Hello before dispatch, return that owner identity, and reject a
response naming another Run. Generation 23 adds structured failure facts;
a missing capability is explicit unsupported, not a failure of the original Run.

SDK `observeStorage(runId, { signal })` accepts local cancellation across Hello
and the response wait. Cancellation closes only that observation's disposable
connection; existing Attachments, Input and the original Run remain owned. It
does not determine storage health or change the public wire generation.

The memory floor and latest byte are one bounded output-facts snapshot. The
optional persistence object independently samples the actor's first unresolved
failure, actor completion, advisory queued/owned append command credits, including retained retry debt,
accepted-output watermark and **last confirmed committed** watermark. An unknown
COMMIT can leave disk ahead of the confirmed watermark: differences do not prove
lost or uncommitted bytes. Null persistence denotes a Run with no persistence
owner. Null first failure alone promises neither health nor complete durability.
`actor_stopped: true` means that durable owner has ended; it does not mean the
Native child died or revoke its confirmed input and control capabilities.
Uncommitted raw output remains protected by the last committed watermark, even
when its former actor had already accepted it. No new actor or empty state is
silently substituted.
Required nullable `storage_failure` reports the current unsettled storage fact;
`first_failure` provides its human-readable description. Successful settlement
clears the original fault; a free-space sample alone cannot clear it. The same object may appear
as optional `ProtocolError.storage_failure` on the original failed request:

```ts
type StorageFailure = {
  stage:
    | "open"
    | "read"
    | "start"
    | "append"
    | "finalize"
    | "maintenance"
    | "checkpoint"
    | null;
  sqlite_primary_code: number | null;
  sqlite_extended_code: number | null;
  system_errno: number | null;
  transaction_outcome:
    "not_started" | "not_committed" | "committed" | "unknown";
};
```

Every object field is required. Numeric facts are positive signed-32-bit
integers from the serving owner, or null when unavailable. The stage and outcome
are observed facts, never parsed from display text. SQLite `CANTOPEN` alone does
not prove disk full; errno, when captured, describes the actual underlying
failure. Missing or null facts do not promise health, absence of effects, or
permission to resend an operation. Observing a failure never repairs it.
The effective per-Run and shared raw budgets, database/WAL policy and VT limits
come from the current owner's policy, including handoff-preserved values.
Database policy is the serving connection's effective SQLite page ceiling, not
sampled occupancy. Default disk quotas are omitted or `null`; explicit positive
quotas remain supported by daemon/SDK activation and private schema-v24 handoff.
Default replay numbers are the most recently sampled filesystem-funded allowance,
not reserved bytes or a configured permanent ceiling. Unfunded or unknown
filesystem observation can yield zero new-write allowance without asserting zero
actual free space or invalidating saved history. Memory-only Runs report zero
for disk allowances because no disk owner exists. Public wire generation 23 does
not expose nullable configured quotas or filesystem available/required fields;
bounded daemon diagnostics record those details, while the diagnostics RPC
reports sink counters rather than messages. This observation does not
report SQLite page/free-page counts, table/index usage or filesystem free space;
those unavailable facts cannot be inferred
from the budget or a null first failure.

This observation does not query replay, wait for the persistence actor, export
VT, mutate a Run, or clear a failure. A persistence failure does not invalidate
healthy live VT that still consumes continuous PTY bytes. Actual source gaps
still invalidate that VT; an already discarded model is not reconstructed from
a truncated suffix. Fatal mutation and uncertain-COMMIT exec gates remain.

Persistent startup requires a real same-owner `0700` directory, regular
same-owner `0600` database/WAL/SHM/lock/replay files, and a process-lifetime
exclusive state lock. Exact schema version, SQLite integrity, typed JSON, a
required native `RunSpec` satisfying the live-start semantic rules, lifecycle,
lineage, cursor, contiguous chunk and byte-accounting invariants are
validated against the schema-12 format envelope before the socket is published.
The store uses 512-byte SQLite pages. The Runtime UUID and active Raw generation
are stored in `runtime_meta`.
The daemon syncs original output in a Raw file before committing its packed
coordinates and owner bindings. A cold open validates those facts before
reconstructing the readable window for each Run.
Bounded, restartable startup transactions reconcile prior running rows, preserve
valid retained history under the configured policy, remove
orphan replay generations, truncate uncommitted tails, and finish
serving-epoch publication before the socket becomes visible. Replay payloads
come from the validated generation file, never an inline SQLite fallback; the
writer syncs both payload bytes and generation directory entries before
publishing a new generation name. A missing, shortened, overlapping, or
otherwise unprovable referenced segment is a typed startup failure. Unknown
versions, corrupt state, or an individually unprovable normalization unit fail
startup; there is no migration, reset, salvage, or partial exposure.

A prior-epoch running record not accompanied by the validated live handoff set
becomes `interrupted { reason: daemon_restart }` with `pid: null`. A cold
replacement never recovers live PTY ownership or child control and never opens
or signals an old HUP-ignoring process from persisted metadata. The planned
exec path is different: the same parent process carries actual master
descriptors and wait authority; it does not adopt a PID guessed from SQLite.

## Authoritative schema

Rust wire types and error categories live in `crates/ctxmux-protocol`. The Rust
connector lives in `crates/ctxmux-client`.

TypeScript wire declarations under `packages/sdk/src/generated` are generated
from those Rust types with `ts-rs`; they are not maintained as a second schema.
`scripts/generate-protocol-types.sh` refreshes them, and
`scripts/check-protocol-types.sh` generates into a temporary directory and
fails on any checked-in drift. The TypeScript client implements the same hello,
request, attachment, event, and error frames as the Rust client. It also
validates each complete nested wire frame at runtime, rejects duplicate
JSON members and malformed UTF-8, and rejects `u64` cursor values outside
JavaScript's safe-integer range rather than exposing rounded state.

## Resource policy and initial replay window updates

[Decision 019](architecture/choices/019-resource-policy-and-honest-qualification.md)
owns daemon `--resource-limits`, `CTXMUX_RESOURCE_LIMITS` and SDK activation
`resourceLimits`. Counts are optional operator policy, not format ceilings.
Valid over-policy state is preserved and reported as resource pressure.
`RunInfo.first_available_byte` describes the hot view; Attach metadata reports
the earliest available range for that replay, including durable readback.
`RunSummary.retained_output_bytes` measures hot payload, not disk history or
lifetime output.

Generation 18 extends initial paged replay with
`replay_window { first_available_byte, latest_output_bytes }`. Concurrent
retention can advance the floor while a client receives pages. The update must
advance beyond the current assembly cursor, remain at or before the original
advertised head and carry that exact head. Clients discard the partial replay,
set its new floor and truncation flag, and assemble the remaining contiguous
suffix. A window emptied through the head completes initial replay immediately.
Live `Gap.latest_output_bytes` retains its existing meaning and is never used
as an initial replay floor. Both Rust and TypeScript clients implement this
generation; older clients fail the Hello version fence.

## Native service facts and uncertain input

Generation 20 joins durable replay pagination with Basic VT continuation and
real Native owner observations. Every `RunInfo` has required nullable
`native_service`: imported tmux Runs report null; Native and historical Runs
report a revisioned owner/output/input/terminal-fault snapshot. `running` remains
child lifecycle. It is not evidence that input, output or the derived view can
serve an operation. Existing attachments receive `service_changed` with strictly
increasing revisions beyond their initial snapshot; revisions need not be
contiguous. These events contain current-state snapshots, rather than a history
of every PTY write quantum. The Rust client may replace an unconsumed adjacent
snapshot when only the same pending input's confirmed prefix advances. Owner,
output, input phase, blocking, geometry, fault and command-settlement changes
remain ordered observations. Replacement never crosses output, Gap, geometry,
Backend or lifecycle events, and does not alter a command receipt or replay
cursor. This keeps a paused view from exhausting its envelope window on
redundant input progress without increasing its budgets or hiding a service
transition.

The snapshot names starting/serving/draining/stopped ownership, pending/serving/
backpressured/closed/unavailable output, and open/closed/unavailable input.
Input observations retain whole-command completed bytes, the active command's
confirmed prefix, unsettled command/payload counts, actual write blocking and
confirmed geometry. Owner loss immediately invalidates service availability;
it cannot invent child exit, PID replacement or a successful input result.
Historical recovery reports no live input or PTY size. A local terminal failure
reports its process/resize/export/recovery stage and original byte fence while
raw transport and unrelated Runs retain their own service facts.

Generation 21 retains the existing string service reasons and adds
`{"owner_io_failed":{"stage":"poll"|"wake_drain","os_error":integer|null}}`.
The sole Native owner latches the actual failure into its completion and the
same owner/output/input service facts. `os_error` is required: a positive Rust
i32 OS errno from the serving host, or null for wake EOF or an error without an
OS code. It describes the observed syscall, not an inferred earlier wake-write
cause. Normal stopping and unwind remain distinct. Interrupted polling and
interrupted/would-block wake reads remain nonfatal. No process exit, retry or
recovery success follows from an I/O service failure. Unknown stages, missing or
extra fields and invalid errno values are rejected by both public SDKs.

Every `ControlFailure` includes required nullable `confirmed_input_bytes`.
A non-null value is a known applied prefix of that original input request,
including zero; it never turns an uncertain result into success or permission
to replay the suffix. `not_applied` cannot report a positive prefix. An unknown
recoverable-ledger lookup may carry `control_backpressure`; error code alone
never determines effect disposition. Same-key recovery still compares the exact
original request and daemon instance.

Public control admission waits for actual owner unlock without blocking Tokio
workers. Disconnect cancels an unadmitted input/resize/signal; an operation
already admitted remains owned by the daemon. On one attachment, frame order
orders admission; receipts may complete independently. Recoverable Stop binds
its funded key before its daemon-owned admission and settlement, outside the
Registry lock. Temporary lock contention is not a successful operation or a
population ceiling.

## Basic VT restore geometry

A Terminal attachment streams synthetic checkpoint bytes separately from raw
output. The required header binds Run, original byte fence, revision, total seed
length, actual `size`, initial `restore_size`, prefix split
`resize_after_restore_bytes`, and nullable `restore_scrollback_rows`.
The prefix may require a temporary emulator-history policy to express a real
retained incoming-wrap relation after its predecessor was evicted. This policy
is restore metadata, not a permanent reduction in user history capacity.

A compatible fresh virtual emulator applies initial restore geometry and the
optional temporary policy, writes the prefix through its completion callback,
restores its original history policy, resizes to the actual source geometry,
then writes the final suffix. Only then may it consume original live bytes and
ordered resize fences. Synthetic bytes never advance raw byte cursors.
Basic VT checkpoints preserve independent bold and faint (SGR 1 and 2)
intensity in cells, retained history, saved screens and the current drawing pen.
SGR 22 resets both intensities. Attribute diffs restore either surviving
intensity after a shared reset; wide-cell geometry remains separate from text
attribute equality. This does not increase the per-cell allocation size.
Checkpoint frames must fit the actual JSON envelope, largest legal offset and
padded base64 string: each complete group of three payload bytes needs four
encoded bytes. The largest whole padded group that fits the remaining envelope
sets one frame's payload; it does not impose a total checkpoint capacity.

When the daemon can export the exact screen at the current output head, a
Terminal attachment has no initial raw tail, regardless of the length of the
retained history. If an unfinished control or recovery requires an earlier
safe checkpoint, the attachment streams the exact raw tail from that fence.
Transport adapters must preserve the original cursor and apply their value
budget to each forwarded segment. The limit for one value is independent of
the total length of that tail. Keep one byte representation per receiving
surface and render in order before joining live output on the same attachment.
Raw readers can independently start at an earlier retained byte to recover
history. Reading history neither changes the screen checkpoint nor grants
control authority.

Client receive policy is separate from checkpoint validity. Rust
`TerminalSeedLimits.restore_bytes` and SDK `terminalSeedLimits.restoreBytes`
select a per-seed decoded assembly allowance; the default preserves the former
32 MiB receive window. A valid larger seed is local resource pressure under that
policy, not a daemon protocol violation. Callers may configure another allowance
without changing the wire format. Wrong Run, byte fences, geometry, revisions,
chunk offsets and exact total length remain structural errors. Host length or
allocation failures are separate local resource errors. There is no extra
1,024-entry resize syntax ceiling; the actual header frame remains bounded.

The allowance limits one assembly's advertised decoded payload. Returned
snapshots are caller-owned, and concurrent requests, copies, allocator overhead,
V8 heap and total process RSS are not aggregate-funded by this option. No
Terminal request silently downgrades to Raw on refusal. The daemon's own export,
retention and recovery policy still requires independent resource qualification.

When stdout is a physical terminal, the CLI paints the supplied Basic VT state.
If an exact seed cannot be applied directly, it reconstitutes that state with
the same seed and ordered resize/byte decoder as Native checkpoint recovery,
then projects it at the physical grid. This preserves supported retained rows
and screen rendition. The physical view reports geometry it cannot express,
such as the missing predecessor of the oldest retained wrapped row. An
unavailable or unverified prior state is shown as a text transcript.

The initial raw replay does not run through the physical terminal's live
control path. The CLI holds the supported unfinished lexical prefix until
original live output completes it. It does not repeat a completed control or
an already applied control character. Diagnostics, detach and terminal exit
cannot complete a historical prefix. Carry reuses a bounded parser allowance;
unavailable carry is reported without revoking live keyboard input. The
CLI follows live output on the same attachment and uses the ordinary Native
input/resize path only when stdin and stdout are both terminals. Piped output
continues to use the byte-exact Raw view. No wire fields or terminal reply
authority change. Full xterm extension fidelity remains outside Basic VT.
Private owner and consumer receipts qualify particular sequences; the complete
joined recovery/resource/AgentMux acceptance remains open.

## Diagnostic sink observations

`diagnostics {}` returns a typed process-owned `DiagnosticsSnapshot`, also
available through the Rust client, SDK and CLI. It reports configured byte
budgets, actual funded/queued/formatting/active work, admissions, written and
refused records, discarded encoded bytes, incomplete records, scoped panics,
writer state, initialization/write failures, optional errno and counter
saturation. Concurrent counters are observations, not an atomic accounting
transaction or Run-health proof.

One diagnostic writer owns a close-on-exec duplicate of stderr above standard
stdio descriptors. Producers format only funded work and never wait for the
sink. The writer retains a partially written record's suffix and funding;
WouldBlock waits on that writer's readiness path without changing inherited
file flags. A hard sink failure is observable and does not retire the PTY
owner. Shutdown never joins a blocked diagnostic writer. Caught owner unwinds
use a scoped hook so reporting the failure cannot itself block on full stderr;
unrelated panic-hook behavior remains unchanged.

## Pre-stable format fence

This candidate uses SQLite schema 12 and handoff schema 23. A deployment needs
one exact source/binary/SDK contract and its declared recovery evidence.

An existing store's format is validated before querying current-format columns
or opening a current replay generation. An earlier schema reports
`UnsupportedSchema`. The daemon preserves the original database and WAL bytes
and refuses to publish the socket. Moving an existing store to this format
requires an explicit decision and a separately proven migration.

## Read-only foreground observation

The macOS Runtime advertises `native.foreground_observation: 1`. Other
platforms omit the capability. The request selects only the existing `runId`. The response includes that exact Run reference and an `outcome` discriminant. `observed` carries the observation start/end interval, original root PID/incarnation and POSIX SID, foreground PGID, and the complete related processes with PID/incarnation/exec generation/SID/PGID/actual executable-entity evidence. Unknown reports a bounded cause; unsupported reports missing capability or unsupported backend/evidence. Partial data cannot be used as observed identity. Opaque physical generations are strings.

The public client binds this result to Hello RuntimeIdentity from the same dispatch connection. Lack of observation support is local to this call; clients do not add it to their global required-capability gate. No argv, title, output, environment scan or Provider semantics is part of this protocol. Darwin is the first actual owner implementation; other backends are explicitly unsupported until independently qualified. Concurrent changes and resource pressure return unknown, without repeated retries or lifecycle actions.
