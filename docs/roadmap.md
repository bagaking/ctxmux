# Implementation Roadmap

- Status: reviewed
- Review basis: completed user and Agent design discussion
- Scope: ctxmux runtime foundation and reference embedding surfaces

This roadmap is ordered by end-to-end proof. A later milestone must not force a
partial earlier milestone to pretend it provides capabilities it does not.

## Delivery boundaries

M0 through M3 form the runtime foundation and close as one delivery boundary.
Persistence and recovery, the tmux adapter, and composition/release each use a
separate Feature after the foundation because they have different owners,
failure models, and rollback boundaries. The release Feature depends on the
local Runtime and Recoverable Stop capability owners and consumes their exact
ctxmux evidence; it does not absorb their implementation work or require a
downstream product repository.

Research and the wrong-case corpus are closed baseline work. New cases are
added only when a real implementation decision or observed failure creates a
new invariant; future cases are not expanded speculatively.

## Program ownership and convergence

The reliability program grew beyond one finite Feature boundary. Correctness,
release qualification, and peer performance are
independently closable; one result must not keep an unrelated owner open.

| Owner                                   | Finite closure                                                                                                                                                                                    | Reviewed task topology                                                                                                                         |
| --------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------- |
| Run-Kernel correctness (`f-22bczhydf`)  | Bound memory-only and persistent retained state, dispose of unclassified native waiter failure without inventing exit truth, close Kernel P0/P1 findings, and prove the retained-state plateau.   | memory-only Registry GC; bounded waiter-failure disposition; persistent exact replacement; bounded Kernel review; retained-state qualification |
| tmux adapter (`f-224czneed`)            | Prove the declared public Control Mode adapter and preserve non-output observation truth across attachment lag.                                                                                   | tmux capability tasks only; no release or Kernel GC work                                                                                       |
| Composition and release (`f-225cz7943`) | Consume exact ctxmux Phase 1 and Recoverable Stop evidence, then prove public composition, activation, installation, packaging, supported platforms, independent review, and local release gates. | composition example; package/release preparation; ctxmux-owned activation consumption; clean-consumer release qualification                    |
| Peer performance (`f-22aczwza9`)        | Finish ctxmux native-owner census and reliability qualification, then run one pre-registered, budget-bounded measure/optimize/remeasure cycle with honest wins, ties, and losses.                 | daemon-owner qualification; comparable harness; measured raw-byte ROI decision; bounded-cycle result                                           |
| Recoverable native Input                | Make one native short-lived Input retry-safe after response loss within the same daemon incarnation and report the exact applied PTY byte range.                                                  | Rust public vertical; TypeScript parity; bounded review and focused Gate                                                                       |
| Recoverable native Stop (`f-22gcz4t8v`) | Recover one complete-session Stop result after response loss without entering the existing Stop owner twice, and keep the operation record bounded by retained Run lifetime.                      | frozen Stop/SSOT baseline; Rust owner vertical; attachment/TS/CLI/exec/GC parity; exact-commit qualification                                   |
| Public Local consumer (`f-22dczvf38`)   | Close only the exact-commit local embedding gaps without absorbing consumer semantics or Remote transport.                                                                                        | cumulative output byte cursors; public interrupt and complete process-tree Stop; exact-commit artifacts and required CI qualification          |
| Remote Runtime (`f-22hjbhvt8`)          | Reuse the public protocol through system OpenSSH StreamLocal forwarding while the owner-host ctxmuxd keeps lifecycle, replay, and process truth.                                                  | minimal tunnel/reconnect vertical; identity, remote Stop receipt, and mixed-capability qualification                                           |

The earlier reliability-and-performance umbrella `f-226cz5zdq` is superseded
only after these successor plans and their dependency edges are materialized.
Completed evidence remains historical truth; unfinished work is not marked
done during the transfer. Competitive dominance is an aspiration, not a
correctness or release completion condition.

Each owner writes its own Feature-local `verification.md`. A release summary
may cite already closed successor evidence, but no shared mutable qualification
report is task truth for multiple Features. The broader peer cycle remains
unscheduled until its owner starts T-001; the current-tree Feature first owns
only T-005 qualification. No planning transition grants authority to publish
packages, Git refs, hosted releases, or benchmark results.

A frozen external embedding comparison exposed one bounded native-owner gap
before the broader peer cycle: a fresh daemon used a host-sized Tokio worker
pool, and the earlier substrate gave every live native Run its own reader and
waiter thread. The frozen pre-optimization census still records that shape:
approximately 142--145 KiB and two threads per live Run across 1/32/128. Both
are superseded history, not current behavior: the daemon now pins two Tokio
workers, and a single daemon-wide native owner polls every Run reader in one
loop, so no permanent per-Run thread remains. ADR 001
(`docs/architecture/choices/001-rust-tokio-daemon.md`) is the current
description of that substrate. Historical T-004 owns the delivered substrate
and its blocker evidence. `f-22aczwza9/T-005` now owns only the remaining
ctxmux qualification: the frozen 1/32/128 census,
fresh-daemon and zero-per-Run permanent-worker truth, clean reliability gate,
independent owner-boundary review, and exact commit. It must not change output
fan-out, protocol encoding, thresholds, compatibility behavior, tmux semantics,
or add a downstream product pin. The external comparison explains priority but
does not become ctxmux benchmark truth or authorize publication.

## Runtime resource-policy correction

The WAL-overflow incident and first-principles audit are owned by
`f-22tcz9d9r`; [decision 019](architecture/choices/019-resource-policy-and-honest-qualification.md)
owns the resulting resource and qualification contract. Run population is
funded by host descriptors and metadata, with optional operator quotas. Valid
resource pressure is distinct from corruption; output, generation authority and
child ownership remain intact under pressure and uncertain commits.

Acceptance keeps historical workloads and replay digests, exercises fragmented
state, cold recovery, small independent cache/storage budgets and real public
child boundaries, and judges completion work alongside resource cost. Local
macOS validation and harness self-tests do not qualify Linux 4000-Run performance.
The revised fleet objectives require an independently reviewed, committed
baseline before candidate acceptance; historical thresholds are not rewritten.
The same owner now includes [replay storage qualification](replay-storage-benchmark.md):
first freeze the grounded byte, write/read, physical-space and recovery matrix,
then compare raw transaction sync/index improvements and lossless indexed codecs
on private source-bound candidates. Local usage and geometry evidence do not
replace the original fleet soak, change policy budgets or qualify compression.
The first raw-storage slice now shares one payload sync across an owning output
transaction. Its [local qualification](reviews/transaction-replay-sync-qualification.md)
covers exact bytes, commit-disposition faults, real public clients and matched
32-Run costs. Codec selection, read amplification and the original Linux
fleet/soak remain separate acceptance work; the local improvement does not close
those tasks.

## P0 — shared Native owner failure containment and recovery qualification

The user configuration and defense continuation is recorded in resource
Feature `f-22tcz9d9r/T-013` and the
[source audit](reviews/runtime-defense-and-configuration-audit.md). The first
delivery makes ordinary configuration explicit in README and records every
current resource field's owner and disposition. `T-014` separates sparse startup
choices from complete preserved exec policy; it does not complete the remaining
resource work. `T-015` derives omitted foreground observation funding from
the selected worker owner, while preserving explicit allowances. `T-016` removes
the two redundant Input/diagnostic handoff quotas and preserves original control
funding plus pre-extraction encoded-file admission. The [local refactor proof](reviews/runtime-policy-refactor.md)
records real child/receipt continuity and two-Run service after encoded pressure.
The changed current qualification policy needs new scale observations; historical
receipts and workload/budget contracts are preserved. Root implementation still
requires owner-derived internal settings, funded terminal/parser allocation
and complete public failure/recovery qualification. Existing Native
`f-22vcz84zn` and resource tasks retain those outcomes; a documentation result
does not replace their behavioral acceptance.

Feature `f-22vcz84zn` owns the accepted ctxmux optimization plan and final
qualification for the [P0 incident](reviews/native-owner-failure-case-study.md).
The original Native repair is preserved in its author worktree; ctxmux Root
owns the joined runtime implementation and truthful service/input contracts;
AgentMux owns consumer error/recovery behavior, installation, and product-use
acceptance. The original `f-22tcz9d9r` resource audit retains its independent
unfinished validation and is consumed at the final candidate join.

The smallest slice contains local derived errors while two real Runs continue
raw input/output through two public clients. Parser repair, truthful owner and
input observations, blocked-writer isolation, and terminal resource governance
converge before full Ctrl+C/disconnect/reconnect/restart qualification. The
final candidate binds source, binaries, protocol, host, budget, byte order,
identity, cleanup, and the separate AgentMux use receipt. User Runs remain
preserved; no forced restart or weaker objective substitutes for recovery.

This is accepted work, not a claim that the incident is recovered or all
recovery classes are shipped. Live Task and gate state belongs only to Tracker.

## M0 — Repository foundation

Establish the smallest Rust and TypeScript workspaces, shared quality commands,
CI, contribution entrypoints, and package boundaries consistent with
`docs/architecture.md`.

Acceptance:

- a clean checkout can run the documented formatting, static analysis, build,
  and test commands;
- the repository contains no placeholder plugin framework or unused service;
- package and crate boundaries correspond to an executable vertical slice.

## M1 — Durable native Run

Deliver one real local Run through the public boundary: start, observe, attach,
detach, reattach, resize, send input, receive ordered output and exit state, and
stop.

Acceptance:

- the daemon, CLI, and TypeScript SDK exercise the same versioned boundary;
- a child process demonstrably survives CLI and SDK client exit;
- reconnect receives enough state and subsequent output to continue operating;
- unsupported or invalid lifecycle operations fail explicitly.

### M1 ordinary Input applied ranges

Ordinary short-request and Attachment Input expose the writer's exact applied
range through the public Rust and TypeScript SDKs. Each SDK validates the
interval against its own command's encoded byte length, including empty ordinary
input. Bounded native consumers cover multiple writers and attachments; receipt
checks cover later snapshots, out-of-order replies and unknown result loss.
This slice does not add retry or alter the recoverable Input ledger.

### M1 ordered input-only channel

A same-connection opening qualifies the original native Run before Input and
keeps dispatch independent of earlier acknowledgement delivery. Public Rust and
TypeScript consumers share original command owners and byte ranges, with
bounded capacity observation and terminal-driven retirement. Qualification
covers an ordinary report burst larger than the SDK window, one-slot progress,
actual later native admission while the first ACK is held, and cold terminal
closure without output observation. This is not a general control channel or
permission to replay unknown Input.

### M1 operation hardening — recoverable native Input

Close response-loss ambiguity for one independently valuable mutation before
considering a broader control surface. The operation binds a caller-retained
key to one daemon incarnation, Run, expected byte cursor, and exact non-empty
payload. Matching retry returns the original byte range without another
physical write; stale, conflicting, evicted, cross-incarnation, partial, or
ambiguous cases fail closed.

This milestone does not include durable Resize, arbitrary Signal, SSH
transport, release work, or Agent message semantics. The later public-local-
consumer Feature owns foreground-group Interrupt and complete POSIX-session
Stop because their target, grace, force, and quiescence rules are not Input's
mutation algebra.

### M1 operation hardening — recoverable native Stop

Feature `f-22gcz4t8v` closes only the remaining response-loss ambiguity around
the already implemented complete-session Stop owner. It does not redesign Stop
admission, foreground mutation fencing, graceful/forced cleanup, direct-child
reaping, POSIX-session quiescence, or the documented `setsid()` and PID-reuse
limits.

The public operation binds one caller-retained key to the original daemon
instance and exact Run. One admitted key owns the Run's single Stop attempt;
an exact duplicate joins or replays its terminal result, while another key for
that Run or reuse against another Run conflicts before mutation. Short requests
and attachment controls converge on one ledger. The ledger retains at most one
entry per retained Run, leaves with Run collection, and crosses a validated
planned exec only with the preserved daemon instance. Cold replacement does
not promise Stop-result recovery.

Delivery order is vertical: first freeze the current Stop and SSOT baseline,
then prove the Rust response-loss path, extend that same owner to attachment,
TypeScript, CLI, planned exec and collection, and finally qualify one exact
commit through an isolated consumer. Do not preserve the pre-stable Stop shape,
add a general mutation framework, or absorb Agent, Provider, Permission,
message, Desktop Workbench close, Remote Runtime, crash-adoption, or release
semantics.

This Feature ends at one exact ctxmux commit whose Rust, TypeScript, CLI,
attachment, and real-consumer evidence qualifies
`native.recoverable_stop: 1`. That public boundary makes integration possible;
whether, when, and how an external consumer adopts it remains with that
consumer's owner. ctxmux does not create, plan, or modify external consumer
Features or code. AgentSession, Provider, and Desktop Workbench close
transaction semantics remain outside ctxmux.

The c019b00 replay-capacity regression review added one ctxmux-owned tightening:
a successful public Stop now waits for that Run's terminal publication before
returning, so an immediate List or Remove cannot observe stale `running` state.
The wait is bounded and per Run; an expired wait returns `unknown` with the
same recoverable operation key, while native cleanup and finalization budgets
remain separate. This closes the daemon-side contract without changing the
external consumer's local projection or adding a compatibility path.

## Small-output persistence qualification

The small-output cost review closes at the persistence actor: schema 5 already
removed the duplicate replay index, and bounded collection now combines spaced
Appends before sync. Qualification compares process writes per output byte,
sampled commits, CPU, live/durable/terminal latency, and actual replay recovery
using isolated daemons. It also proves lifecycle priority under a full append
queue, FIFO barriers, and planned exec continuity. The
[qualification report](architecture/small-output-persistence-batching.md)
records wins, the sparse-output tradeoff, and host-specific measurement limits.
This delivery does not deploy or migrate an external consumer's state directory.

The [matched Farm Run/storage report](reviews/farm-run-storage-benchmark.md)
adds source-bound Linux transaction-sync comparisons, raw suffix/read fanout,
codec geometry and independent short frontier evidence. Its original
4000-Run/1000-stream/1800-second persistent soak remains failed; database-budget
pressure, removal failure, observer overhead and full-repository gate gaps
retain their original disposition. Explicit regression budgets and proper
terminal/admission fixture semantics do not close these product failures.
Production compression and its joined owner/consumer acceptance remain open.

## Architecture evidence and failure corpus

Before widening the runtime with Integrations, make the current system legible
and turn known failure modes into a reusable engineering ratchet.

Acceptance:

- `docs/architecture.md` separates current guarantees from target design and
  maps the core scenarios, components, ownership, ordering, and failure paths;
- every critical implemented, provisional, or open technical choice has one
  linked decision document with local code evidence and explicit status;
- each decision document contains a source-backed wrong-case section covering
  real failures, edge cases, and counterevidence rather than generic advice;
- every retained case has a normalized fixture record and traceability to its
  decision, source, invariant, implementation status, and executable test when
  the relevant capability exists;
- applicable high-risk fixtures run in `scripts/check.sh` and CI, while future
  capability cases fail closed as explicit backlog rather than pretend tests.

## M1 hardening — launch rollback

Before adding Integrations, close the native launch transaction at its owning
boundary. Once `spawn_command` succeeds, any later setup failure must terminate
and reap the child before `start` returns an error; no Run identity may be
published for that failed launch.

Acceptance:

- deterministic owner-controlled failure points cover post-spawn reader,
  writer, output-owner, and wait-owner registration transitions;
- every rejected launch leaves no live child, zombie, or Run in the manager;
- the fix stays inside the native launch owner and does not extract a public
  Backend framework, plugin surface, or general fault-injection system.

## M2 — Integration contract and first Agent

Keep explicit in-process Integration registration above the generic Run
lifecycle. The durable ctxmux surface owns the Provider-neutral contract and a
generic shell implementation. Agent-specific Provider modules belong to their
embedding product and materialize generic Run plans for ctxmux.

Acceptance:

- adding an Agent to an embedding product does not add Agent-specific fields to
  the daemon's foundational Run types or require a ctxmux protocol change;
- the host explicitly imports and registers Integrations;
- Provider-neutral detection, launch planning, and capabilities work through
  the TypeScript SDK;
- the raw Run remains usable when no semantic Integration observer is attached.
- removing a co-located Agent-specific module does not weaken standalone CLI,
  raw SDK, shell Integration, or Level A conformance.

## M3 — Context, artifacts, lineage, and fork

Status: declared references and Level A are implemented. The generic Level B
submission path exists; a Provider-neutral conformance fixture, workspace
snapshots, and artifact storage remain explicitly deferred.

Add portable Level A fork, then prove that a host can submit one fully
materialized Level B plan through the generic contract. Keep capability
requests explicit and fail closed.

Acceptance:

- Level A forks reproduce only the documented portable Run specification and
  declared inputs;
- each fork records parentage and declared context/artifact references;
- one host-owned Provider or Integration demonstrates a genuine Level B resume
  or fork without adding provider fields or parsing to the daemon;
- requesting Level B from a Level A-only Integration returns an explicit
  unsupported-capability result.

## M3.5 — Persistence and restart recovery

Status: historical recovery and planned exec-in-place continuity are
implemented. In persistent mode, [015](architecture/choices/015-exec-in-place-upgrade-continuity.md)
keeps the daemon PID, listener identity, live Run processes, PTY control,
ordered replay, and recoverable-Input truth across a planned `execve` upgrade.
Cold replacement, daemon crash, and host reboot still interrupt live Runs;
cross-process fd handoff and PID adoption remain unsupported.

[016](architecture/choices/016-interrupted-run-derivation.md) defines explicit
interrupted-parent derivation: ctxmux may clone a portable Level A plan or
execute a complete caller-materialized Level B plan, but it does not parse
Provider sessions, construct native-resume commands, or silently change
fidelity.

First accept a recovery contract that distinguishes durable metadata, replay,
and live PTY ownership. Then implement only the recovery class that can be
identified and proven without adopting a process by PID guesswork or moving Run
ownership into a client.

Acceptance:

- the persistence decision names which state survives daemon restart and which
  live-control claims remain unsupported;
- stored generations are committed and recovered atomically or fail with a
  typed corruption result;
- stale or ambiguous process identity never attaches to or signals an unrelated
  process;
- real restart fixtures prove the accepted recovery class and activate the
  applicable persistence wrong cases;
- retention, cleanup, and orphan policy are explicit for every persisted item.
- a Level B request without host-owned provenance and a complete replacement
  `RunSpec` creates no Run and never falls back to Level A.

Implemented: replay capacity past the frozen 384 MiB main-database payload
ceiling.
A recorded production sample showed 42% of that ceiling spent on row
headers and indexes rather than output (762,048 rows, median 82 B). Replay
payloads now live in append-only generation files; SQLite retains only the
contiguous window index and cursors. Startup truncates abandoned tails and
removes unreferenced generations, while oversized generations compact through
page-admitted coordinate batches into a synced active destination. Recovery
validates both referenced generations during interrupted migration. Directory
durability, rollback-tail recovery, high-cardinality/fragmented extents,
mid-migration crashes and uncertain-COMMIT fixtures cover the generation
boundary. The main
database ceiling remains fixed and old schema versions are rejected without
migration.
[replay-capacity-beyond-the-384-mib-ceiling](plans/replay-capacity-beyond-the-384-mib-ceiling.md)
preserves the historical storage measurements. Its earlier blanket compression
deferral and arbitrary-cursor objection are superseded by the
[storage benchmark contract](replay-storage-benchmark.md). Moving cold replay out of SQLite means the main-database
ceiling no longer caps replay payloads, while explicit logical and aggregate
state-directory limits remain. It also removes the dependency that makes
freeing SQLite space require SQLite space. Compression remains unimplemented;
its active evaluation includes whole-store capacity, repeated range reads,
timer-flushed continuation, index cost and durable recovery, rather than a
fixed-ratio or whole-file-only objective.

## M4 — tmux adapter

Status: implemented under Feature `f-224czneed`; required minimum/current
version-lane qualification remains before archive.

Connect existing tmux panes through the public ctxmux protocol while keeping
native Run semantics and tmux implementation details separated.

Acceptance:

- ctxmux can list and attach to a selected live tmux pane, with the complete
  import identity tuple fenced against relocation, respawn, death, and server
  replacement;
- disconnecting the ctxmux client or daemon does not kill the tmux pane,
  session, or server;
- the implementation does not speak tmux's private client-server wire
  protocol;
- read-only controls, raw-since-import replay, source gaps, and memory-only
  import are capability-visible and documented;
- Control Mode corruption, target change, and server loss remain distinct;
- required Ubuntu tmux 3.4 and macOS current-version lanes prove the declared
  minimum/current qualification boundary without claiming every future 3.x
  release.

## M5 — Composition proof and release

Prove embeddability with a deliberately small reference client or example that
forks Runs and combines results without moving scheduling or evaluation policy
into the core.

Feature `f-225cz7943` starts release qualification only after
`f-22ecztapc` and `f-22gcz4t8v` provide their exact ctxmux owner evidence. It
uses ctxmux-owned clean consumers and does not require an Agent product checkout,
receipt, pin, or repin.

Acceptance:

- the example can express a bounded Crucible- or MapReduce-like workflow using
  only public APIs;
- orchestration and evaluation remain client-owned;
- daemon activation and Recoverable Stop are consumed from their ctxmux owners
  rather than reimplemented or re-proven through a downstream repository;
- packages and binaries have installation, compatibility, and release
  documentation;
- the public positioning remains accurate for every shipped capability.

## Standalone Runtime convergence — Phase 1

Status: accepted for current-tree execution. The Feature Tracker owns live task
state; this roadmap owns delivery order and acceptance.

The phase closes ctxmux as a complete standalone Runtime product before adding
another execution location or Provider-adjacent metadata:

1. **T-000 — delivered baseline.** Bind the current daemon, CLI, SDK,
   persistence, tmux adapter, Level A fork, and planned exec-in-place upgrade to
   one final code/document gate and evidence receipt.
2. **T-001 / T0 — Integration boundary.** Keep Provider-neutral
   `Integration`/`RunRecipe` and shell conformance in ctxmux; remove any
   co-located Agent Provider, session parser, and native-resume implementation
   from the publication. Level B remains explicit and fail-closed.
3. **T-002 / T1 — Runtime identity and capabilities.** Publish a persistent
   `runtimeId`, a `daemonInstanceId` that changes on cold replacement but not a
   same-process planned exec, an explicit identity-persistence discriminator,
   serving-build target facts, and a flat numeric capability record. Clients
   may enforce a caller-retained exact Runtime identity and exact local
   capability requirements against Hello on the same dispatch connection;
   mismatch must close before any business frame is sent. `runtimeId` must not
   reuse the serving epoch: persistent mode binds it to the state-directory
   lineage, while memory-only mode promises stability only for one daemon
   lifetime.
4. **T-003 / T2 — authoritative Run observations.** Add Run state revision,
   owner-recorded UTC timestamps, and a typed observation envelope. State
   revision, output byte cursor, and delivery-gap position remain separate
   facts, including when an accepted interrupt does not change `RunState`.
5. **T-004 / T3 — race-free waits.** Provide lost-wakeup-safe Rust and
   TypeScript wait helpers over the existing attach-before-snapshot boundary;
   make CLI `wait` reuse the Rust helper. Results distinguish completion,
   timeout/cancel, output gap, and runtime replacement.
6. **T-005 / T4 — activation helper.** Provide a TypeScript-first
   connect-or-activate helper with readiness/Hello identity agreement,
   caller-supplied expected identity/build/capabilities, bounded cleanup of only
   the process it spawned, and client-only disposal. Higher products retain
   artifact pinning, private directories, and product policy.
7. **T-006 — clean-environment independence.** In an isolated environment with
   no Agent client or Provider CLI, install only ctxmux and prove daemon
   activation, start, detach/attach/replay, input, resize, wait, inspect, stop,
   identity/capability reporting, and portable Level A fork/restart through
   public CLI and SDK surfaces.

Phase 1 acceptance is executable and has zero higher-client dependency. An
external package consumer may add evidence, but cannot replace the standalone
gate or move its policy into ctxmux.

## Remote Runtime transport — Phase 2

Status: the minimal vertical and its supervision contract are delivered under
`f-22hjbhvt8` T-005, the probeable endpoint contract under T-006, and partition
and mixed-capability qualification against a real SSH boundary under T-003, all
recorded in [018](architecture/choices/018-remote-endpoint-transport.md). The
contract is published as the client-side `REMOTE_ENDPOINT_CONTRACT_VERSION`
constant rather than a daemon capability key, because a daemon behind a forwarded
socket cannot know it is remote. T-003 ran against a Linux owner host holding
binaries only — no repository and no toolchain — and proved owner Stop settlement
across tunnel loss, refusal of a replaced daemon incarnation, truncation after
outage eviction, cursor replay, and bidirectional version skew against two
genuinely distinct builds. A real-Linux run of the complete gate (T-008) and
documentation and commit closure (T-004) remain open.

The blocking dependency on all of `f-22ecztapc` was narrowed to its delivered
Runtime identity and capability contract, which is what a tunnel reusing the
existing client boundary actually requires. That Feature keeps its own remaining
tasks and its own closure.

1. Use the maintained system OpenSSH client and StreamLocal forwarding to map
   the owner-host ctxmuxd Unix socket to one bounded local Unix socket, reusing
   the existing protocol and SDK instead of adding Relay or another product RPC
   layer.
2. Prove the local client and tunnel can disappear while the remote child keeps
   running; reconnect binds exact `runtimeId + runId`, preserves the remote PID,
   and replays output from the caller cursor or reports explicit truncation.
3. Treat transport loss as endpoint reachability `unverifiable`, never as
   `exited` or `interrupted`. Only the remote daemon owner may publish lifecycle
   truth or a successful Stop receipt.
4. Reject wrong OpenSSH host trust, Runtime identity, Run identity, and missing
   capabilities before attach or mutation. Exercise newer-local/older-remote
   and older-local/newer-remote capability asymmetry without fallback.

Relay deployment, account or environment federation, hosted control planes,
remote scheduling, orchestration, Provider sessions, and derivation metadata
are not part of this Feature.

## Explicitly deferred

- a complete editor;
- a hosted control plane, Relay, account/environment federation, or remote
  scheduling platform;
- plugin discovery, marketplace, or untrusted plugin sandbox;
- arbitrary live-process state cloning;
- Provider-neutral derivation metadata until a real consumer needs a distinction
  beyond existing parent and fidelity lineage; that work requires a separate
  reviewed Feature rather than sharing the Remote transport owner;
- broad Integration coverage beyond the one proven Level B path.

## Native shared-owner reliability continuation

Feature `f-22vcz84zn` retains the P0 incident, exact owner/consumer counterexamples
and causal reversals. The joined protocol-20/schema-6 candidate implements
revisioned Native service facts, nonblocking fair input, cooperative admission,
local VT fault containment and independent diagnostic delivery. A separate
protocol-18 height slice addresses legal one-row loss for the existing consumer.
Neither slice changes a healthy user Run to manufacture recovery.

Final acceptance remains open: same-candidate two Runs/two Clients, exact bytes
and identities, Ctrl+C, disconnect/reconnect, healthy planned exec, cold
historical recovery, terminal allocation/encoding pressure, macOS/Linux resource
costs and AgentMux consumption. Original failing or unqualified resource receipts
remain visible. No reduced workload or relaxed budget closes this milestone.

The independently deliverable Gap slice in this Feature binds daemon and local
client origins, preserves causes through coalescing and ring eviction, and keeps
received/delivered/recovery cursors distinct. Its acceptance includes a real
slow view beside a healthy client, exact replay on the original Runs, continued
input/ACK and Ctrl+C, plus resize-only lag at an unchanged byte head. Its finite
receipt contributes to final P0 sign-off; it does not close terminal fidelity,
fleet resources, all recovery classes or downstream product-use acceptance.

## Exact persistent creation retirement

The optional retirement vertical gives clients one forward fence for an exact
uncertain creation key, through Native, Rust, SDK and CLI. It preserves retained
Runs and unpublished physical owners. Its original persistence actor owns
explicit atomic domain activation, exact transaction reconciliation, byte/page
admission and cold/healthy-exec preservation. Existing observation wire and
failed/unpublished upgrade preflight stay unchanged. This capability does not
claim historical not-applied, crash-time PTY adoption or repair of a stopped
old persistence actor. The [public protocol](protocol.md#exact-persistent-creation-retirement)
owns its full behavior and configured-domain boundary.
