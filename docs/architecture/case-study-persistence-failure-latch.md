# New Runs and managed services stay unconfirmed after a persistence fault

This is a source-grounded incident analysis of ctxmux source
`c9972962a7d8fc43a6d9a87637320c8a6e03fbc8`, protocol generation 22. The observed
daemon identity matched its local owner receipt and that receipt's artifact
identity matched the installed manifest. The executable mapping had moved with
an older application bundle; a fresh hash of the running image was unavailable.
The observations below are a historical sample, not a claim about current
service health. Local paths, Run identities, operation identities and private
payloads are deliberately omitted.

The incident is **P0**: a shared durable writer rejects new work, has no in-band
recovery path for its latched failure, and existing live output advances beyond
its confirmed durable head. This document records findings and proposed repair
boundaries. It does not claim a deployed fix or a recovered user Runtime.

## Symptoms and confirmed scope

The embedding client reported:

```text
Takeover is not confirmed
Agent start is unconfirmed. Inspect the original operation;
no start or input was resent.
ctxmux durable state rejected a mutation:
ctxmux durable state database failed: unable to open database file
```

A later creation check retained its prepared identity because no single
matching Run was confirmed. A managed-service operation also reported the same
durable-state error and remained unconfirmed under its original operation.
The user clarified that **many**, rather than all, ctxmux-dependent operations
were failing, including the Capsule server and connector servers. The Capsule
failure was traced to a managed service Run. Connector symptoms are user
observations; their exact failing operation and Native dependency must be
established separately rather than inferred from the word "server". ctxmux
owns generic Runs; service business state and Agent-specific recovery remain
the client's responsibility. Where an operation needs durable Run admission,
that is a real dependency, not an observation gate that can simply be bypassed.

The user's suspected trigger was: “感觉磁盘一满 ctxmux 就很容易出问题无法自愈”.
The filesystem was almost full when inspected, with roughly 2 GiB available.
That supports a storage-pressure hypothesis; it does **not** establish the
original syscall, file, SQLite extended result or operating-system error.
`SQLITE_CANTOPEN` alone cannot distinguish full storage, permissions, an invalid
path or another open failure. The original first-failure observation preserved
only its message.

| Observation                                                                                      | What it establishes                                                        | What it does not establish                                                          |
| ------------------------------------------------------------------------------------------------ | -------------------------------------------------------------------------- | ----------------------------------------------------------------------------------- |
| Public `runtime`, `list` and `storage` returned successfully                                     | Some authoritative read paths remained available                           | Every mutation, input path or managed service was healthy                           |
| Storage reported `actor_stopped=false`, zero queued append commands and the same `first_failure` | A live actor retained a persistence failure                                | Progress, an empty durability backlog or a repaired database                        |
| List contained 1,514 Runs, including 45 `running`                                                | The daemon still reported live Runs                                        | Every Agent accepted input, or its Provider saved context                           |
| One live Run: latest 21,433,648; offered 8,015,417; committed 8,014,652; memory floor 0          | 13,418,996 bytes (about 12.8 MiB) had no confirmed durable acknowledgement | All those bytes were already lost, or the same debt existed on every Run            |
| Database, WAL and SHM paths existed and the daemon held them open                                | The main paths had not disappeared at inspection time                      | The original failing path was the main database, or the connection could commit now |

A protective UI sentence such as “healthy Agents remain available” expresses
the intended preservation boundary. It is not proof of current input/output
availability. No test input, service restart, new Start, SQLite repair or user
Run termination was performed during this investigation.

## Causal chain and amplification

```text
SQLite-reported open failure (syscall/path/errno unknown)
  → error is outside the transient-storage classification
  → first failure becomes a shared, process-lifetime string latch
  ├─ later durable Start/service mutations are refused before database work
  ├─ append/finalize stop advancing confirmed durable state
  │    → live output continues, durability debt grows
  │    → failed persistence no longer protects the unsaved hot-history suffix
  │    → continued pressure can turn recoverable bytes into an explicit Gap
  ├─ structured creation disposition is not carried through the error boundary
  │    → higher clients retain the original prepared operation as unknown
  └─ upgrade preflight refuses unresolved persistence failure/debt
       → the normal live upgrade path cannot clear the old failure
```

The Gap branch is a demonstrated source path, **not** evidence that this sampled
Run had already evicted its outstanding bytes: its observed memory floor was
still zero. Likewise, an unknown COMMIT can leave disk ahead of the last
confirmed watermark; a difference in byte counters is not itself proof of
physical loss. These distinctions matter before any recovery action.

The incident source mechanisms were:

- [`persistence.rs`](../../crates/ctxmux-daemon/src/persistence.rs):
  `is_transient_storage` recognizes SQLite FULL, selected write-side IOERR,
  filesystem StorageFull and checkpoint busy, but not CANTOPEN.
  `remember_failure` stores the first error in `Mutex<Option<String>>`;
  there is no same-owner reconciliation/clear transition. `prepare_start` and
  `Command::StageStart` reject later Starts without another database attempt.
  `PersistentRun::append` and `finalize` stop durable progression after failure.
- [`native_output.rs`](../../crates/ctxmux-daemon/src/native_output.rs) and
  [`lib.rs`](../../crates/ctxmux-daemon/src/lib.rs): failed persistence changes
  the protected output boundary to `u64::MAX`. Live PTY output continues and
  history can be reclaimed; `record_output_locked` marks the history Gap.
  Healthy live terminal presentation is not evidence of durable replay.
- `lib.rs::prepare_creation_publication` and
  `cleanup_failed_persistent_creation` turn different persistence outcomes into
  ordinary `ProtocolError` messages. The embedding client cannot reconstruct
  the exact disposition from the wording or from a missing Run in a list.
- The planned-upgrade path checks persistence failure/debt before extracting
  live ownership. Refusing this upgrade protects PTYs; bypassing that check
  would not preserve the unconfirmed work.

There are two distinct outcomes at Start. `NotCommitted` describes the durable
transaction. It does not always mean the child never ran: a later stage can
have spawned a process before persistence fails and cleanup occurs. A
pre-spawn rejection can prove no launch; a post-spawn rollback cannot erase
external effects. Recovery must preserve both facts, rather than mapping all
`NotCommitted` errors to permission to launch again.

## Root design failure

The writer already has transaction dispositions, commit witnesses and a
separate capacity-debt path. Its fatal branch nevertheless converges on one
shared process-lifetime message latch. The distinction between storage
availability, original transaction outcome, retained unconfirmed work and
later admission is not carried into a recoverable owner state or complete
public result on that branch. This protects against false durable success,
but has no forward transition for conditions that become safe again.

The consuming client's observation boundary is a separate concern. Its Capsule
`inspect` path can converge an already-recorded desired state and therefore
start a prepared service; the investigation did not invoke it as a read-only
check. The connector hosting path inspected in the client uses a semantic Host
and its own connection store, while creating/restoring Agents and delivering
input can subsequently require Native operations. This supports the user's
report of broad dependency impact, but does not prove every connector-server
failure was caused by this database latch. A safe original-operation query
must declare its effects and return owner facts, rather than turning a check
into another launch. These client findings do not add a second recovery owner
to ctxmux.

The defect is therefore broader than an incomplete error-code allowlist:

1. **Recovery is not a complete owner lifecycle.** Waiting for recognized
   pressure and cold-opening saved state exist; reconciling a failed live
   writer with its original PTYs, debt and operations does not.
2. **Fault scope expands without preserving enough recovery evidence.** A
   storage failure can legitimately affect a shared database, but a global
   string cannot explain which mutation, retained bytes, derived view or
   operation is uncertain. Dropped actor work and unprotected hot output make
   blindly clearing the string unsafe.
3. **Outcome information is weakened at the public boundary.** The Native
   owner knows more than its client can query. The client correctly refuses
   blind replay, but cannot complete the original business operation with the
   weaker information it receives.
4. **Repair depends on the failed facility.** Normal live upgrade requires
   persistence to be settled. A failure that prevents settlement also prevents
   using that upgrade path as an escape. This is a repair dependency that must
   be designed explicitly, not removed by weakening upgrade checks.

The existing [persistence contract](../architecture.md#persistent-state-and-database-capacity)
already requires preserving identities and accepted debt under recoverable
capacity pressure. Tests cover FULL, selected IOERR, rollback, reopening and
history recovery. Those guarantees did not cover this unrecognized open-failure
path through same-owner recovery and the consuming service/creation operation.
This is a gap between the stated recovery principle and its tested fault
families, not evidence that SQLite transaction durability failed.

## Why the contract and verification missed the failure

At the incident revision `c997296`, `AGENTS.md` already required durable identity,
real saved-state recovery, shared-owner fault containment and public lifecycle
tests. However, decision 009 explicitly allowed errors outside its storage-pressure
allowlist to latch the actor and reject later mutations. The implementation
therefore followed a concrete failure disposition that did not supply a live
recovery transition for a removable condition. The high-level recovery goal and
that detailed contract were incomplete together; this was not merely a missing
instruction to handle errors.

Existing pressure and cold-restart proofs did not establish recovery after an
unclassified open failure under the same live owner. Nor could a daemon-only
proof establish that embedding clients could inspect and complete the original
creation without replay. The corrective boundary is the owner lifecycle and its
public consumers, with fault-family counterexamples, rather than more generic
warnings to be defensive. Repository history establishes these contract and
coverage gaps; no original agent reasoning trace was reviewed, so it does not
establish an author's intent, carelessness or deliberate disregard of rules.

The current decision 009 refers to the architecture's owning live-recovery
contract instead of maintaining the obsolete retry allowlist and permanent-latch
rule. The entry instructions link that contract directly for persistence changes.

## How the failure model evolved

The history below comes from `git log -S`, `git log -L` over the classifier and
latch, and source inspection at the named revisions. It describes the coverage
of changes, not the authors' intentions or unrecorded review decisions.

| Source                                     | Change and covered mechanism                                                            | Remaining boundary relevant here                                                     |
| ------------------------------------------ | --------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------ |
| `ee260993e7692216121b499829a3a2bf8e69983a` | Introduced persistent recovery and `remember_failure`                                   | First failure stayed latched without a same-owner recovery transition                |
| `350b24898f6b90e9ed87146a761cda08f6ff02bb` | Mainline merge brought in typed DiskFull and its retry path                             | This is an integration point, not attribution of the original implementation         |
| `63f627ea0409b343f8a88ffaa0dde6d5314f01c7` | Unified FULL and checkpoint-pressure handling under `is_transient_storage`              | Other open failures remained outside the classifier                                  |
| `3a302c6f1d315ff70ad652ef34630a2ac715fdd9` | Retained extended IOERR codes and added selected write-side retries                     | Bare/other I/O errors still latched; no captured system errno or live reconciliation |
| `b109701bf0185a927ec97fcf0da47d13a8e784c3` | Externalized replay bodies and recognized filesystem StorageFull                        | Body/index ordering and recovery remained the same owner's obligation                |
| `dd1fab8b47fd423d9411780201eea328ee702cda` | Preserved the original FULL after SQLite had already rolled back                        | Corrected one transaction-classification error, not all I/O recovery                 |
| `59d874e30d372c44dfbf7b1df0aff53de280c589` | Reclaimed history under a fixed SQLite page capacity while retaining accepted output    | External-fault classification and online reconciliation remained separate            |
| `ffd3e2c3db2f9b13221a0614e962ed4f02eebee7` | Derived storage funding from actual filesystem resources                                | Observed free space could still be consumed by another writer                        |
| `c9972962a7d8fc43a6d9a87637320c8a6e03fbc8` | Bounded retention/accounting work, yielded to lifecycle work and retained capacity debt | The first-failure latch and missing live recovery path remained                      |

These changes repaired genuine capacity and ordering defects. The recurring
gap is that improvements stayed inside recognized error/retry paths, while an
unrecognized but potentially removable condition still crossed a permanent
failure boundary. The durable lesson is to specify recovery ownership and
outcomes for the fault family, then challenge the boundary with an unrecognized
or differently surfaced failure. Extending a code allowlist alone does not do
that.

## Storage selection and architectural alternatives

The current design already separates replay bodies from SQLite. The database
owns Runtime/Run identities, creation keys, immutable specifications, lifecycle
and replay coordinates. Replay files contain bodies, not all the facts needed
to reconstruct that database. Payload sync precedes SQL commit; durable heads
advance only after commit confirmation. Keep those established ordering proofs.

| Direction                                                                         | Benefit                                                                                      | Cost and decision                                                                                                                                                                                                                 |
| --------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Keep SQLite and external replay; repair the persistence owner's recovery contract | Reuses transactions, identity constraints, exact commit proofs and the current saved format  | Recommended direction for this fault family; still requires debt preservation, typed outcomes and same-owner recovery                                                                                                             |
| Make a self-describing segmented journal authoritative, with rebuildable indexes  | Can make index reconstruction and whole-segment reclamation explicit                         | A genuine alternative only after measuring the need; requires complete identity/lifecycle/operation records, commit markers, checksums, publication, GC and crash proofs. Existing replay cannot simply be renamed into this role |
| Replace the engine with RocksDB or another transactional store                    | May offer useful error classification, recovery primitives or a better measured workload fit | Does not solve full storage, PTY ownership, cross-file ordering or unknown process effects; requires re-proving constraints, resources and recovery. No evidence here justifies the replacement                                   |

SQLite exposes both [extended result codes](https://www.sqlite.org/rescode.html)
and an attempt to obtain the [underlying system error](https://www.sqlite.org/c3ref/system_errno.html).
Capture those at the failing connection before another action overwrites the
evidence. Its [autocommit observation](https://www.sqlite.org/c3ref/get_autocommit.html)
can identify an automatically ended transaction, but an ended transaction after
an attempted COMMIT is not proof of either commit or rollback. Preserve the
existing exact disposition proof.

[RocksDB's recovery contract](https://github.com/facebook/rocksdb/wiki/Background-Error-Handling)
is useful design evidence: it distinguishes error severities and supports
qualified recovery instead of simply ignoring an error. It does not make
all writes independent; a [column-family write stall](https://github.com/facebook/rocksdb/wiki/Write-Stalls)
can affect the whole database. Separating databases or processes on the same
full filesystem likewise does not create physical capacity. These are
comparisons of contracts, not benchmarks or qualification of another engine.

Change the storage authority only if, under the same workload, durability and
resource envelope, the repaired owner still cannot provide the required
recovery, reclamation or isolation and an alternative demonstrably can. Normal
throughput alone is insufficient evidence. New shims, per-Run databases or a
second repair daemon are not prerequisites for the present correction.

## Containment and recovery boundaries

At this source there is no demonstrated in-band way to recover the already
latched live writer. Freeing storage removes one possible external condition;
it does not clear the latch or recover discarded work. Do not delete/truncate
the DB/WAL, start an empty namespace, resend unknown Start/Input, or use SIGHUP
as a repair experiment. A cold restart reopens and validates the original
persisted store; valid committed data can include a COMMIT the previous owner
never acknowledged. It cannot guarantee the unsaved live tail, marks old live
Runs interrupted and does not preserve their PTYs.

Recovering this old incident and preventing the next incident are separate
deliveries. First preserve reachable output and exact identities using the
original public boundaries, determine the available evidence and permitted
loss/continuity boundary, and only then select a concrete recovery action.
This case does not establish a safe live upgrade for the already-failed daemon.
Provider context recovery, Capsule/connector business state and user workspace
restoration remain their respective owners' responsibilities.

The normative design requirements are in
[Recoverability and antifragility](../architecture.md#recoverability-and-antifragility).
They require a real recovery transition, scoped faults, conserved debt, useful
public outcomes and an explicitly funded loss/backpressure policy. They do not
promise unlimited persistence on a full disk.

## Current implementation boundary

The current source repairs the failure boundary under the existing persistence
actor. Known pre-commit removable open/write failures preserve their structured
SQLite/OS evidence and accepted byte/lifecycle debt. Rechecking the original
physical paths permits same-owner recovery after directory or permission repair;
capacity recovery continues to use actual funding. Repeated failures have a
bounded retry schedule, and held WAL readers return execution to the actor's
read/observation lane. Wrong physical identities remain fenced; uncertain
commits now retain an exact same-owner reconciliation continuation. Failed persistence no longer makes the unoffered live-output suffix
eligible for reclamation.

Focused owner tests exercise a real SQLite CANTOPEN/ENOENT observation, two
restoration cycles with unchanged capacity, replacement-inode refusal with
retained bytes and terminal work, a held external WAL reader, and old-generation
reads while an unrelated active destination is unavailable. Existing FULL,
write-IOERR and old/new commit-witness regressions remain part of qualification.
The same-source daemon process test also verifies original Runtime/Run/PID
continuity across path loss and restoration, independent control, exact replay
bytes and a later cold process reopen. A separately compiled counterfactual
with the owner recheck disabled fails the same-owner recovery assertion.
These checks do not establish that this incident's old daemon recovered or that
a new artifact has been installed.

Online uncertain-COMMIT reconciliation now retains the exact witness and the
specific continuation, in addition to accepted bytes. Old and New are checked
against the original SQLite unit. Output, terminal metadata, replay-generation
publication, coordinate migration, original creation and exact removal settle
at their actual owners. The original child and publication reservation survive
creation uncertainty; a terminal child remains terminal, and no unknown Start
is resent. The architecture contract above is the sole definition of these
recovery rules.

Review and executable counterexamples exposed related causes within this same
boundary. A failed rollback left private rows visible to reads on the owning
connection; those reads now report unavailable until the original transaction
ends. A lost Abort recovery receipt could turn a retained, recoverable SQL unit
into an incarnation failure; the receipt now remains with its original owner.
Unknown removal leaked its Registry guard and fenced the daemon; it now awaits
its exact old/new outcome. Shutdown must await those original guards as well as
creation flights. A quiet Run also needed an explicit recovery wake to offer
bytes protected during the outage, and a replay migration needed to consume its
original cursor before retiring its source file. These are owner-ordering and
completion defects, not reasons to add client retries or another fact store.

Focused reconciliation tests cover repeated unknown Append Old/New, original
Finalize acknowledgement and metadata, replay publication/coordinate outcomes,
active rollback read isolation, connection-setting restoration, hybrid witness
and substituted-inode rejection. A real Unix client with two real PTYs exercises
continued control and exact bytes during the fault, same-owner recovery without
resending input, and a separate cold reader process using the saved original
state. Fault seams execute real SQLite COMMIT or ROLLBACK and hold the subsequent
observation; they do not fill the host disk or establish the original incident's
missing errno. Source-bound static analysis and independently compiled mutations
also check the selected native candidate: treating committed New as Old breaks
cold recovery, and bypassing the active-transaction read boundary exposes private
rows. Joined artifact/consumer qualification remains separate. A fragmented
maintenance timing case passed alone but exceeded its unchanged deadline under
concurrent test/build load; that evidence does not establish general loaded
performance.

A further owner-loss review found that merely keeping the daemon alive would
still violate the original-state contract. The writer alone held a lock guard
whose destructor explicitly unlocked the state directory, allowing a second
daemon to cold-open state beneath live Native children. The raw cache also used
the offered cursor for reclamation, although a writer unwind could destroy the
queued copy of accepted bytes. The Runtime now shares the original lock guard,
and raw reclamation is bounded by committed bytes from the start of normal
operation. Incremental offers still use the separate offered cursor. These
changes preserve the original namespace and available data when a writer is
irretrievably gone; they do not recreate its lost transaction witness or grant
automatic replay of an operation. The architecture remains the rule owner.

## Required proof and remaining gaps

The following matrix defines full acceptance; the focused evidence above does
not establish that every row has been validated. Extend the existing owner fault seams and
[`persistence_recovery.rs`](../../crates/ctxmux-daemon/tests/persistence_recovery.rs),
then exercise the same public CLI/SDK paths used by consuming clients.

| Fault or transition                                              | Required observable result                                                                                                                                                                                                                                                       |
| ---------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Temporary open/write/sync failure, with resources later restored | Same owner, Runtime/Run identity and live PID; original debt settles; a second Run can be created without restarting the first                                                                                                                                                   |
| CANTOPEN caused by an invalid path or wrong ownership            | Exact refusal and retained original state; no empty replacement database or blind retry storm                                                                                                                                                                                    |
| Failure before spawn versus after spawn; lost reply              | Public original-operation query preserves durable result, actual launch/cleanup and uncertainty separately; no duplicate process launch or input                                                                                                                                 |
| COMMIT response uncertainty; recovery fails again                | Original data and witness remain; no optimistic success, blind rollback-tail truncation or repeated external effect                                                                                                                                                              |
| Prolonged shortage with quiet and noisy Runs                     | Bounded debt/memory, fair service, explicit pressure or Gap, accurate durable heads; local debt does not require draining unrelated Runs first                                                                                                                                   |
| Same configured capacity during reclamation and cold restart     | Original saved data is used, with no larger quota or reseeded fixture; recovery and necessary settlement can make progress within their funded work space                                                                                                                        |
| Repeated exhaustion/release cycles plus held-out faults          | Repeated recovery converges without leaked grants, growing queues or forgotten lifecycle work                                                                                                                                                                                    |
| Existing failed writer plus proposed upgrade                     | Either a proven full transfer of unresolved work and live ownership, or truthful refusal; merely removing preflight must fail the test                                                                                                                                           |
| Agent creation and affected managed-service consumers            | Qualify Agent/Terminal and Capsule consumers with distinct trigger shapes. Connector Host itself owns an independent database under the same host resource pressure; Mote creation depends indirectly on ctxmux. Start/Fork are two triggers, not two managed-service businesses |

Use bounded isolated storage and controlled I/O injection; never fill the user's
host disk. [SQLite's fault-testing approach](https://www.sqlite.org/testing.html)
is a useful model for one-shot, persistent and recovery-time faults, but ctxmux
must additionally prove its external replay, process and public-operation
boundaries. A meaningful counterfactual must break recovery/debt/receipt wiring
and make the corresponding behavior test fail.

Remaining gaps: the original syscall/errno and precise failed transaction are
unknown; the user-reported service failures were not converted into test writes;
the amount of unconfirmed output across all Runs is unmeasured. The new source
implements online continuation. Owner proofs do not replace artifact/consumer
qualification, whose receipts must bind the exact source, binaries and consumer
routes. A safe remedy for the already-failed old instance remains unproven.
The original live daemon has not been replaced or proven healed by these tests;
source review, an installed binary or a newly created empty Run cannot substitute
for that evidence.
