# Codex persistent-log write churn

A bounded database can still write continuously. Use this incident to check
the difference between retained disk space and writes over time.

## What happened

The reporter measured about 37 TB of host SSD writes over about 21 days on one
machine. Process and file observations pointed to the Codex feedback log
database as the main continuous writer. In a 15-second sample the retained row
count stayed at 681,774 while the highest row ID advanced by 36,211. The
headline annual figure extrapolates that machine's rate. The samples do not
attribute every device write to Codex or predict another device's endurance.
[Original report](https://github.com/openai/codex/issues/28224)

The local log sink accepted TRACE by default. Successful Responses WebSocket
events generated a payload trace and two OpenTelemetry representations. Other
dependency TRACE records and mirrored telemetry also reached the SQLite sink.
The log store inserts batches and prunes rows inside transactions. WAL can
record modified pages again as rows come and go, and checkpoints copy pages
back into the main database. This explains how retained rows can stay flat
while writes continue. The report does not establish how much of the physical
write total belonged to WAL, checkpoints or other host activity.
[Maintainer analysis](https://github.com/openai/codex/pull/29432) ·
[Log-store implementation](https://github.com/openai/codex/blob/252d9cc6e74517d34913f2ee914d89e5f3ae9764/codex-rs/state/src/runtime/logs.rs) ·
[SQLite WAL and checkpoint behavior](https://sqlite.org/wal.html)

## What changed

| Change                                                                                     | Boundary                                                                                                                                                                                        |
| ------------------------------------------------------------------------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [Remove successful per-event logs](https://github.com/openai/codex/pull/29432)             | Removes the WebSocket TRACE payload and the two per-event telemetry emissions. Keeps counters, timing metrics, parsing and error handling.                                                      |
| [Filter persistent log targets](https://github.com/openai/codex/pull/29457)                | Shares a SQLite sink filter between app-server and TUI for bridged dependency logs and two telemetry mirrors. Other targets retain TRACE eligibility and remote telemetry export stays enabled. |
| [Reject bridged events inside the SQLite sink](https://github.com/openai/codex/pull/29599) | An outer filter could see the original dependency target before the bridge emitted `target=log`. The sink rejects that event before formatting and queueing it.                                 |

The fixes remove specific sources of log traffic before SQLite. The reporter
observed fewer log records and closed the issue. Log counts cannot establish a
new device-write rate or a change to SQLite's commit or checkpoint policy.
[Reporter follow-up](https://github.com/openai/codex/issues/28224)

## What ctxmux verifies

The Run archive serves authoritative bytes and recovery. Its durability
contract has different costs and semantics from a feedback log. Keep the
incident as a measurement counterexample and establish ctxmux's cause from
its own committed windows and file-attribution runs.

One historical Farm arm, `a865f3a`, wrote 166.232 GiB in the daemon during a
4,000-Run half-hour window. Its public integration control wrote 182.426 GiB.
The candidate directory peaked at 2.908 GiB and the fixture verified about
0.986 GiB of new output. The archive lacked same-window durable byte endpoints
and file-write attribution. The older 481–484× sparse result came from a
separate ext4 small-commit experiment with a different build and cadence.
Both measurements describe their specific Farm workloads.

The [Run benchmark standard](../benchmark-standard.md#disk-and-memory-health)
sets the coverage roles and evidence entry. Keep absolute idle writes, sparse
commit costs, cumulative daemon writes and directory allocation next to the
verified byte and recovery results. Report device counters separately when the
sampling host exposes them.
