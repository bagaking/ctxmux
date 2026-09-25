# Protocol 32 benchmark before the 0.1.1 version change

These Linux x64 measurements compare protocol 32 at `787c1ad6` with a
protocol 31 consumer bundle at `2bdb9932` and tmux 3.4. Both ctxmux builds
reported 0.1.0. The results describe the tested builds only. Consult the
[benchmark standard](../benchmark-standard.md) and
[storage contract](../replay-storage-benchmark.md) for the measurement rules.

| Build              | Executable SHA-256                                                 |
| ------------------ | ------------------------------------------------------------------ |
| Protocol 32 daemon | `3d1251bcb998759937636bf0be1276be86c9ac48657432c2a9bd100633deb024` |
| Protocol 31 daemon | `c5e5c5ada6d6275bb19eb9cb6d88e6492bba837ddb23c509a54265afa654b6ed` |
| tmux 3.4           | `88e9b027bbe0dd11b6e7ea39fd9a6489f97addd751e25ed6a54f1607f42ad4df` |

## Original eight scenarios

All three arms passed seven of eight scenarios. Each arm closed all 40,000
Runs on the first attempt across the eight scenarios. The largest single
population was 10,000. The shared measurement loop delayed fault injection
in the 10,000-Run case. The second protocol 32 injection started at 111.886 s,
outside the 90 s window. The original failure stands.

Each 4,000-Run sustained test lasted 1,800 seconds per arm. Values below are
single observations. Throughput is measured during the fully active phase.
Probe latency runs from probe task start through verification. The last column
is daemon proportional set size 30 seconds after the Runs were cleared.

| Load       | Build       |  MiB/s | Independent p95 (ms) | Shared p95 (ms) | Idle PSS (MiB) |
| ---------- | ----------- | -----: | -------------------: | --------------: | -------------: |
| Normal     | Protocol 32 | 10.016 |                35.47 |          843.14 |       8,560.19 |
| Normal     | Protocol 31 |  8.534 |                39.77 |          865.68 |       8,752.35 |
| Two faults | Protocol 32 |  8.752 |                53.04 |          630.90 |       8,699.90 |
| Two faults | Protocol 31 | 12.235 |                48.62 |          519.38 |       8,902.58 |

Protocol 32 delivered more throughput on the normal run and less during
faults. The owner could accept new work after cleanup. These observations
cannot distinguish cache reuse, allocator retention and a memory leak.

## Separate fault-clock reruns

Independent timers issued both faults against the original 10,000-Run load
with 2,500 sustained producers. Protocol 32 began the two operations at
30.015 and 60.003 s and verified recovery at 71.346 and 75.599 s. Both ctxmux
builds passed the two-fault check on both reruns. tmux missed the first
deadline on both. Every arm closed 10,000 of 10,000 Runs on the first attempt.

Within the original 90 seconds, protocol 32 verified 90 of 90 independent
probes and 34 of 90 shared probes. Protocol 31 verified 53 shared probes.
All completed eventually. For protocol 32, 87.3% of cumulative shared
latency elapsed before the test client submitted to the transport. A FIFO
recorder experiment reduced timely shared completions to 17 of 90 and was
discarded. These probes include client scheduling and recording. They cannot
establish desktop echo latency or a timely shared path at this load.

## Storage observations

On separate matched windows the protocol 32 daemon wrote 46,026,752 block
bytes for 25,046,560 committed payload bytes at 2,000 Runs (1.83765×), and
1,365,905,408 for 1,058,926,580 at 4,000 Runs (1.28990×). Both met the 3×
ratio. The first matching 4,000-Run snapshot took 66.470 seconds to verify.
The polling limit applied between attempts. This does not prove a 60-second
end-to-end verification time.
