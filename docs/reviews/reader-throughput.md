# Where throughput and probe latency changed

The candidate completed **34 of 35 cases** across two fleet campaigns
and one public campaign. All eight fleet cases completed. The
[public campaign](#candidate-public-campaign) failed one Remove at
8,192 Runs, so the candidate remains unqualified.

At 10,000 Runs the candidate captured bursts faster and mixed output
slower in the original normal case. Both rankings reversed in the
[follow-up fault case](#matched-fleet-follow-up). Including setup
reversed the rankings within each case too. In both cases the shared
probe took seconds while a separate process reached the same daemon
in hundreds of milliseconds.

## What was measured

One Linux x64 worker ran the bundled build (`8dd279db`), the reader's
parent (`aea8eab2`) and the candidate (`95e48a6d`) in the same seven-build
campaign. Each scenario ran once per build. The worker used protocol 32
directly for these phases. It did not call the TypeScript reader or render
a desktop. These results apply only to the identified builds. The
[earlier protocol comparison](protocol-32-benchmark.md) used different
binaries and timing boundaries.

| Artifact                    | SHA-256                                                            |
| --------------------------- | ------------------------------------------------------------------ |
| Bundled daemon              | `aa4c4d10f96b87753c74c553492e18a60e2eb24426ff962c46454247ebf16716` |
| Parent and candidate daemon | `e2d634b3675e9f6427e5d50746f27ced6b71fccaf2d54c638c54c0d9a21224ec` |
| Fleet worker                | `fd03eca8d90f71b9d8188e0de4c291b3f656f4298acf9b2b8f2de8787ca6b4eb` |
| Measurement driver          | `863a2aae722e11e5d52462d1c1b58c3811436c74fdf730807ecb9b419e860219` |
| Original scale inventory    | `752d65564c740db2e0ae54d6c065ab498dd9d7b6d70b58f0332e936235be3be6` |

## Throughput has two denominators

Setup opens each view, verifies the retained prefix, arms the producer
and checks its acknowledgement. Capture starts at barrier release and
ends when the last view verifies its bytes. The full phase includes both.
Each burst produces 4,096 new payload bytes per Run. In the mixed phase
every fourth Run produces paced terminal output. The other Runs stay
quiet. Counts and verified bytes match across the paired arms.

Rates below count only new verified bytes. Positive rate changes favor
the candidate. Positive setup and capture differences mean it took longer.
Fault scenarios inject faults **after** these two phases.

|   Runs | Scenario | Phase | Bundle MiB/s, capture | Candidate MiB/s, capture | Capture rate | Setup Δ ms | Capture Δ ms | Full rate |
| -----: | -------- | ----- | --------------------: | -----------------------: | -----------: | ---------: | -----------: | --------: |
|  2,000 | Normal   | Burst |                20.399 |                   18.510 |        −9.3% |        −16 |          +39 |     −0.7% |
|  2,000 | Normal   | Mixed |                 0.252 |                    0.251 |        −0.4% |        −30 |           +4 |     +1.5% |
|  2,000 | Fault    | Burst |                17.782 |                   13.799 |       −22.4% |        +73 |         +127 |     −4.9% |
|  2,000 | Fault    | Mixed |                 0.245 |                    0.242 |        −1.3% |       −197 |          +14 |    +10.2% |
|  4,000 | Normal   | Burst |                13.417 |                   11.735 |       −12.5% |       −877 |         +167 |     +5.5% |
|  4,000 | Normal   | Mixed |                 0.491 |                    0.416 |       −15.3% |        +48 |         +184 |     −5.5% |
|  4,000 | Fault    | Burst |                17.578 |                   10.762 |       −38.8% |     +1,550 |         +563 |    −15.9% |
|  4,000 | Fault    | Mixed |                 0.386 |                    0.419 |        +8.5% |       +144 |         −102 |     −1.0% |
| 10,000 | Normal   | Burst |                 7.885 |                   10.516 |       +33.4% |     +7,518 |       −1,239 |     −5.7% |
| 10,000 | Normal   | Mixed |                 0.763 |                    0.631 |       −17.4% |     −1,828 |         +346 |     +5.4% |

Two regressions illustrate where the time went. Frame times below are
when the client decoded output, relative to release. They include any
time waiting to read the socket.

- **4,000, burst before faults.** Each arm read 8,000 output frames.
  Median time to the first frame per Run improved from 431 to 415 ms.
  Median time to the last frame rose from 720 to 1,138 ms. Half the
  verification tasks finished by 725 ms on the bundle and 1,401 ms on
  the candidate. Much of the fleet was still waiting. A single slow
  final child cannot explain the difference.
- **10,000, mixed.** The first frame reached half the 2,500 active views
  at 123 ms on both builds. The p95 time to the last frame rose from
  1,595 to 1,949 ms. The candidate handled fewer output frames
  (31,050 vs 33,303) for the same 1,319,440 bytes. Late delivery or
  observation of the suffix accounts for most of the longer capture.

### Where recording blocked the burst

The worker timestamps each frame after decoding it. It then awaits the
lossless recorder **before** checking the bytes or reading the next
frame on that view. In `FrameSink.write` the only suspension before
writing the record is the wait for pipe capacity. If a newer frame
appears earlier in the file, the older frame had to wait at least the
difference between their timestamps. This is ordering across views.
Each Run's bytes and cursor were checked in order.

Scan the trace in file order. For each output frame subtract its timestamp
from the largest timestamp already seen and clamp at zero. Take the
maximum per Run. The table counts Runs where this lower bound exceeded
100 ms, a descriptive threshold. The final columns give the bound for
the Run that finished verification last. Waits across Runs overlap.

| Burst               | Bundle Runs | Candidate Runs | Last verifier, bundle (ms) | Last verifier, candidate (ms) |
| ------------------- | ----------: | -------------: | -------------------------: | ----------------------------: |
| 4,000 normal        |           0 |          2,973 |                      41.18 |                        258.58 |
| 4,000 before faults |           0 |          3,731 |                          0 |                        517.00 |
| 10,000 normal       |       9,659 |              0 |                   2,467.87 |                             0 |

Before the 4,000-Run faults, **3,605 candidate views stalled on the
first frame** for over 100 ms each. That delays reading the second
frame. The recorder therefore contributed to the measured regression.
The same effect hit the bundle harder at 10,000 Runs. These lower
bounds cannot be subtracted from the benchmark score to estimate a
daemon-only rate.

This explanation has limits. Neither mixed arm at 10,000 showed a
measurable inversion over 1 ms. For the normal 2,000 burst, the last
output was observed at 420 ms vs 383 ms. Verification finished within
2 ms of each last observation. Resolving that earlier delay requires
timing the producer, daemon and socket reader separately.

## Why the shared probe took seconds

In the original 10,000-Run normal soak, one loop read 2,500 streams for
90 seconds. It decoded frames, serialized the trace, checked bytes and
scheduled one attached probe per second. A separate process probed
another quiet Run against the same daemon. Both completed all 90 probes on
each build.

Each row decomposes the **one observation at rank 86 of 90** by total
time. Adding unrelated p95 values would mix requests. Times are in ms.
The independent column is a separate distribution.

| Build     | Scheduled to task | Task to socket write | Write to both frames observed | Remaining verification | Shared p95 | Independent p95 |
| --------- | ----------------: | -------------------: | ----------------------------: | ---------------------: | ---------: | --------------: |
| Bundle    |         3,302.035 |                0.322 |                     3,037.871 |                266.468 |  6,606.696 |         226.290 |
| Candidate |         3,320.844 |                0.191 |                     3,523.214 |                165.703 |  7,009.952 |         201.928 |

The candidate scheduled 81 of 90 tasks over a second late. During the
selected probe's initial wait the shared client recorded 61,573 output
frames. Seven independent probes started and finished within the same
7.01-second interval. Three even fit between the shared write and
completion. The independent observer demonstrates continued service
elsewhere. It cannot determine when this particular Run replied.

The shared loop's scheduling delay explains much of the **absolute**
latency. Its difference between the two selected requests is only 19 ms.
Most of the **increase** occurs between write and observation (+485 ms),
partly offset by quicker final verification (−101 ms). The trace has no
server-side send timestamp, so that interval combines runtime service,
transport and the reader's next opportunity to run. The candidate recorded
zero pipe drain time and zero increase in CPU quota throttling during
this case. Neither explains the observed pause.

## How to check the interpretation

1. In each phase divide `verified_new_payload_bytes` by
   `release_to_verified_seconds` for capture and `seconds` for the full
   rate. Compare the per-Run `payload_verified_*` completion records with
   the first and last output frames on each attachment.
2. Rank successful scheduled probes by `end - intended`. Join the selected
   sequence to its input, receipt by command ID and matching output bytes.
   The schedule field `sent` marks task entry. The frame's
   `submitted_monotonic` marks the socket write. Use the later receipt or
   echo observation, then the probe's `end`. Check the independent schedule
   separately.
3. Keep the identical-daemon control. At 10,000 Runs the parent recorded
   15.56 s shared p95, including 12.20 s before task entry. This spread
   with the same executable precludes assigning a stable cost to the SDK
   change. Separating daemon time from client backlog requires paired
   server and reader timestamps and repeated, order-balanced measurements.

## Original campaign coverage

The original scale campaign completed 35 of 56 cells. A frozen build
had three unapplied Stops at 10,000 Runs, leaving 20 cells unstarted.
In the separate public campaign the bundle encountered a live output gap
and a failed reattach during persistent soak. It completed 25 cells,
failed one and left 55 unstarted. Neither failure belongs to the
candidate. Keep any follow-up observations separate by worker and workload
under the [comparison rules](../benchmark-standard.md#routine-comparison-report).

## Candidate public campaign

The separate public campaign for `95e48a6d` ran all 27 cells. **26 passed
and one failed.** The failure occurred during cleanup at 8,192 Runs.
A successful workload snapshot precedes cleanup, so the final cell result
and the campaign exit code take precedence over the progress line.

| Check                                            | Result                                                                                                                            |
| ------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------- |
| Persistent soak at 4,000 Runs                    | All 1,800 inputs had an accepted receipt and a matching echo. All 1,000 producer views matched their expected hashes and cursors. |
| Memory-only burst and mixed output at 8,192 Runs | All 8,192 burst views and 2,048 mixed views matched. Neither phase recorded an output gap.                                        |
| Stop at 8,192 Runs                               | 8,192 completed. The final child census was empty.                                                                                |
| Remove at 8,192 Runs                             | 8,191 completed. One request returned `backend_unavailable`.                                                                      |

For the affected Run, the graceful Stop receipt showed an exited child
and zero attachments. The client submitted Remove 2.731 ms after observing
that receipt. The refusal came from `validate_removable_entry` in
`crates/ctxmux-daemon/src/creation.rs`. In the tested source this message
requires a strong reference beyond the registry's own reference. The
trace cannot identify the holder or establish how long it persisted.
Another 6,938 removals started after the refusal and succeeded.

The candidate completed the persistent probe that failed on the bundle
in the earlier campaign. The two campaigns used separate Pods. That
observation cannot establish a fix or a relative performance result.

Public campaign inventory SHA-256
`651c9d82c7f61d10bcf45f0b884b9c09579b7cddea8071e750343b153f2c9def`.

## Matched fleet follow-up

A separate Linux x64 Pod ran the three missing scenarios once on the
candidate, then once on the bundle. The builds and worker match the
original campaign. Compare builds within each pair. Fixed order and a
single observation per build limit what we can infer about regressions.

Burst and mixed rates show **capture / full phase** in MiB/s. The worker
ran both phases before injecting faults. Probe p95 covers the time from
scheduled start through verification during the soak. PSS measures daemon
memory 30 seconds after cleanup.

| Soak         | Build     |          Burst |         Mixed | Shared p95 (ms) | Independent p95 (ms) | Idle PSS (GiB) |
| ------------ | --------- | -------------: | ------------: | --------------: | -------------------: | -------------: |
| 10,000 fault | Bundle    |  8.800 / 0.380 | 0.586 / 0.047 |       8,613.446 |              247.137 |          3.647 |
| 10,000 fault | Candidate |  8.203 / 0.390 | 0.657 / 0.043 |      15,631.725 |              253.335 |          3.706 |
| 4,000 normal | Bundle    |  9.557 / 1.050 | 0.489 / 0.107 |         981.360 |               50.183 |          8.356 |
| 4,000 normal | Candidate | 14.717 / 1.296 | 0.426 / 0.121 |         967.346 |               49.179 |          8.623 |
| 4,000 fault  | Bundle    | 10.239 / 1.220 | 0.417 / 0.117 |       1,022.859 |               48.121 |          8.507 |
| 4,000 fault  | Candidate | 11.389 / 1.198 | 0.408 / 0.123 |       1,005.139 |               51.891 |          8.674 |

**Throughput at 10,000 Runs.** The candidate saved 2.77 s on burst
setup but spent 0.32 s longer in capture. Half the views saw their last
frame by 3.54 s on the bundle and 3.86 s on the candidate. Both final
verifiers encountered over 2 s of recorder delay by the frame-order
test. Those lower bounds cannot tell us how much of the difference
came from recording.
Mixed capture finished 0.23 s sooner, outweighed by 2.31 s more setup.
The mixed traces showed no frame inversion above 1 ms.

**Shared latency at 10,000 Runs.** At rank 86 of 90 the bundle waited
3,385.845 ms for task entry and took another 5,227.601 ms to finish.
The candidate waited 12,520.605 ms and finished in another 3,111.120 ms.
During that initial wait the shared loop recorded 358,961 output frames
and the independent process completed 13 probes. Across all 90 requests,
scheduling accounted for 89.0% of the increase in **mean** latency.
The trace locates most of that increase before the client submitted
input. It cannot isolate service time inside the daemon.

**Long soaks.** Both 4,000-Run cases sustained 1,000 streams for 1,800 s.
Shared p95 was slightly lower on the candidate in both. Independent p95
rose in the fault case, and the candidate retained more memory after
both cleanups. The 10,000-Run soak lasted only 90 s, so these memory
readings cannot establish a capacity curve.

Each build completed all 3,690 probes on each path. All views matched
their byte hashes and cursors. Both fault scenarios verified the original
target and neighbor processes. Each build stopped and removed all 18,000
Runs on the first attempt, left no children and demonstrated daemon reuse.

Follow-up fleet inventory SHA-256
`9adaae3eb2dd15feca82d7b2f3e61d1f22e490b203a99f5d56bcdeebc3849572`.
