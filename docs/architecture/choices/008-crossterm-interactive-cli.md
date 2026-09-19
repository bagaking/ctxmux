# 008 — `crossterm` interactive CLI

- Status: accepted
- Scope: operator-facing attach, raw mode, resize, and detach UX

## Context

The CLI is both a real client and the simplest proof of tmux-like attach and detach behavior. Interactive input needs raw terminal mode, window-size propagation, lossless prefix handling, and reliable restoration when the attachment ends.

## Decision

When stdout is a terminal, `ctxmux attach` requests the public
daemon-owned terminal checkpoint and its ordered original byte/resize tail.
The CLI restores that seed only when the physical terminal can represent the
declared source and restore geometry. Otherwise it opens a raw view with an
explicit warning that prior terminal state is unverified. The CLI enables raw
mode with a drop guard, reads input on one blocking thread, observes `SIGWINCH`,
and selects between input, resize, and live Run events. `Ctrl-b d` detaches.
Other `Ctrl-b` combinations count as ordinary input. Live output after the
initial paint remains raw passthrough.

Attach writes original bytes when stdout is piped or redirected. With a
terminal on stdout it presents retained terminal state, even for an exited
Run. Raw input mode requires terminal stdin, terminal stdout, and a live Run.

The CLI keeps one request in flight. Its local queue has room for sixteen
1,024-byte terminal reads plus one held prefix byte per read (16,400 bytes).
A short read consumes only the space it uses. When the next read cannot fit,
the reader waits up to 250 ms for space. This limits the delay before the
reader can check for a local detach while a Run is stalled. If the queue
still cannot fit the read, the CLI reports saturation and rejects the excess
and all subsequent data in that view. This keeps later input from overtaking
missing bytes. Detach and reattach to resume input.

## Quality attributes and invariants

- Raw mode is restored on ordinary Rust error and return paths after the guard is created.
- The detach prefix is not forwarded to the child.
- A split prefix sequence across reads has the same meaning as one read.
- Zero-sized terminal reports retain the Run's previous valid size.
- With no unsettled input, detach waits for the daemon acknowledgement.
  Otherwise the local view closes and separately reports any unconfirmed
  request, queued bytes that were never sent, and bytes rejected locally.
  An unconfirmed request must never be replayed automatically.

## Alternatives

- Cooked-mode input cannot faithfully drive shells and TUIs.
- The original CLI-local emulator reconstructed an evicted byte suffix without
  source-state provenance and duplicated the runtime's derived-state owner.
  The optional daemon checkpoint now owns that provenance. `OutputLog` still
  retains original bytes; a failed derived view cannot replace raw replay or
  claim that those bytes were lost.
- Reusing tmux for the native path would avoid proving ctxmux's own client boundary.

## Known constraints

A checked-in controlling-PTY test covers raw-mode entry, input, `SIGWINCH`
resize propagation, acknowledged detach, exact terminal restoration for that
ordinary detach path, and survival of the same daemon-owned Run PID.
Signal-driven process termination, daemon loss, and unwind remain broader
restoration cases. The background stdin thread cannot be cancelled cleanly and
may remain blocked until process exit. Output backpressure blocks the
interactive loop while stdout is written.

On `Gap`, the CLI reports the daemon's output head and the cause. With Raw
stdout it also reports the cursor immediately after the bytes it has flushed,
and shows how to request the retained suffix from the same Runtime. The
cursor is an output boundary, not a durability claim for the destination.
With terminal stdout the recovery action is to open a fresh view.
On `ObservationDiscontinuity`, it exits nonzero with a distinct diagnostic:
byte replay cannot reconstruct the missing non-output semantics. The raw-mode
guard still owns ordinary terminal restoration on that error path.

### Saved-cursor resize safety

The local `vt100` 0.15.2 patch bounds the active restored row to the current
viewport, preserving the hidden saved row for later growth. Only a width change
clips the saved column; height-only resize preserves a saved pending-wrap
column. Public-parser tests cover normal and alternate buffers, shrink/grow,
restore while small, origin mode, pen state and byte fragmentation.

Two pinned public terminal consumers agree on ten of thirteen finite source
projections. Three pre-existing saved pending-wrap differences remain explicit:
the parser preserves the final character and wraps the next write, while these
consumers overwrite that final character on restore. This patch preserves the
existing parser contract; it does not qualify full terminal equivalence.

The CLI consumes the daemon checkpoint through the same public client API as
other consumers. The parser regressions exercise the library's owning geometry
contract; real-PTY CLI tests prove raw I/O, detach, checkpoint consumption,
terminal restoration and child survival. They do not prove Native owner
containment or the cause of the P0 incident. Dependency provenance and exact
patch scope live in `third_party/vt100/CTXMUX-PROVENANCE.json`.

## Wrong-case corpus

- `CLI-01` (`h01`, `h02`): raw mode is process-external state. A real macOS PTY fixture attempt restored stable settings but changed transient `PENDIN`; the case remains inactive until the project chooses a direct termios owner or a reviewed normalization policy. `SIGKILL` and abort still cannot be promised away by a drop guard.
- `CLI-02` (`h02`): cleanup must restore the user's meaningful prior termios state, not guessed defaults such as `stty sane`. “Byte-identical” is not yet a valid oracle on macOS because the driver can change transient `PENDIN` during raw-to-canonical restoration.
- `CLI-03` (`h03`): prefix meaning must be independent of read partitioning and EOF must not strand a trailing prefix. Full tmux key-table semantics remain outside the current promise.

`RawModeGuard` should already protect ordinary errors and unwinding. Real-PTY fixtures verify that behavior; they do not justify an impossible universal restoration claim after non-catchable termination.

## Fixture mapping

- Covered now: prefix router, trailing prefix, non-detach forwarding, and zero-size fallback.
- Covered now: checked-in controlling-PTY attach, raw input, `SIGWINCH` resize,
  `Ctrl-b d`, terminal restoration, surviving Run identity, and current-screen
  reconstruction that drops erased CSI history.
- Future: restoration across daemon loss, recoverable errors, unwind, and the
  reviewed transient-termios policy.
- Future: raw restoration on signals after the catchable-signal policy is defined.
- Covered: exhaustive split-prefix, trailing-prefix, unknown sequence, and detach-byte suppression.
- Candidate: resize propagation under repeated `SIGWINCH` and slow stdout.

## Open questions

- Which signals must be handled explicitly to restore terminal state?
- Should stdin be integrated through async file descriptors on supported Unix systems?
- What read-only and multi-attacher terminal-ownership modes are required?

## Repository evidence

- `crates/ctxmux/src/main.rs`: `attach`, `PrefixRouter`, `RawModeGuard`
- `crates/ctxmux-client/src/terminal_seed.rs`: public terminal-seed consumption
- `crates/ctxmux-daemon/src/terminal_checkpoint.rs`: optional derived-state owner
- `crates/ctxmux/tests/interactive_attach.rs`
- `crates/ctxmux-client/src/lib.rs`: `Attachment::detach`
- `Cargo.toml`: `crossterm`, `vt100`

## Ordinary command output

CLI listing and command responses use fallible stdout writes. Closing the
consumer's pipe ends rendering cleanly and returns through ordinary stack
unwinding; it does not panic, exit past terminal guards, or stop a Run. List rows
retain their complete tab-separated public fields. Other output write errors
remain explicit command failures. A public real-Run regression closes the
listing pipe before the first write and checks successful CLI exit, no error
output, and unchanged running PID; a unit counterexample preserves non-pipe
write failures. Attach byte-stream write failures keep their existing explicit
error behavior.
