# ctxmux complete-boundary query

Pinned vte 0.11.1, Apache-2.0 OR MIT. Original file hashes and the published
registry checksum are in `CTXMUX-PROVENANCE.json`; the original licenses are
kept alongside the source.

`Parser::is_ground()` returns true only
for the library's Ground state, so unfinished control strings and the actual
out-of-band UTF-8 state cannot be discarded by a state-only checkpoint. Parser
state/carry remains owned by VTE. `advance_tracking_carry` reports how the
actual transition contributes to the one unfinished lexical prefix used by a
physical Basic VT presentation. An ESC leaving OSC or DCS replaces the old
physical carry because emulators may already have acted on that string.
Executed controls and completed sequences are already represented in the
model. Ignored or unrecognized lexical states do not assert exact carry.
The ordinary `advance` path does not track carry.

The OSC dispatch callback runs at BEL or at the second byte of the 7-bit
string terminator. CAN, SUB, and an ESC that begins a different control do
not complete the command. The optional `osc_escape` callback supplies only
the earlier presentation boundary, which vt100 uses to maintain title state
for physical replay. Input-producing consumers use `osc_dispatch` only.

The optional Serde codec borrows the live VTE lexical state at any output
cut. A complete cut encodes a fresh ground decoder. An unfinished cut keeps
the original state machine buffers and reconstructs UTF-8 only from its
incomplete code point. Restoration does not dispatch prior bytes or produce
terminal replies. The caller restores the screen at the same cut. The Basic VT
presentation carry continues to serve physical emulators and has no role in
Native decoder recovery.
