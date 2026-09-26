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
for physical replay. `advance_tracking_strings` observes the same complete dispatch
with the absolute half-open range of the original contiguous live bytes. Its
caller clears `LiveOrigin` before consuming history. The callback borrows the
payload. An ignored control in the payload, or data lost to the parser's OSC
buffer or parameter count, prevents a live range. Ordinary OSC dispatch
continues to support the screen's existing presentation behavior. The default
`no_std` build uses the 1,024-byte OSC data buffer, excluding separators. The
`std` build uses its existing `Vec`. The live tracker adds only byte coordinates.
Raw C1 OSC and ST do not open or terminate a tracked command.
The same live entry point observes the exact seven-bit DECRQSS SGR string.
The DCS hook's exit on ESC alone does not establish completion. The live
origin must reach the backslash through the original VTE transitions before
the action can be emitted. The tracker stores one additional byte coordinate
and retains no DCS payload.

The optional Serde codec borrows the VTE lexical state at any output cut. A
complete cut encodes a fresh ground decoder. An unfinished cut keeps the
original state machine buffers and reconstructs UTF-8 only from its incomplete
code point. The original live owner can separately transfer string provenance at
the same acknowledged output cut. The restore path checks the source range
against the retained decoder state. Lexical restore alone transfers no live
provenance. Neither restore path dispatches prior bytes. The caller restores
the screen at the same cut. Basic VT presentation carry serves physical
emulators independently of Native decoder recovery.
