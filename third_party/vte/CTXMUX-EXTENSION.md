# ctxmux complete-boundary query

Pinned vte 0.11.1, Apache-2.0 OR MIT. Original file hashes and the published
registry checksum are in `CTXMUX-PROVENANCE.json`; the original licenses are
kept alongside the source.

`Parser::is_ground()` returns true only
for the library's Ground state, so unfinished control strings and the actual
out-of-band UTF-8 state cannot be discarded by a state-only checkpoint. Parser
state/carry remains owned by VTE. `advance_tracking_carry` reports how the
actual transition contributes to the one unfinished lexical prefix used by a
physical Basic VT presentation. A terminating ESC replaces the old OSC or DCS
carry. Executed controls and completed sequences are already represented in
the model. Ignored or unrecognized lexical states do not assert exact carry.
The ordinary `advance` path does not track carry.
