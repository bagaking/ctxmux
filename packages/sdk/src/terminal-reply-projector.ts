import type { RunEvent } from "./generated/RunEvent.js";

export type { TerminalReplyProjection } from "./generated/TerminalReplyProjection.js";

/** One classified live output event accepted by the projector. */
export type TerminalReplyOutput = Extract<RunEvent, { type: "output" }>;

const ESC = 0x1b;
const CAN = 0x18;

/** Apply validated live edits only. Reset at an inert replay boundary. */
export class TerminalReplyProjector {
  #through: number | undefined;
  reset(): void {
    this.#through = undefined;
  }

  /** A gap or unclassified output requires restoring the view with effects disabled. */
  apply(
    event: TerminalReplyOutput,
  ): { data: Uint8Array; throughByte: number } | null {
    const {
      chunk,
      terminal_query_end_bytes: csi,
      terminal_reply_projection: edits,
    } = event;
    const { start_byte: start, end_byte: throughByte, data } = chunk;
    if (
      csi === undefined ||
      (this.#through !== undefined && this.#through !== start)
    )
      return null;
    this.#through = throughByte;
    if (!edits && !csi.length) return { data, throughByte };
    const cancels = edits?.cancel_bytes ?? [];
    const result = new Uint8Array(data.length + cancels.length);
    let written = 0,
      query = 0,
      string = 0;
    for (let pos = start; pos < throughByte; pos++) {
      const byte = data[pos - start]!;
      if (cancels[string] === pos) {
        result[written++] = CAN;
        if (byte === ESC) result[written++] = ESC;
        string++;
      } else if (csi[query] === pos + 1) {
        result[written++] = CAN;
        query++;
      } else result[written++] = byte;
    }
    return { data: result.subarray(0, written), throughByte };
  }
}
