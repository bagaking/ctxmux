import { randomUUID } from "node:crypto";
import { protocolError } from "./control.js";
import type { ClientFrame } from "./generated/ClientFrame.js";
import type { ClipboardAction } from "./generated/ClipboardAction.js";
import type { ClipboardKey } from "./generated/ClipboardKey.js";
import type { ClipboardOutcome } from "./generated/ClipboardOutcome.js";
import type { ClipboardRange } from "./generated/ClipboardRange.js";
import type { RunId } from "./generated/RunId.js";
import { validateServerFrame } from "./validation.js";
import type { JsonLinesConnection } from "./wire.js";

/** Create one private credential. Retain it in the host outside display state. */
export function clipboardKey(): ClipboardKey {
  return randomUUID();
}

/** The host owns the authorization decision and any actual clipboard I/O. */
export class ClipboardChannel {
  readonly #wire: JsonLinesConnection;
  public readonly runId: RunId;
  public readonly throughByte: number;
  #pending: ClipboardRange | undefined;
  #busy = false;
  #through: number;

  /** @internal Open with CtxmuxClient.openClipboard. */
  public constructor(
    wire: JsonLinesConnection,
    runId: RunId,
    throughByte: number,
  ) {
    this.#wire = wire;
    this.runId = runId;
    this.throughByte = throughByte;
    this.#through = throughByte;
  }

  public async next(): Promise<ClipboardAction> {
    if (this.#busy || this.#pending !== undefined)
      throw new Error(
        "settle the original clipboard action before reading another",
      );
    this.#busy = true;
    try {
      const frame = validateServerFrame(await this.#wire.receive());
      if (frame.type === "error") throw protocolError(frame.error);
      if (
        frame.type !== "clipboard_action" ||
        frame.action.range.start_byte < this.#through
      )
        throw new Error("expected a new live clipboard action");
      this.#pending = { ...frame.action.range };
      return frame.action;
    } catch (error) {
      this.close();
      throw error;
    } finally {
      this.#busy = false;
    }
  }

  public async settle(outcome: ClipboardOutcome): Promise<void> {
    const range = this.#pending;
    if (this.#busy || range === undefined)
      throw new Error("no original clipboard action to settle");
    this.#busy = true;
    try {
      await this.#wire.send({
        type: "clipboard_disposition",
        range,
        outcome,
      } satisfies ClientFrame);
      const frame = validateServerFrame(await this.#wire.receive());
      if (frame.type === "error") throw protocolError(frame.error);
      if (
        frame.type !== "clipboard_settled" ||
        frame.outcome !== outcome ||
        frame.range.start_byte !== range.start_byte ||
        frame.range.end_byte !== range.end_byte
      )
        throw new Error(
          "expected the disposition of the original clipboard action",
        );
      this.#through = range.end_byte;
      this.#pending = undefined;
    } catch (error) {
      this.close();
      throw error;
    } finally {
      this.#busy = false;
    }
  }

  /** Closing leaves an unresolved claim unknown. Reopening never replays it. */
  public close(): void {
    this.#wire.close();
  }
}
