import {
  asError,
  commandError,
  CtxmuxCommandError,
  decodeReceipt,
  type AttachmentControlAccepted,
} from "./control.js";
import type { AttachmentCommandId } from "./generated/AttachmentCommandId.js";
import type { ClientFrame } from "./generated/ClientFrame.js";
import type { ControlReceipt } from "./generated/ControlReceipt.js";
import type { ErrorCode } from "./generated/ErrorCode.js";
import type { ServerFrame } from "./generated/ServerFrame.js";
import { MAX_FRAME_BYTES } from "./generated/constants.js";
import { encodeJsonLine } from "./wire.js";
import { CtxmuxInvalidFrameError } from "./validation.js";

export interface CommandWire {
  send(value: unknown): Promise<void>;
  sendEncoded(payload: string): Promise<void>;
  receive(): Promise<unknown>;
  close(): void;
}
const MAX_ATTACHMENT_COMMAND_ID = 0xffff_ffff;
// Preserve the existing per-connection envelope/raw-byte windows. Attachments
// reserve half the slots for other controls; input-only wires use all 64.
const MAX_PENDING_COMMANDS = 64;
const MAX_PENDING_INPUT_BYTES = MAX_FRAME_BYTES;

/** Existing per-connection receipt owner, shared by attachments and input-only wires. */
export class PendingCommands {
  readonly #pending = new Map<AttachmentCommandId, PendingCommand>();
  #nextCommandId: AttachmentCommandId | undefined = 1;
  #pendingInputCommands = 0;
  #pendingInputBytes = 0;
  #pendingDrainedResolve: (() => void) | undefined;
  #closed = false;
  readonly #changed = new Set<() => void>();
  readonly #wire: CommandWire;
  readonly #fail: (error: Error, code: ErrorCode) => void;
  readonly #inputSlots: number;
  public constructor(
    wire: CommandWire,
    fail: (error: Error, code: ErrorCode) => void,
    inputSlots: 32 | 64,
  ) {
    this.#wire = wire;
    this.#fail = fail;
    this.#inputSlots = inputSlots;
  }
  public get size(): number {
    return this.#pending.size;
  }
  public issue<R extends ControlReceipt>(
    kind: R["type"],
    inputBytes: number,
    frame: (commandId: AttachmentCommandId) => ClientFrame,
  ): Promise<AttachmentControlAccepted<R>> {
    if (this.#closed)
      return Promise.reject(this.#notApplied("input channel is closed"));
    if (this.#nextCommandId === undefined) {
      return Promise.reject(
        this.#notApplied(
          "connection command IDs are exhausted",
          "invalid_request",
        ),
      );
    }
    const localLimit = this.#admissionLimit(kind, inputBytes);
    if (localLimit !== undefined) {
      return Promise.reject(
        new CtxmuxCommandError(
          "control_backpressure",
          `attachment command rejected by local ${localLimit} bound`,
          "not_applied",
        ),
      );
    }

    const commandId = this.#nextCommandId;
    let encodedFrame: string;
    try {
      encodedFrame = encodeJsonLine(frame(commandId));
    } catch (error) {
      return Promise.reject(
        new CtxmuxCommandError(
          "invalid_request",
          asError(error).message,
          "not_applied",
        ),
      );
    }
    this.#nextCommandId =
      commandId === MAX_ATTACHMENT_COMMAND_ID ? undefined : commandId + 1;
    const promise = new Promise<AttachmentControlAccepted<R>>(
      (resolve, reject) => {
        this.#pending.set(commandId, {
          kind,
          inputBytes,
          resolve: (receipt) => resolve({ commandId, receipt: receipt as R }),
          reject,
        });
      },
    );
    if (kind === "input") {
      this.#pendingInputCommands += 1;
      this.#pendingInputBytes += inputBytes;
    }
    void this.#sendCommand(encodedFrame);
    return promise;
  }

  #admissionLimit(
    kind: ControlReceipt["type"],
    inputBytes: number,
  ): string | undefined {
    if (this.#pending.size >= MAX_PENDING_COMMANDS) {
      return "total pending commands";
    }
    if (kind === "input" && this.#pendingInputCommands >= this.#inputSlots) {
      return "pending input commands";
    }
    if (
      kind === "input" &&
      inputBytes > MAX_PENDING_INPUT_BYTES - this.#pendingInputBytes
    ) {
      return "pending input bytes";
    }
    return undefined;
  }

  async #sendCommand(encodedFrame: string): Promise<void> {
    try {
      await this.#wire.sendEncoded(encodedFrame);
    } catch (error) {
      this.#fail(asError(error), "io");
    }
  }

  public settle(
    commandId: AttachmentCommandId,
    outcome: Extract<
      ServerFrame,
      { readonly type: "command_result" }
    >["outcome"],
  ): boolean {
    const pending = this.#pending.get(commandId);
    if (pending === undefined) {
      this.#protocolViolation(
        "command result ID is unknown or already completed",
        "$frame.command_result.command_id",
      );
      return false;
    }
    if (outcome.type === "rejected") {
      this.#removePending(commandId, pending);
      pending.reject(commandError(outcome.failure, commandId));
      return true;
    }
    let receipt: ControlReceipt;
    try {
      receipt = decodeReceipt(
        pending.kind,
        outcome.receipt,
        pending.inputBytes,
      );
    } catch (error) {
      this.#protocolViolation(asError(error).message, "$frame.command_result");
      return false;
    }
    this.#removePending(commandId, pending);
    pending.resolve(receipt);
    return true;
  }

  #removePending(
    commandId: AttachmentCommandId,
    pending: PendingCommand,
  ): void {
    this.#pending.delete(commandId);
    if (pending.kind === "input") {
      this.#pendingInputCommands -= 1;
      this.#pendingInputBytes -= pending.inputBytes;
    }
    this.#notify();
    if (this.#pending.size === 0) {
      this.#pendingDrainedResolve?.();
      this.#pendingDrainedResolve = undefined;
    }
  }

  public drained(): Promise<void> {
    if (this.#pending.size === 0) {
      return Promise.resolve();
    }
    return new Promise((resolve) => {
      this.#pendingDrainedResolve = resolve;
    });
  }

  public close(message: string, code: ErrorCode): void {
    if (this.#closed) return;
    this.#closed = true;
    const pending = [...this.#pending.entries()];
    this.#pending.clear();
    this.#pendingInputCommands = 0;
    this.#pendingInputBytes = 0;
    this.#pendingDrainedResolve?.();
    this.#pendingDrainedResolve = undefined;
    this.#notify();
    for (const [commandId, command] of pending) {
      command.reject(
        new CtxmuxCommandError(code, message, "unknown", commandId),
      );
    }
  }

  /** Capacity observation only: no payload ownership, queue, reservation or replay. */
  public waitWritable(byteLength: number, signal?: AbortSignal): Promise<void> {
    if (!Number.isSafeInteger(byteLength) || byteLength < 0) {
      return Promise.reject(
        this.#notApplied(
          "byteLength must be a nonnegative safe integer",
          "invalid_request",
        ),
      );
    }
    return new Promise<void>((resolve, reject) => {
      const cleanup = () => {
        this.#changed.delete(check);
        signal?.removeEventListener("abort", check);
      };
      const check = () => {
        let error: Error | undefined;
        if (this.#closed) error = this.#notApplied("input channel is closed");
        else if (signal?.aborted)
          error = this.#notApplied("input capacity wait was aborted");
        else if (this.#nextCommandId === undefined)
          error = this.#notApplied("input command IDs are exhausted");
        else {
          // Input is a JSON number array. Length alone proves only its shortest
          // possible encoding; actual values still pass encodeJsonLine in issue.
          const envelope = JSON.stringify({
            type: "input",
            command_id: this.#nextCommandId,
            data: [],
          }).length;
          const minimumFrame =
            envelope + (byteLength === 0 ? 0 : 2 * byteLength - 1);
          if (
            byteLength > MAX_PENDING_INPUT_BYTES ||
            minimumFrame > MAX_FRAME_BYTES
          )
            error = this.#notApplied(
              "input length cannot fit a protocol frame",
              "invalid_request",
            );
        }
        if (error !== undefined) {
          cleanup();
          reject(error);
        } else if (this.#admissionLimit("input", byteLength) === undefined) {
          cleanup();
          resolve();
        }
      };
      // Subscribe before checking: removePending and close are the wake edges.
      this.#changed.add(check);
      signal?.addEventListener("abort", check, { once: true });
      check();
    });
  }
  #notify(): void {
    for (const listener of this.#changed) listener();
  }
  #notApplied(message: string, code: ErrorCode = "io"): CtxmuxCommandError {
    return new CtxmuxCommandError(code, message, "not_applied");
  }
  #protocolViolation(message: string, path: string): void {
    this.#fail(new CtxmuxInvalidFrameError(path, message), "internal");
  }
}

interface PendingCommand {
  readonly kind: ControlReceipt["type"];
  readonly inputBytes: number;
  readonly resolve: (receipt: ControlReceipt) => void;
  readonly reject: (error: Error) => void;
}
