import {
  asError,
  bytes,
  CtxmuxCommandError,
  protocolError,
  type AttachmentControlAccepted,
  type ByteInput,
  type InputReceipt,
} from "./control.js";
import type { RunInfo } from "./generated/RunInfo.js";
import type { RuntimeIdentity } from "./generated/RuntimeIdentity.js";
import type { ErrorCode } from "./generated/ErrorCode.js";
import { PendingCommands, type CommandWire } from "./pending-commands.js";
import { CtxmuxInvalidFrameError, validateServerFrame } from "./validation.js";

/** An exact Run's ordered Input connection, independent of output views. */
export class InputChannel {
  readonly #wire: CommandWire;
  readonly #commands: PendingCommands;
  readonly #snapshot: RunInfo;
  readonly #runtime: RuntimeIdentity;
  #ended = false;
  readonly #resolveClosed: () => void;
  /** Resolves on local close, terminal retirement or transport failure. Pending
   * input results retain their own accepted/rejected/unknown outcome. */
  public readonly closed: Promise<void>;

  /** @internal Construct only after the same wire's Hello and exact opening. */
  public constructor(
    wire: CommandWire,
    snapshot: RunInfo,
    runtime: RuntimeIdentity,
  ) {
    this.#wire = wire;
    this.#snapshot = structuredClone(snapshot);
    this.#runtime = structuredClone(runtime);
    this.#commands = new PendingCommands(
      wire,
      (error, code) => this.#end(error, code),
      64,
    );
    const closed = Promise.withResolvers<void>();
    this.closed = closed.promise;
    this.#resolveClosed = () => closed.resolve();
    void this.#receive();
  }
  /** A detached copy; caller edits never change this connection's target facts. */
  public get snapshot(): RunInfo {
    return structuredClone(this.#snapshot);
  }
  /** The identity from this connection's original Hello, returned as a copy. */
  public get runtime(): RuntimeIdentity {
    return structuredClone(this.#runtime);
  }

  /** Observe current local capacity without retaining or reserving a payload. */
  public waitWritable(byteLength: number, signal?: AbortSignal): Promise<void> {
    return this.#commands.waitWritable(byteLength, signal);
  }

  /** Synchronously dispatch into the existing socket write owner, then await
   * only this command's original result. No implicit wait, queue or replay. */
  public input(
    data: ByteInput,
  ): Promise<AttachmentControlAccepted<InputReceipt>> {
    if (this.#ended)
      return Promise.reject(
        new CtxmuxCommandError("io", "input channel is closed", "not_applied"),
      );
    let payload: number[];
    try {
      payload = bytes(data);
    } catch (error) {
      return Promise.reject(error);
    }
    return this.#commands.issue<InputReceipt>(
      "input",
      payload.length,
      (commandId) => ({ type: "input", command_id: commandId, data: payload }),
    );
  }
  /** Close this input connection; the Run and already admitted writes remain. */
  public close(): void {
    this.#end(new Error("input channel closed locally"), "io");
  }

  async #receive(): Promise<void> {
    try {
      while (!this.#ended) {
        const frame = validateServerFrame(await this.#wire.receive());
        if (frame.type === "command_result") {
          if (!this.#commands.settle(frame.command_id, frame.outcome)) return;
        } else if (frame.type === "error") {
          this.#end(protocolError(frame.error), frame.error.code);
          return;
        } else {
          this.#end(
            new CtxmuxInvalidFrameError(
              "$frame.type",
              "expected an input command result",
            ),
            "internal",
          );
          return;
        }
      }
    } catch (error) {
      this.#end(
        asError(error),
        error instanceof CtxmuxInvalidFrameError || error instanceof SyntaxError
          ? "internal"
          : "io",
      );
    }
  }
  #end(error: Error, code: ErrorCode): void {
    if (this.#ended) return;
    this.#ended = true;
    this.#commands.close(error.message, code);
    this.#wire.close();
    this.#resolveClosed();
  }
}
