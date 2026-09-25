import type { AttachmentCommandId } from "./generated/AttachmentCommandId.js";
import type { CommandDisposition } from "./generated/CommandDisposition.js";
import type { ControlFailure } from "./generated/ControlFailure.js";
import type { ControlReceipt } from "./generated/ControlReceipt.js";
import type { ErrorCode } from "./generated/ErrorCode.js";
import type { ProtocolError } from "./generated/ProtocolError.js";
import type { CreationFailure } from "./generated/CreationFailure.js";
import type { StorageFailure } from "./generated/StorageFailure.js";
import { MAX_FRAME_BYTES } from "./generated/constants.js";
import type { Response } from "./generated/Response.js";
import type { RunId } from "./generated/RunId.js";
import type { RunInfo } from "./generated/RunInfo.js";
import { CtxmuxInvalidFrameError } from "./validation.js";

export type ByteInput = string | Uint8Array;
export type InputReceipt = Extract<ControlReceipt, { readonly type: "input" }>;
export type ResizeReceipt = Extract<
  ControlReceipt,
  { readonly type: "resize" }
>;
export type StopReceipt = Extract<ControlReceipt, { readonly type: "stop" }>;
export type SignalReceipt = Extract<
  ControlReceipt,
  { readonly type: "signal" }
>;

/** One short-lived control accepted at its named daemon owner boundary. */
export interface ControlAccepted<R> {
  readonly run: RunInfo;
  readonly receipt: R;
}

/** One attachment command accepted with its connection-local correlation ID. */
export interface AttachmentControlAccepted<R extends ControlReceipt> {
  readonly commandId: AttachmentCommandId;
  readonly receipt: R;
}

export class CtxmuxProtocolError extends Error {
  public readonly code: ErrorCode;
  public readonly creationFailure: CreationFailure | undefined;
  public readonly storageFailure: StorageFailure | undefined;

  public constructor(
    code: ErrorCode,
    message: string,
    facts?: Pick<ProtocolError, "creation_failure" | "storage_failure">,
  ) {
    super(message);
    this.name = "CtxmuxProtocolError";
    this.code = code;
    this.creationFailure = facts?.creation_failure;
    this.storageFailure = facts?.storage_failure;
  }
}

/** A control command failed with an explicit retry-safety disposition. */
export class CtxmuxCommandError extends CtxmuxProtocolError {
  public readonly failure: ControlFailure;
  public readonly disposition: CommandDisposition;
  public readonly commandId: AttachmentCommandId | undefined;
  public readonly confirmedInputBytes: number | null;

  public constructor(
    code: ErrorCode,
    message: string,
    disposition: CommandDisposition,
    commandId?: AttachmentCommandId,
    confirmedInputBytes: number | null = null,
    facts?: Pick<ProtocolError, "creation_failure" | "storage_failure">,
  ) {
    super(code, message, facts);
    this.name = "CtxmuxCommandError";
    this.disposition = disposition;
    this.commandId = commandId;
    this.confirmedInputBytes = confirmedInputBytes;
    this.failure = {
      error: { code, message, ...facts },
      disposition,
      confirmed_input_bytes: confirmedInputBytes,
    };
  }
}

export function bytes(input: ByteInput): number[] {
  const encoded =
    typeof input === "string" ? new TextEncoder().encode(input) : input;
  if (encoded.byteLength > MAX_FRAME_BYTES) {
    throw new CtxmuxCommandError(
      "invalid_request",
      `ctxmux input exceeds ${String(MAX_FRAME_BYTES)} raw bytes`,
      "not_applied",
    );
  }
  return Array.from(encoded);
}

export function decodeShortControl<R extends ControlReceipt>(
  expectedRun: RunId,
  response: Response,
  decode: (receipt: ControlReceipt) => R,
  inputBytes: number | null = null,
): ControlAccepted<R> {
  if (response.type === "control_rejected") {
    throw shortCommandError(response.failure, inputBytes);
  }
  if (response.type !== "control_accepted") {
    throw new CtxmuxCommandError(
      "internal",
      `expected correlated control response, received ${response.type}`,
      "unknown",
    );
  }
  if (response.run.id !== expectedRun) {
    throw new CtxmuxCommandError(
      "internal",
      "control response named a different Run",
      "unknown",
    );
  }
  try {
    return { run: response.run, receipt: decode(response.receipt) };
  } catch (error) {
    throw new CtxmuxCommandError("internal", asError(error).message, "unknown");
  }
}

export function decodeReceipt(
  kind: ControlReceipt["type"],
  receipt: ControlReceipt,
  inputBytes: number,
): ControlReceipt {
  switch (kind) {
    case "input":
      return decodeInputReceipt(receipt, inputBytes);
    case "resize":
      return decodeResizeReceipt(receipt);
    case "signal":
      return decodeSignalReceipt(receipt);
    case "stop":
      return decodeStopReceipt(receipt);
  }
}

export function decodeInputReceipt(
  receipt: ControlReceipt,
  expectedBytes: number,
): InputReceipt {
  if (receipt.type !== "input") {
    throw invalidReceipt("input returned another receipt kind");
  }
  if (receipt.range.end_byte - receipt.range.start_byte !== expectedBytes) {
    throw invalidReceipt(
      "input receipt range differs from the command payload",
    );
  }
  return receipt;
}

export function decodeResizeReceipt(receipt: ControlReceipt): ResizeReceipt {
  if (receipt.type !== "resize") {
    throw invalidReceipt("resize returned another receipt kind");
  }
  if (receipt.applied_size.cols === 0 || receipt.applied_size.rows === 0) {
    throw invalidReceipt("resize receipt reported a zero applied dimension");
  }
  return receipt;
}

export function decodeStopReceipt(receipt: ControlReceipt): StopReceipt {
  if (receipt.type !== "stop") {
    throw invalidReceipt("stop returned another receipt kind");
  }
  return receipt;
}

export function decodeSignalReceipt(receipt: ControlReceipt): SignalReceipt {
  if (receipt.type !== "signal") {
    throw invalidReceipt("signal returned another receipt kind");
  }
  return receipt;
}

function invalidReceipt(expected: string): CtxmuxInvalidFrameError {
  return new CtxmuxInvalidFrameError("$frame.response.receipt", expected);
}

export function shortCommandError(
  failure: ControlFailure,
  inputBytes: number | null,
): CtxmuxCommandError {
  try {
    return decodeRejection(failure, inputBytes);
  } catch (error) {
    return new CtxmuxCommandError(
      "internal",
      asError(error).message,
      "unknown",
    );
  }
}

export function decodeRejection(
  failure: ControlFailure,
  inputBytes: number | null,
  commandId?: AttachmentCommandId,
): CtxmuxCommandError {
  const confirmed = failure.confirmed_input_bytes;
  if (confirmed !== null && (inputBytes === null || confirmed > inputBytes)) {
    const field = commandId === undefined ? "response" : "outcome";
    throw new CtxmuxInvalidFrameError(
      `$frame.${field}.failure.confirmed_input_bytes`,
      "a confirmed prefix of the original Input",
    );
  }
  return new CtxmuxCommandError(
    failure.error.code,
    failure.error.message,
    failure.disposition,
    commandId,
    failure.confirmed_input_bytes,
    failure.error,
  );
}

export function protocolError(error: ProtocolError): CtxmuxProtocolError {
  return new CtxmuxProtocolError(error.code, error.message, error);
}

export function asError(error: unknown): Error {
  return error instanceof Error ? error : new Error(String(error));
}
