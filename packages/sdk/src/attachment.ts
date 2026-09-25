import { randomUUID } from "node:crypto";
import {
  asError,
  bytes,
  CtxmuxCommandError,
  protocolError,
  type AttachmentControlAccepted,
  type ByteInput,
  type InputReceipt,
  type ResizeReceipt,
  type SignalReceipt,
  type StopReceipt,
} from "./control.js";
import { MAX_FRAME_BYTES } from "./generated/constants.js";
import type { AttachedSnapshot } from "./generated/AttachedSnapshot.js";
import type { AttachmentCommandId } from "./generated/AttachmentCommandId.js";
import type { ClientFrame } from "./generated/ClientFrame.js";
import type { ErrorCode } from "./generated/ErrorCode.js";
import type { RunEvent } from "./generated/RunEvent.js";
import type { RunId } from "./generated/RunId.js";
import type { RuntimeIdentity } from "./generated/RuntimeIdentity.js";
import type { ServerFrame } from "./generated/ServerFrame.js";
import type { TerminalSize } from "./generated/TerminalSize.js";
import {
  encodeRecoverableStop,
  type RecoverableStopOperation,
} from "./stop-operation.js";
import { CtxmuxInvalidFrameError, validateServerFrame } from "./validation.js";
import { WireClosedError } from "./wire.js";
import { PendingCommands, type CommandWire } from "./pending-commands.js";
import {
  emptyGapCauses,
  unionGapCauses,
  type AttachmentEvent,
  type AttachmentGapEvent,
  type AttachmentGapLocalPressure,
} from "./gap-observation.js";

/** Per-attachment retained logical representation, not V8 heap/RSS. Binary
 * payload and UTF-8 JSON metadata have independent windows. Defaults derive
 * from the admitted protocol payload unit, not an event population requirement.
 * Transient decoding, engine headers/backing stores, and caller-owned returned
 * events are outside this accounting and require independent cost measurement.
 */
export interface AttachmentViewResources {
  readonly payloadBytes?: number;
  readonly envelopeBytes?: number;
}
export interface AttachmentViewResourcePolicy {
  readonly payloadBytes: number;
  readonly envelopeBytes: number;
}
/** @internal Validate and snapshot the caller's operating policy. */
export function attachmentViewResourcePolicy(
  resources: AttachmentViewResources = {},
): AttachmentViewResourcePolicy {
  const payloadBytes = resources.payloadBytes ?? MAX_FRAME_BYTES;
  const envelopeBytes = resources.envelopeBytes ?? MAX_FRAME_BYTES;
  for (const [name, value] of Object.entries({ payloadBytes, envelopeBytes })) {
    if (!Number.isSafeInteger(value) || value < 0)
      throw new TypeError(`${name} must be a nonnegative safe integer`);
  }
  return Object.freeze({ payloadBytes, envelopeBytes });
}
/** Local view loss; the Run and admitted results remain live. Drain the retained
 * prefix, detach and reattach for a fresh view. Missing metadata is not replayable.
 * One bounded out-of-budget error cell reports an exhausted view budget.
 */
export class CtxmuxAttachmentObservationUnavailableError extends Error {
  public readonly recovery = "detach_and_reattach";
  #lostEvents = 0;
  #lostOutputBytes = 0;
  #lossCountersSaturated = false;
  public readonly runId: RunId;
  public readonly resource: "envelope_bytes" | "payload_bytes";
  public readonly budgets: AttachmentViewResourcePolicy;
  public readonly retainedPayloadBytes: number;
  public readonly retainedEnvelopeBytes: number;
  public constructor(
    runId: RunId,
    resource: "envelope_bytes" | "payload_bytes",
    budgets: AttachmentViewResourcePolicy,
    retainedPayloadBytes: number,
    retainedEnvelopeBytes: number,
  ) {
    super(
      `attachment observation unavailable: local ${resource} budget exhausted; detach and reattach`,
    );
    this.name = "CtxmuxAttachmentObservationUnavailableError";
    this.runId = runId;
    this.resource = resource;
    this.budgets = budgets;
    this.retainedPayloadBytes = retainedPayloadBytes;
    this.retainedEnvelopeBytes = retainedEnvelopeBytes;
  }
  public get lostEvents(): number {
    return this.#lostEvents;
  }
  public get lostOutputBytes(): number {
    return this.#lostOutputBytes;
  }
  public get lossCountersSaturated(): boolean {
    return this.#lossCountersSaturated;
  }
  /** @internal Counts known discarded decoded bytes; saturation stays explicit. */
  public recordDrop(event: RunEvent): void {
    const n = event.type === "output" ? event.chunk.data.length : 0;
    if (
      this.#lostEvents === Number.MAX_SAFE_INTEGER ||
      n > Number.MAX_SAFE_INTEGER - this.#lostOutputBytes
    )
      this.#lossCountersSaturated = true;
    this.#lostEvents = Math.min(Number.MAX_SAFE_INTEGER, this.#lostEvents + 1);
    this.#lostOutputBytes = Math.min(
      Number.MAX_SAFE_INTEGER,
      this.#lostOutputBytes + n,
    );
  }
}

const runEventSources = new WeakMap<object, RunId>();

/** @internal Bind one event to the Attachment owner used by Integration tests. */
export function rememberRunEventSource(event: RunEvent, runId: RunId): void {
  runEventSources.set(event, runId);
  if (event.type === "output") {
    runEventSources.set(event.chunk, runId);
  }
}

/** @internal Source identity retained by the Attachment that owned an event. */
export function runEventSource(event: RunEvent): RunId | undefined {
  return (
    runEventSources.get(event) ??
    (event.type === "output" ? runEventSources.get(event.chunk) : undefined)
  );
}

/** Live TypeScript attachment to one daemon-owned Run. */
export class Attachment {
  readonly #wire: CommandWire;
  readonly #commands: PendingCommands;
  readonly #events: (QueuedEvent | undefined)[] = [];
  #eventHead = 0;
  readonly #viewResources: AttachmentViewResourcePolicy;
  #viewError: CtxmuxAttachmentObservationUnavailableError | undefined;
  #queuedEnvelopeBytes = 0;
  #payloadHighWaterBytes = 0;
  #envelopeHighWaterBytes = 0;
  #receivedOutputHeadByte: number | null;
  #deliveredThroughByte: number | null;
  #recoveryAfterByte: number;
  readonly #requestedAfterByte: number;
  #continuityLost = false;
  readonly #attachmentId = randomUUID();
  readonly #runId: RunId;
  readonly #runtime: Pick<
    RuntimeIdentity,
    "runtimeId" | "daemonInstanceId"
  > | null;
  #state: AttachmentState = "open";
  #queuedEventBytes = 0;
  #eventWaiter: EventWaiter | undefined;
  #pendingOutputGap: QueuedEvent | undefined;
  #terminalEvent: QueuedEvent | undefined;
  #observationEnd: "terminal" | "discontinuity" | undefined;
  #eventStreamEnded = false;
  #eventError: Error | undefined;
  #detachAcknowledgementResolve: (() => void) | undefined;
  #detachAcknowledgementReject: ((error: Error) => void) | undefined;
  #detachPromise: Promise<void> | undefined;
  public readonly snapshot: AttachedSnapshot;

  public constructor(
    wire: CommandWire,
    snapshot: AttachedSnapshot,
    resources: AttachmentViewResources = {},
    runtime?: RuntimeIdentity,
    requestedAfterByte = 0,
  ) {
    this.#viewResources = attachmentViewResourcePolicy(resources);
    this.#wire = wire;
    this.#commands = new PendingCommands(
      wire,
      (error, code) => this.#terminate(error, code),
      32,
    );
    this.snapshot = snapshot;
    this.#runId = snapshot.run.id;
    // Headers and synthetic terminal seeds advertise a position; only original
    // decoded replay chunks prove Output receipt and API delivery. An empty
    // retained window must not manufacture a receipt at the owner's head.
    const replayHead = snapshot.replay.chunks.at(-1)?.end_byte ?? null;
    this.#receivedOutputHeadByte = replayHead;
    this.#deliveredThroughByte = replayHead;
    this.#requestedAfterByte = requestedAfterByte;
    this.#recoveryAfterByte = replayHead ?? requestedAfterByte;
    this.#runtime =
      runtime === undefined
        ? null
        : Object.freeze({
            runtimeId: runtime.runtimeId,
            daemonInstanceId: runtime.daemonInstanceId,
          });
    for (const chunk of snapshot.replay.chunks) {
      runEventSources.set(chunk, this.#runId);
    }
    void this.#receivePump();
  }

  public input(
    data: ByteInput,
  ): Promise<AttachmentControlAccepted<InputReceipt>> {
    const error = this.#controlError();
    if (error !== undefined) return Promise.reject(error);
    let payload: number[];
    try {
      payload = bytes(data);
    } catch (error) {
      return Promise.reject(error);
    }
    return this.#commands.issue<InputReceipt>(
      "input",
      payload.length,
      (commandId) => ({
        type: "input",
        command_id: commandId,
        data: payload,
      }),
    );
  }

  public resize(
    size: TerminalSize,
  ): Promise<AttachmentControlAccepted<ResizeReceipt>> {
    return this.#command<ResizeReceipt>("resize", (commandId) => ({
      type: "resize",
      command_id: commandId,
      size,
    }));
  }

  public stop(
    operation: RecoverableStopOperation,
  ): Promise<AttachmentControlAccepted<StopReceipt>> {
    return this.#command<StopReceipt>("stop", (commandId) => ({
      type: "stop",
      command_id: commandId,
      operation: encodeRecoverableStop(operation),
    }));
  }

  public interrupt(): Promise<AttachmentControlAccepted<SignalReceipt>> {
    return this.#command<SignalReceipt>("signal", (commandId) => ({
      type: "signal",
      command_id: commandId,
      signal: "interrupt",
    }));
  }

  public detach(): Promise<void> {
    this.#detachPromise ??= this.#detachCleanly();
    return this.#detachPromise;
  }

  /** Abruptly close this client attachment without affecting its Run. */
  public close(): void {
    if (this.#state === "closed") {
      return;
    }
    this.#state = "closed";
    this.#commands.close("attachment closed locally", "io");
    this.#finishEvents();
    this.#rejectDetach(
      new Error("attachment closed before detach acknowledgement"),
    );
    this.#wire.close();
  }

  public async nextEvent(): Promise<AttachmentEvent | undefined> {
    const queued = this.#events[this.#eventHead];
    if (queued !== undefined) {
      this.#events[this.#eventHead++] = undefined;
      // Amortized work proportional to consumed entries, without a slot cap.
      if (this.#eventHead >= this.#events.length - this.#eventHead) {
        this.#events.splice(0, this.#eventHead);
        this.#eventHead = 0;
      }
    }
    if (queued !== undefined) {
      this.#releaseEvent(queued);
      return this.#deliverEvent(queued.event);
    }
    if (this.#pendingOutputGap !== undefined) {
      const gap = this.#pendingOutputGap;
      this.#pendingOutputGap = undefined;
      this.#releaseEvent(gap);
      return this.#deliverEvent(gap.event);
    }
    if (this.#terminalEvent !== undefined) {
      const terminal = this.#terminalEvent;
      this.#terminalEvent = undefined;
      this.#eventStreamEnded = true;
      this.#releaseEvent(terminal);
      return this.#deliverEvent(terminal.event);
    }
    if (this.#eventError !== undefined) {
      throw this.#eventError;
    }
    if (this.#viewError !== undefined) throw this.#viewError;
    if (this.#eventStreamEnded || this.#state === "closed") {
      return undefined;
    }
    if (this.#eventWaiter !== undefined) {
      throw new Error(
        "only one nextEvent() call may be pending per attachment",
      );
    }
    return await new Promise<AttachmentEvent | undefined>((resolve, reject) => {
      this.#eventWaiter = { resolve, reject };
    });
  }

  public async *events(): AsyncGenerator<AttachmentEvent, void, void> {
    while (true) {
      const event = await this.nextEvent();
      if (event === undefined) {
        return;
      }
      yield event;
      if (event.type === "exited" || event.type === "interrupted") {
        return;
      }
    }
  }

  async #detachCleanly(): Promise<void> {
    if (this.#state === "closed") {
      throw new Error("attachment is already closed");
    }
    this.#state = "detaching";
    await this.#commands.drained();
    if (this.#isClosed()) {
      throw this.#eventError ?? new Error("attachment closed while detaching");
    }
    const acknowledgement = new Promise<void>((resolve, reject) => {
      this.#detachAcknowledgementResolve = resolve;
      this.#detachAcknowledgementReject = reject;
    });
    try {
      await this.#wire.send({ type: "detach" } satisfies ClientFrame);
    } catch (error) {
      this.#terminate(asError(error), "io");
    }
    await acknowledgement;
  }

  #command<R extends ResizeReceipt | StopReceipt | SignalReceipt>(
    kind: R["type"],
    frame: (commandId: AttachmentCommandId) => ClientFrame,
  ): Promise<AttachmentControlAccepted<R>> {
    const error = this.#controlError();
    if (error !== undefined) return Promise.reject(error);
    return this.#commands.issue<R>(kind, 0, frame);
  }

  async #receivePump(): Promise<void> {
    try {
      while (this.#state !== "closed") {
        const frame = validateServerFrame(await this.#wire.receive());
        switch (frame.type) {
          case "event":
            if (!this.#offerEvent(frame.event)) {
              return;
            }
            break;
          case "command_result":
            this.#commands.settle(frame.command_id, frame.outcome);
            break;
          case "detached":
            if (this.#state !== "detaching" || this.#commands.size !== 0) {
              this.#protocolViolation(
                "detach acknowledgement arrived outside a drained detach",
                "$frame.detached",
              );
              return;
            }
            this.#state = "closed";
            this.#finishEvents();
            this.#detachAcknowledgementResolve?.();
            this.#clearDetachAcknowledgement();
            this.#wire.close();
            return;
          case "error":
            this.#terminate(protocolError(frame.error), frame.error.code);
            return;
          default:
            this.#protocolViolation(
              `unexpected ${frame.type} frame on an attachment`,
              "$frame.type",
            );
            return;
        }
      }
    } catch (error) {
      if (this.#state !== "closed") {
        const terminalError = asError(error);
        this.#terminate(
          terminalError,
          terminalError instanceof CtxmuxInvalidFrameError ||
            terminalError instanceof SyntaxError
            ? "internal"
            : "io",
          this.#observationEnd !== undefined &&
            terminalError instanceof WireClosedError,
        );
      }
    }
  }

  #offerEvent(event: RunEvent): boolean {
    rememberRunEventSource(event, this.#runId);
    const terminal = event.type === "exited" || event.type === "interrupted";
    if (this.#observationEnd === "terminal") {
      this.#protocolViolation(
        "attachment delivered an event after terminal state",
        "$frame.event",
      );
      return false;
    }
    if (!terminal && this.#observationEnd === "discontinuity") {
      this.#protocolViolation(
        "attachment delivered a non-terminal event after observation discontinuity",
        "$frame.event",
      );
      return false;
    }
    if (terminal) this.#observationEnd = "terminal";
    if (event.type === "observation_discontinuity")
      this.#observationEnd = "discontinuity";
    if (event.type === "output")
      this.#receivedOutputHeadByte = Math.max(
        this.#receivedOutputHeadByte ?? 0,
        event.chunk.end_byte,
      );
    // A local view failure never stops strict validation or the wire/ACK owner.
    if (this.#viewError !== undefined) {
      this.#viewError.recordDrop(event);
      return true;
    }
    if (
      this.#queueEmpty() &&
      this.#pendingOutputGap === undefined &&
      this.#eventWaiter !== undefined
    ) {
      const waiter = this.#eventWaiter;
      this.#eventWaiter = undefined;
      if (terminal) this.#eventStreamEnded = true;
      waiter.resolve(
        this.#deliverEvent(
          event.type === "gap" ? this.#gapEvent(event) : event,
        ),
      );
      return true;
    }
    if (event.type === "gap") {
      this.#extendPendingOutputGap(event);
      return true;
    }
    const retained: QueuedEvent = {
      event,
      bytes: eventBytes(event),
      envelopeBytes: eventEnvelopeBytes(event),
    };
    if (!this.#eventCapacity(retained)) {
      if (event.type === "output") this.#extendPendingOutputGap(event);
      else
        this.#loseObservation(
          event,
          retained.bytes >
            this.#viewResources.payloadBytes - this.#queuedEventBytes
            ? "payload_bytes"
            : "envelope_bytes",
        );
      return true;
    }
    if (terminal) {
      this.#terminalEvent = retained;
      this.#chargeEvent(retained);
      return true;
    }
    if (this.#pendingOutputGap !== undefined) {
      // Transfer funded gap ownership without reserving it a second time.
      this.#events.push(this.#pendingOutputGap);
      this.#pendingOutputGap = undefined;
    }
    this.#events.push(retained);
    this.#chargeEvent(retained);
    return true;
  }
  #queueEmpty(): boolean {
    return this.#eventHead === this.#events.length;
  }
  #eventCapacity(event: QueuedEvent): boolean {
    return (
      event.bytes <=
        this.#viewResources.payloadBytes - this.#queuedEventBytes &&
      event.envelopeBytes <=
        this.#viewResources.envelopeBytes - this.#queuedEnvelopeBytes
    );
  }
  #chargeEvent(event: QueuedEvent): void {
    this.#queuedEventBytes += event.bytes;
    this.#queuedEnvelopeBytes += event.envelopeBytes;
    this.#payloadHighWaterBytes = Math.max(
      this.#payloadHighWaterBytes,
      this.#queuedEventBytes,
    );
    this.#envelopeHighWaterBytes = Math.max(
      this.#envelopeHighWaterBytes,
      this.#queuedEnvelopeBytes,
    );
  }
  #releaseEvent(event: QueuedEvent): void {
    this.#queuedEventBytes -= event.bytes;
    this.#queuedEnvelopeBytes -= event.envelopeBytes;
  }
  #extendPendingOutputGap(
    dropped: Extract<RunEvent, { type: "gap" | "output" }>,
  ): void {
    const previous = this.#pendingOutputGap;
    const event = this.#gapEvent(
      dropped,
      previous?.event.type === "gap" ? previous.event : undefined,
    );
    const envelopeBytes = eventEnvelopeBytes(event);
    const additional = envelopeBytes - (previous?.envelopeBytes ?? 0);
    if (
      additional >
      this.#viewResources.envelopeBytes - this.#queuedEnvelopeBytes
    ) {
      this.#loseObservation(dropped);
      return;
    }
    rememberRunEventSource(event, this.#runId);
    this.#queuedEnvelopeBytes += additional;
    this.#envelopeHighWaterBytes = Math.max(
      this.#envelopeHighWaterBytes,
      this.#queuedEnvelopeBytes,
    );
    this.#pendingOutputGap = { event, bytes: 0, envelopeBytes };
  }

  #gapEvent(
    dropped: Extract<RunEvent, { type: "gap" | "output" }>,
    previous?: AttachmentGapEvent,
  ): AttachmentGapEvent {
    const prior = previous?.observation;
    const daemon = dropped.type === "gap";
    const now = Date.now();
    let localPressure: AttachmentGapLocalPressure | null =
      prior?.localPressure ?? null;
    if (!daemon) {
      const attemptedPayloadBytes = eventBytes(dropped);
      const attemptedEnvelopeBytes = eventEnvelopeBytes(dropped);
      const oldBytes = localPressure?.droppedOutputBytes ?? 0;
      const saturated =
        localPressure?.countersSaturated === true ||
        attemptedPayloadBytes > Number.MAX_SAFE_INTEGER - oldBytes;
      localPressure = {
        payloadLimitHit:
          localPressure?.payloadLimitHit === true ||
          attemptedPayloadBytes >
            this.#viewResources.payloadBytes - this.#queuedEventBytes,
        envelopeLimitHit:
          localPressure?.envelopeLimitHit === true ||
          attemptedEnvelopeBytes >
            this.#viewResources.envelopeBytes - this.#queuedEnvelopeBytes,
        attemptedPayloadBytes,
        attemptedEnvelopeBytes,
        droppedOutputBytes: saturated ? null : oldBytes + attemptedPayloadBytes,
        countersSaturated: saturated,
      };
    }
    const origins = {
      daemon: prior?.origins.daemon === true || daemon,
      client: prior?.origins.client === true || !daemon,
    };
    const ownCauses = daemon
      ? dropped.causes
      : { ...emptyGapCauses(), client_view_pressure: true };
    return {
      type: "gap",
      latest_output_bytes: Math.max(
        previous?.latest_output_bytes ?? 0,
        daemon ? dropped.latest_output_bytes : dropped.chunk.end_byte,
      ),
      causes: unionGapCauses(previous?.causes ?? emptyGapCauses(), ownCauses),
      observation: {
        attachmentId: this.#attachmentId,
        runtime: this.#runtime,
        runId: this.#runId,
        origins,
        firstObservedAtUnixMs: prior?.firstObservedAtUnixMs ?? now,
        lastObservedAtUnixMs: now,
        deliveredAtUnixMs: null,
        receivedOutputHeadByte: this.#receivedOutputHeadByte,
        deliveredThroughByte: this.#deliveredThroughByte,
        requestedAfterByte: this.#requestedAfterByte,
        recoveryAfterByte: this.#recoveryAfterByte,
        missingOutputBytes: origins.daemon
          ? null
          : (localPressure?.droppedOutputBytes ?? null),
        queue: {
          payloadBudgetBytes: this.#viewResources.payloadBytes,
          envelopeBudgetBytes: this.#viewResources.envelopeBytes,
          retainedPayloadBytes: this.#queuedEventBytes,
          retainedEnvelopeBytes: this.#queuedEnvelopeBytes,
          payloadHighWaterBytes: this.#payloadHighWaterBytes,
          envelopeHighWaterBytes: this.#envelopeHighWaterBytes,
        },
        localPressure,
      },
    };
  }

  #deliverEvent(event: AttachmentEvent): AttachmentEvent {
    if (event.type === "output" && !this.#continuityLost) {
      if (event.chunk.start_byte > this.#recoveryAfterByte)
        this.#continuityLost = true;
      else {
        this.#deliveredThroughByte = Math.max(
          this.#deliveredThroughByte ?? 0,
          event.chunk.end_byte,
        );
        this.#recoveryAfterByte = Math.max(
          this.#recoveryAfterByte,
          event.chunk.end_byte,
        );
      }
    }
    if (event.type !== "gap") return event;
    this.#continuityLost = true;
    const delivered: AttachmentGapEvent = {
      ...event,
      observation: {
        ...event.observation,
        receivedOutputHeadByte: this.#receivedOutputHeadByte,
        deliveredAtUnixMs: Date.now(),
        deliveredThroughByte: this.#deliveredThroughByte,
        recoveryAfterByte: this.#recoveryAfterByte,
      },
    };
    rememberRunEventSource(delivered, this.#runId);
    return delivered;
  }
  #loseObservation(
    event: RunEvent,
    resource: "envelope_bytes" | "payload_bytes" = "envelope_bytes",
  ): void {
    this.#viewError ??= new CtxmuxAttachmentObservationUnavailableError(
      this.#runId,
      resource,
      this.#viewResources,
      this.#queuedEventBytes,
      this.#queuedEnvelopeBytes,
    );
    this.#viewError.recordDrop(event);
    this.#finishEvents();
  }
  #controlError(): CtxmuxCommandError | undefined {
    if (
      this.#viewError !== undefined ||
      this.#observationEnd === "discontinuity"
    ) {
      return new CtxmuxCommandError(
        this.#viewError === undefined
          ? "backend_unavailable"
          : "control_backpressure",
        "attachment observation unavailable, reattach before new control",
        "not_applied",
      );
    }
    if (this.#state !== "open" || this.#observationEnd === "terminal") {
      return new CtxmuxCommandError(
        "io",
        this.#state === "detaching"
          ? "attachment is detaching"
          : "attachment is closed",
        "not_applied",
      );
    }
    return undefined;
  }

  #protocolViolation(message: string, path: string): void {
    this.#terminate(new CtxmuxInvalidFrameError(path, message), "internal");
  }

  #terminate(error: Error, code: ErrorCode, cleanEventEof = false): void {
    if (this.#state === "closed") {
      return;
    }
    this.#state = "closed";
    this.#commands.close(error.message, code);
    if (!cleanEventEof) {
      this.#eventError = error;
    }
    this.#finishEvents();
    this.#rejectDetach(error);
    this.#wire.close();
  }

  #finishEvents(): void {
    if (
      this.#queueEmpty() &&
      this.#pendingOutputGap === undefined &&
      this.#terminalEvent === undefined &&
      this.#eventWaiter !== undefined
    ) {
      const waiter = this.#eventWaiter;
      this.#eventWaiter = undefined;
      if (this.#eventError === undefined && this.#viewError === undefined) {
        waiter.resolve(undefined);
      } else {
        waiter.reject(this.#eventError ?? this.#viewError!);
      }
    }
    if (this.#eventError === undefined && this.#viewError === undefined) {
      this.#eventStreamEnded = true;
    }
  }

  #rejectDetach(error: Error): void {
    this.#detachAcknowledgementReject?.(error);
    this.#clearDetachAcknowledgement();
  }

  #clearDetachAcknowledgement(): void {
    this.#detachAcknowledgementResolve = undefined;
    this.#detachAcknowledgementReject = undefined;
  }

  #isClosed(): boolean {
    return this.#state === "closed";
  }
}

type AttachmentState = "open" | "detaching" | "closed";

interface QueuedEvent {
  readonly event: AttachmentEvent;
  readonly bytes: number;
  readonly envelopeBytes: number;
}

interface EventWaiter {
  readonly resolve: (event: AttachmentEvent | undefined) => void;
  readonly reject: (error: Error) => void;
}

function eventBytes(event: RunEvent): number {
  if (event.type === "output") {
    return event.chunk.data.length;
  }
  if (event.type === "tmux" && event.event.type === "session_renamed") {
    return event.event.name.length;
  }
  return 0;
}

// UTF-8 JSON metadata excludes binary payload; no exact JS heap claim is made.
function eventEnvelopeBytes(event: RunEvent): number {
  const metadata =
    event.type === "output"
      ? { ...event, chunk: { ...event.chunk, data: "" } }
      : event.type === "tmux" && event.event.type === "session_renamed"
        ? { ...event, event: { ...event.event, name: [] } }
        : event;
  return Buffer.byteLength(JSON.stringify(metadata), "utf8");
}
