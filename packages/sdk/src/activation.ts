import {
  spawn,
  type ChildProcess,
  type SpawnOptions,
} from "node:child_process";
import { lstat, unlink } from "node:fs/promises";
import type { Stats } from "node:fs";
import { createConnection, type Socket } from "node:net";

import {
  CtxmuxClient,
  type CtxmuxClientOptions,
  type RuntimeCapabilityRequirements,
} from "./client.js";
import { asError, CtxmuxProtocolError, protocolError } from "./control.js";
import {
  MAX_RUNTIME_BUILD_ID_BYTES,
  PROTOCOL_VERSION,
} from "./generated/constants.js";
import type { RuntimeIdentity } from "./generated/RuntimeIdentity.js";
import { CtxmuxInvalidFrameError, validateServerFrame } from "./validation.js";
import { JsonLinesConnection, parseJsonFrame } from "./wire.js";

/** Default observation budget for one local Runtime activation wait. */
export const DEFAULT_RUNTIME_ACTIVATION_TIMEOUT_MS = 30_000 as const;

/** Grace in milliseconds for each polite signal to a startup launcher. */
export const RUNTIME_ACTIVATION_SHUTDOWN_GRACE_MS = 500 as const;

// It can take 8 s to drain requests, 250 ms to admit Stops at the default
// setting, 3 s for their receipts, 10 s for terminal publication, and 8 s
// for tmux and creation cleanup. The SDK stops observing after 30 s; the
// daemon keeps authority over its shutdown if that wait expires.
const RUNTIME_ACTIVATION_DAEMON_SHUTDOWN_TIMEOUT_MS = 30_000;

/**
 * Bounded observation budget after forced termination.
 *
 * A launcher may deliberately ignore both graceful signals.  Once the owned
 * process group has been SIGKILLed, the remaining work is OS delivery and
 * Node's child reaping observation; that phase needs more scheduling slack
 * than either polite rung while remaining finite for callers.
 */
const RUNTIME_ACTIVATION_FORCE_REAP_GRACE_MS = 5_000 as const;

/**
 * Bounded observation budget for a winner that has not bound the socket path.
 *
 * Reached only after this call's own launcher has already failed, where the
 * sole remaining question is whether a third activator's bind lands in the same
 * instant. That is a syscall-scale race, not a startup-scale one, so it is
 * budgeted separately from the caller's deadline.
 */
const RUNTIME_ACTIVATION_ABSENT_WINNER_GRACE_MS = 500 as const;

const READY_SCHEMA = "ctxmux.daemon-ready.v1";
const MAX_READY_BYTES = 16 * 1024;
const READY_POLL_MS = 25;
const MAX_DIAGNOSTIC_BYTES = 16 * 1024;
const UUID =
  /^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/iu;

/**
 * The signal name a terminated launcher reports.
 *
 * Structurally `NodeJS.Signals`, restated here because this type reaches the
 * published surface through `CtxmuxActivationLaunchError`. The package declares
 * no dependencies, so a consumer typechecks it without `@types/node` installed;
 * naming the global directly would make every such consumer fail to compile.
 * Node's own union is assignable to `string`, so a caller that does have the
 * Node types keeps passing its values unchanged.
 */
export type RuntimeActivationSignal = string;

/** Environment values passed to a spawned daemon. */
export type RuntimeActivationEnvironment = Readonly<
  Record<string, string | undefined>
>;

/**
 * Child handling requested by an embedding caller. Both modes start an
 * OS-detached daemon; `inherit` only changes where launcher diagnostics go.
 */
export type RuntimeChildDisposition = "detached" | "inherit";

/** Explicit child lifecycle and stdio choices. */
export interface RuntimeChildDispositionOptions {
  readonly mode?: RuntimeChildDisposition;
  readonly stdout?: "ignore" | "inherit";
  readonly stderr?: "ignore" | "inherit" | "pipe";
}

/** Startup policy shared with ctxmuxd JSON. Bytes are positive safe integers;
 * null population fields select resource-based admission. */
export interface RuntimeResourceLimits {
  readonly live_runs?: number | null;
  readonly retained_runs?: number | null;
  readonly hot_output_bytes?: number;
  readonly live_event_bytes?: number;
  readonly run_output_bytes?: number;
  readonly metadata_bytes?: number;
  readonly durable_replay_bytes?: number | null;
  readonly durable_run_output_bytes?: number | null;
  readonly database_bytes?: number | null;
  readonly wal_checkpoint_bytes?: number;
  readonly handoff_bytes?: number;
  readonly control_state_bytes?: number;
  readonly diagnostic_queue_bytes?: number;
  readonly diagnostic_record_bytes?: number;
  readonly creation_workers?: number;
  /** Concurrent read-only OS jobs; independent of Input/Stop capacity. */
  readonly foreground_observation_workers?: number;
  /** Aggregate admitted observation memory in bytes. */
  readonly foreground_observation_bytes?: number;
  /** Caller wait in milliseconds; issued OS jobs drain after expiry. */
  readonly foreground_observation_timeout_ms?: number;
  readonly input_turn_commands?: number;
  readonly input_turn_bytes?: number;
  readonly stop_admission_timeout_ms?: number;
  readonly cleanup_workers?: number;
  readonly finalize_workers?: number;
  readonly input_queue_commands?: number;
  readonly input_queue_bytes?: number;
  readonly input_result_entries?: number;
  readonly input_result_bytes?: number;
  readonly tmux_discovery_bytes?: number;
}

/** Inputs for connecting to or activating one local ctxmux Runtime. */
export interface RuntimeActivationOptions {
  /** Explicit `ctxmuxd` executable path or command. */
  readonly executable: string;
  /** Explicit local Unix socket path. */
  readonly socketPath: string;
  /** Optional dedicated ctxmux persistent state directory. */
  readonly stateDir?: string;
  /** Applied when activation spawns a daemon. Selecting an existing Runtime
   * uses that Runtime's established policy. CLI policy overrides the env overlay. */
  readonly resourceLimits?: RuntimeResourceLimits;
  /** Spawn environment overlay; this object never mutates `process.env`. */
  readonly env?: RuntimeActivationEnvironment;
  /** Absolute epoch-millisecond deadline, Date, or small duration in ms. */
  readonly deadline?: number | Date;
  /** Duration convenience when no absolute deadline is available. */
  readonly timeoutMs?: number;
  /** Cancel only this caller's observation, never the spawned daemon. */
  readonly signal?: AbortSignal;
  /** Explicit detached child/stdout/stderr behavior. */
  readonly childDisposition?:
    RuntimeChildDisposition | RuntimeChildDispositionOptions;
  /** Exact Runtime identity required before selection. */
  readonly expectedRuntimeIdentity?: RuntimeIdentity;
  /** Exact opaque serving build label required before selection. */
  readonly expectedBuildId?: string;
  /** Minimum exact-key capability versions required before selection. */
  readonly requiredCapabilities?: RuntimeCapabilityRequirements;
}

/** Machine-readable activation failure categories. */
export type RuntimeActivationErrorCode =
  | "unsafe_target"
  | "permission_denied"
  | "runtime_conflict"
  | "spawn_failed"
  | "launcher_exited"
  | "readiness_timeout"
  | "readiness_invalid"
  | "readiness_closed"
  | "readiness_mismatch"
  | "observation_cancelled"
  | "cleanup_failed"
  | "unsupported_platform";

/** Why a socket target was not safe to activate. */
export type RuntimeActivationTargetKind =
  | "ordinary_file"
  | "directory"
  | "symlink"
  | "permission_denied"
  | "target_changed";

/** Why a reachable endpoint could not be selected. */
export type RuntimeActivationConflictReason =
  | "identity_mismatch"
  | "build_mismatch"
  | "capability_mismatch"
  | "protocol_mismatch"
  | "probe_timeout";

let attachPendingActivation: (
  error: CtxmuxActivationError,
  pending: RuntimeActivationPending,
) => void;

/** Base error for one local Runtime activation observation. */
export class CtxmuxActivationError extends Error {
  public readonly code: RuntimeActivationErrorCode;
  public readonly socketPath: string;
  #pending: RuntimeActivationPending | undefined;

  /** The original spawned owner, when selection failed while it was live. */
  public get pending(): RuntimeActivationPending | undefined {
    return this.#pending;
  }

  static {
    attachPendingActivation = (error, pending) => {
      error.#pending = pending;
    };
  }

  public constructor(
    code: RuntimeActivationErrorCode,
    message: string,
    socketPath: string,
    cause?: unknown,
  ) {
    super(message);
    this.name = "CtxmuxActivationError";
    this.code = code;
    this.socketPath = socketPath;
    if (cause !== undefined) this.cause = cause;
  }
}

/** An ordinary file, symlink, permission boundary, or target race failed closed. */
export class CtxmuxActivationTargetError extends CtxmuxActivationError {
  public readonly targetKind: RuntimeActivationTargetKind;

  public constructor(
    socketPath: string,
    targetKind: RuntimeActivationTargetKind,
    detail?: string,
    cause?: unknown,
  ) {
    super(
      targetKind === "permission_denied"
        ? "permission_denied"
        : "unsafe_target",
      `cannot activate ${socketPath}: ${targetKind}${
        detail === undefined ? "" : ` (${detail})`
      }`,
      socketPath,
      cause,
    );
    this.name = "CtxmuxActivationTargetError";
    this.targetKind = targetKind;
  }
}

/** A live endpoint does not satisfy the requested Runtime contract. */
export class CtxmuxActivationConflictError extends CtxmuxActivationError {
  public readonly reason: RuntimeActivationConflictReason;
  public readonly actual: RuntimeIdentity | undefined;
  public readonly expected: RuntimeIdentity | undefined;
  public readonly capability: string | undefined;
  public readonly requiredVersion: number | undefined;
  public readonly advertisedVersion: number | undefined;

  public constructor(
    socketPath: string,
    reason: RuntimeActivationConflictReason,
    detail: string,
    values: {
      readonly actual?: RuntimeIdentity | undefined;
      readonly expected?: RuntimeIdentity | undefined;
      readonly capability?: string | undefined;
      readonly requiredVersion?: number | undefined;
      readonly advertisedVersion?: number | undefined;
      readonly cause?: unknown;
    } = {},
  ) {
    super(
      "runtime_conflict",
      `cannot activate ${socketPath}: ${detail}`,
      socketPath,
      values.cause,
    );
    this.name = "CtxmuxActivationConflictError";
    this.reason = reason;
    this.actual =
      values.actual === undefined
        ? undefined
        : copyRuntimeIdentity(values.actual);
    this.expected =
      values.expected === undefined
        ? undefined
        : copyRuntimeIdentity(values.expected);
    this.capability = values.capability;
    this.requiredVersion = values.requiredVersion;
    this.advertisedVersion = values.advertisedVersion;
  }
}

/** The selected executable could not start or exited before readiness. */
export class CtxmuxActivationLaunchError extends CtxmuxActivationError {
  public readonly executable: string;
  public readonly exitCode: number | null | undefined;
  public readonly signal: RuntimeActivationSignal | null | undefined;
  public readonly stderr: string | undefined;

  public constructor(
    code: "spawn_failed" | "launcher_exited",
    executable: string,
    socketPath: string,
    detail: string,
    values: {
      readonly exitCode?: number | null | undefined;
      readonly signal?: RuntimeActivationSignal | null | undefined;
      readonly stderr?: string | undefined;
      readonly cause?: unknown;
    } = {},
  ) {
    super(code, `${executable}: ${detail}`, socketPath, values.cause);
    this.name = "CtxmuxActivationLaunchError";
    this.executable = executable;
    this.exitCode = values.exitCode;
    this.signal = values.signal;
    this.stderr = values.stderr;
  }
}

/** Readiness was absent, malformed, or disagreed with public Hello. */
export class CtxmuxActivationReadinessError extends CtxmuxActivationError {
  public readonly readinessKind: "timeout" | "invalid" | "mismatch" | "closed";
  public readonly readinessInstance: string | undefined;
  public readonly runtimeInstance: string | undefined;

  public constructor(
    socketPath: string,
    readinessKind: "timeout" | "invalid" | "mismatch" | "closed",
    detail: string,
    values: {
      readonly readinessInstance?: string | undefined;
      readonly runtimeInstance?: string | undefined;
      readonly cause?: unknown;
    } = {},
  ) {
    super(
      readinessKind === "timeout"
        ? "readiness_timeout"
        : readinessKind === "mismatch"
          ? "readiness_mismatch"
          : readinessKind === "closed"
            ? "readiness_closed"
            : "readiness_invalid",
      `cannot activate ${socketPath}: ${detail}`,
      socketPath,
      values.cause,
    );
    this.name = "CtxmuxActivationReadinessError";
    this.readinessKind = readinessKind;
    this.readinessInstance = values.readinessInstance;
    this.runtimeInstance = values.runtimeInstance;
  }
}

/** A reused daemon cannot be terminated through an activation handle. */
export class CtxmuxActivationOwnershipError extends CtxmuxActivationError {
  public constructor(socketPath: string) {
    super(
      "runtime_conflict",
      `cannot shut down ${socketPath}: this activation did not spawn that daemon`,
      socketPath,
    );
    this.name = "CtxmuxActivationOwnershipError";
  }
}

/** Options for releasing one activation handle. */
export interface RuntimeActivationDisposeOptions {
  /** Explicitly terminate only the child proven to be spawned by this handle. */
  readonly shutdown?: boolean;
}

/** A new observation window for the same spawned owner. */
export interface RuntimeActivationWaitOptions {
  readonly deadline?: number | Date;
  readonly timeoutMs?: number;
  readonly signal?: AbortSignal;
}

/** Independent facts about the original activation, not current Run health. */
export interface RuntimeActivationObservation {
  readonly childPid: number | undefined;
  readonly childExit:
    | Readonly<{
        code: number | null;
        signal: RuntimeActivationSignal | null;
      }>
    | undefined;
  readonly readiness: "not_required" | "pending" | "published" | "rejected";
  readonly readinessFailure: CtxmuxActivationError | undefined;
  /** Latest unsuccessful selection observation; success clears it. It never gates another wait. */
  readonly selectionFailure: CtxmuxActivationError | undefined;
  readonly diagnostic: string | undefined;
  readonly diagnosticFailure: Error | undefined;
  /** A completed selection; it is not a fresh health observation. */
  readonly selectedRuntime: RuntimeIdentity | undefined;
  readonly shutdownRequested: boolean;
}

type ActivationListener = (observation: RuntimeActivationObservation) => void;

/** One owner shared by pending and selected public handles. */
class ActivationObservationOwner {
  readonly socketPath: string;
  #observation: RuntimeActivationObservation;
  readonly #listeners = new Set<ActivationListener>();
  #shutdownAction: (() => Promise<void>) | undefined;
  #shutdownPromise: Promise<void> | undefined;

  public constructor(socketPath: string, child?: ChildProcess) {
    this.socketPath = socketPath;
    this.#observation = {
      childPid: child?.pid,
      childExit: undefined,
      readiness: child === undefined ? "not_required" : "pending",
      readinessFailure: undefined,
      selectionFailure: undefined,
      diagnostic: undefined,
      diagnosticFailure: undefined,
      selectedRuntime: undefined,
      shutdownRequested: false,
    };
    child?.once("exit", (code, signal) =>
      this.update({ childExit: { code, signal } }),
    );
  }

  public get observation(): RuntimeActivationObservation {
    return {
      ...this.#observation,
      childExit:
        this.#observation.childExit === undefined
          ? undefined
          : { ...this.#observation.childExit },
      selectedRuntime:
        this.#observation.selectedRuntime === undefined
          ? undefined
          : copyRuntimeIdentity(this.#observation.selectedRuntime),
    };
  }

  public update(values: Partial<RuntimeActivationObservation>): void {
    this.#observation = { ...this.#observation, ...values };
    for (const listener of [...this.#listeners]) {
      // A presentation callback has no authority over this child or other readers.
      try {
        listener(this.observation);
      } catch {
        /* Keep the original owner observable. */
      }
    }
  }

  public subscribe(listener: ActivationListener): () => void {
    this.#listeners.add(listener);
    try {
      listener(this.observation);
    } catch (error) {
      this.#listeners.delete(listener);
      throw error;
    }
    return () => {
      this.#listeners.delete(listener);
    };
  }

  public setShutdown(action: () => Promise<void>): void {
    this.#shutdownAction = action;
  }

  public async shutdown(): Promise<void> {
    if (this.#shutdownAction === undefined)
      throw new CtxmuxActivationOwnershipError(this.socketPath);
    if (this.#shutdownPromise === undefined) {
      // Publish the fence before signaling; callbacks may synchronously start another wait.
      this.#observation = { ...this.#observation, shutdownRequested: true };
      this.#shutdownPromise = Promise.resolve()
        .then(this.#shutdownAction)
        .catch((error: unknown) => {
          // A daemon can refuse one cold shutdown and keep its Runs serving.
          this.#shutdownPromise = undefined;
          throw error;
        });
      this.update({});
    }
    await this.#shutdownPromise;
  }
}

interface PendingActivationInternals {
  readonly socketPath: string;
  readonly childPid: number | undefined;
  readonly observe: (deadline: Deadline) => Promise<RuntimeActivation>;
  readonly owner: ActivationObservationOwner;
}

let createPendingActivation: (
  values: PendingActivationInternals,
) => RuntimeActivationPending;

/** An unconfirmed activation, with no authority to operate a Runtime yet. */
export class RuntimeActivationPending {
  public readonly socketPath: string;
  public readonly childPid: number | undefined;
  readonly #observe: PendingActivationInternals["observe"];
  readonly #owner: ActivationObservationOwner;
  #disposed = false;

  private constructor(values: PendingActivationInternals) {
    this.socketPath = values.socketPath;
    this.childPid = values.childPid;
    this.#observe = values.observe;
    this.#owner = values.owner;
  }

  static {
    createPendingActivation = (values) => new RuntimeActivationPending(values);
  }

  /** Continue the original readiness observation without spawning a child. */
  public wait(
    options: RuntimeActivationWaitOptions = {},
  ): Promise<RuntimeActivation> {
    return this.#observe(
      normalizeDeadline(options.deadline, options.timeoutMs, options.signal),
    );
  }

  public async shutdown(): Promise<void> {
    await this.#owner.shutdown();
  }

  public get observation(): RuntimeActivationObservation {
    return this.#owner.observation;
  }

  /** Subscribe and immediately receive the current snapshot without a lost-update window. */
  public onObservation(listener: ActivationListener): () => void {
    return this.#owner.subscribe(listener);
  }

  public async dispose(
    options: RuntimeActivationDisposeOptions = {},
  ): Promise<void> {
    this.#disposed = true;
    if (options.shutdown === true) await this.shutdown();
  }

  public get disposed(): boolean {
    return this.#disposed;
  }
}

interface Deadline {
  readonly expiresAt: number;
  readonly signal?: AbortSignal | undefined;
  remaining(): number;
}

interface SocketIdentity {
  readonly device: number;
  readonly inode: number;
}

interface NormalizedOptions {
  readonly executable: string;
  readonly socketPath: string;
  readonly stateDir: string | undefined;
  readonly resourceLimits: string | undefined;
  readonly env: NodeJS.ProcessEnv | undefined;
  readonly deadline: Deadline;
  readonly child: Required<RuntimeChildDispositionOptions>;
  readonly expectedRuntimeIdentity: RuntimeIdentity | undefined;
  readonly expectedBuildId: string | undefined;
  readonly requiredCapabilities: RuntimeCapabilityRequirements;
}

interface LiveTarget {
  readonly kind: "live";
  readonly runtime: RuntimeIdentity;
  readonly socketIdentity: SocketIdentity;
}

interface MissingTarget {
  readonly kind: "missing";
}

interface StaleTarget {
  readonly kind: "stale";
  readonly socketIdentity: SocketIdentity;
  /**
   * Whether the probe was refused outright rather than accepted and then cut
   * short. A refusal (`ECONNREFUSED`, `ENOENT`, `ENXIO`) means nothing is
   * listening on the path, which is evidence *against* a concurrent winner. A
   * connection that was accepted and then dropped (`ECONNRESET`, `EPIPE`,
   * `ENOTCONN`) means something is bound but has not finished its handshake,
   * which is evidence *for* one. Both land on `stale`, so the distinction has
   * to travel with it.
   */
  readonly refused: boolean;
}

type Target = LiveTarget | MissingTarget | StaleTarget;

interface ReadyRecord {
  readonly daemonInstance: string;
}

interface ChildExit {
  readonly code: number | null;
  readonly signal: NodeJS.Signals | null;
}

interface DiagnosticCapture {
  read(): string | undefined;
  unref(): void;
}

class ProbeTimeoutError extends Error {
  public constructor(message: string) {
    super(message);
    this.name = "ProbeTimeoutError";
  }
}

class ProbeUnavailableError extends Error {
  public constructor(message: string, cause?: unknown) {
    super(message);
    this.name = "ProbeUnavailableError";
    if (cause !== undefined) this.cause = cause;
  }
}

class ChildSpawnError extends Error {
  public constructor(message: string, cause?: unknown) {
    super(message);
    this.name = "ChildSpawnError";
    if (cause !== undefined) this.cause = cause;
  }
}

class ChildExitedBeforeReadyError extends Error {
  public readonly exit: ChildExit;

  public constructor(exit: ChildExit) {
    super("daemon child exited before readiness");
    this.name = "ChildExitedBeforeReadyError";
    this.exit = exit;
  }
}

type RuntimeActivationInternals = {
  readonly client: CtxmuxClient;
  readonly runtime: RuntimeIdentity;
  readonly socketPath: string;
  readonly spawned: boolean;
  readonly owner: ActivationObservationOwner;
};

/**
 * Module-private constructor for {@link RuntimeActivation}, assigned by that
 * class's static block. `activateRuntime` is the only producer of an
 * activation, so the constructor is private, which also keeps `ChildProcess`
 * out of the emitted declaration: this package declares no dependencies, and a
 * consumer typechecks its `.d.ts` without `@types/node` installed.
 */
let createRuntimeActivation: (
  values: RuntimeActivationInternals,
) => RuntimeActivation;

/** A selected Runtime and a normal identity-fenced SDK client. */
export class RuntimeActivation {
  public readonly client: CtxmuxClient;
  public readonly runtime: RuntimeIdentity;
  public readonly socketPath: string;
  public readonly spawned: boolean;
  public readonly childPid: number | undefined;

  readonly #owner: ActivationObservationOwner;
  #disposed = false;

  private constructor(values: RuntimeActivationInternals) {
    this.client = values.client;
    this.runtime = copyRuntimeIdentity(values.runtime);
    this.socketPath = values.socketPath;
    this.spawned = values.spawned;
    this.#owner = values.owner;
    this.childPid = values.owner.observation.childPid;
  }

  static {
    createRuntimeActivation = (values) => new RuntimeActivation(values);
  }

  /** Client-only disposal leaves the daemon and its Runs running by default. */
  public async dispose(
    options: RuntimeActivationDisposeOptions = {},
  ): Promise<void> {
    this.#disposed = true;
    if (options.shutdown === true) await this.shutdown();
  }

  /** Explicitly terminate and reap only the daemon child this handle spawned. */
  public async shutdown(): Promise<void> {
    await this.#owner.shutdown();
  }

  public get observation(): RuntimeActivationObservation {
    return this.#owner.observation;
  }

  /** Subscribe and immediately receive the current snapshot. */
  public onObservation(listener: ActivationListener): () => void {
    return this.#owner.subscribe(listener);
  }

  public get disposed(): boolean {
    return this.#disposed;
  }
}

/**
 * Connect to a compatible local Runtime or activate `ctxmuxd` and require the
 * spawned child's readiness record to agree with ordinary public Hello.
 */
export async function activateRuntime(
  options: RuntimeActivationOptions,
): Promise<RuntimeActivation> {
  const normalized = normalizeOptions(options);
  throwIfCancelled(normalized.deadline, normalized.socketPath);
  if (process.platform === "win32") {
    throw new CtxmuxActivationError(
      "unsupported_platform",
      "local Runtime activation requires Unix sockets",
      normalized.socketPath,
    );
  }

  const first = await inspectTarget(normalized.socketPath, normalized.deadline);
  throwIfCancelled(normalized.deadline, normalized.socketPath);
  if (first.kind === "live") {
    verifyCompatibility(first.runtime, normalized);
    return activationFor(
      normalized,
      first.runtime,
      false,
      undefined,
      first.socketIdentity,
    );
  }
  if (normalized.deadline.remaining() <= 0) {
    throw readinessTimeout(
      normalized.socketPath,
      "deadline elapsed before launch",
    );
  }

  let child: ChildProcess;
  try {
    child = spawnDaemon(normalized);
  } catch (error) {
    throw new CtxmuxActivationLaunchError(
      "spawn_failed",
      normalized.executable,
      normalized.socketPath,
      `failed to start: ${asError(error).message}`,
      { cause: error },
    );
  }
  const owner = new ActivationObservationOwner(normalized.socketPath, child);
  const diagnostics = captureDiagnostics(child, normalized.child.stderr, owner);
  const readinessStream = child.stdio[3];
  let ownedSocketIdentity: SocketIdentity | undefined;
  let activation: RuntimeActivation | undefined;
  // One observer owns partial bytes and the terminal receipt across every wait.
  // Caller deadlines never cancel it or decide the child's lifecycle.
  const readyObservation =
    readinessStream === null || readinessStream === undefined
      ? Promise.reject<ReadyRecord>(
          new CtxmuxActivationReadinessError(
            normalized.socketPath,
            "invalid",
            "daemon launcher did not expose readiness fd 3",
          ),
        )
      : readReadyRecord(child, readinessStream, normalized.socketPath).then(
          (ready) => {
            owner.update({ readiness: "published" });
            return ready;
          },
        );
  void readyObservation.catch((error: unknown) => {
    owner.update({
      readiness: "rejected",
      readinessFailure: activationFailure(
        error,
        normalized,
        diagnostics.read(),
      ),
    });
  });
  const waitForReady = retainReadyObservation(
    readyObservation,
    normalized.socketPath,
  );
  unrefChild(child, readinessStream, diagnostics);

  owner.setShutdown(async () => {
    await terminateOwnedChild(
      child,
      normalized.socketPath,
      ownedSocketIdentity,
    );
  });
  const pending = createPendingActivation({
    socketPath: normalized.socketPath,
    childPid: child.pid,
    observe,
    owner,
  });

  async function observe(deadline: Deadline): Promise<RuntimeActivation> {
    try {
      throwIfCancelled(deadline, normalized.socketPath);
      if (owner.observation.shutdownRequested) {
        throw new CtxmuxActivationReadinessError(
          normalized.socketPath,
          "closed",
          "activation was explicitly shut down",
        );
      }
      if (activation !== undefined) return activation;
      const ready = await waitForReady(deadline);
      const runtime = await awaitMatchingHello(
        child,
        normalized.socketPath,
        ready,
        deadline,
      );
      ownedSocketIdentity = await currentSocketIdentity(normalized.socketPath);
      if (ownedSocketIdentity === undefined) {
        throw new CtxmuxActivationReadinessError(
          normalized.socketPath,
          "mismatch",
          "matching Hello succeeded but the socket target changed",
          {
            readinessInstance: ready.daemonInstance,
            runtimeInstance: runtime.daemonInstanceId,
          },
        );
      }
      verifyCompatibility(runtime, normalized);
      throwIfCancelled(deadline, normalized.socketPath);
      if (owner.observation.shutdownRequested) {
        throw new CtxmuxActivationReadinessError(
          normalized.socketPath,
          "closed",
          "activation was explicitly shut down",
        );
      }
      if (readinessStream !== null && readinessStream !== undefined) {
        detachChild(child, readinessStream, diagnostics);
      }
      activation ??= activationFor(
        normalized,
        runtime,
        true,
        child,
        ownedSocketIdentity,
        owner,
      );
      if (owner.observation.shutdownRequested)
        throw new CtxmuxActivationReadinessError(
          normalized.socketPath,
          "closed",
          "activation was explicitly shut down",
        );
      return activation;
    } catch (error) {
      // Only an observed launcher exit/spawn failure admits concurrent-winner
      // selection. A missing readiness receipt from a live child is unknown.
      let concurrentError: unknown;
      if (
        !owner.observation.shutdownRequested &&
        owner.observation.readiness !== "published" &&
        isEarlyLauncherFailure(error) &&
        (error instanceof ChildSpawnError || childExit(child) !== undefined)
      ) {
        let winner: LiveTarget | undefined;
        try {
          winner = await probeConcurrentWinner({ ...normalized, deadline });
        } catch (winnerFailure) {
          concurrentError = winnerFailure;
        }
        if (winner !== undefined && !owner.observation.shutdownRequested) {
          activation ??= activationFor(
            normalized,
            winner.runtime,
            false,
            undefined,
            winner.socketIdentity,
          );
          return activation;
        }
      }
      const failure = activationFailure(
        owner.observation.shutdownRequested
          ? new CtxmuxActivationReadinessError(
              normalized.socketPath,
              "closed",
              "activation was explicitly shut down",
            )
          : deadline.signal?.aborted
            ? observationCancelled(normalized.socketPath, deadline.signal)
            : (concurrentError ?? error),
        normalized,
        diagnostics.read(),
      );
      if (
        !owner.observation.shutdownRequested &&
        owner.observation.selectedRuntime === undefined &&
        failure.code !== "observation_cancelled"
      ) {
        owner.update({ selectionFailure: failure });
      }
      if (
        !owner.observation.shutdownRequested &&
        child.pid !== undefined &&
        childExit(child) === undefined
      ) {
        attachPendingActivation(failure, pending);
      }
      throw failure;
    }
  }

  return await observe(normalized.deadline);
}

/** Same operation named for its connect-or-activate transaction. */
export const connectOrActivate = activateRuntime;

function normalizeOptions(
  options: RuntimeActivationOptions,
): NormalizedOptions {
  if (options === null || typeof options !== "object") {
    throw new TypeError("Runtime activation options must be an object");
  }
  if (
    typeof options.executable !== "string" ||
    options.executable.length === 0
  ) {
    throw new TypeError("activation executable must be a non-empty string");
  }
  if (
    typeof options.socketPath !== "string" ||
    options.socketPath.length === 0
  ) {
    throw new TypeError("activation socketPath must be a non-empty string");
  }
  if (
    options.stateDir !== undefined &&
    (typeof options.stateDir !== "string" || options.stateDir.length === 0)
  ) {
    throw new TypeError("activation stateDir must be a non-empty string");
  }
  if (options.expectedBuildId !== undefined) {
    if (
      typeof options.expectedBuildId !== "string" ||
      options.expectedBuildId.length === 0
    ) {
      throw new TypeError(
        "activation expectedBuildId must be a non-empty string",
      );
    }
    const bytes = new TextEncoder().encode(options.expectedBuildId).byteLength;
    if (bytes > MAX_RUNTIME_BUILD_ID_BYTES) {
      throw new TypeError(
        `activation expectedBuildId is ${String(bytes)} bytes; maximum is ${String(MAX_RUNTIME_BUILD_ID_BYTES)}`,
      );
    }
  }

  // Constructing a client validates expected identity/capability records before
  // any filesystem or process mutation. Raw probes below intentionally bypass
  // those local requirements until the actual Runtime can be reported.
  const validationOptions: CtxmuxClientOptions = {
    socketPath: options.socketPath,
    ...(options.expectedRuntimeIdentity === undefined
      ? {}
      : { expectedRuntimeIdentity: options.expectedRuntimeIdentity }),
    ...(options.requiredCapabilities === undefined
      ? {}
      : { requiredCapabilities: options.requiredCapabilities }),
  };
  new CtxmuxClient(validationOptions);

  return {
    executable: options.executable,
    socketPath: options.socketPath,
    stateDir: options.stateDir,
    resourceLimits: normalizeResourceLimits(options.resourceLimits),
    env: normalizeEnvironment(options.env),
    deadline: normalizeDeadline(
      options.deadline,
      options.timeoutMs,
      options.signal,
    ),
    child: normalizeChildDisposition(options.childDisposition),
    expectedRuntimeIdentity:
      options.expectedRuntimeIdentity === undefined
        ? undefined
        : copyRuntimeIdentity(options.expectedRuntimeIdentity),
    expectedBuildId: options.expectedBuildId,
    requiredCapabilities: { ...(options.requiredCapabilities ?? {}) },
  };
}

function normalizeResourceLimits(
  policy: RuntimeResourceLimits | undefined,
): string | undefined {
  if (policy === undefined) return undefined;
  if (policy === null || typeof policy !== "object" || Array.isArray(policy)) {
    throw new TypeError("resourceLimits must be a resource policy object");
  }
  const allowed = new Set([
    "live_runs",
    "retained_runs",
    "hot_output_bytes",
    "live_event_bytes",
    "run_output_bytes",
    "metadata_bytes",
    "durable_replay_bytes",
    "durable_run_output_bytes",
    "database_bytes",
    "wal_checkpoint_bytes",
    "handoff_bytes",
    "control_state_bytes",
    "diagnostic_queue_bytes",
    "diagnostic_record_bytes",
    "creation_workers",
    "foreground_observation_workers",
    "foreground_observation_bytes",
    "foreground_observation_timeout_ms",
    "input_turn_commands",
    "input_turn_bytes",
    "stop_admission_timeout_ms",
    "cleanup_workers",
    "finalize_workers",
    "input_queue_commands",
    "input_queue_bytes",
    "input_result_entries",
    "input_result_bytes",
    "tmux_discovery_bytes",
  ]);
  const normalized: Record<string, number | null> = {};
  for (const [name, value] of Object.entries(policy)) {
    if (!allowed.has(name))
      throw new TypeError(`unknown resource limit ${name}`);
    if (
      value === null &&
      [
        "live_runs",
        "retained_runs",
        "database_bytes",
        "durable_replay_bytes",
        "durable_run_output_bytes",
      ].includes(name)
    ) {
      normalized[name] = null;
      continue;
    }
    if (
      typeof value !== "number" ||
      !Number.isSafeInteger(value) ||
      value <= 0
    ) {
      throw new TypeError(`${name} must be a positive safe integer`);
    }
    normalized[name] = value;
  }
  return JSON.stringify(normalized);
}

function normalizeEnvironment(
  environment: RuntimeActivationEnvironment | undefined,
): NodeJS.ProcessEnv | undefined {
  if (environment === undefined) return undefined;
  if (
    typeof environment !== "object" ||
    environment === null ||
    Array.isArray(environment)
  ) {
    throw new TypeError("activation env must be a string-to-string record");
  }
  const result: NodeJS.ProcessEnv = { ...process.env };
  for (const [key, value] of Object.entries(environment)) {
    if (typeof value !== "string" && value !== undefined) {
      throw new TypeError(
        `activation env.${key} must be a string or undefined`,
      );
    }
    if (value === undefined) delete result[key];
    else result[key] = value;
  }
  return result;
}

function normalizeDeadline(
  deadline: number | Date | undefined,
  timeoutMs: number | undefined,
  signal?: AbortSignal,
): Deadline {
  if (deadline !== undefined && timeoutMs !== undefined) {
    throw new TypeError(
      "activation deadline and timeoutMs are mutually exclusive",
    );
  }
  let durationMs: number;
  if (deadline instanceof Date) {
    durationMs = deadline.getTime() - Date.now();
  } else if (deadline !== undefined) {
    if (!Number.isFinite(deadline) || deadline < 0) {
      throw new TypeError(
        "activation deadline must be a non-negative finite number",
      );
    }
    // Epoch milliseconds are currently above 10^12; smaller values are useful
    // explicit duration budgets in tests and small embedding utilities.
    durationMs = deadline > 1e12 ? deadline - Date.now() : deadline;
  } else if (timeoutMs !== undefined) {
    durationMs = timeoutMs;
  } else {
    durationMs = DEFAULT_RUNTIME_ACTIVATION_TIMEOUT_MS;
  }
  if (!Number.isFinite(durationMs) || durationMs < 0) {
    throw new TypeError(
      "activation deadline must resolve to a non-negative duration",
    );
  }
  return { ...deadlineAfter(durationMs), signal };
}

function normalizeChildDisposition(
  disposition: RuntimeActivationOptions["childDisposition"],
): Required<RuntimeChildDispositionOptions> {
  if (disposition === undefined || disposition === "detached") {
    return { mode: "detached", stdout: "ignore", stderr: "pipe" };
  }
  if (disposition === "inherit") {
    return { mode: "inherit", stdout: "inherit", stderr: "inherit" };
  }
  if (
    typeof disposition !== "object" ||
    disposition === null ||
    Array.isArray(disposition)
  ) {
    throw new TypeError(
      "activation childDisposition must be detached, inherit, or an object",
    );
  }
  const mode = disposition.mode ?? "detached";
  const stdout =
    disposition.stdout ?? (mode === "inherit" ? "inherit" : "ignore");
  const stderr =
    disposition.stderr ?? (mode === "inherit" ? "inherit" : "pipe");
  if (mode !== "detached" && mode !== "inherit") {
    throw new TypeError(
      "activation childDisposition.mode must be detached or inherit",
    );
  }
  if (stdout !== "ignore" && stdout !== "inherit") {
    throw new TypeError("activation child stdout must be ignore or inherit");
  }
  if (stderr !== "ignore" && stderr !== "inherit" && stderr !== "pipe") {
    throw new TypeError(
      "activation child stderr must be ignore, inherit, or pipe",
    );
  }
  return { mode, stdout, stderr };
}

async function inspectTarget(
  socketPath: string,
  deadline: Deadline,
): Promise<Target> {
  throwIfCancelled(deadline, socketPath);
  const first = await targetMetadata(socketPath);
  if (first === undefined) return { kind: "missing" };
  requireSocketTarget(socketPath, first);
  const identity = socketIdentity(first);

  let runtime: RuntimeIdentity;
  try {
    runtime = await probeRuntime(socketPath, deadline);
  } catch (error) {
    if (error instanceof CtxmuxActivationError) throw error;
    if (!isUnavailableProbe(error)) throw probeConflict(socketPath, error);
    const second = await targetMetadata(socketPath);
    if (second === undefined) return { kind: "missing" };
    requireSocketTarget(socketPath, second);
    if (!sameIdentity(identity, socketIdentity(second))) {
      throw new CtxmuxActivationTargetError(
        socketPath,
        "target_changed",
        "socket inode changed during the inactive probe",
      );
    }
    return {
      kind: "stale",
      socketIdentity: identity,
      refused: isRefusedProbe(error),
    };
  }

  const second = await targetMetadata(socketPath);
  if (
    second === undefined ||
    !second.isSocket() ||
    !sameIdentity(identity, socketIdentity(second))
  ) {
    throw new CtxmuxActivationTargetError(
      socketPath,
      "target_changed",
      "socket inode changed after Hello",
    );
  }
  return { kind: "live", runtime, socketIdentity: identity };
}

async function targetMetadata(socketPath: string): Promise<Stats | undefined> {
  try {
    return await lstat(socketPath);
  } catch (error) {
    const code = nodeErrorCode(error);
    if (code === "ENOENT" || code === "ENOTDIR") return undefined;
    if (code === "EACCES" || code === "EPERM") {
      throw new CtxmuxActivationTargetError(
        socketPath,
        "permission_denied",
        asError(error).message,
        error,
      );
    }
    throw new CtxmuxActivationTargetError(
      socketPath,
      "target_changed",
      asError(error).message,
      error,
    );
  }
}

function requireSocketTarget(socketPath: string, metadata: Stats): void {
  if (metadata.isSymbolicLink()) {
    throw new CtxmuxActivationTargetError(
      socketPath,
      "symlink",
      "symlinks are never followed",
    );
  }
  if (metadata.isDirectory()) {
    throw new CtxmuxActivationTargetError(socketPath, "directory");
  }
  if (!metadata.isSocket()) {
    throw new CtxmuxActivationTargetError(
      socketPath,
      "ordinary_file",
      "target is not a Unix socket",
    );
  }
}

function probeConflict(
  socketPath: string,
  error: unknown,
): CtxmuxActivationError {
  if (error instanceof ProbeTimeoutError) {
    return new CtxmuxActivationConflictError(
      socketPath,
      "probe_timeout",
      "socket did not prove a compatible Hello before the deadline",
      { cause: error },
    );
  }
  if (
    error instanceof CtxmuxProtocolError ||
    error instanceof CtxmuxInvalidFrameError
  ) {
    return new CtxmuxActivationConflictError(
      socketPath,
      "protocol_mismatch",
      `reachable endpoint is incompatible (${error.message})`,
      { cause: error },
    );
  }
  return new CtxmuxActivationConflictError(
    socketPath,
    "protocol_mismatch",
    `reachable endpoint did not provide a compatible Runtime (${asError(error).message})`,
    { cause: error },
  );
}

async function probeRuntime(
  socketPath: string,
  deadline: Deadline,
): Promise<RuntimeIdentity> {
  throwIfCancelled(deadline, socketPath);
  const remaining = deadline.remaining();
  if (remaining <= 0)
    throw new ProbeTimeoutError("Runtime probe deadline elapsed");

  let connection: {
    readonly socket: Socket;
    readonly wire: JsonLinesConnection;
  };
  try {
    connection = await connectProbe(socketPath, remaining, deadline.signal);
  } catch (error) {
    throwIfCancelled(deadline, socketPath);
    if (error instanceof ProbeTimeoutError) throw error;
    if (connectionPermissionCode(nodeErrorCode(error))) {
      throw new CtxmuxActivationTargetError(
        socketPath,
        "permission_denied",
        asError(error).message,
        error,
      );
    }
    if (connectionUnavailableCode(nodeErrorCode(error))) {
      throw new ProbeUnavailableError(asError(error).message, error);
    }
    throw error;
  }

  const { socket, wire } = connection;
  let timedOut = false;
  const timer = setTimeout(() => {
    timedOut = true;
    wire.close();
  }, timerMs(deadline.remaining()));
  try {
    await wire.send({ type: "hello", hello: { protocol: PROTOCOL_VERSION } });
    const frame = validateServerFrame(await wire.receive());
    if (frame.type === "error") throw protocolError(frame.error);
    if (
      frame.type !== "hello" ||
      frame.runtime.protocolGeneration !== PROTOCOL_VERSION
    ) {
      throw new CtxmuxProtocolError(
        "version_mismatch",
        `expected protocol generation ${String(PROTOCOL_VERSION)} Hello`,
      );
    }
    return copyRuntimeIdentity(frame.runtime);
  } catch (error) {
    throwIfCancelled(deadline, socketPath);
    if (timedOut) throw new ProbeTimeoutError("Runtime Hello deadline elapsed");
    throw error;
  } finally {
    clearTimeout(timer);
    socket.setTimeout(0);
    wire.close();
  }
}

async function connectProbe(
  socketPath: string,
  timeoutMs: number,
  signal?: AbortSignal,
): Promise<{ readonly socket: Socket; readonly wire: JsonLinesConnection }> {
  const socket = createConnection({
    path: socketPath,
    ...(signal === undefined ? {} : { signal }),
  });
  return await new Promise((resolve, reject) => {
    let settled = false;
    const timer = setTimeout(() => {
      if (settled) return;
      settled = true;
      socket.destroy();
      reject(new ProbeTimeoutError("Runtime socket connect deadline elapsed"));
    }, timerMs(timeoutMs));
    const onError = (error: Error): void => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      reject(error);
    };
    socket.once("error", onError);
    socket.once("connect", () => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      socket.off("error", onError);
      resolve({ socket, wire: new JsonLinesConnection(socket) });
    });
  });
}

function spawnDaemon(options: NormalizedOptions): ChildProcess {
  const args = ["--socket", options.socketPath];
  if (options.stateDir !== undefined)
    args.push("--state-dir", options.stateDir);
  if (options.resourceLimits !== undefined)
    args.push("--resource-limits", options.resourceLimits);
  args.push("--readiness-fd", "3");
  const stdio: SpawnOptions["stdio"] = [
    "ignore",
    options.child.stdout,
    options.child.stderr,
    "pipe",
  ];
  try {
    return spawn(options.executable, args, {
      detached: true,
      env: options.env,
      stdio,
      windowsHide: true,
    });
  } catch (error) {
    throw new ChildSpawnError(asError(error).message, error);
  }
}

function captureDiagnostics(
  child: ChildProcess,
  mode: Required<RuntimeChildDispositionOptions>["stderr"],
  owner: ActivationObservationOwner,
): DiagnosticCapture {
  if (mode !== "pipe" || child.stderr === null) {
    return { read: () => undefined, unref: () => {} };
  }
  const stream = child.stderr;
  let content = "";
  let truncated = false;
  stream.setEncoding("utf8");
  stream.on("data", (chunk: string) => {
    const room = MAX_DIAGNOSTIC_BYTES - Buffer.byteLength(content);
    if (room <= 0) {
      if (!truncated) {
        truncated = true;
        owner.update({ diagnostic: `${content}\n[stderr truncated]` });
      }
      return;
    }
    const bytes = Buffer.from(chunk);
    content += bytes.subarray(0, room).toString("utf8");
    if (bytes.length > room) truncated = true;
    owner.update({
      diagnostic: `${content}${truncated ? "\n[stderr truncated]" : ""}`,
    });
  });
  stream.once("error", (diagnosticFailure: Error) =>
    owner.update({ diagnosticFailure }),
  );
  stream.resume();
  return {
    read: () =>
      content.length === 0 && !truncated
        ? undefined
        : `${content}${truncated ? "\n[stderr truncated]" : ""}`,
    unref: () => (stream as typeof stream & { unref?: () => void }).unref?.(),
  };
}

async function readReadyRecord(
  child: ChildProcess,
  stream: NonNullable<ChildProcess["stdio"][number]>,
  socketPath: string,
): Promise<ReadyRecord> {
  return await new Promise((resolve, reject) => {
    let content = Buffer.alloc(0);
    let settled = false;
    let readinessClosed = false;
    const cleanup = (): void => {
      stream.off("data", onData);
      stream.off("end", onClosed);
      stream.off("close", onClosed);
      stream.off("error", onStreamError);
      child.off("error", onChildError);
      child.off("exit", onExit);
      child.off("close", onChildClose);
    };
    const finish = (value: ReadyRecord | Error): void => {
      if (settled) return;
      settled = true;
      cleanup();
      if (value instanceof Error) reject(value);
      else resolve(value);
    };
    const onChildError = (error: Error): void =>
      finish(new ChildSpawnError(error.message, error));
    const onExit = (code: number | null, signal: NodeJS.Signals | null): void =>
      finish(new ChildExitedBeforeReadyError({ code, signal }));
    const onChildClose = (): void => {
      if (!readinessClosed || settled) return;
      const exit = childExit(child);
      finish(
        exit === undefined
          ? new CtxmuxActivationReadinessError(
              socketPath,
              "closed",
              "readiness channel closed before publication",
            )
          : new ChildExitedBeforeReadyError(exit),
      );
    };
    const onClosed = (): void => {
      if (settled) return;
      const exit = childExit(child);
      if (exit !== undefined) {
        finish(new ChildExitedBeforeReadyError(exit));
        return;
      }
      // Node may close an individual stdio stream before it publishes the
      // child's exit status. Wait for the ChildProcess `close` observation so a
      // genuinely crashed launcher is reported as a launch failure rather than
      // an ambiguous readiness close. A live child that intentionally closes
      // fd 3 remains bounded by the outer readiness deadline.
      readinessClosed = true;
      const laterExit = childExit(child);
      if (laterExit !== undefined) {
        finish(new ChildExitedBeforeReadyError(laterExit));
      }
    };
    const onStreamError = (error: Error): void =>
      finish(
        new CtxmuxActivationReadinessError(
          socketPath,
          "closed",
          `readiness channel failed: ${error.message}`,
          { cause: error },
        ),
      );
    const onData = (chunk: Buffer | string): void => {
      content = Buffer.concat([
        content,
        typeof chunk === "string" ? Buffer.from(chunk) : chunk,
      ]);
      if (content.length > MAX_READY_BYTES) {
        finish(
          new CtxmuxActivationReadinessError(
            socketPath,
            "invalid",
            `readiness record exceeds ${String(MAX_READY_BYTES)} bytes`,
          ),
        );
        return;
      }
      const newline = content.indexOf(0x0a);
      if (newline < 0) return;
      if (content.subarray(newline + 1).length > 0) {
        finish(
          new CtxmuxActivationReadinessError(
            socketPath,
            "invalid",
            "readiness channel contained more than one record",
          ),
        );
        return;
      }
      try {
        finish(
          parseReadyRecord(
            parseJsonFrame(content.subarray(0, newline).toString("utf8")),
          ),
        );
      } catch (error) {
        finish(
          new CtxmuxActivationReadinessError(
            socketPath,
            "invalid",
            `invalid readiness record: ${asError(error).message}`,
            { cause: error },
          ),
        );
      }
    };
    stream.on("data", onData);
    stream.once("end", onClosed);
    stream.once("close", onClosed);
    stream.once("error", onStreamError);
    child.once("error", onChildError);
    child.once("exit", onExit);
    child.once("close", onChildClose);
  });
}

function retainReadyObservation(
  observation: Promise<ReadyRecord>,
  socketPath: string,
): (deadline: Deadline) => Promise<ReadyRecord> {
  let result: ReadyRecord | Error | undefined;
  const waiters = new Set<(value: ReadyRecord | Error) => void>();
  const settle = (value: ReadyRecord | Error): void => {
    result = value;
    for (const waiter of waiters) waiter(value);
    waiters.clear();
  };
  void observation.then(settle, (error: unknown) => settle(asError(error)));
  return async (deadline) => {
    throwIfCancelled(deadline, socketPath);
    if (deadline.remaining() <= 0)
      throw readinessTimeout(socketPath, "deadline elapsed");
    if (result instanceof Error) throw result;
    if (result !== undefined) return result;
    return await new Promise<ReadyRecord>((resolve, reject) => {
      const finish = (value: ReadyRecord | Error): void => {
        clearTimeout(timer);
        waiters.delete(finish);
        deadline.signal?.removeEventListener("abort", onAbort);
        if (value instanceof Error) reject(value);
        else resolve(value);
      };
      const onAbort = (): void =>
        finish(observationCancelled(socketPath, deadline.signal));
      const timer = setTimeout(
        () =>
          finish(
            readinessTimeout(
              socketPath,
              "daemon did not publish readiness; original activation retained",
            ),
          ),
        timerMs(deadline.remaining()),
      );
      // Expired waits leave no reactions on an indefinitely pending promise.
      waiters.add(finish);
      deadline.signal?.addEventListener("abort", onAbort, { once: true });
      if (deadline.signal?.aborted) onAbort();
    });
  };
}

function parseReadyRecord(value: unknown): ReadyRecord {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    throw new TypeError("readiness record must be an object");
  }
  const record = value as Record<string, unknown>;
  const keys = Object.keys(record).sort();
  if (
    keys.length !== 2 ||
    keys[0] !== "daemon_instance" ||
    keys[1] !== "schema" ||
    record.schema !== READY_SCHEMA ||
    typeof record.daemon_instance !== "string" ||
    !UUID.test(record.daemon_instance)
  ) {
    throw new TypeError(
      `expected ${READY_SCHEMA} with one canonical daemon_instance`,
    );
  }
  return { daemonInstance: record.daemon_instance };
}

async function awaitMatchingHello(
  child: ChildProcess,
  socketPath: string,
  ready: ReadyRecord,
  deadline: Deadline,
): Promise<RuntimeIdentity> {
  let lastError: unknown;
  while (deadline.remaining() > 0) {
    const exit = childExit(child);
    if (exit !== undefined) {
      throw new CtxmuxActivationReadinessError(
        socketPath,
        "closed",
        "daemon exited after readiness but before matching Hello",
        { readinessInstance: ready.daemonInstance },
      );
    }
    try {
      const runtime = await probeRuntime(socketPath, deadline);
      if (runtime.daemonInstanceId !== ready.daemonInstance) {
        throw new CtxmuxActivationReadinessError(
          socketPath,
          "mismatch",
          `readiness instance ${ready.daemonInstance} does not match Hello ${runtime.daemonInstanceId}`,
          {
            readinessInstance: ready.daemonInstance,
            runtimeInstance: runtime.daemonInstanceId,
          },
        );
      }
      return runtime;
    } catch (error) {
      if (error instanceof CtxmuxActivationError) throw error;
      lastError = error;
      if (!isUnavailableProbe(error)) {
        throw new CtxmuxActivationReadinessError(
          socketPath,
          "mismatch",
          `readiness could not be matched to Hello: ${asError(error).message}`,
          { readinessInstance: ready.daemonInstance, cause: error },
        );
      }
    }
    await waitForObservedChange(deadline);
  }
  throw readinessTimeout(
    socketPath,
    `matching Hello did not arrive${
      lastError === undefined ? "" : ` (${asError(lastError).message})`
    }`,
    ready.daemonInstance,
  );
}

function verifyCompatibility(
  runtime: RuntimeIdentity,
  options: NormalizedOptions,
): void {
  if (
    options.expectedRuntimeIdentity !== undefined &&
    !runtimeIdentitiesEqual(runtime, options.expectedRuntimeIdentity)
  ) {
    throw new CtxmuxActivationConflictError(
      options.socketPath,
      "identity_mismatch",
      `Runtime ${runtime.runtimeId}/${runtime.daemonInstanceId} does not match the expected identity`,
      { actual: runtime, expected: options.expectedRuntimeIdentity },
    );
  }
  if (
    options.expectedBuildId !== undefined &&
    runtime.buildId !== options.expectedBuildId
  ) {
    throw new CtxmuxActivationConflictError(
      options.socketPath,
      "build_mismatch",
      `Runtime build ${runtime.buildId} does not match ${options.expectedBuildId}`,
      { actual: runtime },
    );
  }
  for (const [capability, requiredVersion] of Object.entries(
    options.requiredCapabilities,
  )) {
    const advertisedVersion = Object.hasOwn(runtime.capabilities, capability)
      ? runtime.capabilities[capability]
      : undefined;
    if (
      advertisedVersion === undefined ||
      advertisedVersion < requiredVersion
    ) {
      throw new CtxmuxActivationConflictError(
        options.socketPath,
        "capability_mismatch",
        `Runtime capability ${JSON.stringify(capability)} requires ${String(requiredVersion)}, advertised ${
          advertisedVersion === undefined ? "absent" : String(advertisedVersion)
        }`,
        {
          actual: runtime,
          capability,
          requiredVersion,
          advertisedVersion,
        },
      );
    }
  }
}

/**
 * Look for an activator that won the socket path this call's launcher lost.
 *
 * Reached only after this call's own launcher already failed, so the caller's
 * remaining budget is no longer bounding a startup — it is bounding a question
 * that two distinct observations answer very differently:
 *
 * - A socket path that exists but does not yet serve Hello is positive evidence
 *   that a winner bound it and is mid-handshake. That deserves the caller's
 *   full remaining deadline, because the winner is real and merely unfinished.
 *   "Does not yet serve Hello" means the connection was accepted and then lost,
 *   not refused: a path whose connect is *refused* has nothing listening on it,
 *   which is a corpse socket a dead daemon left behind and evidence against a
 *   winner rather than for one.
 * - A socket path that does not exist means nobody has bound it. A winner can
 *   still appear, but only by winning a bind this call already lost, which is a
 *   syscall-scale race rather than a startup-scale one. Spending the caller's
 *   whole deadline on it converts a launcher crash knowable in milliseconds
 *   into a timeout reported tens of seconds later, and reports the wrong error
 *   with it.
 *
 * So an absent *or refused* path is bounded by its own small grace window, and
 * observing a path that actually answered promotes the search back to the
 * caller's deadline. Waiting is never skipped outright: a winner whose bind
 * lands within the grace window is still found and still reused.
 */
async function probeConcurrentWinner(
  options: NormalizedOptions,
): Promise<LiveTarget | undefined> {
  const absentWinnerDeadline = deadlineAfter(
    Math.min(
      RUNTIME_ACTIVATION_ABSENT_WINNER_GRACE_MS,
      options.deadline.remaining(),
    ),
  );
  let observedTarget = false;
  while (options.deadline.remaining() > 0) {
    try {
      const target = await inspectTarget(options.socketPath, options.deadline);
      if (target.kind === "live") {
        verifyCompatibility(target.runtime, options);
        return target;
      }
      // A losing launcher can observe the winner's socket inode before the
      // winner has completed its Hello handshake. Keep observing that public
      // condition until the shared deadline instead of guessing from timing.
      //
      // A refused probe is the opposite evidence and must not promote: a socket
      // file whose connect is refused is a corpse left by a daemon that died
      // without unlinking, which says nobody is serving. Treating it as a winner
      // mid-handshake is what made a crashed launcher plus a leftover socket
      // spend the caller's whole budget.
      if (target.kind !== "missing" && !target.refused) observedTarget = true;
      if (!observedTarget && absentWinnerDeadline.remaining() <= 0) {
        return undefined;
      }
      await waitForObservedChange(
        observedTarget ? options.deadline : absentWinnerDeadline,
      );
    } catch (error) {
      if (error instanceof CtxmuxActivationError) {
        throw error;
      }
      return undefined;
    }
  }
  return undefined;
}

function activationFailure(
  error: unknown,
  options: NormalizedOptions,
  stderr: string | undefined,
): CtxmuxActivationError {
  if (error instanceof CtxmuxActivationError) return error;
  if (error instanceof ChildSpawnError) {
    return new CtxmuxActivationLaunchError(
      "spawn_failed",
      options.executable,
      options.socketPath,
      `failed to start: ${error.message}`,
      { stderr, cause: error },
    );
  }
  if (error instanceof ChildExitedBeforeReadyError) {
    return new CtxmuxActivationLaunchError(
      "launcher_exited",
      options.executable,
      options.socketPath,
      "exited before publishing readiness",
      {
        exitCode: error.exit.code,
        signal: error.exit.signal,
        stderr,
        cause: error,
      },
    );
  }
  return new CtxmuxActivationLaunchError(
    "launcher_exited",
    options.executable,
    options.socketPath,
    asError(error).message,
    { stderr, cause: error },
  );
}

function isEarlyLauncherFailure(error: unknown): boolean {
  return (
    error instanceof ChildSpawnError ||
    error instanceof ChildExitedBeforeReadyError ||
    (error instanceof CtxmuxActivationReadinessError &&
      error.readinessKind === "closed")
  );
}

function activationFor(
  options: NormalizedOptions,
  runtime: RuntimeIdentity,
  spawned: boolean,
  child: ChildProcess | undefined,
  identity: SocketIdentity | undefined,
  originalOwner?: ActivationObservationOwner,
): RuntimeActivation {
  const owner =
    originalOwner ?? new ActivationObservationOwner(options.socketPath, child);
  if (child !== undefined && originalOwner === undefined)
    owner.setShutdown(() =>
      terminateOwnedChild(child, options.socketPath, identity),
    );
  owner.update({
    selectedRuntime: copyRuntimeIdentity(runtime),
    selectionFailure: undefined,
  });
  return createRuntimeActivation({
    client: new CtxmuxClient({
      socketPath: options.socketPath,
      expectedRuntimeIdentity: runtime,
      requiredCapabilities: options.requiredCapabilities,
    }),
    runtime,
    socketPath: options.socketPath,
    spawned,
    owner,
  });
}

async function terminateOwnedChild(
  child: ChildProcess,
  socketPath: string,
  identity: SocketIdentity | undefined,
): Promise<void> {
  let exit = childExit(child);
  let waitForDaemon = identity !== undefined;
  for (const [signal, grace] of [
    ["SIGINT", RUNTIME_ACTIVATION_SHUTDOWN_GRACE_MS],
    ["SIGTERM", RUNTIME_ACTIVATION_SHUTDOWN_GRACE_MS],
    ["SIGKILL", RUNTIME_ACTIVATION_FORCE_REAP_GRACE_MS],
  ] as const) {
    if (exit !== undefined) break;
    // A pending handle may have missed readiness even though the daemon has
    // published its socket. It could already be responsible for active Runs.
    waitForDaemon ||= (await currentSocketIdentity(socketPath)) !== undefined;
    if (waitForDaemon) {
      if (signal === "SIGINT") signalOwnedGroup(child, signal);
      exit = await waitForChildExit(
        child,
        RUNTIME_ACTIVATION_DAEMON_SHUTDOWN_TIMEOUT_MS,
      );
      break;
    }
    signalOwnedGroup(child, signal);
    exit = await waitForChildExit(child, grace);
  }
  if (exit === undefined || (identity !== undefined && exit.code !== 0)) {
    const detail =
      exit === undefined
        ? waitForDaemon
          ? "clean shutdown was not confirmed before the deadline"
          : "launcher exit was not observed before the deadline"
        : `exited with ${exit.signal ?? `code ${String(exit.code)}`}`;
    throw new CtxmuxActivationError(
      "cleanup_failed",
      `spawned daemon for ${socketPath}: ${detail}`,
      socketPath,
    );
  }
  await removeProvenOwnedSocket(socketPath, identity);
}

function waitForChildExit(
  child: ChildProcess,
  timeoutMs: number,
): Promise<ChildExit | undefined> {
  const existing = childExit(child);
  if (existing !== undefined) return Promise.resolve(existing);
  return new Promise((resolve) => {
    let settled = false;
    const onExit = (
      code: number | null,
      signal: NodeJS.Signals | null,
    ): void => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      resolve({ code, signal });
    };
    const timer = setTimeout(() => {
      if (settled) return;
      settled = true;
      child.off("exit", onExit);
      resolve(undefined);
    }, timerMs(timeoutMs));
    child.once("exit", onExit);
  });
}

function childExit(child: ChildProcess): ChildExit | undefined {
  return child.exitCode !== null || child.signalCode !== null
    ? { code: child.exitCode, signal: child.signalCode }
    : undefined;
}

function signalOwnedGroup(child: ChildProcess, signal: NodeJS.Signals): void {
  if (childExit(child) !== undefined || child.pid === undefined) return;
  if (process.platform !== "win32") {
    try {
      process.kill(-child.pid, signal);
      return;
    } catch (error) {
      if (nodeErrorCode(error) === "ESRCH") return;
    }
  }
  try {
    child.kill(signal);
  } catch {
    // A raced already-dead child is covered by exit observation.
  }
}

async function removeProvenOwnedSocket(
  socketPath: string,
  identity: SocketIdentity | undefined,
): Promise<void> {
  if (identity === undefined) return;
  const current = await targetMetadata(socketPath);
  if (
    current === undefined ||
    !current.isSocket() ||
    !sameIdentity(identity, socketIdentity(current))
  ) {
    return;
  }
  // If another live Runtime has somehow acquired the same inode, cleanup loses.
  try {
    await probeRuntime(socketPath, deadlineAfter(100));
    return;
  } catch (error) {
    if (!isUnavailableProbe(error)) return;
  }
  try {
    await unlink(socketPath);
  } catch (error) {
    if (nodeErrorCode(error) !== "ENOENT") {
      throw new CtxmuxActivationError(
        "cleanup_failed",
        `could not remove proven stale socket ${socketPath}: ${asError(error).message}`,
        socketPath,
        error,
      );
    }
  }
}

function detachChild(
  child: ChildProcess,
  readinessStream: NonNullable<ChildProcess["stdio"][number]>,
  diagnostics: DiagnosticCapture,
): void {
  unrefChild(child, readinessStream, diagnostics);
  const stream = readinessStream as typeof readinessStream & {
    destroy?: () => void;
  };
  stream.destroy?.();
}

function unrefChild(
  child: ChildProcess,
  readinessStream: ChildProcess["stdio"][number],
  diagnostics: DiagnosticCapture,
): void {
  diagnostics.unref();
  child.unref();
  const stream = readinessStream as typeof readinessStream & {
    unref?: () => void;
  };
  stream?.unref?.();
}

async function currentSocketIdentity(
  socketPath: string,
): Promise<SocketIdentity | undefined> {
  const metadata = await targetMetadata(socketPath);
  return metadata?.isSocket() === true ? socketIdentity(metadata) : undefined;
}

function socketIdentity(metadata: Stats): SocketIdentity {
  return { device: Number(metadata.dev), inode: Number(metadata.ino) };
}

function sameIdentity(left: SocketIdentity, right: SocketIdentity): boolean {
  return left.device === right.device && left.inode === right.inode;
}

function copyRuntimeIdentity(runtime: RuntimeIdentity): RuntimeIdentity {
  return { ...runtime, capabilities: { ...runtime.capabilities } };
}

function runtimeIdentitiesEqual(
  actual: RuntimeIdentity,
  expected: RuntimeIdentity,
): boolean {
  const actualCapabilities = Object.entries(actual.capabilities);
  return (
    actual.daemonInstanceId === expected.daemonInstanceId &&
    actual.runtimeId === expected.runtimeId &&
    actual.runtimeIdPersistence === expected.runtimeIdPersistence &&
    actual.buildId === expected.buildId &&
    actual.protocolGeneration === expected.protocolGeneration &&
    actual.platform === expected.platform &&
    actual.arch === expected.arch &&
    actualCapabilities.length === Object.keys(expected.capabilities).length &&
    actualCapabilities.every(
      ([key, version]) =>
        Object.hasOwn(expected.capabilities, key) &&
        expected.capabilities[key] === version,
    )
  );
}

function isUnavailableProbe(error: unknown): boolean {
  return error instanceof ProbeUnavailableError;
}

/**
 * Whether an unavailable probe was refused outright rather than accepted and
 * then cut short.
 *
 * `ECONNREFUSED`/`ENOENT`/`ENXIO` mean the kernel found nothing listening at
 * the path, so a socket file present with one of these is a corpse. The rest
 * mean a connection was established and then lost, which is what a server
 * mid-startup looks like.
 */
function isRefusedProbe(error: unknown): boolean {
  const code = nodeErrorCode(
    error instanceof ProbeUnavailableError ? error.cause : error,
  );
  return code === "ECONNREFUSED" || code === "ENOENT" || code === "ENXIO";
}

function connectionUnavailableCode(code: string | undefined): boolean {
  return (
    code === "ENOENT" ||
    code === "ECONNREFUSED" ||
    code === "ECONNRESET" ||
    code === "EPIPE" ||
    code === "ENOTCONN" ||
    code === "ENXIO"
  );
}

function connectionPermissionCode(code: string | undefined): boolean {
  return code === "EACCES" || code === "EPERM";
}

function nodeErrorCode(error: unknown): string | undefined {
  if (typeof error !== "object" || error === null || !("code" in error)) {
    return undefined;
  }
  const code = (error as { readonly code?: unknown }).code;
  return typeof code === "string" ? code : undefined;
}

function readinessTimeout(
  socketPath: string,
  detail: string,
  readinessInstance?: string,
): CtxmuxActivationReadinessError {
  return new CtxmuxActivationReadinessError(socketPath, "timeout", detail, {
    readinessInstance,
  });
}

function observationCancelled(
  socketPath: string,
  signal: AbortSignal | undefined,
): CtxmuxActivationError {
  return new CtxmuxActivationError(
    "observation_cancelled",
    "Runtime activation observation was cancelled",
    socketPath,
    signal?.reason,
  );
}

function throwIfCancelled(deadline: Deadline, socketPath: string): void {
  if (deadline.signal?.aborted)
    throw observationCancelled(socketPath, deadline.signal);
}

function monotonicNow(): number {
  return typeof performance === "undefined" ? Date.now() : performance.now();
}

function deadlineAfter(durationMs: number): Deadline {
  const expiresAt = monotonicNow() + durationMs;
  return {
    expiresAt,
    remaining: () => Math.max(0, expiresAt - monotonicNow()),
  };
}

function timerMs(value: number): number {
  return Math.max(1, Math.min(2_147_483_647, Math.ceil(value)));
}

async function waitForObservedChange(deadline: Deadline): Promise<void> {
  const remaining = deadline.remaining();
  if (remaining <= 0) return;
  await new Promise<void>((resolve) => {
    setTimeout(resolve, Math.min(READY_POLL_MS, timerMs(remaining)));
  });
}
