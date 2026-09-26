import type { ErrorCode } from "./generated/ErrorCode.js";
import type { RunSpec } from "./generated/RunSpec.js";
import type { TerminalReadPosition } from "./generated/TerminalReadPosition.js";
import type { ServerFrame } from "./generated/ServerFrame.js";
import {
  MAX_CREATE_OPERATION_KEY_BYTES,
  MAX_INPUT_OPERATION_KEY_BYTES,
  MAX_RUNTIME_BUILD_ID_BYTES,
  MAX_RUNTIME_CAPABILITY_VERSION,
} from "./generated/constants.js";
import { isParsedJsonObject, jsonNumberSource } from "./wire.js";

const ERROR_CODES: ReadonlySet<ErrorCode> = new Set([
  "version_mismatch",
  "invalid_request",
  "run_not_found",
  "invalid_run_state",
  "spawn_failed",
  "io",
  "persistence",
  "backend_unavailable",
  "unsupported_backend_version",
  "unsupported_capability",
  "terminal_read_unavailable",
  "target_changed",
  "creation_conflict",
  "creation_retired",
  "input_operation_conflict",
  "stop_operation_conflict",
  "input_cursor_mismatch",
  "output_cursor_mismatch",
  "clipboard_unauthorized",
  "clipboard_busy",
  "daemon_instance_mismatch",
  "run_capacity",
  "control_backpressure",
  "response_too_large",
  "internal",
]);

const CANONICAL_RUN_ID =
  /^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;

/** A daemon frame failed the runtime half of the generation-14 wire contract. */
export class CtxmuxInvalidFrameError extends TypeError {
  public readonly path: string;

  public constructor(path: string, expected: string) {
    super(`invalid ctxmux daemon frame at ${path}: expected ${expected}`);
    this.name = "CtxmuxInvalidFrameError";
    this.path = path;
  }
}

/** Validate an untyped JSON value before exposing it as a generated wire type. */
export function validateServerFrame(value: unknown): ServerFrame {
  const frame = record(value, "$frame");
  switch (discriminant(frame, "$frame")) {
    case "hello":
      exactFields(frame, "$frame", ["type", "runtime"]);
      runtimeIdentity(frame.runtime, "$frame.runtime");
      break;
    case "response":
      exactFields(frame, "$frame", ["type", "response"]);
      response(frame.response, "$frame.response");
      break;
    case "clipboard_opened":
      exactFields(frame, "$frame", ["type", "id", "through_byte"]);
      runId(frame.id, "$frame.id");
      validateCursorValue(frame.through_byte, "$frame.through_byte");
      break;
    case "clipboard_action": {
      exactFields(frame, "$frame", ["type", "action"]);
      const action = record(frame.action, "$frame.action");
      exactFields(action, "$frame.action", ["range", "selection", "encoded"]);
      clipboardRange(action.range, "$frame.action.range");
      string(action.selection, "$frame.action.selection");
      string(action.encoded, "$frame.action.encoded");
      break;
    }
    case "clipboard_settled":
      exactFields(frame, "$frame", ["type", "range", "outcome"]);
      clipboardRange(frame.range, "$frame.range");
      clipboardOutcome(frame.outcome, "$frame.outcome");
      break;
    case "input_opened":
      exactFields(frame, "$frame", ["type", "run"]);
      runInfo(frame.run, "$frame.run");
      break;
    case "attached":
      exactFields(frame, "$frame", ["type", "snapshot"]);
      attachedHeader(frame.snapshot, "$frame.snapshot");
      break;
    case "replay_window":
      exactFields(frame, "$frame", [
        "type",
        "first_available_byte",
        "latest_output_bytes",
      ]);
      safeUnsignedInteger(
        frame.first_available_byte,
        "$frame.first_available_byte",
      );
      safeUnsignedInteger(
        frame.latest_output_bytes,
        "$frame.latest_output_bytes",
      );
      if (
        Number(frame.first_available_byte) > Number(frame.latest_output_bytes)
      )
        throw invalid(
          "$frame.first_available_byte",
          "no later than the replay head",
        );
      break;
    case "terminal_checkpoint_chunk":
      exactFields(frame, "$frame", ["type", "offset", "data"]);
      validateCursorValue(frame.offset, "$frame.offset");
      frame.data = decodeOutputBytes(frame.data, "$frame.data");
      if ((frame.data as Uint8Array).length === 0)
        throw invalid("$frame.data", "nonempty restore bytes");
      break;
    case "event":
      exactFields(frame, "$frame", ["type", "event"]);
      runEvent(frame.event, "$frame.event");
      break;
    case "command_result":
      exactFields(frame, "$frame", ["type", "command_id", "outcome"]);
      attachmentCommandId(frame.command_id, "$frame.command_id");
      controlOutcome(frame.outcome, "$frame.outcome");
      break;
    case "detached":
      exactFields(frame, "$frame", ["type"]);
      break;
    case "error":
      exactFields(frame, "$frame", ["type", "error"]);
      protocolError(frame.error, "$frame.error");
      break;
    default:
      throw invalid("$frame.type", "a known server-frame discriminant");
  }
  return value as ServerFrame;
}

function storageObservation(value: unknown, path: string): void {
  const item = record(value, path);
  exactFields(item, path, [
    "run_id",
    "latest_output_bytes",
    "memory_first_available_byte",
    "persistence",
    "policy",
  ]);
  runId(item.run_id, `${path}.run_id`);
  safeUnsignedInteger(item.latest_output_bytes, `${path}.latest_output_bytes`);
  safeUnsignedInteger(
    item.memory_first_available_byte,
    `${path}.memory_first_available_byte`,
  );
  if (
    (item.memory_first_available_byte as number) >
    (item.latest_output_bytes as number)
  )
    throw invalid(
      `${path}.memory_first_available_byte`,
      "no greater than latest_output_bytes",
    );
  if (item.persistence !== null) {
    const persistence = record(item.persistence, `${path}.persistence`);
    const counts = [
      "queued_append_commands",
      "offered_output_bytes",
      "committed_output_bytes",
    ] as const;
    exactFields(persistence, `${path}.persistence`, [
      "first_failure",
      "storage_failure",
      "actor_stopped",
      ...counts,
    ]);
    if (persistence.first_failure !== null)
      string(persistence.first_failure, `${path}.persistence.first_failure`);
    if (persistence.storage_failure !== null)
      storageFailure(
        persistence.storage_failure,
        `${path}.persistence.storage_failure`,
      );
    boolean(persistence.actor_stopped, `${path}.persistence.actor_stopped`);
    for (const field of counts)
      safeUnsignedInteger(persistence[field], `${path}.persistence.${field}`);
  }
  const policy = record(item.policy, `${path}.policy`);
  const limits = [
    "run_output_bytes",
    "hot_output_bytes",
    "durable_run_output_bytes",
    "durable_replay_bytes",
    "database_bytes",
    "wal_checkpoint_bytes",
    "terminal_history_rows",
    "terminal_checkpoint_bytes",
  ] as const;
  exactFields(policy, `${path}.policy`, limits);
  for (const field of limits)
    safeUnsignedInteger(policy[field], `${path}.policy.${field}`);
}

function diagnosticsSnapshot(value: unknown, path: string): void {
  const diagnostics = record(value, path);
  const counts = [
    "queue_budget_bytes",
    "record_limit_bytes",
    "funded_bytes",
    "formatting_records",
    "queued_records",
    "active_record_bytes",
    "admitted_records",
    "written_records",
    "written_bytes",
    "notice_written_bytes",
    "dropped_before_encoding_records",
    "dropped_encoded_records",
    "discarded_encoded_bytes",
    "oversized_records",
    "format_failed_records",
    "sink_write_failures",
    "initialization_failures",
    "partially_written_records",
    "scoped_panics",
  ] as const;
  exactFields(diagnostics, path, [
    ...counts,
    "sink",
    "last_sink_errno",
    "writer_alive",
    "shutdown_requested",
    "counters_saturated",
  ]);
  for (const field of counts)
    safeUnsignedInteger(diagnostics[field], `${path}.${field}`);
  const states = [
    "not_initialized",
    "starting",
    "idle",
    "writing",
    "failed",
    "stopped",
  ];
  if (!states.includes(string(diagnostics.sink, `${path}.sink`)))
    throw invalid(`${path}.sink`, "a known diagnostic sink state");
  if (diagnostics.last_sink_errno !== null)
    unsignedInteger(
      diagnostics.last_sink_errno,
      `${path}.last_sink_errno`,
      0x7fffffff,
      1,
    );
  for (const field of [
    "writer_alive",
    "shutdown_requested",
    "counters_saturated",
  ] as const)
    boolean(diagnostics[field], `${path}.${field}`);
  // Atomic fields are sampled independently; concurrent transitions do not
  // justify inventing equality between counters or sink/writer facts.
  if (diagnostics.sink === "not_initialized") {
    for (const field of counts) {
      if (
        field !== "dropped_before_encoding_records" &&
        field !== "scoped_panics" &&
        diagnostics[field] !== 0
      )
        throw invalid(`${path}.${field}`, "zero before initialization");
    }
    if (
      diagnostics.last_sink_errno !== null ||
      diagnostics.writer_alive !== false ||
      diagnostics.shutdown_requested !== false
    )
      throw invalid(path, "uninitialized sink observations");
  } else if (
    Number(diagnostics.record_limit_bytes) === 0 ||
    Number(diagnostics.queue_budget_bytes) <
      Number(diagnostics.record_limit_bytes)
  ) {
    throw invalid(path, "positive funded diagnostic policy");
  }
}

function runtimeIdentity(value: unknown, path: string): void {
  const runtime = record(value, path);
  exactFields(runtime, path, [
    "daemonInstanceId",
    "runtimeId",
    "runtimeIdPersistence",
    "buildId",
    "protocolGeneration",
    "platform",
    "arch",
    "capabilities",
  ]);
  canonicalUuid(runtime.daemonInstanceId, `${path}.daemonInstanceId`);
  canonicalUuid(runtime.runtimeId, `${path}.runtimeId`);
  if (
    runtime.runtimeIdPersistence !== "daemon" &&
    runtime.runtimeIdPersistence !== "state_dir"
  ) {
    throw invalid(`${path}.runtimeIdPersistence`, '"daemon" or "state_dir"');
  }
  const buildId = string(runtime.buildId, `${path}.buildId`);
  const buildIdBytes = new TextEncoder().encode(buildId).byteLength;
  if (buildIdBytes === 0 || buildIdBytes > MAX_RUNTIME_BUILD_ID_BYTES) {
    throw invalid(
      `${path}.buildId`,
      `a non-empty UTF-8 string of at most ${String(MAX_RUNTIME_BUILD_ID_BYTES)} bytes`,
    );
  }
  unsignedInteger(
    runtime.protocolGeneration,
    `${path}.protocolGeneration`,
    0xffff,
  );
  nonEmptyString(runtime.platform, `${path}.platform`);
  nonEmptyString(runtime.arch, `${path}.arch`);
  runtimeCapabilities(runtime.capabilities, `${path}.capabilities`);
}

function runtimeCapabilities(value: unknown, path: string): void {
  const capabilities = record(value, path);
  const parsedFromWire = isParsedJsonObject(capabilities);
  for (const [key, version] of Object.entries(capabilities)) {
    const source = parsedFromWire
      ? jsonNumberSource(capabilities, key)
      : undefined;
    if (
      !isRuntimeCapabilityVersion(version) ||
      (parsedFromWire &&
        (source === undefined ||
          parseRuntimeCapabilityVersionSource(source) !== version))
    ) {
      throw invalid(`${path}.${key}`, "a positive safe integer version");
    }
  }
}

/** Validate and snapshot client-local Runtime capability requirements. */
export function copyRequiredRuntimeCapabilities(
  value: unknown,
): ReadonlyMap<string, number> {
  if (value === undefined) {
    return new Map();
  }
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    throw new TypeError(
      "requiredCapabilities must be a string-to-number record",
    );
  }
  const result = new Map<string, number>();
  for (const [capability, version] of Object.entries(value)) {
    if (!isRuntimeCapabilityVersion(version)) {
      throw new TypeError(
        `requiredCapabilities.${capability} must be a positive safe integer version`,
      );
    }
    result.set(capability, version);
  }
  return result;
}

function isRuntimeCapabilityVersion(value: unknown): value is number {
  return (
    typeof value === "number" &&
    Number.isSafeInteger(value) &&
    value > 0 &&
    value <= MAX_RUNTIME_CAPABILITY_VERSION
  );
}

function parseRuntimeCapabilityVersionSource(
  source: string,
): number | undefined {
  const match = /^(0|[1-9]\d*)(?:\.(\d+))?(?:[eE]([+-]?)(\d+))?$/u.exec(source);
  if (match === null) {
    return undefined;
  }

  const integer = match[1] ?? "";
  const fraction = match[2] ?? "";
  const exponentDigits = match[4] ?? "0";
  let exponent = Number(exponentDigits);
  if (!Number.isSafeInteger(exponent)) {
    return undefined;
  }
  if (match[3] === "-") {
    exponent = -exponent;
  }

  let digits = `${integer}${fraction}`;
  if (!/[1-9]/u.test(digits)) {
    return undefined;
  }
  const decimalShift = exponent - fraction.length;
  if (decimalShift < 0) {
    const removed = -decimalShift;
    if (
      removed >= digits.length ||
      !/^0*$/u.test(digits.slice(digits.length - removed))
    ) {
      return undefined;
    }
    digits = digits.slice(0, digits.length - removed);
  } else {
    digits = digits.replace(/^0+/u, "");
    if (digits.length + decimalShift > 16) {
      return undefined;
    }
    digits += "0".repeat(decimalShift);
  }

  const normalized = digits.replace(/^0+/u, "");
  const version = Number(normalized);
  return isRuntimeCapabilityVersion(version) ? version : undefined;
}

function nonEmptyString(value: unknown, path: string): string {
  const result = string(value, path);
  if (result.length === 0) {
    throw invalid(path, "a non-empty string");
  }
  return result;
}

/** Reject a generation-14 u64 before JavaScript can round a replay cursor. */
export function validateCursor(value: number, path: string): void {
  if (!Number.isSafeInteger(value) || value < 0) {
    throw invalid(path, "a non-negative safe integer cursor");
  }
}

/** Validate one complete executable Run specification before client mutation. */
export function validateRunSpec(value: unknown, path = "$runSpec"): RunSpec {
  runSpec(value, path);
  return value as RunSpec;
}

function clipboardRange(value: unknown, path: string): void {
  const range = record(value, path);
  exactFields(range, path, ["start_byte", "end_byte"]);
  validateCursorValue(range.start_byte, `${path}.start_byte`);
  validateCursorValue(range.end_byte, `${path}.end_byte`);
  if (Number(range.start_byte) >= Number(range.end_byte))
    throw invalid(path, "nonempty original output range");
}

function clipboardOutcome(value: unknown, path: string): void {
  if (value !== "applied" && value !== "not_applied" && value !== "unknown")
    throw invalid(path, "clipboard write disposition");
}

function response(value: unknown, path: string): void {
  const valueRecord = record(value, path);
  switch (discriminant(valueRecord, path)) {
    case "input_receipt":
      exactFields(valueRecord, path, ["type", "key", "outcome"]);
      inputReceipt(valueRecord, path);
      return;
    case "output_page":
      exactFields(valueRecord, path, ["type", "page"]);
      outputPage(valueRecord.page, `${path}.page`);
      return;
    case "terminal_replies":
      exactFields(valueRecord, path, ["type", "observation"]);
      terminalReplyObservation(valueRecord.observation, `${path}.observation`);
      return;
    case "clipboard_receipt":
      exactFields(valueRecord, path, [
        "type",
        "id",
        "range",
        "outcome",
        "lost_through_byte",
      ]);
      runId(valueRecord.id, `${path}.id`);
      clipboardRange(valueRecord.range, `${path}.range`);
      if (valueRecord.outcome !== null)
        clipboardOutcome(valueRecord.outcome, `${path}.outcome`);
      validateCursorValue(
        valueRecord.lost_through_byte,
        `${path}.lost_through_byte`,
      );
      return;
    case "terminal_default_colors_set":
      exactFields(valueRecord, path, [
        "type",
        "id",
        "through_byte",
        "effective_colors",
      ]);
      runId(valueRecord.id, `${path}.id`);
      validateCursorValue(valueRecord.through_byte, `${path}.through_byte`);
      terminalDefaultColors(
        valueRecord.effective_colors,
        `${path}.effective_colors`,
      );
      return;
    case "creation_retirement":
    case "creation_retirement_observation": {
      const field =
        valueRecord.type === "creation_retirement"
          ? "retirement"
          : "observation";
      exactFields(valueRecord, path, ["type", field]);
      const p = `${path}.${field}`,
        result = record(valueRecord[field], p);
      const outcome = result.outcome;
      if (
        outcome !== "retired" &&
        outcome !== (field === "retirement" ? "retained" : "not_retired")
      )
        throw invalid(`${p}.outcome`, "a creation retirement outcome");
      exactFields(
        result,
        p,
        outcome === "retained"
          ? ["outcome", "operation_key", "run"]
          : ["outcome", "operation_key"],
      );
      const key = string(result.operation_key, `${p}.operation_key`);
      if (
        key.length === 0 ||
        Buffer.byteLength(key) > MAX_CREATE_OPERATION_KEY_BYTES
      )
        throw invalid(`${p}.operation_key`, "a valid creation operation key");
      if (outcome === "retained") runInfo(result.run, `${p}.run`);
      return;
    }
    case "creation_observation": {
      exactFields(valueRecord, path, ["type", "observation"]);
      const p = `${path}.observation`,
        observation = record(valueRecord.observation, p);
      const outcome = observation.outcome;
      if (outcome !== "retained" && outcome !== "not_retained") {
        throw invalid(`${p}.outcome`, "retained or not_retained");
      }
      exactFields(
        observation,
        p,
        outcome === "retained"
          ? ["outcome", "operation_key", "run"]
          : ["outcome", "operation_key"],
      );
      const operationKey = string(
        observation.operation_key,
        `${p}.operation_key`,
      );
      if (
        operationKey.length === 0 ||
        Buffer.byteLength(operationKey) > MAX_CREATE_OPERATION_KEY_BYTES
      ) {
        throw invalid(`${p}.operation_key`, "a valid creation operation key");
      }
      if (outcome === "retained") runInfo(observation.run, `${p}.run`);
      return;
    }
    case "foreground_observation":
      exactFields(valueRecord, path, ["type", "observation"]);
      foregroundObservation(valueRecord.observation, `${path}.observation`);
      return;
    case "started":
    case "imported":
    case "forked":
    case "status":
      exactFields(valueRecord, path, ["type", "run"]);
      runInfo(valueRecord.run, `${path}.run`);
      return;
    case "control_accepted":
      exactFields(valueRecord, path, ["type", "run", "receipt"]);
      runInfo(valueRecord.run, `${path}.run`);
      controlReceipt(valueRecord.receipt, `${path}.receipt`);
      return;
    case "control_rejected":
      exactFields(valueRecord, path, ["type", "failure"]);
      controlFailure(valueRecord.failure, `${path}.failure`);
      return;
    case "input_applied":
      exactFields(valueRecord, path, ["type", "run", "range"]);
      runInfo(valueRecord.run, `${path}.run`);
      appliedInputRange(valueRecord.range, `${path}.range`);
      return;
    case "tmux_panes":
      exactFields(valueRecord, path, ["type", "tmux_version", "panes"]);
      string(valueRecord.tmux_version, `${path}.tmux_version`);
      array(valueRecord.panes, `${path}.panes`).forEach((pane, index) =>
        tmuxPaneInfo(pane, `${path}.panes[${index}]`),
      );
      return;
    case "runs":
      exactFields(valueRecord, path, ["type", "runs", "next_cursor"]);
      array(valueRecord.runs, `${path}.runs`).forEach((run, index) =>
        runSummary(run, `${path}.runs[${index}]`),
      );
      if (valueRecord.next_cursor !== null) {
        runId(valueRecord.next_cursor, `${path}.next_cursor`);
      }
      return;
    case "storage_observation":
      exactFields(valueRecord, path, ["type", "observation"]);
      storageObservation(valueRecord.observation, `${path}.observation`);
      return;
    case "diagnostics":
      exactFields(valueRecord, path, ["type", "diagnostics"]);
      diagnosticsSnapshot(valueRecord.diagnostics, `${path}.diagnostics`);
      return;
    case "removed":
      exactFields(valueRecord, path, ["type", "id"]);
      runId(valueRecord.id, `${path}.id`);
      return;
    default:
      throw invalid(`${path}.type`, "a known response discriminant");
  }
}

function inputReceipt(response: Record<string, unknown>, path: string): void {
  const keyPath = `${path}.key`;
  const key = record(response.key, keyPath);
  exactFields(key, keyPath, [
    "daemon_instance",
    "id",
    "operation_key",
    "expected_byte",
  ]);
  canonicalUuid(key.daemon_instance, `${keyPath}.daemon_instance`);
  runId(key.id, `${keyPath}.id`);
  const operationKey = string(key.operation_key, `${keyPath}.operation_key`);
  if (
    !operationKey ||
    Buffer.byteLength(operationKey) > MAX_INPUT_OPERATION_KEY_BYTES
  )
    throw invalid(`${keyPath}.operation_key`, "valid Input operation key");
  validateCursorValue(key.expected_byte, `${keyPath}.expected_byte`);

  const outcomePath = `${path}.outcome`;
  const outcome = record(response.outcome, outcomePath);
  switch (outcome.state) {
    case "applied":
      exactFields(outcome, outcomePath, ["state", "range"]);
      appliedInputRange(outcome.range, `${outcomePath}.range`);
      if (
        Number(record(outcome.range, `${outcomePath}.range`).start_byte) <
        Number(key.expected_byte)
      )
        throw invalid(
          `${outcomePath}.range.start_byte`,
          "at or above the original expected byte",
        );
      return;
    case "unknown":
      exactFields(outcome, outcomePath, ["state", "failure"]);
      controlFailure(outcome.failure, `${outcomePath}.failure`);
      if (
        record(outcome.failure, `${outcomePath}.failure`).disposition !==
        "unknown"
      )
        throw invalid(`${outcomePath}.failure.disposition`, "unknown");
      return;
    case "pending":
    case "absent":
    case "unavailable":
      exactFields(outcome, outcomePath, ["state"]);
      return;
    default:
      throw invalid(`${outcomePath}.state`, "known Input receipt observation");
  }
}

function foregroundObservation(value: unknown, path: string): void {
  const item = record(value, path);
  const outcome = string(item.outcome, `${path}.outcome`);
  runId(item.runId, `${path}.runId`);
  if (outcome === "unknown" || outcome === "unsupported") {
    exactFields(item, path, ["outcome", "runId", "reason"]);
    const reasons =
      outcome === "unknown"
        ? [
            "budget-exhausted",
            "owner-unavailable",
            "observation-unavailable",
            "deadline-exceeded",
            "stale-scope",
          ]
        : [
            "capability-missing",
            "backend-unsupported",
            "execution-evidence-unsupported",
          ];
    if (!reasons.includes(string(item.reason, `${path}.reason`)))
      throw invalid(`${path}.reason`, "a known foreground observation reason");
    return;
  }
  if (outcome !== "observed")
    throw invalid(`${path}.outcome`, "observed, unknown or unsupported");
  exactFields(item, path, [
    "outcome",
    "runId",
    "startedAtMs",
    "completedAtMs",
    "rootPid",
    "rootIncarnation",
    "posixSessionId",
    "foregroundPgid",
    "processes",
  ]);
  safeUnsignedInteger(item.startedAtMs, `${path}.startedAtMs`);
  safeUnsignedInteger(item.completedAtMs, `${path}.completedAtMs`);
  if ((item.completedAtMs as number) < (item.startedAtMs as number))
    throw invalid(path, "an ordered observation interval");
  for (const field of ["rootPid", "posixSessionId", "foregroundPgid"])
    unsignedInteger(item[field], `${path}.${field}`, 0xffffffff, 1);
  if (item.rootPid !== item.posixSessionId)
    throw invalid(path, "the original root SID");
  if (
    !/^[0-9a-f]{16}$/.test(
      string(item.rootIncarnation, `${path}.rootIncarnation`),
    )
  )
    throw invalid(path, "an opaque root incarnation");
  const processes = array(item.processes, `${path}.processes`);
  if (processes.length === 0)
    throw invalid(path, "a complete nonempty foreground group");
  const pids = new Set<number>();
  for (const [index, process] of processes.entries()) {
    const at = `${path}.processes[${index}]`;
    const p = record(process, at);
    exactFields(p, at, [
      "pid",
      "processIncarnation",
      "executionGeneration",
      "pgid",
      "sid",
      "executablePath",
      "executableImage",
    ]);
    for (const field of ["pid", "pgid", "sid"])
      unsignedInteger(p[field], `${at}.${field}`, 0xffffffff, 1);
    if (
      p.pgid !== item.foregroundPgid ||
      p.sid !== item.posixSessionId ||
      pids.has(p.pid as number)
    )
      throw invalid(at, "unique members of this original foreground scope");
    pids.add(p.pid as number);
    if (
      !/^[0-9a-f]{16}$/.test(
        string(p.processIncarnation, `${at}.processIncarnation`),
      ) ||
      !/^[0-9a-f]{8}$/.test(
        string(p.executionGeneration, `${at}.executionGeneration`),
      )
    )
      throw invalid(at, "opaque physical generations");
    if (
      !/^[0-9a-f]{32}$/.test(
        string(p.executableImage, `${at}.executableImage`),
      ) ||
      p.executableImage === "00000000000000000000000000000000" ||
      string(p.executablePath, `${at}.executablePath`).length === 0
    )
      throw invalid(at, "actual executable entity evidence");
  }
}

function attachedHeader(value: unknown, path: string): void {
  const header = record(value, path);
  exactFields(header, path, [
    "run",
    "replay",
    "terminal",
    "terminal_default_colors",
    "resize_revision",
  ]);
  runInfo(header.run, `${path}.run`);
  outputReplayHeader(header.replay, `${path}.replay`);
  validateCursorValue(header.resize_revision, `${path}.resize_revision`);
  terminalContinuation(header.terminal, `${path}.terminal`, header);
  if (header.terminal_default_colors !== undefined) {
    terminalDefaultColors(
      header.terminal_default_colors,
      `${path}.terminal_default_colors`,
    );
  }
}

function terminalDefaultColors(value: unknown, path: string): void {
  const colors = record(value, path);
  exactFields(colors, path, ["foreground", "background"]);
  for (const field of ["foreground", "background"]) {
    const channels = array(colors[field], `${path}.${field}`);
    if (
      channels.length !== 3 ||
      channels.some(
        (n) =>
          typeof n !== "number" || !Number.isInteger(n) || n < 0 || n > 255,
      )
    )
      throw invalid(`${path}.${field}`, "three RGB byte values");
  }
}

function terminalContinuation(
  value: unknown,
  path: string,
  header: Record<string, unknown>,
): void {
  const terminal = record(value, path);
  const kind = discriminant(terminal, path);
  if (kind === "not_requested") {
    exactFields(terminal, path, ["type"]);
    return;
  }
  if (kind === "unknown" || kind === "unavailable") {
    exactFields(terminal, path, ["type", "reason"]);
    const reason = string(terminal.reason, `${path}.reason`);
    if (
      ![
        "origin_unknown",
        "source_gap",
        "tail_evicted",
        "checkpoint_too_large",
        "invalid_checkpoint",
      ].includes(reason)
    ) {
      throw invalid(`${path}.reason`, "a declared continuation absence");
    }
    return;
  }
  if (kind !== "basic_vt")
    throw invalid(`${path}.type`, "a terminal continuation scope");
  exactFields(terminal, path, ["type", "checkpoint", "resizes"]);
  const checkpoint = record(terminal.checkpoint, `${path}.checkpoint`);
  exactFields(checkpoint, `${path}.checkpoint`, [
    "run_id",
    "through_byte",
    "resize_revision",
    "size",
    "restore_bytes",
    "restore_size",
    "restore_scrollback_rows",
    "resize_after_restore_bytes",
    "read_position",
  ]);
  runId(checkpoint.run_id, `${path}.checkpoint.run_id`);
  const run = record(header.run, "$frame.snapshot.run");
  const replay = record(header.replay, "$frame.snapshot.replay");
  validateCursorValue(
    checkpoint.through_byte,
    `${path}.checkpoint.through_byte`,
  );
  validateCursorValue(
    checkpoint.resize_revision,
    `${path}.checkpoint.resize_revision`,
  );
  terminalSize(checkpoint.size, `${path}.checkpoint.size`, true);
  terminalSize(
    checkpoint.restore_size,
    `${path}.checkpoint.restore_size`,
    true,
  );
  if (checkpoint.restore_scrollback_rows !== null)
    safeUnsignedInteger(
      checkpoint.restore_scrollback_rows,
      `${path}.checkpoint.restore_scrollback_rows`,
    );
  unsignedInteger(
    checkpoint.restore_bytes,
    `${path}.checkpoint.restore_bytes`,
    Number.MAX_SAFE_INTEGER,
    1,
  );
  unsignedInteger(
    checkpoint.resize_after_restore_bytes,
    `${path}.checkpoint.resize_after_restore_bytes`,
    Number(checkpoint.restore_bytes),
  );
  if (
    checkpoint.run_id !== run.id ||
    (checkpoint.through_byte as number) <
      (replay.first_available_byte as number) ||
    (checkpoint.through_byte as number) > (replay.latest_output_bytes as number)
  ) {
    throw invalid(path, "exact Run and retained original-tail fence");
  }
  let revision = checkpoint.resize_revision as number;
  let throughByte = checkpoint.through_byte as number;
  const position = checkpoint.read_position;
  const positionPath = `${path}.checkpoint.read_position`;
  if (position !== undefined) {
    validateTerminalReadPosition(position, positionPath);
    if (
      position.through_byte < throughByte ||
      position.through_byte > (replay.latest_output_bytes as number) ||
      position.resize_revision < revision ||
      position.resize_revision > (header.resize_revision as number)
    ) {
      throw invalid(
        positionPath,
        "a read position on this seed and ordered tail",
      );
    }
  }
  const resizes = array(terminal.resizes, `${path}.resizes`);
  for (const [index, item] of resizes.entries()) {
    const resizePath = `${path}.resizes[${String(index)}]`;
    const resize = record(item, resizePath);
    exactFields(resize, resizePath, [
      "through_byte",
      "resize_revision",
      "size",
    ]);
    validateCursorValue(resize.through_byte, `${resizePath}.through_byte`);
    validateCursorValue(
      resize.resize_revision,
      `${resizePath}.resize_revision`,
    );
    terminalSize(resize.size, `${resizePath}.size`, true);
    if (
      resize.resize_revision !== revision + 1 ||
      (resize.through_byte as number) < throughByte ||
      (resize.through_byte as number) > (replay.latest_output_bytes as number)
    ) {
      throw invalid(
        resizePath,
        "contiguous geometry revisions in original byte order",
      );
    }
    revision = resize.resize_revision as number;
    throughByte = resize.through_byte as number;
    if (
      position !== undefined &&
      ((revision <= position.resize_revision &&
        throughByte > position.through_byte) ||
        (revision > position.resize_revision &&
          throughByte < position.through_byte))
    ) {
      throw invalid(
        positionPath,
        "a read position consistent with retained resizes",
      );
    }
  }
  if (revision !== header.resize_revision)
    throw invalid(path, "complete acknowledged geometry tail");
}

export function validateTerminalReadPosition(
  value: unknown,
  path: string,
): asserts value is TerminalReadPosition {
  const position = record(value, path);
  exactFields(position, path, ["seed_id", "through_byte", "resize_revision"]);
  canonicalUuid(position.seed_id, `${path}.seed_id`);
  validateCursorValue(position.through_byte, `${path}.through_byte`);
  validateCursorValue(position.resize_revision, `${path}.resize_revision`);
}

function runEvent(value: unknown, path: string): void {
  const event = record(value, path);
  switch (discriminant(event, path)) {
    case "output": {
      exactFields(event, path, [
        "type",
        "chunk",
        "terminal_query_end_bytes",
        "terminal_reply_projection",
      ]);
      outputChunk(event.chunk, `${path}.chunk`);
      const chunk = event.chunk as {
        start_byte: number;
        end_byte: number;
        data: Uint8Array;
      };
      if (event.terminal_query_end_bytes !== undefined) {
        let previous = chunk.start_byte;
        for (const value of array(
          event.terminal_query_end_bytes,
          `${path}.terminal_query_end_bytes`,
        )) {
          validateCursorValue(value, `${path}.terminal_query_end_bytes`);
          const end = value as number;
          const byte = chunk.data[end - chunk.start_byte - 1];
          if (
            end <= previous ||
            end > chunk.end_byte ||
            (byte !== 0x63 && byte !== 0x6e)
          ) {
            throw invalid(
              `${path}.terminal_query_end_bytes`,
              "ordered query completion positions in the original chunk",
            );
          }
          previous = end;
        }
      }
      if (event.terminal_reply_projection !== undefined) {
        const at = `${path}.terminal_reply_projection`;
        const projection = record(event.terminal_reply_projection, at);
        exactFields(projection, at, ["cancel_bytes"]);
        const offsets = array(projection.cancel_bytes, at + ".cancel_bytes");
        if (
          event.terminal_query_end_bytes === undefined ||
          offsets.length === 0
        )
          throw invalid(
            at,
            "nonempty projection on classified original output",
          );
        let previous = chunk.start_byte - 1;
        for (const offset of offsets) {
          validateCursorValue(offset, at + ".cancel_bytes");
          const byte = chunk.data[(offset as number) - chunk.start_byte];
          if (
            (offset as number) <= previous ||
            (byte !== 0x1b && byte !== 0x07)
          )
            throw invalid(at, "ordered positions of original ESC or BEL bytes");
          previous = offset as number;
        }
      }
      return;
    }
    case "service_changed":
      exactFields(event, path, ["type", "service"]);
      nativeServiceSnapshot(event.service, `${path}.service`);
      return;
    case "exited":
      exactFields(event, path, ["type", "state"]);
      if (runState(event.state, `${path}.state`) !== "exited") {
        throw invalid(`${path}.state.type`, '"exited"');
      }
      return;
    case "interrupted":
      exactFields(event, path, ["type", "reason"]);
      interruptionReason(event.reason, `${path}.reason`);
      return;
    case "tmux":
      exactFields(event, path, ["type", "event"]);
      tmuxRunEvent(event.event, `${path}.event`);
      return;
    case "observation_discontinuity":
      exactFields(event, path, ["type"]);
      return;
    case "resized":
      exactFields(event, path, [
        "type",
        "size",
        "through_byte",
        "resize_revision",
      ]);
      validateCursorValue(event.through_byte, `${path}.through_byte`);
      unsignedInteger(
        event.resize_revision,
        `${path}.resize_revision`,
        Number.MAX_SAFE_INTEGER,
        1,
      );
      // The owner only publishes a size it read back from the PTY, and it
      // rejects a zero read-back rather than reporting it, so a zero here is
      // a contract violation rather than a degenerate-but-legal terminal.
      terminalSize(event.size, `${path}.size`, true);
      return;
    case "gap":
      exactFields(event, path, ["type", "latest_output_bytes", "causes"]);
      validateCursorValue(
        event.latest_output_bytes,
        `${path}.latest_output_bytes`,
      );
      outputGapCauses(event.causes, `${path}.causes`);
      return;
    default:
      throw invalid(`${path}.type`, "a known Run-event discriminant");
  }
}

function outputGapCauses(value: unknown, path: string): void {
  const causes = record(value, path);
  const fields = [
    "live_event_pressure",
    "subscriber_lag",
    "source_discontinuity",
    "terminal_catchup",
    "geometry_lag",
    "client_view_pressure",
    "unknown",
  ] as const;
  exactFields(causes, path, fields);
  for (const field of fields) boolean(causes[field], `${path}.${field}`);
  if (!fields.some((field) => causes[field] === true))
    throw invalid(path, "at least one observed cause or explicit unknown");
}

function runSummary(value: unknown, path: string): void {
  const run = record(value, path);
  exactFields(run, path, [
    "id",
    "backend",
    "pid",
    "state",
    "latest_output_bytes",
    "retained_output_bytes",
    "attachments",
  ]);
  runId(run.id, `${path}.id`);
  runBackendKind(run.backend, `${path}.backend`);
  if (run.pid !== null) {
    unsignedInteger(run.pid, `${path}.pid`, 0xffff_ffff);
  }
  runState(run.state, `${path}.state`);
  validateCursorValue(run.latest_output_bytes, `${path}.latest_output_bytes`);
  validateCursorValue(
    run.retained_output_bytes,
    `${path}.retained_output_bytes`,
  );
  safeUnsignedInteger(run.attachments, `${path}.attachments`);
}

function runBackendKind(value: unknown, path: string): "native" | "tmux" {
  if (value === "native" || value === "tmux") {
    return value;
  }
  throw invalid(path, "a known Run backend kind");
}

function runInfo(value: unknown, path: string): void {
  const run = record(value, path);
  exactFields(run, path, [
    "id",
    "spec",
    "lineage",
    "backend",
    "capabilities",
    "pid",
    "state",
    "latest_output_bytes",
    "durable_output_bytes",
    "first_available_byte",
    "attachments",
    "applied_input_bytes",
    "current_size",
    "native_service",
  ]);
  runId(run.id, `${path}.id`);
  if (run.spec !== null) {
    runSpec(run.spec, `${path}.spec`);
  }
  if (run.lineage !== null) {
    runLineage(run.lineage, `${path}.lineage`);
  }
  if (run.pid !== null) {
    unsignedInteger(run.pid, `${path}.pid`, 0xffff_ffff);
  }
  const backend = runBackend(run.backend, `${path}.backend`);
  if (backend === "native") {
    nativeServiceSnapshot(run.native_service, `${path}.native_service`);
  } else if (run.native_service !== null) {
    throw invalid(`${path}.native_service`, "null for a non-native Run");
  }
  runCapabilities(run.capabilities, `${path}.capabilities`, backend);
  if (backend === "native" && run.spec === null) {
    throw invalid(`${path}.spec`, "a native Run specification");
  }
  if (backend === "tmux" && run.spec !== null) {
    throw invalid(`${path}.spec`, "null for an imported tmux pane");
  }
  runState(run.state, `${path}.state`);
  validateCursorValue(run.latest_output_bytes, `${path}.latest_output_bytes`);
  if (run.durable_output_bytes !== null) {
    validateCursorValue(
      run.durable_output_bytes,
      `${path}.durable_output_bytes`,
    );
  }
  validateCursorValue(run.first_available_byte, `${path}.first_available_byte`);
  safeUnsignedInteger(run.attachments, `${path}.attachments`);
  if (run.applied_input_bytes !== null) {
    validateCursorValue(run.applied_input_bytes, `${path}.applied_input_bytes`);
  }
  if (backend === "native" && run.applied_input_bytes === null) {
    const state = record(run.state, `${path}.state`);
    if (state.type !== "exited" && state.type !== "interrupted") {
      throw invalid(
        `${path}.applied_input_bytes`,
        "a cursor for a current-incarnation running native Run",
      );
    }
  }
  if (backend === "tmux" && run.applied_input_bytes !== null) {
    throw invalid(`${path}.applied_input_bytes`, "null for a tmux Run");
  }
  if (run.current_size !== null) {
    terminalSize(run.current_size, `${path}.current_size`, true);
  }
  // Only a live PTY owner can confirm a size, and tmux owns its own panes, so
  // a dimension pair here would be an unconfirmed guess dressed as an answer.
  if (backend === "tmux" && run.current_size !== null) {
    throw invalid(`${path}.current_size`, "null for a tmux Run");
  }
}

function nativeServiceSnapshot(value: unknown, path: string): void {
  const service = record(value, path);
  exactFields(service, path, [
    "revision",
    "owner",
    "output",
    "input",
    "terminal_fault",
  ]);
  safeUnsignedInteger(service.revision, `${path}.revision`);
  nativeServiceStatus(
    service.owner,
    `${path}.owner`,
    ["starting", "serving", "draining"],
    "stopped",
  );
  nativeServiceStatus(
    service.output,
    `${path}.output`,
    ["pending", "serving", "backpressured", "closed"],
    "unavailable",
  );
  const inputPath = `${path}.input`;
  const input = record(service.input, inputPath);
  exactFields(input, inputPath, [
    "phase",
    "unsettled_commands",
    "unsettled_request_bytes",
    "write_blocked",
    "completed_input_bytes",
    "current_size",
    "active_confirmed_bytes",
  ]);
  nativeServiceStatus(
    input.phase,
    `${inputPath}.phase`,
    ["open", "closed"],
    "unavailable",
  );
  safeUnsignedInteger(
    input.unsettled_commands,
    `${inputPath}.unsettled_commands`,
  );
  safeUnsignedInteger(
    input.unsettled_request_bytes,
    `${inputPath}.unsettled_request_bytes`,
  );
  boolean(input.write_blocked, `${inputPath}.write_blocked`);
  if (input.completed_input_bytes !== null) {
    safeUnsignedInteger(
      input.completed_input_bytes,
      `${inputPath}.completed_input_bytes`,
    );
  }
  if (input.current_size !== null)
    terminalSize(input.current_size, `${inputPath}.current_size`, true);
  safeUnsignedInteger(
    input.active_confirmed_bytes,
    `${inputPath}.active_confirmed_bytes`,
  );
  if (service.terminal_fault !== null) {
    const faultPath = `${path}.terminal_fault`;
    const fault = record(service.terminal_fault, faultPath);
    exactFields(fault, faultPath, ["stage", "through_byte"]);
    if (
      !["process", "resize", "export", "recovery"].includes(
        string(fault.stage, `${faultPath}.stage`),
      )
    ) {
      throw invalid(`${faultPath}.stage`, "a declared terminal fault stage");
    }
    safeUnsignedInteger(fault.through_byte, `${faultPath}.through_byte`);
  }
}

function nativeServiceStatus(
  value: unknown,
  path: string,
  available: readonly string[],
  failed: string,
): void {
  const status = record(value, path);
  const type = discriminant(status, path);
  if (available.includes(type)) {
    exactFields(status, path, ["type"]);
    return;
  }
  if (type !== failed) {
    throw invalid(`${path}.type`, "a declared native service status");
  }
  exactFields(status, path, ["type", "reason"]);
  nativeServiceFailure(status.reason, `${path}.reason`);
}

function nativeServiceFailure(value: unknown, path: string): void {
  if (typeof value === "string") {
    if (
      ![
        "owner_stopped",
        "owner_unwound",
        "read_failed",
        "write_failed",
        "historical",
        "control_closed",
      ].includes(value)
    ) {
      throw invalid(path, "a declared native service failure");
    }
    return;
  }
  const failure = record(value, path);
  exactFields(failure, path, ["owner_io_failed"]);
  const detailPath = `${path}.owner_io_failed`;
  const detail = record(failure.owner_io_failed, detailPath);
  exactFields(detail, detailPath, ["stage", "os_error"]);
  if (
    !["poll", "wake_drain"].includes(
      string(detail.stage, `${detailPath}.stage`),
    )
  ) {
    throw invalid(`${detailPath}.stage`, "a declared native owner I/O stage");
  }
  if (detail.os_error !== null) {
    // The wire field is Rust's positive i32 raw OS errno, not a resource budget.
    unsignedInteger(detail.os_error, `${detailPath}.os_error`, 0x7fff_ffff, 1);
  }
}

function terminalReplyObservation(value: unknown, path: string): void {
  const observation = record(value, path);
  exactFields(observation, path, [
    "run_id",
    "process_id",
    "covers_after_output_byte",
    "through_output_byte",
    "applied_input_bytes",
    "replies",
  ]);
  runId(observation.run_id, `${path}.run_id`);
  unsignedInteger(observation.process_id, `${path}.process_id`, 0xffff_ffff, 1);
  validateCursorValue(
    observation.covers_after_output_byte,
    `${path}.covers_after_output_byte`,
  );
  validateCursorValue(
    observation.through_output_byte,
    `${path}.through_output_byte`,
  );
  validateCursorValue(
    observation.applied_input_bytes,
    `${path}.applied_input_bytes`,
  );
  const through = observation.through_output_byte as number;
  let lastQuery = observation.covers_after_output_byte as number;
  let lastInput = 0;
  if (lastQuery > through)
    throw invalid(
      `${path}.covers_after_output_byte`,
      "no later than the output head",
    );
  for (const [index, item] of array(
    observation.replies,
    `${path}.replies`,
  ).entries()) {
    const p = `${path}.replies[${index}]`;
    const receipt = record(item, p);
    exactFields(receipt, p, ["query_start_byte", "query_end_byte", "outcome"]);
    validateCursorValue(receipt.query_end_byte, `${p}.query_end_byte`);
    const end = receipt.query_end_byte as number;
    if (receipt.query_start_byte !== undefined) {
      validateCursorValue(receipt.query_start_byte, `${p}.query_start_byte`);
      const start = receipt.query_start_byte as number;
      if (start >= end || (index > 0 && start < lastQuery))
        throw invalid(
          `${p}.query_start_byte`,
          "a non-overlapping range ending at query_end_byte",
        );
    }
    if (end <= lastQuery || end > through)
      throw invalid(
        `${p}.query_end_byte`,
        "ordered within the observed output interval",
      );
    lastQuery = end;
    const outcome = record(receipt.outcome, `${p}.outcome`);
    switch (outcome.state) {
      case "applied": {
        exactFields(outcome, `${p}.outcome`, ["state", "applied_range"]);
        appliedInputRange(outcome.applied_range, `${p}.outcome.applied_range`);
        const range = outcome.applied_range as {
          start_byte: number;
          end_byte: number;
        };
        if (
          range.start_byte < lastInput ||
          range.end_byte > (observation.applied_input_bytes as number)
        ) {
          throw invalid(
            `${p}.outcome.applied_range`,
            "ordered within the applied input interval",
          );
        }
        lastInput = range.end_byte;
        break;
      }
      case "unknown":
        exactFields(outcome, `${p}.outcome`, [
          "state",
          "confirmed_input_bytes",
        ]);
        if (outcome.confirmed_input_bytes !== null)
          validateCursorValue(
            outcome.confirmed_input_bytes,
            `${p}.outcome.confirmed_input_bytes`,
          );
        break;
      case "pending":
      case "not_applied":
        exactFields(outcome, `${p}.outcome`, ["state"]);
        break;
      default:
        throw invalid(`${p}.outcome.state`, "a terminal reply disposition");
    }
  }
}

function appliedInputRange(
  value: unknown,
  path: string,
  allowEmpty = false,
): void {
  const range = record(value, path);
  exactFields(range, path, ["start_byte", "end_byte"]);
  validateCursorValue(range.start_byte, `${path}.start_byte`);
  validateCursorValue(range.end_byte, `${path}.end_byte`);
  if (
    (range.end_byte as number) < (range.start_byte as number) ||
    (!allowEmpty && range.end_byte === range.start_byte)
  ) {
    throw invalid(
      `${path}.end_byte`,
      allowEmpty ? "at least start_byte" : "greater than start_byte",
    );
  }
}

function runSpec(value: unknown, path: string): void {
  const spec = record(value, path);
  exactFields(spec, path, [
    "program",
    "args",
    "cwd",
    "env",
    "initial_size",
    "declared_inputs",
    "terminal_replies",
  ]);
  if (
    spec.terminal_replies !== undefined &&
    spec.terminal_replies !== "native_dsr_da" &&
    spec.terminal_replies !== "xterm_sixel_identity"
  ) {
    const p = `${path}.terminal_replies`;
    const profile = record(spec.terminal_replies, p);
    exactFields(profile, p, ["xterm_sixel_with_default_colors"]);
    terminalDefaultColors(
      profile.xterm_sixel_with_default_colors,
      `${p}.xterm_sixel_with_default_colors`,
    );
  }
  if (string(spec.program, `${path}.program`).length === 0) {
    throw invalid(`${path}.program`, "a non-empty string");
  }
  array(spec.args, `${path}.args`).forEach((argument, index) =>
    string(argument, `${path}.args[${index}]`),
  );
  if (spec.cwd !== null) {
    string(spec.cwd, `${path}.cwd`);
  }
  const environment = record(spec.env, `${path}.env`);
  for (const [name, environmentValue] of Object.entries(environment)) {
    string(environmentValue, `${path}.env.${name}`);
  }
  terminalSize(spec.initial_size, `${path}.initial_size`, true);
  array(spec.declared_inputs, `${path}.declared_inputs`).forEach(
    (input, index) =>
      runInputReference(input, `${path}.declared_inputs[${index}]`),
  );
}

function runBackend(value: unknown, path: string): "native" | "tmux" {
  const backend = record(value, path);
  switch (discriminant(backend, path)) {
    case "native":
      exactFields(backend, path, ["type"]);
      return "native";
    case "tmux":
      exactFields(backend, path, [
        "type",
        "socket_path",
        "server_pid",
        "server_started_at",
        "session_id",
        "window_id",
        "pane_id",
        "tmux_version",
      ]);
      string(backend.socket_path, `${path}.socket_path`);
      unsignedInteger(backend.server_pid, `${path}.server_pid`, 0xffff_ffff);
      validateCursorValue(
        backend.server_started_at,
        `${path}.server_started_at`,
      );
      tmuxId(backend.session_id, "$", `${path}.session_id`);
      tmuxId(backend.window_id, "@", `${path}.window_id`);
      tmuxId(backend.pane_id, "%", `${path}.pane_id`);
      string(backend.tmux_version, `${path}.tmux_version`);
      return "tmux";
    default:
      throw invalid(`${path}.type`, "a known Run backend");
  }
}

function runCapabilities(
  value: unknown,
  path: string,
  backend: "native" | "tmux",
): void {
  const capabilities = record(value, path);
  exactFields(capabilities, path, [
    "input",
    "resize",
    "signal",
    "stop",
    "fork_level_a",
    "fork_level_b",
    "replay",
  ]);
  const input = boolean(capabilities.input, `${path}.input`);
  const resize = boolean(capabilities.resize, `${path}.resize`);
  const signal = boolean(capabilities.signal, `${path}.signal`);
  const stop = boolean(capabilities.stop, `${path}.stop`);
  const forkLevelA = boolean(capabilities.fork_level_a, `${path}.fork_level_a`);
  const forkLevelB = boolean(capabilities.fork_level_b, `${path}.fork_level_b`);
  const replay = string(capabilities.replay, `${path}.replay`);
  const native = backend === "native";
  if (
    input !== native ||
    resize !== native ||
    signal !== native ||
    stop !== native ||
    forkLevelA !== native ||
    forkLevelB !== native ||
    replay !== (native ? "raw_from_start" : "raw_since_import")
  ) {
    throw invalid(path, `capabilities for the ${backend} backend`);
  }
}

function tmuxPaneInfo(value: unknown, path: string): void {
  const pane = record(value, path);
  exactFields(pane, path, [
    "socket_path",
    "tmux_version",
    "server_pid",
    "server_started_at",
    "session_id",
    "window_id",
    "pane_id",
    "pane_pid",
    "size",
  ]);
  string(pane.socket_path, `${path}.socket_path`);
  string(pane.tmux_version, `${path}.tmux_version`);
  unsignedInteger(pane.server_pid, `${path}.server_pid`, 0xffff_ffff);
  validateCursorValue(pane.server_started_at, `${path}.server_started_at`);
  tmuxId(pane.session_id, "$", `${path}.session_id`);
  tmuxId(pane.window_id, "@", `${path}.window_id`);
  tmuxId(pane.pane_id, "%", `${path}.pane_id`);
  unsignedInteger(pane.pane_pid, `${path}.pane_pid`, 0xffff_ffff);
  terminalSize(pane.size, `${path}.size`);
}

function tmuxRunEvent(value: unknown, path: string): void {
  const event = record(value, path);
  switch (discriminant(event, path)) {
    case "session_renamed":
      exactFields(event, path, ["type", "name"]);
      array(event.name, `${path}.name`).forEach((byte, index) =>
        unsignedInteger(byte, `${path}.name[${index}]`, 0xff),
      );
      return;
    case "paused":
    case "continued":
      exactFields(event, path, ["type"]);
      return;
    default:
      throw invalid(`${path}.type`, "a known tmux Run event");
  }
}

function runInputReference(value: unknown, path: string): void {
  const input = record(value, path);
  exactFields(input, path, ["kind", "reference"]);
  const kind = string(input.kind, `${path}.kind`);
  if (kind !== "workspace" && kind !== "artifact" && kind !== "context") {
    throw invalid(`${path}.kind`, "a known Run input kind");
  }
  if (string(input.reference, `${path}.reference`).length === 0) {
    throw invalid(`${path}.reference`, "a non-empty string");
  }
}

function runLineage(value: unknown, path: string): void {
  const lineage = record(value, path);
  exactFields(lineage, path, ["parent", "fidelity"]);
  runId(lineage.parent, `${path}.parent`);
  const fidelity = string(lineage.fidelity, `${path}.fidelity`);
  if (fidelity !== "level_a" && fidelity !== "level_b") {
    throw invalid(`${path}.fidelity`, "a known fork fidelity");
  }
}

function runState(
  value: unknown,
  path: string,
): "running" | "exited" | "interrupted" {
  const state = record(value, path);
  switch (discriminant(state, path)) {
    case "running":
      exactFields(state, path, ["type"]);
      return "running";
    case "exited":
      exactFields(state, path, ["type", "code", "signal"]);
      unsignedInteger(state.code, `${path}.code`, 0xffff_ffff);
      if (state.signal !== null) {
        string(state.signal, `${path}.signal`);
      }
      return "exited";
    case "interrupted":
      exactFields(state, path, ["type", "reason"]);
      interruptionReason(state.reason, `${path}.reason`);
      return "interrupted";
    default:
      throw invalid(`${path}.type`, "a known Run-state discriminant");
  }
}

function interruptionReason(value: unknown, path: string): void {
  const reason = string(value, path);
  if (
    reason !== "daemon_restart" &&
    reason !== "tmux_server_unavailable" &&
    reason !== "tmux_target_changed" &&
    reason !== "tmux_protocol_error"
  ) {
    throw invalid(path, "a known interruption reason");
  }
}

function outputReplayHeader(value: unknown, path: string): void {
  const replay = record(value, path);
  // The metadata-only header carries no chunks; a `chunks` key means the
  // fuller OutputReplay shape arrived where only bounds belong. exactFields
  // rejects it (and any other surplus key) at `${path}.chunks`.
  exactFields(replay, path, [
    "first_available_byte",
    "latest_output_bytes",
    "truncated",
  ]);
  validateCursorValue(
    replay.first_available_byte,
    `${path}.first_available_byte`,
  );
  validateCursorValue(
    replay.latest_output_bytes,
    `${path}.latest_output_bytes`,
  );
  boolean(replay.truncated, `${path}.truncated`);
}

function outputPage(value: unknown, path: string): void {
  const page = record(value, path);
  exactFields(page, path, [
    "id",
    "after_byte",
    "through_byte",
    "first_available_byte",
    "latest_output_bytes",
    "truncated",
    "chunk",
    "terminal",
  ]);
  runId(page.id, `${path}.id`);
  for (const key of [
    "after_byte",
    "through_byte",
    "first_available_byte",
    "latest_output_bytes",
  ])
    validateCursorValue(page[key], `${path}.${key}`);
  const after = page.after_byte as number,
    through = page.through_byte as number,
    head = page.latest_output_bytes as number,
    floor = page.first_available_byte as number;
  if (after > through || floor > head)
    throw invalid(path, "ordered output boundaries");
  if (boolean(page.truncated, `${path}.truncated`)) {
    if (page.chunk !== null || page.terminal !== null)
      throw invalid(path, "a gap without replacement bytes or progress");
    return;
  }
  if (after < floor || through > head)
    throw invalid(path, "an available interval");
  let end = after;
  if (page.chunk !== null) {
    outputChunk(page.chunk, `${path}.chunk`);
    const chunk = record(page.chunk, `${path}.chunk`);
    end = chunk.end_byte as number;
    if (chunk.start_byte !== after || end > through)
      throw invalid(path, "a contiguous prefix of the requested interval");
  } else if (after !== through)
    throw invalid(path, "progress over a nonempty interval");
  if (page.terminal === null) return;
  const delta = record(page.terminal, `${path}.terminal`);
  exactFields(delta, path, ["position", "next_position", "resizes"]);
  validateTerminalReadPosition(delta.position, `${path}.terminal.position`);
  validateTerminalReadPosition(
    delta.next_position,
    `${path}.terminal.next_position`,
  );
  let revision = delta.position.resize_revision,
    cursor = after;
  for (const entry of array(delta.resizes, `${path}.terminal.resizes`)) {
    const resize = record(entry, path);
    exactFields(resize, path, ["through_byte", "resize_revision", "size"]);
    validateCursorValue(resize.through_byte, `${path}.through_byte`);
    validateCursorValue(resize.resize_revision, `${path}.resize_revision`);
    terminalSize(resize.size, `${path}.size`, true);
    if (
      resize.resize_revision !== revision + 1 ||
      (resize.through_byte as number) < cursor ||
      (resize.through_byte as number) > end
    )
      throw invalid(path, "ordered contiguous geometry within this page");
    revision++;
    cursor = resize.through_byte as number;
  }
  if (
    through !== head ||
    delta.position.through_byte !== after ||
    delta.next_position.seed_id !== delta.position.seed_id ||
    delta.next_position.through_byte !== end ||
    delta.next_position.resize_revision !== revision
  )
    throw invalid(path, "the exact resulting terminal position");
}

function outputChunk(value: unknown, path: string): void {
  const chunk = record(value, path);
  exactFields(chunk, path, ["start_byte", "end_byte", "data"]);
  validateCursorValue(chunk.start_byte, `${path}.start_byte`);
  validateCursorValue(chunk.end_byte, `${path}.end_byte`);
  const data = decodeOutputBytes(chunk.data, `${path}.data`);
  if (
    (chunk.end_byte as number) <= (chunk.start_byte as number) ||
    (chunk.end_byte as number) - (chunk.start_byte as number) !== data.length
  ) {
    throw invalid(path, "a non-empty byte range matching data length");
  }
  chunk.data = data;
}

const PADDED_BASE64 =
  /^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$/u;
const BASE64_ALPHABET =
  "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

function decodeOutputBytes(value: unknown, path: string): Uint8Array {
  if (value instanceof Uint8Array) {
    return value;
  }
  const encoded = string(value, path);
  if (!PADDED_BASE64.test(encoded)) {
    throw invalid(path, "a canonical padded base64 string");
  }
  const padding = encoded.endsWith("==") ? 2 : encoded.endsWith("=") ? 1 : 0;
  if (padding > 0) {
    const symbol = encoded.charCodeAt(encoded.length - padding - 1);
    const value = BASE64_ALPHABET.indexOf(String.fromCharCode(symbol));
    const unusedBits = padding === 2 ? 4 : 2;
    if (value < 0 || (value & ((1 << unusedBits) - 1)) !== 0) {
      throw invalid(path, "a canonical padded base64 string");
    }
  }
  const decoded = Buffer.from(encoded, "base64");
  return new Uint8Array(decoded.buffer, decoded.byteOffset, decoded.byteLength);
}

function attachmentCommandId(value: unknown, path: string): void {
  unsignedInteger(value, path, 0xffff_ffff, 1);
}

function controlOutcome(value: unknown, path: string): void {
  const outcome = record(value, path);
  switch (discriminant(outcome, path)) {
    case "accepted":
      exactFields(outcome, path, ["type", "receipt"]);
      controlReceipt(outcome.receipt, `${path}.receipt`);
      return;
    case "rejected":
      exactFields(outcome, path, ["type", "failure"]);
      controlFailure(outcome.failure, `${path}.failure`);
      return;
    default:
      throw invalid(`${path}.type`, "a known control outcome");
  }
}

function controlReceipt(value: unknown, path: string): void {
  const receipt = record(value, path);
  switch (discriminant(receipt, path)) {
    case "input":
      exactFields(receipt, path, ["type", "range"]);
      appliedInputRange(receipt.range, `${path}.range`, true);
      return;
    case "resize":
      exactFields(receipt, path, ["type", "applied_size"]);
      terminalSize(receipt.applied_size, `${path}.applied_size`, true);
      return;
    case "signal":
      exactFields(receipt, path, ["type", "signal"]);
      if (string(receipt.signal, `${path}.signal`) !== "interrupt") {
        throw invalid(`${path}.signal`, '"interrupt"');
      }
      return;
    case "stop":
      exactFields(receipt, path, ["type", "disposition"]);
      if (
        string(receipt.disposition, `${path}.disposition`) !== "graceful" &&
        receipt.disposition !== "forced"
      ) {
        throw invalid(`${path}.disposition`, '"graceful" or "forced"');
      }
      return;
    default:
      throw invalid(`${path}.type`, "a known control receipt");
  }
}

function controlFailure(value: unknown, path: string): void {
  const failure = record(value, path);
  exactFields(failure, path, ["error", "disposition", "confirmed_input_bytes"]);
  if (failure.confirmed_input_bytes !== null) {
    safeUnsignedInteger(
      failure.confirmed_input_bytes,
      `${path}.confirmed_input_bytes`,
    );
    if (
      failure.disposition === "not_applied" &&
      failure.confirmed_input_bytes !== 0
    ) {
      throw invalid(
        `${path}.confirmed_input_bytes`,
        "zero for a command not applied",
      );
    }
  }
  protocolError(failure.error, `${path}.error`);
  const disposition = string(failure.disposition, `${path}.disposition`);
  if (disposition !== "not_applied" && disposition !== "unknown") {
    throw invalid(`${path}.disposition`, "a known command disposition");
  }
  // Pressure describes capacity, not whether a recoverable key was already
  // applied. Preserve owner-reported uncertainty when its ledger is busy.
}

function terminalSize(value: unknown, path: string, nonzero = false): void {
  const size = record(value, path);
  exactFields(size, path, ["cols", "rows"]);
  const minimum = nonzero ? 1 : 0;
  unsignedInteger(size.cols, `${path}.cols`, 0xffff, minimum);
  unsignedInteger(size.rows, `${path}.rows`, 0xffff, minimum);
}

function protocolError(value: unknown, path: string): void {
  const error = record(value, path);
  exactFields(error, path, [
    "code",
    "message",
    "creation_failure",
    "storage_failure",
  ]);
  const code = string(error.code, `${path}.code`);
  if (!ERROR_CODES.has(code as ErrorCode)) {
    throw invalid(`${path}.code`, "a known protocol error code");
  }
  string(error.message, `${path}.message`);
  if ("creation_failure" in error) {
    const failure = record(error.creation_failure, `${path}.creation_failure`);
    exactFields(failure, `${path}.creation_failure`, [
      "operation_key",
      "disposition",
    ]);
    const key = string(
      failure.operation_key,
      `${path}.creation_failure.operation_key`,
    );
    const length = Buffer.byteLength(key, "utf8");
    if (length === 0 || length > MAX_CREATE_OPERATION_KEY_BYTES)
      throw invalid(
        `${path}.creation_failure.operation_key`,
        "a nonempty creation key of at most 128 UTF-8 bytes",
      );
    if (
      failure.disposition !== "not_applied" &&
      failure.disposition !== "unknown"
    )
      throw invalid(
        `${path}.creation_failure.disposition`,
        "a known command disposition",
      );
  }
  if ("storage_failure" in error)
    storageFailure(error.storage_failure, `${path}.storage_failure`);
}

function storageFailure(value: unknown, path: string): void {
  const failure = record(value, path);
  exactFields(failure, path, [
    "stage",
    "sqlite_primary_code",
    "sqlite_extended_code",
    "system_errno",
    "transaction_outcome",
  ]);
  if (
    failure.stage !== null &&
    ![
      "open",
      "read",
      "start",
      "append",
      "finalize",
      "maintenance",
      "checkpoint",
    ].includes(string(failure.stage, `${path}.stage`))
  )
    throw invalid(`${path}.stage`, "a known storage failure stage or null");
  for (const field of [
    "sqlite_primary_code",
    "sqlite_extended_code",
    "system_errno",
  ] as const) {
    if (failure[field] !== null)
      unsignedInteger(failure[field], `${path}.${field}`, 0x7fffffff, 1);
  }
  if (
    !["not_started", "not_committed", "committed", "unknown"].includes(
      string(failure.transaction_outcome, `${path}.transaction_outcome`),
    )
  )
    throw invalid(
      `${path}.transaction_outcome`,
      "a known storage transaction outcome",
    );
}

function runId(value: unknown, path: string): void {
  canonicalUuid(value, path, "a canonical UUID Run id");
}

function canonicalUuid(
  value: unknown,
  path: string,
  expected = "a canonical UUID",
): void {
  const id = string(value, path);
  if (!CANONICAL_RUN_ID.test(id)) {
    throw invalid(path, expected);
  }
}

function tmuxId(value: unknown, prefix: "$" | "@" | "%", path: string): void {
  const id = string(value, path);
  if (!new RegExp(`^\\${prefix}[0-9]+$`).test(id)) {
    throw invalid(path, `a ${prefix}-prefixed tmux ID`);
  }
}

function discriminant(value: Record<string, unknown>, path: string): string {
  return string(value.type, `${path}.type`);
}

function record(value: unknown, path: string): Record<string, unknown> {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    throw invalid(path, "an object");
  }
  return value as Record<string, unknown>;
}

function exactFields(
  value: Record<string, unknown>,
  path: string,
  expected: readonly string[],
): void {
  const allowed = new Set(expected);
  for (const field of Object.keys(value)) {
    if (!allowed.has(field)) {
      throw invalid(`${path}.${field}`, "a declared wire field");
    }
  }
}

function array(value: unknown, path: string): readonly unknown[] {
  if (!Array.isArray(value)) {
    throw invalid(path, "an array");
  }
  return value;
}

function string(value: unknown, path: string): string {
  if (typeof value !== "string") {
    throw invalid(path, "a string");
  }
  return value;
}

function boolean(value: unknown, path: string): boolean {
  if (typeof value !== "boolean") {
    throw invalid(path, "a boolean");
  }
  return value;
}

function validateCursorValue(value: unknown, path: string): void {
  if (typeof value !== "number") {
    throw invalid(path, "a non-negative safe integer cursor");
  }
  validateCursor(value, path);
}

function safeUnsignedInteger(value: unknown, path: string): void {
  if (typeof value !== "number" || !Number.isSafeInteger(value) || value < 0) {
    throw invalid(path, "a non-negative safe integer");
  }
}

function unsignedInteger(
  value: unknown,
  path: string,
  maximum: number,
  minimum = 0,
): void {
  if (
    typeof value !== "number" ||
    !Number.isInteger(value) ||
    value < minimum ||
    value > maximum
  ) {
    throw invalid(path, `an integer from ${minimum} through ${maximum}`);
  }
}

function invalid(path: string, expected: string): CtxmuxInvalidFrameError {
  return new CtxmuxInvalidFrameError(path, expected);
}
