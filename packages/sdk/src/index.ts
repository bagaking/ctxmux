export { TerminalReplyProjector } from "./terminal-reply-projector.js";
export { ClipboardChannel, clipboardKey } from "./clipboard.js";
export type { ClipboardAction } from "./generated/ClipboardAction.js";
export type { ClipboardKey } from "./generated/ClipboardKey.js";
export type { ClipboardOutcome } from "./generated/ClipboardOutcome.js";
export type { ClipboardRange } from "./generated/ClipboardRange.js";
export { InputChannel } from "./input-channel.js";
export {
  Attachment,
  CtxmuxClient,
  CtxmuxCommandError,
  CtxmuxInvalidFrameError,
  CtxmuxProtocolError,
  CtxmuxRuntimeIdentityMismatchError,
  CtxmuxTerminalSeedResourceError,
  CtxmuxUnsupportedCapabilityError,
  createOperationKey,
  inputOperationKey,
} from "./client.js";
export { CtxmuxAttachmentObservationUnavailableError } from "./attachment.js";
export type {
  AttachmentViewResources,
  AttachmentViewResourcePolicy,
} from "./attachment.js";
export type {
  AttachmentEvent,
  AttachmentGapEvent,
  AttachmentGapObservation,
  AttachmentGapQueue,
  AttachmentGapLocalPressure,
} from "./gap-observation.js";
export type { OutputGapCauses } from "./generated/OutputGapCauses.js";
export { stopOperationKey } from "./stop-operation.js";
export type {
  AttachmentControlAccepted,
  ByteInput,
  ControlAccepted,
  CtxmuxClientOptions,
  InputReceipt,
  InputReceiptQuery,
  RecoverableInputOperation,
  RecoverableStopAttachment,
  ResizeReceipt,
  RunPage,
  RuntimeCapabilityRequirements,
  TerminalReadResult,
  TerminalSeedLimits,
  SignalReceipt,
  StopReceipt,
} from "./client.js";
export type { RecoverableStopOperation } from "./stop-operation.js";
export {
  DEFAULT_RUNTIME_ACTIVATION_TIMEOUT_MS,
  RUNTIME_ACTIVATION_SHUTDOWN_GRACE_MS,
  CtxmuxActivationConflictError,
  CtxmuxActivationError,
  CtxmuxActivationLaunchError,
  CtxmuxActivationOwnershipError,
  CtxmuxActivationReadinessError,
  CtxmuxActivationTargetError,
  RuntimeActivation,
  RuntimeActivationPending,
  activateRuntime,
  connectOrActivate,
} from "./activation.js";
export type {
  RuntimeActivationDisposeOptions,
  RuntimeActivationEnvironment,
  RuntimeActivationErrorCode,
  RuntimeActivationOptions,
  RuntimeActivationObservation,
  RuntimeActivationWaitOptions,
  RuntimeResourceLimits,
  RuntimeActivationTargetKind,
  RuntimeActivationConflictReason,
  RuntimeChildDisposition,
  RuntimeChildDispositionOptions,
} from "./activation.js";
export {
  INTEGRATION_API_VERSION,
  IntegrationCapabilityError,
  IntegrationMaterializationError,
  IntegrationProvenanceError,
  IntegrationUnavailableError,
  registerIntegration,
} from "./integration.js";
export type {
  AvailableIntegrationDetection,
  Integration,
  IntegrationCapability,
  IntegrationDetection,
  IntegrationDetectionOptions,
  IntegrationMaterializationFailure,
  IntegrationObserver,
  IntegrationOperationOptions,
  IntegrationProvenanceFailure,
  IntegrationSemanticEvent,
  IntegrationUnavailableReason,
  LevelBForkPlan,
  RegisteredIntegration,
  UnavailableIntegrationDetection,
} from "./integration.js";
export {
  MAX_CREATE_OPERATION_KEY_BYTES,
  MAX_FRAME_BYTES,
  MAX_INPUT_OPERATION_KEY_BYTES,
  MAX_STOP_OPERATION_KEY_BYTES,
  MAX_RUNTIME_BUILD_ID_BYTES,
  MAX_RUNTIME_CAPABILITY_VERSION,
  PROTOCOL_VERSION,
  REMOTE_ENDPOINT_CONTRACT_VERSION,
  RUNTIME_CAPABILITY_NATIVE_EXECUTE_MATERIALIZED_LEVEL_B,
  RUNTIME_CAPABILITY_NATIVE_FORK_LEVEL_A,
  RUNTIME_CAPABILITY_NATIVE_INPUT_CHANNEL,
  RUNTIME_CAPABILITY_NATIVE_INPUT_RANGE,
  RUNTIME_CAPABILITY_NATIVE_INPUT_RECEIPT,
  RUNTIME_CAPABILITY_NATIVE_TERMINAL_REPLIES,
  NATIVE_TERMINAL_REPLY_VERSION,
  RUNTIME_CAPABILITY_NATIVE_CLIPBOARD,
  NATIVE_CLIPBOARD_VERSION,
  RUNTIME_CAPABILITY_NATIVE_RECOVERABLE_INPUT,
  RUNTIME_CAPABILITY_NATIVE_RECOVERABLE_STOP,
  RUNTIME_CAPABILITY_OUTPUT_PAGE,
  RUNTIME_CAPABILITY_NATIVE_TERMINAL_READ_POSITION,
  RUNTIME_CAPABILITY_NATIVE_LIST_LIVE,
  RUNTIME_CAPABILITY_FOREGROUND_OBSERVATION,
  RUNTIME_CAPABILITY_STORAGE_OBSERVATION,
  RUNTIME_CAPABILITY_CREATION_OBSERVATION,
  RUNTIME_CAPABILITY_CREATION_RETIREMENT,
  RUNTIME_CAPABILITY_NATIVE_START,
  RUNTIME_CAPABILITY_PERSISTENT_STATE,
  RUNTIME_CAPABILITY_PLANNED_EXEC_UPGRADE_CONTINUITY,
  RUNTIME_CAPABILITY_TMUX_DISCOVER,
  RUNTIME_CAPABILITY_TMUX_IMPORT,
} from "./generated/constants.js";
export type { AttachedHeader } from "./generated/AttachedHeader.js";
export type { AttachedSnapshot } from "./generated/AttachedSnapshot.js";
export type { AppliedInputRange } from "./generated/AppliedInputRange.js";
export type { InputReceiptKey } from "./generated/InputReceiptKey.js";
export type { InputReceiptObservation } from "./generated/InputReceiptObservation.js";
export type { AttachmentCommandId } from "./generated/AttachmentCommandId.js";
export type { ClientFrame } from "./generated/ClientFrame.js";
export type { CommandDisposition } from "./generated/CommandDisposition.js";
export type { ControlFailure } from "./generated/ControlFailure.js";
export type { ControlOutcome } from "./generated/ControlOutcome.js";
export type { ControlReceipt } from "./generated/ControlReceipt.js";
export type { CreateOperationKey } from "./generated/CreateOperationKey.js";
export type { CreationRetirement } from "./generated/CreationRetirement.js";
export type { CreationRetirementObservation } from "./generated/CreationRetirementObservation.js";
export type { CreationObservation } from "./generated/CreationObservation.js";
export type { DaemonInstanceId } from "./generated/DaemonInstanceId.js";
export type { ErrorCode } from "./generated/ErrorCode.js";
export type { ForkFidelity } from "./generated/ForkFidelity.js";
export type { ForkPlan } from "./generated/ForkPlan.js";
export type { InterruptionReason } from "./generated/InterruptionReason.js";
export type { InputCursorPolicy } from "./generated/InputCursorPolicy.js";
export type { InputOperationKey } from "./generated/InputOperationKey.js";
export type { NativeInputPhase } from "./generated/NativeInputPhase.js";
export type { NativeInputStatus } from "./generated/NativeInputStatus.js";
export type { NativeOutputStatus } from "./generated/NativeOutputStatus.js";
export type { NativeOwnerStatus } from "./generated/NativeOwnerStatus.js";
export type { NativeOwnerIoStage } from "./generated/NativeOwnerIoStage.js";
export type { NativeServiceFailure } from "./generated/NativeServiceFailure.js";
export type { NativeServiceSnapshot } from "./generated/NativeServiceSnapshot.js";
export type { NativeTerminalFault } from "./generated/NativeTerminalFault.js";
export type { NativeTerminalFaultStage } from "./generated/NativeTerminalFaultStage.js";
export type { OutputChunk } from "./generated/OutputChunk.js";
export type { OutputReplay } from "./generated/OutputReplay.js";
export type { OutputReplayHeader } from "./generated/OutputReplayHeader.js";
export type { ProtocolError } from "./generated/ProtocolError.js";
export type { CreationFailure } from "./generated/CreationFailure.js";
export type { StorageFailure } from "./generated/StorageFailure.js";
export type { StorageFailureStage } from "./generated/StorageFailureStage.js";
export type { StorageTransactionOutcome } from "./generated/StorageTransactionOutcome.js";
export type { RecoverableStop } from "./generated/RecoverableStop.js";
export type { ReplayCapability } from "./generated/ReplayCapability.js";
export type { Request } from "./generated/Request.js";
export type { Response } from "./generated/Response.js";
export type { RunBackend } from "./generated/RunBackend.js";
export type { RunForegroundObservation } from "./generated/RunForegroundObservation.js";
export type { ForegroundProcess } from "./generated/ForegroundProcess.js";
export type { RunBackendKind } from "./generated/RunBackendKind.js";
export type { RunCapabilities } from "./generated/RunCapabilities.js";
export type { RunId } from "./generated/RunId.js";
export type { RunInfo } from "./generated/RunInfo.js";
export type { RunInputKind } from "./generated/RunInputKind.js";
export type { RunInputReference } from "./generated/RunInputReference.js";
export type { RunLineage } from "./generated/RunLineage.js";
export type { RunSpec } from "./generated/RunSpec.js";
export type { RunState } from "./generated/RunState.js";
export type { RunSummary } from "./generated/RunSummary.js";
export type { RuntimeBuildId } from "./generated/RuntimeBuildId.js";
export type { RuntimeId } from "./generated/RuntimeId.js";
export type { RuntimeIdPersistence } from "./generated/RuntimeIdPersistence.js";
export type { RuntimeIdentity } from "./generated/RuntimeIdentity.js";
export type { RunSignal } from "./generated/RunSignal.js";
export type { RunEvent } from "./generated/RunEvent.js";
export type { ServerFrame } from "./generated/ServerFrame.js";
export type { StopDisposition } from "./generated/StopDisposition.js";
export type { StopOperationKey } from "./generated/StopOperationKey.js";
export type { TerminalSize } from "./generated/TerminalSize.js";
export type { TmuxPaneInfo } from "./generated/TmuxPaneInfo.js";
export type { TmuxRunEvent } from "./generated/TmuxRunEvent.js";

import { PROTOCOL_VERSION } from "./generated/constants.js";
import type { RunSpec } from "./generated/RunSpec.js";
import type { RunInputReference } from "./generated/RunInputReference.js";
import type { TerminalSize } from "./generated/TerminalSize.js";

/** Version information reported by an SDK client boundary. */
export interface VersionInfo {
  readonly product: string;
  readonly protocol: typeof PROTOCOL_VERSION;
}

/** Construct SDK version information without creating runtime state. */
export function versionInfo(product: string): VersionInfo {
  if (product.length === 0) {
    throw new TypeError("product version must not be empty");
  }

  return { product, protocol: PROTOCOL_VERSION };
}

/** Fill the portable defaults required by the current protocol generation. */
export function defineRun(
  program: string,
  options: {
    readonly args?: readonly string[];
    readonly cwd?: string | null;
    readonly env?: Readonly<Record<string, string>>;
    /** Launch geometry. Omitting it here is an explicit choice of 80x24. */
    readonly initialSize?: TerminalSize;
    readonly declaredInputs?: readonly RunInputReference[];
  } = {},
): RunSpec {
  if (program.length === 0) {
    throw new TypeError("Run program must not be empty");
  }
  return {
    program,
    args: [...(options.args ?? [])],
    cwd: options.cwd ?? null,
    env: { ...(options.env ?? {}) },
    initial_size: options.initialSize ?? { cols: 80, rows: 24 },
    declared_inputs: [...(options.declaredInputs ?? [])],
  };
}

export type { TerminalContinuation } from "./generated/TerminalContinuation.js";
export type { TerminalReadPosition } from "./generated/TerminalReadPosition.js";
export type { TerminalCheckpointHeader } from "./generated/TerminalCheckpointHeader.js";
export type { TerminalResize } from "./generated/TerminalResize.js";
export type { AttachmentView } from "./generated/AttachmentView.js";
export type { TerminalCheckpointUnavailableReason } from "./generated/TerminalCheckpointUnavailableReason.js";

export type { DiagnosticsSnapshot } from "./generated/DiagnosticsSnapshot.js";
export type { DiagnosticsSinkState } from "./generated/DiagnosticsSinkState.js";

export type { RunStorageObservation } from "./generated/RunStorageObservation.js";
export type { RunPersistenceObservation } from "./generated/RunPersistenceObservation.js";
export type { RunStoragePolicy } from "./generated/RunStoragePolicy.js";

export type { TerminalReplyProjection } from "./generated/TerminalReplyProjection.js";
export type { TerminalReplyProfile } from "./generated/TerminalReplyProfile.js";
export type { TerminalDefaultColors } from "./generated/TerminalDefaultColors.js";
export type { TerminalReplyOutcome } from "./generated/TerminalReplyOutcome.js";
export type { TerminalReplyReceipt } from "./generated/TerminalReplyReceipt.js";
export type { TerminalReplyObservation } from "./generated/TerminalReplyObservation.js";
export type { OutputPage } from "./generated/OutputPage.js";
export type { TerminalDelta } from "./generated/TerminalDelta.js";
