export {
  DocPuzzleClient,
  type DocPuzzleClientOptions,
  type ExtractBatchOptions,
  type ExtractLocalOptions,
  type ExtractSyncOptions,
  type SubmitJobOptions,
  type WatchJobOptions,
} from "./client";
export {
  DocPuzzleError,
  isDocPuzzleError,
  type DocPuzzleErrorCode,
} from "./errors";
export type {
  BatchItemCompleted,
  BatchItemEvent,
  BatchItemFailed,
  BatchSummaryEvent,
  BlockDescriptor,
  BlockPayloadMap,
  CreateJobResponse,
  HealthResponse,
  JobCompletedEvent,
  JobEvent,
  JobFailedEvent,
  JobProgressEvent,
  JobStatus,
  KnownBlockName,
  PartyAddress,
  StageTimings,
  SwissQRBillSchema,
  SyncExtractResponse,
} from "./types";
