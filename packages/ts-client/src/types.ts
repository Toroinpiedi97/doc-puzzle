export type JobStatus =
  | "QUEUED"
  | "PROCESSING"
  | "COMPLETED"
  | "FAILED"
  | "CANCELED";

interface BaseJobEvent {
  job_id: string;
  seq: number;
  block_name?: string;
  timestamp: string;
}

export interface JobProgressEvent extends BaseJobEvent {
  status: "QUEUED" | "PROCESSING";
}

export interface StageTimings {
  upload_ms?: number;
  queue_wait_ms: number;
  ingest_ms: number;
  block_wait_ms: number;
  extract_ms: number;
  total_ms: number;
  cache_hit: boolean;
  coalesced?: boolean;
}

export interface JobCompletedEvent<TPayload> extends BaseJobEvent {
  status: "COMPLETED";
  sha256?: string;
  payload: TPayload;
  confidence: number;
  timings?: StageTimings;
}

export interface JobFailedEvent extends BaseJobEvent {
  status: "FAILED" | "CANCELED";
  error_code: string;
  error_message: string;
  retryable: boolean;
}

export type JobEvent<TPayload = unknown> =
  | JobProgressEvent
  | JobCompletedEvent<TPayload>
  | JobFailedEvent;

export interface CreateJobResponse {
  job_id: string;
}

export interface SyncExtractResponse<TPayload = unknown> {
  job_id: string;
  block_name: string;
  sha256: string;
  mime: string;
  payload: TPayload;
  confidence: number;
  timings?: StageTimings;
}

export interface BatchItemCompleted<TPayload = unknown> {
  index: number;
  filename: string;
  job_id: string;
  status: "COMPLETED";
  sha256?: string;
  payload: TPayload;
  confidence: number;
  timings?: StageTimings;
}

export interface BatchItemFailed {
  index: number;
  filename: string;
  job_id: string;
  status: "FAILED";
  error_code: string;
  error_message: string;
  retryable: boolean;
}

export type BatchItemEvent<TPayload = unknown> =
  | BatchItemCompleted<TPayload>
  | BatchItemFailed;

export interface BatchSummaryEvent {
  total: number;
  succeeded: number;
  failed: number;
  duration_ms: number;
}

export interface BlockDescriptor {
  name: string;
  version: string;
  description: string;
  supported_mimes: string[];
  max_concurrency: number;
  replicas: number;
  healthy_replicas: number;
  needs_text: boolean;
  startup?: "eager" | "lazy";
  state?: "RUNNING" | "SLEEPING" | "DEGRADED";
  healthy: boolean;
  output_json_schema: Record<string, unknown>;
}

export interface HealthResponse {
  status: "ok" | "degraded";
  ingest: boolean;
  blocks: Record<string, boolean>;
}

export interface ReloadReport {
  added: string[];
  updated: string[];
  removed: string[];
  errors?: Record<string, string>;
}

export type {
  BlockPayloadMap,
  KnownBlockName,
  PartyAddress,
  SwicoS1BillingInfo,
  SwissQRBillSchema,
} from "./generated/blocks";
