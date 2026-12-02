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

export interface JobCompletedEvent<TPayload> extends BaseJobEvent {
  status: "COMPLETED";
  sha256?: string;
  payload: TPayload;
  confidence: number;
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
}

export interface BlockDescriptor {
  name: string;
  version: string;
  description: string;
  supported_mimes: string[];
  max_concurrency: number;
  healthy: boolean;
  output_json_schema: Record<string, unknown>;
}

export interface HealthResponse {
  status: "ok" | "degraded";
  ingest: boolean;
  blocks: Record<string, boolean>;
}

export type {
  BlockPayloadMap,
  KnownBlockName,
  PartyAddress,
  SwissQRBillSchema,
} from "./generated/blocks";
