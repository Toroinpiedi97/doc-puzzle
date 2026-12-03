export type DocPuzzleErrorCode =
  | "INVALID_ARGUMENT"
  | "SCHEMA_VALIDATION_FAILED"
  | "UNKNOWN_ERROR"
  | "WATCH_TIMEOUT"
  | "NETWORK_ERROR"
  | "UPLOAD_TIMEOUT"
  | "HTTP_ERROR"
  | "SSE_UNAVAILABLE"
  | "SSE_RECONNECT_EXHAUSTED"
  | "SSE_MALFORMED_FRAME"
  | "ABORTED"
  | "PIPELINE_FAILED"
  | "DOCUMENT_QUARANTINED"
  | "RATE_LIMITED"
  | "OWNER_CONCURRENCY_LIMIT"
  | (string & {});

export class DocPuzzleError extends Error {
  public readonly code: DocPuzzleErrorCode;
  public readonly retryable: boolean;
  public readonly httpStatus?: number;
  public readonly jobId?: string;
  public readonly requestId?: string;

  constructor(params: {
    code: DocPuzzleErrorCode;
    message: string;
    retryable: boolean;
    httpStatus?: number;
    jobId?: string;
    requestId?: string;
    cause?: unknown;
  }) {
    super(params.message, { cause: params.cause });
    this.name = "DocPuzzleError";
    this.code = params.code;
    this.retryable = params.retryable;
    this.httpStatus = params.httpStatus;
    this.jobId = params.jobId;
    this.requestId = params.requestId;
  }
}

export function isDocPuzzleError(err: unknown): err is DocPuzzleError {
  return err instanceof DocPuzzleError;
}
