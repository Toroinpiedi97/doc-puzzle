import { DocPuzzleError } from "./errors";
import type {
  BatchItemEvent,
  BatchSummaryEvent,
  BlockDescriptor,
  BlockPayloadMap,
  CreateJobResponse,
  HealthResponse,
  JobCompletedEvent,
  JobEvent,
  JobProgressEvent,
  KnownBlockName,
  ReloadReport,
  SyncExtractResponse,
} from "./types";

export interface DocPuzzleClientOptions {
  baseUrl: string;
  token?: string;
  getHeaders?: () => Record<string, string> | Promise<Record<string, string>>;
  fetchImpl?: typeof fetch;
  uploadTimeoutMs?: number;
  extractTimeoutMs?: number;
  watchTimeoutMs?: number;
  maxReconnectAttempts?: number;
  reconnectBaseDelayMs?: number;
}

export interface ExtractSyncOptions<TPayload = unknown> {
  file: File | Blob;
  filename?: string;
  blockName: string;
  hints?: Record<string, string>;
  parsePayload?: (raw: unknown) => TPayload;
  signal?: AbortSignal;
}

export interface ExtractBatchOptions<TPayload = unknown> {
  files: Array<File | { file: Blob; filename: string }>;
  blockName: string;
  hints?: Record<string, string>;
  onItem?: (item: BatchItemEvent<TPayload>) => void;
  parsePayload?: (raw: unknown) => TPayload;
  signal?: AbortSignal;
}

export interface ExtractLocalOptions<TPayload = unknown> {
  filePath: string;
  blockName: string;
  hints?: Record<string, string>;
  parsePayload?: (raw: unknown) => TPayload;
  signal?: AbortSignal;
}

export interface SubmitJobOptions {
  file: File | Blob;
  filename?: string;
  blockName: string;
  hints?: Record<string, string>;
  idempotencyKey?: string;
  signal?: AbortSignal;
}

export interface WatchJobOptions<TPayload> {
  jobId: string;
  onEvent?: (event: JobEvent<TPayload>) => void;
  onReconnect?: (attempt: number, delayMs: number) => void;
  parsePayload?: (raw: unknown) => TPayload;
  signal?: AbortSignal;
}

export class DocPuzzleClient {
  private readonly baseUrl: string;
  private readonly token?: string;
  private readonly getHeaders?: DocPuzzleClientOptions["getHeaders"];
  private readonly fetchImpl: typeof fetch;
  private readonly uploadTimeoutMs: number;
  private readonly extractTimeoutMs: number;
  private readonly watchTimeoutMs: number;
  private readonly maxReconnectAttempts: number;
  private readonly reconnectBaseDelayMs: number;

  constructor(options: DocPuzzleClientOptions) {
    this.baseUrl = options.baseUrl.replace(/\/+$/, "");
    this.token = options.token;
    this.getHeaders = options.getHeaders;
    this.fetchImpl = options.fetchImpl ?? globalThis.fetch.bind(globalThis);
    this.uploadTimeoutMs = options.uploadTimeoutMs ?? 30_000;
    this.extractTimeoutMs = options.extractTimeoutMs ?? 120_000;
    this.watchTimeoutMs = options.watchTimeoutMs ?? 130_000;
    this.maxReconnectAttempts = options.maxReconnectAttempts ?? 5;
    this.reconnectBaseDelayMs = options.reconnectBaseDelayMs ?? 400;
  }

  private async buildHeaders(extra?: Record<string, string>): Promise<Record<string, string>> {
    const headers: Record<string, string> = {};
    if (this.token) {
      headers["Authorization"] = `Bearer ${this.token}`;
    }
    if (this.getHeaders) {
      Object.assign(headers, await this.getHeaders());
    }
    if (extra) {
      Object.assign(headers, extra);
    }
    return headers;
  }

  public async health(signal?: AbortSignal): Promise<HealthResponse> {
    const res = await this.fetchImpl(`${this.baseUrl}/v1/health`, {
      method: "GET",
      headers: await this.buildHeaders(),
      signal,
    });
    if (!res.ok) {
      throw await httpResponseToError(res);
    }
    return (await res.json()) as HealthResponse;
  }

  public async listBlocks(signal?: AbortSignal): Promise<BlockDescriptor[]> {
    const res = await this.fetchImpl(`${this.baseUrl}/v1/blocks`, {
      method: "GET",
      headers: await this.buildHeaders(),
      signal,
    });
    if (!res.ok) {
      throw await httpResponseToError(res);
    }
    const data = (await res.json()) as { blocks: BlockDescriptor[] };
    return data.blocks ?? [];
  }

  public async reloadBlocks(signal?: AbortSignal): Promise<ReloadReport> {
    const res = await this.fetchImpl(`${this.baseUrl}/v1/admin/reload`, {
      method: "POST",
      headers: await this.buildHeaders(),
      signal,
    });
    if (!res.ok) {
      throw await httpResponseToError(res);
    }
    return (await res.json()) as ReloadReport;
  }

  public async extractKnownBlock<K extends KnownBlockName>(
    options: Omit<ExtractSyncOptions<BlockPayloadMap[K]>, "blockName"> & { blockName: K },
  ): Promise<SyncExtractResponse<BlockPayloadMap[K]>> {
    return this.extractSync<BlockPayloadMap[K]>(options);
  }

  public async extractSync<TPayload = unknown>(
    options: ExtractSyncOptions<TPayload>,
  ): Promise<SyncExtractResponse<TPayload>> {
    const form = buildUploadForm(options);
    const { signal, cleanup, isTimedOut } = createTimeoutSignal(
      this.extractTimeoutMs,
      options.signal,
    );

    try {
      const response = await this.fetchImpl(`${this.baseUrl}/v1/extract`, {
        method: "POST",
        headers: await this.buildHeaders(),
        body: form,
        signal,
      });

      if (!response.ok) {
        throw await httpResponseToError(response);
      }

      const raw = (await response.json()) as SyncExtractResponse<unknown>;
      const parsedPayload = safeParsePayload(raw.payload, options.parsePayload, raw.job_id);
      return { ...raw, payload: parsedPayload };
    } catch (err) {
      throw normalizeFetchError(err, isTimedOut(), options.signal?.aborted, this.extractTimeoutMs);
    } finally {
      cleanup();
    }
  }

  public async extractLocal<TPayload = unknown>(
    options: ExtractLocalOptions<TPayload>,
  ): Promise<SyncExtractResponse<TPayload>> {
    if (!options.blockName.trim() || !options.filePath.trim()) {
      throw new DocPuzzleError({
        code: "INVALID_ARGUMENT",
        message: "blockName e filePath obbligatori",
        retryable: false,
      });
    }
    const { signal, cleanup, isTimedOut } = createTimeoutSignal(
      this.extractTimeoutMs,
      options.signal,
    );

    try {
      const response = await this.fetchImpl(`${this.baseUrl}/v1/extract/local`, {
        method: "POST",
        headers: await this.buildHeaders({ "Content-Type": "application/json" }),
        body: JSON.stringify({
          block_name: options.blockName,
          file_path: options.filePath,
          hints: options.hints,
        }),
        signal,
      });

      if (!response.ok) {
        throw await httpResponseToError(response);
      }

      const raw = (await response.json()) as SyncExtractResponse<unknown>;
      const parsedPayload = safeParsePayload(raw.payload, options.parsePayload, raw.job_id);
      return { ...raw, payload: parsedPayload };
    } catch (err) {
      throw normalizeFetchError(err, isTimedOut(), options.signal?.aborted, this.extractTimeoutMs);
    } finally {
      cleanup();
    }
  }

  public async extractBatch<TPayload = unknown>(
    options: ExtractBatchOptions<TPayload>,
  ): Promise<{ items: Array<BatchItemEvent<TPayload>>; summary: BatchSummaryEvent }> {
    if (!options.blockName.trim()) {
      throw new DocPuzzleError({
        code: "INVALID_ARGUMENT",
        message: "blockName obbligatorio",
        retryable: false,
      });
    }
    if (!options.files || options.files.length === 0) {
      throw new DocPuzzleError({
        code: "INVALID_ARGUMENT",
        message: "Almeno un file richiesto per extractBatch",
        retryable: false,
      });
    }

    const form = new FormData();
    form.append("block_name", options.blockName);
    if (options.hints && Object.keys(options.hints).length > 0) {
      form.append("hints", JSON.stringify(options.hints));
    }
    options.files.forEach((entry, idx) => {
      if (typeof File !== "undefined" && entry instanceof File) {
        form.append("files", entry, entry.name);
      } else {
        const obj = entry as { file: Blob; filename: string };
        form.append("files", obj.file, obj.filename || `file-${idx}.bin`);
      }
    });

    const { signal, cleanup, isTimedOut } = createTimeoutSignal(
      this.watchTimeoutMs,
      options.signal,
    );

    try {
      const response = await this.fetchImpl(`${this.baseUrl}/v1/extract/batch`, {
        method: "POST",
        headers: await this.buildHeaders({ Accept: "text/event-stream" }),
        body: form,
        signal,
      });
      if (!response.ok) {
        throw await httpResponseToError(response);
      }
      if (!response.body) {
        throw new DocPuzzleError({
          code: "SSE_UNAVAILABLE",
          message: "Stream SSE batch privo di body",
          retryable: true,
        });
      }

      const items: Array<BatchItemEvent<TPayload>> = [];
      let summary: BatchSummaryEvent | null = null;

      const reader = response.body.getReader();
      const decoder = new TextDecoder();
      let buffer = "";

      while (true) {
        const { value, done } = await reader.read();
        if (done) break;
        buffer += decoder.decode(value, { stream: true }).replace(/\r\n/g, "\n");
        const frames = buffer.split("\n\n");
        buffer = frames.pop() ?? "";

        for (const frame of frames) {
          let eventType = "";
          const dataLines: string[] = [];
          for (const line of frame.split("\n")) {
            if (line.startsWith("event:")) {
              eventType = line.slice(6).trim();
            } else if (line.startsWith("data:")) {
              dataLines.push(line.slice(5).trimStart());
            }
          }
          if (dataLines.length === 0) continue;
          const rawJson = dataLines.join("\n");

          if (eventType === "batch_item") {
            const rawItem = JSON.parse(rawJson) as BatchItemEvent<unknown>;
            const finalItem: BatchItemEvent<TPayload> =
              rawItem.status === "COMPLETED"
                ? {
                    ...rawItem,
                    payload: safeParsePayload(rawItem.payload, options.parsePayload, rawItem.job_id),
                  }
                : rawItem;
            items.push(finalItem);
            options.onItem?.(finalItem);
          } else if (eventType === "batch_summary") {
            summary = JSON.parse(rawJson) as BatchSummaryEvent;
          }
        }
      }

      return {
        items,
        summary: summary ?? {
          total: items.length,
          succeeded: items.filter((i) => i.status === "COMPLETED").length,
          failed: items.filter((i) => i.status === "FAILED").length,
          duration_ms: 0,
        },
      };
    } catch (err) {
      throw normalizeFetchError(err, isTimedOut(), options.signal?.aborted, this.watchTimeoutMs);
    } finally {
      cleanup();
    }
  }

  public async submitJob(options: SubmitJobOptions): Promise<string> {
    const form = buildUploadForm(options);
    const extra: Record<string, string> = {};
    if (options.idempotencyKey) {
      extra["Idempotency-Key"] = options.idempotencyKey;
    }

    const { signal, cleanup, isTimedOut } = createTimeoutSignal(
      this.uploadTimeoutMs,
      options.signal,
    );

    try {
      const response = await this.fetchImpl(`${this.baseUrl}/v1/jobs`, {
        method: "POST",
        headers: await this.buildHeaders(extra),
        body: form,
        signal,
      });

      if (!response.ok) {
        throw await httpResponseToError(response);
      }

      const data = (await response.json()) as Partial<CreateJobResponse>;
      if (!data.job_id) {
        throw new DocPuzzleError({
          code: "HTTP_ERROR",
          message: "Risposta gateway priva di job_id",
          retryable: false,
        });
      }
      return data.job_id;
    } catch (err) {
      throw normalizeFetchError(err, isTimedOut(), options.signal?.aborted, this.uploadTimeoutMs);
    } finally {
      cleanup();
    }
  }

  public async getJob<TPayload = unknown>(
    jobId: string,
    signal?: AbortSignal,
  ): Promise<JobEvent<TPayload>> {
    const res = await this.fetchImpl(`${this.baseUrl}/v1/jobs/${encodeURIComponent(jobId)}`, {
      method: "GET",
      headers: await this.buildHeaders(),
      signal,
    });
    if (!res.ok) {
      throw await httpResponseToError(res, jobId);
    }
    return (await res.json()) as JobEvent<TPayload>;
  }

  public async cancelJob(jobId: string): Promise<void> {
    await this.fetchImpl(`${this.baseUrl}/v1/jobs/${encodeURIComponent(jobId)}`, {
      method: "DELETE",
      headers: await this.buildHeaders(),
    }).catch(() => {});
  }

  public async watchJob<TPayload = unknown>(
    options: WatchJobOptions<TPayload>,
  ): Promise<JobCompletedEvent<TPayload>> {
    const { signal, cleanup, isTimedOut } = createTimeoutSignal(
      this.watchTimeoutMs,
      options.signal,
    );

    let lastSeq = 0;
    let attempt = 0;

    try {
      while (true) {
        if (signal.aborted) {
          throw new DocPuzzleError({
            code: isTimedOut() ? "WATCH_TIMEOUT" : "ABORTED",
            message: isTimedOut() ? "Timeout ascolto job" : "Ascolto annullato dal client",
            retryable: isTimedOut(),
            jobId: options.jobId,
          });
        }

        try {
          const url = `${this.baseUrl}/v1/jobs/${encodeURIComponent(options.jobId)}/stream?after=${lastSeq}`;
          const res = await this.fetchImpl(url, {
            method: "GET",
            headers: await this.buildHeaders({ Accept: "text/event-stream" }),
            signal,
          });

          if (!res.ok) {
            throw await httpResponseToError(res, options.jobId);
          }
          if (!res.body) {
            throw new DocPuzzleError({
              code: "SSE_UNAVAILABLE",
              message: "Stream SSE privo di body",
              retryable: true,
              jobId: options.jobId,
            });
          }

          const reader = res.body.getReader();
          const decoder = new TextDecoder();
          let buffer = "";

          while (true) {
            const { value, done } = await reader.read();
            if (done) break;
            buffer += decoder.decode(value, { stream: true }).replace(/\r\n/g, "\n");

            const frames = buffer.split("\n\n");
            buffer = frames.pop() ?? "";

            for (const frame of frames) {
              const dataLines = frame
                .split("\n")
                .filter((line) => line.startsWith("data:"))
                .map((line) => line.slice(5).trimStart());

              if (dataLines.length === 0) continue;

              const rawJson = dataLines.join("\n");
              let parsed: JobEvent<unknown>;
              try {
                parsed = JSON.parse(rawJson) as JobEvent<unknown>;
              } catch (err) {
                throw new DocPuzzleError({
                  code: "SSE_MALFORMED_FRAME",
                  message: "Frame SSE JSON non valido",
                  retryable: false,
                  jobId: options.jobId,
                  cause: err,
                });
              }

              // Reset reconnect counter only after a valid frame
              attempt = 0;
              if (parsed.seq <= lastSeq) continue;
              lastSeq = parsed.seq;

              if (parsed.status === "COMPLETED") {
                const payload = safeParsePayload(parsed.payload, options.parsePayload, options.jobId);
                const completed: JobCompletedEvent<TPayload> = { ...parsed, payload };
                options.onEvent?.(completed);
                return completed;
              }

              if (parsed.status === "FAILED" || parsed.status === "CANCELED") {
                options.onEvent?.(parsed);
                throw new DocPuzzleError({
                  code: parsed.error_code || (parsed.status === "CANCELED" ? "ABORTED" : "PIPELINE_FAILED"),
                  message: parsed.error_message || "Elaborazione fallita",
                  retryable: parsed.retryable,
                  jobId: options.jobId,
                });
              }

              options.onEvent?.(parsed);
            }
          }

          // Stream closed before terminal event; check polling snapshot once
          const snap = await this.getJob<unknown>(options.jobId, signal);
          if (snap.status === "COMPLETED") {
            const payload = safeParsePayload(snap.payload, options.parsePayload, options.jobId);
            const completed: JobCompletedEvent<TPayload> = { ...snap, payload };
            options.onEvent?.(completed);
            return completed;
          }
          if (snap.status === "FAILED" || snap.status === "CANCELED") {
            options.onEvent?.(snap);
            throw new DocPuzzleError({
              code: snap.error_code || "PIPELINE_FAILED",
              message: snap.error_message || "Elaborazione fallita",
              retryable: snap.retryable,
              jobId: options.jobId,
            });
          }

          throw new DocPuzzleError({
            code: "SSE_UNAVAILABLE",
            message: "Stream SSE chiuso prima del completamento",
            retryable: true,
            jobId: options.jobId,
          });
        } catch (err) {
          if (err instanceof DocPuzzleError && !err.retryable) {
            throw err;
          }
          if (signal.aborted) {
            throw new DocPuzzleError({
              code: isTimedOut() ? "WATCH_TIMEOUT" : "ABORTED",
              message: isTimedOut() ? "Timeout ascolto job" : "Ascolto annullato dal client",
              retryable: isTimedOut(),
              jobId: options.jobId,
              cause: err,
            });
          }

          if (attempt >= this.maxReconnectAttempts) {
            throw new DocPuzzleError({
              code: "SSE_RECONNECT_EXHAUSTED",
              message: `Stream SSE interrotto dopo ${attempt} tentativi`,
              retryable: true,
              jobId: options.jobId,
              cause: err,
            });
          }

          attempt += 1;
          const base = this.reconnectBaseDelayMs * 2 ** (attempt - 1);
          const jitter = Math.floor(Math.random() * 150);
          const delayMs = Math.min(base + jitter, 10_000);
          options.onReconnect?.(attempt, delayMs);
          await sleepAbortable(delayMs, signal);
        }
      }
    } finally {
      cleanup();
    }
  }

  public async processKnownBlock<K extends KnownBlockName>(params: {
    file: File | Blob;
    filename?: string;
    blockName: K;
    hints?: Record<string, string>;
    idempotencyKey?: string;
    parsePayload?: (raw: unknown) => BlockPayloadMap[K];
    onProgress?: (event: JobProgressEvent) => void;
    onReconnect?: (attempt: number, delayMs: number) => void;
    signal?: AbortSignal;
  }): Promise<JobCompletedEvent<BlockPayloadMap[K]>> {
    return this.processFile<BlockPayloadMap[K]>(params);
  }

  public async processFile<TPayload = unknown>(params: {
    file: File | Blob;
    filename?: string;
    blockName: string;
    hints?: Record<string, string>;
    idempotencyKey?: string;
    parsePayload?: (raw: unknown) => TPayload;
    onProgress?: (event: JobProgressEvent) => void;
    onReconnect?: (attempt: number, delayMs: number) => void;
    signal?: AbortSignal;
  }): Promise<JobCompletedEvent<TPayload>> {
    const jobId = await this.submitJob({
      file: params.file,
      filename: params.filename,
      blockName: params.blockName,
      hints: params.hints,
      idempotencyKey: params.idempotencyKey,
      signal: params.signal,
    });

    const onAbort = () => {
      void this.cancelJob(jobId);
    };
    params.signal?.addEventListener("abort", onAbort, { once: true });

    try {
      return await this.watchJob<TPayload>({
        jobId,
        parsePayload: params.parsePayload,
        onReconnect: params.onReconnect,
        signal: params.signal,
        onEvent: (ev) => {
          if (ev.status === "QUEUED" || ev.status === "PROCESSING") {
            params.onProgress?.(ev);
          }
        },
      });
    } finally {
      params.signal?.removeEventListener("abort", onAbort);
    }
  }
}

function buildUploadForm(options: {
  file: File | Blob;
  filename?: string;
  blockName: string;
  hints?: Record<string, string>;
}): FormData {
  if (!options.blockName.trim()) {
    throw new DocPuzzleError({
      code: "INVALID_ARGUMENT",
      message: "blockName obbligatorio",
      retryable: false,
    });
  }
  if (options.file.size === 0) {
    throw new DocPuzzleError({
      code: "INVALID_ARGUMENT",
      message: "Impossibile inviare un file vuoto",
      retryable: false,
    });
  }

  const form = new FormData();
  // Send block_name and hints BEFORE file so Go MultipartReader can route early
  form.append("block_name", options.blockName);
  if (options.hints && Object.keys(options.hints).length > 0) {
    form.append("hints", JSON.stringify(options.hints));
  }
  const resolvedName =
    options.filename ?? (typeof File !== "undefined" && options.file instanceof File ? options.file.name : "document.bin");
  form.append("file", options.file, resolvedName);
  return form;
}

function safeParsePayload<TPayload>(
  raw: unknown,
  parsePayload: ((raw: unknown) => TPayload) | undefined,
  jobId?: string,
): TPayload {
  if (!parsePayload) {
    return raw as TPayload;
  }
  try {
    return parsePayload(raw);
  } catch (err) {
    if (err instanceof DocPuzzleError) throw err;
    throw new DocPuzzleError({
      code: "SCHEMA_VALIDATION_FAILED",
      message: "Il payload ricevuto non rispetta lo schema atteso",
      retryable: false,
      jobId,
      cause: err,
    });
  }
}

async function httpResponseToError(response: Response, jobId?: string): Promise<DocPuzzleError> {
  const retryable = response.status === 429 || response.status === 503 || response.status === 504;
  const requestId = response.headers.get("X-Request-Id") ?? undefined;
  const text = (await response.text().catch(() => "")).trim();
  try {
    const parsed = JSON.parse(text) as { error_code?: string; error_message?: string; retryable?: boolean };
    if (parsed.error_code) {
      return new DocPuzzleError({
        code: parsed.error_code,
        message: parsed.error_message || `Errore HTTP ${response.status}`,
        httpStatus: response.status,
        retryable: parsed.retryable ?? retryable,
        jobId,
        requestId,
      });
    }
  } catch {
    // plain text body
  }
  return new DocPuzzleError({
    code: "HTTP_ERROR",
    message: text || `Errore HTTP ${response.status}`,
    httpStatus: response.status,
    retryable,
    jobId,
    requestId,
  });
}

function normalizeFetchError(
  err: unknown,
  timedOut: boolean,
  clientAborted: boolean | undefined,
  timeoutMs: number,
): DocPuzzleError {
  if (err instanceof DocPuzzleError) return err;
  if (timedOut) {
    return new DocPuzzleError({
      code: "UPLOAD_TIMEOUT",
      message: `Upload scaduto dopo ${timeoutMs}ms`,
      retryable: true,
      cause: err,
    });
  }
  if (clientAborted) {
    return new DocPuzzleError({
      code: "ABORTED",
      message: "Richiesta annullata dal client",
      retryable: false,
      cause: err,
    });
  }
  return new DocPuzzleError({
    code: "NETWORK_ERROR",
    message: "Impossibile raggiungere il motore Doc-Puzzle",
    retryable: true,
    cause: err,
  });
}

function createTimeoutSignal(
  timeoutMs: number,
  external?: AbortSignal,
): { signal: AbortSignal; cleanup: () => void; isTimedOut: () => boolean } {
  const controller = new AbortController();
  let timedOut = false;

  const onExternalAbort = () => controller.abort(external?.reason);
  if (external) {
    if (external.aborted) {
      controller.abort(external.reason);
    } else {
      external.addEventListener("abort", onExternalAbort, { once: true });
    }
  }

  const timer = setTimeout(() => {
    timedOut = true;
    controller.abort(new Error("timeout"));
  }, timeoutMs);

  return {
    signal: controller.signal,
    isTimedOut: () => timedOut,
    cleanup: () => {
      clearTimeout(timer);
      external?.removeEventListener("abort", onExternalAbort);
    },
  };
}

function sleepAbortable(ms: number, signal: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    if (signal.aborted) {
      reject(signal.reason);
      return;
    }
    const timer = setTimeout(() => {
      signal.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    const onAbort = () => {
      clearTimeout(timer);
      reject(signal.reason);
    };
    signal.addEventListener("abort", onAbort, { once: true });
  });
}
