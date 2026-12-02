import { describe, expect, it } from "vitest";
import { DocPuzzleClient } from "../src/client";
import { DocPuzzleError } from "../src/errors";
import { createClientFromRuntimeDescriptor, parseReadyLine } from "../src/tauri";

describe("DocPuzzleClient", () => {
  it("supports 1-shot sync extraction with Bearer auth", async () => {
    const fetchMock: typeof fetch = async (input, init) => {
      const headers = new Headers(init?.headers);
      expect(headers.get("Authorization")).toBe("Bearer secret-tok");
      expect(String(input)).toBe("http://127.0.0.1:8080/v1/extract");
      return new Response(
        JSON.stringify({
          job_id: "j1",
          block_name: "swiss_qr_v1",
          sha256: "abc",
          mime: "image/png",
          payload: { iban: "CH4431999123000889012" },
          confidence: 1.0,
        }),
        { status: 200, headers: { "Content-Type": "application/json" } },
      );
    };

    const client = new DocPuzzleClient({
      baseUrl: "http://127.0.0.1:8080",
      token: "secret-tok",
      fetchImpl: fetchMock,
    });

    const blob = new Blob(["fake-png"], { type: "image/png" });
    const res = await client.extractSync({ file: blob, blockName: "swiss_qr_v1" });
    expect(res.job_id).toBe("j1");
    expect(res.confidence).toBe(1.0);
  });

  it("streams async job events via SSE and resolves on COMPLETED", async () => {
    const fetchMock: typeof fetch = async (input) => {
      const url = String(input);
      if (url.endsWith("/v1/jobs")) {
        return new Response(JSON.stringify({ job_id: "job-sse-1" }), { status: 202 });
      }
      if (url.includes("/v1/jobs/job-sse-1/stream")) {
        const encoder = new TextEncoder();
        const stream = new ReadableStream({
          start(controller) {
            controller.enqueue(
              encoder.encode(
                'id: 1\nevent: job_event\ndata: {"job_id":"job-sse-1","seq":1,"status":"QUEUED","timestamp":"2026-01-01T00:00:00Z"}\n\n',
              ),
            );
            controller.enqueue(
              encoder.encode(
                'id: 2\nevent: job_event\ndata: {"job_id":"job-sse-1","seq":2,"status":"COMPLETED","payload":{"iban":"CH44"},"confidence":1,"timestamp":"2026-01-01T00:00:01Z"}\n\n',
              ),
            );
            controller.close();
          },
        });
        return new Response(stream, {
          status: 200,
          headers: { "Content-Type": "text/event-stream" },
        });
      }
      throw new Error(`Unexpected URL: ${url}`);
    };

    const client = new DocPuzzleClient({
      baseUrl: "http://127.0.0.1:8080",
      token: "tok",
      fetchImpl: fetchMock,
    });

    const seen: string[] = [];
    const result = await client.processFile<{ iban: string }>({
      file: new Blob(["png"]),
      blockName: "swiss_qr_v1",
      onProgress: (ev) => seen.push(ev.status),
    });

    expect(seen).toEqual(["QUEUED"]);
    expect(result.payload.iban).toBe("CH44");
  });

  it("parses sidecar ready line and builds Tauri client", () => {
    const ready = parseReadyLine('{"puzzle_ready":true,"url":"http://127.0.0.1:41234","token":"abc","pid":12,"mode":"sidecar"}');
    expect(ready).not.toBeNull();
    const client = createClientFromRuntimeDescriptor(ready!);
    expect(client).toBeInstanceOf(DocPuzzleClient);
  });

  it("rejects empty files before network call", async () => {
    const client = new DocPuzzleClient({ baseUrl: "http://127.0.0.1:8080" });
    await expect(
      client.submitJob({ file: new Blob([]), blockName: "swiss_qr_v1" }),
    ).rejects.toBeInstanceOf(DocPuzzleError);
  });

  it("classifies parsePayload failures as non-retryable SCHEMA_VALIDATION_FAILED and handles CRLF SSE", async () => {
    let calls = 0;
    const fetchMock: typeof fetch = async () => {
      calls += 1;
      const encoder = new TextEncoder();
      const stream = new ReadableStream({
        start(controller) {
          controller.enqueue(
            encoder.encode(
              'id: 1\r\nevent: job_event\r\ndata: {"job_id":"j-crlf","seq":1,"status":"COMPLETED","payload":{"bad":true},"confidence":1,"timestamp":"2026-01-01T00:00:00Z"}\r\n\r\n',
            ),
          );
          controller.close();
        },
      });
      return new Response(stream, { status: 200, headers: { "Content-Type": "text/event-stream" } });
    };

    const client = new DocPuzzleClient({
      baseUrl: "http://127.0.0.1:8080",
      fetchImpl: fetchMock,
      maxReconnectAttempts: 3,
    });

    try {
      await client.watchJob({
        jobId: "j-crlf",
        parsePayload: () => {
          throw new Error("zod invalid");
        },
      });
      expect.unreachable("should have thrown SCHEMA_VALIDATION_FAILED");
    } catch (err) {
      expect(err).toBeInstanceOf(DocPuzzleError);
      const dpe = err as DocPuzzleError;
      expect(dpe.code).toBe("SCHEMA_VALIDATION_FAILED");
      expect(dpe.retryable).toBe(false);
      expect(calls).toBe(1); // Must NOT retry on deterministic schema error
    }
  });

  it("streams batch items and summary via extractBatch SSE", async () => {
    const fetchMock: typeof fetch = async (input) => {
      expect(String(input)).toBe("http://127.0.0.1:8080/v1/extract/batch");
      const encoder = new TextEncoder();
      const stream = new ReadableStream({
        start(controller) {
          controller.enqueue(
            encoder.encode(
              'event: batch_item\ndata: {"index":0,"filename":"a.pdf","job_id":"j1","status":"COMPLETED","payload":{"iban":"CH44"},"confidence":1}\n\n',
            ),
          );
          controller.enqueue(
            encoder.encode(
              'event: batch_item\ndata: {"index":1,"filename":"b.pdf","job_id":"j2","status":"FAILED","error_code":"QR_NOT_FOUND","error_message":"Missing","retryable":false}\n\n',
            ),
          );
          controller.enqueue(
            encoder.encode(
              'event: batch_summary\ndata: {"total":2,"succeeded":1,"failed":1,"duration_ms":42.5}\n\n',
            ),
          );
          controller.close();
        },
      });
      return new Response(stream, { status: 200, headers: { "Content-Type": "text/event-stream" } });
    };

    const client = new DocPuzzleClient({
      baseUrl: "http://127.0.0.1:8080",
      token: "tok",
      fetchImpl: fetchMock,
    });

    const streamed: string[] = [];
    const { items, summary } = await client.extractBatch<{ iban: string }>({
      files: [
        { file: new Blob(["a"]), filename: "a.pdf" },
        { file: new Blob(["b"]), filename: "b.pdf" },
      ],
      blockName: "swiss_qr_v1",
      onItem: (it) => streamed.push(`${it.filename}:${it.status}`),
    });

    expect(streamed).toEqual(["a.pdf:COMPLETED", "b.pdf:FAILED"]);
    expect(items).toHaveLength(2);
    expect(summary).toEqual({ total: 2, succeeded: 1, failed: 1, duration_ms: 42.5 });
  });

  it("calls /v1/extract/local via extractLocal", async () => {
    const fetchMock: typeof fetch = async (input, init) => {
      expect(String(input)).toBe("http://127.0.0.1:8080/v1/extract/local");
      expect(JSON.parse(String(init?.body))).toEqual({
        block_name: "swiss_qr_v1",
        file_path: "/allowed/bill.pdf",
      });
      return new Response(
        JSON.stringify({
          job_id: "j-loc",
          block_name: "swiss_qr_v1",
          sha256: "abc",
          mime: "application/pdf",
          payload: { iban: "CH44" },
          confidence: 1,
        }),
        { status: 200, headers: { "Content-Type": "application/json" } },
      );
    };

    const client = new DocPuzzleClient({
      baseUrl: "http://127.0.0.1:8080",
      token: "tok",
      fetchImpl: fetchMock,
    });

    const res = await client.extractLocal<{ iban: string }>({
      filePath: "/allowed/bill.pdf",
      blockName: "swiss_qr_v1",
    });
    expect(res.job_id).toBe("j-loc");
    expect(res.payload.iban).toBe("CH44");
  });
});
