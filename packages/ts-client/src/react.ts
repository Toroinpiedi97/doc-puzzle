"use client";

import { useCallback, useEffect, useRef, useState } from "react";
import { DocPuzzleClient } from "./client";
import { DocPuzzleError, isDocPuzzleError } from "./errors";
import type { BlockPayloadMap, JobStatus, KnownBlockName } from "./types";

export interface UsePuzzleJobState<TPayload> {
  status: "IDLE" | "UPLOADING" | JobStatus;
  jobId: string | null;
  data: TPayload | null;
  confidence: number | null;
  error: DocPuzzleError | null;
  isRunning: boolean;
}

export function usePuzzleJob<K extends KnownBlockName>(
  client: DocPuzzleClient,
  blockName: K,
) {
  type TPayload = BlockPayloadMap[K];

  const [state, setState] = useState<UsePuzzleJobState<TPayload>>({
    status: "IDLE",
    jobId: null,
    data: null,
    confidence: null,
    error: null,
    isRunning: false,
  });

  const abortRef = useRef<AbortController | null>(null);

  const cancel = useCallback(() => {
    abortRef.current?.abort();
    abortRef.current = null;
  }, []);

  const reset = useCallback(() => {
    cancel();
    setState({
      status: "IDLE",
      jobId: null,
      data: null,
      confidence: null,
      error: null,
      isRunning: false,
    });
  }, [cancel]);

  useEffect(() => cancel, [cancel]);

  const run = useCallback(
    async (file: File | Blob, hints?: Record<string, string>) => {
      cancel();
      const controller = new AbortController();
      abortRef.current = controller;

      setState({
        status: "UPLOADING",
        jobId: null,
        data: null,
        confidence: null,
        error: null,
        isRunning: true,
      });

      try {
        const result = await client.processKnownBlock({
          file,
          blockName,
          hints,
          signal: controller.signal,
          onProgress: (ev) => {
            if (abortRef.current !== controller) return;
            setState((prev) => ({
              ...prev,
              status: ev.status,
              jobId: ev.job_id,
            }));
          },
        });

        if (abortRef.current !== controller) return null;

        setState({
          status: "COMPLETED",
          jobId: result.job_id,
          data: result.payload,
          confidence: result.confidence,
          error: null,
          isRunning: false,
        });
        return result.payload;
      } catch (err) {
        if (abortRef.current !== controller) return null;

        const normalized = isDocPuzzleError(err)
          ? err
          : new DocPuzzleError({
              code: "UNKNOWN_ERROR",
              message: err instanceof Error ? err.message : "Errore sconosciuto",
              retryable: false,
              cause: err,
            });

        if (normalized.code === "ABORTED") {
          setState((prev) => ({ ...prev, isRunning: false }));
          return null;
        }

        setState((prev) => ({
          ...prev,
          status: "FAILED",
          error: normalized,
          isRunning: false,
        }));
        return null;
      }
    },
    [blockName, cancel, client],
  );

  return { ...state, run, cancel, reset };
}
