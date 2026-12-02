import {
  DocPuzzleClient,
  type DocPuzzleClientOptions,
  type ExtractLocalOptions,
} from "./client";
import type { SyncExtractResponse } from "./types";

export interface SidecarRuntimeDescriptor {
  puzzle_ready?: boolean;
  url: string;
  token: string;
  pid: number;
  mode: "sidecar" | "daemon";
}

export function parseReadyLine(line: string): SidecarRuntimeDescriptor | null {
  try {
    const parsed = JSON.parse(line.trim()) as Partial<SidecarRuntimeDescriptor>;
    if (parsed.puzzle_ready && typeof parsed.url === "string" && typeof parsed.token === "string") {
      return parsed as SidecarRuntimeDescriptor;
    }
    return null;
  } catch {
    return null;
  }
}

export function createClientFromRuntimeDescriptor(
  descriptor: SidecarRuntimeDescriptor | string,
  extraOptions?: Omit<DocPuzzleClientOptions, "baseUrl" | "token">,
): DocPuzzleClient {
  const resolved: SidecarRuntimeDescriptor =
    typeof descriptor === "string"
      ? (JSON.parse(descriptor) as SidecarRuntimeDescriptor)
      : descriptor;

  return new DocPuzzleClient({
    baseUrl: resolved.url,
    token: resolved.token,
    ...extraOptions,
  });
}

export function extractLocalFile<TPayload = unknown>(
  client: DocPuzzleClient,
  options: ExtractLocalOptions<TPayload>,
): Promise<SyncExtractResponse<TPayload>> {
  return client.extractLocal<TPayload>(options);
}
