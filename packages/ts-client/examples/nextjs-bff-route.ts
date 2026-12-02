// Example Next.js App Router Catch-All BFF Route Handler:
// Place at: app/api/doc-puzzle/[...path]/route.ts
// Keeps DOC_PUZZLE_TOKEN strictly server-side (never in NEXT_PUBLIC_* browser bundles)
// and proxies Sync (/v1/extract), Async (/v1/jobs), Polling, Cancel (DELETE), and SSE (/stream).

export const runtime = "nodejs";
export const dynamic = "force-dynamic";

async function proxyToDocPuzzle(
  req: Request,
  context: { params: Promise<{ path: string[] }> },
): Promise<Response> {
  const engineUrl = (process.env.DOC_PUZZLE_URL ?? "http://127.0.0.1:8080").replace(/\/+$/, "");
  const engineToken = process.env.DOC_PUZZLE_TOKEN;

  if (!engineToken) {
    return Response.json({ error: "DOC_PUZZLE_TOKEN non configurato" }, { status: 500 });
  }

  const { path } = await context.params;
  if (!path || path.length === 0 || path[0] !== "v1") {
    return Response.json({ error: "Percorso API non valido" }, { status: 400 });
  }

  const incomingUrl = new URL(req.url);
  const targetUrl = `${engineUrl}/${path.join("/")}${incomingUrl.search}`;

  const forwardHeaders = new Headers();
  forwardHeaders.set("Authorization", `Bearer ${engineToken}`);
  for (const h of ["content-type", "accept", "idempotency-key", "last-event-id"]) {
    const val = req.headers.get(h);
    if (val) forwardHeaders.set(h, val);
  }

  const init: RequestInit & { duplex?: "half" } = {
    method: req.method,
    headers: forwardHeaders,
    signal: req.signal,
  };
  if (req.method !== "GET" && req.method !== "HEAD") {
    init.body = req.body;
    init.duplex = "half";
  }

  const upstream = await fetch(targetUrl, init);
  const respHeaders = new Headers();
  const contentType = upstream.headers.get("content-type") ?? "application/json";
  respHeaders.set("Content-Type", contentType);
  if (contentType.includes("text/event-stream")) {
    respHeaders.set("Cache-Control", "no-cache, no-transform");
    respHeaders.set("Connection", "keep-alive");
    respHeaders.set("X-Accel-Buffering", "no");
  }

  return new Response(upstream.body, {
    status: upstream.status,
    headers: respHeaders,
  });
}

export const GET = proxyToDocPuzzle;
export const POST = proxyToDocPuzzle;
export const DELETE = proxyToDocPuzzle;
