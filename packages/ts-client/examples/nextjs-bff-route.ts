// Example Next.js App Router BFF Route Handler (app/api/doc-puzzle/extract/route.ts)
// Keeps DOC_PUZZLE_TOKEN strictly on the server, never in NEXT_PUBLIC_* browser bundles.

export async function POST(req: Request): Promise<Response> {
  const engineUrl = process.env.DOC_PUZZLE_URL ?? "http://127.0.0.1:8080";
  const engineToken = process.env.DOC_PUZZLE_TOKEN;

  if (!engineToken) {
    return Response.json({ error: "DOC_PUZZLE_TOKEN non configurato" }, { status: 500 });
  }

  const contentType = req.headers.get("content-type") ?? "";
  const upstream = await fetch(`${engineUrl}/v1/extract`, {
    method: "POST",
    headers: {
      Authorization: `Bearer ${engineToken}`,
      "Content-Type": contentType,
    },
    body: req.body,
    // @ts-expect-error Node fetch requires duplex for streaming Request bodies
    duplex: "half",
  });

  return new Response(upstream.body, {
    status: upstream.status,
    headers: {
      "Content-Type": upstream.headers.get("content-type") ?? "application/json",
    },
  });
}
