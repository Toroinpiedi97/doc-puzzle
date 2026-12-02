# Doc-Puzzle Engine

Motore documentale **indipendente, dinamico e plug-and-play** (Rust + Go + Python + TypeScript) progettato per essere collegato facilmente a qualsiasi app desktop (Tauri/Electron), web (React/Next.js) o backend.

## Architettura

- **Rust Ingest (`services/rust-ingest`)**: validazione magic bytes, `canonicalize()` path containment, streaming SHA-256, protezione anti-decompression-bomb (`imagesize`, `lopdf`), estrazione testo PDF sicura (`catch_unwind`).
- **Go Orchestrator & Gateway (`services/go-orchestrator`)**: binario unico `doc-puzzle` con supervisor cross-OS (Linux/macOS/Windows + watchdog `stdin` EOF), semafori per blocco, quarantena SHA-256, API HTTP Sync (`/v1/extract`) + Async SSE/Polling (`/v1/jobs`), Bearer auth, controllo `Host` & `Origin`, discovery dinamico (`/v1/blocks`) e OpenAPI 3.1 (`/v1/openapi.yaml`).
- **Python Blocks (`blocks/`)**: micro-worker gRPC isolati gestiti con `uv`, con schema auto-esposto via `Describe()` (`Pydantic.model_json_schema(mode="serialization")`). Include `swiss_qr_v1` (SIX SPC 0200 + `zxing-cpp`) e `_template/`.
- **TypeScript SDK (`packages/ts-client`)**: `@doc-puzzle/client`, `@doc-puzzle/client/react` (`usePuzzleJob`), `@doc-puzzle/client/tauri` (auto-discovery sidecar).

---

## Connetti in 60 Secondi

### 1. Modalità Daemon / Docker (condiviso tra più app)
```bash
cp .env.example .env
docker compose up -d --wait
```

Chiamata **1-Shot Sync** (cURL):
```bash
curl -X POST http://127.0.0.1:8080/v1/extract \
  -H "Authorization: Bearer change-me-to-a-strong-random-token" \
  -F "block_name=swiss_qr_v1" \
  -F "file=@fattura.pdf"
```

Scopri dinamicamente i blocchi e i loro JSON Schema:
```bash
curl -H "Authorization: Bearer <TOKEN>" http://127.0.0.1:8080/v1/blocks
```

### 2. Web App Next.js / React (Pattern BFF sicuro)
Non mettere mai il Bearer token nel bundle browser (`NEXT_PUBLIC_*`). Usa il BFF route handler pronto in [nextjs-bff-route.ts](packages/ts-client/examples/nextjs-bff-route.ts) e collega il client React:
```tsx
import { DocPuzzleClient } from "@doc-puzzle/client";
import { usePuzzleJob } from "@doc-puzzle/client/react";

const client = new DocPuzzleClient({ baseUrl: "/api/doc-puzzle" });
const { status, data, error, run, cancel } = usePuzzleJob(client, "swiss_qr_v1");
```

### 3. App Desktop Tauri (Sidecar Auto-Discovery)
```ts
import { parseReadyLine, createClientFromRuntimeDescriptor } from "@doc-puzzle/client/tauri";

const ready = parseReadyLine(stdoutLine);
const client = createClientFromRuntimeDescriptor(ready!);
const res = await client.extractSync({ file, blockName: "swiss_qr_v1" });
```
Vedi [packaging/tauri/PACKAGING.md](packaging/tauri/PACKAGING.md) per il bundle completo con `python-build-standalone`.

### 4. Aggiungere un nuovo blocco Python
1. Copia `blocks/_template` in `blocks/mio_blocco`
2. Rinomina `block.toml.example` → `block.toml` e personalizza `handler.py` + `BaseModel`
3. Riavvia `doc-puzzle`: il nuovo blocco appare automaticamente in `GET /v1/blocks`!

---

## Sviluppo & Verifica

```bash
# Protobuf lint & codegen
python3 scripts/gen_proto.py --check

# JSON Schema & TS types drift check
blocks/.venv/bin/python scripts/export_schemas.py --check

# Test unitari per ogni layer
cd services/rust-ingest && cargo test && cargo clippy -- -D warnings
cd blocks && PYTHONPATH=..:gen .venv/bin/pytest -v
cd services/go-orchestrator && go test -race -v ./...
cd packages/ts-client && pnpm test && pnpm build

# Test E2E completo con fault injection
blocks/.venv/bin/python scripts/smoke_e2e.py
```
