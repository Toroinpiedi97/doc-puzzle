# Doc-Puzzle Engine

Motore modulare per l'estrazione strutturata da documenti (PDF e immagini), costruito con architettura multi-linguaggio **Rust + Go + Python + TypeScript**.  
Progettato come **puzzle ad incastro**: il core gestisce sicurezza, ingestione, coda, cache, IPC e API; ogni capacità di estrazione (es. fatture QR svizzere, ricevute, contratti) vive in un blocco Python isolato e sostituibile a caldo.

---

## Punti Forti

1. **Sicurezza "Hostile-File First"**: ogni file attraversa prima **Rust Ingest** (`services/rust-ingest`), che verifica magic bytes reali, previene path traversal (`canonicalize()`), blocca PDF cifrati/corrotti e limita la decompressione `FlateDecode` contro *zip-bomb*.
2. **Contorno ad Alte Prestazioni**:
   - **Fast-path binario/testo**: se un blocco non richiede testo estratto (`needs_text = false`), Rust salta `pdf-extract` mantenendo solo i controlli di sicurezza e il conteggio pagine.
   - **Zero lavoro duplicato**: Cache LRU+TTL su SHA-256 + **singleflight** (10 chiamate identiche simultanee eseguono il parser 1 volta sola).
   - **IPC locale ultra-rapido**: Unix Domain Socket `0600` su Linux/macOS (loopback TCP su Windows) + staging in RAM (`/dev/shm` su Linux quando disponibile).
   - **Batch Streaming SSE Full-Duplex**: carichi N file in una sola richiesta e ricevi i primi JSON in ~60 ms appena pronti, senza attendere la fine dell'intero batch.
3. **Resilienza Operativa 24/7**:
   - **Scale-to-Zero (`startup = "lazy"`)**: i blocchi pesanti (es. ML/OCR) si spengono dopo inattività (`idle_ttl`) e si risvegliano on-demand.
   - **Rolling Recycle Start-Before-Stop (`DRAINING`)**: rinnova i worker per numero di job (`--worker-max-jobs`) o memoria RSS reale (`--worker-max-rss-mb`) senza downtime.
   - **Hot-Reload Atomico con Rollback**: `POST /v1/admin/reload` calcola lo SHA-256 di manifest e codice Python, avvia il nuovo worker prima di spegnere il vecchio e annulla lo swap se fallisce.
   - **Quarantena & Rate Limiting**: isola file "poison-pill" ripetutamente fatali e protegge il gateway con token bucket + quota `in-flight` per token.
4. **Contratti Tipizzati End-to-End**:
   - `Protobuf` (`proto/puzzle/v1/pipeline.proto`) → Go + Python (inclusi stub `.pyi` strict).
   - `Pydantic BaseModel` → JSON Schema + tipi TypeScript generati (`KnownBlockName`, `BlockPayloadMap`).
   - Gateway auto-documentato via **OpenAPI 3.1** (`GET /v1/openapi.yaml`).
5. **Cross-OS & Multi-Modalità**: funziona in **Docker**, come **Daemon HTTP condiviso**, oppure come **Sidecar desktop** (Tauri/Electron) con watchdog `stdin` EOF (`--watch-stdin`) e fast-path locale su filesystem (`/v1/extract/local`).
6. **Developer Experience (DX) Integrata**: CLI nativa `doc-puzzle block <new|list|test>` per creare e testare blocchi senza avviare server, più Dev Playground opt-in (`--dev-ui`) con CSP stretta anti-XSS.

---

## Architettura

```text
  App / Browser / BFF / Tauri Sidecar
                 │
                 ▼  HTTP/SSE + Bearer Auth + Host/Origin Guard + Server-Timing
     ┌───────────────────────────────────────────────────────┐
     │ Go Orchestrator & Gateway (`doc-puzzle`)              │
     │  - Cache LRU + Singleflight + Per-Owner Rate Limit    │
     │  - Supervisor (UDS 0600 / TCP, Pool, Lazy, Recycle)   │
     └──────────┬──────────────────────────────┬─────────────┘
                │ gRPC                         │ gRPC
                ▼                              ▼
     ┌─────────────────────┐        ┌────────────────────────┐
     │ Rust Ingest         │        │ Python Block Workers   │
     │ - Magic bytes       │        │ - SDK BaseExtraction   │
     │ - Zip-bomb / Flate  │        │ - swiss_qr_v1 (SIX IG) │
     │ - Safe PDF inspect  │        │ - Custom blocks (`uv`) │
     └─────────────────────┘        └────────────────────────┘
```

### Cosa include oggi `swiss_qr_v1`
Il blocco integrato `swiss_qr_v1` estrae e valida fatture **Swiss QR-Bill (SIX IG 2.3/2.4)**:
- Decodifica multi-stadio a budget temporale controllato (`zxing-cpp` su intera pagina + crop + binarizer nativi + retry PDF fino a ~380 DPI) e ordinamento intelligente delle pagine PDF via intestazioni (`Zahlteil` / `Sezione di pagamento` / `Section paiement` / `Payment part`).
- Validazione deterministica checksum **IBAN / QR-IBAN (MOD-97)**, **QRR (MOD-10 ricorsivo)** e **SCOR (ISO 11649)**.
- Parsing strutturato **Swico S1** (tag `10..40`, incluso `33` ed escape `\/` / `\\`) e lista additiva `compliance_warnings` per tollerare varianti tollerate dalle banche senza falsi negativi.

---

## Funzionalità Principali

| Area | Funzionalità | Dettagli |
| :--- | :--- | :--- |
| **Estrazione HTTP** | Sync, Async SSE, Batch SSE, Local Fast-Path | `/v1/extract`, `/v1/jobs`, `/v1/extract/batch`, `/v1/extract/local` |
| **Discovery & Contratti** | Lista blocchi, JSON Schema, OpenAPI 3.1 | `/v1/blocks`, `/v1/blocks/{name}/schema`, `/v1/openapi.yaml` |
| **Osservabilità** | Health, Metriche Prometheus/JSON, Tracing W3C | `/v1/health/live`, `/v1/health`, `/v1/metrics`, `traceparent`, `Server-Timing` |
| **Operatività** | Hot-Reload sicuro, Token Admin separati | `/v1/admin/reload` (`--admin-tokens` in daemon) |
| **CLI Blocchi** | Creazione, elenco e test singolo file cross-OS | `doc-puzzle block <new\|list\|test>` |
| **Dev Playground** | UI web locale opt-in CSP-hardened | Avvio con `--dev-ui` su loopback → `GET /dev` |
| **TypeScript SDK** | Client browser/Node, hook React, helper Tauri | `@doc-puzzle/client`, `@doc-puzzle/client/react`, `@doc-puzzle/client/tauri` |

---

## Esempi Concreti e Pronti all'Uso

### 1. Avviare il motore in 30 secondi e provare dal browser (`--dev-ui`)
Ideale per testare subito PDF e foto dal vivo senza scrivere codice.

```bash
# Compila/avvia in locale su loopback (porta 8080) con Playground UI abilitato
DOC_PUZZLE_TOKEN="mio-token-locale" \
  ./services/go-orchestrator/bin/doc-puzzle \
  --mode=daemon \
  --listen=127.0.0.1:8080 \
  --dev-ui
```

Apri `http://127.0.0.1:8080/dev` nel browser, incolla `mio-token-locale`, seleziona `swiss_qr_v1` e trascina una fattura PDF/PNG (singola o multi-file).
> Per sicurezza `--dev-ui` è disabilitato di default (`404`) e non può essere avviato su indirizzi non-loopback (`0.0.0.0`).

---

### 2. Estrarre una fattura PDF da terminale o backend (`cURL` Sync)
Ideale per microservizi, script o automazioni backend.

**Con Docker Compose:**
```bash
cp .env.example .env
docker compose up -d --wait
```

**Chiamata sincrona:**
```bash
curl -X POST http://127.0.0.1:8080/v1/extract \
  -H "Authorization: Bearer change-me-to-a-strong-random-token" \
  -F "block_name=swiss_qr_v1" \
  -F "file=@fattura_qr.pdf"
```

Risposta JSON (estratto):
```json
{
  "job_id": "job_...",
  "block_name": "swiss_qr_v1",
  "confidence": 1,
  "payload": {
    "iban": "CH4431999123000889012",
    "is_qr_iban": true,
    "amount": "1949.75",
    "currency": "CHF",
    "reference_type": "QRR",
    "reference": "210000000003139471430009017",
    "swico_s1": { "invoice_number": "10201409", "vat_number": "102673386" },
    "compliance_warnings": [],
    "decode_stage": "zxing_full"
  },
  "timings": { "ingest_ms": 2.4, "extract_ms": 31.2, "total_ms": 34.8, "cache_hit": false }
}
```

---

### 3. Caricare 10-20 documenti in un colpo solo con risultati progressivi (Batch SSE)
Ideale per contabilità/back-office quando l'utente trascina una cartella di fatture e vuole vedere la tabella popolarsi riga dopo riga.

```ts
import { DocPuzzleClient } from "@doc-puzzle/client";

const client = new DocPuzzleClient({
  baseUrl: "http://127.0.0.1:8080",
  token: process.env.DOC_PUZZLE_TOKEN,
});

const { summary } = await client.extractBatch({
  blockName: "swiss_qr_v1",
  files: selectedFiles,
  onItem: (item) => {
    if (item.status === "COMPLETED") {
      console.log("Estratto:", item.filename, item.payload);
    } else {
      console.warn("File scartato:", item.filename, item.error_code, item.error_message);
    }
  },
});
console.log(`Completati: ${summary.succeeded}/${summary.total} in ${summary.duration_ms} ms`);
```
Se uno dei file nel batch è corrotto o supera il limite di dimensione, **solo quel file** riceve l'errore mentre gli altri continuano normalmente.

---

### 4. Web App Next.js / React sicura (Pattern BFF)
Nel browser **non si espone mai** `DOC_PUZZLE_TOKEN`. Il frontend chiama una API route Next.js (`/api/doc-puzzle/[...path]`) che aggiunge il token lato server.

1. Copia l'handler pronto [nextjs-bff-route.ts](packages/ts-client/examples/nextjs-bff-route.ts) in `app/api/doc-puzzle/[...path]/route.ts`.
2. Usa l'hook React tipizzato nel componente client:

```tsx
"use client";
import { DocPuzzleClient } from "@doc-puzzle/client";
import { usePuzzleJob } from "@doc-puzzle/client/react";

const client = new DocPuzzleClient({ baseUrl: "/api/doc-puzzle" });

export function InvoiceUploader() {
  const { isRunning, data, error, run, cancel } = usePuzzleJob(client, "swiss_qr_v1");

  return (
    <div>
      <input
        type="file"
        accept=".pdf,image/png,image/jpeg"
        onChange={(e) => e.target.files?.[0] && run(e.target.files[0])}
      />
      {isRunning && <button onClick={cancel}>Annulla</button>}
      {error && <p>Errore: {error.message}</p>}
      {data && <pre>{JSON.stringify(data, null, 2)}</pre>}
    </div>
  );
}
```

---

### 5. App Desktop Tauri senza upload HTTP (`--watch-stdin` + Local Fast-Path)
In un'app desktop i file sono già sul disco dell'utente: passarli via HTTP multipart sarebbe uno spreco.  
Avviando `doc-puzzle` come sidecar Tauri, il motore stampa su `stdout` porta dinamica + token monouso, si chiude da solo quando l'app muore (`--watch-stdin`), e legge i file direttamente dalle cartelle autorizzate:

```ts
import {
  parseReadyLine,
  createClientFromRuntimeDescriptor,
  extractLocalFile,
} from "@doc-puzzle/client/tauri";

// 1. Leggi la riga JSON emessa su stdout all'avvio del sidecar:
//    doc-puzzle --mode=sidecar --watch-stdin --allow-local-roots=/Users/mario/Fatture
const ready = parseReadyLine(stdoutLine);
const client = createClientFromRuntimeDescriptor(ready!);

// 2. Estrazione istantanea leggendo il file dal disco (zero upload multipart)
const res = await extractLocalFile(client, {
  blockName: "swiss_qr_v1",
  filePath: "/Users/mario/Fatture/2026-001.pdf",
});
```
Vedi [packaging/tauri/PACKAGING.md](packaging/tauri/PACKAGING.md) per la guida di bundling con `python-build-standalone`.

---

### 6. Creare, testare e ricaricare a caldo un tuo estrattore Python
Vuoi aggiungere un blocco custom (es. `ricevuta_pos`) senza toccare Go o Rust?

```bash
# 1. Genera lo scaffold completo (block.toml, handler.py, test_handler.py)
./services/go-orchestrator/bin/doc-puzzle block new ricevuta_pos --blocks-dir ./blocks

# 2. Verifica i blocchi riconosciuti
./services/go-orchestrator/bin/doc-puzzle block list --blocks-dir ./blocks

# 3. Modifica blocks/ricevuta_pos/handler.py e lancia il test pytest locale
(cd blocks && uv run pytest ricevuta_pos/test_handler.py -v)

# 4. Esegui una prova reale end-to-end (Rust Ingest -> Python Block) su un file vero
./services/go-orchestrator/bin/doc-puzzle block test ricevuta_pos_v1 ./campione.pdf --blocks-dir ./blocks
```

Se il server è già avviato in produzione con `--admin-tokens`, puoi applicare il nuovo codice senza riavviare l'orchestratore:
```bash
curl -X POST http://127.0.0.1:8080/v1/admin/reload \
  -H "Authorization: Bearer $DOC_PUZZLE_ADMIN_TOKEN"
```
> Nota: i nomi `auto`, `all` e `default` sono riservati dal sistema e rifiutati automaticamente in creazione e bootstrap.

---

## Riferimento Rapido Endpoint HTTP & Configurazione

### Endpoint principali
- `GET /v1/health/live` — liveness probe leggero (`200 OK`, nessuna auth richiesta).
- `GET /v1/health` — stato completo di orchestratore e singoli blocchi (`RUNNING | SLEEPING | DRAINING | DEGRADED`).
- `GET /v1/blocks` & `GET /v1/blocks/{name}/schema` — discovery dinamico e JSON Schema.
- `GET /v1/openapi.yaml` — specifica OpenAPI 3.1 live.
- `GET /v1/metrics` — metriche JSON o Prometheus (`?format=prometheus` / `Accept: text/plain`).
- `POST /v1/extract` — estrazione sincrona multipart (`file`, `block_name`, opzionale `hints`).
- `POST /v1/extract/batch` — upload multi-file con risposta `text/event-stream`.
- `POST /v1/extract/local` — estrazione fast-path su path locale (solo `sidecar` con `--allow-local-roots`).
- `POST /v1/jobs`, `GET /v1/jobs/{id}`, `DELETE /v1/jobs/{id}`, `POST /v1/jobs/{id}/ticket`, `GET /v1/jobs/{id}/stream` — pipeline asincrona con SSE reconnectable e cancellazione.
- `POST /v1/admin/reload` — hot-reload blocchi (richiede `--admin-tokens` in `daemon`).
- `GET /dev` — Dev Playground opt-in (solo con `--dev-ui` su bind loopback).

### Variabili d'ambiente principali
Copia [.env.example](.env.example) per partire:
- `DOC_PUZZLE_MODE` (`sidecar` | `daemon`)
- `DOC_PUZZLE_LISTEN_ADDR` (default `127.0.0.1:8080` in `daemon`, `127.0.0.1:0` in `sidecar`)
- `DOC_PUZZLE_TOKEN` / `DOC_PUZZLE_TOKENS` & `DOC_PUZZLE_ADMIN_TOKENS`
- `DOC_PUZZLE_ALLOWED_HOSTS` & `DOC_PUZZLE_ALLOWED_ORIGINS`
- `DOC_PUZZLE_IPC_TRANSPORT` (`auto` | `uds` | `tcp`)
- `DOC_PUZZLE_ALLOW_LOCAL_ROOTS` (CSV di directory ammesse per `/v1/extract/local` in `sidecar`)
- `DOC_PUZZLE_DEV_UI` (`true`/`false`, oppure `--dev-ui`)

---

## Sviluppo, Verifiche & CI/CD

Con [Taskfile.yml](Taskfile.yml):
```bash
task build        # Compila Rust (--release), Go (bin/doc-puzzle) e TypeScript (@doc-puzzle/client)
task test         # Esegue test Rust, Python (Hypothesis profile ci), Go (-race) e Vitest
task lint:all     # ruff, mypy --strict, clippy -D warnings e go vet
task proto:check  # Verifica drift Protobuf (Go + Python + .pyi)
task schemas:check# Verifica drift JSON Schema & TypeScript
task smoke        # E2E completo con fault injection (SIGKILL worker) e stdin-EOF
task eval:qr      # Valuta decode rate & latenza su corpus Swiss QR (--min-rate 100)
task soak         # Stress test 24/7 (riciclo worker + kill + controllo RSS/FD/orfani)
task bench        # Benchmark UDS vs TCP, cache, worker pool e Batch SSE
```

Workflow GitHub Actions inclusi:
- **CI Multi-OS** ([.github/workflows/ci.yml](.github/workflows/ci.yml)): matrice Ubuntu/Windows/macOS per `rust-ingest`, E2E nativo senza Docker sui 3 OS, drift guard e test avversariali `RLIMIT_AS`.
- **Security & Long Soak** ([.github/workflows/security-and-soak.yml](.github/workflows/security-and-soak.yml)): esecuzioni schedulate non-bloccanti (`govulncheck`, `cargo audit`, `pip-audit`, `pnpm audit`), soak test esteso e `cargo-fuzz`.
- **Release** ([.github/workflows/release.yml](.github/workflows/release.yml)): pubblicazione binari multi-OS, bundle desktop, immagine GHCR, SBOM e `SHA256SUMS`.
