# Packaging Desktop (Tauri / Electron) — Guida Completa

Per rendere **Doc-Puzzle** realmente plug-and-play in un'app desktop distribuita agli utenti finali (senza richiedere Python, `uv`, Rust o Go installati sulla macchina dell'utente), il bundle include:

1. **Sidecar binari (`externalBin`)**:
   - `binaries/doc-puzzle-<target-triple>` (es. `doc-puzzle-x86_64-unknown-linux-gnu`, `doc-puzzle-aarch64-apple-darwin`, `doc-puzzle-x86_64-pc-windows-msvc.exe`)
   - `binaries/rust-ingest-<target-triple>`
2. **Runtime Python portabile (`resources/doc-puzzle/python/`)**:
   - Scaricare [python-build-standalone](https://github.com/astral-sh/python-build-standalone/releases) (CPython 3.12 `install_only_stripped`) per ciascun OS/architettura target.
   - Installare le dipendenze di `blocks/pyproject.toml` direttamente dentro quel runtime:
     ```bash
     uv pip install --python resources/doc-puzzle/python/bin/python3 -r blocks/pyproject.toml
     ```
     (oppure `uv export --no-dev` → `uv pip install --python ...`).
3. **Blocchi & Stub (`resources/doc-puzzle/blocks/`)**:
   - Copia pulita di `blocks/` (escludendo `.venv`, `__pycache__`, `_template`, `*_test.py`).
   - Il binario `doc-puzzle` risolve automaticamente `resources/doc-puzzle/python/bin/python3` (o `python.exe` su Windows) con priorità massima rispetto a venv locali o `uv`.

## Assemblaggio Automatico

Esegui dalla root del repo:

```bash
python3 packaging/build_desktop_bundle.py --out packaging/dist/local
```

Se hai già scaricato ed estratto `python-build-standalone`:

```bash
python3 packaging/build_desktop_bundle.py \
  --out packaging/dist/macos-arm64 \
  --triple aarch64-apple-darwin \
  --python-standalone /path/to/python
```

## Avvio da Tauri (Sidecar)

L'app Tauri avvia `doc-puzzle` con:

```text
--mode sidecar --watch-stdin --runtime-file <app_data_dir>/doc-puzzle-runtime.json
```

`doc-puzzle` stampa una riga JSON su `stdout`:
```json
{"puzzle_ready":true,"url":"http://127.0.0.1:49210","token":"...","pid":1234,"mode":"sidecar"}
```
Nel frontend React/TypeScript basta:
```ts
import { parseReadyLine, createClientFromRuntimeDescriptor } from "@doc-puzzle/client/tauri";
```

## Firma e Notarizzazione

### macOS (Apple Developer ID + `notarytool`)
- Tutte le estensioni native dentro `resources/doc-puzzle/python/` (`*.so`, `*.dylib` di `zxing-cpp`, `pypdfium2`, `opencv`, `grpcio`) **devono** essere firmate con `--options runtime --timestamp` prima di firmare il `.app` bundle finale.
- Verificare con `codesign --verify --deep --strict` e `xcrun notarytool submit --wait`.

### Windows (Authenticode)
- Firmare `doc-puzzle-*.exe`, `rust-ingest-*.exe`, `python.exe` e le `.pyd`/`.dll` critiche con `signtool.exe` prima di generare l'installer MSI/NSIS.
