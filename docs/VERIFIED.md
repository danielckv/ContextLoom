# Verified Environment, APIs, and Tooling

Date: `2026-12-27`

## 1. Package Name Availability

| Check | Target | Result | Status |
| :--- | :--- | :--- | :--- |
| crates.io name `contextloom` | `GET https://crates.io/api/v1/crates/contextloom` | HTTP `404` | Verified free (`2026-12-27`) |
| PyPI name `contextloom` | `GET https://pypi.org/pypi/contextloom/json` | HTTP `200` | Occupied on PyPI (`single Rust binary/crate only; no Python package published`) |

## 2. Installed Toolchain, Crates, and Runtime Verification

| Component | Expected / Spec | Installed / Observed | Verification Evidence |
| :--- | :--- | :--- | :--- |
| Rust toolchain | Stable Rust (`edition = "2024"`) | `rustc 1.100.1` (`20ddd0171`), `cargo 1.100.1` (`3acc79c0c`) | `rustc --version && cargo --version` |
| C/C++ build tools | Bundled DuckDB build deps | `clang 21.0.0`, `cmake 4.4.4` | Compiled bundled DuckDB amalgamation cleanly offline |
| `duckdb` crate | `1.20001` (`default-features = false, features = ["bundled"]`) | `1.20001.0` bundling DuckDB `v2.0.1` | `SELECT version()` -> `v2.0.1`; `FLOAT[256]` + `array_cosine_similarity` verified across `store_test` and `mapper_test` |
| `rmcp` crate | `3.17` (`default-features = false`, `base64`, `macros`, `server`, `transport-io`) | `3.17.0` | Verified live stdio JSON-RPC `initialize` -> `tools/list` -> 8 `tools/call` operations in `mcp_security_test` |
| `postgres` stack | Pure-Rust Postgres + TLS (zero `libpq.dylib`) | `postgres 0.19.15`, `tokio-postgres 0.7.19`, `tokio-postgres-rustls 0.14.0`, `rustls 0.23.49` (`ring`) | Verified pure-Rust wire protocol + TLS (`sslmode=require`/`prefer` + Unix socket) in `sources_gate_test` |
| Supporting crates | `Cargo.lock` pinned runtime deps | `serde 1.0.230`, `serde_json 1.0`, `toml 0.8.23`, `sha2 0.11.3`, `ureq 3.6.0` (rustls), `getrandom 0.4`, `hex 0.4`, `libc 0.2`, `regex 1`, `thiserror 2`, `tokio 1`, `walkdir 2` | Declared in [Cargo.toml](../Cargo.toml) and locked in [Cargo.lock](../Cargo.lock) |
| `psql` (PostgreSQL) | Local integration database | `18.4` | Ephemeral `initdb`/`pg_ctl` real Postgres lifecycle verified in `tests/sources_gate_test.rs:test_real_postgres_18_4_full_lifecycle` |
| `claude` | Claude Code CLI | `2.1.358` | Live isolated `--plugin-dir` hook captures + `claude plugin validate --strict ./plugins/claude` -> `Validation passed` |
| `agy` | Antigravity CLI | `1.6.4` | Live isolated hook captures + `agy plugin validate --strict ./plugins/agy` -> `Validation passed` (`skills 1 · hooks 1 · mcpServers 1`) |
| `omp` | oh-my-pi CLI | `19.8.6` | Live isolated `-e` extension captures + `node --experimental-strip-types` module export verification on `./plugins/omp/src/index.ts` |

## 3. Binary Dynamic-Link Audit (`otool -L`)

Inspected the compiled release binary (`target/release/contextloom`, `67M` unstripped) via `otool -L target/release/contextloom`:

```text
target/release/contextloom:
	/System/Library/Frameworks/Security.framework/Versions/A/Security (compatibility version 1.0.0, current version 62460.61.3)
	/System/Library/Frameworks/SystemConfiguration.framework/Versions/A/SystemConfiguration (compatibility version 1.0.0, current version 1453.61.1)
	/System/Library/Frameworks/CoreFoundation.framework/Versions/A/CoreFoundation (compatibility version 150.0.0, current version 5027.2.9)
	/usr/lib/libiconv.2.dylib (compatibility version 7.0.0, current version 7.0.0)
	/usr/lib/libc++.1.dylib (compatibility version 1.0.0, current version 2200.32.0)
	/usr/lib/libSystem.B.dylib (compatibility version 1.0.0, current version 1359.40.3)
```

- **Result:** Zero non-system `.dylib` dependencies (only macOS system libraries and Apple Security/SystemConfiguration/CoreFoundation frameworks; zero `libduckdb.dylib`, `libpq.dylib`, `libonnxruntime.dylib`, or OpenSSL `.dylib`s).
- **Vectorization dylib check:** `model2vec-rs 0.6.1` (`fancy-regex`, `local-only`) and `candle-core 0.8.4` also link zero `libonnxruntime.dylib`; the shipped `builtin-hash-v1` embedder adds zero C++ dependencies and zero weight downloads on first run.

## 4. Measured Rust vs Go Architecture Evaluation (`darwin/arm64`)

Measured on `darwin/arm64` (`clang 21.0.0`, DuckDB `v2.0.1`) prior to locking the Rust single-binary stack:

| Benchmark Metric | Rust (`rustc 1.100.1`, `duckdb 1.20001.0` `bundled`) | Go (`go 1.26.2`, `CGO_ENABLED=1`, `duckdb-go/v2 v2.20001.0`) |
| :--- | :--- | :--- |
| **Clean release build** | `86.21 s` (`--offline`; includes `arrow v60.3.0`) | `3.636 s` (`-ldflags="-s -w"`) / `4.238 s` (default) |
| **Warm incremental rebuild** | `0.76 s` | `0.519 s` |
| **Binary size (stripped / unstripped)** | `45,979,096 B` (`43.85 MiB`) / `59,190,688 B` (`56.45 MiB`) spike; `67M` full unstripped release binary | `60,146,850 B` (`57.4 MiB`) / `75,700,898 B` (`72.2 MiB`) |
| **Non-system `.dylib` count (`otool -L`)** | `0` | `0` (prebuilt `libduckdb_static.a`) |
| **Cold `hook` startup (20 runs, stripped)** | Cold-copy `first=12.33 ms`, `p50=10.56 ms`, `p95=12.33 ms`; warm `min=9.86 ms`, `p50=10.21 ms`, `p95=10.81 ms` | Run 1 `first=16.512 ms`, `median=17.658 ms`, `p95=24.924 ms`; warm `min=11.602 ms`, `median=11.914 ms`, `p95=12.548 ms` |
| **Pure-stdlib baseline startup (`hook` no-DuckDB)** | `342,864 B`: `p50=1.95 ms`, `max=2.55 ms` (`~8.3 ms` DuckDB init overhead) | `1.4 MB`: `median=2.940 ms`, `max=4.053 ms` (`~9–15 ms` DuckDB init overhead) |
| **50-client Unix-socket DuckDB (threads/goroutines)** | `50/50` persisted; `10.33–11.04 ms` total (final `10.51 ms`, `p50=5.65–6.21 ms`, `p95=7.52–9.34 ms`) | `50/50` persisted; `94.501 ms` total (`p50=53.363 ms`, `p95=91.132 ms`) |
| **50-process Unix-socket DuckDB (child processes)** | `50/50` persisted; `42.47 ms` total (`min=14.13 ms`, `p50=33.93 ms`, `p95=39.34 ms`) | `50/50` persisted; `90.749 ms` total (`min=13.429 ms`, `p50=22.170 ms`, `p95=30.301 ms`) |
| **Deterministic feature hashing (offline)** | `1,000` items in `1.762 ms` (`~1.76 µs/item`); zero weights/downloads | `1,000` items in `1.295 ms` (`~1.3 µs/item`) |
| **Local static model evaluation** | `model2vec-rs 0.6.1` (`local-only` + `from_bytes`, `2.20 ms` load with local weights; fails fast if absent) | `go-potion v0.2.1` (`BASE2M` `7.9 MiB` / `CODE16MV2` `34 MB`; `32.448 ms` mmap load once cached; fails offline on empty cache) |
| **MCP + Postgres IO slice (stripped, no DuckDB)** | `rmcp 3.17.0` + `postgres 0.19.15` + `tokio-postgres-rustls 0.14.0`: `4,370,352 B` | `mcp-go v1.10.0` + `go-sdk v1.8.0` + `pgx/v5 v5.11.0`: `8.8 MB` |

## 5. Full Suite, Integration, and Plugin Verification Results

All core modules ([src/types.rs](../src/types.rs), [src/config.rs](../src/config.rs), [src/store.rs](../src/store.rs), [src/broker.rs](../src/broker.rs), [src/sources.rs](../src/sources.rs), [src/gate.rs](../src/gate.rs), [src/mapper.rs](../src/mapper.rs), [src/mcp.rs](../src/mcp.rs), [src/hooks.rs](../src/hooks.rs), [src/main.rs](../src/main.rs)), release packaging ([install.sh](../install.sh), [scripts/package-release.sh](../scripts/package-release.sh), [release.yml](../.github/workflows/release.yml)), and plugin packages (`plugins/claude/`, `plugins/agy/`, `plugins/omp/`) are implemented and verified.

### Release Test Suites (`cargo test --offline --release` — 52 passed, 0 failed)

| Test Suite | Passed | Failed | Duration | Coverage Highlights |
| :--- | :--- | :--- | :--- | :--- |
| [tests/store_test.rs](../tests/store_test.rs) | `17` | `0` | `6.95 s` | Config validation, all 12 lineage cases, `Retry` guard, re-read clearing, `< 50 ms` gate latency, `FLOAT[256]` schema, 150-seed x 40-step model parity |
| [tests/broker_test.rs](../tests/broker_test.rs) | `5` | `0` | `1.18 s` | 50-process concurrent Unix-socket writes (`50/50` persisted), `> 98B` `/tmp/contextloom-*.sock` fallback, idle prune + `CHECKPOINT`, `SIGKILL` EOF respawn |
| [tests/sources_gate_test.rs](../tests/sources_gate_test.rs) | `9` | `0` | `1.61 s` | File safety/symlink escapes/secrets, parallel `gate_eval` timeouts, `cli_{demo,why,watch,doctor}`, ephemeral PostgreSQL `18.4` (`UPDATE` block, `pg_sleep` -> `unknown`, `too_many_rows`, `BEGIN READ ONLY`) |
| [tests/mapper_test.rs](../tests/mapper_test.rs) | `8` | `0` | `0.98 s` | Multi-language extraction (Rust, Python, TS/JS, SQL, Go, TOML, Markdown), `builtin-hash-v1` + `array_cosine_similarity`, incremental `SHA-256` refresh, exclusions, claim badges, `NaN` prevention, HTTP `/v1/embeddings` fallback, `cli_{index,map}` |
| [tests/hooks_contract_test.rs](../tests/hooks_contract_test.rs) | `5` | `0` | `0.11 s` | All 37 JSON hook fixtures (missing-config fast-path + guarded contract), ContextLoom own-tool exemption, malformed JSON, `on_unknown`, `:line`/`:raw` selector stripping |
| [tests/mcp_security_test.rs](../tests/mcp_security_test.rs) | `4` | `0` | `0.26 s` | `rmcp 3.17.0` strict JSON-RPC stdio 8-tool execution, prompt-injection & control-char isolation, session `cwd` path resolution/escape rejection, end-to-end unmocked `hook` + `broker` + `mcp` |
| [tests/install_release_test.rs](../tests/install_release_test.rs) | `4` | `0` | `2.18 s` | Packaging via `scripts/package-release.sh`, cold HTTP install via `install.sh` + `contextloom demo`, tampered `SHA256SUMS` rejection, offline `--ensure`, `DEFAULT_REPO=danielckv/ContextLoom` + full URL normalization |

### Plugin Validation Outputs

- **Claude Code (`plugins/claude`):** `claude plugin validate --strict ./plugins/claude` -> exit `0` (`Validation passed`; `hooks (3)`, `mcpServers (1)`, `skills (1)`).
- **Antigravity CLI (`plugins/agy`):** `PATH="<repo>/target/release:$PATH" agy plugin validate --strict ./plugins/agy` -> exit `0` (`Validation passed`, `0` warnings with `assets/logo.svg`; `skills 1 · hooks 1 · mcpServers 1`).
- **oh-my-pi (`plugins/omp`):** `node --experimental-strip-types -e 'import("./plugins/omp/src/index.ts")...'` -> exit `0` (`omp extension export ok`).
- **Live prebuilt GitHub installer (`install.sh`):** Verified live download from `https://github.com/danielckv/ContextLoom/releases/latest/download` with `SHA256SUMS` verification (`Installed contextloom 0.1.0 ... (SHA-256 verified)`) followed by cold `contextloom demo` -> exit `0`.
- **Release `v0.1.1` alignment:** Aligned crate, CLI binary, and all 3 plugin manifests (`plugins/claude`, `plugins/agy`, `plugins/omp`) to `0.1.1` on `main`.

## 6. Agent Hook Captures and Recorded Mismatches (37 Verified Fixtures)

All **37** scrubbed JSON hook fixtures are preserved under `tests/fixtures/hooks/` (`11` Claude Code, `12` Antigravity CLI, `14` oh-my-pi) and verified by [tests/hooks_contract_test.rs](../tests/hooks_contract_test.rs).

### Claude Code (`2.1.358`) — 11 Fixtures Verified

- **Command pattern:** isolated scratch workspace with `--no-session-persistence --setting-sources "" --plugin-dir <scratch>/plugin --permission-mode bypassPermissions`.
- **Fixtures (`tests/fixtures/hooks/claude/`):**
  - `session_start.json`
  - `pre_tool_use_read.json`, `pre_tool_use_write.json`, `pre_tool_use_edit.json`, `pre_tool_use_bash.json`, `pre_tool_use_mcp.json`
  - `post_tool_use_read.json`, `post_tool_use_write.json`, `post_tool_use_edit.json`, `post_tool_use_bash.json`, `post_tool_use_mcp.json`
- **Observed behavior and validation notes:**
  - `claude plugin validate --strict` accepts `hooks.json` command entries using `"command": "contextloom", "args": ["hook", "claude"]`.
  - Strict validation warns (exit `1` with `--strict`) if `.claude-plugin/plugin.json` omits `"author"`; catalog checks also require `README.md` (`>= 40` words) and warn if `icon` is missing.
  - MCP tool calls arrive with `tool_name` in `mcp__plugin_<plugin>_<server>__<tool>` format and include `mcp_server: {"name": ..., "source": "plugin"}`.
  - Returning `{}` on non-blocking `PreToolUse` preserves normal permission checks; avoid returning `permissionDecision: "allow"` on pass-through so user prompts are not bypassed.
  - Blocking `PreToolUse` uses `hookSpecificOutput: {hookEventName: "PreToolUse", permissionDecision: "deny" | "ask", permissionDecisionReason: "..."}`.

### Antigravity CLI (`1.6.4`) — 12 Fixtures Verified (workspace hooks; plugin install `not tested`)

- **Command pattern:** isolated scratch workspace with `agy --no-server --mode auto --print-timeout 45s` using `.agents/hooks.json`, `.agents/mcp_config.json`, and `--settings` `permissions.allow` (`mcp(payments/refund)`).
- **Fixtures (`tests/fixtures/hooks/agy/`):**
  - `session_start.json`
  - `pre_tool_use_read.json`, `pre_tool_use_write.json`, `pre_tool_use_edit.json`, `pre_tool_use_run_command.json`, `pre_tool_use_mcp.json`
  - `post_tool_use_read.json`, `post_tool_use_read_error.json`, `post_tool_use_write.json`, `post_tool_use_edit.json`, `post_tool_use_run_command.json`, `post_tool_use_mcp.json`
- **Observed behavior and validation notes:**
  - `SessionStart` output `{"injectSteps": [{"systemMessage": {"systemMessage": "..."}}]}` is delivered into model context.
  - `PreToolUse` output `{"decision": "deny" | "ask", "reason": "..."}` blocks tool execution (`PostToolUse` does not fire for the blocked call).
  - `PreToolUse` output `{"additionalContext": "..."}` is ignored by the runtime (never reaches model context).
  - `PostToolUse` fires on tool errors too (`"error": "file does not exist"`, `"result": ""` on `post_tool_use_read_error.json`), so `PostToolUse` handlers MUST verify empty/absent `"error"` before recording reads.
  - Tool argument fields: `read_file`, `write_file`, and `edit_file` use `toolCall.args.Path`; `run_command` uses `toolCall.args.CommandLine`; `call_mcp_tool` uses `toolCall.args.{ServerName, ToolName, Arguments}`.
  - `agy plugin validate --strict` passes (`exit 0`, `"hooks": 1`, `"mcpServers": 1`, `"skills": 1`) when:
    - `hooks.json` uses flat `{"command": "...", "timeout": 5}` entries under `SessionStart` (nested `"hooks": [...]` fails with `SessionStart[0]: command hook must specify 'command'`) while `PreToolUse` / `PostToolUse` use `{"matcher": "...", "hooks": [{"type": "command", "command": "...", "timeout": 5}]}`.
    - `SKILL.md` frontmatter includes `name: contextloom`.
    - `mcp_config.json` server command (`contextloom`) exists on `PATH`.
  - `agy` lacks a `--plugin-dir` CLI flag, so plugin-installed MCP `ServerName` prefixing (`<plugin>_<server>`) remains untested without altering user-level configuration.

### oh-my-pi (`19.8.6`) — 14 Fixtures Verified with Specification Mismatches

- **Command pattern:** isolated `HOME` and `PI_CODING_AGENT_DIR` with `omp --no-session --no-extensions --no-skills --no-rules --no-context-files --no-title --auto-approve -e <ext.ts>` backed by a local `127.0.0.1` OpenAI-compatible mock server and `.omp/mcp.json` stdio MCP server.
- **Fixtures (`tests/fixtures/hooks/omp/`):**
  - `before_agent_start.json`
  - `tool_call_read.json`, `tool_call_write.json`, `tool_call_edit.json`, `tool_call_bash.json`, `tool_call_bash_mcp.json`, `tool_call_mcp.json`
  - `tool_result_read.json`, `tool_result_write.json`, `tool_result_edit.json`, `tool_result_edit_multi.json`, `tool_result_bash.json`, `tool_result_bash_mcp.json`, `tool_result_mcp.json`
- **Observed live behavior and recorded adapter mismatches:**
  - `tool_call` returning `{ additionalContext: "..." }` injects the notice as a user text message in the next LLM request; returning `{ block: true, reason }` blocks the call.
  1. **`edit` input schema omits `path`:** `omp 19.8.6` defines `edit` with `{"input": "<@@:open path\n@@:find ...>"}`. In both `tool_call` and `tool_result`, `event.input.path` is `undefined`. On `tool_result`, single-file updates put the resolved path in `event.details.path` (`tool_result_edit.json`), whereas multi-file edits omit `event.details.path` and put paths in `event.details.perFileResults[].path` (`tool_result_edit_multi.json`).
  2. **`bash` `tool_call` requires command forwarding:** Forwarding only `--tool event.toolName` omits `event.input.command` (`tool_call_bash.json`), preventing `[gate.guard_command]` checks; `plugins/omp/src/index.ts` forwards full `{event, sessionId, cwd}` JSON over stdin to `contextloom hook omp <event>`.
  3. **`before_agent_start` fires on every prompt turn:** Fires with `event.reason === "prompt"` on repeated turns (`before_agent_start.json`) rather than once per session; `open_session` stays idempotent (preserving `session_reads`, refreshing TTL) and `plugins/omp/src/index.ts` skips `reason === "revive"`.
  4. **MCP calls via `bash` emit inner `tool_call` / `tool_result` events:** Running `mcp__payments_refund -j '{"order_id": 42}'` inside `bash` emits both outer `bash` events and inner `toolName: "mcp__payments_refund"` events carrying `parentToolCallId` (`tool_call_bash_mcp.json`, `tool_result_bash_mcp.json`).
