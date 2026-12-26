---
title: "Spec: Source Lineage, Broker Wire Protocol, Component Map, MCP, and Hooks"
doc_type: "spec"
spec_version: "1.1.0"
status: "implemented"
last_synced_commit: "unborn"
touched_paths:
  - "src/types.rs"
  - "src/config.rs"
  - "src/store.rs"
  - "src/broker.rs"
  - "src/sources.rs"
  - "src/gate.rs"
  - "src/mapper.rs"
  - "src/mcp.rs"
  - "src/hooks.rs"
  - "src/main.rs"
---

# Technical Specification: Source Lineage, Broker Wire Protocol, Component Map, MCP, and Hooks

## 1. Contract Overview & Invariants

- **Target Interface:**
  - **CLI (`src/main.rs`):** `contextloom <broker|mcp|hook|map|index|why|watch|demo|doctor|--version|--help> [args...]` ([src/main.rs#L18-L49](../../src/main.rs#L18-L49)).
  - **Broker Wire Protocol (`src/broker.rs`):** NDJSON v1 over `.contextloom/sock` (24 ops: 15 built-ins + `shutdown` + 5 `gate` ops + 3 `mapper` ops).
  - **Stdio MCP Server (`src/mcp.rs`):** `rmcp 3.17.0` `transport-io` exposing 8 tools (`read_source`, `claim`, `recall`, `why`, `check`, `retract`, `index_workspace`, `map_components`) with JSON-RPC 2.0 strictly on `stdout`.
  - **Hook Adapters (`src/hooks.rs`):** `claude`, `agy`, and `omp` adapters with pre-socket config/guard fast-path filtering and §9 sanitization.
  - **Rust Library (`src/lib.rs`):** `Config`, `Store`, `BrokerServer`, `BrokerClient`, and domain modules (`sources`, `gate`, `mapper`, `mcp`, `hooks`).
- **Idempotency:**
  - `Store::claim_at` with an existing `claim_id` in the workspace returns `ClaimResult::Exists { claim_id }` without duplicating rows ([src/store.rs#L464-L475](../../src/store.rs#L464-L475)).
  - `Store::open_session_at` updates `tool`, `cwd`, and `expires_at` while preserving active `session_reads`, or purges stale reads if `expires_at <= now_epoch` ([src/store.rs#L199-L225](../../src/store.rs#L199-L225)).
  - `Store::retract_at` returns `Ok(false)` when `claim_id` is absent ([src/store.rs#L1080-L1090](../../src/store.rs#L1080-L1090)).
- **Ordering Guarantee:** Monotonic per-workspace `meta.seq` (`next_seq_tx`, [src/store.rs#L1722-L1731](../../src/store.rs#L1722-L1731)) orders tickets, node updates, and event log entries; overlapping stale reads (`ticket <= applied_seq` with changed fingerprint) return `ObserveStatus::Retry` ([src/store.rs#L329-L333](../../src/store.rs#L329-L333)). Each Unix stream processes NDJSON frames sequentially.
- **Authentication / AuthZ Scope:** Workspace isolation is enforced via `WHERE workspace = ?`; `workspace` MUST come from `contextloom.toml` (`^[a-z0-9-]{1,40}$`). Secrets (`dsn_env`, `api_key_env`) MUST be environment variable names only. File locators MUST stay inside canonical `workspace_root` (`{"kind":"file","path":"<repo_rel_posix>"}`, rejecting symlinks escaping root, `.env*`, `*.pem`, `*.key`, `files.deny_paths`, and gitignored files unless explicitly allowed).

## 2. Schemas, Signatures & Wire Contracts

### Broker NDJSON Wire Contract (`src/broker.rs`)

Request frame (`\n`-terminated, `<= 4 MiB` `MAX_BROKER_FRAME_BYTES`):

```json
{
  "v": 1,
  "id": "12345-1",
  "op": "claim",
  "workspace": "shop-1",
  "params": {
    "claim_id": "a1b2c3d4e5f60718293a4b5c6d7e8f90",
    "session_id": "sess-1",
    "text": "Order 42 status is paid",
    "author": "agent",
    "tool": "claude",
    "deps": ["s:0123456789abcdef0123456789abcdef"],
    "replaces": []
  }
}
```

Response envelopes:

```json
{
  "v": 1,
  "id": "12345-1",
  "ok": true,
  "result": {
    "status": "ok",
    "claim_id": "a1b2c3d4e5f60718293a4b5c6d7e8f90"
  }
}
```

```json
{
  "v": 1,
  "id": "12345-1",
  "ok": false,
  "error": {
    "code": "no_session",
    "message": "no_session"
  }
}
```

### Registered Broker Ops (`src/broker.rs`, `src/gate.rs`, `src/mapper.rs`)

| Handler | Op Name | Input Params | Output Shape |
| :--- | :--- | :--- | :--- |
| `handle_connection` ([src/broker.rs#L481-L486](../../src/broker.rs#L481-L486)) | `shutdown` | `{}` | `{"shutting_down": true}` |
| `dispatch_builtin_op` ([src/broker.rs#L570-L591](../../src/broker.rs#L570-L591)) | `ping`, `open_session`, `get_session`, `issue_ticket`, `observe`, `claim`, `state`, `recall`, `retract`, `prune`, `why`, `sources_by_ids`, `live_sources`, `count_claims`, `stats` | Op-specific typed params | `{"pong":true,"pid":...}`, `SessionRecord`, `{"ticket":i64}`, `{"status":ObserveStatus}`, `ClaimResult`, `StateOutcome`, `Vec<RecallMatch>`, `{"retracted":bool}`, `{"pruned":usize}`, `Option<WhyReport>`, `Vec<SourceMeta>`, `{"count":usize}`, `WorkspaceStats` |
| `gate::handle_broker_op` ([src/gate.rs#L29-L41](../../src/gate.rs#L29-L41)) | `read_source` | `{"session_id", "name", "params"?}` | `{"evidence_id", "node_id", "display_name", "fingerprint", "rows"?, "value"}` |
| `gate::handle_broker_op` | `observe_file` | `{"session_id"?, "path", "cwd"?, "ttl_s"?}` | `{"skipped":true,"reason"}` or `{"skipped":false,"evidence_id","node_id","fingerprint","status","safe_path"}` |
| `gate::handle_broker_op` | `gate_eval` | `{"session_id", "ttl_s"?}` | `{"decision":"allow\|deny\|ask","state":"fresh\|stale\|suspect\|unknown","reason","notice"?,"blocking_claims":[ClaimItem],"suspect_claims":[ClaimItem],"unknown_sources":[UnknownItem]}` |
| `gate::handle_broker_op` | `watch_tick` | `{"batch"?}` | `{"pruned": usize, "changed": [{"node_id","display_name","fingerprint"}], "errors": [{"node_id","display_name","reason"}]}` |
| `gate::handle_broker_op` | `doctor_info` | `{}` | `{"stats": WorkspaceStats, "indexed_files": i64, "index_meta": {"embedder","embed_dim","last_scan_at"} \| null}` |
| `mapper::handle_broker_op` ([src/mapper.rs#L140-L152](../../src/mapper.rs#L140-L152)) | `index_workspace` | `{"paths"?, "force"?}` | `IndexSummary` (`indexed_files`, `skipped_files`, `removed_files`, `total_components`, `embedder`, `dim`) |
| `mapper::handle_broker_op` | `index_file` | `{"path", "cwd"?}` | `{"indexed": bool, "removed"?, "unchanged"?, "file_path"?, "reason"?, "components"?, "embedder"?}` |
| `mapper::handle_broker_op` | `map_components` | `{"query", "kind"?, "path_prefix"?, "limit"?, "refresh"?}` | `Vec<ComponentSearchHit>` (each with `ClaimBadgeCounts`, zero `claim_text`) |

### Native Code Types (`src/types.rs`, `src/config.rs`, `src/broker.rs`, `src/mapper.rs`, `src/sources.rs`, `src/mcp.rs`)

```rust
// src/types.rs:L53-L292
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum OnUnknown {
    #[default]
    Ask,
    Deny,
    Allow,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ClaimState {
    Fresh,
    Stale,
    Suspect,
    Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ObserveStatus {
    Ok,
    Changed,
    Retry,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SourceKind {
    File,
    Postgres,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum StateMode {
    Recall,
    Gate,
    Sources,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct LimitsConfig {
    pub claim_text_max_chars: usize,
    pub max_basis: usize,
    pub max_claims: usize,
    pub max_session_claims: usize,
    pub max_rows: usize,
    pub max_file_bytes: u64,
    pub claim_ttl_s: i64,
    pub session_ttl_s: i64,
    pub prune_batch: usize,
    pub source_timeout_ms: u64,
    pub gate_timeout_ms: u64,
    pub parallel_checks: usize,
    pub broker_idle_timeout_s: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum ClaimResult {
    Ok { claim_id: String },
    Exists { claim_id: String },
    Error { reason: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StateEntry {
    pub id: String,
    pub state: ClaimState,
    pub changed: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "data", rename_all = "snake_case")]
pub enum StateOutcome {
    NoSession,
    Sources(Vec<String>),
    Claims(Vec<StateEntry>),
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClaimBadgeCounts {
    pub claim_count: usize,
    pub fresh: usize,
    pub stale: usize,
    pub suspect: usize,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ComponentSearchHit {
    pub component_id: String,
    pub file_path: String,
    pub file_sha256: String,
    pub kind: String,
    pub symbol_name: String,
    pub signature: String,
    pub imports: Vec<String>,
    pub summary: String,
    pub line_start: i32,
    pub line_end: i32,
    pub score: f64,
    pub claims: ClaimBadgeCounts,
}
```

```rust
// src/config.rs:L13-L144
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub workspace: String,
    #[serde(default)]
    pub gate: GateConfig,
    #[serde(default)]
    pub limits: LimitsConfig,
    #[serde(default)]
    pub source: BTreeMap<String, SourceConfig>,
    #[serde(default)]
    pub files: FilesConfig,
    #[serde(default)]
    pub index: IndexConfig,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct GateConfig {
    pub on_unknown: OnUnknown,
    pub guard: GuardPatterns,
    pub guard_command: GuardPatterns,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct GuardPatterns {
    pub any: Vec<String>,
    pub claude: Vec<String>,
    pub agy: Vec<String>,
    pub omp: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase", deny_unknown_fields)]
pub enum SourceConfig {
    Postgres(PostgresSourceConfig),
    File(FileSourceConfig),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PostgresSourceConfig {
    pub dsn_env: String,
    pub query: String,
    #[serde(default)]
    pub params: BTreeMap<String, ParamType>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileSourceConfig {
    pub path: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ParamType {
    Int,
    Float,
    Bool,
    #[serde(alias = "string", alias = "text")]
    Str,
    Uuid,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct FilesConfig {
    pub allow_gitignored: bool,
    pub allow_paths: Vec<String>,
    pub deny_paths: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct IndexConfig {
    pub enabled: bool,
    pub dim: usize,
    pub exclude: Vec<String>,
    pub embedder: EmbedderConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct EmbedderConfig {
    pub kind: String,
    pub endpoint: Option<String>,
    pub model: Option<String>,
    pub api_key_env: Option<String>,
    pub timeout_ms: u64,
    pub fallback_to_builtin: bool,
}
```

```rust
// src/mcp.rs:L190-L296 (8 MCP Tool Input Schemas)
pub struct ReadSourceParams {
    pub session: String,
    pub name: String,
    pub params: Option<Map<String, Value>>,
}

pub struct ClaimParams {
    pub session: String,
    pub text: String,
    pub because: Option<Vec<String>>,
    pub replaces: Option<Vec<String>>,
    pub author: Option<String>,
    pub tool: Option<String>,
}

pub struct RecallParams {
    pub session: String,
    pub about: Option<Vec<String>>,
    pub words: Option<String>,
    pub limit: Option<usize>,
}

pub struct WhyParams {
    pub session: Option<String>,
    #[serde(alias = "claim_id")]
    pub claim: String,
}

pub struct CheckParams {
    pub session: String,
}

pub struct RetractParams {
    pub session: String,
    #[serde(alias = "claim_id")]
    pub claim: String,
    pub reason: String,
}

pub struct IndexWorkspaceParams {
    pub session: Option<String>,
    pub paths: Option<Vec<String>>,
    pub force: Option<bool>,
}

pub struct MapComponentsParams {
    pub query: String,
    pub session: Option<String>,
    pub kind: Option<String>,
    pub path_prefix: Option<String>,
    pub limit: Option<usize>,
    pub refresh: Option<bool>,
}
```

```rust
// src/mapper.rs:L59-L79, src/hooks.rs:L11-L46, src/broker.rs:L108-L132
pub struct ExtractedComponent {
    pub kind: String,
    pub symbol_name: String,
    pub signature: String,
    pub imports: Vec<String>,
    pub summary: String,
    pub line_start: i32,
    pub line_end: i32,
}

pub struct IndexSummary {
    pub indexed_files: usize,
    pub skipped_files: usize,
    pub removed_files: usize,
    pub total_components: usize,
    pub embedder: String,
    pub dim: usize,
}

pub enum HookClient { Claude, Agy, Omp }

pub struct BrokerRequest { pub v: u32, pub id: String, pub op: String, pub workspace: String, pub params: Value }
pub struct BrokerError { pub code: String, pub message: String }
pub struct BrokerResponse { pub v: u32, pub id: String, pub ok: bool, pub result: Option<Value>, pub error: Option<BrokerError> }
```

### DuckDB Component-Map Schema (`src/store.rs`)

```sql
-- src/store.rs:L90-L123
CREATE TABLE IF NOT EXISTS components (
    workspace TEXT NOT NULL,
    component_id TEXT NOT NULL,
    file_path TEXT NOT NULL,
    file_sha256 TEXT NOT NULL,
    kind TEXT NOT NULL,
    symbol_name TEXT NOT NULL,
    signature TEXT NOT NULL,
    imports_json TEXT NOT NULL,
    summary TEXT NOT NULL,
    line_start INTEGER NOT NULL,
    line_end INTEGER NOT NULL,
    embedding FLOAT[256] NOT NULL,
    indexed_at BIGINT NOT NULL,
    PRIMARY KEY (workspace, component_id)
);
CREATE INDEX IF NOT EXISTS idx_components_ws_file ON components (workspace, file_path);

CREATE TABLE IF NOT EXISTS component_files (
    workspace TEXT NOT NULL,
    file_path TEXT NOT NULL,
    file_sha256 TEXT NOT NULL,
    mtime_ns BIGINT NOT NULL,
    byte_size BIGINT NOT NULL,
    indexed_at BIGINT NOT NULL,
    PRIMARY KEY (workspace, file_path)
);

CREATE TABLE IF NOT EXISTS component_index_meta (
    workspace TEXT PRIMARY KEY,
    embedder TEXT NOT NULL,
    embed_dim INTEGER NOT NULL,
    last_scan_at BIGINT NOT NULL
);
```

## 3. Parameter & Field Validation Rules

### Configuration (`contextloom.toml`, [src/config.rs](../../src/config.rs#L178-L390))

| Field / Flag | Type | Required | Default | Validation Constraints & Bounds |
| :--- | :--- | :--- | :--- | :--- |
| `workspace` | `string` | Yes | — | Matches `^[a-z0-9-]{1,40}$`; rejected if empty, uppercase, underscore, or `> 40` chars |
| `gate.on_unknown` | `OnUnknown` | No | `"ask"` | One of `"ask"`, `"deny"`, `"allow"` |
| `gate.guard.<tool>` | `Vec<string>` | No | `[]` | Valid regex per entry (`any`, `claude`, `agy`, `omp`); compiled anchored `^(?:...)$` |
| `gate.guard_command.<tool>` | `Vec<string>` | No | `[]` | Valid regex per entry (`any`, `claude`, `agy`, `omp`); compiled unanchored |
| `source.<name>` | `SourceConfig` | No | `{}` | Name matches `^[a-zA-Z0-9_-]{1,64}$`; `deny_unknown_fields` enforced |
| `source.<name>.dsn_env` | `string` | Yes (pg) | — | Valid env var name (`^[A-Za-z_][A-Za-z0-9_]{0,127}$`); plaintext URLs/passwords rejected |
| `source.<name>.query` | `string` | Yes (pg) | — | Non-empty; `%(name)s` compiled to `$1..$N`; `%%` unescaped; bare `%s` rejected; placeholder set MUST equal `params` keys |
| `source.<name>.path` | `string` | Yes (file) | — | Non-empty path |
| `index.enabled` | `bool` | No | `true` | Enables codebase component indexing |
| `index.dim` | `usize` | No | `256` | Min: `1`, Max: `4096` (`DEFAULT_EMBED_DIM = 256`); dynamic `ensure_components_dim` recreates `components` if changed |
| `index.embedder.kind` | `string` | No | `"builtin-hash-v1"` | One of `"builtin-hash-v1"`, `"http"` |
| `index.embedder.endpoint` | `Option<string>` | If `"http"` | `None` | Starts with `http://` or `https://`; host required; embedded `@` credentials rejected |
| `index.embedder.api_key_env` | `Option<string>` | No | `None` | Valid env var name if set (`^[A-Za-z_][A-Za-z0-9_]{0,127}$`) |
| `index.embedder.timeout_ms` | `u64` | No | `2000` | Must be `> 0` |

### Resource Limits (`LimitsConfig`, [src/types.rs#L6-L147](../../src/types.rs#L6-L147))

| Field | Type | Default | Validation Constraints & Bounds |
| :--- | :--- | :--- | :--- |
| `claim_text_max_chars` | `usize` | `2000` | Must be `> 0` |
| `max_basis` | `usize` | `256` | Must be `> 0` |
| `max_claims` | `usize` | `10_000` | Must be `> 0` |
| `max_session_claims` | `usize` | `200` | Must be `> 0` |
| `max_rows` | `usize` | `200` | Must be `> 0` |
| `max_file_bytes` | `u64` | `5_242_880` (`5 MiB`) | Must be `> 0` |
| `claim_ttl_s` | `i64` | `2_592_000` (`30d`) | Must be `> 0` |
| `session_ttl_s` | `i64` | `86_400` (`24h`) | Must be `> 0` |
| `prune_batch` | `usize` | `100` | Must be `> 0` |
| `source_timeout_ms` | `u64` | `2000` | Must be `> 0` |
| `gate_timeout_ms` | `u64` | `3000` | Must be `> 0` |
| `parallel_checks` | `usize` | `8` | Must be `> 0` |
| `broker_idle_timeout_s` | `u64` | `30` | Must be `> 0` |

### CLI Commands (`src/main.rs`, `src/gate.rs`, `src/mapper.rs`, `src/mcp.rs`, `src/hooks.rs`)

- `contextloom broker [--workspace-root DIR] [--db-path FILE] [--workspace NAME] [--idle-timeout SECS]` ([src/main.rs#L51-L109](../../src/main.rs#L51-L109))
- `contextloom mcp [--workspace-root DIR] [--db-path FILE] [--workspace NAME]` ([src/mcp.rs#L20-L79](../../src/mcp.rs#L20-L79))
- `contextloom hook <claude|agy|omp> [args...]` (`omp` accepts `[event] [--event E] [--session SID] [--tool T] [--command CMD] [--path P]... [--cwd DIR]`) ([src/hooks.rs#L68-L138](../../src/hooks.rs#L68-L138))
- `contextloom map <query> [--kind K] [--path P] [--limit N] [--no-refresh] [--json]` ([src/mapper.rs#L235-L337](../../src/mapper.rs#L235-L337))
- `contextloom index [--force] [--path P]... [--json]` ([src/mapper.rs#L339-L396](../../src/mapper.rs#L339-L396))
- `contextloom why <claim_id> [--workspace-root DIR] [--json]` ([src/gate.rs#L1013-L1102](../../src/gate.rs#L1013-L1102))
- `contextloom watch [--interval SECS] [--once] [--max-ticks N] [--workspace-root DIR] [--json]` ([src/gate.rs#L1104-L1226](../../src/gate.rs#L1104-L1226))
- `contextloom demo [--postgres] [--dsn DSN] [--json]` ([src/gate.rs#L1228-L1407](../../src/gate.rs#L1228-L1407))
- `contextloom doctor [--workspace-root DIR] [--json]` ([src/gate.rs#L1409-L1570](../../src/gate.rs#L1409-L1570))

### Vectorized Component-Map & Hook Contracts

- **Component ID & Structural Extraction:** `component_id = sha256_hex("<file_path>:<kind>:<symbol_name>:<line_start>")[:32]` ([src/mapper.rs#L2409-L2412](../../src/mapper.rs#L2409-L2412)). Extractors cover Rust, Go, Python, TS/JS, SQL, TOML, and Markdown, capping `summary` to `500` chars (`MAX_SUMMARY_CHARS`) and `signature` to `280` chars (`MAX_SIGNATURE_CHARS`).
- **Offline Embedding & Hybrid Ranking:** `embed_builtin_component` ([src/mapper.rs#L2421-L2440](../../src/mapper.rs#L2421-L2440)) weights `symbol_name` (`3.0x`), `file_path` (`2.0x`), `signature`/`imports` (`1.5x`), `kind`/`summary` (`1.0x`) using signed FNV-1a/SplitMix64 hashing over tokens, camelCase/snake_case subtokens, path segments, and 3/4-grams, L2-normalized with `[1.0, 0.0, ...]` zero-norm fallback (`zero_fallback_vec`). DuckDB ranks via `0.65 * cos_sim + 0.35 * lex_score` (`isnan`/negative clamped to `0.0`, [src/mapper.rs#L2169-L2195](../../src/mapper.rs#L2169-L2195)), joining `claim_basis` + `claims` + `nodes_now` without selecting `claims.claim_text`.
- **Hook Adapter & Sanitization Rules (`src/hooks.rs`):**
  - ContextLoom's own MCP names (`is_contextloom_own_tool`, [src/hooks.rs#L599-L607](../../src/hooks.rs#L599-L607)) are always exempt before socket dial.
  - `agy` `call_mcp_tool` normalizes to `mcp_<ServerName>_<ToolName>` ([src/hooks.rs#L586-L597](../../src/hooks.rs#L586-L597)); `PostToolUse` ignores any event with non-empty `error`.
  - `omp` `edit` extracts `details.path` and `details.perFileResults[].path`; `read` falls back to stripping `:line` / `:line-end` / `:raw` via `resolve_omp_read_path`; `tool_call` maps `ask` -> `deny`; `before_agent_start` skips `reason == "revive"`.

## 4. Deterministic Execution & State Transitions

1. **Session Open (`Store::open_session_at`, [src/store.rs#L180-L227](../../src/store.rs#L180-L227)):** Validate non-empty `session_id` and `ttl_s > 0`; if `expires_at <= now_epoch`, purge `session_reads` and `sessions` before upserting so stale reads never resurrect.
2. **Ticketed Observe (`Store::issue_ticket` + `Store::observe_at`, [src/store.rs#L266-L407](../../src/store.rs#L266-L407)):** Allocate monotonic `ticket` before external read; reject stale overlapping reads (`cur_fp != fingerprint` and `ticket <= applied_seq`) with `ObserveStatus::Retry` and zero DB writes. Otherwise update `nodes_now`, `sources`, `events('changed')` (on `Changed`), and active `session_reads` (when `session_ttl_s > 0`).
3. **Claim Creation (`Store::claim_at`, [src/store.rs#L437-L761](../../src/store.rs#L437-L761)):** Enforce `claim_text_max_chars`, duplicate `claim_id` (`Exists`), active session (`no_session`), `max_claims` (`workspace_full`), `max_basis`, and `max_session_claims`. Declared mode merges parent basis (upgrading `declared = true`, rejecting retracted/expired/conflicting parents); inferred mode folds live `s:*` and fitting `c:*` session reads (`no_evidence` if empty). Atomically marks `replaces` targets `'dead'`.
4. **Gate Evaluation & Parallel Re-Check (`handle_gate_eval`, [src/gate.rs#L261-L441](../../src/gate.rs#L261-L441); `Store::state_at`, [src/store.rs#L774-L1056](../../src/store.rs#L774-L1056)):** Reads session `Sources` + tickets under lock, runs `run_parallel_rechecks` outside lock against files and read-only Postgres (`BEGIN READ ONLY` + `SET LOCAL statement_timeout`), submits `observe_at(..., session=None, ttl=0)` retrying `Retry` up to 3 rounds, evaluates `StateMode::Gate` (`state != Fresh && unseen`), merges `unknown` sources per `on_unknown`, and emits sanitized `blocking_claims` / `suspect_claims` / `unknown_sources`.
5. **Component Indexing & Sync (`run_index_workspace_with_ctx`, [src/mapper.rs#L494-L578](../../src/mapper.rs#L494-L578); `run_index_file_with_ctx`, [src/mapper.rs#L669-L845](../../src/mapper.rs#L669-L845)):** Walks safe non-excluded/non-secret/non-gitignored repo files, diffs `(mtime_ns, byte_size)` and `sha256_hex`, extracts and embeds updated files outside lock, commits `components` + `component_files` + `component_index_meta`, and refreshes tracked `nodes_now` SHA-256 entries via `sync_tracked_file_node_tx` without modifying `session_reads`.
6. **Retract & Prune (`Store::retract_at`, [src/store.rs#L1069-L1124](../../src/store.rs#L1069-L1124); `Store::prune_at`, [src/store.rs#L1130-L1197](../../src/store.rs#L1130-L1197)):** Marks retracted claims `'dead'`; `prune_at` deletes up to `batch` expired claims (keeping child `claim_basis` intact), purges expired sessions, and caps `events` to `10,000` newest rows.

## 5. Error Taxonomy & Status Codes

### Claim Reason Codes (`ClaimResult::Error { reason }`)

| Reason Code | Trigger Condition | Retryable by Caller? |
| :--- | :--- | :--- |
| `claim_too_long` | `claim_text.chars().count() > limits.claim_text_max_chars` | Yes (shorten claim text) |
| `no_session` | Session missing or `expires_at <= now_epoch` | Yes (call `open_session`) |
| `workspace_full` | `COUNT(claims) >= limits.max_claims` | Yes (after `prune`) |
| `not_read:<node_id>` | Declared dependency not in `session_reads` | Yes (read/recall dependency first) |
| `retracted:<node_id>` | Declared `c:*` dependency has `session_reads` fingerprint `"dead"` | No |
| `expired:<node_id>` | Declared `c:*` dependency missing from `claims` | No (re-derive claim from sources) |
| `evidence_conflict:<node_id>` | Merging basis yields two distinct fingerprints for same node | No (re-read sources cleanly) |
| `no_evidence` | Inferred claim (`deps = []`) has empty resulting basis | Yes (read sources first) |
| `basis_too_large` | Merged basis exceeds `limits.max_basis` | No (narrow dependencies) |
| `session_full` | Session `c:*` read count `>= limits.max_session_claims` | Yes (open new session) |

### Source Rejection, Gate, Broker, and MCP Error Codes

| Layer | Code / Symbol | Trigger Condition | Retryable by Caller? |
| :--- | :--- | :--- | :--- |
| File Source (`FileRejection`) | `invalid_path` / `outside_repo` / `symlink_escape` / `secret_file` / `denied_path` / `gitignored` / `not_regular_file` / `file_too_large` | Empty path, traversal/escape outside repo, `.env*`/`*.pem`/`*.key`, `deny_paths`, gitignored, dir/special file, or `> max_file_bytes` | No |
| Postgres / Gate (`CheckFailure`) | `too_many_rows` / `missing_env` / `timeout` / `unreachable` / `concurrent_retry_exhausted` | Query rows `> max_rows`, missing DSN env var, `source_timeout_ms`/`gate_timeout_ms` exceeded, DB error, or 3x `Retry` exhausted | Transient (`timeout`/`unreachable`/`retry`) only |
| Broker Wire (`BrokerError.code`) | `unsupported_version` / `frame_too_large` / `invalid_utf8` / `invalid_json` / `unknown_op` / `no_session` / `config_error` / `store_error` / `broker_error` / `source_error` / `timeout` / `invalid_input` / `unsupported` / `io_error` / `json_error` | Protocol mismatch, frame `> 4 MiB`, malformed payload, missing session, or backend failure | Transient IO (`BrokerClient::call` auto-retries once on EOF/BrokenPipe) |
| MCP Tool Errors (`tool_err`) | `no_session` / `config_error` / `invalid_input` / `not_found` / `broker_error` + claim reason codes | Missing/expired session, bad config/params, missing claim, or broker error | Per underlying cause |

## 6. Boundary Test Matrix

| Suite & Test Function | Scope & Verified Invariant | Source Link |
| :--- | :--- | :--- |
| `test_config_validation` | TOML schema bounds, `deny_unknown_fields`, `*_env` enforcement, `%(name)s` vs `params`, `%s` rejection | [tests/store_test.rs#L29](../../tests/store_test.rs#L29) |
| `test_phase1_case01` .. `case12` | 50-thread claim persistence, nested/unrelated isolation, stale-at-birth, `Suspect` vs `Stale`, `Retry` ordering, retraction, all reason codes, expired-parent retention, missing-source `Stale`, workspace isolation | [tests/store_test.rs#L152-L1108](../../tests/store_test.rs#L152-L1108) |
| `test_reread_block_clearing_and_session_ttl_and_replaces` | Gate clears on re-read while `recall` stays `Stale`; TTL purge prevents read resurrection; `replaces` atomic retraction | [tests/store_test.rs#L1109](../../tests/store_test.rs#L1109) |
| `test_gate_latency_50x5_and_200x255_under_50ms` | `50x5` and `200x255` gate evaluation `< 50 ms` | [tests/store_test.rs#L1213](../../tests/store_test.rs#L1213) |
| `test_component_map_schema_initialized` | `FLOAT[256]` storage + `array_cosine_similarity` | [tests/store_test.rs#L1337](../../tests/store_test.rs#L1337) |
| `test_model_150_seeds_x_40_steps` | 150-seed x 40-step differential state-machine parity vs `RefModel` | [tests/store_test.rs#L1842](../../tests/store_test.rs#L1842) |
| `tests/broker_test.rs` (5 tests) | 50-process concurrent Unix-socket writes (`50/50`), `> 98B` `/tmp/contextloom-*.sock` fallback, 1s idle prune + `CHECKPOINT`, `SIGKILL` EOF respawn | [tests/broker_test.rs#L66-L250](../../tests/broker_test.rs#L66-L250) |
| `test_file_fingerprinting_absent_symlinks_and_secrets` | Canonical file locators, missing -> `"absent"`, symlink/dangling escapes, `.env*`/`*.pem`/`*.key`, `.gitignore` | [tests/sources_gate_test.rs#L53](../../tests/sources_gate_test.rs#L53) |
| `test_gate_eval_*` (5 tests) + `test_read_source_*` | File change/delete/re-read, unsafe filename sanitization, `Suspect` notice, `parallel_checks` + `gate_timeout_ms` enforcement, configured file `read_source` | [tests/sources_gate_test.rs#L187-L565](../../tests/sources_gate_test.rs#L187-L565), [L1160](../../tests/sources_gate_test.rs#L1160) |
| `test_cli_demo_why_watch_and_doctor` | Standalone `< 60 s` `demo`, `why --json`, `watch --once`, `doctor --json` | [tests/sources_gate_test.rs#L567](../../tests/sources_gate_test.rs#L567) |
| `test_real_postgres_18_4_full_lifecycle` | Ephemeral PostgreSQL `18.4` (`initdb`/`pg_ctl`): binary type decoding, `UPDATE` gate block + re-read clear, `pg_sleep` -> `unknown`, stopped DB -> `unknown`, `too_many_rows`, write rejection | [tests/sources_gate_test.rs#L808](../../tests/sources_gate_test.rs#L808) |
| `tests/mapper_test.rs` (8 tests) | Multi-language extraction, `builtin-hash-v1` + cosine ranking, incremental `SHA-256` refresh/delete, exclusions, claim badges (`fresh -> stale/suspect`), `NaN` prevention, HTTP `/v1/embeddings` fallback + dim recreation, `contextloom index/map` CLI | [tests/mapper_test.rs#L37-L1168](../../tests/mapper_test.rs#L37-L1168) |
| `tests/hooks_contract_test.rs` (5 tests) | All 37 JSON fixtures (missing-config fast-path + guarded contract), ContextLoom own-tool exemption, malformed JSON, `on_unknown`, `:line`/`:raw` selector stripping | [tests/hooks_contract_test.rs#L186-L795](../../tests/hooks_contract_test.rs#L186-L795) |
| `tests/mcp_security_test.rs` (4 tests) | Live stdio `rmcp` 8-tool JSON-RPC stdout purity, prompt-injection & control-char isolation, session `cwd` resolution/escape rejection, end-to-end unmocked `hook` + `broker` + `mcp` | [tests/mcp_security_test.rs#L40-L1048](../../tests/mcp_security_test.rs#L40-L1048) |
