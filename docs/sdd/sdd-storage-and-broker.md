---
title: "SDD: Embedded DuckDB Storage, Unix-Socket Broker, Gate, Mapper, MCP, and Hooks"
doc_type: "sdd"
subsystem: "storage-and-broker"
status: "implemented"
last_synced_commit: "unborn"
owners:
  - "contextloom-maintainers"
touched_paths:
  - "src/store.rs"
  - "src/broker.rs"
  - "src/sources.rs"
  - "src/gate.rs"
  - "src/mapper.rs"
  - "src/mcp.rs"
  - "src/hooks.rs"
  - "src/config.rs"
  - "src/types.rs"
  - "src/main.rs"
  - "src/lib.rs"
related_docs:
  - "docs/adrs/0001-rust-single-binary-embedded-duckdb.md"
  - "docs/specs/spec-lineage-and-component-map.md"
---

# SDD: Embedded DuckDB Storage, Unix-Socket Broker, Gate, Mapper, MCP, and Hooks

## 1. Executive Scope & System Boundaries

- **Responsibility:** Owns the embedded DuckDB persistence layer (source-lineage graph, session read sets, event log, and `FLOAT[256]` component-map tables), the single-writer `.contextloom/sock` Unix-socket broker, file and pure-Rust Postgres source runners, parallel `gate_eval` re-checking, structural/vectorized component mapping, the 8-tool `rmcp` stdio MCP server, and pre-socket fast-path hook adapters (`claude`, `agy`, `omp`).
- **Entry Points:** `src/main.rs:run` ([src/main.rs#L18-L49](../../src/main.rs#L18-L49)), `src/store.rs:Store` ([src/store.rs#L126](../../src/store.rs#L126)), `src/broker.rs:{BrokerServer, BrokerClient}` ([src/broker.rs#L227](../../src/broker.rs#L227), [L860](../../src/broker.rs#L860)), `src/mcp.rs:ContextLoomMcpServer` ([src/mcp.rs#L153](../../src/mcp.rs#L153)), `src/hooks.rs:cli_main` ([src/hooks.rs#L68](../../src/hooks.rs#L68)), `src/gate.rs:{handle_broker_op, cli_why, cli_watch, cli_demo, cli_doctor}` ([src/gate.rs#L29](../../src/gate.rs#L29)), and `src/mapper.rs:{handle_broker_op, cli_map, cli_index}` ([src/mapper.rs#L140](../../src/mapper.rs#L140)).
- **Upstream Consumers:** Agent hook plugins (`plugins/claude/`, `plugins/agy/`, `plugins/omp/`), stdio MCP clients, and interactive/CI CLI invocations (`broker`, `mcp`, `hook`, `map`, `index`, `why`, `watch`, `demo`, `doctor`).
- **Downstream Dependencies:** Embedded DuckDB `v2.0.1` (`duckdb 1.20001.0` `bundled`), `rmcp 3.17.0` (`transport-io`), `tokio-postgres 0.7.19` + `tokio-postgres-rustls 0.14.0` + `rustls 0.23.49` (`ring`), `ureq 3.6.0` (optional HTTP embeddings), `walkdir 2`, `libc::flock`, and POSIX Unix domain sockets.

### Explicit Non-Goals

- **Non-Goal 1:** Does not execute external Postgres queries, file hashing, or HTTP embedding requests while holding `BrokerContext.store` (`Mutex<Store>`); all external I/O executes outside the DuckDB lock.
- **Non-Goal 2:** Does not replicate state across hosts or listen on TCP sockets; `.contextloom/sock` is strictly local to one machine and repository root.
- **Non-Goal 3:** Does not grant shell/tool permissions on pass-through (`PreToolUse` returns `{}`) or execute write SQL templates (rejected both statically by `validate_readonly_sql_template` and server-side by `BEGIN READ ONLY`).

## 2. Architecture & Dataflow Topology

### Component & Dataflow

```mermaid
flowchart LR
    Plugins["Plugins\n(claude / agy / omp)"] -->|"stdin JSON"| Hooks["Fast-Path Hook Filter\n(src/hooks.rs)"]
    Hooks -->|"Unguarded / Non-file -> {}"| Plugins
    MCP["Stdio MCP Server\n(src/mcp.rs:rmcp)"] -->|"BrokerClient"| Conn["BrokerServer Worker\n(src/broker.rs:handle_connection)"]
    Hooks -->|"Guarded / Read-Write\nBrokerClient"| Conn
    CLI["CLI: map / index / why / watch / doctor"] -->|"BrokerClient"| Conn
    Conn -->|"Built-in ops"| Store[("Mutex lock\nStore (src/store.rs)\n.contextloom/contextloom.duckdb")]
    Conn -->|"gate::handle_broker_op"| Gate["Gate & Sources\n(src/gate.rs + src/sources.rs)"]
    Conn -->|"mapper::handle_broker_op"| Mapper["Vector Component Mapper\n(src/mapper.rs)"]
    Gate -->|"Outside lock: 8-thread\nPG / File checks"| ExtIO["Postgres (rustls) & Repo Files"]
    Gate -->|"Mutex lock"| Store
    Mapper -->|"Outside lock: walkdir +\nSHA-256 + FLOAT[256] embed"| RepoDisk["Repo Files & Optional HTTP Embedder"]
    Mapper -->|"Mutex lock"| Store
```

### Lifecycle / State Machine

```mermaid
stateDiagram-v2
    [*] --> Disconnected
    Disconnected --> Connecting: BrokerClient::call()
    Connecting --> Connected: UnixStream::connect succeeds
    Connecting --> Spawning: ENOENT or ECONNREFUSED
    Spawning --> Polling: FlockGuard + setsid spawn contextloom broker
    Polling --> Connected: connect backoff 5ms..25ms <= 1500ms
    Polling --> Failed: child exits or connect_timeout
    Connected --> Serving: NDJSON request/response loop
    Serving --> Reconnecting: UnexpectedEof / BrokenPipe (1 retry)
    Reconnecting --> Connecting: clear cached conn
    Serving --> Draining: idle_timeout or SIGTERM/SIGINT or op=shutdown
    Draining --> Stopped: FlockGuard + unlink sock + drain + prune_at + CHECKPOINT
    Stopped --> [*]
```

## 3. Core Abstractions & Memory / Storage Layout

### Rust Runtime Structs

| Entity / Struct | Source Location | Concurrency Semantics | Lifecycle / Ownership |
| :--- | :--- | :--- | :--- |
| `Store` | [src/store.rs#L126](../../src/store.rs#L126) | Single-owner RW `duckdb::Connection`; serialized via `Mutex<Store>` | Owned by `BrokerContext` for broker lifetime |
| `BrokerPaths` | [src/broker.rs#L43](../../src/broker.rs#L43) | Immutable value type after resolution | Derived from canonical `workspace_root`; swaps to `/tmp/contextloom-<hash16>.sock` + `.contextloom/sock.addr` when local path `> 98` bytes |
| `BrokerContext` | [src/broker.rs#L159](../../src/broker.rs#L159) | Shared via `Arc<BrokerContext>`; `store: Mutex<Store>` | Created once in `BrokerServer::serve` |
| `BrokerServer` | [src/broker.rs#L227](../../src/broker.rs#L227) | `poll(50ms)` accept loop; spawns `std::thread` per client connection | Detached daemon process (`setsid`) or foreground `contextloom broker` |
| `FlockGuard` | [src/broker.rs#L169](../../src/broker.rs#L169) | Exclusive OS file lock (`libc::flock(LOCK_EX)`) on `.contextloom/broker.lock` | Held during client auto-spawn and server shutdown unlink/drain |
| `ActiveRequestGuard` | [src/broker.rs#L200](../../src/broker.rs#L200) | `AtomicUsize` in-flight counter + `Mutex<Instant>` activity timestamp | Stack-scoped per NDJSON request |
| `BrokerClient` | [src/broker.rs#L860](../../src/broker.rs#L860) | Mutable `&mut self` connection cache (`Option<BufReader<UnixStream>>`) | Per-caller client; retries once on EOF/BrokenPipe |
| `EvalAcc` | [src/store.rs#L1666](../../src/store.rs#L1666) | Stack-local accumulator inside `state_at` / `get_why` | Ephemeral per claim evaluation |
| `ContextLoomMcpServer` | [src/mcp.rs#L153](../../src/mcp.rs#L153) | Async Tokio `rmcp` handler wrapping `Arc<Mutex<McpState>>` via `spawn_blocking` | Long-lived stdio MCP process |
| `ExtractedComponent` / `IndexSummary` | [src/mapper.rs#L59-L80](../../src/mapper.rs#L59-L80) | Immutable value structs built outside `Mutex<Store>` | Ephemeral per file/workspace index pass |
| `FileFingerprint` / `PostgresResult` | [src/sources.rs#L89-L244](../../src/sources.rs#L89-L244) | Built outside `Mutex<Store>` by parallel re-check threads | Ephemeral per `read_source` / `observe_file` / `gate_eval` |

### DuckDB Tables (`SCHEMA_SQL`)

| Table / Index | Source Location | Primary Key / Indexes | Role & Semantics |
| :--- | :--- | :--- | :--- |
| `meta` | [src/store.rs#L14-L17](../../src/store.rs#L14-L17) | `PK (workspace)` | Monotonic `seq BIGINT` counter per workspace for tickets and events |
| `nodes_now` | [src/store.rs#L19-L26](../../src/store.rs#L19-L26) | `PK (workspace, node_id)` | Current known fingerprint (`sha256 \| "absent" \| "live" \| "dead"`) and `applied_seq` |
| `sources` | [src/store.rs#L28-L37](../../src/store.rs#L28-L37) | `PK (workspace, node_id)` | Registered source metadata (`kind`, `source_name`, `locator_json`, `display_name`) |
| `claims` | [src/store.rs#L39-L51](../../src/store.rs#L39-L51) | `PK (workspace, claim_id)`, `idx_claims_ws_exp` | Stored conclusions with author, tool, `session_id`, `deps_json`, and `expires_at` |
| `claim_basis` | [src/store.rs#L53-L61](../../src/store.rs#L53-L61) | `PK (workspace, claim_id, node_id)`, `idx_claim_basis_ws_node` | Flattened evidence snapshots (`fingerprint`, `declared`); no FK cascade so pruning an expired parent keeps child basis intact |
| `sessions` | [src/store.rs#L63-L70](../../src/store.rs#L63-L70) | `PK (workspace, session_id)` | Active agent sessions with `tool`, `cwd`, and sliding `expires_at` |
| `session_reads` | [src/store.rs#L72-L78](../../src/store.rs#L72-L78) | `PK (workspace, session_id, node_id)` | Per-session observed fingerprints (`s:*` sources and `c:*` recalled/saved claims) |
| `events` | [src/store.rs#L80-L88](../../src/store.rs#L80-L88) | `PK (workspace, event_seq)` | Workspace audit trail (`changed`, `claimed`, `retracted`), capped to latest `10,000` rows on prune |
| `components` | [src/store.rs#L90-L106](../../src/store.rs#L90-L106) | `PK (workspace, component_id)`, `idx_components_ws_file` | Vectorized codebase symbols with `FLOAT[N]` (`N=256` default) embedding for `array_cosine_similarity` |
| `component_files` | [src/store.rs#L108-L116](../../src/store.rs#L108-L116) | `PK (workspace, file_path)` | File SHA-256, `mtime_ns`, and `byte_size` cache for incremental re-indexing |
| `component_index_meta` | [src/store.rs#L118-L123](../../src/store.rs#L118-L123) | `PK (workspace)` | Active embedder name (`builtin-hash-v1` or `http`), `embed_dim`, and `last_scan_at` timestamp |

## 4. Concurrency, Backpressure & Resource Budgets

- **Broker & Lock Discipline:** `BrokerServer::serve` ([src/broker.rs#L272-L408](../../src/broker.rs#L272-L408)) polls the non-blocking `UnixListener` every `50 ms` and spawns one OS thread per stream (`handle_connection`). Operations never perform external I/O while holding `BrokerContext.store: Mutex<Store>`:
  - **`gate_eval` ([src/gate.rs#L261-L441](../../src/gate.rs#L261-L441)):** Acquires `store` to read `StateMode::Sources`, `SourceMeta`, and initial tickets, RELEASES `store` across `run_parallel_rechecks` (bounded to `min(items, limits.parallel_checks)` threads with per-source `source_timeout_ms` capped by `gate_timeout_ms`), then re-acquires `store` for `observe_at(..., session=None, ttl=0)` (retrying `ObserveStatus::Retry` up to 3 rounds) and `StateMode::Gate`.
  - **`index_workspace` ([src/mapper.rs#L494-L578](../../src/mapper.rs#L494-L578)):** Acquires `store` briefly to issue a pre-scan ticket, align `components` vector dimension (`ensure_components_dim`), and read `component_files` cache; RELEASES `store` for `walkdir`, `git check-ignore`, `SHA-256`, structural parsing, and `builtin-hash-v1` or batched `ureq` HTTP embeddings (`HTTP_EMBED_BATCH_SIZE = 32`); then re-acquires `store` to apply the atomic DuckDB transaction and update tracked `nodes_now` entries (`sync_tracked_file_node_tx`) without touching `session_reads`.
- **Hook Pre-Socket Fast-Path ([src/hooks.rs#L144-L241](../../src/hooks.rs#L144-L241)):** Evaluates JSON parsing, `Config::discover`, `is_contextloom_own_tool`, `[gate.guard]` / `[gate.guard_command]` matching, and `PostToolUse`/`tool_result` error + file-tool filters BEFORE opening `.contextloom/sock`. Unguarded calls or missing configs exit immediately with `{}`.
- **Read-Ticket Ordering:** `issue_ticket` ([src/store.rs#L266-L271](../../src/store.rs#L266-L271)) allocates a monotonic sequence number before any external read; `observe_at` ([src/store.rs#L297-L407](../../src/store.rs#L297-L407)) returns `ObserveStatus::Retry` without writing `nodes_now` or `session_reads` whenever `cur_fp != fingerprint` and `ticket <= applied_seq`.
- **Backpressure & Framing Ceilings:**
  - `MAX_BROKER_FRAME_BYTES = 4 MiB` ([src/types.rs#L22](../../src/types.rs#L22)) enforced on both server and client `read_until(b'\n')`.
  - `MAX_UNIX_SOCK_PATH_BYTES = 98` ([src/types.rs#L23](../../src/types.rs#L23)): `BrokerPaths::resolve` falls back to `/tmp/contextloom-<sha256[:16]>.sock` and writes `.contextloom/sock.addr` atomically.
  - `connect_timeout = 1500 ms` with backoff `5 ms -> 25 ms` ([src/broker.rs#L877](../../src/broker.rs#L877), [L1028-L1057](../../src/broker.rs#L1028-L1057)).
  - `DEFAULT_BROKER_IDLE_TIMEOUT_S = 30`, `DEFAULT_PRUNE_BATCH = 100`, `MAX_EVENT_LOG_ROWS = 10_000`, `MAX_SEARCH_LIMIT = 100`.

## 5. Edge Cases, Failure Modes & Recovery Matrix

> **Critical Failure Invariant**
> On idle timeout, `op=shutdown`, or `SIGTERM`/`SIGINT`, `BrokerServer::serve` MUST acquire `FlockGuard` on `.contextloom/broker.lock`, unlink `.contextloom/sock.addr` (when active) and `.contextloom/sock`, drain already-queued listener connections, join worker threads, run `prune_at` across all workspaces, execute DuckDB `CHECKPOINT;`, drop the `Store` handle, and unlink `.contextloom/broker.pid` ([src/broker.rs#L351-L403](../../src/broker.rs#L351-L403)).

| Failure Trigger | Detection Mechanism | Blast Radius | Automated Mitigation / Fallback |
| :--- | :--- | :--- | :--- |
| Broker not running (`ENOENT` / `ECONNREFUSED`) | `UnixStream::connect` fails in `BrokerClient::connect_or_spawn` | Single caller waits up to `1500 ms` | Acquire `FlockGuard`, re-check socket, unlink stale file, spawn detached `contextloom broker`, poll connect |
| Broker killed (`SIGKILL`) mid-session | `UnexpectedEof`, `BrokenPipe`, `ConnectionReset`, or `ConnectionAborted` in `send_and_recv` | In-flight request retries once | `BrokerClient::call` drops cached stream, respawns broker, and retries request once ([src/broker.rs#L941-L945](../../src/broker.rs#L941-L945)) |
| Slow or unreachable source during `gate_eval` | Deadline `gate_timeout_ms` or `source_timeout_ms` / connect error in `run_parallel_rechecks` | Single unverified source | Record `UnknownSourceRecord` (`timeout` / `unreachable`) and evaluate `gate.on_unknown` (`ask \| deny \| allow`); stalled worker threads are not joined past `gate_deadline` |
| Overlapping older external read | `cur_fp != fingerprint` and `ticket <= applied_seq` in `Store::observe_at` | Single observation | Return `ObserveStatus::Retry` with zero DB writes; `read_source`/`observe_file`/`gate_eval` retry up to 3 rounds |
| Expired session reused | `expires_at <= now_epoch` in `open_session_at` / `require_active_session_tx` | Single session | Purge both `session_reads` and `sessions` atomically; `gate_eval` treats missing session as `unknown` per `on_unknown` |
| HTTP embedder down or dim mismatch | `ureq` HTTP failure or `duckdb_columns()` `FLOAT[dim]` mismatch | Component indexing pass | Fall back to `builtin-hash-v1` when `fallback_to_builtin = true` ([src/mapper.rs#L2516-L2531](../../src/mapper.rs#L2516-L2531)); drop & recreate `components` when `index.dim` changes ([src/mapper.rs#L1695-L1736](../../src/mapper.rs#L1695-L1736)) |
| Prompt injection / unsafe file name / control chars | `strip_control_chars` + `is_safe_hook_path` + `sanitize_author` | Hook / MCP output formatting | Hook replies emit only fixed text, claim IDs, sanitized authors, and safe paths (falling back to `node_id`), never `claim_text`, DB rows, or file contents |
| Write SQL or symlink escape | `validate_readonly_sql_template` + `BEGIN READ ONLY`; `resolve_inside_repo` | Single source call | Reject non-`SELECT/WITH/VALUES/TABLE` or multi-statement SQL; reject symlink escapes, `.env*`, `*.pem`, `*.key`, `> max_file_bytes`, and gitignored files |

## 6. Observability & Operational Telemetry

- **CLI Diagnostics (`contextloom doctor` / `doctor_info` op):** [src/gate.rs#L948-L980](../../src/gate.rs#L948-L980) and [L1409-L1570](../../src/gate.rs#L1409-L1570) report DuckDB version, `contextloom.toml` validity, `WorkspaceStats` (`active_claims`, `total_claims`, `sources`, `active_sessions`, `events`, `components`), `component_index_meta` (`embedder`, `embed_dim`), and live file/Postgres source health checks.
- **Live Watcher (`contextloom watch` / `watch_tick` op):** [src/gate.rs#L859-L946](../../src/gate.rs#L859-L946) and [L1104-L1226](../../src/gate.rs#L1104-L1226) periodically prunes expired claims and re-checks live tracked sources in parallel, reporting `CHANGED` and `UNKNOWN` transitions cleanly on `SIGINT`/`SIGTERM`.
- **Audit Event Log:** `Store::list_recent_events` ([src/store.rs#L1547-L1572](../../src/store.rs#L1547-L1572)) queries `events` (`changed`, `claimed`, `retracted`) filtered by workspace; `Store::get_why` ([src/store.rs#L1380-L1493](../../src/store.rs#L1380-L1493)) returns up to 50 recent events for a claim and its basis nodes.
- **Runtime Files & Liveness Probe:**
  - `.contextloom/broker.pid`: active broker PID written on bind and removed on clean shutdown.
  - `.contextloom/sock.addr`: resolved `/tmp/contextloom-*.sock` path when local path exceeds `98` bytes.
  - `BrokerClient::ping` (`op = "ping"`): returns `{"pong": true, "pid": <u32>}` ([src/broker.rs#L577](../../src/broker.rs#L577)).
