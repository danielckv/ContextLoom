---
title: "ADR-0001: Adopt Single Rust Binary with Embedded DuckDB and Unix-Socket Broker"
doc_type: "adr"
adr_number: 1
status: "accepted"
superseded_by: null
supersedes: []
date: "2026-12-26"
last_synced_commit: "unborn"
touched_paths:
  - "Cargo.toml"
  - "src/lib.rs"
  - "src/types.rs"
  - "src/config.rs"
  - "src/store.rs"
  - "src/broker.rs"
  - "src/main.rs"
---

# ADR-0001: Adopt Single Rust Binary with Embedded DuckDB and Unix-Socket Broker

> **Decision Metadata**
> - **Status:** Accepted
> - **Date:** `2026-12-26`
> - **Sync Commit:** `unborn`
> - **Code Anchors:** [src/store.rs](../../src/store.rs), [src/broker.rs](../../src/broker.rs), [src/config.rs](../../src/config.rs), [src/types.rs](../../src/types.rs)

## 1. Context & Problem Statement

- **Triggering Condition:** ContextLoom requires zero-daemon installation and concurrent shared memory across local coding agents (`claude`, `agy`, `omp`) together with a vectorized codebase component map, without requiring a Python runtime, an external Redis server, or non-system `.dylib` libraries.
- **System Constraints:**
  - **Zero external runtime daemons:** No external Redis process or `libduckdb.dylib` / `libpq.dylib` / `libonnxruntime.dylib` shared-library dependencies.
  - **Single-writer storage lock:** Embedded DuckDB allows only one read-write process at a time, while concurrent agent hooks and stdio MCP servers invoke `contextloom` across separate OS processes.
  - **Latency budgets:** `state` gate evaluation under `< 50 ms` for 200 claims x 255 sources; unguarded hook invocations exit before socket connection; 50 parallel OS client writes persist 50/50 claims reliably.
  - **Offline component vectorization:** Component indexing MUST work out of the box with zero network fetches or pre-downloaded weights (`FLOAT[256]` + `array_cosine_similarity`).
  - **macOS `sun_path` bound:** Unix domain socket paths MUST fit within `MAX_UNIX_SOCK_PATH_BYTES = 98` ([src/types.rs#L23](../../src/types.rs#L23)).
- **Current Bottleneck / Gap:** A Python + Redis architecture forces two runtime dependencies (`python3` + `redis-server`), five separate Lua scripts, and an extra vector index store, while spawning DuckDB directly inside every short-lived hook process fails under concurrent writers.

## 2. Decision Drivers

- **Driver 1 (Primary):** Single compiled native binary with zero non-system `.dylib` dependencies and deterministic offline first-run behavior.
- **Driver 2:** Exact transactional parity for lineage semantics (`fresh`, `stale`, `suspect`, `unknown`), monotonic read tickets (`ticket <= applied_seq` -> `Retry`), and atomic claim replacement/pruning.
- **Driver 3:** High multi-process write throughput and low cold CLI startup latency across concurrent hook invocations.
- **Driver 4:** First-class `FLOAT[N]` vector storage and `array_cosine_similarity` inside the same database file that tracks source-lineage claims.

## 3. Considered Options & Tradeoff Matrix

Measured evaluation binaries on `darwin/arm64` (`clang 21.0.0`, DuckDB `v2.0.1`):

| Criterion | Option A (Chosen): Rust + Bundled DuckDB + `.contextloom/sock` | Option B: Go (`CGO_ENABLED=1`) + `duckdb-go/v2` | Option C: Python + External Redis + Lua Scripts |
| :--- | :--- | :--- | :--- |
| **Core Mechanism** | `rustc 1.100.1`, `duckdb 1.20001.0` (`bundled`), single-writer Unix-socket broker, `FLOAT[256]` | `go 1.26.2`, `duckdb-go/v2 v2.20001.0` (`libduckdb_static.a`), Unix-socket broker | Python `3.11+`, external `redis-server 7.0+`, 5 Lua scripts |
| **Latency / Throughput** | 50 threads: `10.51 ms` total; 50 processes: `42.47 ms`; cold `hook`: `10.21–12.33 ms` (`p50=10.21–10.56 ms`) | 50 goroutines: `94.501 ms` total; 50 processes: `90.749 ms`; cold `hook`: `11.91–24.92 ms` | External TCP/Unix RTT per op; no embedded SQL vector map |
| **Binary / Deps / Build** | `43.85 MiB` stripped (`56.45 MiB` unstripped); 0 non-system `.dylib`s; `86.21 s` clean release build (`0.76 s` incremental) | `57.4 MiB` stripped (`72.2 MiB` unstripped); 0 non-system `.dylib`s; `3.636 s` clean build (`0.519 s` incremental) | Requires Python `.venv` + running `redis-server` daemon |
| **Vector & IO Ecosystem** | `builtin-hash-v1` (`1.762 ms / 1,000` items), `rmcp 3.17.0`, pure-Rust `postgres 0.19.15` + `rustls 0.23` | AST hashing (`1.295 ms / 1,000`), `go-potion v0.2.1` (cache needed offline), `mcp-go`, `pgx/v5` | Requires separate vector engine or external dependencies |
| **Operational Complexity** | Low — single binary, auto-spawned idle-timeout broker | Low — single binary, auto-spawned idle-timeout broker | High — external daemon lifecycle, ACLs, RDB/AOF durability config |
| **Failure Blast Radius** | Local `.contextloom/` state directory per repo; broker respawns on EOF | Local `.contextloom/` state directory per repo | External Redis outage halts all workspaces sharing server |
| **Verdict** | **Selected** | Rejected (`+13.5 MiB` larger stripped binary, `2.1x–9.0x` slower 50-way concurrency, slower cold startup) | Rejected (external Python + Redis dependencies violate single-binary goal) |

## 4. The Decision (Architecture & Contract)

We adopt **Option A (Single Rust Binary + Embedded DuckDB `v2.0.1` + `.contextloom/sock` Broker + `FLOAT[256]` Component Map)** implemented in [Cargo.toml](../../Cargo.toml), [src/types.rs](../../src/types.rs#L6-L336), [src/config.rs](../../src/config.rs#L13-L467), [src/store.rs](../../src/store.rs#L13-L1911), and [src/broker.rs](../../src/broker.rs#L43-L1258).

### Interface / Signature

```rust
// src/store.rs:L126-L1197
pub struct Store {
    conn: Connection,
}

impl Store {
    pub fn open(path: &Path) -> Result<Self>;
    pub fn open_in_memory() -> Result<Self>;
    pub fn checkpoint(&self) -> Result<()>;
    pub fn open_session_at(&mut self, ws: &str, session_id: &str, tool: &str, cwd: &str, ttl_s: i64, now_epoch: i64) -> Result<()>;
    pub fn issue_ticket(&mut self, ws: &str) -> Result<i64>;
    pub fn observe_at(&mut self, ws: &str, ticket: i64, node_id: &str, fingerprint: &str, session_id: Option<&str>, session_ttl_s: i64, source_meta: Option<&SourceMeta>, now_epoch: i64) -> Result<ObserveStatus>;
    pub fn claim_at(&mut self, ws: &str, claim_id: &str, session_id: &str, claim_text: &str, author: &str, tool: &str, deps: &[String], replaces: &[String], limits: &LimitsConfig, now_epoch: i64) -> Result<ClaimResult>;
    pub fn state_at(&mut self, ws: &str, mode: StateMode, session_id: &str, claim_ids: &[String], session_ttl_s: i64, now_epoch: i64) -> Result<StateOutcome>;
    pub fn retract_at(&mut self, ws: &str, claim_id: &str, session_id: Option<&str>, reason: &str, session_ttl_s: i64, now_epoch: i64) -> Result<bool>;
    pub fn prune_at(&mut self, ws: &str, batch: usize, now_epoch: i64) -> Result<usize>;
}

// src/broker.rs:L227-L234 & L860-L868
pub struct BrokerServer { /* single Mutex<Store>, UnixListener, FlockGuard, idle timeout */ }
pub struct BrokerClient { /* persistent NDJSON UnixStream with auto-spawn & 1x EOF reconnect */ }
```

### Wire / Config Schema

```sql
-- src/store.rs:L90-L106 (component vector table alongside lineage tables)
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
```

```toml
# src/config.rs:L13-L144 (contextloom.toml contract)
workspace = "shop-1"

[index]
enabled = true
dim = 256

[index.embedder]
kind = "builtin-hash-v1"
timeout_ms = 2000
fallback_to_builtin = true
```

## 5. Consequences & Invariants

> **Enforced Invariants**
> 1. **Single RW DuckDB Handle:** Only `BrokerServer` ([src/broker.rs#L272-L408](../../src/broker.rs#L272-L408)) holds the live read-write DuckDB `Connection` behind `Mutex<Store>` ([src/broker.rs#L160](../../src/broker.rs#L160)), and all auto-spawn / shutdown unlinks coordinate via exclusive `flock` on `.contextloom/broker.lock` ([src/broker.rs#L169-L198](../../src/broker.rs#L169-L198)).
> 2. **Zero Non-System Shared Libraries:** `Cargo.toml` configures `duckdb` with `default-features = false, features = ["bundled"]` ([Cargo.toml#L9](../../Cargo.toml#L9)), `rmcp` without `reqwest` (`transport-io`), and pure-Rust `postgres` + `tokio-postgres-rustls` (`ring`).
> 3. **Read-Ticket Ordering Guard:** `Store::observe_at` ([src/store.rs#L329-L333](../../src/store.rs#L329-L333)) rejects stale overlapping reads (`ticket <= applied_seq` with changed fingerprint) by returning `ObserveStatus::Retry` without mutating `nodes_now` or `session_reads`.
> 4. **No FK Cascade on `claim_basis`:** `claim_basis` ([src/store.rs#L53-L61](../../src/store.rs#L53-L61)) stores copied parent basis rows without foreign-key cascades so pruning an expired parent claim preserves child claim evidence.
> 5. **Config Secret & Workspace Isolation:** `workspace` is parsed solely from `contextloom.toml` (`^[a-z0-9-]{1,40}$`, [src/config.rs#L288-L294](../../src/config.rs#L288-L294)); unknown TOML fields are denied (`deny_unknown_fields`); `dsn_env` and `api_key_env` MUST be environment variable names, never inline credentials ([src/config.rs#L304-L320](../../src/config.rs#L304-L320)).

- **Positive Outcomes:**
  - Single artifact (`target/release/contextloom`) links exclusively against macOS system libraries (`libiconv.2.dylib`, `CoreFoundation`, `libc++.1.dylib`, `libSystem.B.dylib`).
  - Lineage, session state, and `FLOAT[256]` component embeddings live in one atomic `.contextloom/contextloom.duckdb` file, enabling direct SQL joins between `components` and `claim_basis` / `nodes_now`.
  - NDJSON framing over Unix sockets allows `BrokerClient` to reconnect and auto-respawn cleanly on unexpected broker termination.
- **Accepted Tradeoffs & Tech Debt:**
  - Clean `--release` compilation takes `86.21 s` due to DuckDB's bundled C++ amalgamation and unconditional `arrow` crate build (warm incremental builds stay at `0.76 s`).
  - Static DuckDB initialization and binary size add `~8.3 ms` to cold CLI startup (`~10.2–12.3 ms` vs `~2.0 ms` pure-Rust `std`), requiring hook fast-path filtering before socket connection to minimize per-tool latency.
  - Revisit only if DuckDB release build time or binary footprint (`43.85 MiB` stripped) blocks distribution targets, or if multi-host remote synchronization is added later.

## 6. Verification & Code Traceability

| Code Path / Symbol | Role in Decision | Verification Test |
| :--- | :--- | :--- |
| `src/config.rs:Config::from_toml_str` | Strict TOML validation, `%(name)s` query compilation, `*_env` enforcement | [tests/store_test.rs:test_config_validation](../../tests/store_test.rs#L29) |
| `src/store.rs:Store::claim_at` | Transactional lineage recording, basis merge, reason codes, `replaces` | [tests/store_test.rs:test_phase1_case01_50_parallel_claims_kept](../../tests/store_test.rs#L152), [test_phase1_case09_all_reason_codes](../../tests/store_test.rs#L712) |
| `src/store.rs:Store::observe_at` | Monotonic ticket retry guard (`ticket <= applied_seq -> Retry`) | [tests/store_test.rs:test_phase1_case07_overlapping_older_read_returns_retry_and_not_recorded](../../tests/store_test.rs#L598) |
| `src/store.rs:Store::state_at` | `Recall` vs `Gate` (`unseen`) evaluation, re-read clearing, `< 50 ms` latency | [tests/store_test.rs:test_reread_block_clearing_and_session_ttl_and_replaces](../../tests/store_test.rs#L1109), [test_gate_latency_50x5_and_200x255_under_50ms](../../tests/store_test.rs#L1213) |
| `src/store.rs:Store` vs reference model | Step-by-step equivalence across 150 seeds x 40 steps | [tests/store_test.rs:test_model_150_seeds_x_40_steps](../../tests/store_test.rs#L1842) |
| `src/store.rs:SCHEMA_SQL` (`components`) | `FLOAT[256]` storage and `array_cosine_similarity` execution | [tests/store_test.rs:test_component_map_schema_initialized](../../tests/store_test.rs#L1337) |
| `src/broker.rs:BrokerServer` & `BrokerClient` | 50-process concurrency, `sun_path > 98` fallback, idle prune/checkpoint, EOF respawn | [tests/broker_test.rs](../../tests/broker_test.rs#L66-L250) |
