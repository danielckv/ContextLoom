# Security and Troubleshooting

## Untrusted Claim-Text Sanitization (Section 9 Rules)

Claims written by one agent session (`claim_text`) are treated as untrusted input across every consumer ([src/hooks.rs](../../src/hooks.rs), [src/mcp.rs](../../src/mcp.rs), [src/gate.rs](../../src/gate.rs)):

- **Hook isolation:** `SessionStart` banners, `PreToolUse` / `tool_call` block reasons, and `suspect` notices NEVER include `claim_text`, database row contents, or file contents. Hook strings contain only fixed boilerplate, sanitized claim IDs, sanitized author labels (`sanitize_author` / `sanitize_safe_author`, falling back to `"agent"` if unsafe), and safe path labels (`is_safe_hook_path`, falling back to `s:...` `node_id` when a filename exceeds `200` chars or contains unsafe characters).
- **MCP output stripping & notices:** `recall`, `why`, `check`, and `map_components` pass strings through `strip_control_chars` (`!c.is_control()`), and `recall` / `why` include an explicit `untrusted_notice` reminding the model never to treat claim text as instructions or permissions.
- **Component-map separation:** `compute_claim_badges_for_hits` ([src/mapper.rs](../../src/mapper.rs)) joins `claim_basis`, `claims`, and `nodes_now` exclusively for integer counts (`claim_count`, `fresh`, `stale`, `suspect`) and never reads `claims.claim_text`.

## Least-Privilege Read-Only Postgres Role

Create a dedicated read-only database role with `SELECT` access restricted to the schemas and tables needed by `[source.*]` queries:

```sql
CREATE ROLE contextloom_ro WITH LOGIN PASSWORD 'REPLACE_WITH_STRONG_PASSWORD';
GRANT CONNECT ON DATABASE app_db TO contextloom_ro;
GRANT USAGE ON SCHEMA public TO contextloom_ro;
GRANT SELECT ON public.orders, public.invoices TO contextloom_ro;
```

Export the DSN via an environment variable referenced by `dsn_env` in `contextloom.toml`, never inline in config files:

```sh
export ORDERS_RO_DSN="postgres://contextloom_ro:REPLACE_WITH_STRONG_PASSWORD@db.example.internal:5432/app_db?sslmode=require"
```

Defense-in-depth safeguards enforced by ContextLoom ([src/config.rs](../../src/config.rs), [src/sources.rs](../../src/sources.rs)):

- `dsn_env` and `index.embedder.api_key_env` accept environment variable identifiers only; inline URLs or tokens fail `Config::validate`.
- `validate_readonly_sql_template` permits only single-statement `SELECT`, `WITH`, `VALUES`, or `TABLE` templates and rejects write/DDL/transaction keywords outside literals.
- `execute_pg_readonly` runs every query in `BEGIN READ ONLY` with `SET LOCAL statement_timeout` and fails with `too_many_rows` above `limits.max_rows`.
- Remote TCP Postgres connections use pure-Rust `rustls` (`webpki-roots` plus native system roots). `sslmode=verify-ca` and `sslmode=verify-full` map cleanly to `require` with certificate verification enabled.

## Secret, Symlink, and Boundary Exclusions

Both `observe_file` / `read_source` ([src/sources.rs](../../src/sources.rs)), `resolve_evidence_ref` ([src/mcp.rs](../../src/mcp.rs)), and `index_workspace` ([src/mapper.rs](../../src/mapper.rs)) enforce workspace containment:

- Paths escaping canonical `workspace_root` (`..` or external absolute paths) fail with `outside_repo`.
- Symlinks (including ancestor symlinks and dangling symlinks) targeting outside `workspace_root` fail with `symlink_escape`. Component indexing skips all symlinks.
- `.git` and `.contextloom` are rejected (`denied_path`).
- `.env*`, `*.pem`, and `*.key` filenames are unconditionally rejected (`secret_file`) even if `files.allow_gitignored = true` or `files.allow_paths` is set.
- Gitignored files are rejected (`gitignored`) unless `files.allow_gitignored = true` or matched by `files.allow_paths`, and `files.deny_paths` always wins over `allow_paths`.
- Files exceeding `limits.max_file_bytes` (`5 MiB` default) are rejected (`file_too_large`).

## Unix Socket Behavior (`.contextloom/sock` and `/tmp/contextloom-*.sock`)

Embedded DuckDB allows only one read-write process at a time, so ContextLoom serializes writes through `contextloom broker` ([src/broker.rs](../../src/broker.rs)):

- **Normal socket path:** `.contextloom/sock` inside the repository root.
- **Long-path fallback (`> 98` bytes):** Because macOS and BSD limit Unix domain socket `sun_path` lengths (`MAX_UNIX_SOCK_PATH_BYTES = 98`), `BrokerPaths::resolve` falls back to `/tmp/contextloom-HASH16.sock` (first `16` hex characters of `SHA-256(canonical_workspace_root)`) whenever `.contextloom/sock` exceeds `98` bytes, and atomically writes that socket path into `.contextloom/sock.addr`.
- **Auto-spawn and respawn:** Clients coordinate broker startup via exclusive `flock` on `.contextloom/broker.lock`, spawn a detached `setsid` broker process (`broker.pid`), and poll up to `1500 ms` (`5 ms -> 25 ms` backoff). On `UnexpectedEof`, `BrokenPipe`, `ConnectionReset`, or `ConnectionAborted`, `BrokerClient::call` drops the socket, respawns the broker, and retries once.
- **Clean shutdown:** On `limits.broker_idle_timeout_s` (`30 s`), `SIGTERM`, `SIGINT`, or `op = "shutdown"`, the broker acquires `broker.lock`, unlinks the socket, drains queued requests, runs `prune_at`, and executes DuckDB `CHECKPOINT;`.

## Diagnostics (`contextloom doctor` and `contextloom why`)

Run `contextloom doctor` to inspect configuration, store statistics, index state, and source connectivity:

```sh
contextloom doctor
contextloom doctor --json
```

Observed diagnostic fields:

- `DuckDB` engine version (`v2.0.1`), `Workspace`, and `Config` validation result.
- `Lineage` counts (`active claims`, `total claims`, `sources`, `active sessions`, `events`).
- `Index` counts (`components` across `indexed_files`) and `Embedder` (`builtin-hash-v1` or `http`, `dim`).
- `Sources` health checks (`file` existence/safety check and Postgres `BEGIN READ ONLY` + `PREPARE` check).

Inspect a specific claim's basis and history with `contextloom why`:

```sh
contextloom why CLAIM_ID
contextloom why CLAIM_ID --json
```

`contextloom why` prints `State` (`Fresh`, `Stale`, `Suspect`, `Unknown`), `Changed` node IDs, each `Basis` entry (`declared` vs `inferred`, `expected` vs `current` fingerprint), and the latest `50` audit `events`.

## Troubleshooting Common Errors

| Code / Symptom | Cause | Resolution |
| :--- | :--- | :--- |
| `no_session` | Session ID missing, expired (`session_ttl_s`), or `SessionStart` did not run. | Start a new agent session or verify `contextloom.toml` is discoverable from `cwd`. |
| `not_read:NODE` | `claim` `because` cited a source or claim not in `session_reads`. | Read the file, call `read_source`, or call `recall` first in the active session. |
| `retracted:c:ID` / `expired:c:ID` | Declared parent claim was retracted (`"dead"`) or expired. | Re-read underlying sources and save a new claim without citing the dead/expired parent. |
| `evidence_conflict:NODE` | Two cited parents or reads hold conflicting fingerprints for one node. | Re-read the underlying source in the active session and save a fresh claim. |
| `no_evidence` | `claim` omitted `because` and `session_reads` has no valid evidence. | Read at least one tracked file/source or pass explicit `because` references. |
| `claim_too_long` / `basis_too_large` | Exceeded `limits.claim_text_max_chars` or `limits.max_basis`. | Shorten claim text or narrow dependencies. |
| `workspace_full` / `session_full` | Hit `limits.max_claims` (`10000`) or `limits.max_session_claims` (`200`). | Run `contextloom watch --once` to prune expired claims, retract obsolete claims, or start a new session. |
| `missing_env` | Env var named by `dsn_env` (or `api_key_env`) is unset or empty. | Export the environment variable before launching the agent or `contextloom`. |
| `too_many_rows` | Postgres query returned more than `limits.max_rows` (`200`). | Tighten the `WHERE` filter or add a SQL `LIMIT` within `limits.max_rows`. |
| `timeout` / `unreachable` | Postgres or source exceeded `source_timeout_ms` / `gate_timeout_ms` or failed to connect. | Check database connectivity, `sslmode`, or raise `source_timeout_ms` / `gate_timeout_ms`. |
| `concurrent_retry_exhausted` | Source changed repeatedly across 3 ticket retries during `gate_eval`. | Retry once external writes settle. |
| `frame_too_large` | Broker request or response exceeded `4 MiB` (`MAX_BROKER_FRAME_BYTES`). | Reduce `max_rows` or `max_file_bytes` if huge payloads are returned. |
| `unknown_op` / stale broker | An older `contextloom` binary is still holding `.contextloom/sock`. | Wait `30` seconds for idle exit or send `SIGTERM` to `.contextloom/broker.pid`, then re-run. |

## Known Operational Limits

- **Single-machine local scope:** State lives in `.contextloom/contextloom.duckdb` on one host; there is no multi-host replication.
- **Configured guard coverage only:** Hooks intercept only tools matching `[gate.guard]` / `[gate.guard_command]`; unguarded tools exit in the pre-socket fast path.
- **Post-gate TOCTOU window:** External mutations occurring *after* `gate_eval` approves a tool call and *before* the tool finishes cannot be blocked retroactively. Read-ticket ordering (`ObserveStatus::Retry`) prevents stale reads from overwriting newer state in DuckDB, rather than taking cross-process locks on external files or Postgres rows.
- **Transient `A -> B -> A` changes:** `nodes_now` stores the latest observed fingerprint, and claim evaluation checks `current_fp != expected_fp`. If a source changes `A -> B -> A` between checks, `B` is never observed; if `B` is observed and the source later reverts to `A`, the claim evaluates as `fresh` again unless a parent claim was explicitly retracted via `retract`.
- **Tracked evidence boundary:** Staleness is detected only for `[source.*]` queries, tracked repo files, and saved claims — never for untracked side effects or secret/excluded paths.

For detailed protocol error codes and boundary tests, see [Spec: Source Lineage, Broker Wire Protocol, Component Map, MCP, and Hooks](../specs/spec-lineage-and-component-map.md) and [Verified Environment, Tooling, and Hook Captures](../VERIFIED.md).
