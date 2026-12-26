# Configuration and Sources

ContextLoom configures each repository via `contextloom.toml`. Configuration discovery (`Config::discover` in [src/config.rs](../../src/config.rs)) walks upward from the active working directory until it encounters `contextloom.toml` or stops at `.git`.

All sections enforce `deny_unknown_fields`: unknown TOML keys fail validation immediately rather than being silently ignored.

## Top-Level `workspace`

| Key | Type | Required | Rule |
| :--- | :--- | :--- | :--- |
| `workspace` | string | Yes | Must match `^[a-z0-9-]{1,40}$` (lowercase ASCII letters, digits, and hyphens; `1..=40` characters). |

Every DuckDB table partitions data by `workspace`. Do not reuse the same `workspace` name across unrelated configurations sharing one database file.

## `[gate]`, `[gate.guard]`, and `[gate.guard_command]`

The gate evaluates whether a guarded tool or shell command can proceed when the active session has recalled or created claims.

| Key | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `gate.on_unknown` | `"ask" \| "deny" \| "allow"` | `"ask"` | Decision returned when the session is missing/expired or a live source check fails (`timeout`, `unreachable`, `missing_env`, `too_many_rows`, `concurrent_retry_exhausted`, `missing_source_metadata`). |
| `gate.guard.any` | `string[]` | `[]` | Tool-name regexes applied across all hook clients (`claude`, `agy`, `omp`). |
| `gate.guard.claude` | `string[]` | `[]` | Additional tool-name regexes applied only to Claude Code. |
| `gate.guard.agy` | `string[]` | `[]` | Additional tool-name regexes applied only to Antigravity CLI. |
| `gate.guard.omp` | `string[]` | `[]` | Additional tool-name regexes applied only to oh-my-pi. |
| `gate.guard_command.any` | `string[]` | `[]` | Shell command regexes applied across all clients. |
| `gate.guard_command.claude` | `string[]` | `[]` | Shell command regexes applied only to Claude `Bash`. |
| `gate.guard_command.agy` | `string[]` | `[]` | Shell command regexes applied only to Antigravity `run_command`. |
| `gate.guard_command.omp` | `string[]` | `[]` | Shell command regexes applied only to oh-my-pi `bash`. |

Regex matching semantics:

- `[gate.guard]` entries are wrapped as `^(?:PATTERN)$` and matched against the full normalized tool name (for example `Write`, `Edit`, `mcp__payments__refund`, or `mcp_payments_refund`).
- `[gate.guard_command]` entries are compiled unanchored and matched against the command string (`Bash` `command`, `run_command` `CommandLine`, or `bash` `input.command`).
- Any tool call that neither matches a guard pattern nor passes a tracked file read/write hook exits in the pre-socket fast path without dialing `.contextloom/sock`.
- In `omp`, `gate.on_unknown = "ask"` maps to `decision = "deny"` because oh-my-pi extension `tool_call` hooks only support allow or block.

## `[source.NAME]`

Configured sources register named read-only Postgres queries or tracked repository files for the `read_source` MCP tool, parallel `gate_eval` re-checks, and `contextloom doctor`.

Source names (`NAME`) must match `^[a-zA-Z0-9_-]{1,64}$`.

### Postgres Sources (`kind = "postgres"`)

| Key | Type | Required | Description |
| :--- | :--- | :--- | :--- |
| `kind` | `"postgres"` | Yes | Selects the pure-Rust Postgres + `rustls` source runner. |
| `dsn_env` | string | Yes | Name of the environment variable holding the Postgres DSN (`^[A-Za-z_][A-Za-z0-9_]{0,127}$`). Inline URLs or passwords are rejected. |
| `query` | string | Yes | Single read-only SQL template using named `%(name)s` placeholders (`%%` for literal `%`). |
| `params` | table | No | Map of placeholder names to parameter types (`"int"`, `"float"`, `"bool"`, `"str"`, `"uuid"`). Must match placeholders in `query` exactly. |

Query compilation and safety constraints ([src/config.rs](../../src/config.rs), [src/sources.rs](../../src/sources.rs)):

1. Positional `%s` and invalid `%` escapes are rejected at config load time; `%(name)s` placeholders compile deterministically to `$1`, `$2`, ... bound parameters.
2. Static SQL validation rejects empty queries, multiple statements (`;` followed by more tokens), any leading verb other than `SELECT`, `WITH`, `VALUES`, or `TABLE`, and write/DDL keywords (`INSERT`, `UPDATE`, `DELETE`, `MERGE`, `CREATE`, `ALTER`, `DROP`, `TRUNCATE`, `GRANT`, `REVOKE`, `COPY`, `CALL`, `DO`, `VACUUM`, `LOCK`, `REINDEX`, `CLUSTER`, `COMMENT`, `BEGIN`, `COMMIT`, `ROLLBACK`, `SAVEPOINT`, `PREPARE`, `EXECUTE`, `DEALLOCATE`) outside literals.
3. Execution wraps every query inside `BEGIN READ ONLY` with `SET LOCAL statement_timeout` set to `limits.source_timeout_ms`.
4. Parameter type aliases: `"string"` and `"text"` are accepted as aliases for `"str"`. `"uuid"` accepts canonical 36-char hyphenated or 32-char hex UUIDs.
5. Results exceeding `limits.max_rows` fail with `too_many_rows` (never silently truncated).

Example Postgres source:

```toml
[source.order_status]
kind = "postgres"
dsn_env = "ORDERS_RO_DSN"
query = "SELECT id, status, total_cents FROM orders WHERE id = %(order_id)s AND tenant = %(tenant)s"
params = { order_id = "int", tenant = "str" }
```

### File Sources (`kind = "file"`)

| Key | Type | Required | Description |
| :--- | :--- | :--- | :--- |
| `kind` | `"file"` | Yes | Selects the workspace file source runner. |
| `path` | string | Yes | Non-empty repository-relative file path. `read_source` rejects any `params` passed to a file source. |

Example file source:

```toml
[source.schema_sql]
kind = "file"
path = "migrations/001_init.sql"
```

## `[files]` Safety and Gitignore Overrides

| Key | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `files.allow_gitignored` | bool | `false` | When `false`, gitignored files are skipped/rejected unless matched by `allow_paths`. |
| `files.allow_paths` | `string[]` | `[]` | Glob patterns overriding `.gitignore` exclusions for file tracking. |
| `files.deny_paths` | `string[]` | `[]` | Glob patterns rejected for both file tracking and component indexing. |

Built-in protections are always enforced regardless of `[files]` settings:

- Paths outside canonical `workspace_root`, relative `..` traversals, and symlinks (live or dangling) targeting outside the repository are rejected (`outside_repo`, `symlink_escape`).
- `.git` and `.contextloom` directories are always rejected (`denied_path`).
- `.env*`, `*.pem`, and `*.key` filenames are always rejected (`secret_file`).
- Non-regular files (`not_regular_file`) and files larger than `limits.max_file_bytes` (`file_too_large`) are rejected.

## `[limits]`

Every field under `[limits]` must be strictly greater than `0`.

| Key | Default | Unit | Purpose |
| :--- | :--- | :--- | :--- |
| `claim_text_max_chars` | `2000` | chars | Maximum Unicode scalar count for `claim_text`. |
| `max_basis` | `256` | nodes | Maximum flattened basis entries (`claim_basis`) per claim. |
| `max_claims` | `10000` | claims | Maximum total stored claims per workspace before returning `workspace_full`. |
| `max_session_claims` | `200` | claims | Maximum `c:*` entries in one session's `session_reads` before `session_full`. |
| `max_rows` | `200` | rows | Maximum Postgres query rows before failing with `too_many_rows`. |
| `max_file_bytes` | `5242880` (`5 MiB`) | bytes | Maximum file size for hashing and component indexing. |
| `claim_ttl_s` | `2592000` (`30 d`) | seconds | Lifetime of a newly created claim before `prune` deletes it. |
| `session_ttl_s` | `86400` (`24 h`) | seconds | Sliding session lifetime refreshed on reads, claims, recalls, and retractions. |
| `prune_batch` | `100` | claims | Maximum expired claims pruned per `watch_tick` or broker shutdown pass. |
| `source_timeout_ms` | `2000` | ms | Per-source connect + query timeout (`SET LOCAL statement_timeout`). |
| `gate_timeout_ms` | `3000` | ms | Total wall-clock budget for parallel `gate_eval` re-checks. |
| `parallel_checks` | `8` | threads | Maximum concurrent worker threads during `gate_eval` / `watch_tick`. |
| `broker_idle_timeout_s` | `30` | seconds | Idle timeout before the auto-spawned broker prunes, checkpoints DuckDB, and exits. |

## `[index]` and `[index.embedder]`

| Key | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `index.enabled` | bool | `true` | Enables codebase component indexing (`index_workspace`, `index_file`, `map_components`). |
| `index.dim` | usize | `256` | Vector dimension stored in `components.embedding FLOAT[dim]` (`1..=4096`). Changing `dim` recreates the `components` table and triggers full re-indexing. |
| `index.exclude` | `string[]` | `[]` | Additional glob patterns or directory prefixes excluded from component indexing (merged with `files.deny_paths`). |
| `index.embedder.kind` | string | `"builtin-hash-v1"` | `"builtin-hash-v1"` (offline deterministic) or `"http"` (OpenAI-compatible `/v1/embeddings`). |
| `index.embedder.endpoint` | string? | `None` | Required when `kind = "http"`. Must start with `http://` or `https://`, include a host, and omit embedded `@` credentials. If no path is present (for example `http://127.0.0.1:11434`), `/v1/embeddings` is appended automatically. |
| `index.embedder.model` | string? | `None` | Model identifier sent in the JSON `model` field when `kind = "http"`. |
| `index.embedder.api_key_env` | string? | `None` | Optional env var name (`^[A-Za-z_][A-Za-z0-9_]{0,127}$`) sent as `Authorization: Bearer ...`. |
| `index.embedder.timeout_ms` | u64 | `2000` | HTTP embedder request timeout (`> 0`). |
| `index.embedder.fallback_to_builtin` | bool | `true` | Falls back to `builtin-hash-v1` if the HTTP endpoint is unavailable, times out, or returns invalid/wrong-dimension vectors. |

Loopback HTTP endpoints (`127.0.0.1`, `localhost`, `::1`) bypass system proxy settings automatically ([src/mapper.rs](../../src/mapper.rs)).

## Complete Example `contextloom.toml`

```toml
workspace = "billing-service"

[gate]
on_unknown = "ask"

[gate.guard]
any = ["Write", "Edit", "write_file", "edit_file", "write", "edit", "mcp__payments__.*"]

[gate.guard_command]
any = ["^git push\\b", "^terraform apply\\b"]

[source.invoice_by_id]
kind = "postgres"
dsn_env = "BILLING_RO_DSN"
query = "SELECT id, status, amount_cents FROM invoices WHERE id = %(invoice_id)s"
params = { invoice_id = "uuid" }

[source.pricing_rules]
kind = "file"
path = "config/pricing.toml"

[files]
allow_gitignored = false
allow_paths = ["generated/schema.sql"]
deny_paths = ["fixtures/large/**"]

[limits]
max_rows = 200
max_file_bytes = 5242880
source_timeout_ms = 2000
gate_timeout_ms = 3000
parallel_checks = 8
broker_idle_timeout_s = 30

[index]
enabled = true
dim = 256
exclude = ["dist/**", "vendor/**"]

[index.embedder]
kind = "http"
endpoint = "http://127.0.0.1:11434"
model = "nomic-embed-text"
timeout_ms = 2000
fallback_to_builtin = true
```

For wire schemas and validation invariants, see [Spec: Source Lineage, Broker Wire Protocol, Component Map, MCP, and Hooks](../specs/spec-lineage-and-component-map.md).
