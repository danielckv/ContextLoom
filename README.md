<p align="center">
  <img src="assets/logo.svg" alt="ContextLoom logo" width="116" height="116" />
</p>

# ContextLoom

Shared memory for AI coding agents that marks conclusions stale when underlying database rows or files change, paired with a hybrid vectorized codebase component map in a single binary.

`Rust 2024` · `Embedded DuckDB 2.0.1` · `Single Binary / Zero Runtime Deps` · `MIT`

[How It Works](#how-it-works) · [60-Second Quickstart](#60-second-quickstart) · [Why ContextLoom](#why-contextloom--when-not-to-use-it) · [Agent Integrations](#agent-integrations) · [Configuration, CLI & MCP](#configuration-cli--mcp-reference) · [Documentation & Wiki](#documentation--wiki)

---

## How It Works

When multiple agent sessions inspect files or query databases concurrently, conclusions saved in one context drift out of date as soon as another process edits a file or updates a database row. ContextLoom binds each saved conclusion (`claim`) to SHA-256 fingerprints of its underlying sources (`s:*`) and parent claims (`c:*`), persists the lineage graph in embedded DuckDB (`.contextloom/contextloom.duckdb`), serializes writes through an auto-spawned Unix-socket broker (`.contextloom/sock`), and checks live evidence before guarded tools run.

1. **Session A reads and saves a claim:** `claude-1` reads `order_42.json` (or queries `[source.order]` via `read_source`) and records `c:demo-claim-0001` with `claim`, binding it to the source's SHA-256 fingerprint (`fp A`).
2. **Session B recalls the claim:** `omp-2` calls `recall` and receives the conclusion, its author, and its live freshness state (`fresh`).
3. **Underlying data changes externally:** Another process, editor, or SQL `UPDATE` modifies `order_42.json` (`status: paid -> refunded`) or updates the database row (`fp A` becomes `fp B`) without notifying either agent.
4. **Gate blocks, agent re-reads, and recovers:** Before a guarded tool (`[gate.guard]`) or shell command (`[gate.guard_command]`) runs, the hook invokes `gate_eval`, which checks live sources in parallel outside the DuckDB lock, detects the unseen change, and blocks the call (`deny`). Once `omp-2` re-reads `order_42.json` and calls `claim` with `replaces`, the gate clears (`allow`, `fresh`).

```mermaid
flowchart LR
    S1["1. Session A reads source\nsaves claim c:demo (fp A)"] --> Store[("Embedded DuckDB\n.contextloom/contextloom.duckdb\nvia .contextloom/sock broker")]
    S2["2. Session B recalls claim\nstate: fresh"] --> Store
    Ext["3. External edit or SQL UPDATE\nchanges source (fp A to fp B)"] --> Store
    S2 --> Gate{"4. Guarded PreToolUse\nruns parallel gate_eval"}
    Store --> Gate
    Gate -->|"Unseen change (fp B != fp A)"| Block["Deny guarded tool call\nreturn stale claim IDs"]
    Block --> Reread["Session B re-reads source\nand calls claim (replaces)"]
    Reread --> Store
    Gate -->|"Re-read seen or fresh"| Allow["Allow tool execution"]
```

ContextLoom separates `recall` from `gate` so agents see ground truth without getting trapped: `recall` reports `fresh`, `stale`, `suspect`, or `unknown` globally, whereas `gate_eval` blocks only when a `stale` or `suspect` claim has changes **unseen** by the active session.

---

## 60-Second Quickstart

### Zero-Build Prebuilt Install

Install the prebuilt single native binary (`darwin/arm64`, `darwin/x86_64`, `linux/x86_64`, `linux/arm64` — zero Rust, Clang, or CMake required; `SHA-256` checksum verified):

```sh
curl -fsSL https://github.com/danielckv/ContextLoom/releases/latest/download/install.sh | sh
```

Or install from a local checkout, pin a release, or pull bundled agent plugins at the same time:

```sh
./install.sh --with-plugins ~/.config/contextloom-plugins
```

If you use [`cargo-binstall`](https://github.com/cargo-bins/cargo-binstall):

```sh
cargo binstall contextloom
```

Run the self-contained cross-session staleness demo in an isolated temporary directory (creates zero files in your repository):

```sh
contextloom demo
```

Observed output from `contextloom demo`:

```text
1. claude-1 read order_42.json ("ab8a2512e822db387638873a7d697d6496990b4ab4a3abf3cbca81d41759b3e4") and saved claim c:demo-claim-0001
2. omp-2 recalled claim -> gate decision="allow" state="fresh"
3. External change modified order_42.json (status: paid -> refunded)
4. omp-2 gate blocked -> decision="deny" state="stale" reason="Blocked by stale claims: c:demo-claim-0001 (by planner; changed: order_42.json). Re-read changed evidence and update conclusions before proceeding."
5. omp-2 re-read order_42.json & replaced claim -> gate decision="allow" state="fresh"
```

Add a `contextloom.toml` at your repository root, index symbols into DuckDB, and search the component map:

```sh
contextloom index
contextloom map "<query>"
```

For example, `contextloom map "gate_eval"` ranks matching symbols using `0.65 * cosine + 0.35 * lexical` with claim freshness badges (`{claim_count, fresh, stale, suspect}`) attached to each hit without exposing raw `claim_text`.

### Build from Source (Contributors)

Requires `rustc 1.100.1` (Rust 2024), `clang`, and `cmake` to compile bundled DuckDB `v2.0.1` (`otool -L` links zero non-system `.dylib` dependencies):

```sh
cargo build --release
./target/release/contextloom demo
```

---

## Why ContextLoom & When Not to Use It

| Capability | Direct Re-Read | Session / Vector Memory | ContextLoom |
| :--- | :--- | :--- | :--- |
| **Freshness verification** | Manual re-read every turn | None; returns static snapshots | SHA-256 verification across files, Postgres queries, and parent claims |
| **Cross-session staleness** | None across separate sessions | None; stale notes look identical to current facts | Blocks guarded tool calls on unseen `stale` evidence |
| **Evidence provenance** | Unrecorded | Flat text or arbitrary tags | Flattened `claim_basis` tree (`s:*` sources, `c:*` claims, declared vs inferred) |
| **Codebase component search** | Separate grep pass | Vector chunks without claim freshness | Hybrid `FLOAT[256]` + lexical ranking with claim badges |
| **Runtime footprint** | None | Often requires external DB or daemon | Single compiled binary with embedded DuckDB (`v2.0.1`) |
| **Best fit** | Single-agent, single-turn actions | Unchanging preferences and reference notes | Multi-session or multi-agent work over mutable files and rows |

### Explicit Non-Goals

- **Single-agent, single-action reads:** Do not use ContextLoom when one agent can re-read a file or execute one read query directly inside the same isolated turn before acting.
- **Distributed cluster or general-purpose vector DB:** ContextLoom scopes state to a single local repository under `.contextloom/` and serializes writes through `.contextloom/sock` (falling back to `/tmp/contextloom-<hash16>.sock` via `.contextloom/sock.addr` when the socket path exceeds `98` bytes). It provides no multi-host replication or TCP server.
- **Execution sandbox:** Hook pre-socket fast-paths evaluate only tools and commands matching `[gate.guard]` and `[gate.guard_command]`. Unguarded tools exit immediately with `{}` and run without interception.

### Tracking Scope, TOCTOU, and `A -> B -> A` Limits

- **Scope of tracking:** ContextLoom tracks only configured Postgres queries (`[source.*]`), safe repository files recorded via `observe` or `observe_file`, and explicit/inferred claims. Secret files (`.env*`, `*.pem`, `*.key`), symlink escapes outside the workspace root, files larger than `limits.max_file_bytes` (`5 MiB` default), `files.deny_paths`, and gitignored files (unless `files.allow_gitignored` or `files.allow_paths` allows them) are never hashed.
- **Post-gate TOCTOU window:** A file or database row can still change between the moment `gate_eval` clears a guarded call and the moment the downstream tool finishes executing. Monotonic read tickets (`issue_ticket` + `ObserveStatus::Retry`) stop concurrent older reads from overwriting newer fingerprints in DuckDB; they do not acquire OS-level file or row locks.
- **`A -> B -> A` restoration and missed transients:** `nodes_now` stores the latest observed fingerprint, and claim evaluation checks `current_fp != expected_fp`. If an external source changes `A -> B -> A` between checks, ContextLoom never observes `B`. If ContextLoom observes `B` and the source later reverts to `A`, the claim evaluates as `fresh` again unless a parent claim was explicitly retracted via `retract`.

---

## Agent Integrations

Ensure `contextloom` is on `PATH` and `contextloom.toml` exists at the repository root. Every hook client invokes `contextloom hook <client>` and short-circuits with `{}` before dialing `.contextloom/sock` when `contextloom.toml` is missing or a tool does not match `[gate.guard]` / `[gate.guard_command]`.

### Claude Code (`plugins/claude`)

Validate and launch Claude Code with the bundled plugin directory:

```sh
claude plugin validate --strict ./plugins/claude
claude --plugin-dir ./plugins/claude
```

- `.mcp.json` runs `contextloom mcp` as MCP server `cl`.
- `hooks/hooks.json` registers `SessionStart`, `PreToolUse` (`Bash|Write|Edit|mcp__.*`), and `PostToolUse` (`Read|Write|Edit`) calling `contextloom hook claude`.
- `skills/contextloom/SKILL.md` documents `read_source`, `claim` with `because`, `recall`, `map_components`, and stale-claim recovery (`why`/`check` -> re-read -> `claim` with `replaces`).

### Antigravity CLI (`plugins/agy`)

Validate the Antigravity CLI plugin package (and copy `hooks.json`, `mcp_config.json`, and `skills/contextloom/SKILL.md` into `.agents/` for workspace-local setups):

```sh
agy plugin validate --strict ./plugins/agy
```

- `mcp_config.json` launches `contextloom mcp` over stdio.
- `hooks.json` configures `SessionStart`, `PreToolUse` (`run_command|write_file|edit_file|call_mcp_tool|mcp_.*`), and `PostToolUse` (`read_file|write_file|edit_file`) calling `contextloom hook agy`.
- `PreToolUse` unwraps `call_mcp_tool` into `mcp_<ServerName>_<ToolName>`, and `PostToolUse` ignores errored tool responses before recording file reads.

### oh-my-pi (`plugins/omp`)

Load the TypeScript extension directly or via `plugins/omp/package.json`:

```sh
omp -e ./plugins/omp/src/index.ts
```

- `plugins/omp/src/index.ts` handles `before_agent_start` (skipping `reason === "revive"`), `tool_call`, and `tool_result`, piping `{event, sessionId, cwd}` over `stdin` to `contextloom hook omp <event>` so both inner `mcp__*` calls and `bash` commands are checked.
- `tool_result` captures `read`, `write`, and both single-file (`details.path`) and multi-file (`details.perFileResults[]`) `edit` paths.
- `plugins/omp/.mcp.json` exposes all 8 MCP tools via `contextloom mcp`.

---

## Configuration, CLI & MCP Reference

### Configuration (`contextloom.toml`)

ContextLoom discovers `contextloom.toml` by walking upward from the working directory until `.git`. It rejects unknown fields (`deny_unknown_fields`), requires `workspace` to match `^[a-z0-9-]{1,40}$`, and requires `dsn_env` / `api_key_env` to hold environment variable names rather than inline secrets:

```toml
workspace = "my-service"

[gate]
on_unknown = "ask"

[gate.guard]
any = ["mcp__payments__.*"]

[gate.guard_command]
any = ["^git push\\b"]

[source.order]
kind = "postgres"
dsn_env = "SERVICE_READONLY_DSN"
query = "SELECT status, total_cents FROM orders WHERE id = %(id)s"
params = { id = "int" }

[files]
allow_gitignored = false
deny_paths = ["secrets/**"]

[index]
enabled = true
dim = 256

[index.embedder]
kind = "builtin-hash-v1"
```

- **Read-only Postgres queries:** `validate_readonly_sql_template` permits single `SELECT`, `WITH`, `VALUES`, or `TABLE` statements with typed `%(name)s` placeholders (`int`, `float`, `bool`, `str`, `uuid`), and executes them inside `BEGIN READ ONLY` with `SET LOCAL statement_timeout` over pure-Rust TLS (`rustls`).
- **Component indexing:** Extracts symbols across Rust, Go, Python, TypeScript/JavaScript, SQL, TOML, and Markdown into `FLOAT[dim]` (`256` default, configurable `1..=4096`) using the zero-download `builtin-hash-v1` embedder or an optional OpenAI-compatible HTTP endpoint (`[index.embedder]` `kind = "http"` with `fallback_to_builtin = true`).

### CLI Subcommands (9)

```text
Usage: contextloom <mcp|hook|map|index|why|watch|demo|doctor|broker|--version|--help> [args...]
```

| Subcommand | Arguments & Flags | Purpose |
| :--- | :--- | :--- |
| `mcp` | `[--workspace-root DIR] [--db-path FILE] [--workspace NAME]` | Start the `rmcp 3.17.0` stdio MCP server exposing 8 tools. |
| `hook` | `<claude\|agy\|omp> [args...]` | Process hook JSON on `stdin` with pre-socket guard filtering and control-char stripping. |
| `map` | `<query> [--kind K] [--path P] [--limit N] [--no-refresh] [--json]` | Search indexed codebase symbols using `0.65 * cosine + 0.35 * lexical` and claim badges. |
| `index` | `[--force] [--path P]... [--json]` | Build or incrementally refresh the SHA-256 component index in DuckDB. |
| `why` | `<claim_id> [--workspace-root DIR] [--json]` | Inspect a claim's state, basis expected vs current fingerprints, and recent events. |
| `watch` | `[--interval SECS] [--once] [--max-ticks N] [--workspace-root DIR] [--json]` | Prune expired claims and re-check live sources periodically. |
| `demo` | `[--postgres] [--dsn DSN] [--json]` | Run a self-contained cross-session recall, staleness block, and recovery demo. |
| `doctor` | `[--workspace-root DIR] [--json]` | Report DuckDB version, `contextloom.toml` status, workspace counts, index metadata, and source health. |
| `broker` | `[--workspace-root DIR] [--db-path FILE] [--workspace NAME] [--idle-timeout SECS]` | Run the single-writer `.contextloom/sock` daemon (normally auto-spawned on demand; default idle timeout `30 s`). |

### MCP Tools (8)

| Tool | Key Arguments | Purpose |
| :--- | :--- | :--- |
| `read_source` | `session`, `name`, `params?` | Execute a configured Postgres or file source read and record its SHA-256 fingerprint in the session. |
| `claim` | `session`, `text`, `because?`, `replaces?`, `author?`, `tool?` | Save a conclusion (up to `2000` chars by default) bound to explicit or inferred evidence (`s:*`, `c:*`, or repo paths). |
| `recall` | `session`, `about?`, `words?`, `limit?` | Retrieve matching claims with live `fresh`/`stale`/`suspect`/`unknown` states, changed sources, and untrusted-data warning. |
| `why` | `claim` (or `claim_id`), `session?` | Return the full basis tree, expected vs current fingerprints, and audit events for a claim. |
| `check` | `session` | Run `gate_eval` across live sources for the session's recalled/saved claims and return `allow`, `ask`, or `deny`. |
| `retract` | `session`, `claim` (or `claim_id`), `reason` | Mark an existing claim `dead` so dependent claims and sessions detect the retraction. |
| `index_workspace` | `session?`, `paths?`, `force?` | Build or incrementally refresh the workspace component index in DuckDB. |
| `map_components` | `query`, `session?`, `kind?`, `path_prefix?`, `limit?`, `refresh?` | Rank codebase components by hybrid score and return `{claim_count, fresh, stale, suspect}` badges without `claim_text`. |

---

## Documentation & Wiki

### Wiki Guides

- [Wiki Home](docs/wiki/Home.md) — Core lineage model, claim states, and guide index
- [Getting Started](docs/wiki/Getting-Started.md) — Building from source, `contextloom.toml` setup, `demo`, `index`, `map`, and `doctor`
- [Configuration and Sources](docs/wiki/Configuration-and-Sources.md) — Full `contextloom.toml` schema, Postgres query templates, `[files]`, `[limits]`, and `[index.embedder]`
- [Vectorized Component Map](docs/wiki/Vectorized-Component-Map.md) — Multi-language extraction, `FLOAT[256]` `builtin-hash-v1` vs HTTP embeddings, and lineage badges
- [Agent Integrations](docs/wiki/Agent-Integrations.md) — Claude Code, Antigravity CLI, and oh-my-pi hooks, MCP workflows, and clearing stale blocks
- [Security and Troubleshooting](docs/wiki/Security-and-Troubleshooting.md) — Untrusted claim sanitization, read-only Postgres setup, socket fallback, and diagnostics

### Architecture & Engineering Specs

- [ADR-0001: Adopt Single Rust Binary with Embedded DuckDB and Unix-Socket Broker](docs/adrs/0001-rust-single-binary-embedded-duckdb.md)
- [ADR-0002: Prebuilt Binary Distribution and Release Pipeline](docs/adrs/0002-prebuilt-binary-distribution-and-installer.md)
- [SDD: Embedded DuckDB Storage, Unix-Socket Broker, Gate, Mapper, MCP, and Hooks](docs/sdd/sdd-storage-and-broker.md)
- [Spec: Source Lineage, Broker Wire Protocol, Component Map, MCP, and Hooks](docs/specs/spec-lineage-and-component-map.md)
- [Verified Environment, APIs, and Tooling](docs/VERIFIED.md) (`52/52` release tests across `7` suites, `37` hook fixtures, `0` non-system `.dylib` dependencies)

## License

MIT — see [LICENSE](LICENSE).
