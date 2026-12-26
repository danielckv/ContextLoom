# ContextLoom Wiki

ContextLoom is a single-binary shared memory and source-lineage engine for AI coding agents, paired with a vectorized codebase component map in embedded DuckDB (`v2.0.1`). When multiple agents work in the same repository or against the same database, ContextLoom tracks saved conclusions against cryptographic SHA-256 fingerprints of their underlying evidence and blocks guarded tool calls when that evidence changes.

## Why ContextLoom Exists

Agents read files and query databases in isolated turns, then pass conclusions to later turns or peer agents. If a file is edited or a database row changes afterward, those earlier conclusions silently go stale. ContextLoom binds every saved conclusion to a verifiable snapshot of its inputs and evaluates freshness before an agent executes a guarded action.

## Core Concepts

### Source Nodes (`s:`)

Every external fact observed through ContextLoom maps to a deterministic source node ID prefixed with `s:` followed by the first 32 hex characters of the SHA-256 digest of its canonical JSON locator:

- **Repository files:** Canonical locator `{"kind":"file","path":"src/gate.rs"}` using a workspace-relative POSIX path. Its fingerprint is the 64-character SHA-256 hex digest of the file's bytes, or `"absent"` when a valid path inside the repository does not exist on disk.
- **Configured Postgres queries:** Canonical locator `{"kind":"postgres","params":{"id":42},"source":"order"}` with typed, sorted parameters. Query rows are decoded into JSON, sorted lexicographically, and SHA-256 hashed (`"absent"` when the query returns zero rows).

### Claim Nodes (`c:`)

A saved conclusion creates a claim node `"c:" + claim_id` using a 32-character random lowercase hex `claim_id`. Each claim stores:

- `claim_text`: The agent's conclusion (bounded by `limits.claim_text_max_chars`, default `2000`, and always treated as untrusted data).
- `author` and `tool`: Origin metadata (`"agent"` by default, or the session's integration tool).
- `deps` and `expires_at`: Direct references cited by the caller and the claim expiration timestamp (`limits.claim_ttl_s`, default `30` days).
- Current lifecycle status in `nodes_now`: `"live"` when created, `"dead"` when retracted or replaced via `replaces`.

### Flat Basis (`claim_basis`)

When a claim cites parent `c:*` claims, ContextLoom flattens the full transitive set of parent evidence nodes into `claim_basis` rows `(workspace, claim_id, node_id, fingerprint, declared)` without a foreign-key cascade. If an expired parent claim is later pruned, child claims retain their complete flattened evidence basis and still detect source changes.

### Freshness States (`fresh`, `stale`, `suspect`, `unknown`)

| State | Meaning | Gate Behavior (`PreToolUse` / `tool_call`) |
| :--- | :--- | :--- |
| `fresh` | Claim is `"live"` and every basis node matches `nodes_now`. | Allowed silently. |
| `stale` | Claim is `"dead"` or a declared (`declared = true`) dependency changed or has missing `s:*` state. | Blocked (`decision = "deny"`) while the change is unseen by the active session. |
| `suspect` | All declared dependencies match, but an inferred (`declared = false`) dependency changed. | Allowed with a notice (`decision = "allow"` + `suspect_claims`) where supported. |
| `unknown` | Active session is missing/expired, or a referenced source failed verification (timeout, unreachable, env missing). | Controlled by `gate.on_unknown` (`"ask"`, `"deny"`, or `"allow"`). |

### Declared vs Inferred Evidence

When calling the MCP `claim` tool:

- **Declared evidence (`because` is provided):** Only explicit `s:*` IDs, `c:*` parent claim IDs, or workspace file paths already present in the session's `session_reads` may be cited. Direct dependencies are recorded with `declared = true` (while parent basis rows keep their stored `declared` flag). Any change to a declared node turns the claim `stale`.
- **Inferred evidence (`because` is omitted or empty):** ContextLoom folds all `s:*` source reads and fitting live `c:*` claims currently in `session_reads` into `claim_basis` with `declared = false`. Changes to inferred dependencies mark the claim `suspect` rather than `stale`.

### Separate `recall` vs `gate` Evaluation

ContextLoom deliberately separates truth reporting from session blocking:

- **`recall`** always reports the ground-truth state (`fresh`, `stale`, or `suspect`) for each matching claim and records those `c:*` nodes into the calling session's `session_reads`.
- **`gate` (`check` / `PreToolUse`)** evaluates every claim in the active session's `session_reads` after refreshing underlying sources in parallel. It blocks only when a `stale` claim has changed evidence that the current session has not yet re-observed (`read_fp != current_fp`). Re-reading the changed source clears the gate block for that session while `recall` keeps reporting the old claim as `stale` until it is retracted or replaced.

```mermaid
flowchart LR
    Read["1. Agent A reads source s:node"] --> Claim["2. Agent A saves claim c:id"]
    Claim --> Recall["3. Agent B recalls c:id"]
    Change["4. File or DB row changes externally"] --> Gate["5. Agent B runs guarded tool -> BLOCKED (stale)"]
    Gate --> ReRead["6. Agent B re-reads s:node -> Gate clears"]
    ReRead --> Replace["7. Agent B saves replacement claim (replaces c:id)"]
```

## Wiki Navigation

- [Getting Started](Getting-Started.md) — Build the Rust binary, install on `PATH`, initialize `contextloom.toml`, and run `demo`, `index`, `map`, `doctor`, and `watch`.
- [Configuration and Sources](Configuration-and-Sources.md) — Complete `contextloom.toml` schema, read-only Postgres templates, file safety rules, limits, and embedder options.
- [Vectorized Component Map](Vectorized-Component-Map.md) — Structural extraction across 7 languages, `FLOAT[256]` `builtin-hash-v1` vs HTTP embeddings, hybrid ranking, and claim badges.
- [Agent Integrations](Agent-Integrations.md) — Claude Code, Antigravity CLI, and oh-my-pi plugin setup, fast-path hooks, 8 MCP tools, and clearing `stale` gate blocks.
- [Security and Troubleshooting](Security-and-Troubleshooting.md) — Claim-text sanitization, least-privilege Postgres roles, boundary checks, Unix socket fallback, diagnostics, and limits.

## Engineering Architecture & Specifications

Low-level storage schemas, wire protocols, and verification captures live in the repository engineering documents:

- [ADR-0001: Single Rust Binary with Embedded DuckDB and Unix-Socket Broker](../adrs/0001-rust-single-binary-embedded-duckdb.md)
- [ADR-0002: Prebuilt Binary Distribution and Release Pipeline](../adrs/0002-prebuilt-binary-distribution-and-installer.md)
- [SDD: Embedded DuckDB Storage, Unix-Socket Broker, Gate, Mapper, MCP, and Hooks](../sdd/sdd-storage-and-broker.md)
- [Spec: Source Lineage, Broker Wire Protocol, Component Map, MCP, and Hooks](../specs/spec-lineage-and-component-map.md)
- [Verified Environment, Tooling, and Hook Captures](../VERIFIED.md)
