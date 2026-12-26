# Getting Started

Dropstitch compiles into one native executable (`dropstitch`) with embedded DuckDB (`v2.0.1`) and zero external runtime daemons. No Redis server, Python environment, `libduckdb.dylib`, `libpq.dylib`, or `libonnxruntime.dylib` is required at runtime.

## Prerequisites

- **Rust toolchain (Edition 2024):** Verified with `rustc 1.100.1` and `cargo 1.100.1`.
- **C/C++ build toolchain:** Required only at compile time for the bundled DuckDB C++ amalgamation (verified with `clang 21.0.0` and `cmake 4.4.4`).

## Build From Source

Build the release binary from the repository root:

```sh
cargo build --release
```

If your Cargo crate cache is already populated locally, pass `--offline`:

```sh
cargo build --release --offline
```

Verify the compiled binary and subcommands:

```sh
./target/release/dropstitch --version
./target/release/dropstitch --help
```

Observed output:

```text
dropstitch 0.1.0
Usage: dropstitch <mcp|hook|map|index|why|watch|demo|doctor|broker|--version|--help> [args...]
```

## Install on `PATH`

Agent integrations (`plugins/claude`, `plugins/agy`, and `plugins/omp`) execute `dropstitch` directly by command name. Install the release binary into a directory on your `PATH`, such as `$HOME/.local/bin`:

```sh
mkdir -p "$HOME/.local/bin"
cp ./target/release/dropstitch "$HOME/.local/bin/dropstitch"
command -v dropstitch
```

Or use `cargo install --path .` if `$HOME/.cargo/bin` is on your `PATH`.

## Run the Self-Contained Demo

Before configuring any repository, run `dropstitch demo` to observe cross-session recall, external source mutation, `stale` gate blocking, and re-read recovery inside an isolated temporary directory (nothing is written to the current repository):

```sh
dropstitch demo
```

Observed output:

```text
1. claude-1 read order_42.json ("ab8a2512e822db387638873a7d697d6496990b4ab4a3abf3cbca81d41759b3e4") and saved claim c:demo-claim-0001
2. omp-2 recalled claim -> gate decision="allow" state="fresh"
3. External change modified order_42.json (status: paid -> refunded)
4. omp-2 gate blocked -> decision="deny" state="stale" reason="Blocked by stale claims: c:demo-claim-0001 (by planner; changed: order_42.json). Re-read changed evidence and update conclusions before proceeding."
5. omp-2 re-read order_42.json & replaced claim -> gate decision="allow" state="fresh"
```

Optional flags:

- `dropstitch demo --json` prints structured JSON for steps 1, 2, 4, and 5.
- `dropstitch demo --postgres --dsn postgres://...` (or `DROPSTITCH_DEMO_DSN` set in the environment) also runs a read-only `SELECT 1 AS ok` health check against a live Postgres server.

## Create `dropstitch.toml`

Dropstitch discovers `dropstitch.toml` by walking upward from the working directory until it reaches `.git`. Create `dropstitch.toml` at your repository root with at least a valid `workspace` identifier (`^[a-z0-9-]{1,40}$`):

```toml
workspace = "shop-api"

[gate]
on_unknown = "ask"

[gate.guard]
any = ["mcp__payments__.*"]

[gate.guard_command]
any = ["^git push\\b"]

[index]
enabled = true
dim = 256

[index.embedder]
kind = "builtin-hash-v1"
```

The first client command (`index`, `map`, `doctor`, `why`, `watch`, `hook`, or `mcp`) automatically spawns the local single-writer `dropstitch broker` daemon in the background (idle shutdown defaults to `30` seconds) and initializes `.dropstitch/dropstitch.duckdb`. Add `.dropstitch/` to `.gitignore` so local DuckDB state and broker runtime files stay untracked.

## Index, Map, Diagnose, and Watch

### Index the Workspace

Scan non-ignored, non-secret repository files and populate DuckDB's `components` (`FLOAT[256]`) and `component_files` tables:

```sh
dropstitch index
```

Use `--force` to bypass the `(mtime_ns, byte_size)` and `SHA-256` cache, `--path PATH` (repeatable or positional) to re-index specific files or directories, and `--json` for machine-readable `IndexSummary` output.

### Query the Component Map

Search extracted symbols and file modules by hybrid cosine + lexical score alongside live claim freshness badges:

```sh
dropstitch map "order refund"
dropstitch map "BrokerServer" --kind struct --path src/ --limit 5
dropstitch map "claim" --no-refresh --json
```

### Inspect Workspace Health (`doctor`)

Check DuckDB version, `dropstitch.toml` validity, active claim/source/session/event/component counts, active embedder metadata, and live file/Postgres source checks:

```sh
dropstitch doctor
dropstitch doctor --workspace-root /path/to/repo --json
```

`dropstitch doctor` exits `0` when the configuration is valid and all configured sources pass health checks, or `1` if `dropstitch.toml` fails validation or any configured source errors.

### Monitor Live Sources (`watch`)

Periodically prune expired claims and re-check all live tracked sources (`s:*` nodes referenced by `claim_basis`), printing `[watch] pruned ...`, `[watch] CHANGED ...`, and `[watch] UNKNOWN ...` transitions:

```sh
dropstitch watch --interval 5
dropstitch watch --once --json
dropstitch watch --interval 2 --max-ticks 10
```

### Inspect a Specific Claim (`why`)

Print a claim's state (`Fresh`, `Stale`, `Suspect`, or `Unknown`), author, tool, session, flattened basis entries (`expected` vs `current` fingerprints), and up to `50` recent audit events:

```sh
dropstitch why CLAIM_ID
dropstitch why CLAIM_ID --workspace-root /path/to/repo --json
```

## Next Steps

- See [Configuration and Sources](Configuration-and-Sources.md) for Postgres query templates, `[files]` overrides, `[limits]`, and HTTP embeddings.
- See [Agent Integrations](Agent-Integrations.md) to enable hooks and MCP tools in Claude Code, Antigravity CLI, or oh-my-pi.
