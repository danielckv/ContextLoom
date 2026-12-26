# Getting Started

ContextLoom ships as a single native executable (`contextloom`) with embedded DuckDB (`v2.0.1`) and zero external runtime daemons. No Redis server, Python environment, `libduckdb.dylib`, `libpq.dylib`, or `libonnxruntime.dylib` is required at runtime.

## Prebuilt Binary Install (No Local Build Required)

End users can install a prebuilt release binary directly without Rust, `clang`, or `cmake` (`aarch64-apple-darwin`, `x86_64-apple-darwin`, `x86_64-unknown-linux-gnu`, `aarch64-unknown-linux-gnu`):

```sh
curl -fsSL https://github.com/<org>/ContextLoom/releases/latest/download/install.sh | sh
```

The installer downloads the matching `.tar.gz` archive and `SHA256SUMS`, verifies the SHA-256 digest before unpacking, and places `contextloom` into `$HOME/.local/bin` by default.

Common flags and alternative prebuilt options:

- **Install from a checkout + copy plugins:** `./install.sh --repo <org>/ContextLoom --with-plugins ~/.config/contextloom-plugins`
- **Pin a release tag or custom directory:** `./install.sh --repo <org>/ContextLoom --version v0.1.0 --dir /usr/local/bin`
- **Idempotent CI/setup check (`--ensure`):** `./install.sh --ensure` exits `0` immediately without network calls if `contextloom` is already installed.
- **`cargo-binstall`:** `cargo binstall contextloom` fetches the same release archive cleanly.

Verify the installed binary and subcommands:

```sh
contextloom --version
contextloom --help
```

Observed output:

```text
contextloom 0.1.0
Usage: contextloom <mcp|hook|map|index|why|watch|demo|doctor|broker|--version|--help> [args...]
```

## Build From Source (Optional)

- **Rust toolchain (Edition 2024):** Verified with `rustc 1.100.1` and `cargo 1.100.1`.
- **C/C++ build toolchain:** Required only at compile time for the bundled DuckDB C++ amalgamation (verified with `clang 21.0.0` and `cmake 4.4.4`).

Build and install locally from the repository root:

```sh
cargo build --release
mkdir -p "$HOME/.local/bin"
cp ./target/release/contextloom "$HOME/.local/bin/contextloom"
```

Pass `--offline` to `cargo build --release --offline` if your Cargo crate cache is already populated. Or use `cargo install --path .` when `$HOME/.cargo/bin` is on `PATH`.

Make sure `$HOME/.local/bin` is on your `PATH` (`export PATH="$HOME/.local/bin:$PATH"`) so agent integrations (`plugins/claude`, `plugins/agy`, and `plugins/omp`) resolve `contextloom` cleanly.

## Run the Self-Contained Demo

Before configuring any repository, run `contextloom demo` to observe cross-session recall, external source mutation, `stale` gate blocking, and re-read recovery inside an isolated temporary directory (nothing is written to the current repository):

```sh
contextloom demo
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

- `contextloom demo --json` prints structured JSON for steps 1, 2, 4, and 5.
- `contextloom demo --postgres --dsn postgres://...` (or `CONTEXTLOOM_DEMO_DSN` set in the environment) also runs a read-only `SELECT 1 AS ok` health check against a live Postgres server.

## Create `contextloom.toml`

ContextLoom discovers `contextloom.toml` by walking upward from the working directory until it reaches `.git`. Create `contextloom.toml` at your repository root with at least a valid `workspace` identifier (`^[a-z0-9-]{1,40}$`):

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

The first client command (`index`, `map`, `doctor`, `why`, `watch`, `hook`, or `mcp`) automatically spawns the local single-writer `contextloom broker` daemon in the background (idle shutdown defaults to `30` seconds) and initializes `.contextloom/contextloom.duckdb`. Add `.contextloom/` to `.gitignore` so local DuckDB state and broker runtime files stay untracked.

## Index, Map, Diagnose, and Watch

### Index the Workspace

Scan non-ignored, non-secret repository files and populate DuckDB's `components` (`FLOAT[256]`) and `component_files` tables:

```sh
contextloom index
```

Use `--force` to bypass the `(mtime_ns, byte_size)` and `SHA-256` cache, `--path PATH` (repeatable or positional) to re-index specific files or directories, and `--json` for machine-readable `IndexSummary` output.

### Query the Component Map

Search extracted symbols and file modules by hybrid cosine + lexical score alongside live claim freshness badges:

```sh
contextloom map "order refund"
contextloom map "BrokerServer" --kind struct --path src/ --limit 5
contextloom map "claim" --no-refresh --json
```

### Inspect Workspace Health (`doctor`)

Check DuckDB version, `contextloom.toml` validity, active claim/source/session/event/component counts, active embedder metadata, and live file/Postgres source checks:

```sh
contextloom doctor
contextloom doctor --workspace-root /path/to/repo --json
```

`contextloom doctor` exits `0` when the configuration is valid and all configured sources pass health checks, or `1` if `contextloom.toml` fails validation or any configured source errors.

### Monitor Live Sources (`watch`)

Periodically prune expired claims and re-check all live tracked sources (`s:*` nodes referenced by `claim_basis`), printing `[watch] pruned ...`, `[watch] CHANGED ...`, and `[watch] UNKNOWN ...` transitions:

```sh
contextloom watch --interval 5
contextloom watch --once --json
contextloom watch --interval 2 --max-ticks 10
```

### Inspect a Specific Claim (`why`)

Print a claim's state (`Fresh`, `Stale`, `Suspect`, or `Unknown`), author, tool, session, flattened basis entries (`expected` vs `current` fingerprints), and up to `50` recent audit events:

```sh
contextloom why CLAIM_ID
contextloom why CLAIM_ID --workspace-root /path/to/repo --json
```

## Next Steps

- See [Configuration and Sources](Configuration-and-Sources.md) for Postgres query templates, `[files]` overrides, `[limits]`, and HTTP embeddings.
- See [Agent Integrations](Agent-Integrations.md) to enable hooks and MCP tools in Claude Code, Antigravity CLI, or oh-my-pi.
