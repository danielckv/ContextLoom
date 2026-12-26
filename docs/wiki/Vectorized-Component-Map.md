# Vectorized Component Map

ContextLoom includes a codebase component map stored directly inside `.contextloom/contextloom.duckdb` alongside source-lineage tables ([src/mapper.rs](../../src/mapper.rs), [src/store.rs](../../src/store.rs)). Placing symbols, embeddings, and claim basis rows in one database lets agents locate relevant modules and immediately see whether existing claims on those files are `fresh`, `stale`, or `suspect`.

## Multi-Language Structural Symbol Extraction

During workspace or single-file indexing, `extract_components` emits one top-level `file` component per eligible UTF-8 text file plus structural symbols extracted for seven file families:

| Language / Format | Extensions | Extracted `kind` Values | Additional Metadata |
| :--- | :--- | :--- | :--- |
| Rust | `.rs` | `file`, `struct`, `enum`, `trait`, `impl`, `function`, `method`, `mod` | `use` / `extern crate` imports, doc comments |
| Go | `.go` | `file`, `struct`, `interface`, `function`, `method` | `import` paths, preceding comments |
| Python | `.py`, `.pyi` | `file`, `class`, `function`, `method` | `import` / `from ... import`, docstrings |
| TypeScript / JavaScript | `.ts`, `.tsx`, `.mts`, `.cts`, `.js`, `.jsx`, `.mjs`, `.cjs` | `file`, `class`, `interface`, `enum`, `function`, `method` | ESM `import` / `require` paths, comments |
| SQL | `.sql` | `file`, `table` (`TABLE`/`VIEW`), `function` (`FUNCTION`/`PROCEDURE`) | Lead comments |
| TOML | `.toml` | `file`, `config` (per `[table]` and `[[array]]` section) | Up to 8 sampled keys per section |
| Markdown | `.md`, `.markdown` | `file`, `section` (`#` through `####` outside code fences) | Section body preview |
| Other UTF-8 text | any other text extension | `file` | Lead comment lines and path |

Each extracted component gets:

- Deterministic `component_id`: `sha256_hex("FILE_PATH:KIND:SYMBOL_NAME:LINE_START")[:32]`.
- Line span (`line_start`, `line_end`), `signature` (capped at `280` chars), and `summary` (capped at `500` chars).

### Exclusions Applied During Indexing

Indexing skips:

- Hard-excluded directories: `.git`, `target`, `.contextloom`, `.venv`, `node_modules`, and repository-excluded local agent directories.
- Hard-excluded filenames: `.env*`, `*.pem`, `*.key`, and local agent-instruction/planning files excluded from tracking.
- Binary files: known binary extensions (`.duckdb`, `.wal`, `.db`, `.sqlite*`, images, archives, object files, executables) as well as any file containing null bytes or invalid UTF-8.
- Symlinks (including directories and files), files exceeding `limits.max_file_bytes` (`5 MiB` default), gitignored files (unless `files.allow_gitignored = true`), and paths matching `[index].exclude` or `[files].deny_paths`.

## Vectorization: `builtin-hash-v1` vs HTTP Embeddings

### Offline Default: `builtin-hash-v1`

Out of the box, ContextLoom embeds every component and query locally in `FLOAT[256]` (`index.dim = 256` default, configurable `1..=4096`) with zero downloads or external processes:

1. Weighted field projection into `acc[dim]` using signed FNV-1a / SplitMix64 hashing:
   - `symbol_name`: weight `3.0`
   - `file_path`: weight `2.0` (plus path segments weighted `0.85 * weight`)
   - `signature` and `imports`: weight `1.5` (`imports` also split on path delimiters)
   - `kind` and `summary`: weight `1.0`
2. Token enrichment per field:
   - Full lowercase tokens (`weight`)
   - CamelCase, acronym, and `snake_case` identifier subtokens (`0.9 * weight`)
   - Character `3`-grams (`0.30 * weight`) and `4`-grams (`0.35 * weight`) for typo and stem resilience
3. L2 normalization with a unit zero-norm guard (`[1.0, 0.0, ...]` via `zero_fallback_vec`) so empty or stopword-only inputs never produce zero vectors or `NaN` cosine similarities.

### Optional Local HTTP Embedder (`kind = "http"`)

When `[index.embedder]` sets `kind = "http"`, ContextLoom sends OpenAI-compatible `POST /v1/embeddings` requests in batches of `32` (`HTTP_EMBED_BATCH_SIZE = 32`) outside the DuckDB lock, verifies finite floats and exact `index.dim` length, and L2-normalizes each returned vector. If `fallback_to_builtin = true` (default), connection errors, timeouts, or mismatched dimensions fall back transparently to `builtin-hash-v1`.

Changing `index.dim` or switching embedders automatically drops/recreates `components` (`ensure_components_dim`) and forces a clean workspace re-index.

## Hybrid Ranking Formula

`map_components` and `contextloom map` execute one DuckDB SQL query combining vector cosine similarity and lexical signal:

```text
score = 0.65 * cos_sim + 0.35 * lex_score
```

- **`cos_sim`**: DuckDB `array_cosine_similarity(embedding, query_vec::FLOAT[dim])`, clamping `NULL`, `NaN`, and negative values to `0.0`.
- **`lex_score`**: Exact lowercase `symbol_name` match scores `1.0`, substring match on `symbol_name` scores `0.55`, substring on `file_path` scores `0.45`, and substring on `signature`, `summary`, or `imports_json` scores `0.25`. For multi-token queries (up to `6` tokens), DuckDB takes `GREATEST(full_phrase_score, mean_token_score)`.
- **Tie-breaking & Bounds**: Sorted by `score DESC, file_path ASC, line_start ASC`, defaulting to `10` hits (clamped `1..=100`).

## Automatic `SHA-256` Refresh and Lineage Sync

- **Pre-query refresh:** By default (`refresh = true` on `map_components`, omitted `--no-refresh` on `contextloom map`), ContextLoom performs an incremental scan before running the search query.
- **Fast stat + hash diff:** Files whose `(mtime_ns, byte_size)` match `component_files` are skipped immediately. Modified stats trigger a `SHA-256` read; if the digest still matches, only metadata stats update. Changed files are parsed and embedded outside the DuckDB mutex, then committed atomically alongside deleted-file cleanup.
- **Hook incremental updates:** `PostToolUse` / `tool_result` hooks on `Write`/`Edit` call `index_file` for the modified path.
- **Tracked `s:*` node sync:** When indexing detects a changed `SHA-256` for a file already tracked in `nodes_now`, `sync_tracked_file_node_tx` updates `nodes_now` (honoring `ticket <= applied_seq`) and records a `'changed'` event without touching any active `session_reads`. Any session relying on old claims over that file will therefore still detect the change on its next gate check.

## Claim Freshness Badges (`{claim_count, fresh, stale, suspect}`)

Every `ComponentSearchHit` includes a `claims` summary computed by joining the file's canonical `s:*` source node ID across `claim_basis`, active non-retracted `claims` (`expires_at > now` and self `nodes_now` fingerprint not `"dead"`), and `nodes_now`:

```text
0.842  [struct] BrokerServer  src/broker.rs:227-234 [claims: 2 (fresh=1, stale=1, suspect=0)]
       sig: pub struct BrokerServer
```

`compute_claim_badges_for_hits` never selects `claims.claim_text`, keeping component-map searches isolated from untrusted claim payloads. Agents needing the claim details follow up with `recall(about=[file_path])` or `why`.

For internal SQL table definitions and vector schema evolution details, see [SDD: Embedded DuckDB Storage, Unix-Socket Broker, Gate, Mapper, MCP, and Hooks](../sdd/sdd-storage-and-broker.md) and [Spec: Source Lineage, Broker Wire Protocol, Component Map, MCP, and Hooks](../specs/spec-lineage-and-component-map.md).
