use crate::broker::{BrokerClient, BrokerContext};
use crate::config::{Config, EmbedderConfig, FilesConfig, IndexConfig};
use crate::types::{
    ClaimBadgeCounts, ComponentSearchHit, DEFAULT_EMBEDDER_NAME, ContextLoomError, LimitsConfig,
    ObserveStatus, Result, now_epoch_s, sha256_hex, source_node_id, strip_control_chars,
};
use duckdb::{Connection, OptionalExt, params, params_from_iter, types::Value as DuckValue};
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fs;
use std::io::Write;
use std::os::unix::fs::MetadataExt;
use std::path::{Component, Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Once;
use std::time::Duration;
use walkdir::WalkDir;

const MAX_SUMMARY_CHARS: usize = 500;
const MAX_SIGNATURE_CHARS: usize = 280;
const DEFAULT_SEARCH_LIMIT: usize = 10;
const MAX_SEARCH_LIMIT: usize = 100;
const HTTP_EMBED_BATCH_SIZE: usize = 32;

const EXCLUDED_DIRS: &[&str] = &[
    ".git",
    "target",
    ".contextloom",
    ".venv",
    "node_modules",
    ".agents",
    ".claude",
    ".gemini",
    ".omp",
];

const EXCLUDED_EXACT_FILES: &[&str] = &[
    "AGENTS.md",
    "CLAUDE.md",
    "GEMINI.md",
    "PLAN.md",
    "BUILD.md",
    "BUIILD.md",
    ".doc-sync.yml",
];

const BINARY_EXTENSIONS: &[&str] = &[
    "duckdb", "wal", "db", "sqlite", "sqlite3", "png", "jpg", "jpeg", "gif", "webp", "bmp", "ico",
    "pdf", "wasm", "zip", "gz", "bz2", "xz", "zst", "tar", "7z", "exe", "dll", "so", "dylib",
    "a", "o", "rlib", "rmeta", "class", "pyc", "pyo", "woff", "woff2", "ttf", "otf", "eot",
    "mp3", "mp4", "mov", "avi", "mkv", "bin",
];

static RUSTLS_INIT: Once = Once::new();

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExtractedComponent {
    pub kind: String,
    pub symbol_name: String,
    pub signature: String,
    pub imports: Vec<String>,
    pub summary: String,
    pub line_start: i32,
    pub line_end: i32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexSummary {
    pub indexed_files: usize,
    pub skipped_files: usize,
    pub removed_files: usize,
    pub total_components: usize,
    pub embedder: String,
    pub dim: usize,
}

#[derive(Debug, Clone)]
struct CachedFileMeta {
    file_sha256: String,
    mtime_ns: i64,
    byte_size: i64,
}

#[derive(Debug, Clone)]
struct PreparedComponentRow {
    component_id: String,
    file_path: String,
    file_sha256: String,
    kind: String,
    symbol_name: String,
    signature: String,
    imports_json: String,
    summary: String,
    line_start: i32,
    line_end: i32,
    embedding: Vec<f32>,
}

#[derive(Debug, Clone)]
struct PreparedFileUpdate {
    file_path: String,
    file_sha256: String,
    mtime_ns: i64,
    byte_size: i64,
    components: Option<Vec<PreparedComponentRow>>,
}

#[derive(Debug, Clone)]
struct CandidateDiskFile {
    rel_path: String,
    abs_path: PathBuf,
    mtime_ns: i64,
    byte_size: i64,
}

#[derive(Debug, Deserialize)]
struct IndexWorkspaceParams {
    paths: Option<Vec<String>>,
    force: Option<bool>,
}

#[derive(Debug, Deserialize)]
struct IndexFileParams {
    path: String,
    cwd: Option<String>,
}

#[derive(Debug, Deserialize)]
struct MapComponentsParams {
    query: String,
    kind: Option<String>,
    #[serde(alias = "path")]
    path_prefix: Option<String>,
    limit: Option<usize>,
    refresh: Option<bool>,
}

pub fn handle_broker_op(
    ctx: &BrokerContext,
    workspace: &str,
    op: &str,
    params: Value,
) -> Option<Result<Value>> {
    match op {
        "index_workspace" => Some(handle_index_workspace_op(ctx, workspace, params)),
        "index_file" => Some(handle_index_file_op(ctx, workspace, params)),
        "map_components" => Some(handle_map_components_op(ctx, workspace, params)),
        _ => None,
    }
}

fn handle_index_workspace_op(ctx: &BrokerContext, ws: &str, params: Value) -> Result<Value> {
    let p: IndexWorkspaceParams = serde_json::from_value(params)
        .map_err(|e| ContextLoomError::InvalidInput(format!("invalid params: {e}")))?;
    let cfg = effective_settings(ctx);
    let summary = run_index_workspace_with_ctx(
        ctx,
        ws,
        &cfg,
        p.paths.as_deref(),
        p.force.unwrap_or(false),
    )?;
    Ok(serde_json::to_value(summary)?)
}

fn handle_index_file_op(ctx: &BrokerContext, ws: &str, params: Value) -> Result<Value> {
    let p: IndexFileParams = serde_json::from_value(params)
        .map_err(|e| ContextLoomError::InvalidInput(format!("invalid params: {e}")))?;
    let cfg = effective_settings(ctx);
    run_index_file_with_ctx(ctx, ws, &cfg, &p.path, p.cwd.as_deref())
}

fn handle_map_components_op(ctx: &BrokerContext, ws: &str, params: Value) -> Result<Value> {
    let p: MapComponentsParams = serde_json::from_value(params)
        .map_err(|e| ContextLoomError::InvalidInput(format!("invalid params: {e}")))?;
    let cfg = effective_settings(ctx);
    let limit = p.limit.unwrap_or(DEFAULT_SEARCH_LIMIT).clamp(1, MAX_SEARCH_LIMIT);
    let refresh = p.refresh.unwrap_or(true);
    let hits = run_map_components_with_ctx(
        ctx,
        ws,
        &cfg,
        &p.query,
        p.kind.as_deref(),
        p.path_prefix.as_deref(),
        limit,
        refresh,
    )?;
    Ok(serde_json::to_value(hits)?)
}

#[derive(Debug, Clone)]
struct EffectiveSettings {
    limits: LimitsConfig,
    files: FilesConfig,
    index: IndexConfig,
}

fn effective_settings(ctx: &BrokerContext) -> EffectiveSettings {
    match &ctx.config {
        Some(cfg) => EffectiveSettings {
            limits: cfg.limits.clone(),
            files: cfg.files.clone(),
            index: cfg.index.clone(),
        },
        None => EffectiveSettings {
            limits: LimitsConfig::default(),
            files: FilesConfig::default(),
            index: IndexConfig::default(),
        },
    }
}

fn settings_from_config(cfg: Option<&Config>) -> EffectiveSettings {
    match cfg {
        Some(c) => EffectiveSettings {
            limits: c.limits.clone(),
            files: c.files.clone(),
            index: c.index.clone(),
        },
        None => EffectiveSettings {
            limits: LimitsConfig::default(),
            files: FilesConfig::default(),
            index: IndexConfig::default(),
        },
    }
}

// =========================================================================
// CLI Handlers (`contextloom map` / `contextloom index`)
// =========================================================================

pub fn cli_map(args: &[String]) -> Result<i32> {
    let mut query_parts: Vec<String> = Vec::new();
    let mut kind: Option<String> = None;
    let mut path_prefix: Option<String> = None;
    let mut limit: Option<usize> = None;
    let mut no_refresh = false;
    let mut as_json = false;
    let mut has_explicit_query = false;

    let mut i = 0;
    while i < args.len() {
        let arg = args[i].as_str();
        match arg {
            "--help" | "-h" => {
                eprintln!(
                    "Usage: contextloom map <query> [--kind K] [--path P] [--limit N] [--no-refresh] [--json]"
                );
                return Ok(0);
            }
            "--no-refresh" => no_refresh = true,
            "--json" => as_json = true,
            "--kind" => {
                i += 1;
                let val = args.get(i).ok_or_else(|| {
                    ContextLoomError::InvalidInput("--kind requires a value".to_string())
                })?;
                kind = Some(val.clone());
            }
            "--path" | "--path-prefix" => {
                i += 1;
                let val = args.get(i).ok_or_else(|| {
                    ContextLoomError::InvalidInput(format!("{arg} requires a value"))
                })?;
                path_prefix = Some(val.clone());
            }
            "--limit" => {
                i += 1;
                let val = args.get(i).ok_or_else(|| {
                    ContextLoomError::InvalidInput("--limit requires an integer".to_string())
                })?;
                let parsed = val.parse::<usize>().map_err(|e| {
                    ContextLoomError::InvalidInput(format!("invalid --limit {val:?}: {e}"))
                })?;
                limit = Some(parsed);
            }
            _ if arg.starts_with("--kind=") => {
                kind = Some(arg["--kind=".len()..].to_string());
            }
            _ if arg.starts_with("--path=") => {
                path_prefix = Some(arg["--path=".len()..].to_string());
            }
            _ if arg.starts_with("--path-prefix=") => {
                path_prefix = Some(arg["--path-prefix=".len()..].to_string());
            }
            _ if arg.starts_with("--limit=") => {
                let raw = &arg["--limit=".len()..];
                let parsed = raw.parse::<usize>().map_err(|e| {
                    ContextLoomError::InvalidInput(format!("invalid --limit {raw:?}: {e}"))
                })?;
                limit = Some(parsed);
            }
            _ if arg.starts_with('-') => {
                return Err(ContextLoomError::InvalidInput(format!(
                    "unknown map option: {arg}"
                )));
            }
            _ => {
                has_explicit_query = true;
                query_parts.push(arg.to_string());
            }
        }
        i += 1;
    }

    if !has_explicit_query && kind.is_none() && path_prefix.is_none() {
        return Err(ContextLoomError::InvalidInput(
            "usage: contextloom map <query> [--kind K] [--path P] [--limit N] [--no-refresh] [--json]"
                .to_string(),
        ));
    }

    let query = query_parts.join(" ");
    let (workspace_root, workspace) = discover_cli_workspace()?;
    let mut client = BrokerClient::new(&workspace_root, &workspace);
    let val = client.call(
        "map_components",
        json!({
            "query": query,
            "kind": kind,
            "path_prefix": path_prefix,
            "limit": limit,
            "refresh": !no_refresh,
        }),
    )?;
    let hits: Vec<ComponentSearchHit> = serde_json::from_value(val)?;

    if as_json {
        println!("{}", serde_json::to_string_pretty(&hits)?);
    } else {
        print!("{}", format_map_hits(&hits));
    }
    Ok(0)
}

pub fn cli_index(args: &[String]) -> Result<i32> {
    let mut force = false;
    let mut as_json = false;
    let mut paths: Vec<String> = Vec::new();

    let mut i = 0;
    while i < args.len() {
        let arg = args[i].as_str();
        match arg {
            "--help" | "-h" => {
                eprintln!("Usage: contextloom index [--force] [--path P]... [--json]");
                return Ok(0);
            }
            "--force" => force = true,
            "--json" => as_json = true,
            "--path" => {
                i += 1;
                let val = args.get(i).ok_or_else(|| {
                    ContextLoomError::InvalidInput("--path requires a path".to_string())
                })?;
                paths.push(val.clone());
            }
            _ if arg.starts_with("--path=") => {
                paths.push(arg["--path=".len()..].to_string());
            }
            _ if arg.starts_with('-') => {
                return Err(ContextLoomError::InvalidInput(format!(
                    "unknown index option: {arg}"
                )));
            }
            _ => paths.push(arg.to_string()),
        }
        i += 1;
    }

    let (workspace_root, workspace) = discover_cli_workspace()?;
    let mut client = BrokerClient::new(&workspace_root, &workspace);
    let paths_param = if paths.is_empty() {
        Value::Null
    } else {
        json!(paths)
    };
    let val = client.call(
        "index_workspace",
        json!({
            "paths": paths_param,
            "force": force,
        }),
    )?;

    if as_json {
        println!("{}", serde_json::to_string_pretty(&val)?);
    } else {
        let summary: IndexSummary = serde_json::from_value(val)?;
        println!("{}", format_index_summary(&summary));
    }
    Ok(0)
}

fn discover_cli_workspace() -> Result<(PathBuf, String)> {
    let cwd = std::env::current_dir()?;
    match Config::discover(&cwd)? {
        Some((root, cfg)) => Ok((root, cfg.workspace)),
        None => Ok((cwd, "default".to_string())),
    }
}

pub fn format_map_hits(hits: &[ComponentSearchHit]) -> String {
    if hits.is_empty() {
        return "No matching components.\n".to_string();
    }
    let mut out = String::new();
    for hit in hits {
        let symbol = strip_control_chars(&hit.symbol_name);
        let path = strip_control_chars(&hit.file_path);
        let kind = strip_control_chars(&hit.kind);
        let sig = strip_control_chars(&hit.signature);
        let summary = strip_control_chars(&hit.summary);
        let badges = if hit.claims.claim_count > 0 {
            format!(
                " [claims: {} (fresh={}, stale={}, suspect={})]",
                hit.claims.claim_count, hit.claims.fresh, hit.claims.stale, hit.claims.suspect
            )
        } else {
            String::new()
        };
        out.push_str(&format!(
            "{:.3}  [{}] {}  {}:{}-{}{}\n",
            hit.score, kind, symbol, path, hit.line_start, hit.line_end, badges
        ));
        if !sig.is_empty() {
            out.push_str(&format!("       sig: {sig}\n"));
        }
        if !summary.is_empty() {
            out.push_str(&format!("       {}\n", truncate_chars(&summary, 160)));
        }
    }
    out
}

pub fn format_index_summary(summary: &IndexSummary) -> String {
    format!(
        "Indexed {} files ({} skipped, {} removed); {} total components [embedder={}, dim={}]",
        summary.indexed_files,
        summary.skipped_files,
        summary.removed_files,
        summary.total_components,
        summary.embedder,
        summary.dim
    )
}

// =========================================================================
// Direct / Store Orchestration (Usable by Broker & Tests)
// =========================================================================

pub fn index_workspace_direct(
    conn: &mut Connection,
    workspace_root: &Path,
    ws: &str,
    config: Option<&Config>,
    paths: Option<&[String]>,
    force: bool,
) -> Result<IndexSummary> {
    let settings = settings_from_config(config);
    index_workspace_inner(conn, None, workspace_root, ws, &settings, paths, force)
}

pub fn map_components_direct(
    conn: &mut Connection,
    workspace_root: &Path,
    ws: &str,
    config: Option<&Config>,
    query: &str,
    kind: Option<&str>,
    path_prefix: Option<&str>,
    limit: usize,
    refresh: bool,
) -> Result<Vec<ComponentSearchHit>> {
    let settings = settings_from_config(config);
    let clamped_limit = limit.clamp(1, MAX_SEARCH_LIMIT);
    if refresh && settings.index.enabled {
        let _ = index_workspace_inner(conn, None, workspace_root, ws, &settings, None, false)?;
    }
    query_components(
        conn,
        ws,
        &settings.index,
        query,
        kind,
        path_prefix,
        clamped_limit,
    )
}

fn run_index_workspace_with_ctx(
    ctx: &BrokerContext,
    ws: &str,
    settings: &EffectiveSettings,
    paths: Option<&[String]>,
    force: bool,
) -> Result<IndexSummary> {
    let target_dim = settings.index.dim;
    let active_embedder = settings.index.embedder.kind.clone();
    if !settings.index.enabled {
        let store = ctx
            .store
            .lock()
            .map_err(|_| ContextLoomError::Broker("store mutex poisoned".to_string()))?;
        let total_components = count_workspace_components(store.conn(), ws)?;
        return Ok(IndexSummary {
            indexed_files: 0,
            skipped_files: 0,
            removed_files: 0,
            total_components,
            embedder: active_embedder,
            dim: target_dim,
        });
    }

    let canonical_root = canonicalize_root(&ctx.workspace_root)?;
    let is_subset = paths.is_some_and(|p| !p.is_empty());

    // Step 1: Acquire store briefly to verify table dim, fetch cache & meta, and issue ticket.
    let (cached_files, meta_mismatch, pre_ticket) = {
        let mut store = ctx
            .store
            .lock()
            .map_err(|_| ContextLoomError::Broker("store mutex poisoned".to_string()))?;
        let pre_ticket = store.issue_ticket(ws)?;
        let dim_recreated = ensure_components_dim(store.conn_mut(), target_dim)?;
        let prev_meta = load_index_meta(store.conn(), ws)?;
        let meta_mismatch = dim_recreated
            || prev_meta
                .as_ref()
                .is_some_and(|(emb, d)| emb != &active_embedder || *d != target_dim as i32);
        let cached = if force || meta_mismatch {
            BTreeMap::new()
        } else {
            load_cached_files(store.conn(), ws)?
        };
        (cached, meta_mismatch, pre_ticket)
    };

    // Step 2: Walk disk, hash changed files, extract & embed OUTSIDE store lock.
    let (plan, used_embedder) = build_workspace_index_plan(
        &canonical_root,
        settings,
        paths,
        force || meta_mismatch,
        is_subset,
        &cached_files,
    )?;

    // Step 3: Re-acquire store mutex to commit DB updates atomically.
    let mut store = ctx
        .store
        .lock()
        .map_err(|_| ContextLoomError::Broker("store mutex poisoned".to_string()))?;
    let now = now_epoch_s();
    let total_components = apply_index_plan(
        store.conn_mut(),
        ws,
        target_dim,
        &used_embedder,
        now,
        is_subset,
        meta_mismatch,
        &plan,
        Some(pre_ticket),
        &canonical_root,
    )?;

    Ok(IndexSummary {
        indexed_files: plan.indexed_files,
        skipped_files: plan.skipped_files,
        removed_files: plan.removed_files,
        total_components,
        embedder: used_embedder,
        dim: target_dim,
    })
}

fn index_workspace_inner(
    conn: &mut Connection,
    pre_ticket: Option<i64>,
    workspace_root: &Path,
    ws: &str,
    settings: &EffectiveSettings,
    paths: Option<&[String]>,
    force: bool,
) -> Result<IndexSummary> {
    let target_dim = settings.index.dim;
    let active_embedder = settings.index.embedder.kind.clone();
    if !settings.index.enabled {
        let total_components = count_workspace_components(conn, ws)?;
        return Ok(IndexSummary {
            indexed_files: 0,
            skipped_files: 0,
            removed_files: 0,
            total_components,
            embedder: active_embedder,
            dim: target_dim,
        });
    }

    let canonical_root = canonicalize_root(workspace_root)?;
    let is_subset = paths.is_some_and(|p| !p.is_empty());

    let effective_ticket = match pre_ticket {
        Some(t) => Some(t),
        None => Some(issue_ticket_conn(conn, ws)?),
    };

    let dim_recreated = ensure_components_dim(conn, target_dim)?;
    let prev_meta = load_index_meta(conn, ws)?;
    let meta_mismatch = dim_recreated
        || prev_meta
            .as_ref()
            .is_some_and(|(emb, d)| emb != &active_embedder || *d != target_dim as i32);
    let cached = if force || meta_mismatch {
        BTreeMap::new()
    } else {
        load_cached_files(conn, ws)?
    };

    let (plan, used_embedder) = build_workspace_index_plan(
        &canonical_root,
        settings,
        paths,
        force || meta_mismatch,
        is_subset,
        &cached,
    )?;

    let now = now_epoch_s();
    let total_components = apply_index_plan(
        conn,
        ws,
        target_dim,
        &used_embedder,
        now,
        is_subset,
        meta_mismatch,
        &plan,
        effective_ticket,
        &canonical_root,
    )?;

    Ok(IndexSummary {
        indexed_files: plan.indexed_files,
        skipped_files: plan.skipped_files,
        removed_files: plan.removed_files,
        total_components,
        embedder: used_embedder,
        dim: target_dim,
    })
}

fn issue_ticket_conn(conn: &Connection, ws: &str) -> Result<i64> {
    conn.query_row(
        "INSERT INTO meta (workspace, seq) VALUES (?, 1)
         ON CONFLICT (workspace) DO UPDATE SET seq = meta.seq + 1
         RETURNING seq",
        params![ws],
        |r| r.get(0),
    )
    .map_err(map_duckdb_err)
}

fn run_index_file_with_ctx(
    ctx: &BrokerContext,
    ws: &str,
    settings: &EffectiveSettings,
    raw_path: &str,
    cwd: Option<&str>,
) -> Result<Value> {
    if !settings.index.enabled {
        return Ok(json!({ "indexed": false, "reason": "index_disabled" }));
    }
    if raw_path.trim().is_empty() {
        return Ok(json!({ "indexed": false, "reason": "empty_path" }));
    }

    let canonical_root = canonicalize_root(&ctx.workspace_root)?;
    let exclude_matcher = ExcludeMatcher::compile(settings)?;
    let gitignore = GitignoreChecker::for_single(&canonical_root, settings.files.allow_gitignored);

    let pre_ticket = {
        let mut store = ctx
            .store
            .lock()
            .map_err(|_| ContextLoomError::Broker("store mutex poisoned".to_string()))?;
        store.issue_ticket(ws)?
    };

    let resolved = resolve_single_file(
        &canonical_root,
        cwd,
        raw_path,
        settings,
        &exclude_matcher,
        &gitignore,
    );

    match resolved {
        SingleFileStatus::Absent(rel_opt) => {
            if let Some(rel) = rel_opt {
                let mut store = ctx
                    .store
                    .lock()
                    .map_err(|_| ContextLoomError::Broker("store mutex poisoned".to_string()))?;
                let removed = remove_single_file(
                    store.conn_mut(),
                    ws,
                    &rel,
                    Some(pre_ticket),
                    now_epoch_s(),
                )?;
                return Ok(json!({
                    "indexed": false,
                    "removed": removed,
                    "file_path": rel,
                    "reason": "absent",
                }));
            }
            Ok(json!({ "indexed": false, "reason": "absent" }))
        }
        SingleFileStatus::Skipped { rel_path, reason } => {
            if let Some(rel) = rel_path {
                let mut store = ctx
                    .store
                    .lock()
                    .map_err(|_| ContextLoomError::Broker("store mutex poisoned".to_string()))?;
                let _ = remove_single_file(
                    store.conn_mut(),
                    ws,
                    &rel,
                    Some(pre_ticket),
                    now_epoch_s(),
                )?;
            }
            Ok(json!({ "indexed": false, "reason": reason }))
        }
        SingleFileStatus::Ready(candidate) => {
            let bytes = match fs::read(&candidate.abs_path) {
                Ok(b) => b,
                Err(_) => return Ok(json!({ "indexed": false, "reason": "read_failed" })),
            };
            if bytes.len() as u64 > settings.limits.max_file_bytes || is_binary_bytes(&bytes) {
                let mut store = ctx
                    .store
                    .lock()
                    .map_err(|_| ContextLoomError::Broker("store mutex poisoned".to_string()))?;
                let _ = remove_single_file(
                    store.conn_mut(),
                    ws,
                    &candidate.rel_path,
                    Some(pre_ticket),
                    now_epoch_s(),
                )?;
                return Ok(json!({
                    "indexed": false,
                    "file_path": candidate.rel_path,
                    "reason": if is_binary_bytes(&bytes) { "binary" } else { "too_large" }
                }));
            }

            let file_sha = sha256_hex(&bytes);
            let existing_sha = {
                let mut store = ctx
                    .store
                    .lock()
                    .map_err(|_| ContextLoomError::Broker("store mutex poisoned".to_string()))?;
                let _ = ensure_components_dim(store.conn_mut(), settings.index.dim)?;
                load_single_cached_sha(store.conn(), ws, &candidate.rel_path)?
            };

            if existing_sha.as_deref() == Some(file_sha.as_str()) {
                let mut store = ctx
                    .store
                    .lock()
                    .map_err(|_| ContextLoomError::Broker("store mutex poisoned".to_string()))?;
                update_cached_file_stat(
                    store.conn_mut(),
                    ws,
                    &candidate.rel_path,
                    candidate.mtime_ns,
                    candidate.byte_size,
                    now_epoch_s(),
                )?;
                return Ok(json!({
                    "indexed": false,
                    "unchanged": true,
                    "file_path": candidate.rel_path,
                }));
            }

            let content = String::from_utf8_lossy(&bytes);
            let extracted = extract_components(&candidate.rel_path, &content);
            let (rows, used_embedder) =
                prepare_component_rows(&candidate.rel_path, &file_sha, &extracted, &settings.index)?;
            let count = rows.len();

            let mut store = ctx
                .store
                .lock()
                .map_err(|_| ContextLoomError::Broker("store mutex poisoned".to_string()))?;
            let now = now_epoch_s();
            let update = PreparedFileUpdate {
                file_path: candidate.rel_path.clone(),
                file_sha256: file_sha.clone(),
                mtime_ns: candidate.mtime_ns,
                byte_size: candidate.byte_size,
                components: Some(rows),
            };
            let plan = WorkspaceIndexPlan {
                updates: vec![update],
                removed: Vec::new(),
                indexed_files: 1,
                skipped_files: 0,
                removed_files: 0,
            };
            let _ = apply_index_plan(
                store.conn_mut(),
                ws,
                settings.index.dim,
                &used_embedder,
                now,
                true,
                false,
                &plan,
                Some(pre_ticket),
                &canonical_root,
            )?;

            Ok(json!({
                "indexed": true,
                "file_path": candidate.rel_path,
                "file_sha256": file_sha,
                "components": count,
                "embedder": used_embedder,
            }))
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn run_map_components_with_ctx(
    ctx: &BrokerContext,
    ws: &str,
    settings: &EffectiveSettings,
    query: &str,
    kind: Option<&str>,
    path_prefix: Option<&str>,
    limit: usize,
    refresh: bool,
) -> Result<Vec<ComponentSearchHit>> {
    if refresh && settings.index.enabled {
        let _ = run_index_workspace_with_ctx(ctx, ws, settings, None, false)?;
    }

    let query_vec = embed_query_text(query, &settings.index)?.0;
    let store = ctx
        .store
        .lock()
        .map_err(|_| ContextLoomError::Broker("store mutex poisoned".to_string()))?;
    query_components_with_vec(
        store.conn(),
        ws,
        settings.index.dim,
        &query_vec,
        query,
        kind,
        path_prefix,
        limit,
    )
}

// =========================================================================
// Workspace Walking, Safety, Exclusion, & Gitignore Filtering
// =========================================================================

struct WorkspaceIndexPlan {
    updates: Vec<PreparedFileUpdate>,
    removed: Vec<String>,
    indexed_files: usize,
    skipped_files: usize,
    removed_files: usize,
}

enum SingleFileStatus {
    Ready(CandidateDiskFile),
    Skipped { rel_path: Option<String>, reason: &'static str },
    Absent(Option<String>),
}

fn canonicalize_root(workspace_root: &Path) -> Result<PathBuf> {
    fs::canonicalize(workspace_root).map_err(|e| {
        ContextLoomError::InvalidInput(format!(
            "cannot canonicalize workspace root {}: {e}",
            workspace_root.display()
        ))
    })
}

fn normalize_rel_posix(path: &Path) -> String {
    let mut parts: Vec<String> = Vec::new();
    for comp in path.components() {
        if let Component::Normal(os) = comp {
            parts.push(os.to_string_lossy().into_owned());
        }
    }
    parts.join("/")
}

fn is_hard_excluded_rel(rel_path: &str) -> bool {
    if rel_path.is_empty() {
        return true;
    }
    let parts: Vec<&str> = rel_path.split('/').collect();
    for (idx, part) in parts.iter().enumerate() {
        if idx + 1 < parts.len() && EXCLUDED_DIRS.contains(part) {
            return true;
        }
        if EXCLUDED_DIRS.contains(part) && idx + 1 == parts.len() {
            return true;
        }
    }
    let file_name = parts.last().copied().unwrap_or("");
    if EXCLUDED_EXACT_FILES.contains(&file_name) {
        return true;
    }
    if is_secret_filename(file_name) {
        return true;
    }
    if has_binary_extension(file_name) {
        return true;
    }
    false
}

fn is_secret_filename(file_name: &str) -> bool {
    if file_name.starts_with(".env") {
        return true;
    }
    let lower = file_name.to_ascii_lowercase();
    lower.ends_with(".pem") || lower.ends_with(".key")
}

fn has_binary_extension(file_name: &str) -> bool {
    let lower = file_name.to_ascii_lowercase();
    if lower.contains(".duckdb.") || lower.ends_with(".duckdb") {
        return true;
    }
    match lower.rsplit_once('.') {
        Some((_, ext)) => BINARY_EXTENSIONS.contains(&ext),
        None => false,
    }
}

fn is_binary_bytes(bytes: &[u8]) -> bool {
    bytes.contains(&0) || std::str::from_utf8(bytes).is_err()
}

struct ExcludeMatcher {
    patterns: Vec<CompiledGlob>,
}

struct CompiledGlob {
    regex: Regex,
    match_basename: bool,
}

impl ExcludeMatcher {
    fn compile(settings: &EffectiveSettings) -> Result<Self> {
        let mut raw_patterns: Vec<String> = Vec::new();
        raw_patterns.extend(settings.index.exclude.iter().cloned());
        raw_patterns.extend(settings.files.deny_paths.iter().cloned());

        let mut patterns = Vec::new();
        for pat in raw_patterns {
            let trimmed = pat.trim().trim_start_matches("./").trim_start_matches('/');
            if trimmed.is_empty() {
                continue;
            }
            let match_basename = !trimmed.contains('/');
            let normalized = if trimmed.ends_with('/') {
                format!("{trimmed}**")
            } else {
                trimmed.to_string()
            };
            let regex = glob_to_regex(&normalized)?;
            patterns.push(CompiledGlob {
                regex,
                match_basename,
            });
            // Also treat plain directory names without glob wildcards as subtree prefixes.
            if !trimmed.contains(['*', '?', '[']) && !trimmed.ends_with('/') {
                let subtree = glob_to_regex(&format!("{trimmed}/**"))?;
                patterns.push(CompiledGlob {
                    regex: subtree,
                    match_basename: false,
                });
            }
        }
        Ok(Self { patterns })
    }

    fn is_excluded(&self, rel_path: &str) -> bool {
        let file_name = rel_path.rsplit('/').next().unwrap_or(rel_path);
        self.patterns.iter().any(|p| {
            p.regex.is_match(rel_path) || (p.match_basename && p.regex.is_match(file_name))
        })
    }
}

fn glob_to_regex(glob: &str) -> Result<Regex> {
    let chars: Vec<char> = glob.chars().collect();
    let mut re = String::from("^");
    let mut i = 0;
    while i < chars.len() {
        match chars[i] {
            '*' => {
                if i + 1 < chars.len() && chars[i + 1] == '*' {
                    if i + 2 < chars.len() && chars[i + 2] == '/' {
                        re.push_str("(?:.*/)?");
                        i += 3;
                        continue;
                    }
                    re.push_str(".*");
                    i += 2;
                    continue;
                }
                re.push_str("[^/]*");
            }
            '?' => re.push_str("[^/]"),
            '.' | '+' | '(' | ')' | '|' | '^' | '$' | '{' | '}' | '\\' | '[' | ']' => {
                re.push('\\');
                re.push(chars[i]);
            }
            c => re.push(c),
        }
        i += 1;
    }
    re.push('$');
    Regex::new(&re)
        .map_err(|e| ContextLoomError::Config(format!("invalid exclude glob {glob:?}: {e}")))
}

struct GitignoreRule {
    negated: bool,
    dir_only: bool,
    anchored: bool,
    regex: Regex,
    dir_prefix_regex: Regex,
}

struct GitignoreChecker {
    allow_gitignored: bool,
    ignored_set: HashSet<String>,
    fallback_rules: Option<Vec<(String, GitignoreRule)>>,
    canonical_root: PathBuf,
}

impl GitignoreChecker {
    fn for_batch(canonical_root: &Path, allow_gitignored: bool, rel_paths: &[String]) -> Self {
        if allow_gitignored || rel_paths.is_empty() {
            return Self {
                allow_gitignored,
                ignored_set: HashSet::new(),
                fallback_rules: None,
                canonical_root: canonical_root.to_path_buf(),
            };
        }

        if is_git_repo_root(canonical_root)
            && let Some(set) = run_git_check_ignore(canonical_root, rel_paths)
        {
            return Self {
                allow_gitignored,
                ignored_set: set,
                fallback_rules: None,
                canonical_root: canonical_root.to_path_buf(),
            };
        }

        let rules = load_gitignore_rules(canonical_root);
        Self {
            allow_gitignored,
            ignored_set: HashSet::new(),
            fallback_rules: Some(rules),
            canonical_root: canonical_root.to_path_buf(),
        }
    }

    fn for_single(canonical_root: &Path, allow_gitignored: bool) -> Self {
        if allow_gitignored {
            return Self {
                allow_gitignored,
                ignored_set: HashSet::new(),
                fallback_rules: None,
                canonical_root: canonical_root.to_path_buf(),
            };
        }
        let rules = if is_git_repo_root(canonical_root) {
            None
        } else {
            Some(load_gitignore_rules(canonical_root))
        };
        Self {
            allow_gitignored,
            ignored_set: HashSet::new(),
            fallback_rules: rules,
            canonical_root: canonical_root.to_path_buf(),
        }
    }

    fn is_ignored(&self, rel_path: &str) -> bool {
        if self.allow_gitignored {
            return false;
        }
        if self.ignored_set.contains(rel_path) {
            return true;
        }
        if let Some(rules) = &self.fallback_rules {
            return eval_gitignore_rules(rules, rel_path);
        }
        if is_git_repo_root(&self.canonical_root)
            && let Some(set) = run_git_check_ignore(&self.canonical_root, &[rel_path.to_string()])
        {
            return set.contains(rel_path);
        }
        false
    }
}

fn is_git_repo_root(canonical_root: &Path) -> bool {
    if canonical_root.join(".git").exists() {
        return true;
    }
    if let Ok(out) = Command::new("git")
        .arg("-C")
        .arg(canonical_root)
        .args(["rev-parse", "--show-toplevel"])
        .output()
        && out.status.success()
        && let Ok(top) = std::str::from_utf8(&out.stdout)
        && let Ok(top_canon) = fs::canonicalize(top.trim())
    {
        return top_canon == canonical_root;
    }
    false
}

fn run_git_check_ignore(canonical_root: &Path, rel_paths: &[String]) -> Option<HashSet<String>> {
    let mut child = Command::new("git")
        .arg("-C")
        .arg(canonical_root)
        .args(["check-ignore", "--stdin", "-z"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .ok()?;

    if let Some(mut stdin) = child.stdin.take() {
        for p in rel_paths {
            if stdin.write_all(p.as_bytes()).is_err() || stdin.write_all(&[0u8]).is_err() {
                break;
            }
        }
    }
    let output = child.wait_with_output().ok()?;
    // git check-ignore exits 0 when matches found, 1 when none ignored, 128 on error.
    if !matches!(output.status.code(), Some(0) | Some(1)) {
        return None;
    }
    let mut set = HashSet::new();
    for item in output.stdout.split(|&b| b == 0) {
        if !item.is_empty()
            && let Ok(s) = std::str::from_utf8(item)
        {
            set.insert(s.trim_start_matches("./").to_string());
        }
    }
    Some(set)
}

fn load_gitignore_rules(canonical_root: &Path) -> Vec<(String, GitignoreRule)> {
    let mut rules = Vec::new();
    let walker = WalkDir::new(canonical_root)
        .follow_links(false)
        .sort_by_file_name()
        .into_iter()
        .filter_entry(|e| {
            let name = e.file_name().to_string_lossy();
            !(e.file_type().is_dir() && EXCLUDED_DIRS.contains(&name.as_ref()))
        });
    for entry in walker.flatten() {
        if entry.file_type().is_file()
            && entry.file_name() == ".gitignore"
            && let Ok(raw) = fs::read_to_string(entry.path())
        {
            let rel_dir = entry
                .path()
                .parent()
                .and_then(|p| p.strip_prefix(canonical_root).ok())
                .map(normalize_rel_posix)
                .unwrap_or_default();
            for line in raw.lines() {
                if let Some(rule) = parse_gitignore_line(line) {
                    rules.push((rel_dir.clone(), rule));
                }
            }
        }
    }
    rules
}

fn parse_gitignore_line(raw: &str) -> Option<GitignoreRule> {
    let trimmed = raw.trim_end_matches(['\r', '\n']);
    let trimmed = trimmed.trim();
    if trimmed.is_empty() || trimmed.starts_with('#') {
        return None;
    }
    let (negated, rest) = if let Some(r) = trimmed.strip_prefix('!') {
        (true, r)
    } else {
        (false, trimmed)
    };
    let dir_only = rest.ends_with('/');
    let rest = rest.trim_end_matches('/');
    if rest.is_empty() {
        return None;
    }
    let anchored = rest.contains('/');
    let pat = rest.trim_start_matches('/');
    let regex = glob_to_regex(pat).ok()?;
    let dir_prefix_regex = glob_to_regex(&format!("{pat}/**")).ok()?;
    Some(GitignoreRule {
        negated,
        dir_only,
        anchored,
        regex,
        dir_prefix_regex,
    })
}

fn eval_gitignore_rules(rules: &[(String, GitignoreRule)], rel_path: &str) -> bool {
    let mut ignored = false;
    for (base_dir, rule) in rules {
        let local_rel = if base_dir.is_empty() {
            rel_path
        } else if let Some(stripped) = rel_path.strip_prefix(&format!("{base_dir}/")) {
            stripped
        } else {
            continue;
        };

        let matched = if rule.anchored {
            if rule.dir_only {
                rule.dir_prefix_regex.is_match(local_rel)
            } else {
                rule.regex.is_match(local_rel) || rule.dir_prefix_regex.is_match(local_rel)
            }
        } else {
            // Unanchored patterns match any file name or directory segment.
            let parts: Vec<&str> = local_rel.split('/').collect();
            let dir_segments = parts.len().saturating_sub(1);
            let seg_match = parts[..dir_segments].iter().any(|s| rule.regex.is_match(s));
            let file_match = !rule.dir_only
                && parts
                    .last()
                    .is_some_and(|f| rule.regex.is_match(f));
            seg_match || file_match
        };

        if matched {
            ignored = !rule.negated;
        }
    }
    ignored
}

fn has_symlink_component_inside(canonical_root: &Path, candidate: &Path) -> bool {
    let Ok(rel) = candidate.strip_prefix(canonical_root) else {
        return true;
    };
    let mut cur = canonical_root.to_path_buf();
    for comp in rel.components() {
        cur.push(comp);
        if let Ok(meta) = fs::symlink_metadata(&cur)
            && meta.file_type().is_symlink()
        {
            return true;
        }
    }
    false
}

fn resolve_single_file(
    canonical_root: &Path,
    cwd: Option<&str>,
    raw_path: &str,
    settings: &EffectiveSettings,
    exclude_matcher: &ExcludeMatcher,
    gitignore: &GitignoreChecker,
) -> SingleFileStatus {
    let base_dir = match cwd.filter(|c| !c.trim().is_empty()) {
        Some(c) => {
            let p = Path::new(c);
            if p.is_absolute() {
                p.to_path_buf()
            } else {
                canonical_root.join(p)
            }
        }
        None => canonical_root.to_path_buf(),
    };
    let raw = Path::new(raw_path);
    let candidate = if raw.is_absolute() {
        raw.to_path_buf()
    } else {
        base_dir.join(raw)
    };

    let meta = match fs::symlink_metadata(&candidate) {
        Ok(m) => m,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            let rel_opt = normalize_absent_rel_path(canonical_root, &candidate);
            return SingleFileStatus::Absent(rel_opt);
        }
        Err(_) => return SingleFileStatus::Skipped { rel_path: None, reason: "stat_failed" },
    };

    if meta.file_type().is_symlink() {
        return SingleFileStatus::Skipped { rel_path: None, reason: "symlink" };
    }
    if !meta.is_file() {
        return SingleFileStatus::Skipped { rel_path: None, reason: "not_regular_file" };
    }

    let Ok(canon_file) = fs::canonicalize(&candidate) else {
        return SingleFileStatus::Skipped { rel_path: None, reason: "canonicalize_failed" };
    };
    if !canon_file.starts_with(canonical_root) {
        return SingleFileStatus::Skipped { rel_path: None, reason: "outside_workspace" };
    }
    let Ok(rel) = canon_file.strip_prefix(canonical_root) else {
        return SingleFileStatus::Skipped { rel_path: None, reason: "outside_workspace" };
    };
    let rel_path = normalize_rel_posix(rel);

    if is_hard_excluded_rel(&rel_path) {
        return SingleFileStatus::Skipped {
            rel_path: Some(rel_path),
            reason: "excluded",
        };
    }
    if exclude_matcher.is_excluded(&rel_path) {
        return SingleFileStatus::Skipped {
            rel_path: Some(rel_path),
            reason: "config_excluded",
        };
    }
    if gitignore.is_ignored(&rel_path) {
        return SingleFileStatus::Skipped {
            rel_path: Some(rel_path),
            reason: "gitignored",
        };
    }
    if meta.len() > settings.limits.max_file_bytes {
        return SingleFileStatus::Skipped {
            rel_path: Some(rel_path),
            reason: "too_large",
        };
    }

    let mtime_ns = meta
        .mtime()
        .saturating_mul(1_000_000_000)
        .saturating_add(meta.mtime_nsec());
    SingleFileStatus::Ready(CandidateDiskFile {
        rel_path,
        abs_path: canon_file,
        mtime_ns,
        byte_size: meta.len() as i64,
    })
}

fn normalize_absent_rel_path(canonical_root: &Path, candidate: &Path) -> Option<String> {
    if let Some(parent) = candidate.parent()
        && let Ok(canon_parent) = fs::canonicalize(parent)
        && canon_parent.starts_with(canonical_root)
        && let Some(name) = candidate.file_name()
        && let Ok(rel_parent) = canon_parent.strip_prefix(canonical_root)
    {
        return Some(normalize_rel_posix(&rel_parent.join(name)));
    }
    candidate
        .strip_prefix(canonical_root)
        .ok()
        .map(normalize_rel_posix)
}

fn build_workspace_index_plan(
    canonical_root: &Path,
    settings: &EffectiveSettings,
    paths: Option<&[String]>,
    force: bool,
    is_subset: bool,
    cached_files: &BTreeMap<String, CachedFileMeta>,
) -> Result<(WorkspaceIndexPlan, String)> {
    let exclude_matcher = ExcludeMatcher::compile(settings)?;
    let mut raw_candidates: Vec<CandidateDiskFile> = Vec::new();
    let mut seen_rel: BTreeSet<String> = BTreeSet::new();
    let mut subset_prefixes: Vec<String> = Vec::new();

    if is_subset {
        for raw_p in paths.unwrap_or(&[]) {
            let trimmed = raw_p.trim();
            if trimmed.is_empty() {
                continue;
            }
            let p = Path::new(trimmed);
            let joined = if p.is_absolute() {
                p.to_path_buf()
            } else {
                canonical_root.join(p)
            };
            if !joined.exists() {
                if let Some(rel) = normalize_absent_rel_path(canonical_root, &joined) {
                    subset_prefixes.push(rel);
                }
                continue;
            }
            let Ok(canon_target) = fs::canonicalize(&joined) else {
                continue;
            };
            if !canon_target.starts_with(canonical_root) {
                continue;
            }
            if has_symlink_component_inside(canonical_root, &canon_target) {
                continue;
            }
            if let Ok(rel) = canon_target.strip_prefix(canonical_root) {
                let rel_str = normalize_rel_posix(rel);
                if !rel_str.is_empty() {
                    subset_prefixes.push(rel_str);
                }
            }
            collect_walk_candidates(
                canonical_root,
                &canon_target,
                settings.limits.max_file_bytes,
                &exclude_matcher,
                &mut raw_candidates,
                &mut seen_rel,
            );
        }
    } else {
        collect_walk_candidates(
            canonical_root,
            canonical_root,
            settings.limits.max_file_bytes,
            &exclude_matcher,
            &mut raw_candidates,
            &mut seen_rel,
        );
    }

    let rel_list: Vec<String> = raw_candidates.iter().map(|c| c.rel_path.clone()).collect();
    let gitignore =
        GitignoreChecker::for_batch(canonical_root, settings.files.allow_gitignored, &rel_list);

    let candidates: Vec<CandidateDiskFile> = raw_candidates
        .into_iter()
        .filter(|c| !gitignore.is_ignored(&c.rel_path))
        .collect();
    let surviving_rel: HashSet<String> =
        candidates.iter().map(|c| c.rel_path.clone()).collect();

    let mut updates: Vec<PreparedFileUpdate> = Vec::new();
    let mut to_extract: Vec<(CandidateDiskFile, String, Vec<ExtractedComponent>)> = Vec::new();
    let mut skipped_files = 0usize;

    for cand in candidates {
        if !force
            && let Some(prev) = cached_files.get(&cand.rel_path)
            && prev.mtime_ns == cand.mtime_ns
            && prev.byte_size == cand.byte_size
        {
            skipped_files += 1;
            continue;
        }

        let Ok(bytes) = fs::read(&cand.abs_path) else {
            continue;
        };
        if bytes.len() as u64 > settings.limits.max_file_bytes || is_binary_bytes(&bytes) {
            continue;
        }
        let file_sha = sha256_hex(&bytes);

        if !force
            && let Some(prev) = cached_files.get(&cand.rel_path)
            && prev.file_sha256 == file_sha
        {
            skipped_files += 1;
            updates.push(PreparedFileUpdate {
                file_path: cand.rel_path,
                file_sha256: file_sha,
                mtime_ns: cand.mtime_ns,
                byte_size: cand.byte_size,
                components: None,
            });
            continue;
        }

        let content = String::from_utf8_lossy(&bytes);
        let extracted = extract_components(&cand.rel_path, &content);
        to_extract.push((cand, file_sha, extracted));
    }

    let indexed_files = to_extract.len();
    let (embedded_batches, used_embedder) = if to_extract.is_empty() {
        (Vec::new(), settings.index.embedder.kind.clone())
    } else {
        let mut all_inputs: Vec<EmbedComponentInput<'_>> = Vec::new();
        let mut counts: Vec<usize> = Vec::with_capacity(to_extract.len());
        for (cand, _, extracted) in &to_extract {
            counts.push(extracted.len());
            for comp in extracted {
                all_inputs.push(EmbedComponentInput {
                    file_path: &cand.rel_path,
                    kind: &comp.kind,
                    symbol_name: &comp.symbol_name,
                    signature: &comp.signature,
                    imports: &comp.imports,
                    summary: &comp.summary,
                });
            }
        }
        let (vecs, used) = embed_component_inputs(&all_inputs, &settings.index)?;
        let mut grouped = Vec::with_capacity(counts.len());
        let mut offset = 0usize;
        for c in counts {
            grouped.push(vecs[offset..offset + c].to_vec());
            offset += c;
        }
        (grouped, used)
    };

    for ((cand, file_sha, extracted), vecs) in to_extract.into_iter().zip(embedded_batches) {
        let mut rows = Vec::with_capacity(extracted.len());
        let mut seen_ids = HashSet::new();
        for (comp, emb) in extracted.into_iter().zip(vecs) {
            let component_id = make_component_id(
                &cand.rel_path,
                &comp.kind,
                &comp.symbol_name,
                comp.line_start,
            );
            if !seen_ids.insert(component_id.clone()) {
                continue;
            }
            let imports_json = serde_json::to_string(&comp.imports)?;
            rows.push(PreparedComponentRow {
                component_id,
                file_path: cand.rel_path.clone(),
                file_sha256: file_sha.clone(),
                kind: comp.kind,
                symbol_name: comp.symbol_name,
                signature: comp.signature,
                imports_json,
                summary: comp.summary,
                line_start: comp.line_start,
                line_end: comp.line_end,
                embedding: emb,
            });
        }
        updates.push(PreparedFileUpdate {
            file_path: cand.rel_path,
            file_sha256: file_sha,
            mtime_ns: cand.mtime_ns,
            byte_size: cand.byte_size,
            components: Some(rows),
        });
    }

    let mut removed: Vec<String> = Vec::new();
    if is_subset {
        for existing in cached_files.keys() {
            let targeted = subset_prefixes.iter().any(|pref| {
                existing == pref || existing.starts_with(&format!("{pref}/"))
            });
            if targeted && !surviving_rel.contains(existing) {
                removed.push(existing.clone());
            }
        }
    } else {
        for existing in cached_files.keys() {
            if !surviving_rel.contains(existing) {
                removed.push(existing.clone());
            }
        }
    }

    let removed_files = removed.len();
    Ok((
        WorkspaceIndexPlan {
            updates,
            removed,
            indexed_files,
            skipped_files,
            removed_files,
        },
        used_embedder,
    ))
}

fn collect_walk_candidates(
    canonical_root: &Path,
    start_path: &Path,
    max_file_bytes: u64,
    exclude_matcher: &ExcludeMatcher,
    out: &mut Vec<CandidateDiskFile>,
    seen_rel: &mut BTreeSet<String>,
) {
    let walker = WalkDir::new(start_path)
        .follow_links(false)
        .sort_by_file_name()
        .into_iter()
        .filter_entry(|entry| {
            if entry.file_type().is_symlink() {
                return false;
            }
            if entry.depth() > 0 && entry.file_type().is_dir() {
                let name = entry.file_name().to_string_lossy();
                if EXCLUDED_DIRS.contains(&name.as_ref()) {
                    return false;
                }
                if let Ok(rel) = entry.path().strip_prefix(canonical_root) {
                    let rel_str = normalize_rel_posix(rel);
                    if !rel_str.is_empty() && exclude_matcher.is_excluded(&rel_str) {
                        return false;
                    }
                }
            }
            true
        });

    for entry in walker.flatten() {
        if entry.file_type().is_symlink() || !entry.file_type().is_file() {
            continue;
        }
        let Ok(canon_file) = fs::canonicalize(entry.path()) else {
            continue;
        };
        if !canon_file.starts_with(canonical_root) {
            continue;
        }
        let Ok(rel) = canon_file.strip_prefix(canonical_root) else {
            continue;
        };
        let rel_path = normalize_rel_posix(rel);
        if is_hard_excluded_rel(&rel_path) || exclude_matcher.is_excluded(&rel_path) {
            continue;
        }
        let Ok(meta) = entry.metadata() else {
            continue;
        };
        if meta.len() > max_file_bytes {
            continue;
        }
        if !seen_rel.insert(rel_path.clone()) {
            continue;
        }
        let mtime_ns = meta
            .mtime()
            .saturating_mul(1_000_000_000)
            .saturating_add(meta.mtime_nsec());
        out.push(CandidateDiskFile {
            rel_path,
            abs_path: canon_file,
            mtime_ns,
            byte_size: meta.len() as i64,
        });
    }
}

// =========================================================================
// DuckDB Persistence & Lineage Join
// =========================================================================

fn ensure_components_dim(conn: &mut Connection, target_dim: usize) -> Result<bool> {
    let cur_type: Option<String> = conn
        .query_row(
            "SELECT data_type FROM duckdb_columns()
             WHERE table_name = 'components' AND column_name = 'embedding'
             LIMIT 1",
            [],
            |r| r.get(0),
        )
        .optional()
        .map_err(map_duckdb_err)?;

    let expected_type = format!("FLOAT[{target_dim}]");
    if cur_type.as_deref() == Some(expected_type.as_str()) {
        return Ok(false);
    }

    let sql = format!(
        "DROP TABLE IF EXISTS components;
         CREATE TABLE components (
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
             embedding FLOAT[{target_dim}] NOT NULL,
             indexed_at BIGINT NOT NULL,
             PRIMARY KEY (workspace, component_id)
         );
         CREATE INDEX IF NOT EXISTS idx_components_ws_file ON components (workspace, file_path);
         DELETE FROM component_files;
         DELETE FROM component_index_meta;"
    );
    conn.execute_batch(&sql).map_err(map_duckdb_err)?;
    Ok(true)
}

fn load_index_meta(conn: &Connection, ws: &str) -> Result<Option<(String, i32)>> {
    conn.query_row(
        "SELECT embedder, embed_dim FROM component_index_meta WHERE workspace = ?",
        params![ws],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )
    .optional()
    .map_err(map_duckdb_err)
}

fn load_cached_files(conn: &Connection, ws: &str) -> Result<BTreeMap<String, CachedFileMeta>> {
    let mut stmt = conn
        .prepare(
            "SELECT file_path, file_sha256, mtime_ns, byte_size
             FROM component_files
             WHERE workspace = ?",
        )
        .map_err(map_duckdb_err)?;
    let mut rows = stmt.query(params![ws]).map_err(map_duckdb_err)?;
    let mut out = BTreeMap::new();
    while let Some(row) = rows.next().map_err(map_duckdb_err)? {
        let path: String = row.get(0).map_err(map_duckdb_err)?;
        out.insert(
            path,
            CachedFileMeta {
                file_sha256: row.get(1).map_err(map_duckdb_err)?,
                mtime_ns: row.get(2).map_err(map_duckdb_err)?,
                byte_size: row.get(3).map_err(map_duckdb_err)?,
            },
        );
    }
    Ok(out)
}

fn load_single_cached_sha(conn: &Connection, ws: &str, file_path: &str) -> Result<Option<String>> {
    conn.query_row(
        "SELECT file_sha256 FROM component_files WHERE workspace = ? AND file_path = ?",
        params![ws, file_path],
        |r| r.get(0),
    )
    .optional()
    .map_err(map_duckdb_err)
}

fn update_cached_file_stat(
    conn: &mut Connection,
    ws: &str,
    file_path: &str,
    mtime_ns: i64,
    byte_size: i64,
    indexed_at: i64,
) -> Result<()> {
    conn.execute(
        "UPDATE component_files
         SET mtime_ns = ?, byte_size = ?, indexed_at = ?
         WHERE workspace = ? AND file_path = ?",
        params![mtime_ns, byte_size, indexed_at, ws, file_path],
    )
    .map_err(map_duckdb_err)?;
    Ok(())
}

fn count_workspace_components(conn: &Connection, ws: &str) -> Result<usize> {
    let n: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM components WHERE workspace = ?",
            params![ws],
            |r| r.get(0),
        )
        .map_err(map_duckdb_err)?;
    Ok(n.max(0) as usize)
}

fn remove_single_file(
    conn: &mut Connection,
    ws: &str,
    rel_path: &str,
    pre_ticket: Option<i64>,
    now_epoch: i64,
) -> Result<bool> {
    let tx = conn.transaction().map_err(map_duckdb_err)?;
    let deleted_files = tx
        .execute(
            "DELETE FROM component_files WHERE workspace = ? AND file_path = ?",
            params![ws, rel_path],
        )
        .map_err(map_duckdb_err)?;
    let deleted_comps = tx
        .execute(
            "DELETE FROM components WHERE workspace = ? AND file_path = ?",
            params![ws, rel_path],
        )
        .map_err(map_duckdb_err)?;
    sync_tracked_file_node_tx(&tx, ws, rel_path, "absent", pre_ticket, now_epoch)?;
    tx.commit().map_err(map_duckdb_err)?;
    Ok(deleted_files > 0 || deleted_comps > 0)
}

#[allow(clippy::too_many_arguments)]
fn apply_index_plan(
    conn: &mut Connection,
    ws: &str,
    target_dim: usize,
    used_embedder: &str,
    now_epoch: i64,
    is_subset: bool,
    clear_workspace: bool,
    plan: &WorkspaceIndexPlan,
    pre_ticket: Option<i64>,
    _canonical_root: &Path,
) -> Result<usize> {
    let tx = conn.transaction().map_err(map_duckdb_err)?;

    if clear_workspace && !is_subset {
        tx.execute("DELETE FROM components WHERE workspace = ?", params![ws])
            .map_err(map_duckdb_err)?;
        tx.execute(
            "DELETE FROM component_files WHERE workspace = ?",
            params![ws],
        )
        .map_err(map_duckdb_err)?;
    }

    for del_path in &plan.removed {
        tx.execute(
            "DELETE FROM components WHERE workspace = ? AND file_path = ?",
            params![ws, del_path],
        )
        .map_err(map_duckdb_err)?;
        tx.execute(
            "DELETE FROM component_files WHERE workspace = ? AND file_path = ?",
            params![ws, del_path],
        )
        .map_err(map_duckdb_err)?;
        sync_tracked_file_node_tx(&tx, ws, del_path, "absent", pre_ticket, now_epoch)?;
    }

    for upd in &plan.updates {
        if let Some(rows) = &upd.components {
            tx.execute(
                "DELETE FROM components WHERE workspace = ? AND file_path = ?",
                params![ws, upd.file_path],
            )
            .map_err(map_duckdb_err)?;

            for row in rows {
                let emb_arr = vec_to_duck_array(&row.embedding);
                tx.execute(
                    "INSERT INTO components
                     (workspace, component_id, file_path, file_sha256, kind, symbol_name,
                      signature, imports_json, summary, line_start, line_end, embedding, indexed_at)
                     VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                     ON CONFLICT (workspace, component_id)
                     DO UPDATE SET file_sha256 = excluded.file_sha256,
                                   signature = excluded.signature,
                                   imports_json = excluded.imports_json,
                                   summary = excluded.summary,
                                   line_end = excluded.line_end,
                                   embedding = excluded.embedding,
                                   indexed_at = excluded.indexed_at",
                    params![
                        ws,
                        row.component_id,
                        row.file_path,
                        row.file_sha256,
                        row.kind,
                        row.symbol_name,
                        row.signature,
                        row.imports_json,
                        row.summary,
                        row.line_start,
                        row.line_end,
                        emb_arr,
                        now_epoch,
                    ],
                )
                .map_err(map_duckdb_err)?;
            }

            sync_tracked_file_node_tx(
                &tx,
                ws,
                &upd.file_path,
                &upd.file_sha256,
                pre_ticket,
                now_epoch,
            )?;
        }

        tx.execute(
            "INSERT INTO component_files
             (workspace, file_path, file_sha256, mtime_ns, byte_size, indexed_at)
             VALUES (?, ?, ?, ?, ?, ?)
             ON CONFLICT (workspace, file_path)
             DO UPDATE SET file_sha256 = excluded.file_sha256,
                           mtime_ns = excluded.mtime_ns,
                           byte_size = excluded.byte_size,
                           indexed_at = excluded.indexed_at",
            params![
                ws,
                upd.file_path,
                upd.file_sha256,
                upd.mtime_ns,
                upd.byte_size,
                now_epoch,
            ],
        )
        .map_err(map_duckdb_err)?;
    }

    tx.execute(
        "INSERT INTO component_index_meta (workspace, embedder, embed_dim, last_scan_at)
         VALUES (?, ?, ?, ?)
         ON CONFLICT (workspace)
         DO UPDATE SET embedder = excluded.embedder,
                       embed_dim = excluded.embed_dim,
                       last_scan_at = excluded.last_scan_at",
        params![ws, used_embedder, target_dim as i32, now_epoch],
    )
    .map_err(map_duckdb_err)?;

    let total: i64 = tx
        .query_row(
            "SELECT COUNT(*) FROM components WHERE workspace = ?",
            params![ws],
            |r| r.get(0),
        )
        .map_err(map_duckdb_err)?;

    tx.commit().map_err(map_duckdb_err)?;
    Ok(total.max(0) as usize)
}

/// If an indexed repository file is already tracked in `nodes_now` with a cryptographic SHA-256
/// fingerprint (from an earlier `read` / `observe`) and its content changed on disk, update
/// `nodes_now` (preserving ticket monotonicity and never touching `session_reads`) so lineage
/// claim badges (`fresh` -> `stale`) and gate checks stay accurate after external edits.
fn sync_tracked_file_node_tx(
    tx: &duckdb::Transaction<'_>,
    ws: &str,
    rel_path: &str,
    new_fp: &str,
    pre_ticket: Option<i64>,
    now_epoch: i64,
) -> Result<()> {
    let node_id = file_source_node_id(rel_path)?;
    let existing: Option<(i64, String)> = tx
        .query_row(
            "SELECT applied_seq, fingerprint FROM nodes_now WHERE workspace = ? AND node_id = ?",
            params![ws, node_id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()
        .map_err(map_duckdb_err)?;

    let Some((applied_seq, cur_fp)) = existing else {
        return Ok(());
    };
    if cur_fp == new_fp {
        return Ok(());
    }
    if cur_fp != "absent" && !is_sha256_hex(&cur_fp) {
        return Ok(());
    }
    if let Some(ticket) = pre_ticket
        && ticket <= applied_seq
    {
        return Ok(());
    }

    let next_seq: i64 = tx
        .query_row(
            "INSERT INTO meta (workspace, seq) VALUES (?, 1)
             ON CONFLICT (workspace) DO UPDATE SET seq = meta.seq + 1
             RETURNING seq",
            params![ws],
            |r| r.get(0),
        )
        .map_err(map_duckdb_err)?;

    tx.execute(
        "INSERT INTO nodes_now (workspace, node_id, applied_seq, fingerprint, updated_at)
         VALUES (?, ?, ?, ?, ?)
         ON CONFLICT (workspace, node_id)
         DO UPDATE SET applied_seq = excluded.applied_seq,
                       fingerprint = excluded.fingerprint,
                       updated_at = excluded.updated_at",
        params![ws, node_id, next_seq, new_fp, now_epoch],
    )
    .map_err(map_duckdb_err)?;

    let ev_seq: i64 = tx
        .query_row(
            "INSERT INTO meta (workspace, seq) VALUES (?, 1)
             ON CONFLICT (workspace) DO UPDATE SET seq = meta.seq + 1
             RETURNING seq",
            params![ws],
            |r| r.get(0),
        )
        .map_err(map_duckdb_err)?;
    tx.execute(
        "INSERT INTO events (workspace, event_seq, ev, node_id, detail, created_at)
         VALUES (?, ?, 'changed', ?, NULL, ?)",
        params![ws, ev_seq, node_id, now_epoch],
    )
    .map_err(map_duckdb_err)?;

    let _ = ObserveStatus::Changed;
    Ok(())
}

fn is_sha256_hex(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

pub fn file_locator_json(rel_path: &str) -> Result<String> {
    let encoded = serde_json::to_string(rel_path)?;
    Ok(format!(r#"{{"kind":"file","path":{encoded}}}"#))
}

pub fn file_source_node_id(rel_path: &str) -> Result<String> {
    Ok(source_node_id(&file_locator_json(rel_path)?))
}

fn query_components(
    conn: &Connection,
    ws: &str,
    index_cfg: &IndexConfig,
    query: &str,
    kind: Option<&str>,
    path_prefix: Option<&str>,
    limit: usize,
) -> Result<Vec<ComponentSearchHit>> {
    let (query_vec, _) = embed_query_text(query, index_cfg)?;
    query_components_with_vec(
        conn,
        ws,
        index_cfg.dim,
        &query_vec,
        query,
        kind,
        path_prefix,
        limit,
    )
}

#[allow(clippy::too_many_arguments)]
fn query_components_with_vec(
    conn: &Connection,
    ws: &str,
    dim: usize,
    query_vec: &[f32],
    query: &str,
    kind: Option<&str>,
    path_prefix: Option<&str>,
    limit: usize,
) -> Result<Vec<ComponentSearchHit>> {
    let q_lower = query.trim().to_ascii_lowercase();
    let tokens: Vec<String> = q_lower
        .split(|c: char| !c.is_alphanumeric() && c != '_')
        .filter(|t| !t.is_empty())
        .map(str::to_string)
        .take(6)
        .collect();

    let mut sql_params: Vec<DuckValue> = Vec::new();

    // Cosine similarity param (repeated for the 4 CASE branches in SQL)
    let vec_arr = vec_to_duck_array(query_vec);
    for _ in 0..4 {
        sql_params.push(vec_arr.clone());
    }

    // Build lex_score SQL expression safely with bound parameters
    let full_lex_expr = "CASE
        WHEN ? = '' THEN 0.0
        WHEN LOWER(symbol_name) = ? THEN 1.0
        WHEN strpos(LOWER(symbol_name), ?) > 0 THEN 0.55
        WHEN strpos(LOWER(file_path), ?) > 0 THEN 0.45
        WHEN strpos(LOWER(signature), ?) > 0
          OR strpos(LOWER(summary), ?) > 0
          OR strpos(LOWER(imports_json), ?) > 0 THEN 0.25
        ELSE 0.0
    END";
    for _ in 0..7 {
        sql_params.push(DuckValue::Text(q_lower.clone()));
    }

    let lex_expr = if tokens.len() > 1 {
        let mut parts = Vec::with_capacity(tokens.len());
        for tok in &tokens {
            parts.push(
                "(CASE
                    WHEN LOWER(symbol_name) = ? OR strpos(LOWER(symbol_name), ?) > 0 THEN 0.55
                    WHEN strpos(LOWER(file_path), ?) > 0 THEN 0.45
                    WHEN strpos(LOWER(signature), ?) > 0
                      OR strpos(LOWER(summary), ?) > 0
                      OR strpos(LOWER(imports_json), ?) > 0 THEN 0.25
                    ELSE 0.0
                END)",
            );
            for _ in 0..6 {
                sql_params.push(DuckValue::Text(tok.clone()));
            }
        }
        let denom = tokens.len() as f64;
        format!("GREATEST({full_lex_expr}, ({}) / {denom:.1})", parts.join(" + "))
    } else {
        full_lex_expr.to_string()
    };

    let mut filters = String::from("WHERE workspace = ?");
    sql_params.push(DuckValue::Text(ws.to_string()));

    if let Some(k) = kind.map(str::trim).filter(|k| !k.is_empty()) {
        filters.push_str(" AND LOWER(kind) = LOWER(?)");
        sql_params.push(DuckValue::Text(k.to_string()));
    }
    if let Some(p) = path_prefix
        .map(|s| s.trim().replace('\\', "/"))
        .map(|s| s.trim_start_matches("./").trim_start_matches('/').to_string())
        .filter(|s| !s.is_empty())
    {
        filters.push_str(" AND starts_with(file_path, ?)");
        sql_params.push(DuckValue::Text(p));
    }

    sql_params.push(DuckValue::BigInt(limit as i64));

    let sql = format!(
        "WITH scored AS (
            SELECT
                component_id,
                file_path,
                file_sha256,
                kind,
                symbol_name,
                signature,
                imports_json,
                summary,
                line_start,
                line_end,
                (CASE
                    WHEN isnan(array_cosine_similarity(embedding, ?::FLOAT[{dim}]))
                      OR array_cosine_similarity(embedding, ?::FLOAT[{dim}]) IS NULL
                      OR array_cosine_similarity(embedding, ?::FLOAT[{dim}]) < 0.0 THEN 0.0
                    ELSE array_cosine_similarity(embedding, ?::FLOAT[{dim}])
                END) AS cos_sim,
                ({lex_expr}) AS lex_score
            FROM components
            {filters}
        )
        SELECT
            component_id,
            file_path,
            file_sha256,
            kind,
            symbol_name,
            signature,
            imports_json,
            summary,
            line_start,
            line_end,
            (0.65 * cos_sim + 0.35 * lex_score) AS score
        FROM scored
        ORDER BY score DESC, file_path ASC, line_start ASC
        LIMIT ?"
    );

    let mut stmt = conn.prepare(&sql).map_err(map_duckdb_err)?;
    let mut rows = stmt
        .query(params_from_iter(sql_params))
        .map_err(map_duckdb_err)?;

    let mut hits = Vec::new();
    while let Some(row) = rows.next().map_err(map_duckdb_err)? {
        let imports_raw: String = row.get(6).map_err(map_duckdb_err)?;
        let imports: Vec<String> = serde_json::from_str(&imports_raw).unwrap_or_default();
        let raw_score: f64 = row.get(10).map_err(map_duckdb_err)?;
        let score = if raw_score.is_finite() {
            raw_score.max(0.0)
        } else {
            0.0
        };
        hits.push(ComponentSearchHit {
            component_id: row.get(0).map_err(map_duckdb_err)?,
            file_path: row.get(1).map_err(map_duckdb_err)?,
            file_sha256: row.get(2).map_err(map_duckdb_err)?,
            kind: row.get(3).map_err(map_duckdb_err)?,
            symbol_name: row.get(4).map_err(map_duckdb_err)?,
            signature: row.get(5).map_err(map_duckdb_err)?,
            imports,
            summary: row.get(7).map_err(map_duckdb_err)?,
            line_start: row.get(8).map_err(map_duckdb_err)?,
            line_end: row.get(9).map_err(map_duckdb_err)?,
            score,
            claims: ClaimBadgeCounts::default(),
        });
    }

    if !hits.is_empty() {
        let badges = compute_claim_badges_for_hits(conn, ws, &hits, now_epoch_s())?;
        for hit in &mut hits {
            if let Some(counts) = badges.get(&hit.file_path) {
                hit.claims = *counts;
            }
        }
    }

    Ok(hits)
}

/// Joins `claim_basis` + `claims` + `nodes_now` via canonical file `source_node_id` without
/// ever querying `claims.claim_text`.
fn compute_claim_badges_for_hits(
    conn: &Connection,
    ws: &str,
    hits: &[ComponentSearchHit],
    now_epoch: i64,
) -> Result<HashMap<String, ClaimBadgeCounts>> {
    let mut node_to_paths: HashMap<String, Vec<String>> = HashMap::new();
    let mut unique_nodes: Vec<String> = Vec::new();
    for hit in hits {
        let node_id = file_source_node_id(&hit.file_path)?;
        let paths = node_to_paths.entry(node_id.clone()).or_default();
        if paths.is_empty() {
            unique_nodes.push(node_id);
        }
        if !paths.contains(&hit.file_path) {
            paths.push(hit.file_path.clone());
        }
    }
    if unique_nodes.is_empty() {
        return Ok(HashMap::new());
    }

    let node_ph = vec!["?"; unique_nodes.len()].join(", ");
    let link_sql = format!(
        "SELECT DISTINCT cb.node_id, c.claim_id
         FROM claim_basis cb
         JOIN claims c
           ON c.workspace = cb.workspace AND c.claim_id = cb.claim_id
         LEFT JOIN nodes_now self_nn
           ON self_nn.workspace = c.workspace AND self_nn.node_id = ('c:' || c.claim_id)
         WHERE cb.workspace = ?
           AND cb.node_id IN ({node_ph})
           AND c.expires_at > ?
           AND COALESCE(self_nn.fingerprint, 'live') <> 'dead'"
    );
    let mut link_params: Vec<DuckValue> = Vec::with_capacity(2 + unique_nodes.len());
    link_params.push(DuckValue::Text(ws.to_string()));
    for n in &unique_nodes {
        link_params.push(DuckValue::Text(n.clone()));
    }
    link_params.push(DuckValue::BigInt(now_epoch));

    let mut stmt = conn.prepare(&link_sql).map_err(map_duckdb_err)?;
    let mut rows = stmt
        .query(params_from_iter(link_params))
        .map_err(map_duckdb_err)?;

    let mut node_claims: HashMap<String, Vec<String>> = HashMap::new();
    let mut unique_claim_ids: BTreeSet<String> = BTreeSet::new();
    while let Some(row) = rows.next().map_err(map_duckdb_err)? {
        let nid: String = row.get(0).map_err(map_duckdb_err)?;
        let cid: String = row.get(1).map_err(map_duckdb_err)?;
        unique_claim_ids.insert(cid.clone());
        node_claims.entry(nid).or_default().push(cid);
    }
    if unique_claim_ids.is_empty() {
        return Ok(HashMap::new());
    }

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum BadgeKind {
        Fresh,
        Suspect,
        Stale,
    }

    let claim_list: Vec<String> = unique_claim_ids.into_iter().collect();
    let claim_ph = vec!["?"; claim_list.len()].join(", ");
    let eval_sql = format!(
        "SELECT cb.claim_id, cb.node_id, cb.fingerprint, cb.declared, nn.fingerprint
         FROM claim_basis cb
         LEFT JOIN nodes_now nn
           ON nn.workspace = cb.workspace AND nn.node_id = cb.node_id
         WHERE cb.workspace = ?
           AND cb.claim_id IN ({claim_ph})"
    );
    let mut eval_params: Vec<DuckValue> = Vec::with_capacity(1 + claim_list.len());
    eval_params.push(DuckValue::Text(ws.to_string()));
    for cid in &claim_list {
        eval_params.push(DuckValue::Text(cid.clone()));
    }

    let mut claim_states: HashMap<String, BadgeKind> = claim_list
        .iter()
        .map(|cid| (cid.clone(), BadgeKind::Fresh))
        .collect();
    let mut eval_stmt = conn.prepare(&eval_sql).map_err(map_duckdb_err)?;
    let mut eval_rows = eval_stmt
        .query(params_from_iter(eval_params))
        .map_err(map_duckdb_err)?;

    while let Some(row) = eval_rows.next().map_err(map_duckdb_err)? {
        let cid: String = row.get(0).map_err(map_duckdb_err)?;
        let b_node: String = row.get(1).map_err(map_duckdb_err)?;
        let expected_fp: String = row.get(2).map_err(map_duckdb_err)?;
        let declared: bool = row.get(3).map_err(map_duckdb_err)?;
        let current_fp: Option<String> = row.get(4).map_err(map_duckdb_err)?;

        let effective_cur = match current_fp.as_deref() {
            Some(fp) => Some(fp),
            None if b_node.starts_with("s:") => Some("?"),
            None => None,
        };
        if let Some(cur) = effective_cur
            && cur != expected_fp
            && let Some(st) = claim_states.get_mut(&cid)
        {
            if declared {
                *st = BadgeKind::Stale;
            } else if *st == BadgeKind::Fresh {
                *st = BadgeKind::Suspect;
            }
        }
    }

    let mut out: HashMap<String, ClaimBadgeCounts> = HashMap::new();
    for (nid, cids) in node_claims {
        let mut counts = ClaimBadgeCounts::default();
        for cid in cids {
            counts.claim_count += 1;
            match claim_states.get(&cid).copied().unwrap_or(BadgeKind::Fresh) {
                BadgeKind::Fresh => counts.fresh += 1,
                BadgeKind::Stale => counts.stale += 1,
                BadgeKind::Suspect => counts.suspect += 1,
            }
        }
        if let Some(paths) = node_to_paths.get(&nid) {
            for p in paths {
                out.insert(p.clone(), counts);
            }
        }
    }

    Ok(out)
}

fn vec_to_duck_array(vec: &[f32]) -> DuckValue {
    DuckValue::Array(vec.iter().map(|&f| DuckValue::Float(f)).collect())
}

fn map_duckdb_err(e: duckdb::Error) -> ContextLoomError {
    ContextLoomError::Store(e.to_string())
}

// =========================================================================
// Deterministic Offline `builtin-hash-v1` + Optional HTTP Embedder
// =========================================================================

pub struct EmbedComponentInput<'a> {
    pub file_path: &'a str,
    pub kind: &'a str,
    pub symbol_name: &'a str,
    pub signature: &'a str,
    pub imports: &'a [String],
    pub summary: &'a str,
}

pub fn make_component_id(file_path: &str, kind: &str, symbol_name: &str, line_start: i32) -> String {
    let raw = format!("{file_path}:{kind}:{symbol_name}:{line_start}");
    sha256_hex(raw.as_bytes())[..32].to_string()
}

pub fn embed_builtin_text(text: &str, dim: usize) -> Vec<f32> {
    let dim = dim.max(1);
    let mut acc = vec![0.0f64; dim];
    accumulate_field_features(&mut acc, text, 1.0, false);
    normalize_embedding(&acc, dim)
}

pub fn embed_builtin_component(
    file_path: &str,
    kind: &str,
    symbol_name: &str,
    signature: &str,
    imports: &[String],
    summary: &str,
    dim: usize,
) -> Vec<f32> {
    let dim = dim.max(1);
    let mut acc = vec![0.0f64; dim];
    accumulate_field_features(&mut acc, symbol_name, 3.0, false);
    accumulate_field_features(&mut acc, file_path, 2.0, true);
    accumulate_field_features(&mut acc, signature, 1.5, false);
    if !imports.is_empty() {
        let joined = imports.join(" ");
        accumulate_field_features(&mut acc, &joined, 1.5, true);
    }
    accumulate_field_features(&mut acc, kind, 1.0, false);
    accumulate_field_features(&mut acc, summary, 1.0, false);
    normalize_embedding(&acc, dim)
}

fn prepare_component_rows(
    file_path: &str,
    file_sha256: &str,
    extracted: &[ExtractedComponent],
    index_cfg: &IndexConfig,
) -> Result<(Vec<PreparedComponentRow>, String)> {
    let inputs: Vec<EmbedComponentInput<'_>> = extracted
        .iter()
        .map(|c| EmbedComponentInput {
            file_path,
            kind: &c.kind,
            symbol_name: &c.symbol_name,
            signature: &c.signature,
            imports: &c.imports,
            summary: &c.summary,
        })
        .collect();
    let (vecs, used_embedder) = embed_component_inputs(&inputs, index_cfg)?;
    let mut out = Vec::with_capacity(extracted.len());
    let mut seen_ids = HashSet::new();
    for (comp, emb) in extracted.iter().zip(vecs) {
        let cid = make_component_id(file_path, &comp.kind, &comp.symbol_name, comp.line_start);
        if !seen_ids.insert(cid.clone()) {
            continue;
        }
        out.push(PreparedComponentRow {
            component_id: cid,
            file_path: file_path.to_string(),
            file_sha256: file_sha256.to_string(),
            kind: comp.kind.clone(),
            symbol_name: comp.symbol_name.clone(),
            signature: comp.signature.clone(),
            imports_json: serde_json::to_string(&comp.imports)?,
            summary: comp.summary.clone(),
            line_start: comp.line_start,
            line_end: comp.line_end,
            embedding: emb,
        });
    }
    Ok((out, used_embedder))
}

fn embed_query_text(query: &str, index_cfg: &IndexConfig) -> Result<(Vec<f32>, String)> {
    let dim = index_cfg.dim.max(1);
    if index_cfg.embedder.kind == "http" {
        let text = if query.trim().is_empty() {
            " "
        } else {
            query
        };
        match call_http_embeddings(&index_cfg.embedder, &[text.to_string()], dim) {
            Ok(mut vecs) if !vecs.is_empty() => {
                return Ok((vecs.remove(0), "http".to_string()));
            }
            Ok(_) if index_cfg.embedder.fallback_to_builtin => {}
            Err(_) if index_cfg.embedder.fallback_to_builtin => {}
            Ok(_) => {
                return Err(ContextLoomError::Source(
                    "http embedder returned empty embedding list".to_string(),
                ));
            }
            Err(e) => return Err(e),
        }
    }
    Ok((
        embed_builtin_text(query, dim),
        DEFAULT_EMBEDDER_NAME.to_string(),
    ))
}

fn embed_component_inputs(
    inputs: &[EmbedComponentInput<'_>],
    index_cfg: &IndexConfig,
) -> Result<(Vec<Vec<f32>>, String)> {
    let dim = index_cfg.dim.max(1);
    if inputs.is_empty() {
        return Ok((Vec::new(), index_cfg.embedder.kind.clone()));
    }

    if index_cfg.embedder.kind == "http" {
        let texts: Vec<String> = inputs
            .iter()
            .map(|c| {
                format!(
                    "{} {} {}\n{}\n{}\n{}",
                    c.kind,
                    c.symbol_name,
                    c.file_path,
                    c.signature,
                    c.imports.join(" "),
                    c.summary
                )
            })
            .collect();
        match call_http_embeddings(&index_cfg.embedder, &texts, dim) {
            Ok(vecs) if vecs.len() == inputs.len() => {
                return Ok((vecs, "http".to_string()));
            }
            Ok(_) if index_cfg.embedder.fallback_to_builtin => {}
            Err(_) if index_cfg.embedder.fallback_to_builtin => {}
            Ok(vecs) => {
                return Err(ContextLoomError::Source(format!(
                    "http embedder returned {} embeddings for {} inputs",
                    vecs.len(),
                    inputs.len()
                )));
            }
            Err(e) => return Err(e),
        }
    }

    let out = inputs
        .iter()
        .map(|c| {
            embed_builtin_component(
                c.file_path,
                c.kind,
                c.symbol_name,
                c.signature,
                c.imports,
                c.summary,
                dim,
            )
        })
        .collect();
    Ok((out, DEFAULT_EMBEDDER_NAME.to_string()))
}

fn call_http_embeddings(
    cfg: &EmbedderConfig,
    texts: &[String],
    expected_dim: usize,
) -> Result<Vec<Vec<f32>>> {
    RUSTLS_INIT.call_once(|| {
        #[allow(deprecated)] // Cargo.toml configures rustls with the ring crypto provider
        let _ = rustls::crypto::ring::default_provider().install_default();
    });

    let raw_endpoint = cfg.endpoint.as_deref().ok_or_else(|| {
        ContextLoomError::Config("index.embedder.endpoint is missing".to_string())
    })?;
    let endpoint = normalize_embeddings_endpoint(raw_endpoint);

    let api_key = match cfg.api_key_env.as_deref() {
        Some(var_name) => std::env::var(var_name).ok().filter(|s| !s.is_empty()),
        None => None,
    };

    let mut agent_builder = ureq::Agent::config_builder()
        .timeout_global(Some(Duration::from_millis(cfg.timeout_ms)));
    if is_loopback_endpoint(&endpoint) {
        agent_builder = agent_builder.proxy(None);
    }
    let agent = ureq::Agent::new_with_config(agent_builder.build());

    let mut all_vecs = Vec::with_capacity(texts.len());
    for chunk in texts.chunks(HTTP_EMBED_BATCH_SIZE) {
        let mut body = json!({ "input": chunk });
        if let Some(model) = cfg.model.as_deref()
            && !model.is_empty()
        {
            body["model"] = json!(model);
        }

        let mut req = agent
            .post(&endpoint)
            .header("Content-Type", "application/json");
        if let Some(key) = api_key.as_deref() {
            req = req.header("Authorization", &format!("Bearer {key}"));
        }

        let mut resp = req.send_json(&body).map_err(|e| {
            ContextLoomError::Source(format!("http embedder request failed: {e}"))
        })?;
        let parsed: Value = resp.body_mut().read_json().map_err(|e| {
            ContextLoomError::Source(format!("http embedder invalid JSON response: {e}"))
        })?;

        let items = parsed
            .get("data")
            .and_then(Value::as_array)
            .ok_or_else(|| {
                ContextLoomError::Source("http embedder response missing `data` array".to_string())
            })?;
        if items.len() != chunk.len() {
            return Err(ContextLoomError::Source(format!(
                "http embedder batch size mismatch: expected {}, got {}",
                chunk.len(),
                items.len()
            )));
        }

        let mut indexed: Vec<(usize, Vec<f32>)> = Vec::with_capacity(items.len());
        for (pos, item) in items.iter().enumerate() {
            let idx = item
                .get("index")
                .and_then(Value::as_u64)
                .map(|v| v as usize)
                .unwrap_or(pos);
            let raw_emb = item
                .get("embedding")
                .and_then(Value::as_array)
                .ok_or_else(|| {
                    ContextLoomError::Source("http embedder item missing `embedding`".to_string())
                })?;
            if raw_emb.len() != expected_dim {
                return Err(ContextLoomError::Source(format!(
                    "http embedder dim mismatch: expected {expected_dim}, got {}",
                    raw_emb.len()
                )));
            }
            let mut acc = Vec::with_capacity(expected_dim);
            for val in raw_emb {
                let Some(f) = val.as_f64() else {
                    return Err(ContextLoomError::Source(
                        "http embedder returned non-numeric value".to_string(),
                    ));
                };
                if !f.is_finite() {
                    return Err(ContextLoomError::Source(
                        "http embedder returned non-finite value".to_string(),
                    ));
                }
                acc.push(f);
            }
            indexed.push((idx, normalize_embedding(&acc, expected_dim)));
        }
        indexed.sort_by_key(|(idx, _)| *idx);
        for (_, vec) in indexed {
            all_vecs.push(vec);
        }
    }
    Ok(all_vecs)
}

fn normalize_embeddings_endpoint(endpoint: &str) -> String {
    let trimmed = endpoint.trim_end_matches('/');
    let after_scheme = trimmed
        .strip_prefix("https://")
        .or_else(|| trimmed.strip_prefix("http://"))
        .unwrap_or(trimmed);
    if !after_scheme.contains('/') {
        format!("{trimmed}/v1/embeddings")
    } else {
        trimmed.to_string()
    }
}

fn is_loopback_endpoint(endpoint: &str) -> bool {
    let after_scheme = endpoint
        .strip_prefix("https://")
        .or_else(|| endpoint.strip_prefix("http://"))
        .unwrap_or(endpoint);
    let authority = after_scheme.split('/').next().unwrap_or("");
    let host = if authority.starts_with('[') {
        authority
            .split(']')
            .next()
            .unwrap_or("")
            .trim_start_matches('[')
    } else {
        authority.split(':').next().unwrap_or("")
    };
    matches!(
        host.to_ascii_lowercase().as_str(),
        "127.0.0.1" | "localhost" | "::1"
    )
}

fn accumulate_field_features(acc: &mut [f64], text: &str, weight: f64, is_path: bool) {
    if text.trim().is_empty() || weight == 0.0 {
        return;
    }

    if is_path {
        let norm = text.replace('\\', "/");
        for seg in norm.split(['/', ':', '.']) {
            let s = seg.trim();
            if !s.is_empty() {
                add_hashed_feature(acc, "seg", &s.to_ascii_lowercase(), weight * 0.85);
            }
        }
    }

    for raw_tok in text.split(|c: char| !c.is_alphanumeric() && c != '_') {
        if raw_tok.is_empty() {
            continue;
        }
        let lower_full = raw_tok.to_ascii_lowercase();
        add_hashed_feature(acc, "tok", &lower_full, weight);

        let subtokens = split_identifier_subtokens(raw_tok);
        let emit_subs = subtokens.len() > 1 || subtokens.first().map(String::as_str) != Some(lower_full.as_str());
        if emit_subs {
            for sub in &subtokens {
                add_hashed_feature(acc, "sub", sub, weight * 0.9);
            }
        }

        // Character 3-grams and 4-grams over clean alphanumeric tokens for stem/typo resilience.
        let clean: Vec<char> = lower_full.chars().filter(|c| c.is_alphanumeric()).collect();
        if clean.len() >= 3 {
            let ng_weight = weight * 0.30;
            for w in clean.windows(3) {
                let s: String = w.iter().collect();
                add_hashed_feature(acc, "g3", &s, ng_weight);
            }
        }
        if clean.len() >= 4 {
            let ng_weight = weight * 0.35;
            for w in clean.windows(4) {
                let s: String = w.iter().collect();
                add_hashed_feature(acc, "g4", &s, ng_weight);
            }
        }
    }
}

fn split_identifier_subtokens(tok: &str) -> Vec<String> {
    let mut out = Vec::new();
    for snake_part in tok.split('_').filter(|s| !s.is_empty()) {
        let chars: Vec<char> = snake_part.chars().collect();
        let mut start = 0usize;
        for i in 1..chars.len() {
            let prev = chars[i - 1];
            let cur = chars[i];
            let next_is_lower = chars.get(i + 1).is_some_and(|c| c.is_lowercase());
            let camel_split = (prev.is_lowercase() || prev.is_ascii_digit()) && cur.is_uppercase();
            let acronym_split = prev.is_uppercase() && cur.is_uppercase() && next_is_lower;
            if camel_split || acronym_split {
                let part: String = chars[start..i].iter().collect();
                if !part.is_empty() {
                    out.push(part.to_ascii_lowercase());
                }
                start = i;
            }
        }
        let tail: String = chars[start..].iter().collect();
        if !tail.is_empty() {
            out.push(tail.to_ascii_lowercase());
        }
    }
    out
}

fn add_hashed_feature(acc: &mut [f64], ns: &str, feat: &str, weight: f64) {
    let h1 = fnv1a_64_pair(ns.as_bytes(), feat.as_bytes());
    let h2 = splitmix64(h1 ^ 0x9E37_79B9_7F4A_7C15);
    let idx = (h1 as usize) % acc.len();
    let sign = if (h2 & 1) == 0 { 1.0 } else { -1.0 };
    acc[idx] += sign * weight;
}

fn fnv1a_64_pair(ns: &[u8], feat: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in ns {
        h ^= b as u64;
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    h ^= b':' as u64;
    h = h.wrapping_mul(0x0100_0000_01b3);
    for &b in feat {
        h ^= b as u64;
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    h
}

fn splitmix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

fn normalize_embedding(acc: &[f64], dim: usize) -> Vec<f32> {
    let dim = dim.max(1);
    let norm_sq: f64 = acc.iter().map(|v| v * v).sum();
    if !norm_sq.is_finite() || norm_sq <= 1e-12 {
        return zero_fallback_vec(dim);
    }
    let norm = norm_sq.sqrt();
    let mut out = Vec::with_capacity(dim);
    for &v in acc.iter().take(dim) {
        let f = (v / norm) as f32;
        if !f.is_finite() {
            return zero_fallback_vec(dim);
        }
        out.push(f);
    }
    while out.len() < dim {
        out.push(0.0);
    }
    out
}

fn zero_fallback_vec(dim: usize) -> Vec<f32> {
    let mut v = vec![0.0f32; dim.max(1)];
    v[0] = 1.0;
    v
}

// =========================================================================
// Structural Component Extractors (Rust, Go, Python, TS/JS, SQL, TOML, MD)
// =========================================================================

pub fn extract_components(file_path: &str, content: &str) -> Vec<ExtractedComponent> {
    let lines: Vec<&str> = content.lines().collect();
    let total_lines = lines.len().max(1) as i32;
    let ext = file_path
        .rsplit_once('.')
        .map(|(_, e)| e.to_ascii_lowercase())
        .unwrap_or_default();

    let (imports, mut symbols) = match ext.as_str() {
        "rs" => extract_rust(&lines),
        "go" => extract_go(&lines),
        "py" | "pyi" => extract_python(&lines),
        "ts" | "tsx" | "mts" | "cts" | "js" | "jsx" | "mjs" | "cjs" => extract_ts_js(&lines),
        "sql" => extract_sql(&lines),
        "toml" => extract_toml(&lines),
        "md" | "markdown" => extract_markdown(&lines),
        _ => (Vec::new(), Vec::new()),
    };

    let symbol_names: Vec<String> = symbols
        .iter()
        .take(12)
        .map(|s| format!("{} {}", s.kind, s.symbol_name))
        .collect();

    let file_summary = build_file_summary(file_path, &lines, &symbol_names);
    let file_sig = format!("file {} ({} lines)", file_path, total_lines);

    let mut out = Vec::with_capacity(1 + symbols.len());
    out.push(ExtractedComponent {
        kind: "file".to_string(),
        symbol_name: file_path.to_string(),
        signature: compact_text(&file_sig, MAX_SIGNATURE_CHARS),
        imports,
        summary: compact_text(&file_summary, MAX_SUMMARY_CHARS),
        line_start: 1,
        line_end: total_lines,
    });
    out.append(&mut symbols);
    out
}

fn build_file_summary(file_path: &str, lines: &[&str], symbol_names: &[String]) -> String {
    let mut lead = Vec::new();
    for line in lines.iter().take(12) {
        let t = line.trim();
        if t.is_empty() {
            if !lead.is_empty() {
                break;
            }
            continue;
        }
        let cleaned = t
            .trim_start_matches("///")
            .trim_start_matches("//!")
            .trim_start_matches("//")
            .trim_start_matches("--")
            .trim_start_matches('#')
            .trim();
        if !cleaned.is_empty() && lead.len() < 3 {
            lead.push(cleaned);
        }
        if !t.starts_with("//") && !t.starts_with('#') && !t.starts_with("--") {
            break;
        }
    }
    let mut parts = Vec::new();
    parts.push(file_path.to_string());
    if !lead.is_empty() {
        parts.push(lead.join(" "));
    }
    if !symbol_names.is_empty() {
        parts.push(format!("symbols: {}", symbol_names.join(", ")));
    }
    parts.join(" | ")
}

fn compact_text(raw: &str, max_chars: usize) -> String {
    let cleaned = strip_control_chars(raw);
    let collapsed: String = cleaned.split_whitespace().collect::<Vec<_>>().join(" ");
    truncate_chars(&collapsed, max_chars)
}

fn truncate_chars(s: &str, max_chars: usize) -> String {
    if s.chars().count() <= max_chars {
        return s.to_string();
    }
    let keep = max_chars.saturating_sub(3);
    let mut out: String = s.chars().take(keep).collect();
    if max_chars >= 3 {
        out.push_str("...");
    }
    out
}

// --- Rust Extractor ---

fn extract_rust(lines: &[&str]) -> (Vec<String>, Vec<ExtractedComponent>) {
    let mut imports = Vec::new();
    let mut symbols = Vec::new();

    let clean_lines = strip_c_like_comments_and_strings(lines, LexLang::Rust);
    let mut scope_stack: Vec<RustScope> = Vec::new();
    let mut brace_depth: i32 = 0;

    let mut i = 0usize;
    while i < lines.len() {
        let raw_trimmed = lines[i].trim();
        let clean_trimmed = clean_lines[i].trim();
        let at_decl_depth = match scope_stack.last() {
            Some(top) => brace_depth == top.open_depth + 1,
            None => brace_depth == 0,
        };

        // Collect `use ...;` and `mod foo;` imports at top/mod depth.
        if at_decl_depth
            && (clean_trimmed.starts_with("use ") || clean_trimmed.starts_with("pub use "))
        {
            let mut end_idx = i;
            let mut stmt = raw_trimmed.to_string();
            while !clean_lines[end_idx].contains(';') && end_idx + 1 < lines.len() {
                end_idx += 1;
                stmt.push(' ');
                stmt.push_str(lines[end_idx].trim());
            }
            let compact = compact_text(stmt.trim_end_matches(';'), 160);
            if !compact.is_empty() {
                imports.push(compact);
            }
            for k in i..=end_idx {
                update_rust_depth(&clean_lines[k], &mut brace_depth, &mut scope_stack);
            }
            i = end_idx + 1;
            continue;
        }
        if at_decl_depth
            && (clean_trimmed.starts_with("mod ") || clean_trimmed.starts_with("pub mod "))
            && clean_trimmed.ends_with(';')
            && !clean_trimmed.contains('{')
        {
            imports.push(compact_text(raw_trimmed.trim_end_matches(';'), 120));
        }

        let in_impl = at_decl_depth
            && scope_stack
                .last()
                .is_some_and(|s| s.kind == RustScopeKind::Impl);

        let mut matched_item: Option<(String, String, usize, bool)> = None;
        if at_decl_depth && !clean_trimmed.is_empty() && !clean_trimmed.starts_with('#') {
            if let Some((kind, name, needs_body)) = parse_rust_decl_header(clean_trimmed, in_impl) {
                matched_item = Some((kind, name, i, needs_body));
            }
        }

        if let Some((kind, name, decl_start, needs_body)) = matched_item {
            let doc = collect_preceding_comments(lines, decl_start, &["///", "//!"]);
            let (sig_end, has_brace) = find_rust_header_end(&clean_lines, decl_start);
            let mut sig_raw = String::new();
            for line in &lines[decl_start..=sig_end] {
                sig_raw.push(' ');
                sig_raw.push_str(line.trim());
            }
            let sig_clean = sig_raw
                .split('{')
                .next()
                .unwrap_or(&sig_raw)
                .trim()
                .trim_end_matches(';')
                .to_string();

            let open_depth = brace_depth;
            for line_c in &clean_lines[decl_start..=sig_end] {
                let (opens, closes) = count_braces(line_c);
                brace_depth += opens - closes;
            }

            let line_end = if has_brace {
                let mut end_line = sig_end;
                if brace_depth > open_depth {
                    while end_line + 1 < clean_lines.len() && brace_depth > open_depth {
                        end_line += 1;
                        let (opens, closes) = count_braces(&clean_lines[end_line]);
                        brace_depth += opens - closes;
                    }
                }
                if kind == "impl" || kind == "mod" {
                    // For impl/mod, restore depth to scan inner methods/functions.
                    let scope_kind = if kind == "impl" {
                        RustScopeKind::Impl
                    } else {
                        RustScopeKind::Mod
                    };
                    // Reset brace_depth back to right after the header `{` and push scope.
                    let mut d = open_depth;
                    for line_c in &clean_lines[decl_start..=sig_end] {
                        let (opens, closes) = count_braces(line_c);
                        d += opens - closes;
                    }
                    brace_depth = d;
                    scope_stack.push(RustScope {
                        kind: scope_kind,
                        open_depth,
                    });
                    while let Some(top) = scope_stack.last() {
                        if brace_depth <= top.open_depth {
                            scope_stack.pop();
                        } else {
                            break;
                        }
                    }
                    if kind == "impl" {
                        let summary_text = if doc.is_empty() {
                            format!("{kind} {name}: {}", compact_text(&sig_clean, 240))
                        } else {
                            format!("{doc} | {}", compact_text(&sig_clean, 200))
                        };
                        symbols.push(ExtractedComponent {
                            kind,
                            symbol_name: name,
                            signature: compact_text(&sig_clean, MAX_SIGNATURE_CHARS),
                            imports: imports.clone(),
                            summary: compact_text(&summary_text, MAX_SUMMARY_CHARS),
                            line_start: (decl_start + 1) as i32,
                            line_end: (end_line + 1) as i32,
                        });
                    }
                    i = sig_end + 1;
                    continue;
                }
                i = end_line + 1;
                end_line + 1
            } else if !needs_body {
                i = sig_end + 1;
                sig_end + 1
            } else {
                // Trait method declaration ending with `;`
                i = sig_end + 1;
                sig_end + 1
            };

            let summary_text = if doc.is_empty() {
                format!("{kind} {name}: {}", compact_text(&sig_clean, 240))
            } else {
                format!("{doc} | {}", compact_text(&sig_clean, 200))
            };
            symbols.push(ExtractedComponent {
                kind,
                symbol_name: name,
                signature: compact_text(&sig_clean, MAX_SIGNATURE_CHARS),
                imports: imports.clone(),
                summary: compact_text(&summary_text, MAX_SUMMARY_CHARS),
                line_start: (decl_start + 1) as i32,
                line_end: line_end as i32,
            });
            continue;
        }

        update_rust_depth(clean_trimmed, &mut brace_depth, &mut scope_stack);
        i += 1;
    }

    (imports, symbols)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum RustScopeKind {
    Impl,
    Mod,
}

struct RustScope {
    kind: RustScopeKind,
    open_depth: i32,
}

fn update_rust_depth(clean_line: &str, brace_depth: &mut i32, scope_stack: &mut Vec<RustScope>) {
    let prev = *brace_depth;
    let (opens, closes) = count_braces(clean_line);
    *brace_depth += opens - closes;
    if opens > closes && clean_line.trim_start().starts_with("mod ") && clean_line.contains('{') {
        scope_stack.push(RustScope {
            kind: RustScopeKind::Mod,
            open_depth: prev,
        });
    }
    while let Some(top) = scope_stack.last() {
        if *brace_depth <= top.open_depth {
            scope_stack.pop();
        } else {
            break;
        }
    }
}

fn find_rust_header_end(clean_lines: &[String], start: usize) -> (usize, bool) {
    let mut paren_depth: i32 = 0;
    for idx in start..clean_lines.len() {
        for ch in clean_lines[idx].chars() {
            match ch {
                '(' | '[' => paren_depth += 1,
                ')' | ']' => paren_depth = (paren_depth - 1).max(0),
                '{' if paren_depth == 0 => return (idx, true),
                ';' if paren_depth == 0 => return (idx, false),
                _ => {}
            }
        }
    }
    (start, false)
}

fn parse_rust_decl_header(clean: &str, in_impl: bool) -> Option<(String, String, bool)> {
    let s = strip_rust_vis_prefix(clean);
    if let Some(rest) = strip_keyword(s, "struct") {
        let name = take_ident(rest)?;
        return Some(("struct".to_string(), name, false));
    }
    if let Some(rest) = strip_keyword(s, "enum") {
        let name = take_ident(rest)?;
        return Some(("enum".to_string(), name, true));
    }
    if let Some(rest) = strip_keyword(s.strip_prefix("unsafe ").unwrap_or(s), "trait") {
        let name = take_ident(rest)?;
        return Some(("trait".to_string(), name, true));
    }
    if let Some(rest) = strip_keyword(s.strip_prefix("unsafe ").unwrap_or(s), "impl") {
        let name = parse_rust_impl_target(rest)?;
        return Some(("impl".to_string(), name, true));
    }
    if let Some(rest) = strip_rust_fn_qualifiers(s) {
        let name = take_ident(rest)?;
        let kind = if in_impl { "method" } else { "function" };
        return Some((kind.to_string(), name, true));
    }
    if let Some(rest) = strip_keyword(s, "mod")
        && clean.contains('{')
    {
        let name = take_ident(rest)?;
        return Some(("mod".to_string(), name, true));
    }
    None
}

fn strip_rust_vis_prefix(mut s: &str) -> &str {
    s = s.trim_start();
    if let Some(after) = s.strip_prefix("pub") {
        let after = after.trim_start();
        if after.starts_with('(')
            && let Some(close) = after.find(')')
        {
            return after[close + 1..].trim_start();
        }
        if s.len() > 3 && s.as_bytes()[3].is_ascii_whitespace() {
            return after;
        }
    }
    s
}

fn strip_rust_fn_qualifiers(mut s: &str) -> Option<&str> {
    loop {
        s = s.trim_start();
        if let Some(r) = strip_keyword(s, "async") {
            s = r;
        } else if let Some(r) = strip_keyword(s, "unsafe") {
            s = r;
        } else if let Some(r) = strip_keyword(s, "const") {
            s = r;
        } else if let Some(r) = strip_keyword(s, "extern") {
            let trimmed = r.trim_start();
            if let Some(q) = trimmed.strip_prefix('"')
                && let Some(end) = q.find('"')
            {
                s = &q[end + 1..];
            } else {
                s = trimmed;
            }
        } else {
            break;
        }
    }
    strip_keyword(s, "fn")
}

fn parse_rust_impl_target(mut s: &str) -> Option<String> {
    s = s.trim_start();
    if s.starts_with('<') {
        let mut depth = 0i32;
        let mut end_idx = None;
        for (idx, ch) in s.char_indices() {
            match ch {
                '<' => depth += 1,
                '>' => {
                    depth -= 1;
                    if depth == 0 {
                        end_idx = Some(idx);
                        break;
                    }
                }
                _ => {}
            }
        }
        if let Some(idx) = end_idx {
            s = s[idx + 1..].trim_start();
        }
    }
    let header = s
        .split('{')
        .next()
        .unwrap_or(s)
        .split(" where ")
        .next()
        .unwrap_or(s)
        .trim();
    if header.is_empty() {
        return None;
    }
    // Extract concise type or `Trait for Type`
    let tokens: Vec<&str> = header.split_whitespace().collect();
    if let Some(for_pos) = tokens.iter().position(|&t| t == "for") {
        let tr = tokens[..for_pos].join(" ");
        let ty = tokens[for_pos + 1..].join(" ");
        let tr_name = tr.split('<').next().unwrap_or(&tr).trim();
        let ty_name = ty.split('<').next().unwrap_or(&ty).trim();
        return Some(format!("{tr_name} for {ty_name}"));
    }
    let ty = header.split('<').next().unwrap_or(header).trim();
    Some(ty.to_string())
}

// --- Go Extractor ---

fn extract_go(lines: &[&str]) -> (Vec<String>, Vec<ExtractedComponent>) {
    let mut imports = Vec::new();
    let mut symbols = Vec::new();
    let clean_lines = strip_c_like_comments_and_strings(lines, LexLang::Go);

    let mut i = 0usize;
    let mut brace_depth = 0i32;
    while i < lines.len() {
        let raw_t = lines[i].trim();
        let clean_t = clean_lines[i].trim();

        if brace_depth == 0 && clean_t.starts_with("import ") {
            if clean_t.contains('(') && !clean_t.contains(')') {
                let mut j = i;
                while j + 1 < lines.len() && !clean_lines[j].contains(')') {
                    j += 1;
                    let imp = lines[j].trim().trim_matches(')').trim();
                    if !imp.is_empty() && !imp.starts_with("//") {
                        imports.push(imp.trim_matches('"').to_string());
                    }
                }
                i = j + 1;
                continue;
            }
            let rest = raw_t.trim_start_matches("import").trim();
            if !rest.is_empty() {
                imports.push(rest.trim_matches(['"', '(', ')']).to_string());
            }
            i += 1;
            continue;
        }

        if brace_depth == 0 {
            if let Some((kind, name)) = parse_go_decl(clean_t) {
                let doc = collect_preceding_comments(lines, i, &["//"]);
                let open_depth = brace_depth;
                let (opens, closes) = count_braces(&clean_lines[i]);
                brace_depth += opens - closes;
                let mut end_line = i;
                if brace_depth > open_depth {
                    while end_line + 1 < clean_lines.len() && brace_depth > open_depth {
                        end_line += 1;
                        let (o, c) = count_braces(&clean_lines[end_line]);
                        brace_depth += o - c;
                    }
                }
                let sig = raw_t.split('{').next().unwrap_or(raw_t).trim();
                let summary_text = if doc.is_empty() {
                    format!("{kind} {name}: {sig}")
                } else {
                    format!("{doc} | {sig}")
                };
                symbols.push(ExtractedComponent {
                    kind,
                    symbol_name: name,
                    signature: compact_text(sig, MAX_SIGNATURE_CHARS),
                    imports: imports.clone(),
                    summary: compact_text(&summary_text, MAX_SUMMARY_CHARS),
                    line_start: (i + 1) as i32,
                    line_end: (end_line + 1) as i32,
                });
                i = end_line + 1;
                continue;
            }
        }

        let (o, c) = count_braces(&clean_lines[i]);
        brace_depth += o - c;
        i += 1;
    }

    (imports, symbols)
}

fn parse_go_decl(clean: &str) -> Option<(String, String)> {
    if let Some(rest) = strip_keyword(clean, "type") {
        let name = take_ident(rest)?;
        let after = rest[name.len()..].trim_start();
        if strip_keyword(after, "struct").is_some() {
            return Some(("struct".to_string(), name));
        }
        if strip_keyword(after, "interface").is_some() {
            return Some(("interface".to_string(), name));
        }
    }
    if let Some(rest) = strip_keyword(clean, "func") {
        let trimmed = rest.trim_start();
        if trimmed.starts_with('(') {
            if let Some(close) = trimmed.find(')') {
                let name = take_ident(trimmed[close + 1..].trim_start())?;
                return Some(("method".to_string(), name));
            }
        } else {
            let name = take_ident(trimmed)?;
            return Some(("function".to_string(), name));
        }
    }
    None
}

// --- Python Extractor ---

fn extract_python(lines: &[&str]) -> (Vec<String>, Vec<ExtractedComponent>) {
    let mut imports = Vec::new();
    let mut symbols = Vec::new();

    // Track triple-quoted string spans so defs inside docstrings/strings are ignored.
    let mut in_triple: Option<&'static str> = None;
    let mut line_in_str = vec![false; lines.len()];
    for (idx, line) in lines.iter().enumerate() {
        let mut s = *line;
        if let Some(delim) = in_triple {
            line_in_str[idx] = true;
            if let Some(pos) = s.find(delim) {
                in_triple = None;
                s = &s[pos + 3..];
            } else {
                continue;
            }
        }
        // Scan remaining triple quotes on line
        let mut rest = s;
        while let Some((pos, delim)) = find_first_triple(rest) {
            let after = &rest[pos + 3..];
            if let Some(close) = after.find(delim) {
                rest = &after[close + 3..];
            } else {
                in_triple = Some(delim);
                break;
            }
        }
    }

    let mut class_stack: Vec<usize> = Vec::new();
    let mut i = 0usize;
    while i < lines.len() {
        if line_in_str[i] {
            i += 1;
            continue;
        }
        let line = lines[i];
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            i += 1;
            continue;
        }
        let indent = line.chars().take_while(|c| *c == ' ' || *c == '\t').count();
        while let Some(&c_indent) = class_stack.last() {
            if indent <= c_indent {
                class_stack.pop();
            } else {
                break;
            }
        }

        if indent == 0 && (trimmed.starts_with("import ") || trimmed.starts_with("from ")) {
            let mut end_idx = i;
            let mut imp = trimmed.to_string();
            if trimmed.contains('(') && !trimmed.contains(')') {
                while end_idx + 1 < lines.len() && !lines[end_idx].contains(')') {
                    end_idx += 1;
                    imp.push(' ');
                    imp.push_str(lines[end_idx].trim());
                }
            }
            imports.push(compact_text(&imp, 160));
            i = end_idx + 1;
            continue;
        }

        if let Some(rest) = strip_keyword(trimmed, "class")
            && let Some(name) = take_ident(rest)
        {
            let sig_end = find_python_header_end(lines, i);
            let sig = join_python_sig(lines, i, sig_end);
            let line_end = find_python_block_end(lines, sig_end, indent, &line_in_str);
            let doc = extract_python_docstring(lines, sig_end + 1, line_end);
            let summary = if doc.is_empty() {
                format!("class {name}: {sig}")
            } else {
                format!("{doc} | {sig}")
            };
            symbols.push(ExtractedComponent {
                kind: "class".to_string(),
                symbol_name: name,
                signature: compact_text(&sig, MAX_SIGNATURE_CHARS),
                imports: imports.clone(),
                summary: compact_text(&summary, MAX_SUMMARY_CHARS),
                line_start: (i + 1) as i32,
                line_end: (line_end + 1) as i32,
            });
            class_stack.push(indent);
            i = sig_end + 1;
            continue;
        }

        let fn_rest = strip_keyword(trimmed, "async")
            .and_then(|r| strip_keyword(r.trim_start(), "def"))
            .or_else(|| strip_keyword(trimmed, "def"));
        if let Some(rest) = fn_rest
            && let Some(name) = take_ident(rest)
        {
            let kind = if class_stack.last().is_some_and(|&ci| indent > ci) {
                "method"
            } else {
                "function"
            };
            let sig_end = find_python_header_end(lines, i);
            let sig = join_python_sig(lines, i, sig_end);
            let line_end = find_python_block_end(lines, sig_end, indent, &line_in_str);
            let doc = extract_python_docstring(lines, sig_end + 1, line_end);
            let summary = if doc.is_empty() {
                format!("{kind} {name}: {sig}")
            } else {
                format!("{doc} | {sig}")
            };
            symbols.push(ExtractedComponent {
                kind: kind.to_string(),
                symbol_name: name,
                signature: compact_text(&sig, MAX_SIGNATURE_CHARS),
                imports: imports.clone(),
                summary: compact_text(&summary, MAX_SUMMARY_CHARS),
                line_start: (i + 1) as i32,
                line_end: (line_end + 1) as i32,
            });
            i = sig_end + 1;
            continue;
        }

        i += 1;
    }

    (imports, symbols)
}

fn find_first_triple(s: &str) -> Option<(usize, &'static str)> {
    let a = s.find("\"\"\"");
    let b = s.find("'''");
    match (a, b) {
        (Some(x), Some(y)) => {
            if x <= y {
                Some((x, "\"\"\""))
            } else {
                Some((y, "'''"))
            }
        }
        (Some(x), None) => Some((x, "\"\"\"")),
        (None, Some(y)) => Some((y, "'''")),
        (None, None) => None,
    }
}

fn find_python_header_end(lines: &[&str], start: usize) -> usize {
    let mut depth = 0i32;
    for idx in start..lines.len() {
        for ch in lines[idx].chars() {
            match ch {
                '(' | '[' | '{' => depth += 1,
                ')' | ']' | '}' => depth = (depth - 1).max(0),
                ':' if depth == 0 => return idx,
                '#' if depth == 0 => break,
                _ => {}
            }
        }
    }
    start
}

fn join_python_sig(lines: &[&str], start: usize, end: usize) -> String {
    let mut raw = String::new();
    for line in &lines[start..=end] {
        raw.push(' ');
        raw.push_str(line.trim());
    }
    raw.trim().trim_end_matches(':').to_string()
}

fn find_python_block_end(
    lines: &[&str],
    header_end: usize,
    header_indent: usize,
    line_in_str: &[bool],
) -> usize {
    let mut last_body = header_end;
    for idx in (header_end + 1)..lines.len() {
        if line_in_str[idx] {
            last_body = idx;
            continue;
        }
        let t = lines[idx].trim();
        if t.is_empty() || t.starts_with('#') {
            continue;
        }
        let ind = lines[idx]
            .chars()
            .take_while(|c| *c == ' ' || *c == '\t')
            .count();
        if ind <= header_indent {
            break;
        }
        last_body = idx;
    }
    last_body
}

fn extract_python_docstring(lines: &[&str], start: usize, end: usize) -> String {
    for idx in start..=end.min(lines.len().saturating_sub(1)) {
        let t = lines[idx].trim();
        if t.is_empty() {
            continue;
        }
        for delim in ["\"\"\"", "'''"] {
            if let Some(after) = t.strip_prefix(delim) {
                if let Some(close) = after.find(delim) {
                    return after[..close].trim().to_string();
                }
                let mut acc = after.trim().to_string();
                for inner in &lines[idx + 1..=end.min(lines.len().saturating_sub(1))] {
                    let it = inner.trim();
                    if let Some(close) = it.find(delim) {
                        acc.push(' ');
                        acc.push_str(it[..close].trim());
                        return acc.trim().to_string();
                    }
                    acc.push(' ');
                    acc.push_str(it);
                }
                return acc.trim().to_string();
            }
        }
        break;
    }
    String::new()
}

// --- TypeScript / JavaScript Extractor ---

fn extract_ts_js(lines: &[&str]) -> (Vec<String>, Vec<ExtractedComponent>) {
    let mut imports = Vec::new();
    let mut symbols = Vec::new();
    let clean_lines = strip_c_like_comments_and_strings(lines, LexLang::Js);

    let mut class_depth_stack: Vec<i32> = Vec::new();
    let mut brace_depth = 0i32;
    let mut i = 0usize;

    while i < lines.len() {
        let raw_t = lines[i].trim();
        let clean_t = clean_lines[i].trim();

        while let Some(&cd) = class_depth_stack.last() {
            if brace_depth <= cd {
                class_depth_stack.pop();
            } else {
                break;
            }
        }

        if brace_depth == 0 && clean_t.starts_with("import ") {
            let mut end_idx = i;
            let mut stmt = raw_t.to_string();
            while !clean_lines[end_idx].contains(';')
                && !clean_lines[end_idx].contains(" from ")
                && end_idx + 1 < lines.len()
            {
                end_idx += 1;
                stmt.push(' ');
                stmt.push_str(lines[end_idx].trim());
            }
            imports.push(compact_text(stmt.trim_end_matches(';'), 160));
            for line_c in &clean_lines[i..=end_idx] {
                let (o, c) = count_braces(line_c);
                brace_depth += o - c;
            }
            i = end_idx + 1;
            continue;
        }

        let in_class = class_depth_stack
            .last()
            .is_some_and(|&cd| brace_depth == cd + 1);

        if brace_depth == 0
            && let Some((kind, name)) = parse_ts_top_decl(clean_t)
        {
            let doc = collect_preceding_comments(lines, i, &["///", "//"]);
            let open_depth = brace_depth;
            let (sig_end, has_brace) = find_rust_header_end(&clean_lines, i);
            let sig = join_header_until_brace(lines, i, sig_end);
            for line_c in &clean_lines[i..=sig_end] {
                let (o, c) = count_braces(line_c);
                brace_depth += o - c;
            }
            let mut end_line = sig_end;
            if has_brace && brace_depth > open_depth {
                if kind == "class" {
                    // Find matching close for line_end, then resume inside class body for methods.
                    let mut scan_depth = brace_depth;
                    let mut class_end = sig_end;
                    while class_end + 1 < clean_lines.len() && scan_depth > open_depth {
                        class_end += 1;
                        let (o, c) = count_braces(&clean_lines[class_end]);
                        scan_depth += o - c;
                    }
                    let summary_text = if doc.is_empty() {
                        format!("class {name}: {sig}")
                    } else {
                        format!("{doc} | {sig}")
                    };
                    symbols.push(ExtractedComponent {
                        kind,
                        symbol_name: name,
                        signature: compact_text(&sig, MAX_SIGNATURE_CHARS),
                        imports: imports.clone(),
                        summary: compact_text(&summary_text, MAX_SUMMARY_CHARS),
                        line_start: (i + 1) as i32,
                        line_end: (class_end + 1) as i32,
                    });
                    class_depth_stack.push(open_depth);
                    i = sig_end + 1;
                    continue;
                }
                while end_line + 1 < clean_lines.len() && brace_depth > open_depth {
                    end_line += 1;
                    let (o, c) = count_braces(&clean_lines[end_line]);
                    brace_depth += o - c;
                }
            }
            let summary_text = if doc.is_empty() {
                format!("{kind} {name}: {sig}")
            } else {
                format!("{doc} | {sig}")
            };
            symbols.push(ExtractedComponent {
                kind,
                symbol_name: name,
                signature: compact_text(&sig, MAX_SIGNATURE_CHARS),
                imports: imports.clone(),
                summary: compact_text(&summary_text, MAX_SUMMARY_CHARS),
                line_start: (i + 1) as i32,
                line_end: (end_line + 1) as i32,
            });
            i = end_line + 1;
            continue;
        }

        if in_class
            && let Some(name) = parse_ts_class_method(clean_t)
            && clean_t.contains('{')
        {
            let doc = collect_preceding_comments(lines, i, &["///", "//"]);
            let open_depth = brace_depth;
            let (o, c) = count_braces(&clean_lines[i]);
            brace_depth += o - c;
            let mut end_line = i;
            while end_line + 1 < clean_lines.len() && brace_depth > open_depth {
                end_line += 1;
                let (oo, cc) = count_braces(&clean_lines[end_line]);
                brace_depth += oo - cc;
            }
            let sig = raw_t.split('{').next().unwrap_or(raw_t).trim();
            let summary_text = if doc.is_empty() {
                format!("method {name}: {sig}")
            } else {
                format!("{doc} | {sig}")
            };
            symbols.push(ExtractedComponent {
                kind: "method".to_string(),
                symbol_name: name,
                signature: compact_text(sig, MAX_SIGNATURE_CHARS),
                imports: imports.clone(),
                summary: compact_text(&summary_text, MAX_SUMMARY_CHARS),
                line_start: (i + 1) as i32,
                line_end: (end_line + 1) as i32,
            });
            i = end_line + 1;
            continue;
        }

        let (o, c) = count_braces(&clean_lines[i]);
        brace_depth += o - c;
        i += 1;
    }

    (imports, symbols)
}

fn join_header_until_brace(lines: &[&str], start: usize, end: usize) -> String {
    let mut raw = String::new();
    for line in &lines[start..=end] {
        raw.push(' ');
        raw.push_str(line.trim());
    }
    raw.split('{')
        .next()
        .unwrap_or(&raw)
        .trim()
        .trim_end_matches(';')
        .to_string()
}

fn parse_ts_top_decl(clean: &str) -> Option<(String, String)> {
    let mut s = clean.trim_start();
    for kw in ["export", "default", "declare", "abstract"] {
        if let Some(rest) = strip_keyword(s, kw) {
            s = rest.trim_start();
        }
    }
    if let Some(rest) = strip_keyword(s, "class") {
        let name = take_ident(rest)?;
        return Some(("class".to_string(), name));
    }
    if let Some(rest) = strip_keyword(s, "interface") {
        let name = take_ident(rest)?;
        return Some(("interface".to_string(), name));
    }
    if let Some(rest) = strip_keyword(strip_keyword(s, "const").unwrap_or(s), "enum") {
        let name = take_ident(rest)?;
        return Some(("enum".to_string(), name));
    }
    let fn_s = strip_keyword(s, "async").unwrap_or(s);
    if let Some(rest) = strip_keyword(fn_s, "function") {
        let rest = rest.trim_start().trim_start_matches('*').trim_start();
        let name = take_ident(rest)?;
        return Some(("function".to_string(), name));
    }
    if let Some(rest) = strip_keyword(s, "const").or_else(|| strip_keyword(s, "let")) {
        let name = take_ident(rest)?;
        let after = rest[name.len()..].trim_start();
        if let Some(eq_rest) = after.split_once('=').map(|(_, rhs)| rhs)
            && (eq_rest.contains("=>") || strip_keyword(eq_rest.trim_start(), "function").is_some())
        {
            return Some(("function".to_string(), name));
        }
    }
    None
}

fn parse_ts_class_method(clean: &str) -> Option<String> {
    let mut s = clean.trim_start();
    for kw in [
        "public",
        "private",
        "protected",
        "static",
        "async",
        "readonly",
        "override",
        "get",
        "set",
    ] {
        if let Some(rest) = strip_keyword(s, kw) {
            s = rest.trim_start();
        }
    }
    let name = take_ident(s)?;
    if matches!(
        name.as_str(),
        "if" | "for" | "while" | "switch" | "catch" | "return" | "else" | "try"
    ) {
        return None;
    }
    let after = s[name.len()..].trim_start();
    if after.starts_with('(') || after.starts_with('<') {
        return Some(name);
    }
    None
}

// --- SQL Extractor ---

fn extract_sql(lines: &[&str]) -> (Vec<String>, Vec<ExtractedComponent>) {
    let mut symbols = Vec::new();
    let clean_lines = strip_sql_comments_and_strings(lines);

    let mut i = 0usize;
    while i < lines.len() {
        let clean_t = clean_lines[i].trim();
        if clean_t.is_empty() {
            i += 1;
            continue;
        }
        if clean_t
            .split_whitespace()
            .next()
            .is_some_and(|w| w.eq_ignore_ascii_case("CREATE"))
            && let Some((kind, name)) = parse_sql_create(&clean_lines, i)
        {
            let mut end_idx = i;
            let mut sig_buf = lines[i].trim().to_string();
            while !clean_lines[end_idx].contains(';') && end_idx + 1 < lines.len() {
                end_idx += 1;
                sig_buf.push(' ');
                sig_buf.push_str(lines[end_idx].trim());
            }
            let doc = collect_preceding_comments(lines, i, &["--"]);
            let sig = sig_buf.split('(').next().unwrap_or(&sig_buf).trim();
            let summary_text = if doc.is_empty() {
                compact_text(&sig_buf, MAX_SUMMARY_CHARS)
            } else {
                format!("{doc} | {}", compact_text(&sig_buf, 300))
            };
            symbols.push(ExtractedComponent {
                kind,
                symbol_name: name,
                signature: compact_text(sig, MAX_SIGNATURE_CHARS),
                imports: Vec::new(),
                summary: compact_text(&summary_text, MAX_SUMMARY_CHARS),
                line_start: (i + 1) as i32,
                line_end: (end_idx + 1) as i32,
            });
            i = end_idx + 1;
            continue;
        }
        i += 1;
    }

    (Vec::new(), symbols)
}

fn parse_sql_create(clean_lines: &[String], start: usize) -> Option<(String, String)> {
    let mut combined = String::new();
    for line in &clean_lines[start..clean_lines.len().min(start + 4)] {
        combined.push(' ');
        combined.push_str(line.trim());
    }
    let tokens: Vec<&str> = combined.split_whitespace().collect();
    if tokens.first().map(|t| t.to_ascii_uppercase()).as_deref() != Some("CREATE") {
        return None;
    }
    let mut idx = 1usize;
    if tokens.get(idx).map(|t| t.to_ascii_uppercase()).as_deref() == Some("OR")
        && tokens.get(idx + 1).map(|t| t.to_ascii_uppercase()).as_deref() == Some("REPLACE")
    {
        idx += 2;
    }
    while let Some(tok) = tokens.get(idx) {
        let up = tok.to_ascii_uppercase();
        if matches!(
            up.as_str(),
            "TEMP" | "TEMPORARY" | "UNLOGGED" | "LOCAL" | "GLOBAL"
        ) {
            idx += 1;
        } else {
            break;
        }
    }
    let obj = tokens.get(idx)?.to_ascii_uppercase();
    let kind = match obj.as_str() {
        "TABLE" | "VIEW" => "table",
        "FUNCTION" | "PROCEDURE" => "function",
        _ => return None,
    };
    idx += 1;
    if tokens.get(idx).map(|t| t.to_ascii_uppercase()).as_deref() == Some("IF")
        && tokens.get(idx + 1).map(|t| t.to_ascii_uppercase()).as_deref() == Some("NOT")
        && tokens.get(idx + 2).map(|t| t.to_ascii_uppercase()).as_deref() == Some("EXISTS")
    {
        idx += 3;
    }
    let raw_name = tokens.get(idx)?;
    let clean_name = raw_name
        .split('(')
        .next()
        .unwrap_or(raw_name)
        .trim_end_matches(';')
        .trim_matches(['"', '`', '[', ']']);
    let symbol = clean_name.rsplit('.').next().unwrap_or(clean_name);
    if symbol.is_empty() {
        return None;
    }
    Some((kind.to_string(), symbol.to_string()))
}

// --- TOML Extractor ---

fn extract_toml(lines: &[&str]) -> (Vec<String>, Vec<ExtractedComponent>) {
    let mut sections: Vec<(String, String, usize, Vec<String>)> = Vec::new();
    for (idx, line) in lines.iter().enumerate() {
        let t = line.trim();
        if t.is_empty() || t.starts_with('#') {
            continue;
        }
        if t.starts_with("[[") && t.contains("]]") {
            let inner = t
                .trim_start_matches("[[")
                .split("]]")
                .next()
                .unwrap_or("")
                .trim();
            if !inner.is_empty() {
                sections.push((inner.to_string(), format!("[[{inner}]]"), idx, Vec::new()));
            }
        } else if t.starts_with('[') && t.contains(']') && !t.contains('=') {
            let inner = t
                .trim_start_matches('[')
                .split(']')
                .next()
                .unwrap_or("")
                .trim();
            if !inner.is_empty() {
                sections.push((inner.to_string(), format!("[{inner}]"), idx, Vec::new()));
            }
        } else if let Some((k, _)) = t.split_once('=')
            && let Some(last) = sections.last_mut()
        {
            let key = k.trim();
            if !key.is_empty() && last.3.len() < 8 {
                last.3.push(key.to_string());
            }
        }
    }

    let mut symbols = Vec::with_capacity(sections.len());
    for i in 0..sections.len() {
        let (name, sig, start, keys) = &sections[i];
        let next_start = sections
            .get(i + 1)
            .map(|s| s.2)
            .unwrap_or(lines.len());
        let mut end = next_start.saturating_sub(1);
        while end > *start && lines[end].trim().is_empty() {
            end -= 1;
        }
        let summary = if keys.is_empty() {
            sig.clone()
        } else {
            format!("{sig}: keys {}", keys.join(", "))
        };
        symbols.push(ExtractedComponent {
            kind: "config".to_string(),
            symbol_name: name.clone(),
            signature: compact_text(sig, MAX_SIGNATURE_CHARS),
            imports: Vec::new(),
            summary: compact_text(&summary, MAX_SUMMARY_CHARS),
            line_start: (*start + 1) as i32,
            line_end: (end + 1) as i32,
        });
    }

    (Vec::new(), symbols)
}

// --- Markdown Extractor ---

fn extract_markdown(lines: &[&str]) -> (Vec<String>, Vec<ExtractedComponent>) {
    let mut headings: Vec<(usize, String, String, usize)> = Vec::new();
    let mut in_fence = false;

    for (idx, line) in lines.iter().enumerate() {
        let t = line.trim();
        if t.starts_with("```") || t.starts_with("~~~") {
            in_fence = !in_fence;
            continue;
        }
        if in_fence {
            continue;
        }
        if t.starts_with('#') {
            let level = t.chars().take_while(|&c| c == '#').count();
            if (1..=4).contains(&level) {
                let title = t[level..].trim().trim_end_matches('#').trim();
                if !title.is_empty() {
                    headings.push((level, title.to_string(), t.to_string(), idx));
                }
            }
        }
    }

    let mut symbols = Vec::with_capacity(headings.len());
    for i in 0..headings.len() {
        let (level, title, sig, start) = &headings[i];
        let mut end_boundary = lines.len();
        for next in &headings[i + 1..] {
            if next.0 <= *level {
                end_boundary = next.3;
                break;
            }
        }
        let mut end = end_boundary.saturating_sub(1);
        while end > *start && lines[end].trim().is_empty() {
            end -= 1;
        }
        let mut body_preview = Vec::new();
        for line in &lines[(*start + 1)..=end.min(*start + 6)] {
            let lt = line.trim();
            if !lt.is_empty() && !lt.starts_with('#') && !lt.starts_with("```") {
                body_preview.push(lt);
            }
        }
        let summary = if body_preview.is_empty() {
            sig.clone()
        } else {
            format!("{sig} — {}", body_preview.join(" "))
        };
        symbols.push(ExtractedComponent {
            kind: "section".to_string(),
            symbol_name: title.clone(),
            signature: compact_text(sig, MAX_SIGNATURE_CHARS),
            imports: Vec::new(),
            summary: compact_text(&summary, MAX_SUMMARY_CHARS),
            line_start: (*start + 1) as i32,
            line_end: (end + 1) as i32,
        });
    }

    (Vec::new(), symbols)
}

// =========================================================================
// Lexing & Comment Helpers
// =========================================================================

fn collect_preceding_comments(lines: &[&str], decl_line: usize, prefixes: &[&str]) -> String {
    let mut collected = Vec::new();
    let mut idx = decl_line;
    let mut attr_bracket_depth = 0i32;
    while idx > 0 {
        idx -= 1;
        let t = lines[idx].trim();
        if attr_bracket_depth > 0 || (t.starts_with("#[") && !t.ends_with(']')) || t.ends_with(")]") {
            let closes = t.bytes().filter(|&b| b == b']').count() as i32;
            let opens = t.bytes().filter(|&b| b == b'[').count() as i32;
            attr_bracket_depth = (attr_bracket_depth + closes - opens).max(0);
            if t.starts_with("#[") {
                attr_bracket_depth = 0;
            }
            continue;
        }
        if t.starts_with("#[") {
            continue;
        }
        if let Some(pref) = prefixes.iter().find(|&&p| t.starts_with(p)) {
            let text = t[pref.len()..].trim();
            if !text.is_empty() {
                collected.push(text);
            }
        } else {
            break;
        }
    }
    collected.reverse();
    collected.join(" ")
}

fn strip_keyword<'a>(s: &'a str, kw: &str) -> Option<&'a str> {
    let rest = s.strip_prefix(kw)?;
    if rest.is_empty() || rest.starts_with(|c: char| !c.is_alphanumeric() && c != '_') {
        Some(rest.trim_start())
    } else {
        None
    }
}

fn take_ident(s: &str) -> Option<String> {
    let trimmed = s.trim_start();
    let mut chars = trimmed.chars();
    let first = chars.next()?;
    if !(first.is_ascii_alphabetic() || first == '_' || first == '$') {
        return None;
    }
    let mut end = first.len_utf8();
    for ch in chars {
        if ch.is_ascii_alphanumeric() || ch == '_' || ch == '$' {
            end += ch.len_utf8();
        } else {
            break;
        }
    }
    Some(trimmed[..end].to_string())
}

fn count_braces(s: &str) -> (i32, i32) {
    let mut opens = 0i32;
    let mut closes = 0i32;
    for b in s.bytes() {
        if b == b'{' {
            opens += 1;
        } else if b == b'}' {
            closes += 1;
        }
    }
    (opens, closes)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum LexLang {
    Rust,
    Go,
    Js,
}

fn strip_c_like_comments_and_strings(lines: &[&str], lang: LexLang) -> Vec<String> {
    let rust_mode = lang == LexLang::Rust;
    let mut out = Vec::with_capacity(lines.len());
    let mut block_comment_depth = 0usize;
    let mut in_raw_hashes: Option<usize> = None;
    let mut in_backtick = false;

    for line in lines {
        let bytes = line.as_bytes();
        let mut clean = String::with_capacity(bytes.len());
        let mut i = 0usize;

        while i < bytes.len() {
            if let Some(hashes) = in_raw_hashes {
                if bytes[i] == b'"'
                    && bytes[i + 1..].len() >= hashes
                    && bytes[i + 1..i + 1 + hashes].iter().all(|&b| b == b'#')
                {
                    clean.push('"');
                    i += 1 + hashes;
                    in_raw_hashes = None;
                } else {
                    clean.push(' ');
                    i += 1;
                }
                continue;
            }

            if block_comment_depth > 0 {
                if i + 1 < bytes.len() && bytes[i] == b'/' && bytes[i + 1] == b'*' {
                    if rust_mode {
                        block_comment_depth += 1;
                    }
                    i += 2;
                    continue;
                }
                if i + 1 < bytes.len() && bytes[i] == b'*' && bytes[i + 1] == b'/' {
                    block_comment_depth -= 1;
                    i += 2;
                    continue;
                }
                i += 1;
                continue;
            }

            if in_backtick {
                if lang == LexLang::Js && bytes[i] == b'\\' {
                    i += 2;
                    continue;
                }
                if bytes[i] == b'`' {
                    in_backtick = false;
                    clean.push('`');
                } else {
                    clean.push(' ');
                }
                i += 1;
                continue;
            }

            // Line comment
            if i + 1 < bytes.len() && bytes[i] == b'/' && bytes[i + 1] == b'/' {
                break;
            }
            // Block comment start
            if i + 1 < bytes.len() && bytes[i] == b'/' && bytes[i + 1] == b'*' {
                block_comment_depth += 1;
                i += 2;
                continue;
            }
            // Rust raw string r"..." / r#"..."# / br#"..."#
            if rust_mode
                && (bytes[i] == b'r' || (bytes[i] == b'b' && bytes.get(i + 1) == Some(&b'r')))
            {
                let start_r = if bytes[i] == b'b' { i + 1 } else { i };
                let prev_ok = i == 0
                    || !(bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_');
                if prev_ok {
                    let mut j = start_r + 1;
                    while j < bytes.len() && bytes[j] == b'#' {
                        j += 1;
                    }
                    if j < bytes.len() && bytes[j] == b'"' {
                        in_raw_hashes = Some(j - (start_r + 1));
                        clean.push('"');
                        i = j + 1;
                        continue;
                    }
                }
            }
            // Double-quoted string
            if bytes[i] == b'"' {
                clean.push('"');
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == b'\\' {
                        i += 2;
                        continue;
                    }
                    if bytes[i] == b'"' {
                        clean.push('"');
                        i += 1;
                        break;
                    }
                    i += 1;
                }
                continue;
            }
            // Backtick string (Go / TS)
            if !rust_mode && bytes[i] == b'`' {
                in_backtick = true;
                clean.push('`');
                i += 1;
                continue;
            }
            // Single-quoted literal (distinguish Rust `'a` lifetime from `'x'` char literal)
            if bytes[i] == b'\'' {
                if !rust_mode {
                    clean.push('\'');
                    i += 1;
                    while i < bytes.len() {
                        if bytes[i] == b'\\' {
                            i += 2;
                            continue;
                        }
                        if bytes[i] == b'\'' {
                            clean.push('\'');
                            i += 1;
                            break;
                        }
                        i += 1;
                    }
                    continue;
                } else if let Some(end_char) = rust_char_literal_end(bytes, i) {
                    clean.push_str("'_'");
                    i = end_char + 1;
                    continue;
                }
            }

            let ch = line[i..].chars().next().unwrap_or(' ');
            clean.push(ch);
            i += ch.len_utf8();
        }

        out.push(clean);
    }

    out
}

fn rust_char_literal_end(bytes: &[u8], open_idx: usize) -> Option<usize> {
    let rem = &bytes[open_idx + 1..];
    if rem.is_empty() {
        return None;
    }
    if rem[0] == b'\\' {
        // Escaped char literal: '\n', '\'', '\x7f', '\u{1234}'
        for (offset, &b) in rem.iter().enumerate().skip(2).take(12) {
            if b == b'\'' {
                return Some(open_idx + 1 + offset);
            }
        }
        return None;
    }
    // Single UTF-8 char followed by '\''
    let s = std::str::from_utf8(rem).ok()?;
    let ch = s.chars().next()?;
    let next_idx = ch.len_utf8();
    if rem.get(next_idx) == Some(&b'\'') {
        Some(open_idx + 1 + next_idx)
    } else {
        None
    }
}

fn strip_sql_comments_and_strings(lines: &[&str]) -> Vec<String> {
    let mut out = Vec::with_capacity(lines.len());
    let mut in_block_comment = false;
    let mut in_single_quote = false;

    for line in lines {
        let bytes = line.as_bytes();
        let mut clean = String::with_capacity(bytes.len());
        let mut i = 0usize;
        while i < bytes.len() {
            if in_block_comment {
                if i + 1 < bytes.len() && bytes[i] == b'*' && bytes[i + 1] == b'/' {
                    in_block_comment = false;
                    i += 2;
                } else {
                    i += 1;
                }
                continue;
            }
            if in_single_quote {
                if bytes[i] == b'\'' {
                    if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                        i += 2;
                        continue;
                    }
                    in_single_quote = false;
                    clean.push('\'');
                }
                i += 1;
                continue;
            }
            if i + 1 < bytes.len() && bytes[i] == b'-' && bytes[i + 1] == b'-' {
                break;
            }
            if i + 1 < bytes.len() && bytes[i] == b'/' && bytes[i + 1] == b'*' {
                in_block_comment = true;
                i += 2;
                continue;
            }
            if bytes[i] == b'\'' {
                in_single_quote = true;
                clean.push('\'');
                i += 1;
                continue;
            }
            let ch = line[i..].chars().next().unwrap_or(' ');
            clean.push(ch);
            i += ch.len_utf8();
        }
        out.push(clean);
    }

    out
}
