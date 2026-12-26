use duckdb::{OptionalExt, params, params_from_iter, types::Value as DuckValue};
use serde::Deserialize;
use serde_json::{Map, Value, json};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, Instant};

use crate::broker::{BrokerClient, BrokerContext};
use crate::config::{Config, FilesConfig, GateConfig, SourceConfig};
use crate::sources::{
    CheckFailure, FileCheckError, check_postgres_source_health, inspect_and_fingerprint_file,
    read_configured_source, recheck_source_meta,
};
use crate::store::Store;
use crate::types::{
    ClaimState, ContextLoomError, LimitsConfig, ObserveStatus, OnUnknown, Result, SourceKind,
    SourceMeta, StateEntry, StateMode, StateOutcome, WorkspaceStats, claim_node_id,
    is_safe_hook_path, normalize_claim_id, now_epoch_s, strip_control_chars,
};

static WATCH_STOPPED: AtomicBool = AtomicBool::new(false);

extern "C" fn handle_watch_signal(_sig: libc::c_int) {
    WATCH_STOPPED.store(true, Ordering::SeqCst);
}

pub fn handle_broker_op(
    ctx: &BrokerContext,
    workspace: &str,
    op: &str,
    params: Value,
) -> Option<Result<Value>> {
    match op {
        "read_source" => Some(handle_read_source(ctx, workspace, params)),
        "observe_file" => Some(handle_observe_file(ctx, workspace, params)),
        "gate_eval" => Some(handle_gate_eval(ctx, workspace, params)),
        "watch_tick" => Some(handle_watch_tick(ctx, workspace, params)),
        "doctor_info" => Some(handle_doctor_info(ctx, workspace)),
        _ => None,
    }
}

#[derive(Deserialize)]
struct ReadSourceParams {
    session_id: String,
    name: String,
    #[serde(default)]
    params: Option<Value>,
}

fn handle_read_source(ctx: &BrokerContext, workspace: &str, raw_params: Value) -> Result<Value> {
    let p: ReadSourceParams = parse_params(raw_params)?;
    if p.session_id.is_empty() {
        return Err(ContextLoomError::NoSession);
    }

    let cfg = ctx.config.as_ref().ok_or_else(|| {
        ContextLoomError::Config("contextloom.toml is required for read_source".to_string())
    })?;
    let src_cfg = cfg.source.get(&p.name).ok_or_else(|| {
        ContextLoomError::InvalidInput(format!("unknown configured source: {}", p.name))
    })?;

    let now = now_epoch_s();
    {
        let mut store = lock_store(ctx)?;
        if store.get_session(workspace, &p.session_id, now)?.is_none() {
            return Err(ContextLoomError::NoSession);
        }
    }

    for attempt in 0..4 {
        let ticket = {
            let mut store = lock_store(ctx)?;
            store.issue_ticket(workspace)?
        };

        let read_out = read_configured_source(
            &ctx.workspace_root,
            &p.name,
            src_cfg,
            p.params.as_ref(),
            &cfg.files,
            &cfg.limits,
        )?;

        let status = {
            let mut store = lock_store(ctx)?;
            store.observe_at(
                workspace,
                ticket,
                &read_out.meta.node_id,
                &read_out.fingerprint,
                Some(&p.session_id),
                cfg.limits.session_ttl_s,
                Some(&read_out.meta),
                now_epoch_s(),
            )?
        };

        if status != ObserveStatus::Retry {
            let mut out = Map::new();
            out.insert(
                "evidence_id".to_string(),
                Value::String(read_out.meta.node_id.clone()),
            );
            out.insert(
                "node_id".to_string(),
                Value::String(read_out.meta.node_id.clone()),
            );
            out.insert(
                "display_name".to_string(),
                Value::String(read_out.meta.display_name),
            );
            out.insert(
                "fingerprint".to_string(),
                Value::String(read_out.fingerprint),
            );
            if let Some(rows) = read_out.rows {
                out.insert("rows".to_string(), Value::Array(rows));
            }
            out.insert("value".to_string(), read_out.value);
            return Ok(Value::Object(out));
        }

        if attempt == 3 {
            break;
        }
    }

    Err(ContextLoomError::Source(format!(
        "source {} changed concurrently across retry limit",
        p.name
    )))
}

#[derive(Deserialize)]
struct ObserveFileParams {
    session_id: Option<String>,
    path: String,
    cwd: Option<String>,
    ttl_s: Option<i64>,
}

fn handle_observe_file(ctx: &BrokerContext, workspace: &str, raw_params: Value) -> Result<Value> {
    let p: ObserveFileParams = parse_params(raw_params)?;
    let default_files = FilesConfig::default();
    let default_limits = LimitsConfig::default();
    let files_cfg = ctx
        .config
        .as_ref()
        .map(|c| &c.files)
        .unwrap_or(&default_files);
    let limits = ctx
        .config
        .as_ref()
        .map(|c| &c.limits)
        .unwrap_or(&default_limits);

    let cwd_path = p.cwd.as_deref().filter(|s| !s.is_empty()).map(Path::new);
    let active_sid = p.session_id.as_deref().filter(|s| !s.is_empty());
    let effective_ttl = match (active_sid, p.ttl_s) {
        (Some(_), Some(ttl)) if ttl > 0 => ttl,
        (Some(_), Some(_)) => 0,
        (Some(_), None) => limits.session_ttl_s,
        (None, _) => 0,
    };
    let obs_sid = if effective_ttl > 0 { active_sid } else { None };

    for attempt in 0..4 {
        let ticket = {
            let mut store = lock_store(ctx)?;
            store.issue_ticket(workspace)?
        };

        let fp_res = match inspect_and_fingerprint_file(
            &ctx.workspace_root,
            cwd_path,
            &p.path,
            files_cfg,
            limits,
            false,
        ) {
            Ok(res) => res,
            Err(FileCheckError::Rejected(rej)) => {
                return Ok(json!({
                    "skipped": true,
                    "reason": rej.reason_code(),
                }));
            }
            Err(FileCheckError::Io(e)) => {
                return Err(ContextLoomError::Source(format!("file read error: {e}")));
            }
        };

        let meta = SourceMeta {
            node_id: fp_res.node_id.clone(),
            kind: SourceKind::File,
            source_name: None,
            locator_json: fp_res.locator_json.clone(),
            display_name: fp_res.repo_rel_path.clone(),
        };

        let status = {
            let mut store = lock_store(ctx)?;
            store.observe_at(
                workspace,
                ticket,
                &fp_res.node_id,
                &fp_res.fingerprint,
                obs_sid,
                effective_ttl,
                Some(&meta),
                now_epoch_s(),
            )?
        };

        if status != ObserveStatus::Retry {
            let safe_path = if is_safe_hook_path(&fp_res.repo_rel_path) {
                fp_res.repo_rel_path
            } else {
                fp_res.node_id.clone()
            };
            return Ok(json!({
                "skipped": false,
                "evidence_id": fp_res.node_id,
                "node_id": fp_res.node_id,
                "fingerprint": fp_res.fingerprint,
                "status": status,
                "safe_path": safe_path,
            }));
        }

        if attempt == 3 {
            break;
        }
    }

    Err(ContextLoomError::Source(
        "file changed concurrently across retry limit".to_string(),
    ))
}

#[derive(Deserialize)]
struct GateEvalParams {
    session_id: String,
    ttl_s: Option<i64>,
}

#[derive(Debug, Clone)]
struct UnknownSourceRecord {
    node_id: String,
    display_name: String,
    kind: SourceKind,
    reason: String,
    claim_ids: Vec<String>,
}

fn handle_gate_eval(ctx: &BrokerContext, workspace: &str, raw_params: Value) -> Result<Value> {
    let p: GateEvalParams = parse_params(raw_params)?;
    let default_gate = GateConfig::default();
    let default_limits = LimitsConfig::default();
    let gate_cfg = ctx.config.as_ref().map(|c| &c.gate).unwrap_or(&default_gate);
    let limits = ctx
        .config
        .as_ref()
        .map(|c| &c.limits)
        .unwrap_or(&default_limits);
    let session_ttl_s = p.ttl_s.unwrap_or(limits.session_ttl_s);

    if p.session_id.is_empty() {
        return Ok(unknown_session_gate_reply(gate_cfg.on_unknown));
    }

    let now = now_epoch_s();
    let gate_deadline = Instant::now() + Duration::from_millis(limits.gate_timeout_ms.max(1));

    // Step 1 (under Store lock): fetch source IDs behind session claims + SourceMeta + initial tickets.
    let (sources_to_check, mut unknown_map) = {
        let mut store = lock_store(ctx)?;
        let outcome = store.state_at(
            workspace,
            StateMode::Sources,
            &p.session_id,
            &[],
            session_ttl_s,
            now,
        )?;
        let source_ids = match outcome {
            StateOutcome::NoSession => {
                return Ok(unknown_session_gate_reply(gate_cfg.on_unknown));
            }
            StateOutcome::Sources(ids) => ids,
            StateOutcome::Claims(_) => Vec::new(),
        };

        let metas = store.get_sources_by_ids(workspace, &source_ids)?;
        let mut meta_by_id: BTreeMap<String, SourceMeta> =
            metas.into_iter().map(|m| (m.node_id.clone(), m)).collect();

        let mut to_check = Vec::new();
        let mut missing_unknowns: BTreeMap<String, UnknownSourceRecord> = BTreeMap::new();
        for sid in source_ids {
            if let Some(meta) = meta_by_id.remove(&sid) {
                let ticket = store.issue_ticket(workspace)?;
                to_check.push((meta, ticket));
            } else {
                missing_unknowns.insert(
                    sid.clone(),
                    UnknownSourceRecord {
                        node_id: sid.clone(),
                        display_name: sid,
                        kind: SourceKind::File,
                        reason: "missing_source_metadata".to_string(),
                        claim_ids: Vec::new(),
                    },
                );
            }
        }
        (to_check, missing_unknowns)
    };
    // Store mutex is released here before any external source I/O.

    // Step 2: parallel source re-checks + observe(session=None, ttl=0) with up to 3 retries.
    let mut pending = sources_to_check;
    for attempt in 0..4 {
        if pending.is_empty() {
            break;
        }
        if Instant::now() >= gate_deadline {
            for (meta, _) in pending.drain(..) {
                record_unknown_source(&mut unknown_map, &meta, "timeout");
            }
            break;
        }

        let results = run_parallel_rechecks(ctx, pending, limits, gate_deadline);
        let mut retry_metas: Vec<SourceMeta> = Vec::new();

        {
            let mut store = lock_store(ctx)?;
            let obs_now = now_epoch_s();
            for (meta, _ticket, check_res) in results {
                match check_res {
                    Ok((updated_meta, fp)) => {
                        let status = store.observe_at(
                            workspace,
                            _ticket,
                            &updated_meta.node_id,
                            &fp,
                            None,
                            0,
                            Some(&updated_meta),
                            obs_now,
                        )?;
                        if status == ObserveStatus::Retry {
                            retry_metas.push(updated_meta);
                        }
                    }
                    Err(failure) => {
                        record_unknown_source(&mut unknown_map, &meta, failure.code());
                    }
                }
            }

            if retry_metas.is_empty() || attempt == 3 || Instant::now() >= gate_deadline {
                for meta in retry_metas.drain(..) {
                    record_unknown_source(&mut unknown_map, &meta, "concurrent_retry_exhausted");
                }
                pending = Vec::new();
            } else {
                let mut next_round = Vec::with_capacity(retry_metas.len());
                for meta in retry_metas {
                    let t = store.issue_ticket(workspace)?;
                    next_round.push((meta, t));
                }
                pending = next_round;
            }
        }
    }

    // Step 3 (under Store lock): evaluate Gate state and resolve sanitized metadata.
    let eval_now = now_epoch_s();
    let (gate_entries, claim_authors, source_meta_map, unknown_claim_links) = {
        let mut store = lock_store(ctx)?;
        let outcome = store.state_at(
            workspace,
            StateMode::Gate,
            &p.session_id,
            &[],
            session_ttl_s,
            eval_now,
        )?;
        let entries = match outcome {
            StateOutcome::NoSession => {
                return Ok(unknown_session_gate_reply(gate_cfg.on_unknown));
            }
            StateOutcome::Claims(v) => v,
            StateOutcome::Sources(_) => Vec::new(),
        };

        let mut claim_ids: Vec<String> = entries.iter().map(|e| e.id.clone()).collect();
        let unknown_ids: Vec<String> = unknown_map.keys().cloned().collect();
        let unknown_links =
            query_session_claims_for_sources(&store, workspace, &p.session_id, &unknown_ids)?;
        for cids in unknown_links.values() {
            claim_ids.extend(cids.iter().cloned());
        }

        let authors = query_claim_authors(&store, workspace, &claim_ids)?;

        let mut src_ids_needed: BTreeSet<String> = BTreeSet::new();
        for entry in &entries {
            for ch in &entry.changed {
                if ch.starts_with("s:") {
                    src_ids_needed.insert(ch.clone());
                }
            }
        }
        let needed_vec: Vec<String> = src_ids_needed.into_iter().collect();
        let metas = store.get_sources_by_ids(workspace, &needed_vec)?;
        let meta_map: BTreeMap<String, SourceMeta> =
            metas.into_iter().map(|m| (m.node_id.clone(), m)).collect();

        (entries, authors, meta_map, unknown_links)
    };

    for (node_id, cids) in unknown_claim_links {
        if let Some(rec) = unknown_map.get_mut(&node_id) {
            rec.claim_ids = cids;
        }
    }

    Ok(build_gate_decision_reply(
        gate_cfg.on_unknown,
        gate_entries,
        &claim_authors,
        &source_meta_map,
        unknown_map,
    ))
}

fn unknown_session_gate_reply(on_unknown: OnUnknown) -> Value {
    let decision = on_unknown_decision(on_unknown);
    let reason = "ContextLoom session is missing or expired; evidence state is unknown.";
    let mut out = Map::new();
    out.insert("decision".to_string(), Value::String(decision.to_string()));
    out.insert("state".to_string(), Value::String("unknown".to_string()));
    out.insert("reason".to_string(), Value::String(reason.to_string()));
    if decision == "allow" {
        out.insert("notice".to_string(), Value::String(reason.to_string()));
    }
    out.insert("blocking_claims".to_string(), Value::Array(Vec::new()));
    out.insert("suspect_claims".to_string(), Value::Array(Vec::new()));
    out.insert("unknown_sources".to_string(), Value::Array(Vec::new()));
    Value::Object(out)
}

fn on_unknown_decision(on_unknown: OnUnknown) -> &'static str {
    match on_unknown {
        OnUnknown::Ask => "ask",
        OnUnknown::Deny => "deny",
        OnUnknown::Allow => "allow",
    }
}

fn record_unknown_source(
    map: &mut BTreeMap<String, UnknownSourceRecord>,
    meta: &SourceMeta,
    reason: &str,
) {
    let display_name = safe_source_label(meta);
    map.entry(meta.node_id.clone())
        .or_insert_with(|| UnknownSourceRecord {
            node_id: meta.node_id.clone(),
            display_name,
            kind: meta.kind,
            reason: reason.to_string(),
            claim_ids: Vec::new(),
        });
}

fn run_parallel_rechecks(
    ctx: &BrokerContext,
    items: Vec<(SourceMeta, i64)>,
    limits: &LimitsConfig,
    gate_deadline: Instant,
) -> Vec<(
    SourceMeta,
    i64,
    std::result::Result<(SourceMeta, String), CheckFailure>,
)> {
    let total = items.len();
    let workers = total.min(limits.parallel_checks.max(1));
    let queue = Arc::new(Mutex::new(VecDeque::from(items)));
    let (tx, rx) = mpsc::channel();
    let mut completed: BTreeMap<
        String,
        (
            SourceMeta,
            i64,
            std::result::Result<(SourceMeta, String), CheckFailure>,
        ),
    > = BTreeMap::new();

    for _ in 0..workers {
        let queue_c = Arc::clone(&queue);
        let tx_c = tx.clone();
        let root = ctx.workspace_root.clone();
        let cfg = ctx.config.clone();
        let source_timeout_ms = limits.source_timeout_ms.max(1);
        std::thread::spawn(move || {
            loop {
                let next_item = {
                    let mut guard = match queue_c.lock() {
                        Ok(g) => g,
                        Err(_) => break,
                    };
                    guard.pop_front()
                };
                let Some((meta, ticket)) = next_item else {
                    break;
                };
                let now = Instant::now();
                if now >= gate_deadline {
                    let _ = tx_c.send((
                        meta,
                        ticket,
                        Err(CheckFailure::SourceError {
                            code: "timeout",
                            detail: "gate_timeout_ms exceeded".to_string(),
                        }),
                    ));
                    continue;
                }
                let rem_ms = gate_deadline
                    .saturating_duration_since(now)
                    .as_millis()
                    .max(1) as u64;
                let eff_timeout = source_timeout_ms.min(rem_ms);
                let res = recheck_source_meta(&root, cfg.as_ref(), &meta, eff_timeout);
                let _ = tx_c.send((meta, ticket, res));
            }
        });
    }
    drop(tx);

    while completed.len() < total {
        let now = Instant::now();
        if now >= gate_deadline {
            break;
        }
        let rem = gate_deadline.saturating_duration_since(now);
        match rx.recv_timeout(rem) {
            Ok((meta, ticket, res)) => {
                completed.insert(meta.node_id.clone(), (meta, ticket, res));
            }
            Err(_) => break,
        }
    }

    // Any items still queued or still executing past gate_deadline become timeout unknowns.
    if let Ok(mut guard) = queue.lock() {
        while let Some((meta, ticket)) = guard.pop_front() {
            completed.entry(meta.node_id.clone()).or_insert((
                meta,
                ticket,
                Err(CheckFailure::SourceError {
                    code: "timeout",
                    detail: "gate_timeout_ms exceeded".to_string(),
                }),
            ));
        }
    }

    // Note: workers running a stalled source are not joined past gate_deadline so the gate honors
    // its latency bound; finished results already arrived via `rx`.
    completed.into_values().collect()
}

fn build_gate_decision_reply(
    on_unknown: OnUnknown,
    entries: Vec<StateEntry>,
    claim_authors: &BTreeMap<String, String>,
    source_meta_map: &BTreeMap<String, SourceMeta>,
    unknown_map: BTreeMap<String, UnknownSourceRecord>,
) -> Value {
    let mut blocking_claims = Vec::new();
    let mut suspect_claims = Vec::new();
    let mut blocking_summaries = Vec::new();
    let mut suspect_summaries = Vec::new();

    for entry in entries {
        let author = claim_authors
            .get(&entry.id)
            .map(|a| sanitize_author(a))
            .unwrap_or_else(|| "agent".to_string());
        let mut changed_sources = Vec::new();
        let mut source_labels = Vec::new();
        for node_id in &entry.changed {
            if node_id.starts_with("c:") {
                changed_sources.push(json!({
                    "node_id": node_id,
                    "display_name": node_id,
                    "kind": "claim",
                }));
                source_labels.push(node_id.clone());
            } else if let Some(meta) = source_meta_map.get(node_id) {
                let label = safe_source_label(meta);
                changed_sources.push(json!({
                    "node_id": node_id,
                    "display_name": label,
                    "kind": meta.kind.as_str(),
                }));
                source_labels.push(label);
            } else {
                changed_sources.push(json!({
                    "node_id": node_id,
                    "display_name": node_id,
                    "kind": "file",
                }));
                source_labels.push(node_id.clone());
            }
        }
        let claim_node = claim_node_id(&entry.id);
        let summary = format!(
            "{} (by {}; changed: {})",
            claim_node,
            author,
            if source_labels.is_empty() {
                "evidence".to_string()
            } else {
                source_labels.join(", ")
            }
        );

        let item = json!({
            "claim_id": entry.id,
            "node_id": claim_node,
            "author": author,
            "state": entry.state,
            "changed_sources": changed_sources,
        });
        match entry.state {
            ClaimState::Stale => {
                blocking_claims.push(item);
                blocking_summaries.push(summary);
            }
            ClaimState::Suspect => {
                suspect_claims.push(item);
                suspect_summaries.push(summary);
            }
            ClaimState::Fresh | ClaimState::Unknown => {}
        }
    }

    let mut unknown_sources = Vec::new();
    let mut unknown_summaries = Vec::new();
    for rec in unknown_map.into_values() {
        unknown_summaries.push(format!("{} ({})", rec.display_name, rec.reason));
        unknown_sources.push(json!({
            "node_id": rec.node_id,
            "display_name": rec.display_name,
            "kind": rec.kind.as_str(),
            "reason": rec.reason,
            "claim_ids": rec.claim_ids,
        }));
    }

    let (decision, state, reason, notice) = if !blocking_claims.is_empty() {
        let mut msg = format!(
            "Blocked by stale claims: {}. Re-read changed evidence and update conclusions before proceeding.",
            blocking_summaries.join("; ")
        );
        if !unknown_summaries.is_empty() {
            msg.push_str(&format!(
                " Unverified sources: {}.",
                unknown_summaries.join(", ")
            ));
        }
        ("deny", "stale", msg, None)
    } else if !unknown_sources.is_empty() {
        let dec = on_unknown_decision(on_unknown);
        let mut msg = format!(
            "Evidence sources could not be verified: {}.",
            unknown_summaries.join(", ")
        );
        if !suspect_summaries.is_empty() {
            msg.push_str(&format!(
                " Suspect inferred claims: {}.",
                suspect_summaries.join("; ")
            ));
        }
        let n = if dec == "allow" {
            Some(msg.clone())
        } else {
            None
        };
        (dec, "unknown", msg, n)
    } else if !suspect_claims.is_empty() {
        let msg = format!(
            "Inferred evidence changed for suspect claims: {}. Re-check before relying on them.",
            suspect_summaries.join("; ")
        );
        (
            "allow",
            "suspect",
            "Allowed with notice: inferred evidence changed.".to_string(),
            Some(msg),
        )
    } else {
        (
            "allow",
            "fresh",
            "All referenced evidence is fresh.".to_string(),
            None,
        )
    };

    let mut out = Map::new();
    out.insert("decision".to_string(), Value::String(decision.to_string()));
    out.insert("state".to_string(), Value::String(state.to_string()));
    out.insert("reason".to_string(), Value::String(reason));
    if let Some(n) = notice {
        out.insert("notice".to_string(), Value::String(n));
    }
    out.insert("blocking_claims".to_string(), Value::Array(blocking_claims));
    out.insert("suspect_claims".to_string(), Value::Array(suspect_claims));
    out.insert("unknown_sources".to_string(), Value::Array(unknown_sources));
    Value::Object(out)
}

pub fn sanitize_author(raw: &str) -> String {
    let cleaned = strip_control_chars(raw);
    let trimmed = cleaned.trim();
    if !trimmed.is_empty()
        && trimmed.len() <= 64
        && trimmed.bytes().all(|b| {
            b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.' | b'@' | b'+')
        })
    {
        trimmed.to_string()
    } else {
        "agent".to_string()
    }
}

pub fn safe_source_label(meta: &SourceMeta) -> String {
    match meta.kind {
        SourceKind::Postgres => meta
            .source_name
            .as_deref()
            .filter(|s| is_safe_hook_path(s))
            .map(ToString::to_string)
            .unwrap_or_else(|| meta.node_id.clone()),
        SourceKind::File => {
            if is_safe_hook_path(&meta.display_name) {
                meta.display_name.clone()
            } else {
                meta.node_id.clone()
            }
        }
    }
}

fn query_claim_authors(
    store: &Store,
    ws: &str,
    claim_ids: &[String],
) -> Result<BTreeMap<String, String>> {
    if claim_ids.is_empty() {
        return Ok(BTreeMap::new());
    }
    let unique: Vec<String> = claim_ids
        .iter()
        .map(|s| normalize_claim_id(s).to_string())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let ph = vec!["?"; unique.len()].join(", ");
    let sql = format!(
        "SELECT claim_id, author FROM claims WHERE workspace = ? AND claim_id IN ({ph})"
    );
    let mut vals = Vec::with_capacity(1 + unique.len());
    vals.push(DuckValue::Text(ws.to_string()));
    for id in unique {
        vals.push(DuckValue::Text(id));
    }
    let mut stmt = store
        .conn()
        .prepare(&sql)
        .map_err(|e| ContextLoomError::Store(e.to_string()))?;
    let mut rows = stmt
        .query(params_from_iter(vals))
        .map_err(|e| ContextLoomError::Store(e.to_string()))?;
    let mut out = BTreeMap::new();
    while let Some(row) = rows.next().map_err(|e| ContextLoomError::Store(e.to_string()))? {
        let cid: String = row.get(0).map_err(|e| ContextLoomError::Store(e.to_string()))?;
        let author: String = row.get(1).map_err(|e| ContextLoomError::Store(e.to_string()))?;
        out.insert(cid, author);
    }
    Ok(out)
}

fn query_session_claims_for_sources(
    store: &Store,
    ws: &str,
    session_id: &str,
    source_node_ids: &[String],
) -> Result<BTreeMap<String, Vec<String>>> {
    if source_node_ids.is_empty() {
        return Ok(BTreeMap::new());
    }
    let ph = vec!["?"; source_node_ids.len()].join(", ");
    let sql = format!(
        "SELECT DISTINCT cb.node_id, cb.claim_id
         FROM session_reads c_sr
         JOIN claims c
           ON c.workspace = c_sr.workspace
          AND c.claim_id = substr(c_sr.node_id, 3)
         JOIN claim_basis cb
           ON cb.workspace = c.workspace
          AND cb.claim_id = c.claim_id
         WHERE c_sr.workspace = ?
           AND c_sr.session_id = ?
           AND c_sr.node_id LIKE 'c:%'
           AND cb.node_id IN ({ph})
         ORDER BY cb.node_id ASC, cb.claim_id ASC"
    );
    let mut vals = Vec::with_capacity(2 + source_node_ids.len());
    vals.push(DuckValue::Text(ws.to_string()));
    vals.push(DuckValue::Text(session_id.to_string()));
    for id in source_node_ids {
        vals.push(DuckValue::Text(id.clone()));
    }
    let mut stmt = store
        .conn()
        .prepare(&sql)
        .map_err(|e| ContextLoomError::Store(e.to_string()))?;
    let mut rows = stmt
        .query(params_from_iter(vals))
        .map_err(|e| ContextLoomError::Store(e.to_string()))?;
    let mut out: BTreeMap<String, Vec<String>> = BTreeMap::new();
    while let Some(row) = rows.next().map_err(|e| ContextLoomError::Store(e.to_string()))? {
        let nid: String = row.get(0).map_err(|e| ContextLoomError::Store(e.to_string()))?;
        let cid: String = row.get(1).map_err(|e| ContextLoomError::Store(e.to_string()))?;
        out.entry(nid).or_default().push(cid);
    }
    Ok(out)
}

#[derive(Deserialize)]
struct WatchTickParams {
    batch: Option<usize>,
}

fn handle_watch_tick(ctx: &BrokerContext, workspace: &str, raw_params: Value) -> Result<Value> {
    let p: WatchTickParams = parse_params(raw_params)?;
    let default_limits = LimitsConfig::default();
    let limits = ctx
        .config
        .as_ref()
        .map(|c| &c.limits)
        .unwrap_or(&default_limits);
    let batch = p.batch.unwrap_or(limits.prune_batch);
    let deadline = Instant::now() + Duration::from_millis(limits.gate_timeout_ms.max(1));

    let (pruned, mut pending) = {
        let mut store = lock_store(ctx)?;
        let pruned = store.prune_at(workspace, batch, now_epoch_s())?;
        let live = store.list_live_source_nodes(workspace)?;
        let mut items = Vec::with_capacity(live.len());
        for meta in live {
            let t = store.issue_ticket(workspace)?;
            items.push((meta, t));
        }
        (pruned, items)
    };

    let mut changed = Vec::new();
    let mut errors = Vec::new();

    for attempt in 0..4 {
        if pending.is_empty() || Instant::now() >= deadline {
            break;
        }
        let results = run_parallel_rechecks(ctx, pending, limits, deadline);
        let mut retry_metas = Vec::new();
        {
            let mut store = lock_store(ctx)?;
            let now = now_epoch_s();
            for (meta, ticket, res) in results {
                match res {
                    Ok((updated_meta, fp)) => {
                        let status = store.observe_at(
                            workspace,
                            ticket,
                            &updated_meta.node_id,
                            &fp,
                            None,
                            0,
                            Some(&updated_meta),
                            now,
                        )?;
                        match status {
                            ObserveStatus::Changed => {
                                changed.push(json!({
                                    "node_id": updated_meta.node_id,
                                    "display_name": safe_source_label(&updated_meta),
                                    "fingerprint": fp,
                                }));
                            }
                            ObserveStatus::Retry => retry_metas.push(updated_meta),
                            ObserveStatus::Ok => {}
                        }
                    }
                    Err(failure) => {
                        errors.push(json!({
                            "node_id": meta.node_id,
                            "display_name": safe_source_label(&meta),
                            "reason": failure.code(),
                        }));
                    }
                }
            }
            if retry_metas.is_empty() || attempt == 3 || Instant::now() >= deadline {
                pending = Vec::new();
            } else {
                let mut next = Vec::with_capacity(retry_metas.len());
                for meta in retry_metas {
                    let t = store.issue_ticket(workspace)?;
                    next.push((meta, t));
                }
                pending = next;
            }
        }
    }

    Ok(json!({
        "pruned": pruned,
        "changed": changed,
        "errors": errors,
    }))
}

fn handle_doctor_info(ctx: &BrokerContext, workspace: &str) -> Result<Value> {
    let store = lock_store(ctx)?;
    let now = now_epoch_s();
    let stats = store.health_stats(workspace, now)?;
    let indexed_files: i64 = store
        .conn()
        .query_row(
            "SELECT COUNT(*) FROM component_files WHERE workspace = ?",
            params![workspace],
            |r| r.get(0),
        )
        .map_err(|e| ContextLoomError::Store(e.to_string()))?;
    let meta_row: Option<(String, i32, i64)> = store
        .conn()
        .query_row(
            "SELECT embedder, embed_dim, last_scan_at FROM component_index_meta WHERE workspace = ?",
            params![workspace],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()
        .map_err(|e| ContextLoomError::Store(e.to_string()))?;

    let index_meta = meta_row.map(|(embedder, dim, last_scan_at)| {
        json!({
            "embedder": embedder,
            "embed_dim": dim,
            "last_scan_at": last_scan_at,
        })
    });

    Ok(json!({
        "stats": stats,
        "indexed_files": indexed_files,
        "index_meta": index_meta,
    }))
}

fn parse_params<T: for<'de> Deserialize<'de>>(params: Value) -> Result<T> {
    serde_json::from_value(params)
        .map_err(|e| ContextLoomError::InvalidInput(format!("invalid params: {e}")))
}

fn lock_store(ctx: &BrokerContext) -> Result<std::sync::MutexGuard<'_, Store>> {
    ctx.store
        .lock()
        .map_err(|_| ContextLoomError::Broker("store mutex poisoned".to_string()))
}

fn discover_workspace(workspace_root: Option<&Path>) -> Result<(PathBuf, String, Option<Config>)> {
    let start = match workspace_root {
        Some(p) => p.to_path_buf(),
        None => std::env::current_dir()?,
    };
    if let Some((root, cfg)) = Config::discover(&start)? {
        let ws = cfg.workspace.clone();
        Ok((root, ws, Some(cfg)))
    } else {
        Ok((start, "default".to_string(), None))
    }
}

// =========================================================================
// CLI Subcommands: why, watch, demo, doctor
// =========================================================================

pub fn cli_why(args: &[String]) -> Result<i32> {
    let mut claim_id: Option<String> = None;
    let mut json_out = false;
    let mut workspace_root: Option<PathBuf> = None;

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--help" | "-h" => {
                eprintln!("Usage: contextloom why <claim_id> [--workspace-root DIR] [--json]");
                return Ok(0);
            }
            "--json" => json_out = true,
            "--workspace-root" => {
                i += 1;
                let v = args.get(i).ok_or_else(|| {
                    ContextLoomError::InvalidInput("--workspace-root requires a path".to_string())
                })?;
                workspace_root = Some(PathBuf::from(v));
            }
            other if other.starts_with('-') => {
                return Err(ContextLoomError::InvalidInput(format!(
                    "unknown why option: {other}"
                )));
            }
            val => {
                if claim_id.is_some() {
                    return Err(ContextLoomError::InvalidInput(
                        "unexpected extra positional argument for why".to_string(),
                    ));
                }
                claim_id = Some(val.to_string());
            }
        }
        i += 1;
    }

    let cid = claim_id.ok_or_else(|| {
        ContextLoomError::InvalidInput("missing <claim_id> argument for why".to_string())
    })?;
    let (root, ws, _) = discover_workspace(workspace_root.as_deref())?;
    let mut client = BrokerClient::new(&root, &ws);
    let report = client.why(&cid)?;

    let Some(rep) = report else {
        return Err(ContextLoomError::InvalidInput(format!(
            "claim not found: {cid}"
        )));
    };

    if json_out {
        println!("{}", serde_json::to_string_pretty(&rep)?);
        return Ok(0);
    }

    println!("Claim:   {}", claim_node_id(&rep.claim.claim_id));
    println!("State:   {:?}", rep.state);
    println!("Author:  {}", strip_control_chars(&rep.claim.author));
    println!("Tool:    {}", strip_control_chars(&rep.claim.tool));
    println!("Session: {}", strip_control_chars(&rep.claim.session_id));
    println!("Text:    {}", strip_control_chars(&rep.claim.claim_text));
    if !rep.changed.is_empty() {
        println!("Changed: {}", rep.changed.join(", "));
    }
    println!("Basis ({}):", rep.basis.len());
    for entry in &rep.basis {
        let mode = if entry.declared { "declared" } else { "inferred" };
        let cur = entry.current_fingerprint.as_deref().unwrap_or("<missing>");
        let name = entry
            .source
            .as_ref()
            .map(safe_source_label)
            .unwrap_or_else(|| entry.node_id.clone());
        println!(
            "  - {} ({}, {}) expected={} current={}",
            entry.node_id, mode, name, entry.expected_fingerprint, cur
        );
    }
    if !rep.events.is_empty() {
        println!("Recent events ({}):", rep.events.len());
        for ev in rep.events.iter().take(15) {
            let detail = ev.detail.as_deref().unwrap_or("");
            println!(
                "  #{} [{}] {} {} {}",
                ev.event_seq, ev.created_at, ev.ev, ev.node_id, detail
            );
        }
    }
    Ok(0)
}

pub fn cli_watch(args: &[String]) -> Result<i32> {
    let mut interval_s: u64 = 5;
    let mut once = false;
    let mut max_ticks: Option<usize> = None;
    let mut json_out = false;
    let mut workspace_root: Option<PathBuf> = None;

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--help" | "-h" => {
                eprintln!(
                    "Usage: contextloom watch [--interval SECS] [--once] [--max-ticks N] [--workspace-root DIR] [--json]"
                );
                return Ok(0);
            }
            "--once" => once = true,
            "--json" => json_out = true,
            "--interval" => {
                i += 1;
                let v = args.get(i).ok_or_else(|| {
                    ContextLoomError::InvalidInput("--interval requires seconds".to_string())
                })?;
                interval_s = v.parse::<u64>().map_err(|e| {
                    ContextLoomError::InvalidInput(format!("invalid --interval {v:?}: {e}"))
                })?;
                if interval_s == 0 {
                    return Err(ContextLoomError::InvalidInput(
                        "--interval must be > 0".to_string(),
                    ));
                }
            }
            "--max-ticks" => {
                i += 1;
                let v = args.get(i).ok_or_else(|| {
                    ContextLoomError::InvalidInput("--max-ticks requires a count".to_string())
                })?;
                max_ticks = Some(v.parse::<usize>().map_err(|e| {
                    ContextLoomError::InvalidInput(format!("invalid --max-ticks {v:?}: {e}"))
                })?);
            }
            "--workspace-root" => {
                i += 1;
                let v = args.get(i).ok_or_else(|| {
                    ContextLoomError::InvalidInput("--workspace-root requires a path".to_string())
                })?;
                workspace_root = Some(PathBuf::from(v));
            }
            other => {
                return Err(ContextLoomError::InvalidInput(format!(
                    "unknown watch option: {other}"
                )));
            }
        }
        i += 1;
    }

    WATCH_STOPPED.store(false, Ordering::SeqCst);
    unsafe {
        let mut sa: libc::sigaction = std::mem::zeroed();
        sa.sa_sigaction = handle_watch_signal as *const () as usize;
        libc::sigemptyset(&mut sa.sa_mask);
        sa.sa_flags = 0;
        libc::sigaction(libc::SIGINT, &sa, std::ptr::null_mut());
        libc::sigaction(libc::SIGTERM, &sa, std::ptr::null_mut());
    }

    let (root, ws, _) = discover_workspace(workspace_root.as_deref())?;
    let mut client = BrokerClient::new(&root, &ws);
    let mut ticks = 0usize;

    loop {
        if WATCH_STOPPED.load(Ordering::SeqCst) {
            break;
        }
        let tick_res = client.call("watch_tick", json!({}))?;
        ticks += 1;

        if json_out {
            println!("{}", serde_json::to_string(&tick_res)?);
        } else {
            let pruned = tick_res.get("pruned").and_then(Value::as_u64).unwrap_or(0);
            if pruned > 0 {
                println!("[watch] pruned {pruned} expired claim(s)");
            }
            if let Some(changes) = tick_res.get("changed").and_then(Value::as_array) {
                for item in changes {
                    let name = item
                        .get("display_name")
                        .and_then(Value::as_str)
                        .unwrap_or("?");
                    let nid = item.get("node_id").and_then(Value::as_str).unwrap_or("?");
                    println!("[watch] CHANGED {name} ({nid})");
                }
            }
            if let Some(errs) = tick_res.get("errors").and_then(Value::as_array) {
                for item in errs {
                    let name = item
                        .get("display_name")
                        .and_then(Value::as_str)
                        .unwrap_or("?");
                    let reason = item
                        .get("reason")
                        .and_then(Value::as_str)
                        .unwrap_or("unknown");
                    println!("[watch] UNKNOWN {name}: {reason}");
                }
            }
        }

        if once || max_ticks.is_some_and(|m| ticks >= m) {
            break;
        }
        for _ in 0..(interval_s * 10) {
            if WATCH_STOPPED.load(Ordering::SeqCst) {
                break;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    Ok(0)
}

pub fn cli_demo(args: &[String]) -> Result<i32> {
    let mut use_postgres = false;
    let mut dsn_override: Option<String> = None;
    let mut json_out = false;

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--help" | "-h" => {
                eprintln!("Usage: contextloom demo [--postgres] [--dsn DSN] [--json]");
                return Ok(0);
            }
            "--postgres" => use_postgres = true,
            "--json" => json_out = true,
            "--dsn" => {
                i += 1;
                let v = args.get(i).ok_or_else(|| {
                    ContextLoomError::InvalidInput("--dsn requires a Postgres DSN".to_string())
                })?;
                dsn_override = Some(v.clone());
                use_postgres = true;
            }
            other => {
                return Err(ContextLoomError::InvalidInput(format!(
                    "unknown demo option: {other}"
                )));
            }
        }
        i += 1;
    }

    let tmp_dir = create_unique_demo_dir()?;
    let _cleanup = DemoDirGuard(tmp_dir.clone());
    let order_path = tmp_dir.join("order_42.json");
    std::fs::write(
        &order_path,
        r#"{"order_id": 42, "status": "paid", "total": "49.00"}"#,
    )?;

    let mut config_toml = String::from(
        "workspace = \"demo\"\n\n[gate]\non_unknown = \"ask\"\n\n[files]\nallow_gitignored = true\n",
    );
    if use_postgres {
        let dsn = dsn_override
            .or_else(|| std::env::var("CONTEXTLOOM_DEMO_DSN").ok())
            .ok_or_else(|| {
                ContextLoomError::InvalidInput(
                    "--postgres requires --dsn <DSN> or CONTEXTLOOM_DEMO_DSN env var".to_string(),
                )
            })?;
        // Validate DSN connectivity via check_postgres_source_health semantics without storing secret in config.
        let env_key = "CONTEXTLOOM_DEMO_DSN";
        // Safe in single-process CLI demo execution before spawning worker threads.
        unsafe { std::env::set_var(env_key, dsn) };
        config_toml.push_str(
            "\n[source.pg_check]\nkind = \"postgres\"\ndsn_env = \"CONTEXTLOOM_DEMO_DSN\"\nquery = \"SELECT 1 AS ok\"\n",
        );
    }

    let cfg = Config::from_toml_str(&config_toml)?;
    let store = Store::open(&tmp_dir.join("demo.duckdb"))?;
    let ctx = BrokerContext {
        store: Mutex::new(store),
        workspace_root: tmp_dir.clone(),
        default_workspace: cfg.workspace.clone(),
        config: Some(cfg.clone()),
    };

    if use_postgres {
        let Some(SourceConfig::Postgres(pg)) = cfg.source.get("pg_check") else {
            unreachable!();
        };
        check_postgres_source_health("pg_check", pg, cfg.limits.source_timeout_ms)?;
    }

    let now = now_epoch_s();
    {
        let mut s = lock_store(&ctx)?;
        s.open_session_at("demo", "claude-1", "claude", tmp_dir.to_str().unwrap_or("."), 3600, now)?;
        s.open_session_at("demo", "omp-2", "omp", tmp_dir.to_str().unwrap_or("."), 3600, now)?;
    }

    // 1. Agent 1 (claude) reads order_42.json and records a claim.
    let obs1 = handle_observe_file(
        &ctx,
        "demo",
        json!({"session_id": "claude-1", "path": "order_42.json"}),
    )?;
    let node_id = obs1
        .get("node_id")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();
    let claim_id = "demo-claim-0001";
    {
        let mut s = lock_store(&ctx)?;
        let res = s.claim_at(
            "demo",
            claim_id,
            "claude-1",
            "Order 42 status is paid and qualifies for refund",
            "planner",
            "claude",
            std::slice::from_ref(&node_id),
            &[],
            &cfg.limits,
            now,
        )?;
        if !res.is_ok() {
            return Err(ContextLoomError::Store(format!("demo claim failed: {res:?}")));
        }
        // 2. Agent 2 (omp) recalls the claim.
        let recalled = s.recall_claims_at("demo", "omp-2", &[node_id.clone()], None, 10, 3600, now)?;
        if recalled.is_empty() {
            return Err(ContextLoomError::Store("demo recall returned empty".to_string()));
        }
    }

    let gate_fresh = handle_gate_eval(&ctx, "demo", json!({"session_id": "omp-2"}))?;

    // 3. External edit modifies order_42.json without notifying any agent.
    std::fs::write(
        &order_path,
        r#"{"order_id": 42, "status": "refunded", "total": "49.00"}"#,
    )?;

    // 4. Gate detects the change and blocks omp-2.
    let gate_blocked = handle_gate_eval(&ctx, "demo", json!({"session_id": "omp-2"}))?;

    // 5. Agent 2 re-reads the file and replaces the stale claim -> gate clears.
    let _obs2 = handle_observe_file(
        &ctx,
        "demo",
        json!({"session_id": "omp-2", "path": "order_42.json"}),
    )?;
    {
        let mut s = lock_store(&ctx)?;
        let _ = s.claim_at(
            "demo",
            "demo-claim-0002",
            "omp-2",
            "Order 42 already refunded; do not issue second refund",
            "executor",
            "omp",
            &[node_id],
            &[claim_id.to_string()],
            &cfg.limits,
            now_epoch_s(),
        )?;
    }
    let gate_cleared = handle_gate_eval(&ctx, "demo", json!({"session_id": "omp-2"}))?;

    if json_out {
        println!(
            "{}",
            serde_json::to_string_pretty(&json!({
                "step_1_observe": obs1,
                "step_2_gate_fresh": gate_fresh,
                "step_4_gate_blocked": gate_blocked,
                "step_5_gate_cleared": gate_cleared,
            }))?
        );
    } else {
        println!("1. claude-1 read order_42.json ({}) and saved claim c:{claim_id}", obs1["fingerprint"]);
        println!(
            "2. omp-2 recalled claim -> gate decision={} state={}",
            gate_fresh["decision"], gate_fresh["state"]
        );
        println!("3. External change modified order_42.json (status: paid -> refunded)");
        println!(
            "4. omp-2 gate blocked -> decision={} state={} reason={}",
            gate_blocked["decision"], gate_blocked["state"], gate_blocked["reason"]
        );
        println!(
            "5. omp-2 re-read order_42.json & replaced claim -> gate decision={} state={}",
            gate_cleared["decision"], gate_cleared["state"]
        );
    }
    Ok(0)
}

pub fn cli_doctor(args: &[String]) -> Result<i32> {
    let mut json_out = false;
    let mut workspace_root: Option<PathBuf> = None;

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--help" | "-h" => {
                eprintln!("Usage: contextloom doctor [--workspace-root DIR] [--json]");
                return Ok(0);
            }
            "--json" => json_out = true,
            "--workspace-root" => {
                i += 1;
                let v = args.get(i).ok_or_else(|| {
                    ContextLoomError::InvalidInput("--workspace-root requires a path".to_string())
                })?;
                workspace_root = Some(PathBuf::from(v));
            }
            other => {
                return Err(ContextLoomError::InvalidInput(format!(
                    "unknown doctor option: {other}"
                )));
            }
        }
        i += 1;
    }

    let start = match workspace_root.as_deref() {
        Some(p) => p.to_path_buf(),
        None => std::env::current_dir()?,
    };

    let discovered = Config::discover(&start);
    let (root, ws, cfg_opt, config_status) = match discovered {
        Ok(Some((root, cfg))) => {
            let ws = cfg.workspace.clone();
            (root, ws, Some(cfg), Ok(()))
        }
        Ok(None) => (start, "default".to_string(), None, Ok(())),
        Err(e) => (
            start,
            "default".to_string(),
            None,
            Err(e.to_string()),
        ),
    };

    let mut client = BrokerClient::new(&root, &ws);
    let info_val = client.call("doctor_info", json!({}))?;
    let stats: WorkspaceStats = serde_json::from_value(
        info_val
            .get("stats")
            .cloned()
            .ok_or_else(|| ContextLoomError::Broker("missing stats in doctor_info".to_string()))?,
    )?;
    let indexed_files = info_val
        .get("indexed_files")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let index_meta = info_val.get("index_meta").cloned().unwrap_or(Value::Null);

    let mut source_checks = Vec::new();
    let mut healthy = config_status.is_ok();

    if let Some(cfg) = cfg_opt.as_ref() {
        for (name, src) in &cfg.source {
            let res = match src {
                SourceConfig::File(f) => {
                    inspect_and_fingerprint_file(&root, None, &f.path, &cfg.files, &cfg.limits, false)
                        .map(|fp| json!({"name": name, "kind": "file", "ok": true, "fingerprint": fp.fingerprint}))
                        .map_err(|e| ContextLoomError::from(e).to_string())
                }
                SourceConfig::Postgres(pg) => {
                    check_postgres_source_health(name, pg, cfg.limits.source_timeout_ms)
                        .map(|_| json!({"name": name, "kind": "postgres", "ok": true}))
                        .map_err(|e| e.to_string())
                }
            };
            match res {
                Ok(entry) => source_checks.push(entry),
                Err(err) => {
                    healthy = false;
                    source_checks.push(json!({
                        "name": name,
                        "kind": match src {
                            SourceConfig::File(_) => "file",
                            SourceConfig::Postgres(_) => "postgres",
                        },
                        "ok": false,
                        "error": err,
                    }));
                }
            }
        }
    }

    if json_out {
        println!(
            "{}",
            serde_json::to_string_pretty(&json!({
                "ok": healthy,
                "workspace": ws,
                "config_found": cfg_opt.is_some(),
                "config_error": config_status.err(),
                "duckdb_version": stats.db_version,
                "stats": stats,
                "component_index": {
                    "components": stats.components,
                    "indexed_files": indexed_files,
                    "meta": index_meta,
                },
                "sources": source_checks,
            }))?
        );
    } else {
        println!("DuckDB:     {}", stats.db_version);
        println!("Workspace:  {ws}");
        match (&cfg_opt, &config_status) {
            (Some(_), Ok(())) => println!("Config:     valid (contextloom.toml)"),
            (None, Ok(())) => println!("Config:     none found (using defaults)"),
            (_, Err(err)) => println!("Config:     INVALID ({err})"),
        }
        println!(
            "Lineage:    {} active claims ({} total), {} sources, {} active sessions, {} events",
            stats.active_claims,
            stats.total_claims,
            stats.sources,
            stats.active_sessions,
            stats.events
        );
        println!(
            "Index:      {} components across {} indexed files",
            stats.components, indexed_files
        );
        if let Some(obj) = index_meta.as_object() {
            println!(
                "Embedder:   {} (dim={})",
                obj.get("embedder").and_then(Value::as_str).unwrap_or("-"),
                obj.get("embed_dim").and_then(Value::as_i64).unwrap_or(0)
            );
        }
        if source_checks.is_empty() {
            println!("Sources:    none configured");
        } else {
            println!("Sources ({}):", source_checks.len());
            for item in &source_checks {
                let name = item.get("name").and_then(Value::as_str).unwrap_or("?");
                let kind = item.get("kind").and_then(Value::as_str).unwrap_or("?");
                let ok = item.get("ok").and_then(Value::as_bool).unwrap_or(false);
                if ok {
                    println!("  - {name} ({kind}): ok");
                } else {
                    let err = item
                        .get("error")
                        .and_then(Value::as_str)
                        .unwrap_or("failed");
                    println!("  - {name} ({kind}): ERROR ({err})");
                }
            }
        }
    }

    Ok(if healthy { 0 } else { 1 })
}

struct DemoDirGuard(PathBuf);

impl Drop for DemoDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn create_unique_demo_dir() -> Result<PathBuf> {
    let base = std::env::temp_dir();
    for attempt in 0..32u32 {
        let candidate = base.join(format!(
            "contextloom-demo-{}-{}-{attempt}",
            std::process::id(),
            now_epoch_s()
        ));
        match std::fs::create_dir(&candidate) {
            Ok(()) => return Ok(candidate),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(ContextLoomError::Io(e)),
        }
    }
    Err(ContextLoomError::Source(
        "failed to create temporary demo directory".to_string(),
    ))
}
