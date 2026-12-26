use duckdb::{Connection, OptionalExt, Transaction, params, params_from_iter, types::Value};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;

use crate::types::{
    BasisItem, ClaimRecord, ClaimResult, ClaimState, ContextLoomError, EventRecord, LimitsConfig,
    MAX_EVENT_LOG_ROWS, ObserveStatus, RecallMatch, Result, SessionRecord, SourceKind, SourceMeta,
    StateEntry, StateMode, StateOutcome, WhyBasisEntry, WhyReport, WorkspaceStats, claim_node_id,
    normalize_claim_id, now_epoch_s,
};

const SCHEMA_SQL: &str = r#"
CREATE TABLE IF NOT EXISTS meta (
    workspace TEXT PRIMARY KEY,
    seq BIGINT NOT NULL
);

CREATE TABLE IF NOT EXISTS nodes_now (
    workspace TEXT NOT NULL,
    node_id TEXT NOT NULL,
    applied_seq BIGINT NOT NULL,
    fingerprint TEXT NOT NULL,
    updated_at BIGINT NOT NULL,
    PRIMARY KEY (workspace, node_id)
);

CREATE TABLE IF NOT EXISTS sources (
    workspace TEXT NOT NULL,
    node_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    source_name TEXT,
    locator_json TEXT NOT NULL,
    display_name TEXT NOT NULL,
    created_at BIGINT NOT NULL,
    PRIMARY KEY (workspace, node_id)
);

CREATE TABLE IF NOT EXISTS claims (
    workspace TEXT NOT NULL,
    claim_id TEXT NOT NULL,
    claim_text TEXT NOT NULL,
    author TEXT NOT NULL,
    tool TEXT NOT NULL,
    session_id TEXT NOT NULL,
    deps_json TEXT NOT NULL,
    created_at BIGINT NOT NULL,
    expires_at BIGINT NOT NULL,
    PRIMARY KEY (workspace, claim_id)
);
CREATE INDEX IF NOT EXISTS idx_claims_ws_exp ON claims (workspace, expires_at);

CREATE TABLE IF NOT EXISTS claim_basis (
    workspace TEXT NOT NULL,
    claim_id TEXT NOT NULL,
    node_id TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    declared BOOLEAN NOT NULL,
    PRIMARY KEY (workspace, claim_id, node_id)
);
CREATE INDEX IF NOT EXISTS idx_claim_basis_ws_node ON claim_basis (workspace, node_id, claim_id);

CREATE TABLE IF NOT EXISTS sessions (
    workspace TEXT NOT NULL,
    session_id TEXT NOT NULL,
    tool TEXT NOT NULL,
    cwd TEXT NOT NULL,
    expires_at BIGINT NOT NULL,
    PRIMARY KEY (workspace, session_id)
);

CREATE TABLE IF NOT EXISTS session_reads (
    workspace TEXT NOT NULL,
    session_id TEXT NOT NULL,
    node_id TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    PRIMARY KEY (workspace, session_id, node_id)
);

CREATE TABLE IF NOT EXISTS events (
    workspace TEXT NOT NULL,
    event_seq BIGINT NOT NULL,
    ev TEXT NOT NULL,
    node_id TEXT NOT NULL,
    detail TEXT,
    created_at BIGINT NOT NULL,
    PRIMARY KEY (workspace, event_seq)
);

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
CREATE INDEX IF NOT EXISTS idx_components_ws_file ON components (workspace, file_path);

CREATE TABLE IF NOT EXISTS component_files (
    workspace TEXT NOT NULL,
    file_path TEXT NOT NULL,
    file_sha256 TEXT NOT NULL,
    mtime_ns BIGINT NOT NULL,
    byte_size BIGINT NOT NULL,
    indexed_at BIGINT NOT NULL,
    PRIMARY KEY (workspace, file_path)
);

CREATE TABLE IF NOT EXISTS component_index_meta (
    workspace TEXT PRIMARY KEY,
    embedder TEXT NOT NULL,
    embed_dim INTEGER NOT NULL,
    last_scan_at BIGINT NOT NULL
);
"#;

pub struct Store {
    conn: Connection,
}

impl Store {
    pub fn open(path: &Path) -> Result<Self> {
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent)?;
        }
        let conn = Connection::open(path).map_err(map_duckdb_err)?;
        let store = Self { conn };
        store.init_schema()?;
        Ok(store)
    }

    pub fn open_in_memory() -> Result<Self> {
        let conn = Connection::open_in_memory().map_err(map_duckdb_err)?;
        let store = Self { conn };
        store.init_schema()?;
        Ok(store)
    }

    fn init_schema(&self) -> Result<()> {
        self.conn.set_prepared_statement_cache_capacity(64);
        self.conn.execute_batch(SCHEMA_SQL).map_err(map_duckdb_err)
    }

    pub fn conn(&self) -> &Connection {
        &self.conn
    }

    pub fn conn_mut(&mut self) -> &mut Connection {
        &mut self.conn
    }

    pub fn checkpoint(&self) -> Result<()> {
        self.conn
            .execute_batch("CHECKPOINT;")
            .map_err(map_duckdb_err)
    }

    pub fn open_session(
        &mut self,
        ws: &str,
        session_id: &str,
        tool: &str,
        cwd: &str,
        ttl_s: i64,
    ) -> Result<()> {
        self.open_session_at(ws, session_id, tool, cwd, ttl_s, now_epoch_s())
    }

    pub fn open_session_at(
        &mut self,
        ws: &str,
        session_id: &str,
        tool: &str,
        cwd: &str,
        ttl_s: i64,
        now_epoch: i64,
    ) -> Result<()> {
        if session_id.is_empty() {
            return Err(ContextLoomError::InvalidInput(
                "session_id must not be empty".to_string(),
            ));
        }
        if ttl_s <= 0 {
            return Err(ContextLoomError::InvalidInput(
                "session ttl_s must be > 0".to_string(),
            ));
        }
        let expires_at = now_epoch.saturating_add(ttl_s);
        let tx = self.conn.transaction().map_err(map_duckdb_err)?;
        ensure_meta_tx(&tx, ws)?;
        let existing_exp: Option<i64> = tx
            .query_row(
                "SELECT expires_at FROM sessions WHERE workspace = ? AND session_id = ?",
                params![ws, session_id],
                |row| row.get(0),
            )
            .optional()
            .map_err(map_duckdb_err)?;

        if let Some(exp) = existing_exp
            && exp <= now_epoch
        {
            purge_session_tx(&tx, ws, session_id)?;
        }

        tx.execute(
            "INSERT INTO sessions (workspace, session_id, tool, cwd, expires_at)
             VALUES (?, ?, ?, ?, ?)
             ON CONFLICT (workspace, session_id)
             DO UPDATE SET tool = excluded.tool, cwd = excluded.cwd, expires_at = excluded.expires_at",
            params![ws, session_id, tool, cwd, expires_at],
        )
        .map_err(map_duckdb_err)?;
        tx.commit().map_err(map_duckdb_err)?;
        Ok(())
    }

    pub fn get_session(
        &mut self,
        ws: &str,
        session_id: &str,
        now_epoch: i64,
    ) -> Result<Option<SessionRecord>> {
        let tx = self.conn.transaction().map_err(map_duckdb_err)?;
        let row: Option<(String, String, i64)> = tx
            .query_row(
                "SELECT tool, cwd, expires_at FROM sessions WHERE workspace = ? AND session_id = ?",
                params![ws, session_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()
            .map_err(map_duckdb_err)?;
        match row {
            Some((tool, cwd, expires_at)) if expires_at > now_epoch => {
                tx.commit().map_err(map_duckdb_err)?;
                Ok(Some(SessionRecord {
                    session_id: session_id.to_string(),
                    tool,
                    cwd,
                    expires_at,
                }))
            }
            Some(_) => {
                purge_session_tx(&tx, ws, session_id)?;
                tx.commit().map_err(map_duckdb_err)?;
                Ok(None)
            }
            None => {
                tx.commit().map_err(map_duckdb_err)?;
                Ok(None)
            }
        }
    }

    pub fn issue_ticket(&mut self, ws: &str) -> Result<i64> {
        let tx = self.conn.transaction().map_err(map_duckdb_err)?;
        let seq = next_seq_tx(&tx, ws)?;
        tx.commit().map_err(map_duckdb_err)?;
        Ok(seq)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn observe(
        &mut self,
        ws: &str,
        ticket: i64,
        node_id: &str,
        fingerprint: &str,
        session_id: Option<&str>,
        session_ttl_s: i64,
        source_meta: Option<&SourceMeta>,
    ) -> Result<ObserveStatus> {
        self.observe_at(
            ws,
            ticket,
            node_id,
            fingerprint,
            session_id,
            session_ttl_s,
            source_meta,
            now_epoch_s(),
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn observe_at(
        &mut self,
        ws: &str,
        ticket: i64,
        node_id: &str,
        fingerprint: &str,
        session_id: Option<&str>,
        session_ttl_s: i64,
        source_meta: Option<&SourceMeta>,
        now_epoch: i64,
    ) -> Result<ObserveStatus> {
        if node_id.is_empty() {
            return Err(ContextLoomError::InvalidInput(
                "node_id must not be empty".to_string(),
            ));
        }
        let tx = self.conn.transaction().map_err(map_duckdb_err)?;

        let existing: Option<(i64, String)> = tx
            .query_row(
                "SELECT applied_seq, fingerprint FROM nodes_now WHERE workspace = ? AND node_id = ?",
                params![ws, node_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(map_duckdb_err)?;

        let mut status = ObserveStatus::Ok;
        let mut need_write_now = false;
        match existing {
            Some((applied_seq, cur_fp)) => {
                if cur_fp != fingerprint {
                    // Reject overlapping reads whose ticket was issued at or before the current state.
                    if ticket <= applied_seq {
                        return Ok(ObserveStatus::Retry);
                    }
                    status = ObserveStatus::Changed;
                    need_write_now = true;
                } else if ticket > applied_seq {
                    need_write_now = true;
                }
            }
            None => {
                need_write_now = true;
            }
        }

        let record_session = session_ttl_s > 0 && session_id.is_some();
        if record_session {
            let sid = session_id.unwrap_or_default();
            if !require_active_session_tx(&tx, ws, sid, now_epoch)? {
                tx.commit().map_err(map_duckdb_err)?;
                return Err(ContextLoomError::NoSession);
            }
        }

        if need_write_now {
            let seq = next_seq_tx(&tx, ws)?;
            tx.execute(
                "INSERT INTO nodes_now (workspace, node_id, applied_seq, fingerprint, updated_at)
                 VALUES (?, ?, ?, ?, ?)
                 ON CONFLICT (workspace, node_id)
                 DO UPDATE SET applied_seq = excluded.applied_seq,
                               fingerprint = excluded.fingerprint,
                               updated_at = excluded.updated_at",
                params![ws, node_id, seq, fingerprint, now_epoch],
            )
            .map_err(map_duckdb_err)?;
        }

        if let Some(meta) = source_meta {
            tx.execute(
                "INSERT INTO sources (workspace, node_id, kind, source_name, locator_json, display_name, created_at)
                 VALUES (?, ?, ?, ?, ?, ?, ?)
                 ON CONFLICT (workspace, node_id)
                 DO UPDATE SET kind = excluded.kind,
                               source_name = excluded.source_name,
                               locator_json = excluded.locator_json,
                               display_name = excluded.display_name",
                params![
                    ws,
                    meta.node_id,
                    meta.kind.as_str(),
                    meta.source_name,
                    meta.locator_json,
                    meta.display_name,
                    now_epoch
                ],
            )
            .map_err(map_duckdb_err)?;
        }

        if status == ObserveStatus::Changed {
            let ev_seq = next_seq_tx(&tx, ws)?;
            tx.execute(
                "INSERT INTO events (workspace, event_seq, ev, node_id, detail, created_at)
                 VALUES (?, ?, 'changed', ?, NULL, ?)",
                params![ws, ev_seq, node_id, now_epoch],
            )
            .map_err(map_duckdb_err)?;
        }

        if record_session {
            let sid = session_id.unwrap_or_default();
            upsert_session_read_tx(&tx, ws, sid, node_id, fingerprint)?;
            refresh_session_tx(&tx, ws, sid, now_epoch, session_ttl_s)?;
        }

        tx.commit().map_err(map_duckdb_err)?;
        Ok(status)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn claim(
        &mut self,
        ws: &str,
        claim_id: &str,
        session_id: &str,
        claim_text: &str,
        author: &str,
        tool: &str,
        deps: &[String],
        replaces: &[String],
        limits: &LimitsConfig,
    ) -> Result<ClaimResult> {
        self.claim_at(
            ws,
            claim_id,
            session_id,
            claim_text,
            author,
            tool,
            deps,
            replaces,
            limits,
            now_epoch_s(),
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn claim_at(
        &mut self,
        ws: &str,
        claim_id: &str,
        session_id: &str,
        claim_text: &str,
        author: &str,
        tool: &str,
        deps: &[String],
        replaces: &[String],
        limits: &LimitsConfig,
        now_epoch: i64,
    ) -> Result<ClaimResult> {
        let cid = normalize_claim_id(claim_id);
        if cid.is_empty() {
            return Err(ContextLoomError::InvalidInput(
                "claim_id must not be empty".to_string(),
            ));
        }
        if claim_text.chars().count() > limits.claim_text_max_chars {
            return Ok(ClaimResult::Error {
                reason: "claim_too_long".to_string(),
            });
        }

        let tx = self.conn.transaction().map_err(map_duckdb_err)?;

        let exists: Option<i32> = tx
            .query_row(
                "SELECT 1 FROM claims WHERE workspace = ? AND claim_id = ?",
                params![ws, cid],
                |r| r.get(0),
            )
            .optional()
            .map_err(map_duckdb_err)?;
        if exists.is_some() {
            return Ok(ClaimResult::Exists {
                claim_id: cid.to_string(),
            });
        }

        if !require_active_session_tx(&tx, ws, session_id, now_epoch)? {
            tx.commit().map_err(map_duckdb_err)?;
            return Ok(ClaimResult::Error {
                reason: "no_session".to_string(),
            });
        }

        let total_claims: i64 = tx
            .query_row(
                "SELECT COUNT(*) FROM claims WHERE workspace = ?",
                params![ws],
                |r| r.get(0),
            )
            .map_err(map_duckdb_err)?;
        if total_claims >= limits.max_claims as i64 {
            return Ok(ClaimResult::Error {
                reason: "workspace_full".to_string(),
            });
        }

        let mut sess_reads_map: BTreeMap<String, String> = BTreeMap::new();
        {
            let mut stmt = tx
                .prepare_cached(
                    "SELECT node_id, fingerprint FROM session_reads
                     WHERE workspace = ? AND session_id = ?
                     ORDER BY node_id ASC",
                )
                .map_err(map_duckdb_err)?;
            let mut rows = stmt
                .query(params![ws, session_id])
                .map_err(map_duckdb_err)?;
            while let Some(row) = rows.next().map_err(map_duckdb_err)? {
                let node_id: String = row.get(0).map_err(map_duckdb_err)?;
                let fp: String = row.get(1).map_err(map_duckdb_err)?;
                sess_reads_map.insert(node_id, fp);
            }
        }
        let session_claims_count = sess_reads_map
            .keys()
            .filter(|k| k.starts_with("c:"))
            .count();

        let mut basis: BTreeMap<String, (String, bool)> = BTreeMap::new();
        let mut final_deps: Vec<String> = deps.to_vec();

        if !deps.is_empty() {
            for dep in deps {
                let Some(fp) = sess_reads_map.get(dep).cloned() else {
                    return Ok(ClaimResult::Error {
                        reason: format!("not_read:{dep}"),
                    });
                };

                if let Some(parent_cid) = dep.strip_prefix("c:") {
                    if fp == "dead" {
                        return Ok(ClaimResult::Error {
                            reason: format!("retracted:{dep}"),
                        });
                    }
                    let parent_exists: Option<i32> = tx
                        .query_row(
                            "SELECT 1 FROM claims WHERE workspace = ? AND claim_id = ?",
                            params![ws, parent_cid],
                            |r| r.get(0),
                        )
                        .optional()
                        .map_err(map_duckdb_err)?;
                    if parent_exists.is_none() {
                        return Ok(ClaimResult::Error {
                            reason: format!("expired:{dep}"),
                        });
                    }
                    let parent_basis = load_claim_basis_tx(&tx, ws, parent_cid)?;
                    for item in parent_basis {
                        if !add_basis_entry(
                            &mut basis,
                            &item.node_id,
                            &item.fingerprint,
                            item.declared,
                        ) {
                            return Ok(ClaimResult::Error {
                                reason: format!("evidence_conflict:{}", item.node_id),
                            });
                        }
                    }
                }

                if !add_basis_entry(&mut basis, dep, &fp, true) {
                    return Ok(ClaimResult::Error {
                        reason: format!("evidence_conflict:{dep}"),
                    });
                }
            }
        } else {
            let mut c_reads: Vec<String> = Vec::new();
            for (node_id, fp) in &sess_reads_map {
                if node_id.starts_with("c:") {
                    c_reads.push(node_id.clone());
                } else {
                    add_basis_entry(&mut basis, node_id, fp, false);
                }
            }

            for c_node in c_reads {
                let parent_cid = &c_node[2..];
                let live_fp: Option<String> = tx
                    .query_row(
                        "SELECT fingerprint FROM nodes_now WHERE workspace = ? AND node_id = ?",
                        params![ws, c_node],
                        |r| r.get(0),
                    )
                    .optional()
                    .map_err(map_duckdb_err)?;
                let parent_exists: Option<i32> = tx
                    .query_row(
                        "SELECT 1 FROM claims WHERE workspace = ? AND claim_id = ?",
                        params![ws, parent_cid],
                        |r| r.get(0),
                    )
                    .optional()
                    .map_err(map_duckdb_err)?;

                if live_fp.as_deref() != Some("live") || parent_exists.is_none() {
                    continue;
                }

                let parent_basis = load_claim_basis_tx(&tx, ws, parent_cid)?;
                let mut fits = true;
                for item in &parent_basis {
                    let cur_live: Option<String> = tx
                        .query_row(
                            "SELECT fingerprint FROM nodes_now WHERE workspace = ? AND node_id = ?",
                            params![ws, item.node_id],
                            |r| r.get(0),
                        )
                        .optional()
                        .map_err(map_duckdb_err)?;
                    if let Some(cur) = cur_live
                        && cur != item.fingerprint
                    {
                        fits = false;
                        break;
                    }
                    if let Some((existing_fp, _)) = basis.get(&item.node_id)
                        && existing_fp != &item.fingerprint
                    {
                        fits = false;
                        break;
                    }
                }

                if fits {
                    add_basis_entry(&mut basis, &c_node, "live", false);
                    for item in parent_basis {
                        add_basis_entry(&mut basis, &item.node_id, &item.fingerprint, false);
                    }
                    final_deps.push(c_node);
                }
            }

            if basis.is_empty() {
                return Ok(ClaimResult::Error {
                    reason: "no_evidence".to_string(),
                });
            }
        }

        if basis.len() > limits.max_basis {
            return Ok(ClaimResult::Error {
                reason: "basis_too_large".to_string(),
            });
        }

        if session_claims_count >= limits.max_session_claims {
            return Ok(ClaimResult::Error {
                reason: "session_full".to_string(),
            });
        }

        let deps_json = serde_json::to_string(&final_deps)?;
        let expires_at = now_epoch.saturating_add(limits.claim_ttl_s);
        tx.execute(
            "INSERT INTO claims (workspace, claim_id, claim_text, author, tool, session_id, deps_json, created_at, expires_at)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            params![
                ws,
                cid,
                claim_text,
                author,
                tool,
                session_id,
                deps_json,
                now_epoch,
                expires_at
            ],
        )
        .map_err(map_duckdb_err)?;

        let basis_rows: Vec<(&String, &(String, bool))> = basis.iter().collect();
        for chunk in basis_rows.chunks(128) {
            let row_ph = vec!["(?, ?, ?, ?, ?)"; chunk.len()].join(", ");
            let sql = format!(
                "INSERT INTO claim_basis (workspace, claim_id, node_id, fingerprint, declared) VALUES {row_ph}"
            );
            let mut vals: Vec<Value> = Vec::with_capacity(chunk.len() * 5);
            for (node_id, (fp, declared)) in chunk {
                vals.push(Value::Text(ws.to_string()));
                vals.push(Value::Text(cid.to_string()));
                vals.push(Value::Text((*node_id).clone()));
                vals.push(Value::Text(fp.clone()));
                vals.push(Value::Boolean(*declared));
            }
            tx.execute(&sql, params_from_iter(vals))
                .map_err(map_duckdb_err)?;
        }

        let c_node = claim_node_id(cid);
        let seq = next_seq_tx(&tx, ws)?;
        tx.execute(
            "INSERT INTO nodes_now (workspace, node_id, applied_seq, fingerprint, updated_at)
             VALUES (?, ?, ?, 'live', ?)
             ON CONFLICT (workspace, node_id)
             DO UPDATE SET applied_seq = excluded.applied_seq,
                           fingerprint = excluded.fingerprint,
                           updated_at = excluded.updated_at",
            params![ws, c_node, seq, now_epoch],
        )
        .map_err(map_duckdb_err)?;

        upsert_session_read_tx(&tx, ws, session_id, &c_node, "live")?;
        refresh_session_tx(&tx, ws, session_id, now_epoch, limits.session_ttl_s)?;

        let ev_seq = next_seq_tx(&tx, ws)?;
        tx.execute(
            "INSERT INTO events (workspace, event_seq, ev, node_id, detail, created_at)
             VALUES (?, ?, 'claimed', ?, NULL, ?)",
            params![ws, ev_seq, c_node, now_epoch],
        )
        .map_err(map_duckdb_err)?;

        for rep in replaces {
            let old_cid = normalize_claim_id(rep);
            if old_cid.is_empty() || old_cid == cid {
                continue;
            }
            let old_exists: Option<i32> = tx
                .query_row(
                    "SELECT 1 FROM claims WHERE workspace = ? AND claim_id = ?",
                    params![ws, old_cid],
                    |r| r.get(0),
                )
                .optional()
                .map_err(map_duckdb_err)?;
            if old_exists.is_some() {
                let old_node = claim_node_id(old_cid);
                let r_seq = next_seq_tx(&tx, ws)?;
                tx.execute(
                    "INSERT INTO nodes_now (workspace, node_id, applied_seq, fingerprint, updated_at)
                     VALUES (?, ?, ?, 'dead', ?)
                     ON CONFLICT (workspace, node_id)
                     DO UPDATE SET applied_seq = excluded.applied_seq,
                                   fingerprint = excluded.fingerprint,
                                   updated_at = excluded.updated_at",
                    params![ws, old_node, r_seq, now_epoch],
                )
                .map_err(map_duckdb_err)?;
                let r_ev_seq = next_seq_tx(&tx, ws)?;
                let reason = format!("replaced by {c_node}");
                tx.execute(
                    "INSERT INTO events (workspace, event_seq, ev, node_id, detail, created_at)
                     VALUES (?, ?, 'retracted', ?, ?, ?)",
                    params![ws, r_ev_seq, old_node, reason, now_epoch],
                )
                .map_err(map_duckdb_err)?;
                upsert_session_read_tx(&tx, ws, session_id, &old_node, "dead")?;
            }
        }

        tx.commit().map_err(map_duckdb_err)?;
        Ok(ClaimResult::Ok {
            claim_id: cid.to_string(),
        })
    }

    pub fn state(
        &mut self,
        ws: &str,
        mode: StateMode,
        session_id: &str,
        claim_ids: &[String],
        session_ttl_s: i64,
    ) -> Result<StateOutcome> {
        self.state_at(ws, mode, session_id, claim_ids, session_ttl_s, now_epoch_s())
    }

    pub fn state_at(
        &mut self,
        ws: &str,
        mode: StateMode,
        session_id: &str,
        claim_ids: &[String],
        session_ttl_s: i64,
        now_epoch: i64,
    ) -> Result<StateOutcome> {
        let tx = self.conn.transaction().map_err(map_duckdb_err)?;
        if !require_active_session_tx(&tx, ws, session_id, now_epoch)? {
            tx.commit().map_err(map_duckdb_err)?;
            return Ok(StateOutcome::NoSession);
        }
        if session_ttl_s > 0 {
            refresh_session_tx(&tx, ws, session_id, now_epoch, session_ttl_s)?;
        }

        match mode {
            StateMode::Sources => {
                let mut stmt = tx
                    .prepare_cached(
                        "SELECT DISTINCT cb.node_id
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
                           AND cb.node_id LIKE 's:%'
                         ORDER BY cb.node_id ASC",
                    )
                    .map_err(map_duckdb_err)?;
                let mut rows = stmt
                    .query(params![ws, session_id])
                    .map_err(map_duckdb_err)?;
                let mut out = Vec::new();
                while let Some(row) = rows.next().map_err(map_duckdb_err)? {
                    out.push(row.get(0).map_err(map_duckdb_err)?);
                }
                drop(rows);
                drop(stmt);
                tx.commit().map_err(map_duckdb_err)?;
                Ok(StateOutcome::Sources(out))
            }
            StateMode::Gate => {
                let mut evals: BTreeMap<String, EvalAcc> = BTreeMap::new();

                {
                    let mut stmt = tx
                        .prepare_cached(
                            "SELECT
                                 c.claim_id,
                                 nn.fingerprint AS current_fp,
                                 c_sr.fingerprint AS read_fp
                             FROM session_reads c_sr
                             JOIN claims c
                               ON c.workspace = c_sr.workspace
                              AND c.claim_id = substr(c_sr.node_id, 3)
                             LEFT JOIN nodes_now nn
                               ON nn.workspace = c.workspace
                              AND nn.node_id = c_sr.node_id
                             WHERE c_sr.workspace = ?
                               AND c_sr.session_id = ?
                               AND c_sr.node_id LIKE 'c:%'
                               AND nn.fingerprint IS NOT NULL
                               AND nn.fingerprint <> 'live'
                             ORDER BY c.claim_id ASC",
                        )
                        .map_err(map_duckdb_err)?;
                    let mut rows = stmt
                        .query(params![ws, session_id])
                        .map_err(map_duckdb_err)?;
                    while let Some(row) = rows.next().map_err(map_duckdb_err)? {
                        let cid: String = row.get(0).map_err(map_duckdb_err)?;
                        let current_fp: String = row.get(1).map_err(map_duckdb_err)?;
                        let read_fp: String = row.get(2).map_err(map_duckdb_err)?;
                        let acc = evals.entry(cid.clone()).or_default();
                        let self_node = claim_node_id(&cid);
                        acc.apply_node(
                            &self_node,
                            "live",
                            true,
                            Some(current_fp.as_str()),
                            Some(read_fp.as_str()),
                        );
                    }
                }

                {
                    let mut stmt = tx
                        .prepare_cached(
                            "SELECT
                                 c.claim_id,
                                 cb.node_id,
                                 cb.fingerprint AS expected_fp,
                                 cb.declared,
                                 nn.fingerprint AS current_fp,
                                 sr.fingerprint AS read_fp
                             FROM session_reads c_sr
                             JOIN claims c
                               ON c.workspace = c_sr.workspace
                              AND c.claim_id = substr(c_sr.node_id, 3)
                             JOIN claim_basis cb
                               ON cb.workspace = c.workspace
                              AND cb.claim_id = c.claim_id
                             LEFT JOIN nodes_now nn
                               ON nn.workspace = cb.workspace
                              AND nn.node_id = cb.node_id
                             LEFT JOIN session_reads sr
                               ON sr.workspace = c_sr.workspace
                              AND sr.session_id = c_sr.session_id
                              AND sr.node_id = cb.node_id
                             WHERE c_sr.workspace = ?
                               AND c_sr.session_id = ?
                               AND c_sr.node_id LIKE 'c:%'
                               AND (
                                   (nn.fingerprint IS NOT NULL AND nn.fingerprint <> cb.fingerprint)
                                   OR (nn.fingerprint IS NULL AND cb.node_id LIKE 's:%' AND '?' <> cb.fingerprint)
                               )
                             ORDER BY c.claim_id ASC, cb.node_id ASC",
                        )
                        .map_err(map_duckdb_err)?;
                    let mut rows = stmt
                        .query(params![ws, session_id])
                        .map_err(map_duckdb_err)?;
                    while let Some(row) = rows.next().map_err(map_duckdb_err)? {
                        let cid: String = row.get(0).map_err(map_duckdb_err)?;
                        let node_id: String = row.get(1).map_err(map_duckdb_err)?;
                        let expected_fp: String = row.get(2).map_err(map_duckdb_err)?;
                        let declared: bool = row.get(3).map_err(map_duckdb_err)?;
                        let current_fp: Option<String> = row.get(4).map_err(map_duckdb_err)?;
                        let read_fp: Option<String> = row.get(5).map_err(map_duckdb_err)?;
                        let acc = evals.entry(cid).or_default();
                        acc.apply_node(
                            &node_id,
                            &expected_fp,
                            declared,
                            current_fp.as_deref(),
                            read_fp.as_deref(),
                        );
                    }
                }

                let mut out = Vec::new();
                for (id, mut acc) in evals {
                    if acc.state != ClaimState::Fresh && acc.unseen {
                        acc.changed.sort();
                        out.push(StateEntry {
                            id,
                            state: acc.state,
                            changed: acc.changed,
                        });
                    }
                }
                tx.commit().map_err(map_duckdb_err)?;
                Ok(StateOutcome::Claims(out))
            }
            StateMode::Recall => {
                if claim_ids.is_empty() {
                    tx.commit().map_err(map_duckdb_err)?;
                    return Ok(StateOutcome::Claims(Vec::new()));
                }

                let normalized_ids: Vec<String> = claim_ids
                    .iter()
                    .map(|id| normalize_claim_id(id).to_string())
                    .collect();
                let unique_ids: Vec<String> = normalized_ids
                    .iter()
                    .cloned()
                    .collect::<BTreeSet<_>>()
                    .into_iter()
                    .collect();

                let placeholders = vec!["?"; unique_ids.len()].join(", ");
                let mut existing_self_fp: BTreeMap<String, String> = BTreeMap::new();
                let mut evals: BTreeMap<String, EvalAcc> = BTreeMap::new();

                {
                    let sql = format!(
                        "SELECT c.claim_id, nn.fingerprint AS current_fp
                         FROM claims c
                         LEFT JOIN nodes_now nn
                           ON nn.workspace = c.workspace
                          AND nn.node_id = ('c:' || c.claim_id)
                         WHERE c.workspace = ?
                           AND c.claim_id IN ({placeholders})"
                    );
                    let mut sql_params: Vec<Value> = Vec::with_capacity(1 + unique_ids.len());
                    sql_params.push(Value::Text(ws.to_string()));
                    for id in &unique_ids {
                        sql_params.push(Value::Text(id.clone()));
                    }
                    let mut stmt = tx.prepare(&sql).map_err(map_duckdb_err)?;
                    let mut rows = stmt
                        .query(params_from_iter(sql_params))
                        .map_err(map_duckdb_err)?;
                    while let Some(row) = rows.next().map_err(map_duckdb_err)? {
                        let cid: String = row.get(0).map_err(map_duckdb_err)?;
                        let current_fp: Option<String> = row.get(1).map_err(map_duckdb_err)?;
                        let cur_or_live = current_fp.clone().unwrap_or_else(|| "live".to_string());
                        existing_self_fp.insert(cid.clone(), cur_or_live);
                        let mut acc = EvalAcc::default();
                        acc.apply_node(
                            &claim_node_id(&cid),
                            "live",
                            true,
                            current_fp.as_deref(),
                            None,
                        );
                        evals.insert(cid, acc);
                    }
                }

                if !evals.is_empty() {
                    let sql = format!(
                        "SELECT
                             cb.claim_id,
                             cb.node_id,
                             cb.fingerprint AS expected_fp,
                             cb.declared,
                             nn.fingerprint AS current_fp
                         FROM claim_basis cb
                         LEFT JOIN nodes_now nn
                           ON nn.workspace = cb.workspace
                          AND nn.node_id = cb.node_id
                         WHERE cb.workspace = ?
                           AND cb.claim_id IN ({placeholders})
                         ORDER BY cb.claim_id ASC, cb.node_id ASC"
                    );
                    let mut sql_params: Vec<Value> = Vec::with_capacity(1 + unique_ids.len());
                    sql_params.push(Value::Text(ws.to_string()));
                    for id in &unique_ids {
                        sql_params.push(Value::Text(id.clone()));
                    }
                    let mut stmt = tx.prepare(&sql).map_err(map_duckdb_err)?;
                    let mut rows = stmt
                        .query(params_from_iter(sql_params))
                        .map_err(map_duckdb_err)?;
                    while let Some(row) = rows.next().map_err(map_duckdb_err)? {
                        let cid: String = row.get(0).map_err(map_duckdb_err)?;
                        let node_id: String = row.get(1).map_err(map_duckdb_err)?;
                        let expected_fp: String = row.get(2).map_err(map_duckdb_err)?;
                        let declared: bool = row.get(3).map_err(map_duckdb_err)?;
                        let current_fp: Option<String> = row.get(4).map_err(map_duckdb_err)?;
                        if let Some(acc) = evals.get_mut(&cid) {
                            acc.apply_node(
                                &node_id,
                                &expected_fp,
                                declared,
                                current_fp.as_deref(),
                                None,
                            );
                        }
                    }
                }

                let mut out = Vec::new();
                for id in normalized_ids {
                    if let (Some(acc), Some(cur_or_live)) =
                        (evals.get(&id), existing_self_fp.get(&id))
                    {
                        upsert_session_read_tx(&tx, ws, session_id, &claim_node_id(&id), cur_or_live)?;
                        let mut changed = acc.changed.clone();
                        changed.sort();
                        out.push(StateEntry {
                            id,
                            state: acc.state,
                            changed,
                        });
                    }
                }

                tx.commit().map_err(map_duckdb_err)?;
                Ok(StateOutcome::Claims(out))
            }
        }
    }

    pub fn retract(
        &mut self,
        ws: &str,
        claim_id: &str,
        session_id: Option<&str>,
        reason: &str,
        session_ttl_s: i64,
    ) -> Result<bool> {
        self.retract_at(ws, claim_id, session_id, reason, session_ttl_s, now_epoch_s())
    }

    pub fn retract_at(
        &mut self,
        ws: &str,
        claim_id: &str,
        session_id: Option<&str>,
        reason: &str,
        session_ttl_s: i64,
        now_epoch: i64,
    ) -> Result<bool> {
        let cid = normalize_claim_id(claim_id);
        let tx = self.conn.transaction().map_err(map_duckdb_err)?;
        let exists: Option<i32> = tx
            .query_row(
                "SELECT 1 FROM claims WHERE workspace = ? AND claim_id = ?",
                params![ws, cid],
                |r| r.get(0),
            )
            .optional()
            .map_err(map_duckdb_err)?;
        if exists.is_none() {
            return Ok(false);
        }

        let c_node = claim_node_id(cid);
        let seq = next_seq_tx(&tx, ws)?;
        tx.execute(
            "INSERT INTO nodes_now (workspace, node_id, applied_seq, fingerprint, updated_at)
             VALUES (?, ?, ?, 'dead', ?)
             ON CONFLICT (workspace, node_id)
             DO UPDATE SET applied_seq = excluded.applied_seq,
                           fingerprint = excluded.fingerprint,
                           updated_at = excluded.updated_at",
            params![ws, c_node, seq, now_epoch],
        )
        .map_err(map_duckdb_err)?;

        let ev_seq = next_seq_tx(&tx, ws)?;
        tx.execute(
            "INSERT INTO events (workspace, event_seq, ev, node_id, detail, created_at)
             VALUES (?, ?, 'retracted', ?, ?, ?)",
            params![ws, ev_seq, c_node, reason, now_epoch],
        )
        .map_err(map_duckdb_err)?;

        if let Some(sid) = session_id
            && require_active_session_tx(&tx, ws, sid, now_epoch)?
        {
            upsert_session_read_tx(&tx, ws, sid, &c_node, "dead")?;
            if session_ttl_s > 0 {
                refresh_session_tx(&tx, ws, sid, now_epoch, session_ttl_s)?;
            }
        }

        tx.commit().map_err(map_duckdb_err)?;
        Ok(true)
    }

    pub fn prune(&mut self, ws: &str, batch: usize) -> Result<usize> {
        self.prune_at(ws, batch, now_epoch_s())
    }

    pub fn prune_at(&mut self, ws: &str, batch: usize, now_epoch: i64) -> Result<usize> {
        let tx = self.conn.transaction().map_err(map_duckdb_err)?;
        let mut expired_ids: Vec<String> = Vec::new();
        {
            let mut stmt = tx
                .prepare_cached(
                    "SELECT claim_id FROM claims
                     WHERE workspace = ? AND expires_at <= ?
                     ORDER BY expires_at ASC
                     LIMIT ?",
                )
                .map_err(map_duckdb_err)?;
            let mut rows = stmt
                .query(params![ws, now_epoch, batch as i64])
                .map_err(map_duckdb_err)?;
            while let Some(row) = rows.next().map_err(map_duckdb_err)? {
                expired_ids.push(row.get(0).map_err(map_duckdb_err)?);
            }
        }

        for cid in &expired_ids {
            tx.execute(
                "DELETE FROM claim_basis WHERE workspace = ? AND claim_id = ?",
                params![ws, cid],
            )
            .map_err(map_duckdb_err)?;
            tx.execute(
                "DELETE FROM claims WHERE workspace = ? AND claim_id = ?",
                params![ws, cid],
            )
            .map_err(map_duckdb_err)?;
            tx.execute(
                "DELETE FROM nodes_now WHERE workspace = ? AND node_id = ?",
                params![ws, claim_node_id(cid)],
            )
            .map_err(map_duckdb_err)?;
        }

        tx.execute(
            "DELETE FROM session_reads
             WHERE workspace = ?
               AND session_id IN (
                   SELECT session_id FROM sessions WHERE workspace = ? AND expires_at <= ?
               )",
            params![ws, ws, now_epoch],
        )
        .map_err(map_duckdb_err)?;
        tx.execute(
            "DELETE FROM sessions WHERE workspace = ? AND expires_at <= ?",
            params![ws, now_epoch],
        )
        .map_err(map_duckdb_err)?;

        let offset = (MAX_EVENT_LOG_ROWS.saturating_sub(1)) as i64;
        tx.execute(
            "DELETE FROM events
             WHERE workspace = ?
               AND event_seq < COALESCE(
                   (SELECT event_seq FROM events WHERE workspace = ? ORDER BY event_seq DESC LIMIT 1 OFFSET ?),
                   -1
               )",
            params![ws, ws, offset],
        )
        .map_err(map_duckdb_err)?;

        tx.commit().map_err(map_duckdb_err)?;
        Ok(expired_ids.len())
    }

    pub fn list_workspaces(&self) -> Result<Vec<String>> {
        let mut stmt = self
            .conn
            .prepare("SELECT workspace FROM meta ORDER BY workspace ASC")
            .map_err(map_duckdb_err)?;
        let mut rows = stmt.query([]).map_err(map_duckdb_err)?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().map_err(map_duckdb_err)? {
            out.push(row.get(0).map_err(map_duckdb_err)?);
        }
        Ok(out)
    }

    pub fn count_active_claims(&self, ws: &str, now_epoch: i64) -> Result<usize> {
        let count: i64 = self
            .conn
            .query_row(
                "SELECT COUNT(*) FROM claims c
                 LEFT JOIN nodes_now nn
                   ON nn.workspace = c.workspace
                  AND nn.node_id = ('c:' || c.claim_id)
                 WHERE c.workspace = ?
                   AND c.expires_at > ?
                   AND COALESCE(nn.fingerprint, 'live') <> 'dead'",
                params![ws, now_epoch],
                |r| r.get(0),
            )
            .map_err(map_duckdb_err)?;
        Ok(count.max(0) as usize)
    }

    pub fn recall_claims_at(
        &mut self,
        ws: &str,
        session_id: &str,
        about_nodes: &[String],
        words: Option<&str>,
        limit: usize,
        session_ttl_s: i64,
        now_epoch: i64,
    ) -> Result<Vec<RecallMatch>> {
        let limit = limit.max(1);
        let candidate_records = self.query_recall_candidates(ws, about_nodes, words, limit, now_epoch)?;
        let candidate_ids: Vec<String> = candidate_records
            .iter()
            .map(|c| c.claim_id.clone())
            .collect();
        match self.state_at(
            ws,
            StateMode::Recall,
            session_id,
            &candidate_ids,
            session_ttl_s,
            now_epoch,
        )? {
            StateOutcome::NoSession => Err(ContextLoomError::NoSession),
            StateOutcome::Claims(entries) => {
                let mut by_id: BTreeMap<String, StateEntry> =
                    entries.into_iter().map(|e| (e.id.clone(), e)).collect();
                let mut out = Vec::new();
                for claim in candidate_records {
                    if let Some(st) = by_id.remove(&claim.claim_id) {
                        out.push(RecallMatch {
                            claim,
                            state: st.state,
                            changed: st.changed,
                        });
                    }
                }
                Ok(out)
            }
            StateOutcome::Sources(_) => Ok(Vec::new()),
        }
    }

    fn query_recall_candidates(
        &self,
        ws: &str,
        about_nodes: &[String],
        words: Option<&str>,
        limit: usize,
        now_epoch: i64,
    ) -> Result<Vec<ClaimRecord>> {
        let mut records: Vec<ClaimRecord> = Vec::new();
        if !about_nodes.is_empty() {
            let mut node_targets: Vec<String> = Vec::new();
            let mut claim_targets: Vec<String> = Vec::new();
            for item in about_nodes {
                node_targets.push(item.clone());
                if let Some(cid) = item.strip_prefix("c:") {
                    claim_targets.push(cid.to_string());
                } else if !item.starts_with("s:") {
                    claim_targets.push(item.clone());
                }
            }
            let node_ph = vec!["?"; node_targets.len()].join(", ");
            let sql = if claim_targets.is_empty() {
                format!(
                    "SELECT DISTINCT c.claim_id, c.claim_text, c.author, c.tool, c.session_id,
                                     c.deps_json, c.created_at, c.expires_at
                     FROM claims c
                     JOIN claim_basis cb
                       ON cb.workspace = c.workspace AND cb.claim_id = c.claim_id
                     WHERE c.workspace = ? AND c.expires_at > ?
                       AND cb.node_id IN ({node_ph})
                     ORDER BY c.created_at DESC, c.claim_id ASC
                     LIMIT ?"
                )
            } else {
                let claim_ph = vec!["?"; claim_targets.len()].join(", ");
                format!(
                    "SELECT DISTINCT c.claim_id, c.claim_text, c.author, c.tool, c.session_id,
                                     c.deps_json, c.created_at, c.expires_at
                     FROM claims c
                     LEFT JOIN claim_basis cb
                       ON cb.workspace = c.workspace AND cb.claim_id = c.claim_id
                     WHERE c.workspace = ? AND c.expires_at > ?
                       AND (cb.node_id IN ({node_ph}) OR c.claim_id IN ({claim_ph}))
                     ORDER BY c.created_at DESC, c.claim_id ASC
                     LIMIT ?"
                )
            };
            let mut sql_params: Vec<Value> = Vec::new();
            sql_params.push(Value::Text(ws.to_string()));
            sql_params.push(Value::BigInt(now_epoch));
            for n in node_targets {
                sql_params.push(Value::Text(n));
            }
            for c in claim_targets {
                sql_params.push(Value::Text(c));
            }
            sql_params.push(Value::BigInt(limit as i64));

            let mut stmt = self.conn.prepare(&sql).map_err(map_duckdb_err)?;
            let mut rows = stmt
                .query(params_from_iter(sql_params))
                .map_err(map_duckdb_err)?;
            while let Some(row) = rows.next().map_err(map_duckdb_err)? {
                records.push(read_claim_row_without_basis(row).map_err(map_duckdb_err)?);
            }
        } else {
            let tokens: Vec<String> = words
                .unwrap_or("")
                .split_whitespace()
                .map(|w| w.to_lowercase())
                .filter(|w| !w.is_empty())
                .collect();
            let mut stmt = self
                .conn
                .prepare(
                    "SELECT claim_id, claim_text, author, tool, session_id, deps_json, created_at, expires_at
                     FROM claims
                     WHERE workspace = ? AND expires_at > ?
                     ORDER BY created_at DESC, claim_id ASC",
                )
                .map_err(map_duckdb_err)?;
            let mut rows = stmt
                .query(params![ws, now_epoch])
                .map_err(map_duckdb_err)?;
            while let Some(row) = rows.next().map_err(map_duckdb_err)? {
                let rec = read_claim_row_without_basis(row).map_err(map_duckdb_err)?;
                if tokens.is_empty() {
                    records.push(rec);
                } else {
                    let hay = rec.claim_text.to_lowercase();
                    if tokens.iter().all(|tok| hay.contains(tok)) {
                        records.push(rec);
                    }
                }
                if records.len() >= limit {
                    break;
                }
            }
        }

        for rec in &mut records {
            rec.basis = load_claim_basis_conn(&self.conn, ws, &rec.claim_id)?;
        }
        Ok(records)
    }

    pub fn get_why(&self, ws: &str, claim_id: &str) -> Result<Option<WhyReport>> {
        let cid = normalize_claim_id(claim_id);
        let rec: Option<ClaimRecord> = self
            .conn
            .query_row(
                "SELECT claim_id, claim_text, author, tool, session_id, deps_json, created_at, expires_at
                 FROM claims WHERE workspace = ? AND claim_id = ?",
                params![ws, cid],
                read_claim_row_without_basis,
            )
            .optional()
            .map_err(map_duckdb_err)?;
        let Some(mut claim) = rec else {
            return Ok(None);
        };
        claim.basis = load_claim_basis_conn(&self.conn, ws, cid)?;

        let mut acc = EvalAcc::default();
        let self_node = claim_node_id(cid);
        let self_fp: Option<String> = self
            .conn
            .query_row(
                "SELECT fingerprint FROM nodes_now WHERE workspace = ? AND node_id = ?",
                params![ws, self_node],
                |r| r.get(0),
            )
            .optional()
            .map_err(map_duckdb_err)?;
        acc.apply_node(&self_node, "live", true, self_fp.as_deref(), None);

        let mut basis_entries = Vec::with_capacity(claim.basis.len());
        let mut tracked_nodes: Vec<String> = vec![self_node];
        for item in &claim.basis {
            tracked_nodes.push(item.node_id.clone());
            let now_info: Option<(String, i64)> = self
                .conn
                .query_row(
                    "SELECT fingerprint, updated_at FROM nodes_now WHERE workspace = ? AND node_id = ?",
                    params![ws, item.node_id],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()
                .map_err(map_duckdb_err)?;
            let (cur_fp, updated_at) = match now_info {
                Some((fp, ts)) => (Some(fp), Some(ts)),
                None => (None, None),
            };
            acc.apply_node(
                &item.node_id,
                &item.fingerprint,
                item.declared,
                cur_fp.as_deref(),
                None,
            );

            let source_raw = self
                .conn
                .query_row(
                    "SELECT node_id, kind, source_name, locator_json, display_name
                     FROM sources WHERE workspace = ? AND node_id = ?",
                    params![ws, item.node_id],
                    read_source_meta_raw,
                )
                .optional()
                .map_err(map_duckdb_err)?;
            let source = source_raw.map(parse_source_meta_raw).transpose()?;

            basis_entries.push(WhyBasisEntry {
                node_id: item.node_id.clone(),
                declared: item.declared,
                expected_fingerprint: item.fingerprint.clone(),
                current_fingerprint: cur_fp,
                updated_at,
                source,
            });
        }

        let placeholders = vec!["?"; tracked_nodes.len()].join(", ");
        let sql = format!(
            "SELECT event_seq, ev, node_id, detail, created_at
             FROM events
             WHERE workspace = ? AND node_id IN ({placeholders})
             ORDER BY event_seq DESC
             LIMIT 50"
        );
        let mut sql_params: Vec<Value> = Vec::with_capacity(1 + tracked_nodes.len());
        sql_params.push(Value::Text(ws.to_string()));
        for n in tracked_nodes {
            sql_params.push(Value::Text(n));
        }
        let mut stmt = self.conn.prepare(&sql).map_err(map_duckdb_err)?;
        let mut rows = stmt
            .query(params_from_iter(sql_params))
            .map_err(map_duckdb_err)?;
        let mut events = Vec::new();
        while let Some(row) = rows.next().map_err(map_duckdb_err)? {
            events.push(EventRecord {
                event_seq: row.get(0).map_err(map_duckdb_err)?,
                ev: row.get(1).map_err(map_duckdb_err)?,
                node_id: row.get(2).map_err(map_duckdb_err)?,
                detail: row.get(3).map_err(map_duckdb_err)?,
                created_at: row.get(4).map_err(map_duckdb_err)?,
            });
        }

        acc.changed.sort();
        Ok(Some(WhyReport {
            claim,
            state: acc.state,
            changed: acc.changed,
            basis: basis_entries,
            events,
        }))
    }

    pub fn get_sources_by_ids(&self, ws: &str, node_ids: &[String]) -> Result<Vec<SourceMeta>> {
        if node_ids.is_empty() {
            return Ok(Vec::new());
        }
        let placeholders = vec!["?"; node_ids.len()].join(", ");
        let sql = format!(
            "SELECT node_id, kind, source_name, locator_json, display_name
             FROM sources
             WHERE workspace = ? AND node_id IN ({placeholders})
             ORDER BY node_id ASC"
        );
        let mut sql_params: Vec<Value> = Vec::with_capacity(1 + node_ids.len());
        sql_params.push(Value::Text(ws.to_string()));
        for id in node_ids {
            sql_params.push(Value::Text(id.clone()));
        }
        let mut stmt = self.conn.prepare(&sql).map_err(map_duckdb_err)?;
        let mut rows = stmt
            .query(params_from_iter(sql_params))
            .map_err(map_duckdb_err)?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().map_err(map_duckdb_err)? {
            let raw = read_source_meta_raw(row).map_err(map_duckdb_err)?;
            out.push(parse_source_meta_raw(raw)?);
        }
        Ok(out)
    }

    pub fn list_live_source_nodes(&self, ws: &str) -> Result<Vec<SourceMeta>> {
        let mut stmt = self
            .conn
            .prepare(
                "SELECT DISTINCT s.node_id, s.kind, s.source_name, s.locator_json, s.display_name
                 FROM claim_basis cb
                 JOIN claims c
                   ON c.workspace = cb.workspace AND c.claim_id = cb.claim_id
                 JOIN sources s
                   ON s.workspace = cb.workspace AND s.node_id = cb.node_id
                 WHERE cb.workspace = ?
                   AND cb.node_id LIKE 's:%'
                 ORDER BY s.node_id ASC",
            )
            .map_err(map_duckdb_err)?;
        let mut rows = stmt.query(params![ws]).map_err(map_duckdb_err)?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().map_err(map_duckdb_err)? {
            let raw = read_source_meta_raw(row).map_err(map_duckdb_err)?;
            out.push(parse_source_meta_raw(raw)?);
        }
        Ok(out)
    }

    pub fn list_recent_events(&self, ws: &str, limit: usize) -> Result<Vec<EventRecord>> {
        let mut stmt = self
            .conn
            .prepare(
                "SELECT event_seq, ev, node_id, detail, created_at
                 FROM events
                 WHERE workspace = ?
                 ORDER BY event_seq DESC
                 LIMIT ?",
            )
            .map_err(map_duckdb_err)?;
        let mut rows = stmt
            .query(params![ws, limit.max(1) as i64])
            .map_err(map_duckdb_err)?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().map_err(map_duckdb_err)? {
            out.push(EventRecord {
                event_seq: row.get(0).map_err(map_duckdb_err)?,
                ev: row.get(1).map_err(map_duckdb_err)?,
                node_id: row.get(2).map_err(map_duckdb_err)?,
                detail: row.get(3).map_err(map_duckdb_err)?,
                created_at: row.get(4).map_err(map_duckdb_err)?,
            });
        }
        Ok(out)
    }

    pub fn health_stats(&self, ws: &str, now_epoch: i64) -> Result<WorkspaceStats> {
        let db_version: String = self
            .conn
            .query_row("SELECT version()", [], |r| r.get(0))
            .map_err(map_duckdb_err)?;
        let active_claims = self.count_active_claims(ws, now_epoch)?;
        let total_claims: i64 = self
            .conn
            .query_row(
                "SELECT COUNT(*) FROM claims WHERE workspace = ?",
                params![ws],
                |r| r.get(0),
            )
            .map_err(map_duckdb_err)?;
        let sources: i64 = self
            .conn
            .query_row(
                "SELECT COUNT(*) FROM sources WHERE workspace = ?",
                params![ws],
                |r| r.get(0),
            )
            .map_err(map_duckdb_err)?;
        let active_sessions: i64 = self
            .conn
            .query_row(
                "SELECT COUNT(*) FROM sessions WHERE workspace = ? AND expires_at > ?",
                params![ws, now_epoch],
                |r| r.get(0),
            )
            .map_err(map_duckdb_err)?;
        let events: i64 = self
            .conn
            .query_row(
                "SELECT COUNT(*) FROM events WHERE workspace = ?",
                params![ws],
                |r| r.get(0),
            )
            .map_err(map_duckdb_err)?;
        let components: i64 = self
            .conn
            .query_row(
                "SELECT COUNT(*) FROM components WHERE workspace = ?",
                params![ws],
                |r| r.get(0),
            )
            .map_err(map_duckdb_err)?;

        Ok(WorkspaceStats {
            db_version,
            active_claims,
            total_claims: total_claims.max(0) as usize,
            sources: sources.max(0) as usize,
            active_sessions: active_sessions.max(0) as usize,
            events: events.max(0) as usize,
            components: components.max(0) as usize,
        })
    }

    pub fn node_state(&self, ws: &str, node_id: &str) -> Result<Option<(i64, String)>> {
        self.conn
            .query_row(
                "SELECT applied_seq, fingerprint FROM nodes_now WHERE workspace = ? AND node_id = ?",
                params![ws, node_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()
            .map_err(map_duckdb_err)
    }

    pub fn session_read(&self, ws: &str, session_id: &str, node_id: &str) -> Result<Option<String>> {
        self.conn
            .query_row(
                "SELECT fingerprint FROM session_reads
                 WHERE workspace = ? AND session_id = ? AND node_id = ?",
                params![ws, session_id, node_id],
                |r| r.get(0),
            )
            .optional()
            .map_err(map_duckdb_err)
    }

    pub fn delete_node_now_for_test(&mut self, ws: &str, node_id: &str) -> Result<usize> {
        self.conn
            .execute(
                "DELETE FROM nodes_now WHERE workspace = ? AND node_id = ?",
                params![ws, node_id],
            )
            .map_err(map_duckdb_err)
    }
}

#[derive(Default)]
struct EvalAcc {
    state: ClaimState,
    changed: Vec<String>,
    unseen: bool,
}

impl Default for ClaimState {
    fn default() -> Self {
        ClaimState::Fresh
    }
}

impl EvalAcc {
    fn apply_node(
        &mut self,
        node_id: &str,
        expected_fp: &str,
        declared: bool,
        current_fp: Option<&str>,
        read_fp: Option<&str>,
    ) {
        // Missing source state means lost/unobserved data and is never treated as fresh.
        let effective_cur = match current_fp {
            Some(fp) => Some(fp),
            None if node_id.starts_with("s:") => Some("?"),
            None => None,
        };
        if let Some(cur) = effective_cur
            && cur != expected_fp
        {
            self.changed.push(node_id.to_string());
            if declared {
                self.state = ClaimState::Stale;
            } else if self.state == ClaimState::Fresh {
                self.state = ClaimState::Suspect;
            }
            if read_fp != Some(cur) {
                self.unseen = true;
            }
        }
    }
}

fn map_duckdb_err(e: duckdb::Error) -> ContextLoomError {
    ContextLoomError::Store(e.to_string())
}

fn ensure_meta_tx(tx: &Transaction<'_>, ws: &str) -> Result<()> {
    tx.execute(
        "INSERT INTO meta (workspace, seq) VALUES (?, 0) ON CONFLICT (workspace) DO NOTHING",
        params![ws],
    )
    .map_err(map_duckdb_err)?;
    Ok(())
}

fn next_seq_tx(tx: &Transaction<'_>, ws: &str) -> Result<i64> {
    tx.query_row(
        "INSERT INTO meta (workspace, seq) VALUES (?, 1)
         ON CONFLICT (workspace) DO UPDATE SET seq = meta.seq + 1
         RETURNING seq",
        params![ws],
        |r| r.get(0),
    )
    .map_err(map_duckdb_err)
}

fn purge_session_tx(tx: &Transaction<'_>, ws: &str, session_id: &str) -> Result<()> {
    tx.execute(
        "DELETE FROM session_reads WHERE workspace = ? AND session_id = ?",
        params![ws, session_id],
    )
    .map_err(map_duckdb_err)?;
    tx.execute(
        "DELETE FROM sessions WHERE workspace = ? AND session_id = ?",
        params![ws, session_id],
    )
    .map_err(map_duckdb_err)?;
    Ok(())
}

fn require_active_session_tx(
    tx: &Transaction<'_>,
    ws: &str,
    session_id: &str,
    now_epoch: i64,
) -> Result<bool> {
    let exp: Option<i64> = tx
        .query_row(
            "SELECT expires_at FROM sessions WHERE workspace = ? AND session_id = ?",
            params![ws, session_id],
            |r| r.get(0),
        )
        .optional()
        .map_err(map_duckdb_err)?;
    match exp {
        Some(e) if e > now_epoch => Ok(true),
        Some(_) => {
            purge_session_tx(tx, ws, session_id)?;
            Ok(false)
        }
        None => Ok(false),
    }
}

fn refresh_session_tx(
    tx: &Transaction<'_>,
    ws: &str,
    session_id: &str,
    now_epoch: i64,
    session_ttl_s: i64,
) -> Result<()> {
    if session_ttl_s <= 0 {
        return Ok(());
    }
    let expires_at = now_epoch.saturating_add(session_ttl_s);
    tx.execute(
        "UPDATE sessions SET expires_at = ? WHERE workspace = ? AND session_id = ?",
        params![expires_at, ws, session_id],
    )
    .map_err(map_duckdb_err)?;
    Ok(())
}

fn upsert_session_read_tx(
    tx: &Transaction<'_>,
    ws: &str,
    session_id: &str,
    node_id: &str,
    fingerprint: &str,
) -> Result<()> {
    tx.execute(
        "INSERT INTO session_reads (workspace, session_id, node_id, fingerprint)
         VALUES (?, ?, ?, ?)
         ON CONFLICT (workspace, session_id, node_id)
         DO UPDATE SET fingerprint = excluded.fingerprint",
        params![ws, session_id, node_id, fingerprint],
    )
    .map_err(map_duckdb_err)?;
    Ok(())
}

fn add_basis_entry(
    basis: &mut BTreeMap<String, (String, bool)>,
    node_id: &str,
    fp: &str,
    declared: bool,
) -> bool {
    if let Some(entry) = basis.get_mut(node_id) {
        if declared {
            entry.1 = true;
        }
        entry.0 == fp
    } else {
        basis.insert(node_id.to_string(), (fp.to_string(), declared));
        true
    }
}

fn load_claim_basis_tx(tx: &Transaction<'_>, ws: &str, claim_id: &str) -> Result<Vec<BasisItem>> {
    let mut stmt = tx
        .prepare_cached(
            "SELECT node_id, fingerprint, declared
             FROM claim_basis
             WHERE workspace = ? AND claim_id = ?
             ORDER BY node_id ASC",
        )
        .map_err(map_duckdb_err)?;
    let mut rows = stmt.query(params![ws, claim_id]).map_err(map_duckdb_err)?;
    let mut out = Vec::new();
    while let Some(row) = rows.next().map_err(map_duckdb_err)? {
        out.push(BasisItem {
            node_id: row.get(0).map_err(map_duckdb_err)?,
            fingerprint: row.get(1).map_err(map_duckdb_err)?,
            declared: row.get(2).map_err(map_duckdb_err)?,
        });
    }
    Ok(out)
}

fn load_claim_basis_conn(conn: &Connection, ws: &str, claim_id: &str) -> Result<Vec<BasisItem>> {
    let mut stmt = conn
        .prepare(
            "SELECT node_id, fingerprint, declared
             FROM claim_basis
             WHERE workspace = ? AND claim_id = ?
             ORDER BY node_id ASC",
        )
        .map_err(map_duckdb_err)?;
    let mut rows = stmt.query(params![ws, claim_id]).map_err(map_duckdb_err)?;
    let mut out = Vec::new();
    while let Some(row) = rows.next().map_err(map_duckdb_err)? {
        out.push(BasisItem {
            node_id: row.get(0).map_err(map_duckdb_err)?,
            fingerprint: row.get(1).map_err(map_duckdb_err)?,
            declared: row.get(2).map_err(map_duckdb_err)?,
        });
    }
    Ok(out)
}

fn read_claim_row_without_basis(row: &duckdb::Row<'_>) -> duckdb::Result<ClaimRecord> {
    let deps_raw: String = row.get(5)?;
    let deps: Vec<String> = serde_json::from_str(&deps_raw).unwrap_or_default();
    Ok(ClaimRecord {
        claim_id: row.get(0)?,
        claim_text: row.get(1)?,
        author: row.get(2)?,
        tool: row.get(3)?,
        session_id: row.get(4)?,
        deps,
        basis: Vec::new(),
        created_at: row.get(6)?,
        expires_at: row.get(7)?,
    })
}

fn read_source_meta_raw(
    row: &duckdb::Row<'_>,
) -> duckdb::Result<(String, String, Option<String>, String, String)> {
    Ok((
        row.get(0)?,
        row.get(1)?,
        row.get(2)?,
        row.get(3)?,
        row.get(4)?,
    ))
}

fn parse_source_meta_raw(
    (node_id, kind_str, source_name, locator_json, display_name): (
        String,
        String,
        Option<String>,
        String,
        String,
    ),
) -> Result<SourceMeta> {
    Ok(SourceMeta {
        node_id,
        kind: SourceKind::parse(&kind_str)?,
        source_name,
        locator_json,
        display_name,
    })
}
