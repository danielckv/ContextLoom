use contextloom::broker::BrokerClient;
use contextloom::config::Config;
use contextloom::mapper::{
    IndexSummary, embed_builtin_component, embed_builtin_text, extract_components,
    file_locator_json, file_source_node_id, index_workspace_direct, map_components_direct,
};
use contextloom::store::Store;
use contextloom::types::{
    ClaimBadgeCounts, ComponentSearchHit, LimitsConfig, ObserveStatus, SourceKind, SourceMeta,
    now_epoch_s, sha256_hex,
};
use duckdb::params;
use serde_json::{Value, json};
use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::path::Path;
use std::process::Command;
use std::thread;
use std::time::{Duration, Instant};
use tempfile::TempDir;

const BIN_PATH: &str = env!("CARGO_BIN_EXE_contextloom");

fn wait_until(timeout: Duration, cond: impl Fn() -> bool) {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if cond() {
            return;
        }
        thread::sleep(Duration::from_millis(25));
    }
    assert!(cond(), "condition not satisfied within {timeout:?}");
}

#[test]
fn test_structural_extraction_rust_python_ts_sql_go_toml_md() {
    let rust_src = r##"
use std::collections::HashMap;
use serde::{
    Deserialize,
    Serialize,
};

/// Stores active orders in memory.
#[derive(Debug, Clone)]
pub struct OrderCache<'a> {
    pub label: &'a str,
    items: HashMap<u64, String>,
}

pub enum OrderState {
    Pending,
    Paid,
}

pub trait StoreApi {
    fn count(&self) -> usize;
}

impl<'a> OrderCache<'a> {
    /// Returns the number of cached orders.
    pub fn len(&self) -> usize {
        let brace_str = "fn fake_inside_string() {}";
        let _raw = r#"
            pub fn fake_inside_raw_string() {}
        "#;
        let _ch = '{';
        let _ = brace_str;
        self.items.len()
    }
}

pub async fn process_refund(order_id: u64) -> bool {
    order_id > 0
}
"##;
    let rust_comps = extract_components("src/orders.rs", rust_src);
    assert_eq!(rust_comps[0].kind, "file");
    assert_eq!(rust_comps[0].imports.len(), 2);
    assert!(rust_comps.iter().any(|c| c.kind == "struct" && c.symbol_name == "OrderCache"));
    assert!(rust_comps.iter().any(|c| c.kind == "enum" && c.symbol_name == "OrderState"));
    assert!(rust_comps.iter().any(|c| c.kind == "trait" && c.symbol_name == "StoreApi"));
    assert!(rust_comps.iter().any(|c| c.kind == "impl" && c.symbol_name == "OrderCache"));
    let len_method = rust_comps
        .iter()
        .find(|c| c.kind == "method" && c.symbol_name == "len")
        .expect("missing OrderCache::len method");
    assert!(len_method.summary.contains("number of cached orders"));
    assert!(len_method.line_start < len_method.line_end);
    assert!(
        rust_comps
            .iter()
            .any(|c| c.kind == "function" && c.symbol_name == "process_refund")
    );
    assert!(!rust_comps.iter().any(|c| c.symbol_name == "fake_inside_string"));
    assert!(
        !rust_comps
            .iter()
            .any(|c| c.symbol_name == "fake_inside_raw_string")
    );
    for c in &rust_comps {
        assert!(c.summary.chars().count() <= 500);
    }

    let py_src = r#"
import os
from typing import (
    Dict,
    Optional,
)

class LedgerClient:
    """Client for reading ledger records."""

    async def fetch_balance(self, account_id: str) -> int:
        """Fetch current balance."""
        doc = """
        def fake_inside_docstring():
            pass
        """
        return len(doc)

def reconcile_accounts(batch_size: int) -> None:
    return None
"#;
    let py_comps = extract_components("app/ledger.py", py_src);
    assert_eq!(py_comps[0].kind, "file");
    assert_eq!(py_comps[0].imports.len(), 2);
    assert!(py_comps.iter().any(|c| c.kind == "class" && c.symbol_name == "LedgerClient"));
    let py_method = py_comps
        .iter()
        .find(|c| c.kind == "method" && c.symbol_name == "fetch_balance")
        .expect("missing fetch_balance method");
    assert!(py_method.summary.contains("Fetch current balance"));
    assert!(
        py_comps
            .iter()
            .any(|c| c.kind == "function" && c.symbol_name == "reconcile_accounts")
    );
    assert!(
        !py_comps
            .iter()
            .any(|c| c.symbol_name == "fake_inside_docstring")
    );

    let ts_src = r#"
import { readFile } from "node:fs/promises";

export interface PaymentIntent {
    id: string;
    amountCents: number;
}

export enum Currency {
    USD = "USD",
    EUR = "EUR",
}

export class PaymentGateway {
    async charge(intent: PaymentIntent): Promise<boolean> {
        const tmpl = `status \`ok\` ${intent.id}`;
        return tmpl.length > 0;
    }
}

export const formatAmount = (cents: number): string => {
    return `${cents}`;
};

export function validateCurrency(code: string): boolean {
    return code.length === 3;
}
"#;
    let ts_comps = extract_components("src/payments.ts", ts_src);
    assert!(
        ts_comps
            .iter()
            .any(|c| c.kind == "interface" && c.symbol_name == "PaymentIntent")
    );
    assert!(ts_comps.iter().any(|c| c.kind == "enum" && c.symbol_name == "Currency"));
    assert!(
        ts_comps
            .iter()
            .any(|c| c.kind == "class" && c.symbol_name == "PaymentGateway")
    );
    assert!(ts_comps.iter().any(|c| c.kind == "method" && c.symbol_name == "charge"));
    assert!(
        ts_comps
            .iter()
            .any(|c| c.kind == "function" && c.symbol_name == "formatAmount")
    );
    assert!(
        ts_comps
            .iter()
            .any(|c| c.kind == "function" && c.symbol_name == "validateCurrency")
    );

    let sql_src = r#"
-- Stores customer invoices
CREATE TABLE IF NOT EXISTS public.invoices (
    id BIGINT PRIMARY KEY,
    status TEXT NOT NULL,
    note TEXT DEFAULT '; not end'
);

CREATE OR REPLACE VIEW active_invoices AS
SELECT id, status FROM public.invoices WHERE status = 'open';
"#;
    let sql_comps = extract_components("db/schema.sql", sql_src);
    let tbl = sql_comps
        .iter()
        .find(|c| c.kind == "table" && c.symbol_name == "invoices")
        .expect("missing invoices table");
    assert_eq!(tbl.line_start, 3);
    assert_eq!(tbl.line_end, 7);
    assert!(
        sql_comps
            .iter()
            .any(|c| c.kind == "table" && c.symbol_name == "active_invoices")
    );

    let go_src = r#"
package cache

import (
    "context"
    "sync"
)

type Engine struct {
    mu sync.Mutex
}

type Backend interface {
    Get(ctx context.Context, key string) string
}

func (e *Engine) Ping() bool {
    return true
}

func NewEngine() *Engine {
    return &Engine{}
}
"#;
    let go_comps = extract_components("pkg/cache.go", go_src);
    assert!(go_comps.iter().any(|c| c.kind == "struct" && c.symbol_name == "Engine"));
    assert!(go_comps.iter().any(|c| c.kind == "interface" && c.symbol_name == "Backend"));
    assert!(go_comps.iter().any(|c| c.kind == "method" && c.symbol_name == "Ping"));
    assert!(go_comps.iter().any(|c| c.kind == "function" && c.symbol_name == "NewEngine"));

    let toml_src = r#"
workspace = "shop"

[gate]
on_unknown = "ask"

[index.embedder]
kind = "builtin-hash-v1"
"#;
    let toml_comps = extract_components("contextloom.toml", toml_src);
    assert!(toml_comps.iter().any(|c| c.kind == "config" && c.symbol_name == "gate"));
    assert!(
        toml_comps
            .iter()
            .any(|c| c.kind == "config" && c.symbol_name == "index.embedder")
    );

    let md_src = r#"
# Architecture

Overview paragraph.

```rust
# not a heading
```

## Storage Layer

Details about DuckDB.
"#;
    let md_comps = extract_components("docs/arch.md", md_src);
    assert!(
        md_comps
            .iter()
            .any(|c| c.kind == "section" && c.symbol_name == "Architecture")
    );
    assert!(
        md_comps
            .iter()
            .any(|c| c.kind == "section" && c.symbol_name == "Storage Layer")
    );
    assert!(
        !md_comps
            .iter()
            .any(|c| c.symbol_name == "not a heading")
    );
}

#[test]
fn test_deterministic_embedding_and_self_index_cosine_ranking() {
    let v1 = embed_builtin_text("openSessionAt store", 256);
    let v2 = embed_builtin_text("openSessionAt store", 256);
    assert_eq!(v1.len(), 256);
    assert_eq!(v1, v2);
    let norm: f64 = v1.iter().map(|&x| (x as f64) * (x as f64)).sum::<f64>().sqrt();
    assert!((norm - 1.0).abs() < 1e-5, "expected unit norm, got {norm}");

    let comp_vec = embed_builtin_component(
        "src/store.rs",
        "method",
        "open_session_at",
        "pub fn open_session_at(&mut self, ws: &str) -> Result<()>",
        &["crate::types::Result".to_string()],
        "Opens or refreshes a session in DuckDB.",
        256,
    );
    assert_eq!(comp_vec.len(), 256);
    assert!(comp_vec.iter().all(|f| f.is_finite()));

    // Self-index ContextLoom's own src/ directory into an in-memory DuckDB (zero side effects on repo).
    let mut store = Store::open_in_memory().unwrap();
    let repo_root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let summary = index_workspace_direct(
        store.conn_mut(),
        repo_root,
        "self",
        None,
        Some(&["src".to_string()]),
        false,
    )
    .unwrap();
    assert!(summary.indexed_files >= 5);
    assert!(summary.total_components > 20);
    assert_eq!(summary.embedder, "builtin-hash-v1");
    assert_eq!(summary.dim, 256);

    let hits = map_components_direct(
        store.conn_mut(),
        repo_root,
        "self",
        None,
        "open_session_at",
        None,
        Some("src/"),
        5,
        false,
    )
    .unwrap();
    assert!(!hits.is_empty());
    assert_eq!(hits[0].symbol_name, "open_session_at");
    assert_eq!(hits[0].file_path, "src/store.rs");
    assert!(hits[0].score > 0.5);

    let broker_hits = map_components_direct(
        store.conn_mut(),
        repo_root,
        "self",
        None,
        "BrokerClient",
        Some("struct"),
        None,
        5,
        false,
    )
    .unwrap();
    assert!(!broker_hits.is_empty());
    assert_eq!(broker_hits[0].symbol_name, "BrokerClient");
    assert_eq!(broker_hits[0].file_path, "src/broker.rs");
}

#[test]
fn test_incremental_sha256_refresh_edit_delete_and_index_file() {
    let dir = TempDir::new().unwrap();
    fs::write(
        dir.path().join("contextloom.toml"),
        "workspace = \"inc-test\"\n",
    )
    .unwrap();
    fs::create_dir_all(dir.path().join("src")).unwrap();
    fs::write(
        dir.path().join("src/alpha.rs"),
        "pub fn compute_alpha(x: i32) -> i32 { x + 1 }\n",
    )
    .unwrap();
    fs::write(
        dir.path().join("src/beta.rs"),
        "pub fn compute_beta(x: i32) -> i32 { x + 2 }\n",
    )
    .unwrap();

    let mut client = BrokerClient::new(dir.path(), "inc-test").with_binary_path(BIN_PATH);

    // 1. Initial index
    let res1: IndexSummary = serde_json::from_value(
        client.call("index_workspace", json!({})).unwrap(),
    )
    .unwrap();
    assert_eq!(res1.indexed_files, 3); // contextloom.toml + src/alpha.rs + src/beta.rs
    assert_eq!(res1.skipped_files, 0);
    assert_eq!(res1.removed_files, 0);

    // 2. No-op re-index -> all skipped
    let res2: IndexSummary = serde_json::from_value(
        client.call("index_workspace", json!({})).unwrap(),
    )
    .unwrap();
    assert_eq!(res2.indexed_files, 0);
    assert_eq!(res2.skipped_files, 3);

    // 3. Rewrite identical bytes (changes mtime) -> SHA-256 unchanged -> still skipped
    thread::sleep(Duration::from_millis(20));
    fs::write(
        dir.path().join("src/alpha.rs"),
        "pub fn compute_alpha(x: i32) -> i32 { x + 1 }\n",
    )
    .unwrap();
    let res3: IndexSummary = serde_json::from_value(
        client.call("index_workspace", json!({})).unwrap(),
    )
    .unwrap();
    assert_eq!(res3.indexed_files, 0);
    assert_eq!(res3.skipped_files, 3);

    // 4. External edit -> map_components with refresh=true automatically re-indexes via SHA-256
    fs::write(
        dir.path().join("src/alpha.rs"),
        "pub fn renamed_alpha_handler(x: i32) -> i32 { x + 10 }\n",
    )
    .unwrap();
    let hits: Vec<ComponentSearchHit> = serde_json::from_value(
        client
            .call(
                "map_components",
                json!({ "query": "renamed_alpha_handler", "refresh": true }),
            )
            .unwrap(),
    )
    .unwrap();
    assert!(!hits.is_empty());
    assert_eq!(hits[0].symbol_name, "renamed_alpha_handler");
    let old_hits: Vec<ComponentSearchHit> = serde_json::from_value(
        client
            .call(
                "map_components",
                json!({ "query": "compute_alpha", "kind": "function", "refresh": false }),
            )
            .unwrap(),
    )
    .unwrap();
    assert!(!old_hits.iter().any(|h| h.symbol_name == "compute_alpha"));

    // 5. Incremental single-file index_file
    fs::write(
        dir.path().join("src/gamma.rs"),
        "pub fn gamma_worker() -> bool { true }\n",
    )
    .unwrap();
    let idx_new = client
        .call("index_file", json!({ "path": "src/gamma.rs" }))
        .unwrap();
    assert_eq!(idx_new.get("indexed").and_then(Value::as_bool), Some(true));
    let idx_same = client
        .call("index_file", json!({ "path": "src/gamma.rs" }))
        .unwrap();
    assert_eq!(idx_same.get("indexed").and_then(Value::as_bool), Some(false));
    assert_eq!(idx_same.get("unchanged").and_then(Value::as_bool), Some(true));

    // 6. Delete file -> removed cleanly
    fs::remove_file(dir.path().join("src/beta.rs")).unwrap();
    let res4: IndexSummary = serde_json::from_value(
        client.call("index_workspace", json!({})).unwrap(),
    )
    .unwrap();
    assert_eq!(res4.removed_files, 1);
    let beta_hits: Vec<ComponentSearchHit> = serde_json::from_value(
        client
            .call(
                "map_components",
                json!({ "query": "compute_beta", "refresh": false }),
            )
            .unwrap(),
    )
    .unwrap();
    assert!(!beta_hits.iter().any(|h| h.file_path == "src/beta.rs"));

    client.shutdown().unwrap();
    let paths = client.paths().clone();
    wait_until(Duration::from_secs(5), || !paths.pid_path.exists());
}

#[test]
fn test_exclusions_secrets_symlinks_binary_size_and_gitignore() {
    let dir = TempDir::new().unwrap();
    let outside_dir = TempDir::new().unwrap();
    fs::write(
        outside_dir.path().join("secret_outside.rs"),
        "pub fn outside_secret_fn() {}\n",
    )
    .unwrap();

    fs::write(
        dir.path().join("contextloom.toml"),
        r#"
workspace = "sec-test"

[limits]
max_file_bytes = 256

[index]
exclude = ["generated/**", "*.min.js"]
"#,
    )
    .unwrap();
    fs::write(dir.path().join(".gitignore"), "ignored_by_git.rs\nignored_dir/\n").unwrap();

    fs::create_dir_all(dir.path().join("src")).unwrap();
    fs::create_dir_all(dir.path().join("generated")).unwrap();
    fs::create_dir_all(dir.path().join("ignored_dir")).unwrap();
    fs::create_dir_all(dir.path().join(".git")).unwrap();
    fs::create_dir_all(dir.path().join("target")).unwrap();
    fs::create_dir_all(dir.path().join(".claude")).unwrap();

    // Valid source file
    fs::write(
        dir.path().join("src/valid.rs"),
        "pub fn valid_keep_fn() {}\n",
    )
    .unwrap();

    // Secrets & restricted metadata
    fs::write(dir.path().join(".env"), "SECRET_KEY=topsecret\n").unwrap();
    fs::write(dir.path().join(".env.local"), "API_TOKEN=12345\n").unwrap();
    fs::write(dir.path().join("server.pem"), "-----BEGIN CERT-----\n").unwrap();
    fs::write(dir.path().join("private.key"), "-----BEGIN KEY-----\n").unwrap();
    fs::write(dir.path().join("AGENTS.md"), "# Agents instructions\n").unwrap();
    fs::write(dir.path().join("PLAN.md"), "# Plan\n").unwrap();
    fs::write(dir.path().join("BUIILD.md"), "# Build\n").unwrap();
    fs::write(dir.path().join(".doc-sync.yml"), "docs: []\n").unwrap();
    fs::write(dir.path().join(".git/config"), "[core]\n").unwrap();
    fs::write(dir.path().join("target/out.rs"), "pub fn target_fn() {}\n").unwrap();
    fs::write(dir.path().join(".claude/note.md"), "# Hidden\n").unwrap();

    // Excluded via config.index.exclude & gitignore
    fs::write(
        dir.path().join("generated/gen.rs"),
        "pub fn excluded_gen_fn() {}\n",
    )
    .unwrap();
    fs::write(dir.path().join("src/app.min.js"), "function minJsFn(){}\n").unwrap();
    fs::write(
        dir.path().join("ignored_by_git.rs"),
        "pub fn gitignored_fn() {}\n",
    )
    .unwrap();
    fs::write(
        dir.path().join("ignored_dir/sub.rs"),
        "pub fn gitignored_sub_fn() {}\n",
    )
    .unwrap();

    // Oversized & binary files
    fs::write(dir.path().join("src/oversize.rs"), "a".repeat(300)).unwrap();
    fs::write(dir.path().join("src/binary.dat"), b"hello\x00world\xff\xfe").unwrap();

    // Symlink escape outside workspace
    std::os::unix::fs::symlink(
        outside_dir.path().join("secret_outside.rs"),
        dir.path().join("src/escape_link.rs"),
    )
    .unwrap();

    let cfg = Config::from_file(&dir.path().join("contextloom.toml")).unwrap();
    let mut store = Store::open_in_memory().unwrap();
    let summary = index_workspace_direct(
        store.conn_mut(),
        dir.path(),
        &cfg.workspace,
        Some(&cfg),
        None,
        false,
    )
    .unwrap();

    // Only contextloom.toml, .gitignore, and src/valid.rs should be indexed.
    assert_eq!(summary.indexed_files, 3);

    let hits = map_components_direct(
        store.conn_mut(),
        dir.path(),
        &cfg.workspace,
        Some(&cfg),
        "valid_keep_fn",
        None,
        None,
        50,
        false,
    )
    .unwrap();
    let paths: Vec<&str> = hits.iter().map(|h| h.file_path.as_str()).collect();
    assert!(paths.contains(&"src/valid.rs"));
    for forbidden in [
        ".env",
        ".env.local",
        "server.pem",
        "private.key",
        "AGENTS.md",
        "PLAN.md",
        "BUIILD.md",
        ".doc-sync.yml",
        ".git/config",
        "target/out.rs",
        ".claude/note.md",
        "generated/gen.rs",
        "src/app.min.js",
        "ignored_by_git.rs",
        "ignored_dir/sub.rs",
        "src/oversize.rs",
        "src/binary.dat",
        "src/escape_link.rs",
    ] {
        assert!(!paths.contains(&forbidden), "forbidden path indexed: {forbidden}");
    }

    // Verify Broker index_file also refuses symlink escape & secret files
    let mut client = BrokerClient::new(dir.path(), &cfg.workspace).with_binary_path(BIN_PATH);
    let esc_res = client
        .call("index_file", json!({ "path": "src/escape_link.rs" }))
        .unwrap();
    assert_eq!(esc_res.get("indexed").and_then(Value::as_bool), Some(false));
    let env_res = client
        .call("index_file", json!({ "path": ".env" }))
        .unwrap();
    assert_eq!(env_res.get("indexed").and_then(Value::as_bool), Some(false));

    client.shutdown().unwrap();
    let broker_paths = client.paths().clone();
    wait_until(Duration::from_secs(5), || !broker_paths.pid_path.exists());

    // Also verify git check-ignore integration inside a real `git init` repository
    let git_dir = TempDir::new().unwrap();
    let git_init = Command::new("git")
        .arg("init")
        .arg("-q")
        .current_dir(git_dir.path())
        .status()
        .unwrap();
    assert!(git_init.success());
    fs::write(git_dir.path().join(".gitignore"), "*.log\nscratch/\n").unwrap();
    fs::create_dir_all(git_dir.path().join("scratch")).unwrap();
    fs::write(git_dir.path().join("keep.rs"), "pub fn kept_in_git() {}\n").unwrap();
    fs::write(git_dir.path().join("debug.log"), "ignored log\n").unwrap();
    fs::write(git_dir.path().join("scratch/tmp.rs"), "pub fn scratch_fn() {}\n").unwrap();

    let mut git_store = Store::open_in_memory().unwrap();
    let git_sum = index_workspace_direct(
        git_store.conn_mut(),
        git_dir.path(),
        "gitws",
        None,
        None,
        false,
    )
    .unwrap();
    assert_eq!(git_sum.indexed_files, 2); // .gitignore + keep.rs
    let git_hits = map_components_direct(
        git_store.conn_mut(),
        git_dir.path(),
        "gitws",
        None,
        "scratch_fn",
        None,
        None,
        20,
        false,
    )
    .unwrap();
    assert!(!git_hits.iter().any(|h| h.file_path == "scratch/tmp.rs"));
    assert!(!git_hits.iter().any(|h| h.file_path == "debug.log"));
}

#[test]
fn test_claim_badge_counts_fresh_to_stale_and_suspect_without_leaking_claim_text() {
    let dir = TempDir::new().unwrap();
    fs::write(
        dir.path().join("contextloom.toml"),
        "workspace = \"badge-ws\"\n",
    )
    .unwrap();
    fs::create_dir_all(dir.path().join("src")).unwrap();
    let app_path = dir.path().join("src/app.rs");
    let helper_path = dir.path().join("src/helper.rs");
    let app_v1 = "pub fn handle_checkout() -> i32 { 1 }\n";
    let helper_v1 = "pub fn helper_tax() -> i32 { 2 }\n";
    fs::write(&app_path, app_v1).unwrap();
    fs::write(&helper_path, helper_v1).unwrap();

    let cfg = Config::from_file(&dir.path().join("contextloom.toml")).unwrap();
    let mut store = Store::open_in_memory().unwrap();
    let now = now_epoch_s();

    // Open session, observe both files with real SHA-256, create declared & inferred claims
    store
        .open_session_at(&cfg.workspace, "sess-1", "claude", "/repo", 3600, now)
        .unwrap();
    let app_node = file_source_node_id("src/app.rs").unwrap();
    let helper_node = file_source_node_id("src/helper.rs").unwrap();
    let app_meta = SourceMeta {
        node_id: app_node.clone(),
        kind: SourceKind::File,
        source_name: None,
        locator_json: file_locator_json("src/app.rs").unwrap(),
        display_name: "src/app.rs".to_string(),
    };
    let helper_meta = SourceMeta {
        node_id: helper_node.clone(),
        kind: SourceKind::File,
        source_name: None,
        locator_json: file_locator_json("src/helper.rs").unwrap(),
        display_name: "src/helper.rs".to_string(),
    };
    let t1 = store.issue_ticket(&cfg.workspace).unwrap();
    assert_eq!(
        store
            .observe_at(
                &cfg.workspace,
                t1,
                &app_node,
                &sha256_hex(app_v1.as_bytes()),
                Some("sess-1"),
                3600,
                Some(&app_meta),
                now,
            )
            .unwrap(),
        ObserveStatus::Ok
    );
    let t2 = store.issue_ticket(&cfg.workspace).unwrap();
    assert_eq!(
        store
            .observe_at(
                &cfg.workspace,
                t2,
                &helper_node,
                &sha256_hex(helper_v1.as_bytes()),
                Some("sess-1"),
                3600,
                Some(&helper_meta),
                now,
            )
            .unwrap(),
        ObserveStatus::Ok
    );

    let secret_claim_text = "CONFIDENTIAL_CLAIM_TEXT_DO_NOT_EXPOSE_IN_MAPPER";
    let c_decl = store
        .claim_at(
            &cfg.workspace,
            "claim_decl_1",
            "sess-1",
            secret_claim_text,
            "agent",
            "claude",
            &[app_node.clone()],
            &[],
            &LimitsConfig::default(),
            now,
        )
        .unwrap();
    assert!(c_decl.is_ok());

    // Inferred claim reads both app.rs and helper.rs -> changing app.rs makes helper.rs claim suspect
    let c_inf = store
        .claim_at(
            &cfg.workspace,
            "claim_inf_1",
            "sess-1",
            "INFERRED_SECRET_TEXT_DO_NOT_EXPOSE",
            "agent",
            "claude",
            &[],
            &[],
            &LimitsConfig::default(),
            now,
        )
        .unwrap();
    assert!(c_inf.is_ok());

    let hits_fresh = map_components_direct(
        store.conn_mut(),
        dir.path(),
        &cfg.workspace,
        Some(&cfg),
        "handle_checkout",
        Some("function"),
        None,
        5,
        true,
    )
    .unwrap();
    assert_eq!(hits_fresh[0].symbol_name, "handle_checkout");
    assert_eq!(
        hits_fresh[0].claims,
        ClaimBadgeCounts {
            claim_count: 2,
            fresh: 2,
            stale: 0,
            suspect: 0,
        }
    );

    // Edit src/app.rs on disk and run map_components with refresh=true
    fs::write(&app_path, "pub fn handle_checkout() -> i32 { 999 }\n").unwrap();

    let hits_stale = map_components_direct(
        store.conn_mut(),
        dir.path(),
        &cfg.workspace,
        Some(&cfg),
        "handle_checkout",
        Some("function"),
        None,
        5,
        true,
    )
    .unwrap();
    assert_eq!(
        hits_stale[0].claims,
        ClaimBadgeCounts {
            claim_count: 2,
            fresh: 0,
            stale: 1,
            suspect: 1,
        }
    );

    let helper_hits = map_components_direct(
        store.conn_mut(),
        dir.path(),
        &cfg.workspace,
        Some(&cfg),
        "helper_tax",
        Some("function"),
        None,
        5,
        false,
    )
    .unwrap();
    assert_eq!(
        helper_hits[0].claims,
        ClaimBadgeCounts {
            claim_count: 1,
            fresh: 0,
            stale: 0,
            suspect: 1,
        }
    );

    let serialized = serde_json::to_string(&hits_stale).unwrap();
    assert!(!serialized.contains(secret_claim_text));
    assert!(!serialized.contains("INFERRED_SECRET_TEXT"));

    // Retracting the declared claim removes it from active badge counts
    assert!(
        store
            .retract_at(&cfg.workspace, "claim_decl_1", Some("sess-1"), "obsolete", 3600, now + 1)
            .unwrap()
    );
    let hits_after_retract = map_components_direct(
        store.conn_mut(),
        dir.path(),
        &cfg.workspace,
        Some(&cfg),
        "handle_checkout",
        Some("function"),
        None,
        5,
        false,
    )
    .unwrap();
    assert_eq!(
        hits_after_retract[0].claims,
        ClaimBadgeCounts {
            claim_count: 1,
            fresh: 0,
            stale: 0,
            suspect: 1,
        }
    );
}

#[test]
fn test_zero_norm_and_empty_query_nan_prevention() {
    let empty_vec = embed_builtin_text("", 256);
    assert_eq!(empty_vec.len(), 256);
    assert_eq!(empty_vec[0], 1.0);
    assert!(empty_vec[1..].iter().all(|&x| x == 0.0));

    let punct_vec = embed_builtin_text("   !@#$%^&*()   ", 256);
    assert_eq!(punct_vec[0], 1.0);
    assert!(punct_vec.iter().all(|x| x.is_finite()));

    let dir = TempDir::new().unwrap();
    fs::write(dir.path().join("lib.rs"), "pub fn ping_ok() -> bool { true }\n").unwrap();

    let mut store = Store::open_in_memory().unwrap();
    index_workspace_direct(store.conn_mut(), dir.path(), "nanws", None, None, false).unwrap();

    // Manually insert a zero-norm vector row to test SQL NaN resilience directly.
    let zero_arr = duckdb::types::Value::Array(vec![duckdb::types::Value::Float(0.0); 256]);
    store
        .conn()
        .execute(
            "INSERT INTO components
             (workspace, component_id, file_path, file_sha256, kind, symbol_name, signature,
              imports_json, summary, line_start, line_end, embedding, indexed_at)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            params![
                "nanws",
                "zero_comp_1",
                "lib.rs",
                "deadbeef",
                "function",
                "zero_norm_fn",
                "pub fn zero_norm_fn()",
                "[]",
                "zero vector",
                1i32,
                1i32,
                zero_arr,
                1i64
            ],
        )
        .unwrap();

    for q in ["", "   ", "!!!"] {
        let hits = map_components_direct(
            store.conn_mut(),
            dir.path(),
            "nanws",
            None,
            q,
            None,
            None,
            10,
            false,
        )
        .unwrap();
        assert!(!hits.is_empty());
        for h in &hits {
            assert!(h.score.is_finite(), "score must never be NaN/Inf: {:?}", h);
            assert!(h.score >= 0.0);
        }
    }
}

#[test]
fn test_http_embedder_fallback_and_dim_recreation() {
    // 1. Test local HTTP /v1/embeddings server with custom dim = 128
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let server = thread::spawn(move || {
        for _ in 0..3 {
            let Ok((mut stream, _)) = listener.accept() else {
                break;
            };
            let mut reader = BufReader::new(&mut stream);
            let mut content_len = 0usize;
            loop {
                let mut line = String::new();
                if reader.read_line(&mut line).unwrap_or(0) == 0 {
                    break;
                }
                let trimmed = line.trim();
                if trimmed.is_empty() {
                    break;
                }
                if let Some((k, v)) = trimmed.split_once(':')
                    && k.trim().eq_ignore_ascii_case("content-length")
                {
                    content_len = v.trim().parse::<usize>().unwrap_or(0);
                }
            }
            let mut body_buf = vec![0u8; content_len];
            if content_len > 0 {
                let _ = reader.read_exact(&mut body_buf);
            }
            let body: Value = serde_json::from_slice(&body_buf).unwrap_or(json!({}));
            let inputs = body
                .get("input")
                .and_then(Value::as_array)
                .map(|a| a.len())
                .unwrap_or(1);
            let mut data = Vec::with_capacity(inputs);
            for idx in 0..inputs {
                let mut vec = vec![0.0f64; 128];
                vec[0] = 1.0;
                data.push(json!({ "index": idx, "embedding": vec }));
            }
            let resp_body = json!({ "data": data }).to_string();
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                resp_body.len(),
                resp_body
            );
            let _ = stream.write_all(resp.as_bytes());
        }
    });

    let dir = TempDir::new().unwrap();
    fs::write(
        dir.path().join("src.rs"),
        "pub fn http_indexed_fn() -> i32 { 7 }\n",
    )
    .unwrap();
    let cfg_toml = format!(
        r#"
workspace = "http-ws"

[index]
dim = 128

[index.embedder]
kind = "http"
endpoint = "http://{addr}/v1/embeddings"
model = "local-embed"
timeout_ms = 1000
fallback_to_builtin = false
"#
    );
    let cfg = Config::from_toml_str(&cfg_toml).unwrap();
    let mut store = Store::open_in_memory().unwrap();
    let summary =
        index_workspace_direct(store.conn_mut(), dir.path(), &cfg.workspace, Some(&cfg), None, false)
            .unwrap();
    assert_eq!(summary.embedder, "http");
    assert_eq!(summary.dim, 128);

    let hits = map_components_direct(
        store.conn_mut(),
        dir.path(),
        &cfg.workspace,
        Some(&cfg),
        "http_indexed_fn",
        None,
        None,
        5,
        false,
    )
    .unwrap();
    assert!(!hits.is_empty());
    assert!(hits.iter().any(|h| h.symbol_name == "http_indexed_fn"));
    drop(server);

    // 2. Test fallback_to_builtin = true when HTTP endpoint fails, and dim recreation 128 -> 256
    let fallback_cfg = Config::from_toml_str(
        r#"
workspace = "http-ws"

[index]
dim = 256

[index.embedder]
kind = "http"
endpoint = "http://127.0.0.1:9/v1/embeddings"
timeout_ms = 200
fallback_to_builtin = true
"#,
    )
    .unwrap();
    let fb_summary = index_workspace_direct(
        store.conn_mut(),
        dir.path(),
        &fallback_cfg.workspace,
        Some(&fallback_cfg),
        None,
        false,
    )
    .unwrap();
    assert_eq!(fb_summary.embedder, "builtin-hash-v1");
    assert_eq!(fb_summary.dim, 256);
}

#[test]
fn test_cli_index_and_map_end_to_end() {
    let dir = TempDir::new().unwrap();
    fs::write(
        dir.path().join("contextloom.toml"),
        "workspace = \"cli-ws\"\n",
    )
    .unwrap();
    fs::create_dir_all(dir.path().join("src")).unwrap();
    fs::write(
        dir.path().join("src/router.rs"),
        "/// Routes incoming API requests.\npub fn route_request(path: &str) -> bool { !path.is_empty() }\n",
    )
    .unwrap();

    // 1. `contextloom index --json`
    let idx_out = Command::new(BIN_PATH)
        .current_dir(dir.path())
        .args(["index", "--json"])
        .output()
        .unwrap();
    assert!(
        idx_out.status.success(),
        "index failed: {}",
        String::from_utf8_lossy(&idx_out.stderr)
    );
    let idx_summary: IndexSummary = serde_json::from_slice(&idx_out.stdout).unwrap();
    assert_eq!(idx_summary.indexed_files, 2);
    assert_eq!(idx_summary.embedder, "builtin-hash-v1");
    assert_eq!(idx_summary.dim, 256);

    // 2. `contextloom index` human output
    let idx_human = Command::new(BIN_PATH)
        .current_dir(dir.path())
        .args(["index"])
        .output()
        .unwrap();
    assert!(idx_human.status.success());
    let idx_stdout = String::from_utf8_lossy(&idx_human.stdout);
    assert!(idx_stdout.contains("Indexed 0 files (2 skipped, 0 removed)"));

    // 3. `contextloom map route_request --kind function --path src/ --limit 3 --json`
    let map_json = Command::new(BIN_PATH)
        .current_dir(dir.path())
        .args([
            "map",
            "route_request",
            "--kind",
            "function",
            "--path",
            "src/",
            "--limit",
            "3",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(
        map_json.status.success(),
        "map --json failed: {}",
        String::from_utf8_lossy(&map_json.stderr)
    );
    let hits: Vec<ComponentSearchHit> = serde_json::from_slice(&map_json.stdout).unwrap();
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].symbol_name, "route_request");
    assert_eq!(hits[0].file_path, "src/router.rs");

    // 4. `contextloom map route_request --no-refresh` human output
    let map_human = Command::new(BIN_PATH)
        .current_dir(dir.path())
        .args(["map", "route_request", "--no-refresh"])
        .output()
        .unwrap();
    assert!(map_human.status.success());
    let map_stdout = String::from_utf8_lossy(&map_human.stdout);
    assert!(map_stdout.contains("[function] route_request"));
    assert!(map_stdout.contains("src/router.rs:"));

    // Cleanly shut down the spawned broker
    let mut client = BrokerClient::new(dir.path(), "cli-ws").with_binary_path(BIN_PATH);
    client.shutdown().unwrap();
    let paths = client.paths().clone();
    wait_until(Duration::from_secs(5), || !paths.pid_path.exists());
}
