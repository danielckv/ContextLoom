use contextloom::config::{Config, compile_postgres_query};
use contextloom::store::Store;
use contextloom::types::{
    ClaimResult, ClaimState, ContextLoomError, LimitsConfig, ObserveStatus, SourceKind, SourceMeta,
    StateMode, StateOutcome, claim_node_id, generate_claim_id, source_node_id,
};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Instant;

fn make_source_meta(name: &str, locator: &str) -> SourceMeta {
    let node_id = source_node_id(locator);
    SourceMeta {
        node_id,
        kind: SourceKind::File,
        source_name: None,
        locator_json: locator.to_string(),
        display_name: name.to_string(),
    }
}

fn s_node(tag: &str) -> (String, SourceMeta) {
    let locator = format!(r#"{{"kind":"file","path":"{tag}"}}"#);
    let meta = make_source_meta(tag, &locator);
    (meta.node_id.clone(), meta)
}

#[test]
fn test_config_validation() {
    let valid = r#"
workspace = "shop-1"

[gate]
on_unknown = "deny"

[gate.guard]
claude = ["mcp__payments__.*"]
agy = ["mcp_payments_.*"]
omp = ["mcp__payments_.*"]

[gate.guard_command]
any = ["^git push\\b", "\\bterraform apply\\b"]

[limits]
claim_text_max_chars = 1500
max_basis = 128

[source.order]
kind = "postgres"
dsn_env = "SHOP_DSN"
query = "SELECT status, total FROM orders WHERE id = %(id)s AND tag LIKE '100%%'"
params = { id = "int" }

[files]
allow_gitignored = false
deny_paths = ["secrets/**"]

[index]
enabled = true
dim = 256

[index.embedder]
kind = "http"
endpoint = "http://127.0.0.1:11434/v1/embeddings"
model = "nomic-embed-text"
api_key_env = "EMBED_API_KEY"
timeout_ms = 1500
fallback_to_builtin = true
"#;
    let cfg = Config::from_toml_str(valid).expect("valid config must parse");
    assert_eq!(cfg.workspace, "shop-1");
    assert_eq!(cfg.limits.claim_text_max_chars, 1500);
    assert_eq!(cfg.limits.max_basis, 128);
    assert_eq!(
        cfg.compile_tool_guard_regexes("claude").unwrap().len(),
        1
    );
    assert_eq!(
        cfg.compile_command_guard_regexes("omp").unwrap().len(),
        2
    );

    let (compiled, order) =
        compile_postgres_query("SELECT * FROM orders WHERE id = %(id)s AND tag LIKE '100%%' AND alt = %(id)s")
            .unwrap();
    assert_eq!(
        compiled,
        "SELECT * FROM orders WHERE id = $1 AND tag LIKE '100%' AND alt = $1"
    );
    assert_eq!(order, vec!["id".to_string()]);

    // Workspace regex rejection
    for bad_ws in ["", "Shop", "my_ws", &"a".repeat(41), "bad ws"] {
        let raw = format!("workspace = \"{bad_ws}\"\n");
        assert!(Config::from_toml_str(&raw).is_err(), "expected workspace {bad_ws:?} to fail");
    }

    // Unknown keys rejected
    assert!(Config::from_toml_str("workspace = \"ok\"\nredis_url_env = \"REDIS_URL\"\n").is_err());
    assert!(Config::from_toml_str("workspace = \"ok\"\n[gate]\nunknown_key = true\n").is_err());

    // Plaintext URL/password in *_env rejected
    let plaintext_dsn = r#"
workspace = "ok"
[source.bad]
kind = "postgres"
dsn_env = "postgres://user:pass@localhost/db"
query = "SELECT 1"
"#;
    assert!(Config::from_toml_str(plaintext_dsn).is_err());

    let plaintext_key = r#"
workspace = "ok"
[index.embedder]
kind = "http"
endpoint = "http://127.0.0.1:8080/embed"
api_key_env = "sk-secret-token"
"#;
    assert!(Config::from_toml_str(plaintext_key).is_err());

    let creds_in_url = r#"
workspace = "ok"
[index.embedder]
kind = "http"
endpoint = "http://user:pass@127.0.0.1:8080/embed"
"#;
    assert!(Config::from_toml_str(creds_in_url).is_err());

    // Reject %s and placeholder/param mismatches
    let bare_percent_s = r#"
workspace = "ok"
[source.bad]
kind = "postgres"
dsn_env = "PG_DSN"
query = "SELECT * FROM orders WHERE id = %s"
params = { id = "int" }
"#;
    assert!(Config::from_toml_str(bare_percent_s).is_err());

    let mismatch_params = r#"
workspace = "ok"
[source.bad]
kind = "postgres"
dsn_env = "PG_DSN"
query = "SELECT * FROM orders WHERE id = %(order_id)s"
params = { id = "int" }
"#;
    assert!(Config::from_toml_str(mismatch_params).is_err());
}

#[test]
fn test_phase1_case01_50_parallel_claims_kept() {
    let store = Arc::new(Mutex::new(Store::open_in_memory().unwrap()));
    let limits = LimitsConfig::default();
    let ws = "shop";
    let now = 1_000_000;

    {
        let mut s = store.lock().unwrap();
        s.open_session_at(ws, "sess-1", "claude", "/repo", limits.session_ttl_s, now)
            .unwrap();
        let (sid, smeta) = s_node("orders.sql");
        let t = s.issue_ticket(ws).unwrap();
        s.observe_at(
            ws,
            t,
            &sid,
            "fp1",
            Some("sess-1"),
            limits.session_ttl_s,
            Some(&smeta),
            now,
        )
        .unwrap();
    }

    let (src_id, _) = s_node("orders.sql");
    let mut handles = Vec::new();
    for i in 0..50 {
        let store_c = Arc::clone(&store);
        let limits_c = limits.clone();
        let src_c = src_id.clone();
        handles.push(std::thread::spawn(move || {
            let cid = generate_claim_id().unwrap();
            let mut s = store_c.lock().unwrap();
            s.claim_at(
                ws,
                &cid,
                "sess-1",
                &format!("claim {i}"),
                "agent",
                "claude",
                std::slice::from_ref(&src_c),
                &[],
                &limits_c,
                now,
            )
            .unwrap()
        }));
    }

    for h in handles {
        assert!(h.join().unwrap().is_ok());
    }

    let s = store.lock().unwrap();
    assert_eq!(s.count_active_claims(ws, now).unwrap(), 50);
}

#[test]
fn test_phase1_case02_change_reaches_other_session_via_nested_claim() {
    let mut store = Store::open_in_memory().unwrap();
    let limits = LimitsConfig::default();
    let ws = "shop";
    let now = 10_000;
    let (s1, m1) = s_node("order_42");

    store
        .open_session_at(ws, "sA", "claude", "/repo", limits.session_ttl_s, now)
        .unwrap();
    let t = store.issue_ticket(ws).unwrap();
    store
        .observe_at(
            ws,
            t,
            &s1,
            "fp1",
            Some("sA"),
            limits.session_ttl_s,
            Some(&m1),
            now,
        )
        .unwrap();
    assert!(
        store
            .claim_at(
                ws,
                "c1",
                "sA",
                "order qualifies",
                "a1",
                "claude",
                std::slice::from_ref(&s1),
                &[],
                &limits,
                now,
            )
            .unwrap()
            .is_ok()
    );

    store
        .open_session_at(ws, "sB", "omp", "/repo", limits.session_ttl_s, now)
        .unwrap();
    let r = store
        .state_at(
            ws,
            StateMode::Recall,
            "sB",
            &["c1".into()],
            limits.session_ttl_s,
            now,
        )
        .unwrap();
    assert_eq!(
        r,
        StateOutcome::Claims(vec![contextloom::StateEntry {
            id: "c1".into(),
            state: ClaimState::Fresh,
            changed: vec![],
        }])
    );
    assert!(
        store
            .claim_at(
                ws,
                "c2",
                "sB",
                "prepare refund",
                "a2",
                "omp",
                &[claim_node_id("c1")],
                &[],
                &limits,
                now,
            )
            .unwrap()
            .is_ok()
    );

    // Source changes externally without a session
    let t2 = store.issue_ticket(ws).unwrap();
    let obs = store
        .observe_at(ws, t2, &s1, "fp2", None, 0, Some(&m1), now + 5)
        .unwrap();
    assert_eq!(obs, ObserveStatus::Changed);

    // Session B gate sees c2 stale due to s1
    let g = store
        .state_at(ws, StateMode::Gate, "sB", &[], limits.session_ttl_s, now + 5)
        .unwrap();
    match g {
        StateOutcome::Claims(entries) => {
            assert_eq!(entries.len(), 2);
            assert!(entries.iter().any(|e| e.id == "c2" && e.state == ClaimState::Stale && e.changed == vec![s1.clone()]));
        }
        other => panic!("unexpected gate outcome: {other:?}"),
    }

    // Session C recalls c2 -> stale
    store
        .open_session_at(ws, "sC", "agy", "/repo", limits.session_ttl_s, now + 6)
        .unwrap();
    let rc = store
        .state_at(
            ws,
            StateMode::Recall,
            "sC",
            &["c2".into()],
            limits.session_ttl_s,
            now + 6,
        )
        .unwrap();
    assert_eq!(
        rc,
        StateOutcome::Claims(vec![contextloom::StateEntry {
            id: "c2".into(),
            state: ClaimState::Stale,
            changed: vec![s1],
        }])
    );
}

#[test]
fn test_phase1_case03_unrelated_source_blocks_nothing() {
    let mut store = Store::open_in_memory().unwrap();
    let limits = LimitsConfig::default();
    let ws = "shop";
    let now = 10_000;
    let (s1, m1) = s_node("a.rs");
    let (s2, m2) = s_node("b.rs");

    store
        .open_session_at(ws, "sA", "claude", "/repo", limits.session_ttl_s, now)
        .unwrap();
    let t1 = store.issue_ticket(ws).unwrap();
    store
        .observe_at(ws, t1, &s1, "fp1", Some("sA"), limits.session_ttl_s, Some(&m1), now)
        .unwrap();
    let t2 = store.issue_ticket(ws).unwrap();
    store
        .observe_at(ws, t2, &s2, "fp2", Some("sA"), limits.session_ttl_s, Some(&m2), now)
        .unwrap();

    store
        .claim_at(
            ws,
            "c1",
            "sA",
            "depends only on a.rs",
            "a1",
            "claude",
            &[s1],
            &[],
            &limits,
            now,
        )
        .unwrap();

    // Unrelated s2 changes
    let t3 = store.issue_ticket(ws).unwrap();
    store
        .observe_at(ws, t3, &s2, "fp2_changed", None, 0, Some(&m2), now + 1)
        .unwrap();

    assert_eq!(
        store
            .state_at(ws, StateMode::Gate, "sA", &[], limits.session_ttl_s, now + 1)
            .unwrap(),
        StateOutcome::Claims(vec![])
    );
}

#[test]
fn test_phase1_case04_changed_before_claim_saved_is_immediately_stale() {
    let mut store = Store::open_in_memory().unwrap();
    let limits = LimitsConfig::default();
    let ws = "shop";
    let now = 10_000;
    let (s1, m1) = s_node("order");

    store
        .open_session_at(ws, "sA", "claude", "/repo", limits.session_ttl_s, now)
        .unwrap();
    let t1 = store.issue_ticket(ws).unwrap();
    store
        .observe_at(ws, t1, &s1, "fp_old", Some("sA"), limits.session_ttl_s, Some(&m1), now)
        .unwrap();

    // Source changes BEFORE sA calls claim
    let t2 = store.issue_ticket(ws).unwrap();
    store
        .observe_at(ws, t2, &s1, "fp_new", None, 0, Some(&m1), now + 1)
        .unwrap();

    let res = store
        .claim_at(
            ws,
            "c1",
            "sA",
            "stale at birth",
            "a1",
            "claude",
            std::slice::from_ref(&s1),
            &[],
            &limits,
            now + 2,
        )
        .unwrap();
    assert!(res.is_ok());

    let gate = store
        .state_at(ws, StateMode::Gate, "sA", &[], limits.session_ttl_s, now + 2)
        .unwrap();
    assert_eq!(
        gate,
        StateOutcome::Claims(vec![contextloom::StateEntry {
            id: "c1".into(),
            state: ClaimState::Stale,
            changed: vec![s1],
        }])
    );
}

#[test]
fn test_phase1_case05_inferred_suspect_and_declared_wins() {
    let mut store = Store::open_in_memory().unwrap();
    let limits = LimitsConfig::default();
    let ws = "shop";
    let now = 10_000;
    let (s1, m1) = s_node("s1");
    let (s2, m2) = s_node("s2");

    store
        .open_session_at(ws, "sA", "claude", "/repo", limits.session_ttl_s, now)
        .unwrap();
    let t1 = store.issue_ticket(ws).unwrap();
    store
        .observe_at(ws, t1, &s1, "fp1", Some("sA"), limits.session_ttl_s, Some(&m1), now)
        .unwrap();
    let t2 = store.issue_ticket(ws).unwrap();
    store
        .observe_at(ws, t2, &s2, "fp2", Some("sA"), limits.session_ttl_s, Some(&m2), now)
        .unwrap();

    // Inferred claim (empty deps)
    assert!(
        store
            .claim_at(ws, "c_inf", "sA", "inferred", "a1", "claude", &[], &[], &limits, now)
            .unwrap()
            .is_ok()
    );

    // Session B recalls c_inf and also reads s1, then saves declared claim depending on [c_inf, s1]
    store
        .open_session_at(ws, "sB", "omp", "/repo", limits.session_ttl_s, now)
        .unwrap();
    store
        .state_at(
            ws,
            StateMode::Recall,
            "sB",
            &["c_inf".into()],
            limits.session_ttl_s,
            now,
        )
        .unwrap();
    let t3 = store.issue_ticket(ws).unwrap();
    store
        .observe_at(ws, t3, &s1, "fp1", Some("sB"), limits.session_ttl_s, Some(&m1), now)
        .unwrap();
    assert!(
        store
            .claim_at(
                ws,
                "c_decl",
                "sB",
                "declared upgrade",
                "a2",
                "omp",
                &[claim_node_id("c_inf"), s1.clone()],
                &[],
                &limits,
                now,
            )
            .unwrap()
            .is_ok()
    );

    // Change s1 -> c_inf becomes Suspect, while c_decl upgrades s1 to declared -> Stale!
    let t4 = store.issue_ticket(ws).unwrap();
    store
        .observe_at(ws, t4, &s1, "fp1_new", None, 0, Some(&m1), now + 1)
        .unwrap();

    let res = store
        .state_at(
            ws,
            StateMode::Recall,
            "sB",
            &["c_inf".into(), "c_decl".into()],
            limits.session_ttl_s,
            now + 1,
        )
        .unwrap();
    assert_eq!(
        res,
        StateOutcome::Claims(vec![
            contextloom::StateEntry {
                id: "c_inf".into(),
                state: ClaimState::Suspect,
                changed: vec![s1.clone()],
            },
            contextloom::StateEntry {
                id: "c_decl".into(),
                state: ClaimState::Stale,
                changed: vec![s1],
            },
        ])
    );
}

#[test]
fn test_phase1_case06_change_and_change_back_is_fresh() {
    let mut store = Store::open_in_memory().unwrap();
    let limits = LimitsConfig::default();
    let ws = "shop";
    let now = 10_000;
    let (s1, m1) = s_node("flag");

    store
        .open_session_at(ws, "sA", "claude", "/repo", limits.session_ttl_s, now)
        .unwrap();
    let t1 = store.issue_ticket(ws).unwrap();
    store
        .observe_at(ws, t1, &s1, "fp1", Some("sA"), limits.session_ttl_s, Some(&m1), now)
        .unwrap();
    store
        .claim_at(ws, "c1", "sA", "flag is 1", "a1", "claude", &[s1.clone()], &[], &limits, now)
        .unwrap();

    let t2 = store.issue_ticket(ws).unwrap();
    store
        .observe_at(ws, t2, &s1, "fp2", None, 0, Some(&m1), now + 1)
        .unwrap();
    assert_eq!(
        store
            .state_at(ws, StateMode::Gate, "sA", &[], limits.session_ttl_s, now + 1)
            .unwrap(),
        StateOutcome::Claims(vec![contextloom::StateEntry {
            id: "c1".into(),
            state: ClaimState::Stale,
            changed: vec![s1.clone()],
        }])
    );

    // Change back to fp1
    let t3 = store.issue_ticket(ws).unwrap();
    store
        .observe_at(ws, t3, &s1, "fp1", None, 0, Some(&m1), now + 2)
        .unwrap();
    assert_eq!(
        store
            .state_at(ws, StateMode::Gate, "sA", &[], limits.session_ttl_s, now + 2)
            .unwrap(),
        StateOutcome::Claims(vec![])
    );
    assert_eq!(
        store
            .state_at(
                ws,
                StateMode::Recall,
                "sA",
                &["c1".into()],
                limits.session_ttl_s,
                now + 2
            )
            .unwrap(),
        StateOutcome::Claims(vec![contextloom::StateEntry {
            id: "c1".into(),
            state: ClaimState::Fresh,
            changed: vec![],
        }])
    );
}

#[test]
fn test_phase1_case07_overlapping_older_read_returns_retry_and_not_recorded() {
    let mut store = Store::open_in_memory().unwrap();
    let limits = LimitsConfig::default();
    let ws = "shop";
    let now = 10_000;
    let (s1, m1) = s_node("row");

    store
        .open_session_at(ws, "sA", "claude", "/repo", limits.session_ttl_s, now)
        .unwrap();
    let t0 = store.issue_ticket(ws).unwrap();
    store
        .observe_at(ws, t0, &s1, "fp1", Some("sA"), limits.session_ttl_s, Some(&m1), now)
        .unwrap();

    // Two overlapping reads take tickets t1 < t2; t2 commits fp2 first.
    let t1 = store.issue_ticket(ws).unwrap();
    let t2 = store.issue_ticket(ws).unwrap();
    assert!(t1 < t2);

    let res2 = store
        .observe_at(ws, t2, &s1, "fp2", None, 0, Some(&m1), now + 1)
        .unwrap();
    assert_eq!(res2, ObserveStatus::Changed);

    let res1 = store
        .observe_at(
            ws,
            t1,
            &s1,
            "fp1",
            Some("sA"),
            limits.session_ttl_s,
            Some(&m1),
            now + 2,
        )
        .unwrap();
    assert_eq!(res1, ObserveStatus::Retry);

    // Neither nodes_now nor session_reads was overwritten with stale fp1.
    let (_, cur_fp) = store.node_state(ws, &s1).unwrap().unwrap();
    assert_eq!(cur_fp, "fp2");
    assert_eq!(store.session_read(ws, "sA", &s1).unwrap().as_deref(), Some("fp1"));
}

#[test]
fn test_phase1_case08_retraction_reaches_dependents() {
    let mut store = Store::open_in_memory().unwrap();
    let limits = LimitsConfig::default();
    let ws = "shop";
    let now = 10_000;
    let (s1, m1) = s_node("doc");

    store
        .open_session_at(ws, "sA", "claude", "/repo", limits.session_ttl_s, now)
        .unwrap();
    let t = store.issue_ticket(ws).unwrap();
    store
        .observe_at(ws, t, &s1, "fp1", Some("sA"), limits.session_ttl_s, Some(&m1), now)
        .unwrap();
    store
        .claim_at(ws, "c1", "sA", "parent", "a1", "claude", &[s1], &[], &limits, now)
        .unwrap();

    store
        .open_session_at(ws, "sB", "omp", "/repo", limits.session_ttl_s, now)
        .unwrap();
    store
        .state_at(
            ws,
            StateMode::Recall,
            "sB",
            &["c1".into()],
            limits.session_ttl_s,
            now,
        )
        .unwrap();
    store
        .claim_at(
            ws,
            "c2",
            "sB",
            "child",
            "a2",
            "omp",
            &[claim_node_id("c1")],
            &[],
            &limits,
            now,
        )
        .unwrap();

    assert!(
        store
            .retract_at(ws, "c1", Some("sA"), "superseded", limits.session_ttl_s, now + 1)
            .unwrap()
    );

    let g = store
        .state_at(ws, StateMode::Gate, "sB", &[], limits.session_ttl_s, now + 2)
        .unwrap();
    match g {
        StateOutcome::Claims(entries) => {
            assert!(entries.iter().any(|e| {
                e.id == "c2"
                    && e.state == ClaimState::Stale
                    && e.changed == vec![claim_node_id("c1")]
            }));
        }
        other => panic!("unexpected gate outcome: {other:?}"),
    }
}

#[test]
fn test_phase1_case09_all_reason_codes() {
    let mut store = Store::open_in_memory().unwrap();
    let mut limits = LimitsConfig::default();
    let ws = "shop";
    let now = 10_000;
    let (s1, m1) = s_node("f1");
    let (s2, m2) = s_node("f2");

    // 1. no_session (unknown and expired)
    assert_eq!(
        store
            .claim_at(ws, "c_nosess", "missing", "hi", "a", "claude", &[s1.clone()], &[], &limits, now)
            .unwrap(),
        ClaimResult::Error {
            reason: "no_session".into()
        }
    );

    // 2. claim_too_long
    limits.claim_text_max_chars = 5;
    store
        .open_session_at(ws, "sA", "claude", "/repo", limits.session_ttl_s, now)
        .unwrap();
    assert_eq!(
        store
            .claim_at(ws, "c_long", "sA", "123456", "a", "claude", &[s1.clone()], &[], &limits, now)
            .unwrap(),
        ClaimResult::Error {
            reason: "claim_too_long".into()
        }
    );
    limits.claim_text_max_chars = 2000;

    // 3. no_evidence (inferred on empty session)
    assert_eq!(
        store
            .claim_at(ws, "c_noev", "sA", "ok", "a", "claude", &[], &[], &limits, now)
            .unwrap(),
        ClaimResult::Error {
            reason: "no_evidence".into()
        }
    );

    // 4. not_read:<node>
    assert_eq!(
        store
            .claim_at(ws, "c_nr", "sA", "ok", "a", "claude", std::slice::from_ref(&s1), &[], &limits, now)
            .unwrap(),
        ClaimResult::Error {
            reason: format!("not_read:{s1}")
        }
    );

    // Observe s1, create c1
    let t1 = store.issue_ticket(ws).unwrap();
    store
        .observe_at(ws, t1, &s1, "fp1", Some("sA"), limits.session_ttl_s, Some(&m1), now)
        .unwrap();
    assert_eq!(
        store
            .claim_at(ws, "c1", "sA", "ok", "a", "claude", std::slice::from_ref(&s1), &[], &limits, now)
            .unwrap(),
        ClaimResult::Ok {
            claim_id: "c1".into()
        }
    );

    // 5. exists
    assert_eq!(
        store
            .claim_at(ws, "c1", "sA", "ok", "a", "claude", std::slice::from_ref(&s1), &[], &limits, now)
            .unwrap(),
        ClaimResult::Exists {
            claim_id: "c1".into()
        }
    );

    // 6. evidence_conflict:<node>
    let t2 = store.issue_ticket(ws).unwrap();
    store
        .observe_at(ws, t2, &s1, "fp1_new", Some("sA"), limits.session_ttl_s, Some(&m1), now + 1)
        .unwrap();
    assert_eq!(
        store
            .claim_at(
                ws,
                "c_conf",
                "sA",
                "conflict",
                "a",
                "claude",
                &[claim_node_id("c1"), s1.clone()],
                &[],
                &limits,
                now + 1
            )
            .unwrap(),
        ClaimResult::Error {
            reason: format!("evidence_conflict:{s1}")
        }
    );

    // 7. retracted:<node>
    store
        .retract_at(ws, "c1", Some("sA"), "bad", limits.session_ttl_s, now + 2)
        .unwrap();
    assert_eq!(
        store
            .claim_at(
                ws,
                "c_ret",
                "sA",
                "after retract",
                "a",
                "claude",
                &[claim_node_id("c1")],
                &[],
                &limits,
                now + 2
            )
            .unwrap(),
        ClaimResult::Error {
            reason: format!("retracted:{}", claim_node_id("c1"))
        }
    );

    // 8. expired:<node>
    let mut short_limits = limits.clone();
    short_limits.claim_ttl_s = 5;
    store
        .claim_at(ws, "c_exp", "sA", "soon expired", "a", "claude", std::slice::from_ref(&s1), &[], &short_limits, now + 2)
        .unwrap();
    assert_eq!(store.prune_at(ws, 100, now + 10).unwrap(), 1);
    assert_eq!(
        store
            .claim_at(
                ws,
                "c_use_exp",
                "sA",
                "uses expired",
                "a",
                "claude",
                &[claim_node_id("c_exp")],
                &[],
                &limits,
                now + 10
            )
            .unwrap(),
        ClaimResult::Error {
            reason: format!("expired:{}", claim_node_id("c_exp"))
        }
    );

    // 9. basis_too_large
    let t3 = store.issue_ticket(ws).unwrap();
    store
        .observe_at(ws, t3, &s2, "fp2", Some("sA"), limits.session_ttl_s, Some(&m2), now + 11)
        .unwrap();
    let mut small_basis = limits.clone();
    small_basis.max_basis = 1;
    assert_eq!(
        store
            .claim_at(
                ws,
                "c_big_basis",
                "sA",
                "too many deps",
                "a",
                "claude",
                &[s1.clone(), s2],
                &[],
                &small_basis,
                now + 11
            )
            .unwrap(),
        ClaimResult::Error {
            reason: "basis_too_large".into()
        }
    );

    // 10. session_full
    let mut small_sess = limits.clone();
    small_sess.max_session_claims = 1;
    assert_eq!(
        store
            .claim_at(ws, "c_sess_full", "sA", "over", "a", "claude", std::slice::from_ref(&s1), &[], &small_sess, now + 11)
            .unwrap(),
        ClaimResult::Error {
            reason: "session_full".into()
        }
    );

    // 11. workspace_full
    let mut small_ws = limits.clone();
    small_ws.max_claims = 1;
    assert_eq!(
        store
            .claim_at(ws, "c_ws_full", "sA", "over", "a", "claude", &[s1], &[], &small_ws, now + 11)
            .unwrap(),
        ClaimResult::Error {
            reason: "workspace_full".into()
        }
    );

    // 12. observe with expired session returns NoSession
    let exp_time = now + 11 + limits.session_ttl_s + 1;
    let t4 = store.issue_ticket(ws).unwrap();
    let err = store
        .observe_at(ws, t4, "s:dummy", "fp", Some("sA"), limits.session_ttl_s, None, exp_time)
        .unwrap_err();
    assert!(matches!(err, ContextLoomError::NoSession));
}

#[test]
fn test_phase1_case10_expired_claim_forgotten_dependents_keep_evidence() {
    let mut store = Store::open_in_memory().unwrap();
    let ws = "shop";
    let now = 10_000;
    let (s1, m1) = s_node("ledger");

    let mut short = LimitsConfig::default();
    short.claim_ttl_s = 10;
    let long = LimitsConfig::default();

    store
        .open_session_at(ws, "sA", "claude", "/repo", long.session_ttl_s, now)
        .unwrap();
    let t1 = store.issue_ticket(ws).unwrap();
    store
        .observe_at(ws, t1, &s1, "fp1", Some("sA"), long.session_ttl_s, Some(&m1), now)
        .unwrap();
    assert!(
        store
            .claim_at(ws, "c_parent", "sA", "parent", "a1", "claude", std::slice::from_ref(&s1), &[], &short, now)
            .unwrap()
            .is_ok()
    );
    assert!(
        store
            .claim_at(
                ws,
                "c_child",
                "sA",
                "child",
                "a1",
                "claude",
                &[claim_node_id("c_parent")],
                &[],
                &long,
                now
            )
            .unwrap()
            .is_ok()
    );

    // Prune after c_parent expires
    assert_eq!(store.prune_at(ws, 100, now + 20).unwrap(), 1);
    assert!(store.node_state(ws, &claim_node_id("c_parent")).unwrap().is_none());

    // c_child is still fresh because missing c_parent only means expired, and s1 still matches fp1
    assert_eq!(
        store
            .state_at(
                ws,
                StateMode::Recall,
                "sA",
                &["c_child".into()],
                long.session_ttl_s,
                now + 20
            )
            .unwrap(),
        StateOutcome::Claims(vec![contextloom::StateEntry {
            id: "c_child".into(),
            state: ClaimState::Fresh,
            changed: vec![],
        }])
    );

    // Now s1 changes -> c_child becomes Stale via its retained copy of s1 in claim_basis
    let t2 = store.issue_ticket(ws).unwrap();
    store
        .observe_at(ws, t2, &s1, "fp2", None, 0, Some(&m1), now + 21)
        .unwrap();
    assert_eq!(
        store
            .state_at(
                ws,
                StateMode::Recall,
                "sA",
                &["c_child".into()],
                long.session_ttl_s,
                now + 21
            )
            .unwrap(),
        StateOutcome::Claims(vec![contextloom::StateEntry {
            id: "c_child".into(),
            state: ClaimState::Stale,
            changed: vec![s1],
        }])
    );
}

#[test]
fn test_phase1_case11_missing_source_state_never_fresh() {
    let mut store = Store::open_in_memory().unwrap();
    let limits = LimitsConfig::default();
    let ws = "shop";
    let now = 10_000;
    let (s1, m1) = s_node("missing_src");

    store
        .open_session_at(ws, "sA", "claude", "/repo", limits.session_ttl_s, now)
        .unwrap();
    let t1 = store.issue_ticket(ws).unwrap();
    store
        .observe_at(ws, t1, &s1, "fp1", Some("sA"), limits.session_ttl_s, Some(&m1), now)
        .unwrap();
    store
        .claim_at(ws, "c1", "sA", "valid", "a1", "claude", std::slice::from_ref(&s1), &[], &limits, now)
        .unwrap();

    store.delete_node_now_for_test(ws, &s1).unwrap();

    assert_eq!(
        store
            .state_at(
                ws,
                StateMode::Recall,
                "sA",
                &["c1".into()],
                limits.session_ttl_s,
                now + 1
            )
            .unwrap(),
        StateOutcome::Claims(vec![contextloom::StateEntry {
            id: "c1".into(),
            state: ClaimState::Stale,
            changed: vec![s1.clone()],
        }])
    );
    assert_eq!(
        store
            .state_at(ws, StateMode::Gate, "sA", &[], limits.session_ttl_s, now + 1)
            .unwrap(),
        StateOutcome::Claims(vec![contextloom::StateEntry {
            id: "c1".into(),
            state: ClaimState::Stale,
            changed: vec![s1],
        }])
    );
}

#[test]
fn test_phase1_case12_workspace_isolation() {
    let mut store = Store::open_in_memory().unwrap();
    let limits = LimitsConfig::default();
    let now = 10_000;
    let (s1, m1) = s_node("shared_name");

    store
        .open_session_at("alpha", "s1", "claude", "/alpha", limits.session_ttl_s, now)
        .unwrap();
    let t1 = store.issue_ticket("alpha").unwrap();
    store
        .observe_at("alpha", t1, &s1, "fp_a", Some("s1"), limits.session_ttl_s, Some(&m1), now)
        .unwrap();
    assert!(
        store
            .claim_at("alpha", "c1", "s1", "alpha claim", "a", "claude", std::slice::from_ref(&s1), &[], &limits, now)
            .unwrap()
            .is_ok()
    );

    // beta cannot see alpha's session, node, or claim
    assert_eq!(
        store
            .state_at("beta", StateMode::Recall, "s1", &["c1".into()], limits.session_ttl_s, now)
            .unwrap(),
        StateOutcome::NoSession
    );
    store
        .open_session_at("beta", "s1", "claude", "/beta", limits.session_ttl_s, now)
        .unwrap();
    assert_eq!(
        store
            .claim_at("beta", "c_beta", "s1", "steal", "b", "claude", &[s1], &[], &limits, now)
            .unwrap(),
        ClaimResult::Error {
            reason: format!("not_read:{}", make_source_meta("shared_name", r#"{"kind":"file","path":"shared_name"}"#).node_id)
        }
    );
    assert_eq!(store.count_active_claims("beta", now).unwrap(), 0);
    assert_eq!(store.count_active_claims("alpha", now).unwrap(), 1);
    assert!(!store.retract_at("beta", "c1", None, "cross-ws", limits.session_ttl_s, now).unwrap());
}

#[test]
fn test_reread_block_clearing_and_session_ttl_and_replaces() {
    let mut store = Store::open_in_memory().unwrap();
    let mut limits = LimitsConfig::default();
    limits.session_ttl_s = 100;
    let ws = "shop";
    let now = 10_000;
    let (s1, m1) = s_node("orders.sql");

    store
        .open_session_at(ws, "sA", "claude", "/repo", limits.session_ttl_s, now)
        .unwrap();
    let t1 = store.issue_ticket(ws).unwrap();
    store
        .observe_at(ws, t1, &s1, "fp1", Some("sA"), limits.session_ttl_s, Some(&m1), now)
        .unwrap();
    store
        .claim_at(ws, "c1", "sA", "old conclusion", "a1", "claude", std::slice::from_ref(&s1), &[], &limits, now)
        .unwrap();

    store
        .open_session_at(ws, "sB", "omp", "/repo", limits.session_ttl_s, now)
        .unwrap();
    store
        .state_at(ws, StateMode::Recall, "sB", &["c1".into()], limits.session_ttl_s, now)
        .unwrap();

    // s1 changes -> sB gate blocks
    let t2 = store.issue_ticket(ws).unwrap();
    store
        .observe_at(ws, t2, &s1, "fp2", None, 0, Some(&m1), now + 10)
        .unwrap();
    let gate_before = store
        .state_at(ws, StateMode::Gate, "sB", &[], limits.session_ttl_s, now + 10)
        .unwrap();
    assert!(matches!(gate_before, StateOutcome::Claims(ref v) if v.len() == 1));

    // sB re-reads s1 -> gate clears, while recall STILL reports c1 as Stale
    let t3 = store.issue_ticket(ws).unwrap();
    store
        .observe_at(ws, t3, &s1, "fp2", Some("sB"), limits.session_ttl_s, Some(&m1), now + 15)
        .unwrap();
    assert_eq!(
        store
            .state_at(ws, StateMode::Gate, "sB", &[], limits.session_ttl_s, now + 15)
            .unwrap(),
        StateOutcome::Claims(vec![])
    );
    assert_eq!(
        store
            .state_at(ws, StateMode::Recall, "sB", &["c1".into()], limits.session_ttl_s, now + 15)
            .unwrap(),
        StateOutcome::Claims(vec![contextloom::StateEntry {
            id: "c1".into(),
            state: ClaimState::Stale,
            changed: vec![s1.clone()],
        }])
    );

    // Replaces retracts c1 atomically
    assert!(
        store
            .claim_at(
                ws,
                "c2",
                "sB",
                "new conclusion",
                "a2",
                "omp",
                std::slice::from_ref(&s1),
                &["c1".into()],
                &limits,
                now + 20,
            )
            .unwrap()
            .is_ok()
    );
    assert_eq!(
        store.node_state(ws, &claim_node_id("c1")).unwrap().unwrap().1,
        "dead"
    );

    // Session TTL refresh kept sB alive across +20s, and expires at +100s after last access
    let exp_at = now + 20 + limits.session_ttl_s;
    assert_eq!(
        store
            .state_at(ws, StateMode::Gate, "sB", &[], limits.session_ttl_s, exp_at)
            .unwrap(),
        StateOutcome::NoSession
    );
    // Re-opening expired session sB must NOT resurrect stale session_reads
    store
        .open_session_at(ws, "sB", "omp", "/repo", limits.session_ttl_s, exp_at + 1)
        .unwrap();
    assert_eq!(
        store
            .claim_at(ws, "c_after", "sB", "should fail", "a2", "omp", &[], &[], &limits, exp_at + 1)
            .unwrap(),
        ClaimResult::Error {
            reason: "no_evidence".into()
        }
    );
}

#[test]
fn test_gate_latency_50x5_and_200x255_under_50ms() {
    let mut store = Store::open_in_memory().unwrap();
    let limits = LimitsConfig::default();
    let ws = "bench";
    let now = 10_000;

    store
        .open_session_at(ws, "s_bench", "claude", "/repo", limits.session_ttl_s, now)
        .unwrap();

    let mut source_ids = Vec::with_capacity(255);
    for i in 0..255 {
        let (sid, meta) = s_node(&format!("src_{i:03}"));
        let t = store.issue_ticket(ws).unwrap();
        store
            .observe_at(
                ws,
                t,
                &sid,
                &format!("fp_{i}"),
                Some("s_bench"),
                limits.session_ttl_s,
                Some(&meta),
                now,
            )
            .unwrap();
        source_ids.push(sid);
    }

    // 50 claims x 5 sources each
    for c in 0..50 {
        let cid = format!("c50_{c:03}");
        let deps = &source_ids[0..5];
        assert!(
            store
                .claim_at(ws, &cid, "s_bench", "c50", "a", "claude", deps, &[], &limits, now)
                .unwrap()
                .is_ok()
        );
    }
    let t_50x5 = Instant::now();
    let out_50x5 = store
        .state_at(ws, StateMode::Gate, "s_bench", &[], limits.session_ttl_s, now + 1)
        .unwrap();
    let elapsed_50x5 = t_50x5.elapsed();
    assert_eq!(out_50x5, StateOutcome::Claims(vec![]));
    assert!(
        elapsed_50x5.as_millis() < 50,
        "50x5 gate took {:?} (>= 50ms)",
        elapsed_50x5
    );

    // Replace with 200 claims x 255 sources each on a fresh session
    let mut store2 = Store::open_in_memory().unwrap();
    store2
        .open_session_at(ws, "s_big", "claude", "/repo", limits.session_ttl_s, now)
        .unwrap();
    for (i, sid) in source_ids.iter().enumerate() {
        let (_, meta) = s_node(&format!("src_{i:03}"));
        let t = store2.issue_ticket(ws).unwrap();
        store2
            .observe_at(
                ws,
                t,
                sid,
                &format!("fp_{i}"),
                Some("s_big"),
                limits.session_ttl_s,
                Some(&meta),
                now,
            )
            .unwrap();
    }
    let setup_start = Instant::now();
    for c in 0..200 {
        let cid = format!("c200_{c:03}");
        assert!(
            store2
                .claim_at(
                    ws,
                    &cid,
                    "s_big",
                    "c200",
                    "a",
                    "claude",
                    &source_ids,
                    &[],
                    &limits,
                    now
                )
                .unwrap()
                .is_ok()
        );
    }
    let setup_elapsed = setup_start.elapsed();
    // Change one source externally so gate actually scans & builds stale output
    let t_chg = store2.issue_ticket(ws).unwrap();
    store2
        .observe_at(ws, t_chg, &source_ids[0], "fp_0_changed", None, 0, None, now + 1)
        .unwrap();

    let t_200x255 = Instant::now();
    let out_200x255 = store2
        .state_at(ws, StateMode::Gate, "s_big", &[], limits.session_ttl_s, now + 2)
        .unwrap();
    let elapsed_200x255 = t_200x255.elapsed();
    match out_200x255 {
        StateOutcome::Claims(entries) => assert_eq!(entries.len(), 200),
        other => panic!("expected 200 stale entries, got {other:?}"),
    }
    eprintln!(
        "gate latency: 50x5={:.2}ms, 200x255={:.2}ms (setup={:.2}ms)",
        elapsed_50x5.as_secs_f64() * 1000.0,
        elapsed_200x255.as_secs_f64() * 1000.0,
        setup_elapsed.as_secs_f64() * 1000.0
    );
    assert!(
        elapsed_200x255.as_millis() < 50,
        "200x255 gate took {:?} (>= 50ms)",
        elapsed_200x255
    );
}

#[test]
fn test_component_map_schema_initialized() {
    let store = Store::open_in_memory().unwrap();
    let conn = store.conn();
    let vec_vals: Vec<duckdb::types::Value> = (0..256)
        .map(|i| duckdb::types::Value::Float(if i == 0 { 1.0 } else { 0.0 }))
        .collect();
    let arr = duckdb::types::Value::Array(vec_vals);
    conn.execute(
        "INSERT INTO components
         (workspace, component_id, file_path, file_sha256, kind, symbol_name, signature,
          imports_json, summary, line_start, line_end, embedding, indexed_at)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        duckdb::params![
            "shop",
            "comp1",
            "src/lib.rs",
            "abc",
            "function",
            "init",
            "pub fn init()",
            "[]",
            "initializes store",
            1i32,
            10i32,
            arr.clone(),
            1000i64
        ],
    )
    .unwrap();
    let sim: f64 = conn
        .query_row(
            "SELECT array_cosine_similarity(embedding, ?::FLOAT[256]) FROM components WHERE component_id = 'comp1'",
            duckdb::params![arr],
            |r| r.get(0),
        )
        .unwrap();
    assert!((sim - 1.0).abs() < 1e-5);
}

// =========================================================================
// 150-seed x 40-random-step differential model test
// =========================================================================

struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0xBF58_476D_1CE4_E5B9)
    }

    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn range(&mut self, upper: usize) -> usize {
        (self.next_u64() % upper as u64) as usize
    }
}

#[derive(Clone)]
struct RefClaim {
    basis: BTreeMap<String, (String, bool)>,
    expires_at: i64,
}

#[derive(Clone)]
struct RefSession {
    expires_at: i64,
    reads: BTreeMap<String, String>,
}

struct RefModel {
    seq: i64,
    nodes_now: BTreeMap<String, (i64, String)>,
    claims: BTreeMap<String, RefClaim>,
    sessions: BTreeMap<String, RefSession>,
}

impl RefModel {
    fn new() -> Self {
        Self {
            seq: 0,
            nodes_now: BTreeMap::new(),
            claims: BTreeMap::new(),
            sessions: BTreeMap::new(),
        }
    }

    fn next_seq(&mut self) -> i64 {
        self.seq += 1;
        self.seq
    }

    fn is_session_active(&mut self, sid: &str, now: i64) -> bool {
        match self.sessions.get(sid) {
            Some(s) if s.expires_at > now => true,
            Some(_) => {
                self.sessions.remove(sid);
                false
            }
            None => false,
        }
    }

    fn open_session(&mut self, sid: &str, ttl: i64, now: i64) {
        if let Some(s) = self.sessions.get(sid)
            && s.expires_at <= now
        {
            self.sessions.remove(sid);
        }
        let exp = now + ttl;
        let entry = self.sessions.entry(sid.to_string()).or_insert(RefSession {
            expires_at: exp,
            reads: BTreeMap::new(),
        });
        entry.expires_at = exp;
    }

    fn observe(
        &mut self,
        ticket: i64,
        node: &str,
        fp: &str,
        sid: Option<&str>,
        ttl: i64,
        now: i64,
    ) -> std::result::Result<ObserveStatus, ()> {
        let mut status = ObserveStatus::Ok;
        let mut write_now = false;
        if let Some((applied, cur_fp)) = self.nodes_now.get(node) {
            if cur_fp != fp {
                if ticket <= *applied {
                    return Ok(ObserveStatus::Retry);
                }
                status = ObserveStatus::Changed;
                write_now = true;
            } else if ticket > *applied {
                write_now = true;
            }
        } else {
            write_now = true;
        }

        let rec_sess = ttl > 0 && sid.is_some();
        if rec_sess && !self.is_session_active(sid.unwrap(), now) {
            return Err(());
        }

        if write_now {
            let seq = self.next_seq();
            self.nodes_now.insert(node.to_string(), (seq, fp.to_string()));
        }
        if status == ObserveStatus::Changed {
            let _ = self.next_seq();
        }
        if rec_sess {
            let sess = self.sessions.get_mut(sid.unwrap()).unwrap();
            sess.reads.insert(node.to_string(), fp.to_string());
            sess.expires_at = now + ttl;
        }
        Ok(status)
    }

    fn claim(
        &mut self,
        cid: &str,
        sid: &str,
        deps: &[String],
        replaces: &[String],
        limits: &LimitsConfig,
        now: i64,
    ) -> ClaimResult {
        if self.claims.contains_key(cid) {
            return ClaimResult::Exists {
                claim_id: cid.to_string(),
            };
        }
        if !self.is_session_active(sid, now) {
            return ClaimResult::Error {
                reason: "no_session".to_string(),
            };
        }
        if self.claims.len() >= limits.max_claims {
            return ClaimResult::Error {
                reason: "workspace_full".to_string(),
            };
        }

        let mut basis: BTreeMap<String, (String, bool)> = BTreeMap::new();
        let sess_reads = self.sessions.get(sid).unwrap().reads.clone();

        if !deps.is_empty() {
            for d in deps {
                let Some(fp) = sess_reads.get(d).cloned() else {
                    return ClaimResult::Error {
                        reason: format!("not_read:{d}"),
                    };
                };
                if let Some(pcid) = d.strip_prefix("c:") {
                    if fp == "dead" {
                        return ClaimResult::Error {
                            reason: format!("retracted:{d}"),
                        };
                    }
                    let Some(parent) = self.claims.get(pcid) else {
                        return ClaimResult::Error {
                            reason: format!("expired:{d}"),
                        };
                    };
                    for (k, (pfp, pdecl)) in &parent.basis {
                        let ok = match basis.get_mut(k) {
                            Some(e) => {
                                if *pdecl {
                                    e.1 = true;
                                }
                                e.0 == *pfp
                            }
                            None => {
                                basis.insert(k.clone(), (pfp.clone(), *pdecl));
                                true
                            }
                        };
                        if !ok {
                            return ClaimResult::Error {
                                reason: format!("evidence_conflict:{k}"),
                            };
                        }
                    }
                }
                let ok = match basis.get_mut(d) {
                    Some(e) => {
                        e.1 = true;
                        e.0 == fp
                    }
                    None => {
                        basis.insert(d.clone(), (fp, true));
                        true
                    }
                };
                if !ok {
                    return ClaimResult::Error {
                        reason: format!("evidence_conflict:{d}"),
                    };
                }
            }
        } else {
            let mut c_reads = Vec::new();
            for (k, fp) in &sess_reads {
                if k.starts_with("c:") {
                    c_reads.push(k.clone());
                } else {
                    basis.insert(k.clone(), (fp.clone(), false));
                }
            }
            for c_node in c_reads {
                let pcid = &c_node[2..];
                let is_live = self
                    .nodes_now
                    .get(&c_node)
                    .is_some_and(|(_, fp)| fp == "live");
                let Some(parent) = self.claims.get(pcid) else {
                    continue;
                };
                if !is_live {
                    continue;
                }
                let mut fits = true;
                for (k, (pfp, _)) in &parent.basis {
                    if let Some((_, lfp)) = self.nodes_now.get(k)
                        && lfp != pfp
                    {
                        fits = false;
                        break;
                    }
                    if let Some((efp, _)) = basis.get(k)
                        && efp != pfp
                    {
                        fits = false;
                        break;
                    }
                }
                if fits {
                    basis.insert(c_node, ("live".to_string(), false));
                    for (k, (pfp, _)) in &parent.basis {
                        basis
                            .entry(k.clone())
                            .or_insert_with(|| (pfp.clone(), false));
                    }
                }
            }
            if basis.is_empty() {
                return ClaimResult::Error {
                    reason: "no_evidence".to_string(),
                };
            }
        }

        if basis.len() > limits.max_basis {
            return ClaimResult::Error {
                reason: "basis_too_large".to_string(),
            };
        }
        let sess_claim_count = sess_reads.keys().filter(|k| k.starts_with("c:")).count();
        if sess_claim_count >= limits.max_session_claims {
            return ClaimResult::Error {
                reason: "session_full".to_string(),
            };
        }

        self.claims.insert(
            cid.to_string(),
            RefClaim {
                basis,
                expires_at: now + limits.claim_ttl_s,
            },
        );
        let c_node = claim_node_id(cid);
        let seq = self.next_seq();
        self.nodes_now.insert(c_node.clone(), (seq, "live".into()));
        let _ = self.next_seq(); // event
        let sess = self.sessions.get_mut(sid).unwrap();
        sess.reads.insert(c_node, "live".into());
        sess.expires_at = now + limits.session_ttl_s;

        for rep in replaces {
            let old = rep.strip_prefix("c:").unwrap_or(rep);
            if old != cid && self.claims.contains_key(old) {
                let onode = claim_node_id(old);
                let rseq = self.next_seq();
                self.nodes_now.insert(onode.clone(), (rseq, "dead".into()));
                let _ = self.next_seq();
                self.sessions
                    .get_mut(sid)
                    .unwrap()
                    .reads
                    .insert(onode, "dead".into());
            }
        }
        ClaimResult::Ok {
            claim_id: cid.to_string(),
        }
    }

    fn state(
        &mut self,
        mode: StateMode,
        sid: &str,
        claim_ids: &[String],
        ttl: i64,
        now: i64,
    ) -> StateOutcome {
        if !self.is_session_active(sid, now) {
            return StateOutcome::NoSession;
        }
        if ttl > 0 {
            self.sessions.get_mut(sid).unwrap().expires_at = now + ttl;
        }
        let reads = self.sessions.get(sid).unwrap().reads.clone();
        match mode {
            StateMode::Sources => {
                let mut set = BTreeSet::new();
                for k in reads.keys() {
                    if let Some(cid) = k.strip_prefix("c:")
                        && let Some(c) = self.claims.get(cid)
                    {
                        for b in c.basis.keys() {
                            if b.starts_with("s:") {
                                set.insert(b.clone());
                            }
                        }
                    }
                }
                StateOutcome::Sources(set.into_iter().collect())
            }
            StateMode::Gate => {
                let mut target_ids: Vec<String> = reads
                    .keys()
                    .filter_map(|k| k.strip_prefix("c:").map(str::to_string))
                    .collect();
                target_ids.sort();
                let mut out = Vec::new();
                for cid in target_ids {
                    let Some(c) = self.claims.get(&cid) else {
                        continue;
                    };
                    let (st, changed, unseen) = self.eval_claim(&cid, c, Some(&reads));
                    if st != ClaimState::Fresh && unseen {
                        out.push(contextloom::StateEntry {
                            id: cid,
                            state: st,
                            changed,
                        });
                    }
                }
                StateOutcome::Claims(out)
            }
            StateMode::Recall => {
                let mut out = Vec::new();
                for raw in claim_ids {
                    let cid = raw.strip_prefix("c:").unwrap_or(raw).to_string();
                    let Some(c) = self.claims.get(&cid) else {
                        continue;
                    };
                    let (st, changed, _) = self.eval_claim(&cid, c, None);
                    let cur_self = self
                        .nodes_now
                        .get(&claim_node_id(&cid))
                        .map(|(_, f)| f.clone())
                        .unwrap_or_else(|| "live".to_string());
                    self.sessions
                        .get_mut(sid)
                        .unwrap()
                        .reads
                        .insert(claim_node_id(&cid), cur_self);
                    out.push(contextloom::StateEntry {
                        id: cid,
                        state: st,
                        changed,
                    });
                }
                StateOutcome::Claims(out)
            }
        }
    }

    fn eval_claim(
        &self,
        cid: &str,
        c: &RefClaim,
        reads: Option<&BTreeMap<String, String>>,
    ) -> (ClaimState, Vec<String>, bool) {
        let mut combined = c.basis.clone();
        combined.insert(claim_node_id(cid), ("live".to_string(), true));
        let mut st = ClaimState::Fresh;
        let mut changed = Vec::new();
        let mut unseen = false;
        for (k, (exp_fp, decl)) in combined {
            let cur = match self.nodes_now.get(&k) {
                Some((_, fp)) => Some(fp.as_str()),
                None if k.starts_with("s:") => Some("?"),
                None => None,
            };
            if let Some(cfp) = cur
                && cfp != exp_fp
            {
                changed.push(k.clone());
                if decl {
                    st = ClaimState::Stale;
                } else if st == ClaimState::Fresh {
                    st = ClaimState::Suspect;
                }
                if let Some(r) = reads
                    && r.get(&k).map(String::as_str) != Some(cfp)
                {
                    unseen = true;
                }
            }
        }
        (st, changed, unseen)
    }

    fn retract(&mut self, cid: &str, sid: Option<&str>, ttl: i64, now: i64) -> bool {
        if !self.claims.contains_key(cid) {
            return false;
        }
        let seq = self.next_seq();
        let cnode = claim_node_id(cid);
        self.nodes_now.insert(cnode.clone(), (seq, "dead".into()));
        let _ = self.next_seq();
        if let Some(s) = sid
            && self.is_session_active(s, now)
        {
            let sess = self.sessions.get_mut(s).unwrap();
            sess.reads.insert(cnode, "dead".into());
            if ttl > 0 {
                sess.expires_at = now + ttl;
            }
        }
        true
    }

    fn prune(&mut self, batch: usize, now: i64) -> usize {
        let mut exp: Vec<(i64, String)> = self
            .claims
            .iter()
            .filter(|(_, c)| c.expires_at <= now)
            .map(|(id, c)| (c.expires_at, id.clone()))
            .collect();
        exp.sort();
        exp.truncate(batch);
        let n = exp.len();
        for (_, cid) in exp {
            self.claims.remove(&cid);
            self.nodes_now.remove(&claim_node_id(&cid));
        }
        self.sessions.retain(|_, s| s.expires_at > now);
        n
    }
}

#[test]
fn test_model_150_seeds_x_40_steps() {
    let sources: Vec<(String, SourceMeta)> = (0..4).map(|i| s_node(&format!("m_{i}"))).collect();
    let fps = ["fp_a", "fp_b", "fp_c"];
    let sids = ["sess-a", "sess-b"];

    let mut limits = LimitsConfig::default();
    limits.session_ttl_s = 30;
    limits.claim_ttl_s = 40;
    limits.max_claims = 12;
    limits.max_session_claims = 8;

    let all_seeds: Vec<u64> = (1u64..=150).collect();
    let chunk_size = all_seeds.len().div_ceil(8);
    std::thread::scope(|scope| {
        for chunk in all_seeds.chunks(chunk_size) {
            let sources = &sources;
            let limits = &limits;
            scope.spawn(move || {
                let mut store = Store::open_in_memory().unwrap();
                for &seed in chunk {
                    let mut rng = Rng::new(seed);
                    let ws = format!("m{seed}");
                    let mut model = RefModel::new();
                    let mut now: i64 = 10_000;
                    let mut created_claims: Vec<String> = Vec::new();
                    let mut pending_ticket: Option<i64> = None;

                    store
                        .open_session_at(&ws, "sess-a", "claude", "/repo", limits.session_ttl_s, now)
                        .unwrap();
                    model.open_session("sess-a", limits.session_ttl_s, now);

                    for step in 0..40 {
                        let op = rng.range(100);
                        let sid = sids[rng.range(sids.len())];
                        let src_idx = rng.range(sources.len());
                        let (ref src_id, ref src_meta) = sources[src_idx];
                        let fp = fps[rng.range(fps.len())];

                        if op < 10 {
                            store
                                .open_session_at(&ws, sid, "claude", "/repo", limits.session_ttl_s, now)
                                .unwrap();
                            model.open_session(sid, limits.session_ttl_s, now);
                        } else if op < 18 {
                            // Advance time (sometimes past TTL)
                            let dt = [1, 5, 15, 35][rng.range(4)];
                            now += dt;
                        } else if op < 38 {
                            // Observe (either fresh ticket or stale pending ticket to test retry)
                            let (ticket, use_sess) = if pending_ticket.is_some() && rng.range(2) == 0 {
                                (pending_ticket.take().unwrap(), Some(sid))
                            } else {
                                let t_s = store.issue_ticket(&ws).unwrap();
                                let t_m = model.next_seq();
                                assert_eq!(t_s, t_m, "seed={seed} step={step} ticket mismatch");
                                if rng.range(4) == 0 {
                                    pending_ticket = Some(t_s);
                                    let t_s2 = store.issue_ticket(&ws).unwrap();
                                    let t_m2 = model.next_seq();
                                    assert_eq!(t_s2, t_m2);
                                    (t_s2, if rng.range(2) == 0 { Some(sid) } else { None })
                                } else {
                                    (t_s, if rng.range(3) == 0 { None } else { Some(sid) })
                                }
                            };
                            let s_res = store.observe_at(
                                &ws,
                                ticket,
                                src_id,
                                fp,
                                use_sess,
                                limits.session_ttl_s,
                                Some(src_meta),
                                now,
                            );
                            let m_res = model.observe(ticket, src_id, fp, use_sess, limits.session_ttl_s, now);
                            match (s_res, m_res) {
                                (Ok(sv), Ok(mv)) => assert_eq!(sv, mv, "seed={seed} step={step} observe"),
                                (Err(ContextLoomError::NoSession), Err(())) => {}
                                other => panic!("seed={seed} step={step} observe mismatch: {other:?}"),
                            }
                        } else if op < 60 {
                            // Claim (declared or inferred, sometimes replacing an older claim)
                            let cid = if !created_claims.is_empty() && rng.range(10) == 0 {
                                created_claims[rng.range(created_claims.len())].clone()
                            } else {
                                format!("c_{seed}_{step}")
                            };
                            let mut deps = Vec::new();
                            if rng.range(2) == 0 {
                                let n_deps = 1 + rng.range(3);
                                for _ in 0..n_deps {
                                    if !created_claims.is_empty() && rng.range(3) == 0 {
                                        let c = &created_claims[rng.range(created_claims.len())];
                                        deps.push(claim_node_id(c));
                                    } else {
                                        let s = &sources[rng.range(sources.len())].0;
                                        deps.push(s.clone());
                                    }
                                }
                            }
                            let mut replaces = Vec::new();
                            if !created_claims.is_empty() && rng.range(5) == 0 {
                                replaces.push(created_claims[rng.range(created_claims.len())].clone());
                            }
                            let s_res = store
                                .claim_at(&ws, &cid, sid, "claim", "a", "claude", &deps, &replaces, limits, now)
                                .unwrap();
                            let m_res = model.claim(&cid, sid, &deps, &replaces, limits, now);
                            assert_eq!(s_res, m_res, "seed={seed} step={step} claim");
                            if s_res.is_ok() {
                                created_claims.push(cid);
                            }
                        } else if op < 75 {
                            // Recall
                            let mut ids = Vec::new();
                            if !created_claims.is_empty() {
                                let k = 1 + rng.range(3);
                                for _ in 0..k {
                                    ids.push(created_claims[rng.range(created_claims.len())].clone());
                                }
                            }
                            let s_out = store
                                .state_at(&ws, StateMode::Recall, sid, &ids, limits.session_ttl_s, now)
                                .unwrap();
                            let m_out = model.state(StateMode::Recall, sid, &ids, limits.session_ttl_s, now);
                            assert_eq!(s_out, m_out, "seed={seed} step={step} recall");
                        } else if op < 85 {
                            // Retract
                            if !created_claims.is_empty() {
                                let cid = &created_claims[rng.range(created_claims.len())];
                                let use_sid = if rng.range(2) == 0 { Some(sid) } else { None };
                                let s_r = store
                                    .retract_at(&ws, cid, use_sid, "model", limits.session_ttl_s, now)
                                    .unwrap();
                                let m_r = model.retract(cid, use_sid, limits.session_ttl_s, now);
                                assert_eq!(s_r, m_r, "seed={seed} step={step} retract");
                            }
                        } else if op < 92 {
                            // Prune
                            let s_p = store.prune_at(&ws, 5, now).unwrap();
                            let m_p = model.prune(5, now);
                            assert_eq!(s_p, m_p, "seed={seed} step={step} prune");
                        } else {
                            // Sources mode check
                            let s_src = store
                                .state_at(&ws, StateMode::Sources, sid, &[], limits.session_ttl_s, now)
                                .unwrap();
                            let m_src = model.state(StateMode::Sources, sid, &[], limits.session_ttl_s, now);
                            assert_eq!(s_src, m_src, "seed={seed} step={step} sources");
                        }

                        // Verify gate parity for both sessions after every step
                        for check_sid in sids {
                            let sg = store
                                .state_at(&ws, StateMode::Gate, check_sid, &[], limits.session_ttl_s, now)
                                .unwrap();
                            let mg = model.state(StateMode::Gate, check_sid, &[], limits.session_ttl_s, now);
                            assert_eq!(sg, mg, "seed={seed} step={step} gate({check_sid})");
                        }
                    }
                }
            });
        }
    });
}
