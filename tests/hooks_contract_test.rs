use contextloom::broker::{BrokerExtension, BrokerServer};
use contextloom::hooks::{
    HookClient, OmpCliArgs, is_contextloom_own_tool, normalize_agy_tool_name,
    process_hook_payload, process_hook_payload_with_binary, resolve_omp_read_path,
};
use contextloom::types::is_safe_hook_path;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tempfile::TempDir;

const BIN_PATH: &str = env!("CARGO_BIN_EXE_contextloom");

fn fixtures_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fixtures")
        .join("hooks")
}

fn load_fixture_dir(subdir: &str) -> Vec<(String, String)> {
    let dir = fixtures_root().join(subdir);
    let mut entries: Vec<(String, String)> = fs::read_dir(&dir)
        .unwrap_or_else(|e| panic!("failed to read {}: {e}", dir.display()))
        .map(|res| {
            let entry = res.unwrap();
            let name = entry.file_name().to_string_lossy().to_string();
            let body = fs::read_to_string(entry.path()).unwrap();
            (name, body)
        })
        .collect();
    entries.sort_by(|a, b| a.0.cmp(&b.0));
    entries
}

fn rewrite_fixture_cwd(raw: &str, cwd: &Path) -> String {
    let mut v: Value = serde_json::from_str(raw).unwrap();
    let cwd_str = cwd.to_string_lossy().to_string();
    if let Some(obj) = v.as_object_mut() {
        if obj.contains_key("cwd") {
            obj.insert("cwd".to_string(), Value::String(cwd_str.clone()));
        }
        if let Some(ws) = obj.get_mut("workspacePaths").and_then(Value::as_array_mut) {
            *ws = vec![Value::String(cwd_str.clone())];
        }
        if let Some(ti) = obj.get_mut("tool_input").and_then(Value::as_object_mut)
            && let Some(fp) = ti.get("file_path").and_then(Value::as_str)
            && let Some(rest) = fp.strip_prefix("/workspace/project/")
        {
            ti.insert(
                "file_path".to_string(),
                Value::String(cwd.join(rest).to_string_lossy().to_string()),
            );
        }
        if let Some(args) = obj
            .get_mut("toolCall")
            .and_then(|tc| tc.get_mut("args"))
            .and_then(Value::as_object_mut)
            && let Some(p) = args.get("Path").and_then(Value::as_str)
            && let Some(rest) = p.strip_prefix("/workspace/project/")
        {
            args.insert(
                "Path".to_string(),
                Value::String(cwd.join(rest).to_string_lossy().to_string()),
            );
        }
        if let Some(details) = obj
            .get_mut("event")
            .and_then(|ev| ev.get_mut("details"))
            .and_then(Value::as_object_mut)
        {
            if let Some(src_val) = details
                .get_mut("meta")
                .and_then(|m| m.get_mut("source"))
                .and_then(Value::as_object_mut)
                && let Some(p) = src_val.get("value").and_then(Value::as_str)
                && let Some(rest) = p.strip_prefix("/workspace/project/")
            {
                src_val.insert(
                    "value".to_string(),
                    Value::String(cwd.join(rest).to_string_lossy().to_string()),
                );
            }
            if let Some(p) = details.get("resolvedPath").and_then(Value::as_str)
                && let Some(rest) = p.strip_prefix("/workspace/project/")
            {
                details.insert(
                    "resolvedPath".to_string(),
                    Value::String(cwd.join(rest).to_string_lossy().to_string()),
                );
            }
            if let Some(p) = details.get("path").and_then(Value::as_str)
                && let Some(rest) = p.strip_prefix("/workspace/project/")
            {
                details.insert(
                    "path".to_string(),
                    Value::String(cwd.join(rest).to_string_lossy().to_string()),
                );
            }
            if let Some(arr) = details.get_mut("perFileResults").and_then(Value::as_array_mut) {
                for item in arr {
                    let rewritten = item
                        .get("path")
                        .and_then(Value::as_str)
                        .and_then(|p| p.strip_prefix("/workspace/project/"))
                        .map(|rest| cwd.join(rest).to_string_lossy().to_string());
                    if let Some(new_path) = rewritten {
                        item.as_object_mut()
                            .unwrap()
                            .insert("path".to_string(), Value::String(new_path));
                    }
                }
            }
        }
    }
    serde_json::to_string(&v).unwrap()
}

#[derive(Default)]
struct MockGateState {
    observed_paths: Vec<String>,
    indexed_paths: Vec<String>,
    gate_response: Value,
}

fn spawn_mock_broker(root: &Path, state: Arc<Mutex<MockGateState>>) -> std::thread::JoinHandle<()> {
    let ext_state = Arc::clone(&state);
    let ext: BrokerExtension = Arc::new(move |_ctx, _ws, op, params| match op {
        "observe_file" => {
            let path = params
                .get("path")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            ext_state.lock().unwrap().observed_paths.push(path.clone());
            Some(Ok(json!({
                "skipped": false,
                "evidence_id": "s:00000000000000000000000000000001",
                "node_id": "s:00000000000000000000000000000001",
                "fingerprint": "fp-mock",
                "status": "ok",
                "safe_path": if is_safe_hook_path(&path) { path } else { "s:00000000000000000000000000000001".to_string() },
            })))
        }
        "index_file" => {
            let path = params
                .get("path")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            ext_state.lock().unwrap().indexed_paths.push(path);
            Some(Ok(json!({ "indexed": true })))
        }
        "gate_eval" => {
            let resp = ext_state.lock().unwrap().gate_response.clone();
            Some(Ok(resp))
        }
        _ => None,
    });

    let server = BrokerServer::new(root, Duration::from_secs(30))
        .unwrap()
        .with_extension(ext);
    let sock_path = server.paths().sock_path.clone();
    let pid_path = server.paths().pid_path.clone();
    let handle = std::thread::spawn(move || {
        let _ = server.serve();
    });

    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    while std::time::Instant::now() < deadline {
        if pid_path.exists() && sock_path.exists() {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(sock_path.exists(), "mock broker socket failed to appear");
    handle
}

#[test]
fn test_all_37_fixtures_missing_config_fast_path_never_touches_broker() {
    let claude = load_fixture_dir("claude");
    let agy = load_fixture_dir("agy");
    let omp = load_fixture_dir("omp");
    assert_eq!(claude.len(), 11, "expected 11 claude fixtures");
    assert_eq!(agy.len(), 12, "expected 12 agy fixtures");
    assert_eq!(omp.len(), 14, "expected 14 omp fixtures");
    assert_eq!(claude.len() + agy.len() + omp.len(), 37);

    let dir = TempDir::new().unwrap();
    // No contextloom.toml present in dir
    for (client, fixtures) in [
        (HookClient::Claude, claude),
        (HookClient::Agy, agy),
        (HookClient::Omp, omp),
    ] {
        for (name, raw) in fixtures {
            let rewritten = rewrite_fixture_cwd(&raw, dir.path());
            let reply = process_hook_payload_with_binary(
                client,
                &rewritten,
                &OmpCliArgs::default(),
                Some(Path::new("/nonexistent/contextloom")),
            );
            assert_eq!(
                reply,
                json!({}),
                "{} fixture {name} must fast-path to {{}} without config",
                client.as_str()
            );
        }
    }
    assert!(
        !dir.path().join(".contextloom").exists(),
        "fast-path must not create .contextloom directory"
    );
}

#[test]
fn test_all_37_fixtures_contract_with_guarded_config_and_broker() {
    let dir = TempDir::new().unwrap();
    fs::write(
        dir.path().join("contextloom.toml"),
        r#"
workspace = "contract"

[gate]
on_unknown = "ask"

[gate.guard]
claude = ["mcp__plugin_contextloom_payments__.*", "mcp__payments__.*"]
agy = ["mcp_payments_.*"]
omp = ["mcp__payments_.*"]

[gate.guard_command]
any = ["^git push\\b"]
"#,
    )
    .unwrap();

    let state = Arc::new(Mutex::new(MockGateState {
        observed_paths: Vec::new(),
        indexed_paths: Vec::new(),
        gate_response: json!({
            "decision": "allow",
            "state": "fresh",
            "reason": "all evidence fresh",
            "blocking_claims": [],
            "suspect_claims": [],
            "unknown_sources": []
        }),
    }));
    let handle = spawn_mock_broker(dir.path(), Arc::clone(&state));

    // 1. Run all 11 Claude fixtures
    let mut claude_replies: BTreeMap<String, Value> = BTreeMap::new();
    for (name, raw) in load_fixture_dir("claude") {
        let rewritten = rewrite_fixture_cwd(&raw, dir.path());
        let reply = process_hook_payload_with_binary(
            HookClient::Claude,
            &rewritten,
            &OmpCliArgs::default(),
            Some(Path::new(BIN_PATH)),
        );
        claude_replies.insert(name, reply);
    }

    let ss_ctx = claude_replies["session_start.json"]["hookSpecificOutput"]["additionalContext"]
        .as_str()
        .unwrap();
    assert!(ss_ctx.contains("00000000-0000-4000-8000-000000000001"));
    assert!(ss_ctx.contains("0 active claims"));
    assert_eq!(claude_replies["pre_tool_use_read.json"], json!({}));
    assert_eq!(claude_replies["pre_tool_use_write.json"], json!({}));
    assert_eq!(claude_replies["pre_tool_use_edit.json"], json!({}));
    assert_eq!(claude_replies["pre_tool_use_bash.json"], json!({}));
    // Fresh PreToolUse must return {} — NEVER permissionDecision: "allow"
    assert_eq!(claude_replies["pre_tool_use_mcp.json"], json!({}));
    assert_eq!(claude_replies["post_tool_use_read.json"], json!({}));
    assert_eq!(claude_replies["post_tool_use_write.json"], json!({}));
    assert_eq!(claude_replies["post_tool_use_edit.json"], json!({}));
    assert_eq!(claude_replies["post_tool_use_bash.json"], json!({}));
    assert_eq!(claude_replies["post_tool_use_mcp.json"], json!({}));

    {
        let mut guard = state.lock().unwrap();
        assert_eq!(
            guard.observed_paths,
            vec![
                dir.path().join("sample.txt").to_string_lossy().to_string(),
                dir.path().join("sample.txt").to_string_lossy().to_string(),
                dir.path().join("created.txt").to_string_lossy().to_string(),
            ]
        );
        assert_eq!(
            guard.indexed_paths,
            vec![
                dir.path().join("sample.txt").to_string_lossy().to_string(),
                dir.path().join("created.txt").to_string_lossy().to_string(),
            ]
        );
        guard.observed_paths.clear();
        guard.indexed_paths.clear();
    }

    // 2. Run all 12 Agy fixtures
    let mut agy_replies: BTreeMap<String, Value> = BTreeMap::new();
    for (name, raw) in load_fixture_dir("agy") {
        let rewritten = rewrite_fixture_cwd(&raw, dir.path());
        let reply = process_hook_payload_with_binary(
            HookClient::Agy,
            &rewritten,
            &OmpCliArgs::default(),
            Some(Path::new(BIN_PATH)),
        );
        agy_replies.insert(name, reply);
    }

    let agy_ss = agy_replies["session_start.json"]["injectSteps"][0]["systemMessage"]
        ["systemMessage"]
        .as_str()
        .unwrap();
    assert!(agy_ss.contains("00000000-0000-4000-8000-000000000020"));
    assert_eq!(agy_replies["pre_tool_use_read.json"], json!({}));
    assert_eq!(agy_replies["pre_tool_use_write.json"], json!({}));
    assert_eq!(agy_replies["pre_tool_use_edit.json"], json!({}));
    assert_eq!(agy_replies["pre_tool_use_run_command.json"], json!({}));
    assert_eq!(agy_replies["pre_tool_use_mcp.json"], json!({}));
    assert_eq!(agy_replies["post_tool_use_read_error.json"], json!({}));
    assert_eq!(agy_replies["post_tool_use_read.json"], json!({}));
    assert_eq!(agy_replies["post_tool_use_write.json"], json!({}));
    assert_eq!(agy_replies["post_tool_use_edit.json"], json!({}));
    assert_eq!(agy_replies["post_tool_use_run_command.json"], json!({}));
    assert_eq!(agy_replies["post_tool_use_mcp.json"], json!({}));

    {
        let mut guard = state.lock().unwrap();
        // Note: post_tool_use_read_error.json has error != "" so missing.txt MUST NOT be observed!
        assert_eq!(
            guard.observed_paths,
            vec![
                dir.path().join("sample.txt").to_string_lossy().to_string(),
                dir.path().join("sample.txt").to_string_lossy().to_string(),
                dir.path().join("created.txt").to_string_lossy().to_string(),
            ]
        );
        assert_eq!(
            guard.indexed_paths,
            vec![
                dir.path().join("sample.txt").to_string_lossy().to_string(),
                dir.path().join("created.txt").to_string_lossy().to_string(),
            ]
        );
        guard.observed_paths.clear();
        guard.indexed_paths.clear();
    }

    // 3. Run all 14 Omp fixtures
    let mut omp_replies: BTreeMap<String, Value> = BTreeMap::new();
    for (name, raw) in load_fixture_dir("omp") {
        let rewritten = rewrite_fixture_cwd(&raw, dir.path());
        let reply = process_hook_payload_with_binary(
            HookClient::Omp,
            &rewritten,
            &OmpCliArgs::default(),
            Some(Path::new(BIN_PATH)),
        );
        omp_replies.insert(name, reply);
    }

    let omp_ss = omp_replies["before_agent_start.json"]["notice"]
        .as_str()
        .unwrap();
    assert!(omp_ss.contains("00000000-0000-4000-8000-000000000010"));
    assert_eq!(omp_replies["tool_call_read.json"], json!({}));
    assert_eq!(omp_replies["tool_call_write.json"], json!({}));
    assert_eq!(omp_replies["tool_call_edit.json"], json!({}));
    assert_eq!(omp_replies["tool_call_bash.json"], json!({}));
    assert_eq!(omp_replies["tool_call_bash_mcp.json"], json!({}));
    assert_eq!(omp_replies["tool_call_mcp.json"], json!({}));
    assert_eq!(omp_replies["tool_result_read.json"], json!({}));
    assert_eq!(omp_replies["tool_result_write.json"], json!({}));
    assert_eq!(omp_replies["tool_result_edit.json"], json!({}));
    assert_eq!(omp_replies["tool_result_edit_multi.json"], json!({}));
    assert_eq!(omp_replies["tool_result_bash.json"], json!({}));
    assert_eq!(omp_replies["tool_result_bash_mcp.json"], json!({}));
    assert_eq!(omp_replies["tool_result_mcp.json"], json!({}));

    {
        let mut guard = state.lock().unwrap();
        // Order of omp fixtures (lexicographic):
        // tool_result_bash.json, tool_result_bash_mcp.json (skipped),
        // tool_result_edit.json -> sample.txt,
        // tool_result_edit_multi.json -> a.txt, b.txt,
        // tool_result_mcp.json (skipped),
        // tool_result_read.json -> sample.txt,
        // tool_result_write.json -> created.txt
        assert_eq!(
            guard.observed_paths,
            vec![
                dir.path().join("sample.txt").to_string_lossy().to_string(),
                dir.path().join("a.txt").to_string_lossy().to_string(),
                dir.path().join("b.txt").to_string_lossy().to_string(),
                dir.path().join("sample.txt").to_string_lossy().to_string(),
                dir.path().join("created.txt").to_string_lossy().to_string(),
            ]
        );
        assert_eq!(
            guard.indexed_paths,
            vec![
                dir.path().join("sample.txt").to_string_lossy().to_string(),
                dir.path().join("a.txt").to_string_lossy().to_string(),
                dir.path().join("b.txt").to_string_lossy().to_string(),
                dir.path().join("created.txt").to_string_lossy().to_string(),
            ]
        );
        guard.observed_paths.clear();
        guard.indexed_paths.clear();
    }

    // 4. Verify Stale, Suspect, and Unknown responses across all 3 tools!
    state.lock().unwrap().gate_response = json!({
        "decision": "deny",
        "state": "stale",
        "reason": "stale claim",
        "blocking_claims": [{
            "claim_id": "c-stale-1",
            "node_id": "c:c-stale-1",
            "author": "planner",
            "state": "stale",
            "changed_sources": [{
                "node_id": "s:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "display_name": "order",
                "kind": "postgres"
            }]
        }],
        "suspect_claims": [],
        "unknown_sources": []
    });

    let claude_mcp = rewrite_fixture_cwd(
        &fs::read_to_string(fixtures_root().join("claude/pre_tool_use_mcp.json")).unwrap(),
        dir.path(),
    );
    let claude_block = process_hook_payload(HookClient::Claude, &claude_mcp, &OmpCliArgs::default());
    assert_eq!(
        claude_block["hookSpecificOutput"]["permissionDecision"],
        json!("deny")
    );
    let c_reason = claude_block["hookSpecificOutput"]["permissionDecisionReason"]
        .as_str()
        .unwrap();
    assert!(c_reason.contains("c-stale-1"));
    assert!(c_reason.contains("order"));

    let agy_mcp = rewrite_fixture_cwd(
        &fs::read_to_string(fixtures_root().join("agy/pre_tool_use_mcp.json")).unwrap(),
        dir.path(),
    );
    let agy_block = process_hook_payload(HookClient::Agy, &agy_mcp, &OmpCliArgs::default());
    assert_eq!(agy_block["decision"], json!("deny"));
    assert!(agy_block["reason"].as_str().unwrap().contains("c-stale-1"));

    let omp_bash_mcp = rewrite_fixture_cwd(
        &fs::read_to_string(fixtures_root().join("omp/tool_call_bash_mcp.json")).unwrap(),
        dir.path(),
    );
    let omp_block_bash =
        process_hook_payload(HookClient::Omp, &omp_bash_mcp, &OmpCliArgs::default());
    assert_eq!(omp_block_bash["decision"], json!("deny"));
    assert!(
        omp_block_bash["reason"]
            .as_str()
            .unwrap()
            .contains("c-stale-1")
    );

    let omp_mcp = rewrite_fixture_cwd(
        &fs::read_to_string(fixtures_root().join("omp/tool_call_mcp.json")).unwrap(),
        dir.path(),
    );
    let omp_block = process_hook_payload(HookClient::Omp, &omp_mcp, &OmpCliArgs::default());
    assert_eq!(omp_block["decision"], json!("deny"));

    // Suspect response: Claude -> additionalContext (no permissionDecision), Agy -> {}, Omp -> notice
    state.lock().unwrap().gate_response = json!({
        "decision": "allow",
        "state": "suspect",
        "reason": "suspect",
        "blocking_claims": [],
        "suspect_claims": [{
            "claim_id": "c-susp-1",
            "node_id": "c:c-susp-1",
            "author": "planner",
            "state": "suspect",
            "changed_sources": [{
                "node_id": "s:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                "display_name": "src/lib.rs",
                "kind": "file"
            }]
        }],
        "unknown_sources": []
    });

    let claude_susp = process_hook_payload(HookClient::Claude, &claude_mcp, &OmpCliArgs::default());
    assert!(claude_susp["hookSpecificOutput"].get("permissionDecision").is_none());
    assert!(
        claude_susp["hookSpecificOutput"]["additionalContext"]
            .as_str()
            .unwrap()
            .contains("c-susp-1")
    );

    let agy_susp = process_hook_payload(HookClient::Agy, &agy_mcp, &OmpCliArgs::default());
    assert_eq!(agy_susp, json!({}));

    let omp_susp = process_hook_payload(HookClient::Omp, &omp_mcp, &OmpCliArgs::default());
    assert!(omp_susp["notice"].as_str().unwrap().contains("c-susp-1"));

    // Unknown (ask): Claude -> ask, Agy -> ask, Omp -> deny!
    state.lock().unwrap().gate_response = json!({
        "decision": "ask",
        "state": "unknown",
        "reason": "no_session",
        "blocking_claims": [],
        "suspect_claims": [],
        "unknown_sources": [{
            "node_id": "s:cccccccccccccccccccccccccccccccc",
            "display_name": "order",
            "kind": "postgres",
            "reason": "timeout",
            "claim_ids": ["c-1"]
        }]
    });
    assert_eq!(
        process_hook_payload(HookClient::Claude, &claude_mcp, &OmpCliArgs::default())["hookSpecificOutput"]
            ["permissionDecision"],
        json!("ask")
    );
    assert_eq!(
        process_hook_payload(HookClient::Agy, &agy_mcp, &OmpCliArgs::default())["decision"],
        json!("ask")
    );
    assert_eq!(
        process_hook_payload(HookClient::Omp, &omp_mcp, &OmpCliArgs::default())["decision"],
        json!("deny")
    );

    // Omp before_agent_start with reason == "revive" skips open_session and returns {}
    let revive_payload = json!({
        "event": { "type": "before_agent_start", "reason": "revive", "prompt": "hi" },
        "sessionId": "revive-sess",
        "cwd": dir.path().to_string_lossy()
    })
    .to_string();
    assert_eq!(
        process_hook_payload(HookClient::Omp, &revive_payload, &OmpCliArgs::default()),
        json!({})
    );

    // Shutdown mock broker cleanly
    let mut client = contextloom::broker::BrokerClient::new(dir.path(), "contract");
    client.shutdown().unwrap();
    let _ = handle.join();
}

#[test]
fn test_fast_path_unguarded_and_own_tools_and_malformed_json_never_spawn_broker() {
    let dir = TempDir::new().unwrap();
    fs::write(
        dir.path().join("contextloom.toml"),
        r#"
workspace = "fastpath"

[gate]
on_unknown = "deny"

[gate.guard]
any = [".*"]

[gate.guard_command]
any = ["^git push\\b"]
"#,
    )
    .unwrap();

    // Even with guard any = [".*"], ContextLoom's own MCP tools are ALWAYS exempted!
    for own_tool in [
        "mcp__cl__claim",
        "mcp__plugin_contextloom_cl__recall",
        "mcp_cl_check",
        "mcp_contextloom_cl_why",
        "mcp__contextloom_cl__retract",
        "mcp__contextloom__claim",
        "mcp__plugin_contextloom_contextloom__recall",
        "mcp_contextloom_contextloom_check",
        "mcp_plugin_contextloom_contextloom_why",
    ] {
        assert!(is_contextloom_own_tool(own_tool));
    }

    let claude_own = json!({
        "session_id": "s1",
        "cwd": dir.path().to_string_lossy(),
        "hook_event_name": "PreToolUse",
        "tool_name": "mcp__plugin_contextloom_cl__claim",
        "tool_input": {}
    })
    .to_string();
    assert_eq!(
        process_hook_payload_with_binary(
            HookClient::Claude,
            &claude_own,
            &OmpCliArgs::default(),
            Some(Path::new("/nonexistent/contextloom"))
        ),
        json!({})
    );

    let agy_own = json!({
        "conversationId": "c1",
        "cwd": dir.path().to_string_lossy(),
        "hookEventName": "PreToolUse",
        "toolCall": {
            "name": "call_mcp_tool",
            "args": { "ServerName": "contextloom_cl", "ToolName": "claim", "Arguments": {} }
        }
    })
    .to_string();
    assert_eq!(
        normalize_agy_tool_name(
            "call_mcp_tool",
            Some(&json!({"ServerName": "contextloom_cl", "ToolName": "claim"}))
        ),
        "mcp_contextloom_cl_claim"
    );
    assert_eq!(
        process_hook_payload_with_binary(
            HookClient::Agy,
            &agy_own,
            &OmpCliArgs::default(),
            Some(Path::new("/nonexistent/contextloom"))
        ),
        json!({})
    );

    let omp_own = json!({
        "event": { "type": "tool_call", "toolName": "mcp__cl__recall", "input": {} },
        "sessionId": "o1",
        "cwd": dir.path().to_string_lossy()
    })
    .to_string();
    assert_eq!(
        process_hook_payload_with_binary(
            HookClient::Omp,
            &omp_own,
            &OmpCliArgs::default(),
            Some(Path::new("/nonexistent/contextloom"))
        ),
        json!({})
    );

    // Malformed JSON and empty stdin never crash and return {}
    for client in [HookClient::Claude, HookClient::Agy, HookClient::Omp] {
        assert_eq!(
            process_hook_payload(client, "{not valid json", &OmpCliArgs::default()),
            json!({})
        );
        assert_eq!(
            process_hook_payload(client, "", &OmpCliArgs::default()),
            json!({})
        );
    }

    // Also test non-file PostToolUse / error tool_result never touches .contextloom
    let omp_err = json!({
        "event": {
            "type": "tool_result",
            "toolName": "read",
            "input": { "path": "missing.txt" },
            "isError": true
        },
        "sessionId": "o1",
        "cwd": dir.path().to_string_lossy()
    })
    .to_string();
    assert_eq!(
        process_hook_payload_with_binary(
            HookClient::Omp,
            &omp_err,
            &OmpCliArgs::default(),
            Some(Path::new("/nonexistent/contextloom"))
        ),
        json!({})
    );
    assert!(
        !dir.path().join(".contextloom").exists(),
        "exempted/error/malformed hooks must never touch .contextloom"
    );
}

#[test]
fn test_broker_failure_and_unknown_session_follow_on_unknown() {
    let dir = TempDir::new().unwrap();
    fs::write(
        dir.path().join("contextloom.toml"),
        r#"
workspace = "failmode"

[gate]
on_unknown = "deny"

[gate.guard]
claude = ["mcp__payments__.*"]
"#,
    )
    .unwrap();

    let guarded_claude = json!({
        "session_id": "",
        "cwd": dir.path().to_string_lossy(),
        "hook_event_name": "PreToolUse",
        "tool_name": "mcp__payments__refund",
        "tool_input": {}
    })
    .to_string();
    let reply = process_hook_payload_with_binary(
        HookClient::Claude,
        &guarded_claude,
        &OmpCliArgs::default(),
        Some(Path::new("/nonexistent/contextloom")),
    );
    assert_eq!(
        reply["hookSpecificOutput"]["permissionDecision"],
        json!("deny")
    );
}

#[test]
fn test_omp_read_selector_stripping_and_cli_binary_subcommands() {
    let dir = TempDir::new().unwrap();
    fs::write(dir.path().join("sample.rs"), "fn main() {}\n").unwrap();
    fs::write(dir.path().join("literal.rs:10"), "special file\n").unwrap();

    assert_eq!(
        resolve_omp_read_path("sample.rs:10-20", dir.path()),
        "sample.rs"
    );
    assert_eq!(
        resolve_omp_read_path("sample.rs:raw", dir.path()),
        "sample.rs"
    );
    // Keep suffix if the literal file with :10 exists on disk
    assert_eq!(
        resolve_omp_read_path("literal.rs:10", dir.path()),
        "literal.rs:10"
    );

    // Real CLI binary `--version` and unguarded `hook` calls
    let ver_out = Command::new(BIN_PATH).arg("--version").output().unwrap();
    assert!(ver_out.status.success());
    assert!(
        String::from_utf8_lossy(&ver_out.stdout)
            .trim()
            .starts_with("contextloom ")
    );

    for (client, payload) in [
        ("claude", r#"{"hook_event_name":"PreToolUse","tool_name":"Read"}"#),
        ("agy", r#"{"hookEventName":"PreToolUse","toolCall":{"name":"read_file"}}"#),
        ("omp", r#"{"event":{"type":"tool_call","toolName":"read"}}"#),
    ] {
        let mut child = Command::new(BIN_PATH)
            .args(["hook", client])
            .current_dir(dir.path())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        use std::io::Write;
        child
            .stdin
            .as_mut()
            .unwrap()
            .write_all(payload.as_bytes())
            .unwrap();
        let out = child.wait_with_output().unwrap();
        assert!(out.status.success(), "hook {client} failed");
        let parsed: Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(parsed, json!({}));
    }
    assert!(!dir.path().join(".contextloom").exists());
}
