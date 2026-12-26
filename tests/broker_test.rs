use contextloom::broker::{BrokerClient, BrokerPaths};
use contextloom::store::Store;
use contextloom::types::{LimitsConfig, MAX_UNIX_SOCK_PATH_BYTES, ObserveStatus, SourceKind, SourceMeta, source_node_id};
use std::fs;
use std::path::PathBuf;
use std::process::Command;
use std::time::{Duration, Instant};
use tempfile::TempDir;

const BIN_PATH: &str = env!("CARGO_BIN_EXE_contextloom");

/// Child worker entrypoint spawned 50x concurrently by `test_broker_50_concurrent_processes`.
/// Returns immediately as a no-op during normal `cargo test` execution.
#[test]
fn stress_worker_entry() {
    let Ok(dir) = std::env::var("CONTEXTLOOM_STRESS_DIR") else {
        return;
    };
    let idx: usize = std::env::var("CONTEXTLOOM_STRESS_IDX")
        .expect("missing CONTEXTLOOM_STRESS_IDX")
        .parse()
        .expect("invalid idx");
    let root = PathBuf::from(dir);

    let mut client = BrokerClient::new(&root, "stress")
        .with_binary_path(BIN_PATH)
        .with_idle_timeout_s(30);

    let sid = format!("worker-sess-{idx:02}");
    client
        .open_session(&sid, "claude", root.to_str().unwrap(), Some(3600))
        .expect("open_session failed");

    let locator = format!(r#"{{"kind":"file","path":"file_{idx:02}.rs"}}"#);
    let node_id = source_node_id(&locator);
    let meta = SourceMeta {
        node_id: node_id.clone(),
        kind: SourceKind::File,
        source_name: None,
        locator_json: locator,
        display_name: format!("file_{idx:02}.rs"),
    };
    let ticket = client.issue_ticket().expect("issue_ticket failed");
    let obs = client
        .observe(ticket, &node_id, &format!("fp-{idx:02}"), Some(&sid), 3600, Some(&meta))
        .expect("observe failed");
    assert!(matches!(obs, ObserveStatus::Ok | ObserveStatus::Changed));

    let cid = format!("stress-claim-{idx:02}");
    let res = client
        .claim(
            &cid,
            &sid,
            &format!("claim from child {idx}"),
            "stress-worker",
            "claude",
            &[node_id],
            &[],
            None,
        )
        .expect("claim failed");
    assert!(res.is_ok(), "expected claim ok, got {res:?}");
}

#[test]
fn test_broker_50_concurrent_processes_persist_all_writes() {
    let dir = TempDir::new().unwrap();
    let exe = std::env::current_exe().unwrap();
    let started = Instant::now();

    let mut children = Vec::with_capacity(50);
    for idx in 0..50 {
        let child = Command::new(&exe)
            .arg("--exact")
            .arg("stress_worker_entry")
            .arg("--nocapture")
            .env("CONTEXTLOOM_STRESS_DIR", dir.path())
            .env("CONTEXTLOOM_STRESS_IDX", idx.to_string())
            .spawn()
            .expect("failed to spawn child test process");
        children.push(child);
    }

    for (idx, mut child) in children.into_iter().enumerate() {
        let status = child.wait().expect("failed waiting for child");
        assert!(status.success(), "child {idx} failed with {status}");
    }
    let elapsed = started.elapsed();

    let mut client = BrokerClient::new(dir.path(), "stress").with_binary_path(BIN_PATH);
    let count = client.count_claims().unwrap();
    assert_eq!(count, 50, "expected 50/50 persisted claims");
    client.open_session("verify", "claude", "/repo", Some(60)).unwrap();
    let recalled = client.recall("verify", &[], None, 100).unwrap();
    assert_eq!(recalled.len(), 50);

    client.shutdown().unwrap();
    // Wait briefly for broker cleanup
    let paths = client.paths().clone();
    wait_until(Duration::from_secs(5), || !paths.pid_path.exists());
    eprintln!(
        "50-process broker stress: 50/50 persisted in {:.2}ms",
        elapsed.as_secs_f64() * 1000.0
    );
}

#[test]
fn test_broker_long_path_uses_tmp_sock_and_addr_file() {
    let base = TempDir::new().unwrap();
    let nested = base
        .path()
        .join("very-long-nested-directory-segment-alpha")
        .join("very-long-nested-directory-segment-beta")
        .join("very-long-nested-directory-segment-gamma");
    fs::create_dir_all(&nested).unwrap();

    let local_sock = nested.join(".contextloom").join("sock");
    assert!(
        local_sock.as_os_str().as_encoded_bytes().len() > MAX_UNIX_SOCK_PATH_BYTES,
        "test fixture path must exceed 98 bytes"
    );

    let paths = BrokerPaths::resolve(&nested, None);
    assert!(paths.uses_addr_file);
    assert!(
        paths
            .sock_path
            .to_string_lossy()
            .starts_with("/tmp/contextloom-")
    );
    assert!(paths.sock_path.as_os_str().as_encoded_bytes().len() <= MAX_UNIX_SOCK_PATH_BYTES);

    let mut client = BrokerClient::new(&nested, "longpath").with_binary_path(BIN_PATH);
    let pong = client.ping().unwrap();
    assert_eq!(pong.get("pong").and_then(|v| v.as_bool()), Some(true));
    assert!(paths.sock_addr_path.is_file());
    assert!(paths.sock_path.exists());

    client.shutdown().unwrap();
    wait_until(Duration::from_secs(5), || !paths.pid_path.exists());
    assert!(!paths.sock_path.exists());
    assert!(!paths.sock_addr_path.exists());
}

#[test]
fn test_broker_idle_timeout_prunes_and_checkpoints() {
    let dir = TempDir::new().unwrap();
    let paths = BrokerPaths::resolve(dir.path(), None);

    // Pre-populate DB with 1 expired claim and 1 active claim before starting the 1s idle broker
    {
        let mut store = Store::open(&paths.db_path).unwrap();
        let now = contextloom::types::now_epoch_s();
        let past = now - 500;
        let mut short_limits = LimitsConfig::default();
        short_limits.claim_ttl_s = 10;
        short_limits.session_ttl_s = 10_000;
        store
            .open_session_at("idlews", "s1", "claude", "/repo", 10_000, past)
            .unwrap();
        let t = store.issue_ticket("idlews").unwrap();
        store
            .observe_at("idlews", t, "s:00000000000000000000000000000001", "fp1", Some("s1"), 10_000, None, past)
            .unwrap();
        store
            .claim_at(
                "idlews",
                "expired_c",
                "s1",
                "old",
                "a",
                "claude",
                &["s:00000000000000000000000000000001".into()],
                &[],
                &short_limits,
                past,
            )
            .unwrap();
        let live_limits = LimitsConfig::default();
        store
            .claim_at(
                "idlews",
                "live_c",
                "s1",
                "fresh",
                "a",
                "claude",
                &["s:00000000000000000000000000000001".into()],
                &[],
                &live_limits,
                now,
            )
            .unwrap();
    }

    let mut client = BrokerClient::new(dir.path(), "idlews")
        .with_binary_path(BIN_PATH)
        .with_idle_timeout_s(1);
    assert_eq!(client.count_claims().unwrap(), 1);
    drop(client);

    // Wait for 1s idle timeout to fire, run prune + CHECKPOINT, and remove sock + pid
    wait_until(Duration::from_secs(5), || {
        !paths.pid_path.exists() && !paths.active_sock_path().exists()
    });
    assert!(!paths.pid_path.exists());
    assert!(!paths.active_sock_path().exists());

    // Open DB directly and confirm expired_c was pruned while live_c persisted cleanly via CHECKPOINT
    let store = Store::open(&paths.db_path).unwrap();
    let stats = store.health_stats("idlews", contextloom::types::now_epoch_s()).unwrap();
    assert_eq!(stats.total_claims, 1);
    assert_eq!(stats.active_claims, 1);
}

#[test]
fn test_broker_client_reconnects_and_respawns_on_eof() {
    let dir = TempDir::new().unwrap();
    let paths = BrokerPaths::resolve(dir.path(), None);

    let mut client = BrokerClient::new(dir.path(), "respawn").with_binary_path(BIN_PATH);
    let pong1 = client.ping().unwrap();
    let pid1 = pong1.get("pid").and_then(|v| v.as_u64()).unwrap();

    // Kill the broker unexpectedly while BrokerClient keeps its cached UnixStream
    let kill_rc = unsafe { libc::kill(pid1 as libc::pid_t, libc::SIGKILL) };
    assert_eq!(kill_rc, 0);
    wait_until(Duration::from_secs(5), || {
        let rc = unsafe { libc::kill(pid1 as libc::pid_t, 0) };
        rc != 0
    });

    // Next call on the SAME BrokerClient hits EOF/BrokenPipe, respawns, and succeeds!
    let pong2 = client.ping().unwrap();
    let pid2 = pong2.get("pid").and_then(|v| v.as_u64()).unwrap();
    assert_ne!(pid1, pid2);

    client.shutdown().unwrap();
    wait_until(Duration::from_secs(5), || !paths.pid_path.exists());
}

fn wait_until(timeout: Duration, cond: impl Fn() -> bool) {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if cond() {
            return;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    assert!(cond(), "condition not satisfied within {timeout:?}");
}
