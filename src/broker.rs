use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, ErrorKind, Read, Write};
use std::os::fd::AsRawFd;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::net::{UnixListener, UnixStream};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::config::Config;
use crate::store::Store;
use crate::types::{
    ClaimResult, DEFAULT_BROKER_IDLE_TIMEOUT_S, DEFAULT_PRUNE_BATCH, DEFAULT_SESSION_TTL_S,
    ContextLoomError, LimitsConfig, MAX_BROKER_FRAME_BYTES, MAX_UNIX_SOCK_PATH_BYTES, ObserveStatus,
    RecallMatch, Result, SessionRecord, SourceMeta, StateMode, StateOutcome, WhyReport,
    WorkspaceStats, now_epoch_s, sha256_hex,
};

static SHUTDOWN_SIGNALLED: AtomicBool = AtomicBool::new(false);
static NEXT_REQ_ID: AtomicU64 = AtomicU64::new(1);

extern "C" fn handle_shutdown_signal(_sig: libc::c_int) {
    SHUTDOWN_SIGNALLED.store(true, Ordering::SeqCst);
}

fn install_signal_handlers() {
    unsafe {
        let mut sa: libc::sigaction = std::mem::zeroed();
        sa.sa_sigaction = handle_shutdown_signal as *const () as usize;
        libc::sigemptyset(&mut sa.sa_mask);
        sa.sa_flags = 0;
        libc::sigaction(libc::SIGTERM, &sa, std::ptr::null_mut());
        libc::sigaction(libc::SIGINT, &sa, std::ptr::null_mut());
    }
}

#[derive(Debug, Clone)]
pub struct BrokerPaths {
    pub workspace_root: PathBuf,
    pub state_dir: PathBuf,
    pub db_path: PathBuf,
    pub lock_path: PathBuf,
    pub pid_path: PathBuf,
    pub sock_addr_path: PathBuf,
    pub sock_path: PathBuf,
    pub uses_addr_file: bool,
}

impl BrokerPaths {
    pub fn resolve(workspace_root: &Path, db_override: Option<&Path>) -> Self {
        let canonical_root = fs::canonicalize(workspace_root).unwrap_or_else(|_| {
            if workspace_root.is_absolute() {
                workspace_root.to_path_buf()
            } else {
                std::env::current_dir()
                    .map(|cwd| cwd.join(workspace_root))
                    .unwrap_or_else(|_| workspace_root.to_path_buf())
            }
        });
        let state_dir = canonical_root.join(".contextloom");
        let db_path = db_override
            .map(Path::to_path_buf)
            .unwrap_or_else(|| state_dir.join("contextloom.duckdb"));
        let lock_path = state_dir.join("broker.lock");
        let pid_path = state_dir.join("broker.pid");
        let sock_addr_path = state_dir.join("sock.addr");
        let local_sock = state_dir.join("sock");

        let uses_addr_file = local_sock.as_os_str().as_bytes().len() > MAX_UNIX_SOCK_PATH_BYTES;
        let sock_path = if uses_addr_file {
            let hash = sha256_hex(canonical_root.as_os_str().as_bytes());
            PathBuf::from(format!("/tmp/contextloom-{}.sock", &hash[..16]))
        } else {
            local_sock
        };

        Self {
            workspace_root: canonical_root,
            state_dir,
            db_path,
            lock_path,
            pid_path,
            sock_addr_path,
            sock_path,
            uses_addr_file,
        }
    }

    pub fn active_sock_path(&self) -> PathBuf {
        if self.uses_addr_file
            && let Ok(raw) = fs::read_to_string(&self.sock_addr_path)
        {
            let trimmed = raw.trim();
            if !trimmed.is_empty() {
                return PathBuf::from(trimmed);
            }
        }
        self.sock_path.clone()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BrokerRequest {
    pub v: u32,
    pub id: String,
    pub op: String,
    pub workspace: String,
    #[serde(default)]
    pub params: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BrokerError {
    pub code: String,
    pub message: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BrokerResponse {
    pub v: u32,
    pub id: String,
    pub ok: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<BrokerError>,
}

impl BrokerResponse {
    pub fn success(id: String, result: Value) -> Self {
        Self {
            v: 1,
            id,
            ok: true,
            result: Some(result),
            error: None,
        }
    }

    pub fn failure(id: String, code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            v: 1,
            id,
            ok: false,
            result: None,
            error: Some(BrokerError {
                code: code.into(),
                message: message.into(),
            }),
        }
    }
}

pub struct BrokerContext {
    pub store: Mutex<Store>,
    pub workspace_root: PathBuf,
    pub default_workspace: String,
    pub config: Option<Config>,
}

pub type BrokerExtension =
    Arc<dyn Fn(&BrokerContext, &str, &str, Value) -> Option<Result<Value>> + Send + Sync>;

struct FlockGuard {
    file: File,
}

impl FlockGuard {
    fn acquire_exclusive(path: &Path) -> Result<Self> {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(path)?;
        let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX) };
        if rc != 0 {
            return Err(ContextLoomError::Io(std::io::Error::last_os_error()));
        }
        Ok(Self { file })
    }
}

impl Drop for FlockGuard {
    fn drop(&mut self) {
        unsafe {
            libc::flock(self.file.as_raw_fd(), libc::LOCK_UN);
        }
    }
}

struct ActiveRequestGuard {
    active_requests: Arc<AtomicUsize>,
    last_activity: Arc<Mutex<Instant>>,
}

impl ActiveRequestGuard {
    fn new(active_requests: Arc<AtomicUsize>, last_activity: Arc<Mutex<Instant>>) -> Self {
        active_requests.fetch_add(1, Ordering::SeqCst);
        if let Ok(mut guard) = last_activity.lock() {
            *guard = Instant::now();
        }
        Self {
            active_requests,
            last_activity,
        }
    }
}

impl Drop for ActiveRequestGuard {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.last_activity.lock() {
            *guard = Instant::now();
        }
        self.active_requests.fetch_sub(1, Ordering::SeqCst);
    }
}

pub struct BrokerServer {
    paths: BrokerPaths,
    idle_timeout: Duration,
    default_workspace: String,
    config: Option<Config>,
    extension: Option<BrokerExtension>,
}

impl BrokerServer {
    pub fn new(workspace_root: impl AsRef<Path>, idle_timeout: Duration) -> Result<Self> {
        let root = workspace_root.as_ref();
        let discovered = Config::discover(root)?;
        let (default_workspace, config) = match discovered {
            Some((_, cfg)) => (cfg.workspace.clone(), Some(cfg)),
            None => ("default".to_string(), None),
        };
        let paths = BrokerPaths::resolve(root, None);
        Ok(Self {
            paths,
            idle_timeout,
            default_workspace,
            config,
            extension: None,
        })
    }

    pub fn with_db_path(mut self, db_path: impl AsRef<Path>) -> Self {
        self.paths = BrokerPaths::resolve(&self.paths.workspace_root, Some(db_path.as_ref()));
        self
    }

    pub fn with_default_workspace(mut self, workspace: impl Into<String>) -> Self {
        self.default_workspace = workspace.into();
        self
    }

    pub fn with_extension(mut self, extension: BrokerExtension) -> Self {
        self.extension = Some(extension);
        self
    }

    pub fn paths(&self) -> &BrokerPaths {
        &self.paths
    }

    pub fn serve(&self) -> Result<()> {
        SHUTDOWN_SIGNALLED.store(false, Ordering::SeqCst);
        install_signal_handlers();

        fs::create_dir_all(&self.paths.state_dir)?;
        let store = Store::open(&self.paths.db_path)?;

        let _ = fs::remove_file(&self.paths.sock_path);
        let listener = UnixListener::bind(&self.paths.sock_path)?;
        listener.set_nonblocking(true)?;

        if self.paths.uses_addr_file {
            let tmp = self.paths.state_dir.join("sock.addr.tmp");
            fs::write(&tmp, format!("{}\n", self.paths.sock_path.display()))?;
            fs::rename(&tmp, &self.paths.sock_addr_path)?;
        }
        fs::write(&self.paths.pid_path, format!("{}\n", std::process::id()))?;

        let ctx = Arc::new(BrokerContext {
            store: Mutex::new(store),
            workspace_root: self.paths.workspace_root.clone(),
            default_workspace: self.default_workspace.clone(),
            config: self.config.clone(),
        });

        let active_requests = Arc::new(AtomicUsize::new(0));
        let last_activity = Arc::new(Mutex::new(Instant::now()));
        let manual_shutdown = Arc::new(AtomicBool::new(false));
        let mut handles: Vec<std::thread::JoinHandle<()>> = Vec::new();

        loop {
            handles.retain(|h| !h.is_finished());

            let mut pfd = libc::pollfd {
                fd: listener.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            };
            let poll_rc = unsafe { libc::poll(&mut pfd, 1, 50) };
            if poll_rc > 0 {
                loop {
                    match listener.accept() {
                        Ok((stream, _)) => {
                            let _ = stream.set_nonblocking(false);
                            if let Ok(mut guard) = last_activity.lock() {
                                *guard = Instant::now();
                            }
                            let ctx_c = Arc::clone(&ctx);
                            let ext_c = self.extension.clone();
                            let active_c = Arc::clone(&active_requests);
                            let activity_c = Arc::clone(&last_activity);
                            let shutdown_c = Arc::clone(&manual_shutdown);
                            handles.push(std::thread::spawn(move || {
                                handle_connection(
                                    stream,
                                    &ctx_c,
                                    ext_c.as_ref(),
                                    active_c,
                                    activity_c,
                                    shutdown_c,
                                );
                            }));
                        }
                        Err(err) if err.kind() == ErrorKind::WouldBlock => break,
                        Err(_) => break,
                    }
                }
            }

            let idle_elapsed = last_activity
                .lock()
                .map(|g| g.elapsed())
                .unwrap_or(Duration::ZERO);
            let should_stop = SHUTDOWN_SIGNALLED.load(Ordering::SeqCst)
                || manual_shutdown.load(Ordering::SeqCst)
                || (!self.idle_timeout.is_zero() && idle_elapsed >= self.idle_timeout);

            if should_stop && active_requests.load(Ordering::SeqCst) == 0 {
                let _lock = FlockGuard::acquire_exclusive(&self.paths.lock_path)?;
                let idle_now = last_activity
                    .lock()
                    .map(|g| g.elapsed())
                    .unwrap_or(Duration::ZERO);
                let still_stop = SHUTDOWN_SIGNALLED.load(Ordering::SeqCst)
                    || manual_shutdown.load(Ordering::SeqCst)
                    || (!self.idle_timeout.is_zero() && idle_now >= self.idle_timeout);
                if still_stop && active_requests.load(Ordering::SeqCst) == 0 {
                    // Unlink sock.addr and sock under flock first, then drain connections queued before unlink.
                    if self.paths.uses_addr_file {
                        let _ = fs::remove_file(&self.paths.sock_addr_path);
                    }
                    let _ = fs::remove_file(&self.paths.sock_path);
                    loop {
                        match listener.accept() {
                            Ok((stream, _)) => {
                                let _ = stream.set_nonblocking(false);
                                handle_connection(
                                    stream,
                                    &ctx,
                                    self.extension.as_ref(),
                                    Arc::clone(&active_requests),
                                    Arc::clone(&last_activity),
                                    Arc::clone(&manual_shutdown),
                                );
                            }
                            Err(err) if err.kind() == ErrorKind::WouldBlock => break,
                            Err(_) => break,
                        }
                    }

                    for handle in handles.drain(..) {
                        let _ = handle.join();
                    }

                    if let Ok(mut store) = ctx.store.lock() {
                        let now = now_epoch_s();
                        let batch = self
                            .config
                            .as_ref()
                            .map(|c| c.limits.prune_batch)
                            .unwrap_or(DEFAULT_PRUNE_BATCH);
                        if let Ok(workspaces) = store.list_workspaces() {
                            for ws in workspaces {
                                let _ = store.prune_at(&ws, batch, now);
                            }
                        }
                        let _ = store.checkpoint();
                    }
                    drop(ctx);
                    let _ = fs::remove_file(&self.paths.pid_path);
                    break;
                }
            }
        }

        Ok(())
    }
}

fn handle_connection(
    stream: UnixStream,
    ctx: &BrokerContext,
    extension: Option<&BrokerExtension>,
    active_requests: Arc<AtomicUsize>,
    last_activity: Arc<Mutex<Instant>>,
    manual_shutdown: Arc<AtomicBool>,
) {
    let mut writer = match stream.try_clone() {
        Ok(s) => s,
        Err(_) => return,
    };
    let mut reader = BufReader::new(stream);
    let mut buf = Vec::with_capacity(4096);

    loop {
        buf.clear();
        let read_res = {
            let mut limited = (&mut reader).take(MAX_BROKER_FRAME_BYTES as u64 + 1);
            limited.read_until(b'\n', &mut buf)
        };
        let n = match read_res {
            Ok(0) => break,
            Ok(n) => n,
            Err(_) => break,
        };
        if n > MAX_BROKER_FRAME_BYTES {
            let resp = BrokerResponse::failure(
                String::new(),
                "frame_too_large",
                "request frame exceeds 4 MiB limit",
            );
            let _ = write_ndjson_response(&mut writer, &resp);
            break;
        }
        let line = match std::str::from_utf8(&buf) {
            Ok(s) => s.trim(),
            Err(_) => {
                let resp = BrokerResponse::failure(
                    String::new(),
                    "invalid_utf8",
                    "request frame must be UTF-8",
                );
                let _ = write_ndjson_response(&mut writer, &resp);
                continue;
            }
        };
        if line.is_empty() {
            continue;
        }

        let _req_guard = ActiveRequestGuard::new(
            Arc::clone(&active_requests),
            Arc::clone(&last_activity),
        );

        let req: BrokerRequest = match serde_json::from_str(line) {
            Ok(r) => r,
            Err(e) => {
                let resp = BrokerResponse::failure(
                    String::new(),
                    "invalid_json",
                    format!("malformed request: {e}"),
                );
                if write_ndjson_response(&mut writer, &resp).is_err() {
                    break;
                }
                continue;
            }
        };

        if req.op == "shutdown" {
            manual_shutdown.store(true, Ordering::SeqCst);
            let resp = BrokerResponse::success(req.id, json!({ "shutting_down": true }));
            let _ = write_ndjson_response(&mut writer, &resp);
            break;
        }

        let resp = dispatch_request(ctx, extension, req);
        if write_ndjson_response(&mut writer, &resp).is_err() {
            break;
        }
    }
}

fn write_ndjson_response(writer: &mut UnixStream, resp: &BrokerResponse) -> Result<()> {
    let mut encoded = serde_json::to_string(resp)?;
    encoded.push('\n');
    writer.write_all(encoded.as_bytes())?;
    writer.flush()?;
    Ok(())
}

fn dispatch_request(
    ctx: &BrokerContext,
    extension: Option<&BrokerExtension>,
    req: BrokerRequest,
) -> BrokerResponse {
    if req.v != 1 {
        return BrokerResponse::failure(
            req.id,
            "unsupported_version",
            format!("unsupported protocol version {}", req.v),
        );
    }
    let workspace = if req.workspace.is_empty() {
        ctx.default_workspace.clone()
    } else {
        req.workspace
    };

    if let Some(res) = dispatch_builtin_op(ctx, &workspace, &req.op, &req.params) {
        return match res {
            Ok(val) => BrokerResponse::success(req.id, val),
            Err(err) => error_to_response(req.id, err),
        };
    }

    if let Some(ext) = extension
        && let Some(res) = ext(ctx, &workspace, &req.op, req.params.clone())
    {
        return match res {
            Ok(val) => BrokerResponse::success(req.id, val),
            Err(err) => error_to_response(req.id, err),
        };
    }

    if let Some(res) = crate::gate::handle_broker_op(ctx, &workspace, &req.op, req.params.clone()) {
        return match res {
            Ok(val) => BrokerResponse::success(req.id, val),
            Err(err) => error_to_response(req.id, err),
        };
    }

    if let Some(res) = crate::mapper::handle_broker_op(ctx, &workspace, &req.op, req.params) {
        return match res {
            Ok(val) => BrokerResponse::success(req.id, val),
            Err(err) => error_to_response(req.id, err),
        };
    }

    BrokerResponse::failure(req.id, "unknown_op", format!("unknown broker op: {}", req.op))
}

fn error_to_response(id: String, err: ContextLoomError) -> BrokerResponse {
    let code = match &err {
        ContextLoomError::NoSession => "no_session",
        ContextLoomError::Config(_) => "config_error",
        ContextLoomError::Store(_) => "store_error",
        ContextLoomError::Broker(_) => "broker_error",
        ContextLoomError::Source(_) => "source_error",
        ContextLoomError::Timeout(_) => "timeout",
        ContextLoomError::InvalidInput(_) => "invalid_input",
        ContextLoomError::Unsupported(_) => "unsupported",
        ContextLoomError::Io(_) => "io_error",
        ContextLoomError::Json(_) => "json_error",
    };
    BrokerResponse::failure(id, code, err.to_string())
}

fn dispatch_builtin_op(
    ctx: &BrokerContext,
    ws: &str,
    op: &str,
    params: &Value,
) -> Option<Result<Value>> {
    match op {
        "ping" => Some(Ok(json!({ "pong": true, "pid": std::process::id() }))),
        "open_session" => Some(handle_open_session(ctx, ws, params)),
        "get_session" => Some(handle_get_session(ctx, ws, params)),
        "issue_ticket" => Some(handle_issue_ticket(ctx, ws)),
        "observe" => Some(handle_observe(ctx, ws, params)),
        "claim" => Some(handle_claim(ctx, ws, params)),
        "state" => Some(handle_state(ctx, ws, params)),
        "recall" => Some(handle_recall(ctx, ws, params)),
        "retract" => Some(handle_retract(ctx, ws, params)),
        "prune" => Some(handle_prune(ctx, ws, params)),
        "why" => Some(handle_why(ctx, ws, params)),
        "sources_by_ids" => Some(handle_sources_by_ids(ctx, ws, params)),
        "live_sources" => Some(handle_live_sources(ctx, ws)),
        "count_claims" => Some(handle_count_claims(ctx, ws, params)),
        "stats" => Some(handle_stats(ctx, ws, params)),
        _ => None,
    }
}

fn default_limits(ctx: &BrokerContext) -> LimitsConfig {
    ctx.config
        .as_ref()
        .map(|c| c.limits.clone())
        .unwrap_or_default()
}

fn lock_store(ctx: &BrokerContext) -> Result<std::sync::MutexGuard<'_, Store>> {
    ctx.store
        .lock()
        .map_err(|_| ContextLoomError::Broker("store mutex poisoned".to_string()))
}

fn parse_params<T: for<'de> Deserialize<'de>>(params: &Value) -> Result<T> {
    serde_json::from_value(params.clone())
        .map_err(|e| ContextLoomError::InvalidInput(format!("invalid params: {e}")))
}

#[derive(Deserialize)]
struct OpenSessionParams {
    session_id: String,
    tool: String,
    cwd: String,
    ttl_s: Option<i64>,
    now_epoch: Option<i64>,
}

fn handle_open_session(ctx: &BrokerContext, ws: &str, params: &Value) -> Result<Value> {
    let p: OpenSessionParams = parse_params(params)?;
    let ttl = p.ttl_s.unwrap_or_else(|| default_limits(ctx).session_ttl_s);
    let now = p.now_epoch.unwrap_or_else(now_epoch_s);
    let mut store = lock_store(ctx)?;
    store.open_session_at(ws, &p.session_id, &p.tool, &p.cwd, ttl, now)?;
    Ok(json!({ "ok": true }))
}

#[derive(Deserialize)]
struct GetSessionParams {
    session_id: String,
    now_epoch: Option<i64>,
}

fn handle_get_session(ctx: &BrokerContext, ws: &str, params: &Value) -> Result<Value> {
    let p: GetSessionParams = parse_params(params)?;
    let now = p.now_epoch.unwrap_or_else(now_epoch_s);
    let mut store = lock_store(ctx)?;
    let sess = store.get_session(ws, &p.session_id, now)?;
    Ok(serde_json::to_value(sess)?)
}

fn handle_issue_ticket(ctx: &BrokerContext, ws: &str) -> Result<Value> {
    let mut store = lock_store(ctx)?;
    let ticket = store.issue_ticket(ws)?;
    Ok(json!({ "ticket": ticket }))
}

#[derive(Deserialize)]
struct ObserveParams {
    ticket: i64,
    node_id: String,
    fingerprint: String,
    session_id: Option<String>,
    session_ttl_s: Option<i64>,
    source_meta: Option<SourceMeta>,
    now_epoch: Option<i64>,
}

fn handle_observe(ctx: &BrokerContext, ws: &str, params: &Value) -> Result<Value> {
    let p: ObserveParams = parse_params(params)?;
    let ttl = p.session_ttl_s.unwrap_or(0);
    let now = p.now_epoch.unwrap_or_else(now_epoch_s);
    let mut store = lock_store(ctx)?;
    let status = store.observe_at(
        ws,
        p.ticket,
        &p.node_id,
        &p.fingerprint,
        p.session_id.as_deref(),
        ttl,
        p.source_meta.as_ref(),
        now,
    )?;
    Ok(json!({ "status": status }))
}

#[derive(Deserialize)]
struct ClaimParams {
    claim_id: String,
    session_id: String,
    text: String,
    author: String,
    tool: String,
    #[serde(default)]
    deps: Vec<String>,
    #[serde(default)]
    replaces: Vec<String>,
    limits: Option<LimitsConfig>,
    now_epoch: Option<i64>,
}

fn handle_claim(ctx: &BrokerContext, ws: &str, params: &Value) -> Result<Value> {
    let p: ClaimParams = parse_params(params)?;
    let limits = p.limits.unwrap_or_else(|| default_limits(ctx));
    let now = p.now_epoch.unwrap_or_else(now_epoch_s);
    let mut store = lock_store(ctx)?;
    let res = store.claim_at(
        ws,
        &p.claim_id,
        &p.session_id,
        &p.text,
        &p.author,
        &p.tool,
        &p.deps,
        &p.replaces,
        &limits,
        now,
    )?;
    Ok(serde_json::to_value(res)?)
}

#[derive(Deserialize)]
struct StateParams {
    mode: StateMode,
    session_id: String,
    #[serde(default)]
    claim_ids: Vec<String>,
    session_ttl_s: Option<i64>,
    now_epoch: Option<i64>,
}

fn handle_state(ctx: &BrokerContext, ws: &str, params: &Value) -> Result<Value> {
    let p: StateParams = parse_params(params)?;
    let ttl = p
        .session_ttl_s
        .unwrap_or_else(|| default_limits(ctx).session_ttl_s);
    let now = p.now_epoch.unwrap_or_else(now_epoch_s);
    let mut store = lock_store(ctx)?;
    let outcome = store.state_at(ws, p.mode, &p.session_id, &p.claim_ids, ttl, now)?;
    Ok(serde_json::to_value(outcome)?)
}

#[derive(Deserialize)]
struct RecallParams {
    session_id: String,
    #[serde(default)]
    about: Vec<String>,
    words: Option<String>,
    limit: Option<usize>,
    session_ttl_s: Option<i64>,
    now_epoch: Option<i64>,
}

fn handle_recall(ctx: &BrokerContext, ws: &str, params: &Value) -> Result<Value> {
    let p: RecallParams = parse_params(params)?;
    let ttl = p
        .session_ttl_s
        .unwrap_or_else(|| default_limits(ctx).session_ttl_s);
    let now = p.now_epoch.unwrap_or_else(now_epoch_s);
    let mut store = lock_store(ctx)?;
    let matches = store.recall_claims_at(
        ws,
        &p.session_id,
        &p.about,
        p.words.as_deref(),
        p.limit.unwrap_or(20),
        ttl,
        now,
    )?;
    Ok(serde_json::to_value(matches)?)
}

#[derive(Deserialize)]
struct RetractParams {
    claim_id: String,
    session_id: Option<String>,
    reason: String,
    session_ttl_s: Option<i64>,
    now_epoch: Option<i64>,
}

fn handle_retract(ctx: &BrokerContext, ws: &str, params: &Value) -> Result<Value> {
    let p: RetractParams = parse_params(params)?;
    let ttl = p
        .session_ttl_s
        .unwrap_or_else(|| default_limits(ctx).session_ttl_s);
    let now = p.now_epoch.unwrap_or_else(now_epoch_s);
    let mut store = lock_store(ctx)?;
    let retracted = store.retract_at(
        ws,
        &p.claim_id,
        p.session_id.as_deref(),
        &p.reason,
        ttl,
        now,
    )?;
    Ok(json!({ "retracted": retracted }))
}

#[derive(Deserialize)]
struct PruneParams {
    batch: Option<usize>,
    now_epoch: Option<i64>,
}

fn handle_prune(ctx: &BrokerContext, ws: &str, params: &Value) -> Result<Value> {
    let p: PruneParams = parse_params(params)?;
    let batch = p.batch.unwrap_or_else(|| default_limits(ctx).prune_batch);
    let now = p.now_epoch.unwrap_or_else(now_epoch_s);
    let mut store = lock_store(ctx)?;
    let pruned = store.prune_at(ws, batch, now)?;
    Ok(json!({ "pruned": pruned }))
}

#[derive(Deserialize)]
struct WhyParams {
    claim_id: String,
}

fn handle_why(ctx: &BrokerContext, ws: &str, params: &Value) -> Result<Value> {
    let p: WhyParams = parse_params(params)?;
    let store = lock_store(ctx)?;
    let report = store.get_why(ws, &p.claim_id)?;
    Ok(serde_json::to_value(report)?)
}

#[derive(Deserialize)]
struct SourcesByIdsParams {
    node_ids: Vec<String>,
}

fn handle_sources_by_ids(ctx: &BrokerContext, ws: &str, params: &Value) -> Result<Value> {
    let p: SourcesByIdsParams = parse_params(params)?;
    let store = lock_store(ctx)?;
    let sources = store.get_sources_by_ids(ws, &p.node_ids)?;
    Ok(serde_json::to_value(sources)?)
}

fn handle_live_sources(ctx: &BrokerContext, ws: &str) -> Result<Value> {
    let store = lock_store(ctx)?;
    let sources = store.list_live_source_nodes(ws)?;
    Ok(serde_json::to_value(sources)?)
}

#[derive(Deserialize)]
struct EpochParams {
    now_epoch: Option<i64>,
}

fn handle_count_claims(ctx: &BrokerContext, ws: &str, params: &Value) -> Result<Value> {
    let p: EpochParams = parse_params(params)?;
    let now = p.now_epoch.unwrap_or_else(now_epoch_s);
    let store = lock_store(ctx)?;
    let count = store.count_active_claims(ws, now)?;
    Ok(json!({ "count": count }))
}

fn handle_stats(ctx: &BrokerContext, ws: &str, params: &Value) -> Result<Value> {
    let p: EpochParams = parse_params(params)?;
    let now = p.now_epoch.unwrap_or_else(now_epoch_s);
    let store = lock_store(ctx)?;
    let stats = store.health_stats(ws, now)?;
    Ok(serde_json::to_value(stats)?)
}

pub struct BrokerClient {
    paths: BrokerPaths,
    workspace: String,
    binary_path: Option<PathBuf>,
    idle_timeout_s: u64,
    connect_timeout: Duration,
    conn: Option<BufReader<UnixStream>>,
}

impl BrokerClient {
    pub fn new(workspace_root: impl AsRef<Path>, workspace: impl Into<String>) -> Self {
        let paths = BrokerPaths::resolve(workspace_root.as_ref(), None);
        Self {
            paths,
            workspace: workspace.into(),
            binary_path: None,
            idle_timeout_s: DEFAULT_BROKER_IDLE_TIMEOUT_S,
            connect_timeout: Duration::from_millis(3000),
            conn: None,
        }
    }

    pub fn with_db_path(mut self, db_path: impl AsRef<Path>) -> Self {
        self.paths = BrokerPaths::resolve(&self.paths.workspace_root, Some(db_path.as_ref()));
        self
    }

    pub fn with_binary_path(mut self, binary_path: impl Into<PathBuf>) -> Self {
        self.binary_path = Some(binary_path.into());
        self
    }

    pub fn with_idle_timeout_s(mut self, idle_timeout_s: u64) -> Self {
        self.idle_timeout_s = idle_timeout_s;
        self
    }

    pub fn with_connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = timeout;
        self
    }

    pub fn paths(&self) -> &BrokerPaths {
        &self.paths
    }

    pub fn call(&mut self, op: &str, params: Value) -> Result<Value> {
        let req_id = format!(
            "{}-{}",
            std::process::id(),
            NEXT_REQ_ID.fetch_add(1, Ordering::Relaxed)
        );
        let req = BrokerRequest {
            v: 1,
            id: req_id,
            op: op.to_string(),
            workspace: self.workspace.clone(),
            params,
        };
        let mut line = serde_json::to_string(&req)?;
        line.push('\n');

        let mut last_err = None;
        for attempt in 0..2 {
            if self.conn.is_none() {
                self.conn = Some(BufReader::new(self.connect_or_spawn()?));
            }
            match self.send_and_recv(line.as_bytes()) {
                Ok(resp) => {
                    if resp.ok {
                        return Ok(resp.result.unwrap_or(Value::Null));
                    }
                    let err = resp.error.unwrap_or(BrokerError {
                        code: "broker_error".to_string(),
                        message: "unknown broker error".to_string(),
                    });
                    if err.code == "no_session" {
                        return Err(ContextLoomError::NoSession);
                    }
                    return Err(ContextLoomError::Broker(format!("{}: {}", err.code, err.message)));
                }
                Err(e) if attempt == 0 && is_reconnectable(&e) => {
                    self.conn = None;
                    last_err = Some(e);
                    continue;
                }
                Err(e) => return Err(e),
            }
        }
        Err(last_err.unwrap_or_else(|| ContextLoomError::Broker("broker request failed".to_string())))
    }

    fn send_and_recv(&mut self, frame: &[u8]) -> Result<BrokerResponse> {
        let reader = self
            .conn
            .as_mut()
            .ok_or_else(|| ContextLoomError::Broker("not connected".to_string()))?;
        reader.get_mut().write_all(frame)?;
        reader.get_mut().flush()?;

        let mut buf = Vec::with_capacity(1024);
        let n = {
            let mut limited = reader.take(MAX_BROKER_FRAME_BYTES as u64 + 1);
            limited.read_until(b'\n', &mut buf)?
        };
        if n == 0 {
            return Err(ContextLoomError::Io(std::io::Error::new(
                ErrorKind::UnexpectedEof,
                "broker closed connection",
            )));
        }
        if n > MAX_BROKER_FRAME_BYTES {
            return Err(ContextLoomError::Broker(
                "broker response exceeded frame limit".to_string(),
            ));
        }
        let line = std::str::from_utf8(&buf)
            .map_err(|e| ContextLoomError::Broker(format!("invalid UTF-8 from broker: {e}")))?
            .trim();
        let resp: BrokerResponse = serde_json::from_str(line)?;
        Ok(resp)
    }

    fn connect_or_spawn(&self) -> Result<UnixStream> {
        let active_sock = self.paths.active_sock_path();
        if let Ok(stream) = UnixStream::connect(&active_sock) {
            return Ok(stream);
        }

        let _lock = FlockGuard::acquire_exclusive(&self.paths.lock_path)?;
        let active_sock = self.paths.active_sock_path();
        if let Ok(stream) = UnixStream::connect(&active_sock) {
            return Ok(stream);
        }

        let _ = fs::remove_file(&self.paths.sock_path);
        if self.paths.uses_addr_file {
            let _ = fs::remove_file(&active_sock);
        }

        let exe = match &self.binary_path {
            Some(p) => p.clone(),
            None => std::env::current_exe()?,
        };
        let mut cmd = Command::new(exe);
        cmd.arg("broker")
            .arg("--workspace-root")
            .arg(&self.paths.workspace_root)
            .arg("--workspace")
            .arg(&self.workspace)
            .arg("--idle-timeout")
            .arg(self.idle_timeout_s.to_string());
        if self.paths.db_path != self.paths.state_dir.join("contextloom.duckdb") {
            cmd.arg("--db-path").arg(&self.paths.db_path);
        }
        cmd.stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        unsafe {
            cmd.pre_exec(|| {
                libc::setsid();
                Ok(())
            });
        }
        let mut child = cmd.spawn().map_err(|e| {
            ContextLoomError::Broker(format!("failed to spawn contextloom broker: {e}"))
        })?;

        let deadline = Instant::now() + self.connect_timeout;
        let mut backoff = Duration::from_millis(5);
        loop {
            let sock = self.paths.active_sock_path();
            if let Ok(stream) = UnixStream::connect(&sock) {
                std::thread::spawn(move || {
                    let _ = child.wait();
                });
                return Ok(stream);
            }
            if let Ok(Some(status)) = child.try_wait() {
                // Another race or startup error occurred; try socket once more before failing.
                if let Ok(stream) = UnixStream::connect(self.paths.active_sock_path()) {
                    return Ok(stream);
                }
                return Err(ContextLoomError::Broker(format!(
                    "broker exited immediately with status {status}"
                )));
            }
            if Instant::now() >= deadline {
                std::thread::spawn(move || {
                    let _ = child.wait();
                });
                return Err(ContextLoomError::Timeout(
                    "timed out waiting for contextloom broker socket".to_string(),
                ));
            }
            std::thread::sleep(backoff);
            backoff = (backoff * 2).min(Duration::from_millis(25));
        }
    }

    pub fn ping(&mut self) -> Result<Value> {
        self.call("ping", json!({}))
    }

    pub fn shutdown(&mut self) -> Result<()> {
        let _ = self.call("shutdown", json!({}))?;
        self.conn = None;
        Ok(())
    }

    pub fn open_session(
        &mut self,
        session_id: &str,
        tool: &str,
        cwd: &str,
        ttl_s: Option<i64>,
    ) -> Result<()> {
        self.call(
            "open_session",
            json!({
                "session_id": session_id,
                "tool": tool,
                "cwd": cwd,
                "ttl_s": ttl_s,
            }),
        )?;
        Ok(())
    }

    pub fn get_session(&mut self, session_id: &str) -> Result<Option<SessionRecord>> {
        let val = self.call("get_session", json!({ "session_id": session_id }))?;
        Ok(serde_json::from_value(val)?)
    }

    pub fn issue_ticket(&mut self) -> Result<i64> {
        let val = self.call("issue_ticket", json!({}))?;
        val.get("ticket")
            .and_then(Value::as_i64)
            .ok_or_else(|| ContextLoomError::Broker("missing ticket in response".to_string()))
    }

    pub fn observe(
        &mut self,
        ticket: i64,
        node_id: &str,
        fingerprint: &str,
        session_id: Option<&str>,
        session_ttl_s: i64,
        source_meta: Option<&SourceMeta>,
    ) -> Result<ObserveStatus> {
        let val = self.call(
            "observe",
            json!({
                "ticket": ticket,
                "node_id": node_id,
                "fingerprint": fingerprint,
                "session_id": session_id,
                "session_ttl_s": session_ttl_s,
                "source_meta": source_meta,
            }),
        )?;
        let status_val = val
            .get("status")
            .cloned()
            .ok_or_else(|| ContextLoomError::Broker("missing status in observe response".to_string()))?;
        Ok(serde_json::from_value(status_val)?)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn claim(
        &mut self,
        claim_id: &str,
        session_id: &str,
        text: &str,
        author: &str,
        tool: &str,
        deps: &[String],
        replaces: &[String],
        limits: Option<&LimitsConfig>,
    ) -> Result<ClaimResult> {
        let val = self.call(
            "claim",
            json!({
                "claim_id": claim_id,
                "session_id": session_id,
                "text": text,
                "author": author,
                "tool": tool,
                "deps": deps,
                "replaces": replaces,
                "limits": limits,
            }),
        )?;
        Ok(serde_json::from_value(val)?)
    }

    pub fn state(
        &mut self,
        mode: StateMode,
        session_id: &str,
        claim_ids: &[String],
        session_ttl_s: Option<i64>,
    ) -> Result<StateOutcome> {
        let val = self.call(
            "state",
            json!({
                "mode": mode,
                "session_id": session_id,
                "claim_ids": claim_ids,
                "session_ttl_s": session_ttl_s,
            }),
        )?;
        Ok(serde_json::from_value(val)?)
    }

    pub fn recall(
        &mut self,
        session_id: &str,
        about: &[String],
        words: Option<&str>,
        limit: usize,
    ) -> Result<Vec<RecallMatch>> {
        let val = self.call(
            "recall",
            json!({
                "session_id": session_id,
                "about": about,
                "words": words,
                "limit": limit,
            }),
        )?;
        Ok(serde_json::from_value(val)?)
    }

    pub fn retract(
        &mut self,
        claim_id: &str,
        session_id: Option<&str>,
        reason: &str,
    ) -> Result<bool> {
        let val = self.call(
            "retract",
            json!({
                "claim_id": claim_id,
                "session_id": session_id,
                "reason": reason,
                "session_ttl_s": DEFAULT_SESSION_TTL_S,
            }),
        )?;
        Ok(val
            .get("retracted")
            .and_then(Value::as_bool)
            .unwrap_or(false))
    }

    pub fn prune(&mut self, batch: Option<usize>) -> Result<usize> {
        let val = self.call("prune", json!({ "batch": batch }))?;
        Ok(val.get("pruned").and_then(Value::as_u64).unwrap_or(0) as usize)
    }

    pub fn why(&mut self, claim_id: &str) -> Result<Option<WhyReport>> {
        let val = self.call("why", json!({ "claim_id": claim_id }))?;
        Ok(serde_json::from_value(val)?)
    }

    pub fn sources_by_ids(&mut self, node_ids: &[String]) -> Result<Vec<SourceMeta>> {
        let val = self.call("sources_by_ids", json!({ "node_ids": node_ids }))?;
        Ok(serde_json::from_value(val)?)
    }

    pub fn live_sources(&mut self) -> Result<Vec<SourceMeta>> {
        let val = self.call("live_sources", json!({}))?;
        Ok(serde_json::to_value(val).and_then(|v| Ok(serde_json::from_value(v)?))?)
    }

    pub fn count_claims(&mut self) -> Result<usize> {
        let val = self.call("count_claims", json!({}))?;
        Ok(val.get("count").and_then(Value::as_u64).unwrap_or(0) as usize)
    }

    pub fn stats(&mut self) -> Result<WorkspaceStats> {
        let val = self.call("stats", json!({}))?;
        Ok(serde_json::from_value(val)?)
    }
}

fn is_reconnectable(err: &ContextLoomError) -> bool {
    matches!(
        err,
        ContextLoomError::Io(io_err)
            if matches!(
                io_err.kind(),
                ErrorKind::UnexpectedEof
                    | ErrorKind::BrokenPipe
                    | ErrorKind::ConnectionReset
                    | ErrorKind::ConnectionAborted
            )
    )
}
