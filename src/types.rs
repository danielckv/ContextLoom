use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::time::{SystemTime, UNIX_EPOCH};
use thiserror::Error;

pub const DEFAULT_CLAIM_TEXT_MAX_CHARS: usize = 2000;
pub const DEFAULT_MAX_BASIS: usize = 256;
pub const DEFAULT_MAX_CLAIMS: usize = 10_000;
pub const DEFAULT_MAX_SESSION_CLAIMS: usize = 200;
pub const DEFAULT_MAX_ROWS: usize = 200;
pub const DEFAULT_MAX_FILE_BYTES: u64 = 5 * 1024 * 1024;
pub const DEFAULT_CLAIM_TTL_S: i64 = 2_592_000;
pub const DEFAULT_SESSION_TTL_S: i64 = 86_400;
pub const DEFAULT_PRUNE_BATCH: usize = 100;
pub const DEFAULT_SOURCE_TIMEOUT_MS: u64 = 2000;
pub const DEFAULT_GATE_TIMEOUT_MS: u64 = 3000;
pub const DEFAULT_PARALLEL_CHECKS: usize = 8;
pub const DEFAULT_BROKER_IDLE_TIMEOUT_S: u64 = 30;
pub const DEFAULT_EMBED_DIM: usize = 256;
pub const DEFAULT_EMBEDDER_NAME: &str = "builtin-hash-v1";
pub const MAX_EVENT_LOG_ROWS: usize = 10_000;
pub const MAX_BROKER_FRAME_BYTES: usize = 4 * 1024 * 1024;
pub const MAX_UNIX_SOCK_PATH_BYTES: usize = 98;

#[derive(Debug, Error)]
pub enum ContextLoomError {
    #[error("config error: {0}")]
    Config(String),
    #[error("store error: {0}")]
    Store(String),
    #[error("broker error: {0}")]
    Broker(String),
    #[error("no_session")]
    NoSession,
    #[error("source error: {0}")]
    Source(String),
    #[error("timeout: {0}")]
    Timeout(String),
    #[error("invalid input: {0}")]
    InvalidInput(String),
    #[error("unsupported: {0}")]
    Unsupported(String),
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
}

pub type Result<T> = std::result::Result<T, ContextLoomError>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum OnUnknown {
    #[default]
    Ask,
    Deny,
    Allow,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ClaimState {
    Fresh,
    Stale,
    Suspect,
    Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ObserveStatus {
    Ok,
    Changed,
    Retry,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SourceKind {
    File,
    Postgres,
}

impl SourceKind {
    pub fn as_str(self) -> &'static str {
        match self {
            SourceKind::File => "file",
            SourceKind::Postgres => "postgres",
        }
    }

    pub fn parse(s: &str) -> Result<Self> {
        match s {
            "file" => Ok(SourceKind::File),
            "postgres" => Ok(SourceKind::Postgres),
            other => Err(ContextLoomError::Store(format!("unknown source kind: {other}"))),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum StateMode {
    Recall,
    Gate,
    Sources,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct LimitsConfig {
    pub claim_text_max_chars: usize,
    pub max_basis: usize,
    pub max_claims: usize,
    pub max_session_claims: usize,
    pub max_rows: usize,
    pub max_file_bytes: u64,
    pub claim_ttl_s: i64,
    pub session_ttl_s: i64,
    pub prune_batch: usize,
    pub source_timeout_ms: u64,
    pub gate_timeout_ms: u64,
    pub parallel_checks: usize,
    pub broker_idle_timeout_s: u64,
}

impl Default for LimitsConfig {
    fn default() -> Self {
        Self {
            claim_text_max_chars: DEFAULT_CLAIM_TEXT_MAX_CHARS,
            max_basis: DEFAULT_MAX_BASIS,
            max_claims: DEFAULT_MAX_CLAIMS,
            max_session_claims: DEFAULT_MAX_SESSION_CLAIMS,
            max_rows: DEFAULT_MAX_ROWS,
            max_file_bytes: DEFAULT_MAX_FILE_BYTES,
            claim_ttl_s: DEFAULT_CLAIM_TTL_S,
            session_ttl_s: DEFAULT_SESSION_TTL_S,
            prune_batch: DEFAULT_PRUNE_BATCH,
            source_timeout_ms: DEFAULT_SOURCE_TIMEOUT_MS,
            gate_timeout_ms: DEFAULT_GATE_TIMEOUT_MS,
            parallel_checks: DEFAULT_PARALLEL_CHECKS,
            broker_idle_timeout_s: DEFAULT_BROKER_IDLE_TIMEOUT_S,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum ClaimResult {
    Ok { claim_id: String },
    Exists { claim_id: String },
    Error { reason: String },
}

impl ClaimResult {
    pub fn is_ok(&self) -> bool {
        matches!(self, ClaimResult::Ok { .. })
    }

    pub fn is_exists(&self) -> bool {
        matches!(self, ClaimResult::Exists { .. })
    }

    pub fn error_reason(&self) -> Option<&str> {
        match self {
            ClaimResult::Error { reason } => Some(reason.as_str()),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StateEntry {
    pub id: String,
    pub state: ClaimState,
    pub changed: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "data", rename_all = "snake_case")]
pub enum StateOutcome {
    NoSession,
    Sources(Vec<String>),
    Claims(Vec<StateEntry>),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceMeta {
    pub node_id: String,
    pub kind: SourceKind,
    pub source_name: Option<String>,
    pub locator_json: String,
    pub display_name: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BasisItem {
    pub node_id: String,
    pub fingerprint: String,
    pub declared: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClaimRecord {
    pub claim_id: String,
    pub claim_text: String,
    pub author: String,
    pub tool: String,
    pub session_id: String,
    pub deps: Vec<String>,
    pub basis: Vec<BasisItem>,
    pub created_at: i64,
    pub expires_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecallMatch {
    pub claim: ClaimRecord,
    pub state: ClaimState,
    pub changed: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionRecord {
    pub session_id: String,
    pub tool: String,
    pub cwd: String,
    pub expires_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EventRecord {
    pub event_seq: i64,
    pub ev: String,
    pub node_id: String,
    pub detail: Option<String>,
    pub created_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WhyBasisEntry {
    pub node_id: String,
    pub declared: bool,
    pub expected_fingerprint: String,
    pub current_fingerprint: Option<String>,
    pub updated_at: Option<i64>,
    pub source: Option<SourceMeta>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WhyReport {
    pub claim: ClaimRecord,
    pub state: ClaimState,
    pub changed: Vec<String>,
    pub basis: Vec<WhyBasisEntry>,
    pub events: Vec<EventRecord>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceStats {
    pub db_version: String,
    pub active_claims: usize,
    pub total_claims: usize,
    pub sources: usize,
    pub active_sessions: usize,
    pub events: usize,
    pub components: usize,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClaimBadgeCounts {
    pub claim_count: usize,
    pub fresh: usize,
    pub stale: usize,
    pub suspect: usize,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ComponentSearchHit {
    pub component_id: String,
    pub file_path: String,
    pub file_sha256: String,
    pub kind: String,
    pub symbol_name: String,
    pub signature: String,
    pub imports: Vec<String>,
    pub summary: String,
    pub line_start: i32,
    pub line_end: i32,
    pub score: f64,
    pub claims: ClaimBadgeCounts,
}

pub fn now_epoch_s() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

pub fn generate_claim_id() -> Result<String> {
    let mut bytes = [0u8; 16];
    getrandom::fill(&mut bytes)
        .map_err(|e| ContextLoomError::InvalidInput(format!("getrandom failed: {e}")))?;
    Ok(hex::encode(bytes))
}

pub fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    hex::encode(digest.as_slice())
}

pub fn source_node_id(canonical_locator_json: &str) -> String {
    let digest = sha256_hex(canonical_locator_json.as_bytes());
    format!("s:{}", &digest[..32])
}

pub fn normalize_claim_id(id: &str) -> &str {
    id.strip_prefix("c:").unwrap_or(id)
}

pub fn claim_node_id(claim_id: &str) -> String {
    format!("c:{}", normalize_claim_id(claim_id))
}

pub fn strip_control_chars(s: &str) -> String {
    s.chars().filter(|c| !c.is_control()).collect()
}

pub fn is_safe_hook_path(path: &str) -> bool {
    !path.is_empty()
        && path.len() <= 200
        && path
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'/' | b'@' | b'+' | b'-'))
}
