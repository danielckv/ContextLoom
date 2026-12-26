use regex::Regex;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

use crate::types::{
    DEFAULT_EMBEDDER_NAME, DEFAULT_EMBED_DIM, ContextLoomError, LimitsConfig, OnUnknown, Result,
};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub workspace: String,
    #[serde(default)]
    pub gate: GateConfig,
    #[serde(default)]
    pub limits: LimitsConfig,
    #[serde(default)]
    pub source: BTreeMap<String, SourceConfig>,
    #[serde(default)]
    pub files: FilesConfig,
    #[serde(default)]
    pub index: IndexConfig,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct GateConfig {
    pub on_unknown: OnUnknown,
    pub guard: GuardPatterns,
    pub guard_command: GuardPatterns,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct GuardPatterns {
    pub any: Vec<String>,
    pub claude: Vec<String>,
    pub agy: Vec<String>,
    pub omp: Vec<String>,
}

impl GuardPatterns {
    pub fn patterns_for(&self, tool: &str) -> &[String] {
        match tool {
            "claude" => &self.claude,
            "agy" => &self.agy,
            "omp" => &self.omp,
            "any" => &self.any,
            _ => &[],
        }
    }

    pub fn all_patterns_for(&self, tool: &str) -> Vec<&str> {
        let mut out: Vec<&str> = self.any.iter().map(String::as_str).collect();
        out.extend(self.patterns_for(tool).iter().map(String::as_str));
        out
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase", deny_unknown_fields)]
pub enum SourceConfig {
    Postgres(PostgresSourceConfig),
    File(FileSourceConfig),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PostgresSourceConfig {
    pub dsn_env: String,
    pub query: String,
    #[serde(default)]
    pub params: BTreeMap<String, ParamType>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileSourceConfig {
    pub path: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ParamType {
    Int,
    Float,
    Bool,
    #[serde(alias = "string", alias = "text")]
    Str,
    Uuid,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct FilesConfig {
    pub allow_gitignored: bool,
    pub allow_paths: Vec<String>,
    pub deny_paths: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct IndexConfig {
    pub enabled: bool,
    pub dim: usize,
    pub exclude: Vec<String>,
    pub embedder: EmbedderConfig,
}

impl Default for IndexConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            dim: DEFAULT_EMBED_DIM,
            exclude: Vec::new(),
            embedder: EmbedderConfig::default(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct EmbedderConfig {
    pub kind: String,
    pub endpoint: Option<String>,
    pub model: Option<String>,
    pub api_key_env: Option<String>,
    pub timeout_ms: u64,
    pub fallback_to_builtin: bool,
}

impl Default for EmbedderConfig {
    fn default() -> Self {
        Self {
            kind: DEFAULT_EMBEDDER_NAME.to_string(),
            endpoint: None,
            model: None,
            api_key_env: None,
            timeout_ms: 2000,
            fallback_to_builtin: true,
        }
    }
}

impl Config {
    pub fn from_file(path: &Path) -> Result<Self> {
        let raw = fs::read_to_string(path).map_err(|e| {
            ContextLoomError::Config(format!("failed to read {}: {e}", path.display()))
        })?;
        Self::from_toml_str(&raw)
    }

    pub fn from_toml_str(raw: &str) -> Result<Self> {
        let cfg: Self = toml::from_str(raw)
            .map_err(|e| ContextLoomError::Config(format!("invalid contextloom.toml: {e}")))?;
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn discover(start_dir: &Path) -> Result<Option<(PathBuf, Self)>> {
        let mut cur = Some(start_dir);
        while let Some(dir) = cur {
            let candidate = dir.join("contextloom.toml");
            if candidate.is_file() {
                let cfg = Self::from_file(&candidate)?;
                return Ok(Some((dir.to_path_buf(), cfg)));
            }
            if dir.join(".git").exists() {
                break;
            }
            cur = dir.parent();
        }
        Ok(None)
    }

    pub fn validate(&self) -> Result<()> {
        if !is_valid_workspace(&self.workspace) {
            return Err(ContextLoomError::Config(format!(
                "invalid workspace {:?}: must match ^[a-z0-9-]{{1,40}}$",
                self.workspace
            )));
        }
        validate_limits(&self.limits)?;
        validate_guard_patterns(&self.gate.guard, "[gate.guard]")?;
        validate_guard_patterns(&self.gate.guard_command, "[gate.guard_command]")?;

        for (name, src) in &self.source {
            if !is_valid_source_name(name) {
                return Err(ContextLoomError::Config(format!(
                    "invalid source name {name:?}: must match ^[a-zA-Z0-9_-]{{1,64}}$"
                )));
            }
            match src {
                SourceConfig::Postgres(pg) => {
                    validate_env_var_name(&pg.dsn_env, &format!("source.{name}.dsn_env"))?;
                    if pg.query.trim().is_empty() {
                        return Err(ContextLoomError::Config(format!(
                            "source.{name}.query must not be empty"
                        )));
                    }
                    let (_, placeholders) = compile_postgres_query(&pg.query).map_err(|e| {
                        ContextLoomError::Config(format!("source.{name}.query: {e}"))
                    })?;
                    let expected: BTreeSet<&str> =
                        placeholders.iter().map(String::as_str).collect();
                    let declared: BTreeSet<&str> = pg.params.keys().map(String::as_str).collect();
                    if expected != declared {
                        return Err(ContextLoomError::Config(format!(
                            "source.{name}: query placeholders {:?} differ from params {:?}",
                            expected, declared
                        )));
                    }
                }
                SourceConfig::File(file) => {
                    if file.path.trim().is_empty() {
                        return Err(ContextLoomError::Config(format!(
                            "source.{name}.path must not be empty"
                        )));
                    }
                }
            }
        }

        if self.index.dim == 0 || self.index.dim > 4096 {
            return Err(ContextLoomError::Config(format!(
                "index.dim must be between 1 and 4096, got {}",
                self.index.dim
            )));
        }

        match self.index.embedder.kind.as_str() {
            "builtin-hash-v1" => {}
            "http" => {
                let endpoint = self.index.embedder.endpoint.as_deref().ok_or_else(|| {
                    ContextLoomError::Config(
                        "index.embedder.endpoint is required when kind = \"http\"".to_string(),
                    )
                })?;
                validate_http_endpoint(endpoint)?;
            }
            other => {
                return Err(ContextLoomError::Config(format!(
                    "unsupported index.embedder.kind {other:?}: expected \"builtin-hash-v1\" or \"http\""
                )));
            }
        }

        if let Some(api_key_env) = self.index.embedder.api_key_env.as_deref() {
            validate_env_var_name(api_key_env, "index.embedder.api_key_env")?;
        }
        if self.index.embedder.timeout_ms == 0 {
            return Err(ContextLoomError::Config(
                "index.embedder.timeout_ms must be > 0".to_string(),
            ));
        }

        Ok(())
    }

    pub fn compile_tool_guard_regexes(&self, client: &str) -> Result<Vec<Regex>> {
        self.gate
            .guard
            .all_patterns_for(client)
            .into_iter()
            .map(|p| {
                Regex::new(&format!("^(?:{p})$"))
                    .map_err(|e| ContextLoomError::Config(format!("invalid guard regex {p:?}: {e}")))
            })
            .collect()
    }

    pub fn compile_command_guard_regexes(&self, client: &str) -> Result<Vec<Regex>> {
        self.gate
            .guard_command
            .all_patterns_for(client)
            .into_iter()
            .map(|p| {
                Regex::new(p).map_err(|e| {
                    ContextLoomError::Config(format!("invalid guard_command regex {p:?}: {e}"))
                })
            })
            .collect()
    }
}

pub fn is_valid_workspace(ws: &str) -> bool {
    !ws.is_empty()
        && ws.len() <= 40
        && ws
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

fn is_valid_source_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 64
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

pub fn validate_env_var_name(value: &str, field: &str) -> Result<()> {
    let mut bytes = value.bytes();
    let Some(first) = bytes.next() else {
        return Err(ContextLoomError::Config(format!(
            "{field} must not be empty"
        )));
    };
    let valid_first = first.is_ascii_alphabetic() || first == b'_';
    let valid_rest = bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_');
    if !valid_first || !valid_rest || value.len() > 128 {
        return Err(ContextLoomError::Config(format!(
            "{field} must be an environment variable name (never a URL or credential), got {value:?}"
        )));
    }
    Ok(())
}

fn validate_http_endpoint(endpoint: &str) -> Result<()> {
    let rest = endpoint
        .strip_prefix("http://")
        .or_else(|| endpoint.strip_prefix("https://"))
        .ok_or_else(|| {
            ContextLoomError::Config(format!(
                "index.embedder.endpoint must start with http:// or https://, got {endpoint:?}"
            ))
        })?;
    let authority = rest.split('/').next().unwrap_or("");
    if authority.is_empty() || authority.contains('@') {
        return Err(ContextLoomError::Config(
            "index.embedder.endpoint must have a host and must not embed credentials".to_string(),
        ));
    }
    Ok(())
}

fn validate_limits(limits: &LimitsConfig) -> Result<()> {
    let checks = [
        ("claim_text_max_chars", limits.claim_text_max_chars as u64),
        ("max_basis", limits.max_basis as u64),
        ("max_claims", limits.max_claims as u64),
        ("max_session_claims", limits.max_session_claims as u64),
        ("max_rows", limits.max_rows as u64),
        ("max_file_bytes", limits.max_file_bytes),
        ("claim_ttl_s", limits.claim_ttl_s.max(0) as u64),
        ("session_ttl_s", limits.session_ttl_s.max(0) as u64),
        ("prune_batch", limits.prune_batch as u64),
        ("source_timeout_ms", limits.source_timeout_ms),
        ("gate_timeout_ms", limits.gate_timeout_ms),
        ("parallel_checks", limits.parallel_checks as u64),
        ("broker_idle_timeout_s", limits.broker_idle_timeout_s),
    ];
    for (name, val) in checks {
        if val == 0 {
            return Err(ContextLoomError::Config(format!(
                "limits.{name} must be > 0"
            )));
        }
    }
    if limits.claim_ttl_s <= 0 {
        return Err(ContextLoomError::Config(
            "limits.claim_ttl_s must be > 0".to_string(),
        ));
    }
    if limits.session_ttl_s <= 0 {
        return Err(ContextLoomError::Config(
            "limits.session_ttl_s must be > 0".to_string(),
        ));
    }
    Ok(())
}

fn validate_guard_patterns(patterns: &GuardPatterns, section: &str) -> Result<()> {
    for (key, list) in [
        ("any", &patterns.any),
        ("claude", &patterns.claude),
        ("agy", &patterns.agy),
        ("omp", &patterns.omp),
    ] {
        for pat in list {
            Regex::new(pat).map_err(|e| {
                ContextLoomError::Config(format!("{section}.{key} invalid regex {pat:?}: {e}"))
            })?;
        }
    }
    Ok(())
}

/// Parses a `%(name)s` Postgres query template, validates against `%s` and invalid `%` tokens,
/// ignores escaped `%%` (turning it into `%` in the compiled SQL), and returns the `$1, $2...`
/// SQL string along with ordered parameter names.
pub fn compile_postgres_query(query: &str) -> Result<(String, Vec<String>)> {
    let bytes = query.as_bytes();
    let mut out = String::with_capacity(query.len());
    let mut param_order: Vec<String> = Vec::new();
    let mut param_index: BTreeMap<String, usize> = BTreeMap::new();
    let mut i = 0;

    while i < bytes.len() {
        if bytes[i] == b'%' {
            if i + 1 >= bytes.len() {
                return Err(ContextLoomError::Config(
                    "trailing '%' in query template".to_string(),
                ));
            }
            if bytes[i + 1] == b'%' {
                out.push('%');
                i += 2;
                continue;
            }
            if bytes[i + 1] == b'(' {
                let start = i + 2;
                let Some(close_rel) = bytes[start..].iter().position(|&b| b == b')') else {
                    return Err(ContextLoomError::Config(
                        "unclosed '%(' placeholder in query template".to_string(),
                    ));
                };
                let end = start + close_rel;
                if end + 1 >= bytes.len() || bytes[end + 1] != b's' {
                    return Err(ContextLoomError::Config(
                        "placeholder must end with ')s' in query template".to_string(),
                    ));
                }
                let name = &query[start..end];
                if !is_valid_param_name(name) {
                    return Err(ContextLoomError::Config(format!(
                        "invalid placeholder name {name:?} in query template"
                    )));
                }
                let idx = if let Some(&existing) = param_index.get(name) {
                    existing
                } else {
                    let next = param_order.len() + 1;
                    param_order.push(name.to_string());
                    param_index.insert(name.to_string(), next);
                    next
                };
                out.push('$');
                out.push_str(&idx.to_string());
                i = end + 2;
                continue;
            }
            let snippet = &query[i..(i + 2).min(query.len())];
            return Err(ContextLoomError::Config(format!(
                "positional or unsupported placeholder {snippet:?}; use %(name)s or %%"
            )));
        }
        let ch = query[i..].chars().next().ok_or_else(|| {
            ContextLoomError::Config("invalid UTF-8 boundary in query".to_string())
        })?;
        out.push(ch);
        i += ch.len_utf8();
    }

    Ok((out, param_order))
}

fn is_valid_param_name(name: &str) -> bool {
    let mut bytes = name.bytes();
    let Some(first) = bytes.next() else {
        return false;
    };
    (first.is_ascii_alphabetic() || first == b'_')
        && bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_')
}
