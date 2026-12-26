use postgres::types::{FromSql, IsNull, Kind, ToSql, Type, to_sql_checked};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use std::collections::BTreeMap;
use std::env;
use std::error::Error as StdError;
use std::fs::{self, File};
use std::io::{BufReader, Read};
use std::path::{Component, Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;
use tokio::runtime::Builder as RuntimeBuilder;
use tokio_postgres::config::{Config as PgConfig, Host, SslMode};
use tokio_postgres::{NoTls, Row, Statement};
use tokio_postgres_rustls::MakeRustlsConnect;

use crate::config::{
    Config, FilesConfig, ParamType, PostgresSourceConfig, SourceConfig, compile_postgres_query,
};
use crate::types::{
    ContextLoomError, LimitsConfig, Result, SourceKind, SourceMeta, sha256_hex, source_node_id,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FileRejection {
    InvalidPath(String),
    OutsideRepo(String),
    SymlinkEscape(String),
    SecretFile(String),
    DeniedPath(String),
    Gitignored(String),
    NotRegularFile(String),
    TooLarge(String),
}

impl FileRejection {
    pub fn reason_code(&self) -> &'static str {
        match self {
            FileRejection::InvalidPath(_) => "invalid_path",
            FileRejection::OutsideRepo(_) => "outside_repo",
            FileRejection::SymlinkEscape(_) => "symlink_escape",
            FileRejection::SecretFile(_) => "secret_file",
            FileRejection::DeniedPath(_) => "denied_path",
            FileRejection::Gitignored(_) => "gitignored",
            FileRejection::NotRegularFile(_) => "not_regular_file",
            FileRejection::TooLarge(_) => "file_too_large",
        }
    }

    pub fn message(&self) -> &str {
        match self {
            FileRejection::InvalidPath(m)
            | FileRejection::OutsideRepo(m)
            | FileRejection::SymlinkEscape(m)
            | FileRejection::SecretFile(m)
            | FileRejection::DeniedPath(m)
            | FileRejection::Gitignored(m)
            | FileRejection::NotRegularFile(m)
            | FileRejection::TooLarge(m) => m.as_str(),
        }
    }
}

#[derive(Debug)]
pub enum FileCheckError {
    Rejected(FileRejection),
    Io(std::io::Error),
}

impl From<std::io::Error> for FileCheckError {
    fn from(err: std::io::Error) -> Self {
        FileCheckError::Io(err)
    }
}

impl From<FileCheckError> for ContextLoomError {
    fn from(err: FileCheckError) -> Self {
        match err {
            FileCheckError::Rejected(rej) => {
                ContextLoomError::Source(format!("{}: {}", rej.reason_code(), rej.message()))
            }
            FileCheckError::Io(e) => ContextLoomError::Source(format!("file io error: {e}")),
        }
    }
}

#[derive(Debug, Clone)]
pub struct FileFingerprint {
    pub node_id: String,
    pub locator_json: String,
    pub repo_rel_path: String,
    pub fingerprint: String,
    pub value: Option<Value>,
    pub byte_len: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum TypedParamValue {
    Int(i64),
    Float(f64),
    Bool(bool),
    Str(String),
}

impl TypedParamValue {
    pub fn to_json_value(&self) -> Value {
        match self {
            TypedParamValue::Int(v) => json!(v),
            TypedParamValue::Float(v) => serde_json::Number::from_f64(*v)
                .map(Value::Number)
                .unwrap_or(Value::Null),
            TypedParamValue::Bool(v) => Value::Bool(*v),
            TypedParamValue::Str(v) => Value::String(v.clone()),
        }
    }
}

#[derive(Debug, Clone)]
struct BoundSqlParam {
    kind: ParamType,
    value: TypedParamValue,
    uuid_bytes: Option<[u8; 16]>,
}

impl BoundSqlParam {
    fn new(kind: ParamType, value: TypedParamValue) -> Result<Self> {
        let uuid_bytes = if kind == ParamType::Uuid {
            match &value {
                TypedParamValue::Str(s) => Some(parse_uuid_bytes(s)?),
                _ => {
                    return Err(ContextLoomError::InvalidInput(
                        "uuid parameter must be a string".to_string(),
                    ));
                }
            }
        } else {
            None
        };
        Ok(Self {
            kind,
            value,
            uuid_bytes,
        })
    }
}

impl ToSql for BoundSqlParam {
    fn to_sql(
        &self,
        ty: &Type,
        out: &mut postgres::types::private::BytesMut,
    ) -> std::result::Result<IsNull, Box<dyn StdError + Sync + Send>> {
        match (&self.kind, &self.value) {
            (ParamType::Int, TypedParamValue::Int(v)) => match *ty {
                Type::INT2 => {
                    let narrowed = i16::try_from(*v)
                        .map_err(|_| format!("integer {v} out of range for INT2"))?;
                    narrowed.to_sql(ty, out)
                }
                Type::INT4 => {
                    let narrowed = i32::try_from(*v)
                        .map_err(|_| format!("integer {v} out of range for INT4"))?;
                    narrowed.to_sql(ty, out)
                }
                Type::INT8 | Type::UNKNOWN => v.to_sql(&Type::INT8, out),
                Type::FLOAT4 => (*v as f32).to_sql(ty, out),
                Type::FLOAT8 => (*v as f64).to_sql(ty, out),
                Type::NUMERIC => encode_numeric_str(&v.to_string(), out).map(|_| IsNull::No),
                Type::TEXT | Type::VARCHAR => v.to_string().to_sql(ty, out),
                _ => Err(format!("cannot bind int parameter to postgres type {}", ty.name()).into()),
            },
            (ParamType::Float, TypedParamValue::Float(v)) => match *ty {
                Type::FLOAT4 => (*v as f32).to_sql(ty, out),
                Type::FLOAT8 | Type::UNKNOWN => v.to_sql(&Type::FLOAT8, out),
                Type::NUMERIC => encode_numeric_str(&v.to_string(), out).map(|_| IsNull::No),
                Type::TEXT | Type::VARCHAR => v.to_string().to_sql(ty, out),
                _ => {
                    Err(format!("cannot bind float parameter to postgres type {}", ty.name()).into())
                }
            },
            (ParamType::Bool, TypedParamValue::Bool(v)) => match *ty {
                Type::BOOL | Type::UNKNOWN => v.to_sql(&Type::BOOL, out),
                Type::TEXT | Type::VARCHAR => v.to_string().to_sql(ty, out),
                _ => {
                    Err(format!("cannot bind bool parameter to postgres type {}", ty.name()).into())
                }
            },
            (ParamType::Str, TypedParamValue::Str(s)) => {
                out.extend_from_slice(s.as_bytes());
                Ok(IsNull::No)
            }
            (ParamType::Uuid, TypedParamValue::Str(s)) => match *ty {
                Type::UUID => {
                    let bytes = self
                        .uuid_bytes
                        .ok_or_else(|| "missing parsed uuid bytes".to_string())?;
                    out.extend_from_slice(&bytes);
                    Ok(IsNull::No)
                }
                Type::TEXT | Type::VARCHAR | Type::UNKNOWN => {
                    out.extend_from_slice(s.as_bytes());
                    Ok(IsNull::No)
                }
                _ => {
                    Err(format!("cannot bind uuid parameter to postgres type {}", ty.name()).into())
                }
            },
            _ => Err("parameter type mismatch".into()),
        }
    }

    fn accepts(ty: &Type) -> bool {
        matches!(
            *ty,
            Type::INT2
                | Type::INT4
                | Type::INT8
                | Type::FLOAT4
                | Type::FLOAT8
                | Type::NUMERIC
                | Type::BOOL
                | Type::TEXT
                | Type::VARCHAR
                | Type::BPCHAR
                | Type::NAME
                | Type::UUID
                | Type::UNKNOWN
        ) || matches!(ty.kind(), Kind::Enum(_) | Kind::Domain(_))
    }

    to_sql_checked!();
}

#[derive(Debug, Clone)]
pub struct PostgresResult {
    pub node_id: String,
    pub locator_json: String,
    pub display_name: String,
    pub fingerprint: String,
    pub rows: Vec<Value>,
}

#[derive(Debug, Clone)]
pub struct SourceReadOutput {
    pub meta: SourceMeta,
    pub fingerprint: String,
    pub rows: Option<Vec<Value>>,
    pub value: Value,
}

#[derive(Debug, Clone)]
pub enum CheckFailure {
    SourceError { code: &'static str, detail: String },
}

impl CheckFailure {
    pub fn code(&self) -> &'static str {
        match self {
            CheckFailure::SourceError { code, .. } => code,
        }
    }
}

pub fn canonical_file_locator(repo_rel_posix: &str) -> String {
    json!({
        "kind": "file",
        "path": repo_rel_posix,
    })
    .to_string()
}

pub fn canonical_pg_locator(
    source_name: &str,
    params: &BTreeMap<String, TypedParamValue>,
) -> String {
    let mut param_map = Map::new();
    for (k, v) in params {
        param_map.insert(k.clone(), v.to_json_value());
    }
    json!({
        "kind": "postgres",
        "params": Value::Object(param_map),
        "source": source_name,
    })
    .to_string()
}

pub fn inspect_and_fingerprint_file(
    repo_root: &Path,
    cwd: Option<&Path>,
    raw_path: &str,
    files_cfg: &FilesConfig,
    limits: &LimitsConfig,
    read_contents: bool,
) -> std::result::Result<FileFingerprint, FileCheckError> {
    if raw_path.trim().is_empty() {
        return Err(FileCheckError::Rejected(FileRejection::InvalidPath(
            "empty file path".to_string(),
        )));
    }

    let canon_root = fs::canonicalize(repo_root).map_err(|e| {
        FileCheckError::Rejected(FileRejection::InvalidPath(format!(
            "cannot canonicalize workspace root: {e}"
        )))
    })?;

    let candidate = resolve_candidate_path(&canon_root, cwd, raw_path)?;
    let (resolved, exists) = resolve_inside_repo(&canon_root, &candidate)?;
    let rel_path = to_repo_rel_posix(&canon_root, &resolved)?;

    enforce_file_path_policies(&canon_root, &rel_path, files_cfg)?;

    let locator_json = canonical_file_locator(&rel_path);
    let node_id = source_node_id(&locator_json);

    if !exists {
        return Ok(FileFingerprint {
            node_id,
            locator_json,
            repo_rel_path: rel_path,
            fingerprint: "absent".to_string(),
            value: if read_contents { Some(Value::Null) } else { None },
            byte_len: None,
        });
    }

    let sym_meta = fs::symlink_metadata(&resolved)?;
    if !sym_meta.file_type().is_file() {
        return Err(FileCheckError::Rejected(FileRejection::NotRegularFile(
            format!("{rel_path} is not a regular file"),
        )));
    }
    let meta_len = sym_meta.len();
    if meta_len > limits.max_file_bytes {
        return Err(FileCheckError::Rejected(FileRejection::TooLarge(format!(
            "{rel_path} exceeds max_file_bytes ({meta_len} > {})",
            limits.max_file_bytes
        ))));
    }

    let file = File::open(&resolved)?;
    let mut reader = BufReader::new(file).take(limits.max_file_bytes.saturating_add(1));
    let mut bytes = Vec::with_capacity(meta_len.min(65536) as usize);
    reader.read_to_end(&mut bytes)?;
    if (bytes.len() as u64) > limits.max_file_bytes {
        return Err(FileCheckError::Rejected(FileRejection::TooLarge(format!(
            "{rel_path} exceeds max_file_bytes ({} > {})",
            bytes.len(),
            limits.max_file_bytes
        ))));
    }

    let fp = sha256_hex(&bytes);
    let byte_len = bytes.len() as u64;
    let value = if read_contents {
        match String::from_utf8(bytes) {
            Ok(text) => Some(Value::String(text)),
            Err(_) => Some(json!({
                "binary": true,
                "byte_len": byte_len,
                "sha256": fp,
            })),
        }
    } else {
        None
    };

    Ok(FileFingerprint {
        node_id,
        locator_json,
        repo_rel_path: rel_path,
        fingerprint: fp,
        value,
        byte_len: Some(byte_len),
    })
}

pub fn recheck_file_locator(
    repo_root: &Path,
    locator_json: &str,
    files_cfg: &FilesConfig,
    limits: &LimitsConfig,
) -> std::result::Result<FileFingerprint, FileCheckError> {
    let val: Value = serde_json::from_str(locator_json).map_err(|e| {
        FileCheckError::Rejected(FileRejection::InvalidPath(format!(
            "invalid file locator JSON: {e}"
        )))
    })?;
    let path = val
        .get("path")
        .and_then(Value::as_str)
        .ok_or_else(|| {
            FileCheckError::Rejected(FileRejection::InvalidPath(
                "file locator missing path".to_string(),
            ))
        })?;
    inspect_and_fingerprint_file(repo_root, None, path, files_cfg, limits, false)
}

fn resolve_candidate_path(
    canon_root: &Path,
    cwd: Option<&Path>,
    raw_path: &str,
) -> std::result::Result<PathBuf, FileCheckError> {
    let raw = Path::new(raw_path);
    if raw.is_absolute() {
        return Ok(raw.to_path_buf());
    }
    if let Some(base) = cwd {
        if base.is_absolute() {
            return Ok(base.join(raw));
        }
        return Ok(canon_root.join(base).join(raw));
    }
    Ok(canon_root.join(raw))
}

fn resolve_inside_repo(
    canon_root: &Path,
    candidate: &Path,
) -> std::result::Result<(PathBuf, bool), FileCheckError> {
    match fs::symlink_metadata(candidate) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                if let Ok(resolved) = fs::canonicalize(candidate) {
                    if !resolved.starts_with(canon_root) {
                        return Err(FileCheckError::Rejected(FileRejection::SymlinkEscape(
                            "symlink target escapes repository root".to_string(),
                        )));
                    }
                    if resolved == canon_root {
                        return Err(FileCheckError::Rejected(FileRejection::NotRegularFile(
                            "path resolves to repository root directory".to_string(),
                        )));
                    }
                    return Ok((resolved, true));
                }
                // Dangling symlink: inspect link target to detect escapes cleanly.
                let resolved_dangling = resolve_dangling_symlink(canon_root, candidate)?;
                if !resolved_dangling.starts_with(canon_root) {
                    return Err(FileCheckError::Rejected(FileRejection::SymlinkEscape(
                        "dangling symlink escapes repository root".to_string(),
                    )));
                }
                return Err(FileCheckError::Rejected(FileRejection::NotRegularFile(
                    "dangling symlink is not a regular file".to_string(),
                )));
            }

            let resolved = fs::canonicalize(candidate)?;
            if !resolved.starts_with(canon_root) {
                return Err(FileCheckError::Rejected(FileRejection::OutsideRepo(
                    "path is outside repository root".to_string(),
                )));
            }
            if resolved == canon_root {
                return Err(FileCheckError::Rejected(FileRejection::NotRegularFile(
                    "path resolves to repository root directory".to_string(),
                )));
            }
            Ok((resolved, true))
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            // Find deepest existing ancestor using symlink_metadata so dangling symlinks are caught.
            let mut tail: Vec<std::ffi::OsString> = Vec::new();
            let mut cur = candidate.to_path_buf();
            loop {
                match fs::symlink_metadata(&cur) {
                    Ok(m) => {
                        if m.file_type().is_symlink() && fs::canonicalize(&cur).is_err() {
                            let target = resolve_dangling_symlink(canon_root, &cur)?;
                            if !target.starts_with(canon_root) {
                                return Err(FileCheckError::Rejected(FileRejection::SymlinkEscape(
                                    "ancestor symlink escapes repository root".to_string(),
                                )));
                            }
                            return Err(FileCheckError::Rejected(FileRejection::NotRegularFile(
                                "ancestor is a dangling symlink".to_string(),
                            )));
                        }
                        let canon_anc = fs::canonicalize(&cur)?;
                        if !canon_anc.starts_with(canon_root) {
                            let reason = if has_symlink_inside_repo(canon_root, &cur) {
                                FileRejection::SymlinkEscape(
                                    "ancestor symlink escapes repository root".to_string(),
                                )
                            } else {
                                FileRejection::OutsideRepo(
                                    "path is outside repository root".to_string(),
                                )
                            };
                            return Err(FileCheckError::Rejected(reason));
                        }
                        let mut built = canon_anc;
                        for seg in tail.into_iter().rev() {
                            match seg.to_str() {
                                Some(".") => continue,
                                Some("..") => {
                                    if built == canon_root || !built.pop() {
                                        return Err(FileCheckError::Rejected(
                                            FileRejection::OutsideRepo(
                                                "relative traversal escapes repository root"
                                                    .to_string(),
                                            ),
                                        ));
                                    }
                                }
                                _ => built.push(seg),
                            }
                        }
                        if !built.starts_with(canon_root) || built == canon_root {
                            return Err(FileCheckError::Rejected(FileRejection::OutsideRepo(
                                "missing path resolves outside repository root".to_string(),
                            )));
                        }
                        return Ok((built, false));
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                        let Some(name) = cur.file_name() else {
                            return Err(FileCheckError::Rejected(FileRejection::OutsideRepo(
                                "path has no existing ancestor inside repository root".to_string(),
                            )));
                        };
                        tail.push(name.to_os_string());
                        if !cur.pop() {
                            return Err(FileCheckError::Rejected(FileRejection::OutsideRepo(
                                "path outside repository root".to_string(),
                            )));
                        }
                    }
                    Err(e) => return Err(FileCheckError::Io(e)),
                }
            }
        }
        Err(err) => Err(FileCheckError::Io(err)),
    }
}

fn has_symlink_inside_repo(canon_root: &Path, path: &Path) -> bool {
    let mut check = path.to_path_buf();
    while check.starts_with(canon_root) && check != canon_root {
        if fs::symlink_metadata(&check)
            .map(|m| m.file_type().is_symlink())
            .unwrap_or(false)
        {
            return true;
        }
        if !check.pop() {
            break;
        }
    }
    false
}

fn resolve_dangling_symlink(
    canon_root: &Path,
    link_path: &Path,
) -> std::result::Result<PathBuf, FileCheckError> {
    let mut cur = link_path.to_path_buf();
    for _ in 0..40 {
        let target = fs::read_link(&cur)?;
        let base = cur.parent().unwrap_or(canon_root);
        let joined = if target.is_absolute() {
            target
        } else {
            let canon_base = fs::canonicalize(base).unwrap_or_else(|_| base.to_path_buf());
            canon_base.join(target)
        };
        let normalized = canonicalize_prefix_lexical(&joined);
        match fs::symlink_metadata(&normalized) {
            Ok(m) if m.file_type().is_symlink() => {
                cur = normalized;
            }
            Ok(_) => {
                return Ok(fs::canonicalize(&normalized).unwrap_or(normalized));
            }
            Err(_) => {
                return Ok(normalized);
            }
        }
    }
    Err(FileCheckError::Rejected(FileRejection::SymlinkEscape(
        "symlink loop exceeded depth limit".to_string(),
    )))
}

fn canonicalize_prefix_lexical(path: &Path) -> PathBuf {
    let mut tail: Vec<std::ffi::OsString> = Vec::new();
    let mut cur = path.to_path_buf();
    loop {
        if let Ok(canon) = fs::canonicalize(&cur) {
            let mut out = canon;
            for seg in tail.into_iter().rev() {
                match seg.to_str() {
                    Some(".") => continue,
                    Some("..") => {
                        out.pop();
                    }
                    _ => out.push(seg),
                }
            }
            return out;
        }
        let Some(name) = cur.file_name() else {
            return normalize_lexical(path);
        };
        tail.push(name.to_os_string());
        if !cur.pop() {
            return normalize_lexical(path);
        }
    }
}

fn normalize_lexical(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for comp in path.components() {
        match comp {
            Component::Prefix(p) => out.push(p.as_os_str()),
            Component::RootDir => out.push(Component::RootDir.as_os_str()),
            Component::CurDir => {}
            Component::ParentDir => {
                out.pop();
            }
            Component::Normal(s) => out.push(s),
        }
    }
    out
}

fn to_repo_rel_posix(canon_root: &Path, resolved: &Path) -> std::result::Result<String, FileCheckError> {
    let rel = resolved.strip_prefix(canon_root).map_err(|_| {
        FileCheckError::Rejected(FileRejection::OutsideRepo(
            "path is outside repository root".to_string(),
        ))
    })?;
    let mut parts = Vec::new();
    for comp in rel.components() {
        match comp {
            Component::Normal(os) => {
                let s = os.to_str().ok_or_else(|| {
                    FileCheckError::Rejected(FileRejection::InvalidPath(
                        "non-UTF-8 path segment".to_string(),
                    ))
                })?;
                parts.push(s);
            }
            _ => {
                return Err(FileCheckError::Rejected(FileRejection::InvalidPath(
                    "invalid path component".to_string(),
                )));
            }
        }
    }
    if parts.is_empty() {
        return Err(FileCheckError::Rejected(FileRejection::NotRegularFile(
            "empty relative path".to_string(),
        )));
    }
    Ok(parts.join("/"))
}

fn enforce_file_path_policies(
    canon_root: &Path,
    rel_path: &str,
    files_cfg: &FilesConfig,
) -> std::result::Result<(), FileCheckError> {
    for segment in rel_path.split('/') {
        let lower = segment.to_ascii_lowercase();
        if segment == ".git" || segment == ".contextloom" {
            return Err(FileCheckError::Rejected(FileRejection::DeniedPath(
                "internal repository metadata directory is excluded".to_string(),
            )));
        }
        if lower.starts_with(".env") {
            return Err(FileCheckError::Rejected(FileRejection::SecretFile(
                "dotenv file is excluded".to_string(),
            )));
        }
    }
    if let Some(filename) = rel_path.rsplit('/').next() {
        let lower = filename.to_ascii_lowercase();
        if lower.ends_with(".pem") || lower.ends_with(".key") {
            return Err(FileCheckError::Rejected(FileRejection::SecretFile(
                "key or certificate file is excluded".to_string(),
            )));
        }
    }

    if files_cfg
        .deny_paths
        .iter()
        .any(|pat| glob_match(pat, rel_path))
    {
        return Err(FileCheckError::Rejected(FileRejection::DeniedPath(
            "path matches files.deny_paths".to_string(),
        )));
    }

    let explicitly_allowed = files_cfg.allow_gitignored
        || files_cfg
            .allow_paths
            .iter()
            .any(|pat| glob_match(pat, rel_path));
    if !explicitly_allowed && is_gitignored(canon_root, rel_path) {
        return Err(FileCheckError::Rejected(FileRejection::Gitignored(
            "file is ignored by git".to_string(),
        )));
    }

    Ok(())
}

fn is_gitignored(canon_root: &Path, rel_path: &str) -> bool {
    if canon_root.join(".git").exists() {
        let out = Command::new("git")
            .arg("-C")
            .arg(canon_root)
            .arg("check-ignore")
            .arg("-q")
            .arg("--")
            .arg(rel_path)
            .output();
        if let Ok(o) = out {
            match o.status.code() {
                Some(0) => return true,
                Some(1) => return false,
                _ => {}
            }
        }
    }

    // Fallback for workspaces with a .gitignore file and no .git directory.
    let gitignore_path = canon_root.join(".gitignore");
    let Ok(raw) = fs::read_to_string(gitignore_path) else {
        return false;
    };
    let mut ignored = false;
    for line in raw.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let (negated, pat_raw) = if let Some(rest) = trimmed.strip_prefix('!') {
            (true, rest.trim())
        } else {
            (false, trimmed)
        };
        if pat_raw.is_empty() {
            continue;
        }
        if gitignore_rule_matches(pat_raw, rel_path) {
            ignored = !negated;
        }
    }
    ignored
}

fn gitignore_rule_matches(rule: &str, rel_path: &str) -> bool {
    let dir_only = rule.ends_with('/');
    let trimmed = rule.trim_end_matches('/');
    let anchored = trimmed.starts_with('/');
    let pat = trimmed.trim_start_matches('/');
    if pat.is_empty() {
        return false;
    }

    if dir_only {
        let mut prefix = String::new();
        for seg in rel_path.split('/').take(rel_path.split('/').count().saturating_sub(1)) {
            if !prefix.is_empty() {
                prefix.push('/');
            }
            prefix.push_str(seg);
            if anchored {
                if glob_match(pat, &prefix) {
                    return true;
                }
            } else if !pat.contains('/') {
                if glob_match(pat, seg) {
                    return true;
                }
            } else if glob_match(pat, &prefix) {
                return true;
            }
        }
        return false;
    }

    if anchored || pat.contains('/') {
        glob_match(pat, rel_path)
    } else {
        let filename = rel_path.rsplit('/').next().unwrap_or(rel_path);
        glob_match(pat, filename) || glob_match(pat, rel_path)
    }
}

pub fn glob_match(pattern: &str, text: &str) -> bool {
    let pat_parts: Vec<&str> = pattern.split('/').filter(|s| !s.is_empty()).collect();
    let txt_parts: Vec<&str> = text.split('/').filter(|s| !s.is_empty()).collect();
    glob_match_segments(&pat_parts, &txt_parts)
}

fn glob_match_segments(pat: &[&str], txt: &[&str]) -> bool {
    if pat.is_empty() {
        return txt.is_empty();
    }
    if pat[0] == "**" {
        if glob_match_segments(&pat[1..], txt) {
            return true;
        }
        if !txt.is_empty() && glob_match_segments(pat, &txt[1..]) {
            return true;
        }
        return false;
    }
    if txt.is_empty() {
        return false;
    }
    glob_match_component(pat[0].as_bytes(), txt[0].as_bytes())
        && glob_match_segments(&pat[1..], &txt[1..])
}

fn glob_match_component(pat: &[u8], txt: &[u8]) -> bool {
    let (mut pi, mut ti) = (0, 0);
    let (mut star_p, mut star_t) = (None, 0);
    while ti < txt.len() {
        if pi < pat.len() && (pat[pi] == b'?' || pat[pi] == txt[ti]) {
            pi += 1;
            ti += 1;
        } else if pi < pat.len() && pat[pi] == b'*' {
            star_p = Some(pi);
            star_t = ti;
            pi += 1;
        } else if let Some(sp) = star_p {
            pi = sp + 1;
            star_t += 1;
            ti = star_t;
        } else {
            return false;
        }
    }
    while pi < pat.len() && pat[pi] == b'*' {
        pi += 1;
    }
    pi == pat.len()
}

/// Rejects SQL templates containing non-read-only commands or multi-statement strings.
/// Server-side `BEGIN READ ONLY` remains the authoritative enforcement layer.
pub fn validate_readonly_sql_template(query: &str) -> Result<()> {
    let tokens = tokenize_sql_outside_literals(query);
    if tokens.is_empty() {
        return Err(ContextLoomError::Source(
            "postgres query template is empty".to_string(),
        ));
    }

    let mut non_semi_tokens: Vec<&str> = Vec::new();
    for (idx, tok) in tokens.iter().enumerate() {
        if tok == ";" {
            let has_more = tokens[idx + 1..].iter().any(|t| t != ";");
            if has_more {
                return Err(ContextLoomError::Source(
                    "write/multi-statement template rejected: multiple SQL statements are not allowed"
                        .to_string(),
                ));
            }
        } else {
            non_semi_tokens.push(tok.as_str());
        }
    }

    let Some(first) = non_semi_tokens.first().copied() else {
        return Err(ContextLoomError::Source(
            "postgres query template has no statement".to_string(),
        ));
    };

    let allowed_head = matches!(first, "SELECT" | "WITH" | "VALUES" | "TABLE");
    if !allowed_head {
        return Err(ContextLoomError::Source(format!(
            "write template rejected: query must start with SELECT/WITH/VALUES/TABLE, got {first}"
        )));
    }

    const FORBIDDEN_KEYWORDS: &[&str] = &[
        "INSERT", "UPDATE", "DELETE", "MERGE", "CREATE", "ALTER", "DROP", "TRUNCATE", "GRANT",
        "REVOKE", "COPY", "CALL", "DO", "VACUUM", "LOCK", "REINDEX", "CLUSTER", "COMMENT",
        "BEGIN", "COMMIT", "ROLLBACK", "SAVEPOINT", "PREPARE", "EXECUTE", "DEALLOCATE",
    ];
    for tok in &non_semi_tokens {
        if FORBIDDEN_KEYWORDS.contains(tok) {
            return Err(ContextLoomError::Source(format!(
                "write template rejected: forbidden SQL keyword {tok}"
            )));
        }
    }
    Ok(())
}

fn tokenize_sql_outside_literals(query: &str) -> Vec<String> {
    let bytes = query.as_bytes();
    let mut tokens = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        // Line comment --
        if b == b'-' && i + 1 < bytes.len() && bytes[i + 1] == b'-' {
            i += 2;
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        // Block comment /* ... */
        if b == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'*' {
            i += 2;
            let mut depth = 1usize;
            while i < bytes.len() && depth > 0 {
                if bytes[i] == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'*' {
                    depth += 1;
                    i += 2;
                } else if bytes[i] == b'*' && i + 1 < bytes.len() && bytes[i + 1] == b'/' {
                    depth -= 1;
                    i += 2;
                } else {
                    i += 1;
                }
            }
            continue;
        }
        // Single-quoted string literal
        if b == b'\'' {
            i += 1;
            while i < bytes.len() {
                if bytes[i] == b'\'' {
                    if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                        i += 2;
                    } else {
                        i += 1;
                        break;
                    }
                } else {
                    i += 1;
                }
            }
            continue;
        }
        // Double-quoted identifier
        if b == b'"' {
            i += 1;
            while i < bytes.len() {
                if bytes[i] == b'"' {
                    if i + 1 < bytes.len() && bytes[i + 1] == b'"' {
                        i += 2;
                    } else {
                        i += 1;
                        break;
                    }
                } else {
                    i += 1;
                }
            }
            tokens.push("IDENT".to_string());
            continue;
        }
        // Dollar-quoted literal $tag$...$tag$
        if b == b'$' {
            if let Some(tag_len) = parse_dollar_tag(&bytes[i..]) {
                let tag = &bytes[i..i + tag_len];
                i += tag_len;
                while i < bytes.len() {
                    if bytes[i..].starts_with(tag) {
                        i += tag_len;
                        break;
                    }
                    i += 1;
                }
                continue;
            }
        }
        if b == b';' {
            tokens.push(";".to_string());
            i += 1;
            continue;
        }
        if b.is_ascii_alphabetic() || b == b'_' {
            let start = i;
            i += 1;
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            tokens.push(query[start..i].to_ascii_uppercase());
            continue;
        }
        // Skip opening parens around top-level CTEs/queries
        i += 1;
    }
    tokens
}

fn parse_dollar_tag(bytes: &[u8]) -> Option<usize> {
    if bytes.is_empty() || bytes[0] != b'$' {
        return None;
    }
    let mut i = 1;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'$' {
            return Some(i + 1);
        }
        if !(b.is_ascii_alphanumeric() || b == b'_') {
            return None;
        }
        i += 1;
    }
    None
}

pub fn normalize_pg_params(
    declared: &BTreeMap<String, ParamType>,
    raw_params: Option<&Value>,
) -> Result<BTreeMap<String, TypedParamValue>> {
    let empty = Map::new();
    let obj = match raw_params {
        None | Some(Value::Null) => &empty,
        Some(Value::Object(m)) => m,
        Some(_) => {
            return Err(ContextLoomError::InvalidInput(
                "postgres params must be a JSON object".to_string(),
            ));
        }
    };

    for key in obj.keys() {
        if !declared.contains_key(key) {
            return Err(ContextLoomError::InvalidInput(format!(
                "unexpected parameter {key:?}"
            )));
        }
    }

    let mut out = BTreeMap::new();
    for (name, ptype) in declared {
        let raw_val = obj.get(name).ok_or_else(|| {
            ContextLoomError::InvalidInput(format!("missing required parameter {name:?}"))
        })?;
        let typed = parse_typed_param(*ptype, raw_val, name)?;
        out.insert(name.clone(), typed);
    }
    Ok(out)
}

fn parse_typed_param(ptype: ParamType, val: &Value, name: &str) -> Result<TypedParamValue> {
    match ptype {
        ParamType::Int => {
            let n = val.as_i64().ok_or_else(|| {
                ContextLoomError::InvalidInput(format!("parameter {name:?} must be an integer"))
            })?;
            Ok(TypedParamValue::Int(n))
        }
        ParamType::Float => {
            let f = val.as_f64().ok_or_else(|| {
                ContextLoomError::InvalidInput(format!("parameter {name:?} must be a number"))
            })?;
            if !f.is_finite() {
                return Err(ContextLoomError::InvalidInput(format!(
                    "parameter {name:?} must be finite"
                )));
            }
            let normalized = if f == 0.0 { 0.0 } else { f };
            Ok(TypedParamValue::Float(normalized))
        }
        ParamType::Bool => {
            let b = val.as_bool().ok_or_else(|| {
                ContextLoomError::InvalidInput(format!("parameter {name:?} must be a boolean"))
            })?;
            Ok(TypedParamValue::Bool(b))
        }
        ParamType::Str => {
            let s = val.as_str().ok_or_else(|| {
                ContextLoomError::InvalidInput(format!("parameter {name:?} must be a string"))
            })?;
            Ok(TypedParamValue::Str(s.to_string()))
        }
        ParamType::Uuid => {
            let s = val.as_str().ok_or_else(|| {
                ContextLoomError::InvalidInput(format!("parameter {name:?} must be a UUID string"))
            })?;
            let bytes = parse_uuid_bytes(s)?;
            Ok(TypedParamValue::Str(format_uuid_bytes(&bytes)))
        }
    }
}

fn parse_uuid_bytes(s: &str) -> Result<[u8; 16]> {
    let trimmed = s.trim();
    let hex_only: String = if trimmed.len() == 36 && trimmed.contains('-') {
        let parts: Vec<&str> = trimmed.split('-').collect();
        if parts.len() != 5
            || parts[0].len() != 8
            || parts[1].len() != 4
            || parts[2].len() != 4
            || parts[3].len() != 4
            || parts[4].len() != 12
        {
            return Err(ContextLoomError::InvalidInput(format!(
                "invalid UUID format: {s:?}"
            )));
        }
        parts.concat()
    } else if trimmed.len() == 32 {
        trimmed.to_string()
    } else {
        return Err(ContextLoomError::InvalidInput(format!(
            "invalid UUID length: {s:?}"
        )));
    };

    let decoded = hex::decode(&hex_only)
        .map_err(|_| ContextLoomError::InvalidInput(format!("invalid UUID hex: {s:?}")))?;
    let bytes: [u8; 16] = decoded.try_into().map_err(|_| {
        ContextLoomError::InvalidInput(format!("invalid UUID byte length: {s:?}"))
    })?;
    Ok(bytes)
}

fn format_uuid_bytes(b: &[u8; 16]) -> String {
    format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7], b[8], b[9], b[10], b[11], b[12], b[13],
        b[14], b[15]
    )
}

pub fn query_postgres_source(
    source_name: &str,
    pg_cfg: &PostgresSourceConfig,
    params: &BTreeMap<String, TypedParamValue>,
    max_rows: usize,
    timeout_ms: u64,
) -> Result<PostgresResult> {
    validate_readonly_sql_template(&pg_cfg.query)?;
    let (compiled_sql, param_order) = compile_postgres_query(&pg_cfg.query)?;
    let dsn = env::var(&pg_cfg.dsn_env).map_err(|_| {
        ContextLoomError::Source(format!("missing_env: {} is not set", pg_cfg.dsn_env))
    })?;
    if dsn.trim().is_empty() {
        return Err(ContextLoomError::Source(format!(
            "missing_env: {} is empty",
            pg_cfg.dsn_env
        )));
    }

    let mut bound_params = Vec::with_capacity(param_order.len());
    for pname in &param_order {
        let ptype = pg_cfg.params.get(pname).copied().ok_or_else(|| {
            ContextLoomError::Config(format!("undeclared query parameter {pname:?}"))
        })?;
        let pval = params.get(pname).cloned().ok_or_else(|| {
            ContextLoomError::InvalidInput(format!("missing parameter {pname:?}"))
        })?;
        bound_params.push(BoundSqlParam::new(ptype, pval)?);
    }

    let locator_json = canonical_pg_locator(source_name, params);
    let node_id = source_node_id(&locator_json);
    let display_name = source_name.to_string();

    let rows = execute_pg_readonly(
        &dsn,
        &compiled_sql,
        &bound_params,
        max_rows,
        timeout_ms.max(1),
    )?;

    let mut encoded_rows: Vec<(String, Value)> = Vec::with_capacity(rows.len());
    for row in &rows {
        let val = decode_pg_row(row)?;
        let canon = serde_json::to_string(&val)?;
        encoded_rows.push((canon, val));
    }
    encoded_rows.sort_by(|a, b| a.0.cmp(&b.0));

    let sorted_values: Vec<Value> = encoded_rows.into_iter().map(|(_, v)| v).collect();
    let fingerprint = if sorted_values.is_empty() {
        "absent".to_string()
    } else {
        let canon_array = serde_json::to_string(&sorted_values)?;
        sha256_hex(canon_array.as_bytes())
    };

    Ok(PostgresResult {
        node_id,
        locator_json,
        display_name,
        fingerprint,
        rows: sorted_values,
    })
}

pub fn check_postgres_source_health(
    _source_name: &str,
    pg_cfg: &PostgresSourceConfig,
    timeout_ms: u64,
) -> Result<()> {
    validate_readonly_sql_template(&pg_cfg.query)?;
    let (compiled_sql, _) = compile_postgres_query(&pg_cfg.query)?;
    let dsn = env::var(&pg_cfg.dsn_env).map_err(|_| {
        ContextLoomError::Source(format!("missing_env: {} is not set", pg_cfg.dsn_env))
    })?;
    if dsn.trim().is_empty() {
        return Err(ContextLoomError::Source(format!(
            "missing_env: {} is empty",
            pg_cfg.dsn_env
        )));
    }

    let timeout_dur = Duration::from_millis(timeout_ms.max(1));
    let (mut pg_config, use_tls) = parse_pg_dsn(&dsn, timeout_dur)?;
    let rt = RuntimeBuilder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| ContextLoomError::Source(format!("tokio runtime error: {e}")))?;

    rt.block_on(async move {
        tokio::time::timeout(timeout_dur, async {
            let mut client = connect_tokio_pg(&mut pg_config, use_tls).await?;
            let tx = client
                .build_transaction()
                .read_only(true)
                .start()
                .await
                .map_err(|e| ContextLoomError::Source(format!("postgres begin error: {e}")))?;
            let stmt_sql = format!("SET LOCAL statement_timeout = {}", timeout_ms.max(1));
            tx.batch_execute(&stmt_sql)
                .await
                .map_err(|e| ContextLoomError::Source(format!("postgres timeout setup error: {e}")))?;
            let _stmt: Statement = tx
                .prepare(&compiled_sql)
                .await
                .map_err(|e| ContextLoomError::Source(format!("postgres prepare error: {e}")))?;
            tx.rollback()
                .await
                .map_err(|e| ContextLoomError::Source(format!("postgres rollback error: {e}")))?;
            Ok::<(), ContextLoomError>(())
        })
        .await
        .map_err(|_| ContextLoomError::Timeout(format!("postgres health check timed out after {timeout_ms}ms")))?
    })
}

fn parse_pg_dsn(dsn: &str, connect_timeout: Duration) -> Result<(PgConfig, bool)> {
    // tokio-postgres supports disable/prefer/require; map verify-ca/verify-full to require
    // because MakeRustlsConnect always verifies certificates via webpki/native root stores.
    let normalized_dsn = normalize_sslmode_in_dsn(dsn);
    let mut cfg: PgConfig = normalized_dsn
        .parse()
        .map_err(|e| ContextLoomError::Source(format!("invalid postgres DSN: {e}")))?;
    cfg.connect_timeout(connect_timeout);

    let has_only_unix_hosts = !cfg.get_hosts().is_empty()
        && cfg
            .get_hosts()
            .iter()
            .all(|h| matches!(h, Host::Unix(_)));
    let use_tls = match cfg.get_ssl_mode() {
        SslMode::Disable => false,
        SslMode::Require => true,
        SslMode::Prefer => !has_only_unix_hosts,
        _ => !has_only_unix_hosts,
    };
    Ok((cfg, use_tls))
}

fn normalize_sslmode_in_dsn(dsn: &str) -> String {
    let mut out = dsn.to_string();
    for pat in ["sslmode=verify-full", "sslmode=verify-ca"] {
        if out.contains(pat) {
            out = out.replace(pat, "sslmode=require");
        }
    }
    out
}

fn build_rustls_connector() -> MakeRustlsConnect {
    let mut root_store = rustls::RootCertStore::empty();
    root_store.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    let native = rustls_native_certs::load_native_certs();
    for cert in native.certs {
        let _ = root_store.add(cert);
    }
    #[allow(deprecated)] // rustls 0.23.48+ deprecates ring::default_provider for lack of PQ; Cargo.toml uses ring without aws-lc-rs
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let config = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .expect("ring supports TLS 1.2/1.3")
        .with_root_certificates(root_store)
        .with_no_client_auth();
    MakeRustlsConnect::new(config)
}

async fn connect_tokio_pg(cfg: &mut PgConfig, use_tls: bool) -> Result<tokio_postgres::Client> {
    if use_tls {
        let tls = build_rustls_connector();
        let (client, connection) = cfg
            .connect(tls)
            .await
            .map_err(|e| ContextLoomError::Source(format!("postgres tls connect failed: {e}")))?;
        tokio::spawn(async move {
            let _ = connection.await;
        });
        Ok(client)
    } else {
        let (client, connection) = cfg
            .connect(NoTls)
            .await
            .map_err(|e| ContextLoomError::Source(format!("postgres connect failed: {e}")))?;
        tokio::spawn(async move {
            let _ = connection.await;
        });
        Ok(client)
    }
}

fn execute_pg_readonly(
    dsn: &str,
    compiled_sql: &str,
    bound_params: &[BoundSqlParam],
    max_rows: usize,
    timeout_ms: u64,
) -> Result<Vec<Row>> {
    let timeout_dur = Duration::from_millis(timeout_ms.max(1));
    let (mut pg_config, use_tls) = parse_pg_dsn(dsn, timeout_dur)?;
    let rt = RuntimeBuilder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| ContextLoomError::Source(format!("tokio runtime error: {e}")))?;

    rt.block_on(async move {
        tokio::time::timeout(timeout_dur, async {
            let mut client = connect_tokio_pg(&mut pg_config, use_tls).await?;
            let tx = client
                .build_transaction()
                .read_only(true)
                .start()
                .await
                .map_err(|e| ContextLoomError::Source(format!("postgres begin error: {e}")))?;

            let stmt_sql = format!("SET LOCAL statement_timeout = {}", timeout_ms.max(1));
            tx.batch_execute(&stmt_sql)
                .await
                .map_err(|e| ContextLoomError::Source(format!("postgres timeout setup error: {e}")))?;

            let stmt = tx
                .prepare(compiled_sql)
                .await
                .map_err(|e| ContextLoomError::Source(format!("postgres query error: {e}")))?;

            let refs: Vec<&(dyn ToSql + Sync)> = bound_params
                .iter()
                .map(|p| p as &(dyn ToSql + Sync))
                .collect();
            let portal = tx
                .bind(&stmt, &refs)
                .await
                .map_err(|e| ContextLoomError::Source(format!("postgres bind error: {e}")))?;

            let limit = i32::try_from(max_rows.saturating_add(1)).unwrap_or(i32::MAX);
            let rows = tx
                .query_portal(&portal, limit)
                .await
                .map_err(|e| ContextLoomError::Source(format!("postgres query error: {e}")))?;

            if rows.len() > max_rows {
                let _ = tx.rollback().await;
                return Err(ContextLoomError::Source("too_many_rows".to_string()));
            }

            tx.commit()
                .await
                .map_err(|e| ContextLoomError::Source(format!("postgres commit error: {e}")))?;
            Ok(rows)
        })
        .await
        .map_err(|_| ContextLoomError::Timeout(format!("postgres source timed out after {timeout_ms}ms")))?
    })
}

struct PgJsonCell(Value);

impl<'a> FromSql<'a> for PgJsonCell {
    fn from_sql(
        ty: &Type,
        raw: &'a [u8],
    ) -> std::result::Result<Self, Box<dyn StdError + Sync + Send>> {
        decode_pg_binary(ty, raw).map(PgJsonCell)
    }

    fn from_sql_null(_ty: &Type) -> std::result::Result<Self, Box<dyn StdError + Sync + Send>> {
        Ok(PgJsonCell(Value::Null))
    }

    fn accepts(_ty: &Type) -> bool {
        true
    }
}

fn decode_pg_row(row: &Row) -> Result<Value> {
    let mut map = Map::new();
    for (idx, col) in row.columns().iter().enumerate() {
        let cell: PgJsonCell = row
            .try_get(idx)
            .map_err(|e| ContextLoomError::Source(format!("postgres row decode error: {e}")))?;
        let key = if map.contains_key(col.name()) {
            format!("{}_{idx}", col.name())
        } else {
            col.name().to_string()
        };
        map.insert(key, cell.0);
    }
    Ok(Value::Object(map))
}

fn decode_pg_binary(
    ty: &Type,
    raw: &[u8],
) -> std::result::Result<Value, Box<dyn StdError + Sync + Send>> {
    match *ty {
        Type::BOOL => {
            let b = bool::from_sql(ty, raw)?;
            Ok(Value::Bool(b))
        }
        Type::INT2 => {
            let v = i16::from_sql(ty, raw)?;
            Ok(json!(v))
        }
        Type::INT4 => {
            let v = i32::from_sql(ty, raw)?;
            Ok(json!(v))
        }
        Type::INT8 => {
            let v = i64::from_sql(ty, raw)?;
            Ok(json!(v))
        }
        Type::OID => {
            let v = u32::from_sql(ty, raw)?;
            Ok(json!(v))
        }
        Type::FLOAT4 => {
            let v = f32::from_sql(ty, raw)? as f64;
            Ok(decode_float_value(v))
        }
        Type::FLOAT8 => {
            let v = f64::from_sql(ty, raw)?;
            Ok(decode_float_value(v))
        }
        Type::NUMERIC => Ok(Value::String(decode_pg_numeric(raw)?)),
        Type::DATE => Ok(Value::String(decode_pg_date(raw)?)),
        Type::TIME => Ok(Value::String(decode_pg_time(raw)?)),
        Type::TIMESTAMP => Ok(Value::String(decode_pg_timestamp(raw, false)?)),
        Type::TIMESTAMPTZ => Ok(Value::String(decode_pg_timestamp(raw, true)?)),
        Type::BYTEA => Ok(Value::String(format!("\\x{}", hex::encode(raw)))),
        Type::UUID => {
            if raw.len() != 16 {
                return Err(format!("invalid uuid length {}", raw.len()).into());
            }
            let bytes: [u8; 16] = raw.try_into()?;
            Ok(Value::String(format_uuid_bytes(&bytes)))
        }
        Type::JSON | Type::JSONB => Value::from_sql(ty, raw),
        Type::TEXT | Type::VARCHAR | Type::BPCHAR | Type::NAME | Type::UNKNOWN | Type::XML => {
            let s = std::str::from_utf8(raw)?;
            Ok(Value::String(s.to_string()))
        }
        _ => match ty.kind() {
            Kind::Enum(_) => {
                let s = std::str::from_utf8(raw)?;
                Ok(Value::String(s.to_string()))
            }
            Kind::Domain(inner) => decode_pg_binary(inner, raw),
            Kind::Array(elem_ty) => decode_pg_array(elem_ty, raw),
            _ => {
                if let Ok(s) = std::str::from_utf8(raw)
                    && ty.name() == "citext"
                {
                    return Ok(Value::String(s.to_string()));
                }
                Ok(Value::String(format!("pg:{}:0x{}", ty.name(), hex::encode(raw))))
            }
        },
    }
}

fn decode_float_value(v: f64) -> Value {
    if !v.is_finite() {
        if v.is_nan() {
            return Value::String("NaN".to_string());
        }
        return Value::String(if v.is_sign_positive() {
            "Infinity".to_string()
        } else {
            "-Infinity".to_string()
        });
    }
    let norm = if v == 0.0 { 0.0 } else { v };
    serde_json::Number::from_f64(norm)
        .map(Value::Number)
        .unwrap_or_else(|| Value::String(norm.to_string()))
}

fn decode_pg_numeric(raw: &[u8]) -> std::result::Result<String, Box<dyn StdError + Sync + Send>> {
    if raw.len() < 8 {
        return Err("truncated numeric binary header".into());
    }
    let ndigits = u16::from_be_bytes([raw[0], raw[1]]) as usize;
    let weight = i16::from_be_bytes([raw[2], raw[3]]) as i32;
    let sign = u16::from_be_bytes([raw[4], raw[5]]);
    let dscale = u16::from_be_bytes([raw[6], raw[7]]) as usize;
    if raw.len() != 8 + ndigits * 2 {
        return Err("invalid numeric binary payload length".into());
    }

    match sign {
        0xC000 => return Ok("NaN".to_string()),
        0xD000 => return Ok("Infinity".to_string()),
        0xF000 => return Ok("-Infinity".to_string()),
        0x0000 | 0x4000 => {}
        other => return Err(format!("unknown numeric sign 0x{other:04x}").into()),
    }

    let mut digits = Vec::with_capacity(ndigits);
    for i in 0..ndigits {
        let off = 8 + i * 2;
        digits.push(i16::from_be_bytes([raw[off], raw[off + 1]]));
    }

    if ndigits == 0 {
        if dscale == 0 {
            return Ok("0".to_string());
        }
        return Ok(format!("0.{}", "0".repeat(dscale)));
    }

    let mut out = String::new();
    if sign == 0x4000 {
        out.push('-');
    }

    if weight < 0 {
        out.push('0');
    } else {
        for idx in 0..=(weight as usize) {
            let d = if idx < ndigits { digits[idx] } else { 0 };
            if idx == 0 {
                out.push_str(&d.to_string());
            } else {
                out.push_str(&format!("{d:04}"));
            }
        }
    }

    if dscale > 0 {
        out.push('.');
        let mut frac = String::new();
        let mut k: i32 = 0;
        while frac.len() < dscale {
            let group_idx = weight + 1 + k;
            let d = if group_idx >= 0 && (group_idx as usize) < ndigits {
                digits[group_idx as usize]
            } else {
                0
            };
            frac.push_str(&format!("{d:04}"));
            k += 1;
        }
        frac.truncate(dscale);
        out.push_str(&frac);
    }

    Ok(out)
}

fn encode_numeric_str(
    s: &str,
    out: &mut postgres::types::private::BytesMut,
) -> std::result::Result<(), Box<dyn StdError + Sync + Send>> {
    let trimmed = s.trim();
    if trimmed.eq_ignore_ascii_case("nan") {
        out.extend_from_slice(&0u16.to_be_bytes());
        out.extend_from_slice(&0i16.to_be_bytes());
        out.extend_from_slice(&0xC000u16.to_be_bytes());
        out.extend_from_slice(&0u16.to_be_bytes());
        return Ok(());
    }
    let (neg, unsigned) = if let Some(rest) = trimmed.strip_prefix('-') {
        (true, rest)
    } else if let Some(rest) = trimmed.strip_prefix('+') {
        (false, rest)
    } else {
        (false, trimmed)
    };
    let (int_str, frac_str) = match unsigned.split_once('.') {
        Some((a, b)) => (a, b),
        None => (unsigned, ""),
    };
    let dscale = frac_str.len() as u16;
    let int_trimmed = int_str.trim_start_matches('0');
    let frac_padded_len = frac_str.len().div_ceil(4) * 4;
    let mut frac_padded = frac_str.to_string();
    while frac_padded.len() < frac_padded_len {
        frac_padded.push('0');
    }

    let mut groups: Vec<i16> = Vec::new();
    let int_groups = int_trimmed.len().div_ceil(4);
    if !int_trimmed.is_empty() {
        let pad = int_groups * 4 - int_trimmed.len();
        let mut padded = "0".repeat(pad);
        padded.push_str(int_trimmed);
        for chunk in padded.as_bytes().chunks(4) {
            let g: i16 = std::str::from_utf8(chunk)?.parse()?;
            groups.push(g);
        }
    }
    for chunk in frac_padded.as_bytes().chunks(4) {
        let g: i16 = std::str::from_utf8(chunk)?.parse()?;
        groups.push(g);
    }

    let first_nz = groups.iter().position(|&g| g != 0);
    let Some(first) = first_nz else {
        out.extend_from_slice(&0u16.to_be_bytes());
        out.extend_from_slice(&0i16.to_be_bytes());
        out.extend_from_slice(&0x0000u16.to_be_bytes());
        out.extend_from_slice(&dscale.to_be_bytes());
        return Ok(());
    };
    let last = groups.iter().rposition(|&g| g != 0).unwrap_or(first);
    let weight = (int_groups as i32 - 1 - first as i32) as i16;
    let slice = &groups[first..=last];
    let ndigits = slice.len() as u16;
    let sign: u16 = if neg { 0x4000 } else { 0x0000 };

    out.extend_from_slice(&ndigits.to_be_bytes());
    out.extend_from_slice(&weight.to_be_bytes());
    out.extend_from_slice(&sign.to_be_bytes());
    out.extend_from_slice(&dscale.to_be_bytes());
    for g in slice {
        out.extend_from_slice(&g.to_be_bytes());
    }
    Ok(())
}

fn decode_pg_date(raw: &[u8]) -> std::result::Result<String, Box<dyn StdError + Sync + Send>> {
    if raw.len() != 4 {
        return Err("invalid date binary length".into());
    }
    let pg_days = i32::from_be_bytes([raw[0], raw[1], raw[2], raw[3]]);
    if pg_days == i32::MAX {
        return Ok("infinity".to_string());
    }
    if pg_days == i32::MIN {
        return Ok("-infinity".to_string());
    }
    Ok(format_pg_days(pg_days as i64))
}

fn format_pg_days(pg_days: i64) -> String {
    const PG_UNIX_EPOCH_OFFSET_DAYS: i64 = 10_957;
    let days_since_unix = pg_days + PG_UNIX_EPOCH_OFFSET_DAYS;
    let z = days_since_unix + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = mp + if mp < 10 { 3 } else { -9 };
    let year = y + if m <= 2 { 1 } else { 0 };
    if year >= 0 {
        format!("{year:04}-{m:02}-{d:02}")
    } else {
        format!("-{:04}-{m:02}-{d:02}", -year)
    }
}

fn decode_pg_time(raw: &[u8]) -> std::result::Result<String, Box<dyn StdError + Sync + Send>> {
    if raw.len() != 8 {
        return Err("invalid time binary length".into());
    }
    let us = i64::from_be_bytes(raw.try_into()?);
    Ok(format_time_us(us))
}

fn format_time_us(us: i64) -> String {
    let total_secs = us.div_euclid(1_000_000);
    let frac = us.rem_euclid(1_000_000);
    let hours = total_secs / 3600;
    let mins = (total_secs % 3600) / 60;
    let secs = total_secs % 60;
    if frac == 0 {
        format!("{hours:02}:{mins:02}:{secs:02}")
    } else {
        let frac_s = format!("{frac:06}");
        let trimmed = frac_s.trim_end_matches('0');
        format!("{hours:02}:{mins:02}:{secs:02}.{trimmed}")
    }
}

fn decode_pg_timestamp(
    raw: &[u8],
    utc_suffix: bool,
) -> std::result::Result<String, Box<dyn StdError + Sync + Send>> {
    if raw.len() != 8 {
        return Err("invalid timestamp binary length".into());
    }
    let pg_us = i64::from_be_bytes(raw.try_into()?);
    if pg_us == i64::MAX {
        return Ok("infinity".to_string());
    }
    if pg_us == i64::MIN {
        return Ok("-infinity".to_string());
    }
    let pg_days = pg_us.div_euclid(86_400_000_000);
    let time_us = pg_us.rem_euclid(86_400_000_000);
    let date_str = format_pg_days(pg_days);
    let time_str = format_time_us(time_us);
    if utc_suffix {
        Ok(format!("{date_str}T{time_str}Z"))
    } else {
        Ok(format!("{date_str}T{time_str}"))
    }
}

fn decode_pg_array(
    elem_ty: &Type,
    raw: &[u8],
) -> std::result::Result<Value, Box<dyn StdError + Sync + Send>> {
    if raw.len() < 12 {
        return Err("truncated array header".into());
    }
    let ndim = i32::from_be_bytes(raw[0..4].try_into()?);
    if ndim < 0 {
        return Err("negative array dimensions".into());
    }
    if ndim == 0 {
        return Ok(Value::Array(Vec::new()));
    }
    let ndim_u = ndim as usize;
    let header_end = 12 + ndim_u * 8;
    if raw.len() < header_end {
        return Err("truncated array dimension headers".into());
    }
    let mut dims = Vec::with_capacity(ndim_u);
    for d in 0..ndim_u {
        let off = 12 + d * 8;
        let dim = i32::from_be_bytes(raw[off..off + 4].try_into()?);
        if dim < 0 {
            return Err("negative array dimension size".into());
        }
        dims.push(dim as usize);
    }
    let mut pos = header_end;
    decode_pg_array_dim(elem_ty, raw, &mut pos, &dims)
}

fn decode_pg_array_dim(
    elem_ty: &Type,
    raw: &[u8],
    pos: &mut usize,
    dims: &[usize],
) -> std::result::Result<Value, Box<dyn StdError + Sync + Send>> {
    if dims.len() == 1 {
        let mut out = Vec::with_capacity(dims[0]);
        for _ in 0..dims[0] {
            if *pos + 4 > raw.len() {
                return Err("truncated array element length".into());
            }
            let len = i32::from_be_bytes(raw[*pos..*pos + 4].try_into()?);
            *pos += 4;
            if len < 0 {
                out.push(Value::Null);
            } else {
                let len_u = len as usize;
                if *pos + len_u > raw.len() {
                    return Err("truncated array element payload".into());
                }
                let val = decode_pg_binary(elem_ty, &raw[*pos..*pos + len_u])?;
                *pos += len_u;
                out.push(val);
            }
        }
        return Ok(Value::Array(out));
    }

    let mut out = Vec::with_capacity(dims[0]);
    for _ in 0..dims[0] {
        out.push(decode_pg_array_dim(elem_ty, raw, pos, &dims[1..])?);
    }
    Ok(Value::Array(out))
}

pub fn read_configured_source(
    repo_root: &Path,
    name: &str,
    src_cfg: &SourceConfig,
    raw_params: Option<&Value>,
    files_cfg: &FilesConfig,
    limits: &LimitsConfig,
) -> Result<SourceReadOutput> {
    match src_cfg {
        SourceConfig::Postgres(pg_cfg) => {
            let typed_params = normalize_pg_params(&pg_cfg.params, raw_params)?;
            let res = query_postgres_source(
                name,
                pg_cfg,
                &typed_params,
                limits.max_rows,
                limits.source_timeout_ms,
            )?;
            let meta = SourceMeta {
                node_id: res.node_id,
                kind: SourceKind::Postgres,
                source_name: Some(name.to_string()),
                locator_json: res.locator_json,
                display_name: res.display_name,
            };
            let value = Value::Array(res.rows.clone());
            Ok(SourceReadOutput {
                meta,
                fingerprint: res.fingerprint,
                rows: Some(res.rows),
                value,
            })
        }
        SourceConfig::File(file_cfg) => {
            if let Some(p) = raw_params {
                let non_empty = match p {
                    Value::Null => false,
                    Value::Object(m) => !m.is_empty(),
                    _ => true,
                };
                if non_empty {
                    return Err(ContextLoomError::InvalidInput(format!(
                        "file source {name:?} does not accept parameters"
                    )));
                }
            }
            let fp_res = inspect_and_fingerprint_file(
                repo_root,
                None,
                &file_cfg.path,
                files_cfg,
                limits,
                true,
            )?;
            let meta = SourceMeta {
                node_id: fp_res.node_id,
                kind: SourceKind::File,
                source_name: Some(name.to_string()),
                locator_json: fp_res.locator_json,
                display_name: fp_res.repo_rel_path,
            };
            Ok(SourceReadOutput {
                meta,
                fingerprint: fp_res.fingerprint,
                rows: None,
                value: fp_res.value.unwrap_or(Value::Null),
            })
        }
    }
}

pub fn recheck_source_meta(
    repo_root: &Path,
    cfg: Option<&Config>,
    meta: &SourceMeta,
    timeout_ms: u64,
) -> std::result::Result<(SourceMeta, String), CheckFailure> {
    let default_files = FilesConfig::default();
    let default_limits = LimitsConfig::default();
    let files_cfg = cfg.map(|c| &c.files).unwrap_or(&default_files);
    let limits = cfg.map(|c| &c.limits).unwrap_or(&default_limits);

    match meta.kind {
        SourceKind::File => {
            let res = recheck_file_locator(repo_root, &meta.locator_json, files_cfg, limits)
                .map_err(|e| match e {
                    FileCheckError::Rejected(rej) => CheckFailure::SourceError {
                        code: rej.reason_code(),
                        detail: rej.message().to_string(),
                    },
                    FileCheckError::Io(ioe) => CheckFailure::SourceError {
                        code: "io_error",
                        detail: ioe.to_string(),
                    },
                })?;
            let updated_meta = SourceMeta {
                node_id: res.node_id,
                kind: SourceKind::File,
                source_name: meta.source_name.clone(),
                locator_json: res.locator_json,
                display_name: res.repo_rel_path,
            };
            Ok((updated_meta, res.fingerprint))
        }
        SourceKind::Postgres => {
            let loc: Value = serde_json::from_str(&meta.locator_json).map_err(|e| {
                CheckFailure::SourceError {
                    code: "invalid_locator",
                    detail: e.to_string(),
                }
            })?;
            let source_name = loc
                .get("source")
                .and_then(Value::as_str)
                .or(meta.source_name.as_deref())
                .ok_or_else(|| CheckFailure::SourceError {
                    code: "missing_source_name",
                    detail: "postgres locator missing source name".to_string(),
                })?;
            let cfg_ref = cfg.ok_or_else(|| CheckFailure::SourceError {
                code: "missing_config",
                detail: "contextloom.toml is required for postgres sources".to_string(),
            })?;
            let Some(SourceConfig::Postgres(pg_cfg)) = cfg_ref.source.get(source_name) else {
                return Err(CheckFailure::SourceError {
                    code: "missing_source_config",
                    detail: format!("source {source_name:?} not found in contextloom.toml"),
                });
            };
            let raw_params = loc.get("params");
            let typed_params =
                normalize_pg_params(&pg_cfg.params, raw_params).map_err(|e| {
                    CheckFailure::SourceError {
                        code: "invalid_params",
                        detail: e.to_string(),
                    }
                })?;
            match query_postgres_source(
                source_name,
                pg_cfg,
                &typed_params,
                limits.max_rows,
                timeout_ms.max(1),
            ) {
                Ok(pg_res) => {
                    let updated_meta = SourceMeta {
                        node_id: pg_res.node_id,
                        kind: SourceKind::Postgres,
                        source_name: Some(source_name.to_string()),
                        locator_json: pg_res.locator_json,
                        display_name: pg_res.display_name,
                    };
                    Ok((updated_meta, pg_res.fingerprint))
                }
                Err(ContextLoomError::Timeout(msg)) => Err(CheckFailure::SourceError {
                    code: "timeout",
                    detail: msg,
                }),
                Err(ContextLoomError::Source(msg)) if msg == "too_many_rows" => {
                    Err(CheckFailure::SourceError {
                        code: "too_many_rows",
                        detail: msg,
                    })
                }
                Err(ContextLoomError::Source(msg)) if msg.starts_with("missing_env:") => {
                    Err(CheckFailure::SourceError {
                        code: "missing_env",
                        detail: msg,
                    })
                }
                Err(e) => Err(CheckFailure::SourceError {
                    code: "unreachable",
                    detail: e.to_string(),
                }),
            }
        }
    }
}
