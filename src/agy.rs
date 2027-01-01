//! Google Antigravity (`agy`) backend: conversation discovery via
//! `~/.gemini/antigravity-cli/brain/<id>/.system_generated/logs/transcript.jsonl`,
//! read-only metadata enrichment from `conversation_summaries.db` and
//! `annotations/<id>.pbtxt` (`/rename` titles), hook event spooling, and
//! supervised headless turns via detached `agy -p` processes.

use anyhow::{bail, Context, Result};
use fs2::FileExt;
use notify::Watcher;
use rusqlite::{params, Connection, OpenFlags, OptionalExtension};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::env;
use std::fs;
use std::io::{BufRead, BufReader, ErrorKind, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Mutex;
use std::time::Duration;

use crate::config::{AgyConfig, DaemonConfig};
use crate::state::{
    clear_pending_outbound_events, get_setting_number, get_setting_text,
    reconcile_thread_snapshots, remote_mode_status_path, set_setting, set_setting_text,
    state_dir_path, thread_snapshot_json, upsert_thread_snapshot, BridgeThreadSnapshot,
    PendingPrompt,
};

const AGY_VERSION_TIMEOUT: Duration = Duration::from_secs(3);
const MAX_PREVIEW_CHARS: usize = 2000;
const MAX_FULL_ANSWER_CHARS: usize = 64_000;
const MAX_HOOK_EVENT_BYTES: u64 = 10 * 1024 * 1024;
const MAX_SPOOL_EVENTS_PER_CYCLE: usize = 200;
const TRANSCRIPT_SUMMARY_CACHE_MAX: usize = 256;
const FUTURE_DRIFT_TOLERANCE_MS: u64 = 5_000;

/// Environment token stamped on every headless process tinyATB spawns. Hook
/// subprocesses inherit it (verified on `agy 1.6.1`), giving the headless
/// approval gate an instant identity check without touching SQLite on user
/// terminal sessions, and allowing `SessionStart` to bind `/new` turns to the
/// conversation UUID `agy` mints.
pub(crate) const BRIDGE_TURN_ENV: &str = "TINYATB_BRIDGE_TURN";

// ---------------------------------------------------------------------------
// Paths

pub(crate) fn agy_app_data_dir() -> Result<PathBuf> {
    if let Ok(dir) = env::var("TINYATB_AGY_APP_DATA_DIR") {
        if !dir.trim().is_empty() {
            return Ok(PathBuf::from(dir));
        }
    }
    let home = dirs::home_dir().context("home directory is not available")?;
    Ok(home.join(".gemini").join("antigravity-cli"))
}

pub(crate) fn agy_brain_dir() -> Result<PathBuf> {
    Ok(agy_app_data_dir()?.join("brain"))
}

pub(crate) fn agy_annotations_dir() -> Result<PathBuf> {
    Ok(agy_app_data_dir()?.join("annotations"))
}

pub(crate) fn agy_summaries_db_path() -> Result<PathBuf> {
    Ok(agy_app_data_dir()?.join("conversation_summaries.db"))
}

pub(crate) fn agy_hooks_path() -> Result<PathBuf> {
    #[cfg(test)]
    {
        if let Ok(path) = env::var("TINYATB_AGY_HOOKS_PATH") {
            let trimmed = path.trim();
            if !trimmed.is_empty() {
                return Ok(PathBuf::from(trimmed));
            }
        }
    }
    // `agy` loads global lifecycle hooks exclusively from `~/.gemini/config/hooks.json`
    // (it has no `AGY_HOOKS_FILE` override). Resolving the exact same path in
    // production guarantees preflight verification and `agy` never disagree.
    let home = dirs::home_dir().context("home directory is not available")?;
    Ok(home.join(".gemini").join("config").join("hooks.json"))
}

pub(crate) fn events_spool_dir() -> Result<PathBuf> {
    Ok(state_dir_path()?.join("events"))
}

pub(crate) fn spool_future_dir() -> Result<PathBuf> {
    Ok(events_spool_dir()?.join("future"))
}

pub(crate) fn spool_dead_letter_dir() -> Result<PathBuf> {
    Ok(events_spool_dir()?.join("dead"))
}

pub(crate) fn turn_logs_dir() -> Result<PathBuf> {
    Ok(state_dir_path()?.join("logs").join("turns"))
}

// ---------------------------------------------------------------------------
// Binary resolution

#[derive(Debug, Clone)]
pub(crate) struct ResolvedBinary {
    pub(crate) path: PathBuf,
    pub(crate) source: &'static str,
}

pub(crate) fn resolve_agy_binary() -> Result<ResolvedBinary> {
    let mut seen = BTreeSet::new();
    let mut candidates: Vec<ResolvedBinary> = Vec::new();

    if let Ok(override_path) = env::var("AGY_BIN") {
        if !override_path.trim().is_empty() {
            let path = PathBuf::from(override_path);
            if agy_candidate_is_usable(&path) {
                return Ok(ResolvedBinary {
                    path,
                    source: "override",
                });
            }
            bail!(
                "AGY_BIN is set to {} but it is not a usable agy binary (`--version` must succeed)",
                path.display()
            );
        }
    }
    if let Some(home) = dirs::home_dir() {
        for rel in [
            ".local/bin/agy",
            ".gemini/bin/agy",
            ".gemini/antigravity-cli/bin/agy",
        ] {
            push_candidate(&mut candidates, &mut seen, home.join(rel), "platform-known");
        }
    }
    if let Ok(path_agy) = which::which("agy") {
        push_candidate(&mut candidates, &mut seen, path_agy, "path");
    }

    for candidate in candidates {
        if agy_candidate_is_usable(&candidate.path) {
            return Ok(candidate);
        }
    }

    bail!(
        "Could not resolve agy executable. Set AGY_BIN or install Antigravity CLI so `agy --version` works in this environment"
    )
}

fn push_candidate(
    candidates: &mut Vec<ResolvedBinary>,
    seen: &mut BTreeSet<String>,
    path: PathBuf,
    source: &'static str,
) {
    let key = path.display().to_string();
    if seen.insert(key) {
        candidates.push(ResolvedBinary { path, source });
    }
}

fn agy_candidate_is_usable(path: &Path) -> bool {
    if !path.is_file() {
        return false;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let Ok(metadata) = fs::metadata(path) else {
            return false;
        };
        if metadata.permissions().mode() & 0o111 == 0 {
            return false;
        }
    }
    let Ok(mut child) = Command::new(path)
        .arg("--version")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
    else {
        return false;
    };
    let started = std::time::Instant::now();
    loop {
        match child.try_wait() {
            Ok(Some(status)) => return status.success(),
            Ok(None) if started.elapsed() >= AGY_VERSION_TIMEOUT => {
                let _ = child.kill();
                let _ = child.wait();
                return false;
            }
            Ok(None) => std::thread::sleep(Duration::from_millis(25)),
            Err(_) => {
                let _ = child.kill();
                let _ = child.wait();
                return false;
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Small utilities

pub(crate) fn normalized_message(message: Option<&str>) -> Option<String> {
    message
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}

pub(crate) fn generate_session_uuid() -> Result<String> {
    let mut bytes = [0u8; 16];
    fs::File::open("/dev/urandom")
        .context("failed to open /dev/urandom")?
        .read_exact(&mut bytes)
        .context("failed to read random bytes")?;
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    let hex = bytes
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    Ok(format!(
        "{}-{}-{}-{}-{}",
        &hex[0..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..32]
    ))
}

fn truncate_chars(value: &str, limit: usize) -> String {
    if value.chars().count() <= limit {
        return value.to_string();
    }
    value.chars().take(limit).collect()
}

pub(crate) fn truncate_tool_detail(detail: &str) -> String {
    let trimmed = detail.trim();
    if trimmed.chars().count() <= 300 {
        return trimmed.to_string();
    }
    let mut out: String = trimmed.chars().take(299).collect();
    out.push('…');
    out
}

// ---------------------------------------------------------------------------
// Away mode (settings + status marker file)

pub(crate) fn get_away_mode(conn: &Connection) -> Result<Value> {
    let away_started_at = get_setting_number(conn, "away_started_at")?;
    let existing_session = get_setting_text(conn, "away_session_id")?;
    let away_session_id =
        existing_session.or_else(|| away_started_at.map(|value| value.to_string()));
    if let Some(session_id) = away_session_id.as_deref() {
        if get_setting_text(conn, "away_session_id")?.is_none() {
            set_setting_text(conn, "away_session_id", session_id)?;
        }
    }
    let away = get_setting_text(conn, "away")?.unwrap_or_default() == "true";
    let state = json!({
        "ok": true,
        "away": away,
        "awayStartedAt": away_started_at,
        "awaySessionId": away_session_id,
        "notificationsEnabled": away
    });
    write_remote_mode_status(conn, &state)?;
    Ok(state)
}

pub(crate) fn set_away_mode(conn: &Connection, away: bool, now: u64) -> Result<Value> {
    set_setting_text(conn, "away", if away { "true" } else { "false" })?;
    let state = if away {
        set_setting(conn, "away_started_at", now)?;
        set_setting_text(conn, "away_session_id", &now.to_string())?;
        json!({
            "ok": true,
            "away": true,
            "awayStartedAt": now,
            "awaySessionId": now.to_string(),
            "notificationsEnabled": true
        })
    } else {
        let cleared_pending = clear_pending_outbound_events(conn)?;
        let _ = crate::state::expire_open_native_questions_on_back(conn, now)?;
        crate::daemon::end_sync_error_streak(conn)?;
        conn.execute(
            "DELETE FROM settings WHERE key IN ('away_started_at', 'away_session_id')",
            params![],
        )?;
        json!({
            "ok": true,
            "away": false,
            "awayStartedAt": Value::Null,
            "awaySessionId": Value::Null,
            "notificationsEnabled": false,
            "clearedPendingNotifications": cleared_pending
        })
    };
    write_remote_mode_status(conn, &state)?;
    Ok(state)
}

fn write_remote_mode_status(conn: &Connection, state: &Value) -> Result<()> {
    if conn.path().map_or(true, str::is_empty) {
        return Ok(());
    }
    #[cfg(test)]
    if env::var_os("TINYATB_STATE_DIR").is_none() {
        return Ok(());
    }
    let marker = json!({
        "away": state.get("away").cloned().unwrap_or(Value::Bool(false)),
        "awayStartedAt": state.get("awayStartedAt").cloned().unwrap_or(Value::Null),
        "awaySessionId": state.get("awaySessionId").cloned().unwrap_or(Value::Null)
    });
    let path = remote_mode_status_path()?;
    let mut contents = serde_json::to_vec_pretty(&marker)?;
    contents.push(b'\n');
    if fs::read(&path).ok().as_deref() == Some(contents.as_slice()) {
        return Ok(());
    }
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let tmp = path.with_extension(format!("tmp.{}", std::process::id()));
    fs::write(&tmp, contents)?;
    fs::rename(&tmp, &path)?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Antigravity annotations, summaries DB, and transcript discovery

#[derive(Debug, Clone)]
pub(crate) struct SessionFileInfo {
    pub(crate) session_id: String,
    pub(crate) path: PathBuf,
    pub(crate) mtime_ms: u64,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct TranscriptSummary {
    pub(crate) name: Option<String>,
    pub(crate) cwd: Option<String>,
    pub(crate) last_assistant_text: Option<String>,
    pub(crate) full_last_assistant_text: Option<String>,
    pub(crate) last_assistant_step_index: Option<i64>,
    pub(crate) last_assistant_created_at: Option<String>,
    pub(crate) last_assistant_truncated: bool,
    pub(crate) after_auto_recover: bool,
    pub(crate) post_auto_recover_full_text: Option<String>,
    pub(crate) post_auto_recover_step_index: Option<i64>,
    pub(crate) post_auto_recover_created_at: Option<String>,
    pub(crate) post_auto_recover_truncated: bool,
    pub(crate) unhydrated_truncation: bool,
    pub(crate) pending_tool_use: Option<String>,
    pub(crate) last_record_type: Option<String>,
    pub(crate) last_record_at: Option<u64>,
    pub(crate) earliest_refused_future_at: Option<u64>,
}

#[derive(Debug, Clone, Default)]
struct ConversationDbRow {
    title: Option<String>,
    cwd: Option<String>,
    is_subagent: bool,
}

/// Parse `title:"..."` from an Antigravity `annotations/<id>.pbtxt` file,
/// handling both direct UTF-8 (Go `prototext` default for CJK) and C/prototext
/// byte escapes (`\"`, `\\`, `\n`, `\r`, `\t`, `\xHH`, `\OOO` octal).
pub(crate) fn parse_pbtxt_title(raw: &str) -> Option<String> {
    let mut rest = raw;
    while let Some(pos) = rest.find("title") {
        let before_ok = pos == 0
            || rest[..pos]
                .chars()
                .next_back()
                .map_or(true, |c| !c.is_ascii_alphanumeric() && c != '_');
        let after = &rest[pos + "title".len()..];
        let trimmed = after.trim_start();
        if before_ok {
            if let Some(after_colon) = trimmed.strip_prefix(':') {
                let after_colon = after_colon.trim_start();
                if let Some(quoted) = after_colon.strip_prefix('"') {
                    if let Some(decoded) = decode_prototext_string(quoted) {
                        return normalized_message(Some(&decoded));
                    }
                }
            }
        }
        rest = after;
    }
    None
}

fn decode_prototext_string(quoted: &str) -> Option<String> {
    let mut bytes = Vec::with_capacity(quoted.len());
    let src = quoted.as_bytes();
    let mut i = 0;
    while i < src.len() {
        match src[i] {
            b'"' => return String::from_utf8(bytes).ok(),
            b'\\' => {
                i += 1;
                if i >= src.len() {
                    return None;
                }
                match src[i] {
                    b'"' => {
                        bytes.push(b'"');
                        i += 1;
                    }
                    b'\\' => {
                        bytes.push(b'\\');
                        i += 1;
                    }
                    b'n' => {
                        bytes.push(b'\n');
                        i += 1;
                    }
                    b'r' => {
                        bytes.push(b'\r');
                        i += 1;
                    }
                    b't' => {
                        bytes.push(b'\t');
                        i += 1;
                    }
                    b'x' | b'X' => {
                        i += 1;
                        let start = i;
                        while i < src.len() && (i - start) < 2 && src[i].is_ascii_hexdigit() {
                            i += 1;
                        }
                        if i > start {
                            if let Ok(val) =
                                u8::from_str_radix(std::str::from_utf8(&src[start..i]).ok()?, 16)
                            {
                                bytes.push(val);
                            }
                        }
                    }
                    b'0'..=b'7' => {
                        let start = i;
                        while i < src.len() && (i - start) < 3 && (b'0'..=b'7').contains(&src[i]) {
                            i += 1;
                        }
                        if let Ok(val) =
                            u8::from_str_radix(std::str::from_utf8(&src[start..i]).ok()?, 8)
                        {
                            bytes.push(val);
                        }
                    }
                    other => {
                        bytes.push(other);
                        i += 1;
                    }
                }
            }
            byte => {
                bytes.push(byte);
                i += 1;
            }
        }
    }
    None
}

fn read_annotation_title(session_id: &str) -> Option<String> {
    let path = agy_annotations_dir()
        .ok()?
        .join(format!("{session_id}.pbtxt"));
    let raw = fs::read_to_string(path).ok()?;
    parse_pbtxt_title(&raw)
}

fn parse_workspace_uris_to_cwd(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    let uris: Vec<String> = serde_json::from_str(trimmed).ok()?;
    for uri in uris {
        let uri = uri.trim();
        if uri.is_empty() {
            continue;
        }
        if let Ok(parsed) = url::Url::parse(uri) {
            if parsed.scheme() == "file" {
                if let Ok(path) = parsed.to_file_path() {
                    return Some(path.display().to_string());
                }
            }
        }
        if let Some(stripped) = uri.strip_prefix("file://") {
            if !stripped.is_empty() {
                return Some(stripped.to_string());
            }
        }
        if uri.starts_with('/') {
            return Some(uri.to_string());
        }
    }
    None
}

fn load_summaries_db_map() -> HashMap<String, ConversationDbRow> {
    let Ok(db_path) = agy_summaries_db_path() else {
        return HashMap::new();
    };
    if !db_path.is_file() {
        return HashMap::new();
    }
    let flags = OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX;
    let Ok(conn) = Connection::open_with_flags(&db_path, flags) else {
        return HashMap::new();
    };
    let _ = conn.busy_timeout(Duration::from_millis(200));
    let Ok(mut stmt) = conn.prepare(
        "SELECT conversation_id, title, workspace_uris, parent_conversation_id, nesting_depth
         FROM conversation_summaries",
    ) else {
        return HashMap::new();
    };
    let Ok(rows) = stmt.query_map([], |row| {
        let id: String = row.get(0)?;
        let title: String = row.get::<_, Option<String>>(1)?.unwrap_or_default();
        let workspace_uris: String = row.get::<_, Option<String>>(2)?.unwrap_or_default();
        let parent_id: String = row.get::<_, Option<String>>(3)?.unwrap_or_default();
        let depth: i64 = row.get::<_, Option<i64>>(4)?.unwrap_or(0);
        Ok((
            id,
            ConversationDbRow {
                title: normalized_message(Some(&title)),
                cwd: parse_workspace_uris_to_cwd(&workspace_uris),
                is_subagent: depth > 0 || !parent_id.trim().is_empty(),
            },
        ))
    }) else {
        return HashMap::new();
    };
    let mut map = HashMap::new();
    for entry in rows.flatten() {
        map.insert(entry.0, entry.1);
    }
    map
}

fn lookup_summary_db_row(session_id: &str) -> Option<ConversationDbRow> {
    let db_path = agy_summaries_db_path().ok()?;
    if !db_path.is_file() {
        return None;
    }
    let flags = OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX;
    let conn = Connection::open_with_flags(&db_path, flags).ok()?;
    let _ = conn.busy_timeout(Duration::from_millis(200));
    conn.query_row(
        "SELECT title, workspace_uris, parent_conversation_id, nesting_depth
         FROM conversation_summaries WHERE conversation_id = ?1",
        params![session_id],
        |row| {
            let title: String = row.get::<_, Option<String>>(0)?.unwrap_or_default();
            let workspace_uris: String = row.get::<_, Option<String>>(1)?.unwrap_or_default();
            let parent_id: String = row.get::<_, Option<String>>(2)?.unwrap_or_default();
            let depth: i64 = row.get::<_, Option<i64>>(3)?.unwrap_or(0);
            Ok(ConversationDbRow {
                title: normalized_message(Some(&title)),
                cwd: parse_workspace_uris_to_cwd(&workspace_uris),
                is_subagent: depth > 0 || !parent_id.trim().is_empty(),
            })
        },
    )
    .optional()
    .ok()
    .flatten()
}

fn transcript_path_for_conversation_dir(conv_dir: &Path) -> Option<PathBuf> {
    let logs_dir = conv_dir.join(".system_generated").join("logs");
    let compact = logs_dir.join("transcript.jsonl");
    if compact.is_file() {
        return Some(compact);
    }
    let full = logs_dir.join("transcript_full.jsonl");
    if full.is_file() {
        return Some(full);
    }
    None
}

fn mtime_millis(path: &Path) -> Option<u64> {
    let modified = fs::metadata(path).ok()?.modified().ok()?;
    let dur = modified.duration_since(std::time::UNIX_EPOCH).ok()?;
    u64::try_from(dur.as_millis()).ok()
}

pub(crate) fn list_session_files(limit: u64) -> Result<Vec<SessionFileInfo>> {
    let brain = agy_brain_dir()?;
    if !brain.is_dir() {
        return Ok(Vec::new());
    }
    let db_meta = load_summaries_db_map();
    let mut files = Vec::new();
    for entry in fs::read_dir(&brain)
        .with_context(|| format!("failed to read Antigravity brain dir {}", brain.display()))?
    {
        let Ok(entry) = entry else { continue };
        let conv_dir = entry.path();
        if !conv_dir.is_dir() {
            continue;
        }
        let Some(session_id) = conv_dir
            .file_name()
            .and_then(|name| name.to_str())
            .map(str::trim)
            .filter(|name| !name.is_empty() && !name.starts_with('.'))
        else {
            continue;
        };
        if db_meta.get(session_id).is_some_and(|meta| meta.is_subagent) {
            continue;
        }
        let Some(path) = transcript_path_for_conversation_dir(&conv_dir) else {
            continue;
        };
        let Some(mtime_ms) = mtime_millis(&path) else {
            continue;
        };
        files.push(SessionFileInfo {
            session_id: session_id.to_string(),
            path,
            mtime_ms,
        });
    }
    files.sort_by(|a, b| {
        b.mtime_ms
            .cmp(&a.mtime_ms)
            .then_with(|| a.session_id.cmp(&b.session_id))
    });
    files.truncate(usize::try_from(limit).unwrap_or(usize::MAX));
    Ok(files)
}

pub(crate) fn find_session_file(session_id: &str) -> Result<Option<SessionFileInfo>> {
    let trimmed = session_id.trim();
    if trimmed.is_empty() || trimmed.contains('/') || trimmed.contains("..") {
        return Ok(None);
    }
    let conv_dir = agy_brain_dir()?.join(trimmed);
    let Some(path) = transcript_path_for_conversation_dir(&conv_dir) else {
        return Ok(None);
    };
    let Some(mtime_ms) = mtime_millis(&path) else {
        return Ok(None);
    };
    Ok(Some(SessionFileInfo {
        session_id: trimmed.to_string(),
        path,
        mtime_ms,
    }))
}

fn session_id_from_transcript_path(path: &Path) -> Option<String> {
    // Expected layout: .../<brain>/<conversation-id>/.system_generated/logs/transcript*.jsonl
    let logs = path.parent()?;
    if logs.file_name()?.to_str()? != "logs" {
        return path
            .file_stem()
            .and_then(|s| s.to_str())
            .filter(|s| *s != "transcript" && *s != "transcript_full")
            .map(str::to_string);
    }
    let sys_gen = logs.parent()?;
    if sys_gen.file_name()?.to_str()? != ".system_generated" {
        return None;
    }
    let conv_dir = sys_gen.parent()?;
    conv_dir
        .file_name()
        .and_then(|name| name.to_str())
        .filter(|name| !name.is_empty())
        .map(str::to_string)
}

// ---------------------------------------------------------------------------
// RFC 3339 timestamp & transcript parsing

pub(crate) fn transcript_timestamp_ms(raw: &str) -> Option<u64> {
    let s = raw.trim();
    if s.len() < 19 {
        return None;
    }
    let year: i64 = s.get(0..4)?.parse().ok()?;
    if s.as_bytes().get(4) != Some(&b'-') {
        return None;
    }
    let month: i64 = s.get(5..7)?.parse().ok()?;
    if s.as_bytes().get(7) != Some(&b'-') {
        return None;
    }
    let day: i64 = s.get(8..10)?.parse().ok()?;
    if !matches!(s.as_bytes().get(10), Some(b'T' | b't' | b' ')) {
        return None;
    }
    let hour: i64 = s.get(11..13)?.parse().ok()?;
    if s.as_bytes().get(13) != Some(&b':') {
        return None;
    }
    let minute: i64 = s.get(14..16)?.parse().ok()?;
    if s.as_bytes().get(16) != Some(&b':') {
        return None;
    }
    let second: i64 = s.get(17..19)?.parse().ok()?;
    if !(1..=12).contains(&month)
        || !(1..=31).contains(&day)
        || !(0..=23).contains(&hour)
        || !(0..=59).contains(&minute)
        || !(0..=60).contains(&second)
    {
        return None;
    }

    let mut rest = &s[19..];
    let mut millis: i64 = 0;
    if let Some(after_dot) = rest.strip_prefix('.') {
        let digits_len = after_dot.bytes().take_while(|b| b.is_ascii_digit()).count();
        if digits_len == 0 {
            return None;
        }
        let frac = &after_dot[..digits_len];
        let mut padded = [b'0'; 3];
        for (idx, b) in frac.bytes().take(3).enumerate() {
            padded[idx] = b;
        }
        millis = std::str::from_utf8(&padded).ok()?.parse().ok()?;
        rest = &after_dot[digits_len..];
    }

    let offset_seconds: i64 = if rest.eq_ignore_ascii_case("Z") || rest.is_empty() {
        0
    } else if rest.starts_with('+') || rest.starts_with('-') {
        let sign = if rest.starts_with('-') { -1 } else { 1 };
        let tz = &rest[1..];
        let (oh, om) = if let Some((h, m)) = tz.split_once(':') {
            (h.parse::<i64>().ok()?, m.parse::<i64>().ok()?)
        } else if tz.len() == 4 {
            (tz[0..2].parse::<i64>().ok()?, tz[2..4].parse::<i64>().ok()?)
        } else {
            return None;
        };
        sign * (oh * 3600 + om * 60)
    } else {
        return None;
    };

    let days = days_from_civil(year, month, day)?;
    let epoch_secs = days
        .checked_mul(86_400)?
        .checked_add(hour * 3600 + minute * 60 + second)?
        .checked_sub(offset_seconds)?;
    if epoch_secs < 0 {
        return None;
    }
    u64::try_from(epoch_secs.checked_mul(1000)?.checked_add(millis)?).ok()
}

fn days_from_civil(year: i64, month: i64, day: i64) -> Option<i64> {
    let y = year - i64::from(month <= 2);
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let mp = month + if month > 2 { -3 } else { 9 };
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    Some(era * 146_097 + doe - 719_468)
}

/// Extract clean user text from Antigravity's `USER_INPUT` step content,
/// stripping `<USER_REQUEST>...</USER_REQUEST>` and trailing metadata blocks.
pub(crate) fn extract_user_request_text(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Some(start) = trimmed.find("<USER_REQUEST>") {
        let after = &trimmed[start + "<USER_REQUEST>".len()..];
        if let Some(end) = after.find("</USER_REQUEST>") {
            return normalized_message(Some(&after[..end]));
        }
    }
    normalized_message(Some(trimmed))
}

fn summarize_agy_tool_calls(tool_calls: Option<&Value>) -> Option<String> {
    let calls = tool_calls?.as_array()?;
    let last = calls.last()?;
    let name = last
        .get("name")
        .or_else(|| last.pointer("/function/name"))
        .and_then(Value::as_str)?
        .trim();
    if name.is_empty() {
        return None;
    }
    let args = last
        .get("args")
        .or_else(|| last.get("arguments"))
        .or_else(|| last.pointer("/function/arguments"));
    let detail = match name {
        "run_command" => args
            .and_then(|a| a.get("CommandLine"))
            .and_then(Value::as_str)
            .map(truncate_tool_detail),
        "write_file" | "edit_file" | "read_file" => args
            .and_then(|a| a.get("Path"))
            .and_then(Value::as_str)
            .map(truncate_tool_detail),
        "ask_question" => args
            .and_then(|a| a.pointer("/questions/0/question"))
            .and_then(Value::as_str)
            .map(truncate_tool_detail),
        _ => None,
    };
    Some(match detail {
        Some(d) if !d.is_empty() => format!("{name}: {d}"),
        _ => name.to_string(),
    })
}

type FileFingerprint = (u128, u64, u64, i64);

static TRANSCRIPT_SUMMARY_CACHE: Mutex<
    Option<HashMap<PathBuf, (FileFingerprint, TranscriptSummary)>>,
> = Mutex::new(None);

fn file_fingerprint(path: &Path) -> Option<FileFingerprint> {
    let meta = fs::metadata(path).ok()?;
    let generation_ns = meta
        .modified()
        .ok()?
        .duration_since(std::time::UNIX_EPOCH)
        .ok()?
        .as_nanos();
    #[cfg(unix)]
    let (inode, changed_ns) = {
        use std::os::unix::fs::MetadataExt as _;
        (meta.ino(), meta.ctime_nsec() + meta.ctime() * 1_000_000_000)
    };
    #[cfg(not(unix))]
    let (inode, changed_ns) = (0u64, 0i64);
    Some((generation_ns, meta.len(), inode, changed_ns))
}

fn file_unchanged_since(path: &Path, expected: FileFingerprint) -> bool {
    file_fingerprint(path) == Some(expected)
}

fn read_transcript_summary(
    path: &Path,
    now: u64,
) -> Result<(TranscriptSummary, Option<FileFingerprint>)> {
    let before = file_fingerprint(path);
    let summary = parse_transcript_summary(path, now)?;
    let after = file_fingerprint(path);
    let stable = match (before, after) {
        (Some(b), Some(a)) if b == a => Some(a),
        _ => None,
    };
    Ok((summary, stable))
}

pub(crate) fn parse_transcript_summary(path: &Path, now: u64) -> Result<TranscriptSummary> {
    let session_id = session_id_from_transcript_path(path);
    let annotation_title = session_id.as_deref().and_then(read_annotation_title);
    let db_row = session_id.as_deref().and_then(lookup_summary_db_row);

    let fingerprint = file_fingerprint(path);
    if let Some(fp) = fingerprint {
        let mut guard = TRANSCRIPT_SUMMARY_CACHE
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if let Some((cached_fp, cached)) = guard.get_or_insert_with(HashMap::new).get(path) {
            if *cached_fp == fp {
                let refusal_now_believable = cached
                    .earliest_refused_future_at
                    .is_some_and(|refused| now >= refused);
                let accepted_now_in_future = cached.last_record_at.is_some_and(|at| at > now);
                if !refusal_now_believable && !accepted_now_in_future {
                    let mut out = cached.clone();
                    if let Some(title) =
                        annotation_title.or_else(|| db_row.as_ref().and_then(|r| r.title.clone()))
                    {
                        out.name = Some(title);
                    }
                    if out.cwd.is_none() {
                        out.cwd = db_row.and_then(|r| r.cwd);
                    }
                    return Ok(out);
                }
            }
        }
    }

    let mut summary = parse_transcript_summary_uncached(path, now)?;
    if let Some(fp) = fingerprint {
        if !summary.unhydrated_truncation {
            let mut guard = TRANSCRIPT_SUMMARY_CACHE
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            let cache = guard.get_or_insert_with(HashMap::new);
            if cache.len() >= TRANSCRIPT_SUMMARY_CACHE_MAX {
                cache.clear();
            }
            cache.insert(path.to_path_buf(), (fp, summary.clone()));
        }
    }

    if let Some(title) = annotation_title.or_else(|| db_row.as_ref().and_then(|r| r.title.clone()))
    {
        summary.name = Some(title);
    }
    if summary.cwd.is_none() {
        summary.cwd = db_row.and_then(|r| r.cwd);
    }
    Ok(summary)
}

pub(crate) fn parse_transcript_summary_up_to(
    path: &Path,
    max_bytes: Option<u64>,
    now: u64,
) -> Result<TranscriptSummary> {
    if let Some(limit) = max_bytes {
        if let Ok(meta) = fs::metadata(path) {
            if limit < meta.len() {
                let file = fs::File::open(path).with_context(|| {
                    format!(
                        "failed to open Antigravity transcript at {}",
                        path.display()
                    )
                })?;
                let mut buf = Vec::new();
                file.take(limit).read_to_end(&mut buf)?;
                let raw = String::from_utf8_lossy(&buf);
                let mut summary = parse_transcript_summary_str(&raw, now);
                hydrate_truncated_summary_from_full(path, &mut summary, false);
                let session_id = session_id_from_transcript_path(path);
                let annotation_title = session_id.as_deref().and_then(read_annotation_title);
                let db_row = session_id.as_deref().and_then(lookup_summary_db_row);
                if let Some(title) =
                    annotation_title.or_else(|| db_row.as_ref().and_then(|r| r.title.clone()))
                {
                    summary.name = Some(title);
                }
                if summary.cwd.is_none() {
                    summary.cwd = db_row.and_then(|r| r.cwd);
                }
                return Ok(summary);
            }
        }
    }
    parse_transcript_summary(path, now)
}

fn parse_transcript_summary_uncached(path: &Path, now: u64) -> Result<TranscriptSummary> {
    let raw = fs::read_to_string(path).with_context(|| {
        format!(
            "failed to read Antigravity transcript at {}",
            path.display()
        )
    })?;
    let mut summary = parse_transcript_summary_str(&raw, now);
    hydrate_truncated_summary_from_full(path, &mut summary, true);
    Ok(summary)
}

fn parse_transcript_summary_str(raw: &str, now: u64) -> TranscriptSummary {
    let mut summary = TranscriptSummary::default();
    let mut fallback_title: Option<String> = None;
    let mut prev_turn_ended = true;

    for line in raw.lines() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let Ok(record) = serde_json::from_str::<Value>(line) else {
            continue;
        };
        let ts_str = record
            .get("created_at")
            .or_else(|| record.get("timestamp"))
            .and_then(Value::as_str);
        if let Some(at) = ts_str.and_then(transcript_timestamp_ms) {
            if at <= now {
                summary.last_record_at = Some(match summary.last_record_at {
                    Some(prev) => prev.max(at),
                    None => at,
                });
            } else {
                summary.earliest_refused_future_at =
                    Some(match summary.earliest_refused_future_at {
                        Some(prev) => prev.min(at),
                        None => at,
                    });
            }
        }
        if let Some(cwd) = record.get("cwd").and_then(Value::as_str) {
            if !cwd.trim().is_empty() {
                summary.cwd = Some(cwd.to_string());
            }
        }

        let record_type = record.get("type").and_then(Value::as_str).unwrap_or("");
        match record_type {
            "USER_INPUT" => {
                if let Some(content) = record.get("content").and_then(Value::as_str) {
                    if fallback_title.is_none() {
                        if let Some(clean) = extract_user_request_text(content) {
                            let first_line = clean.lines().next().unwrap_or(&clean).trim();
                            if !first_line.is_empty() {
                                fallback_title = Some(truncate_chars(first_line, 60));
                            }
                        }
                    }
                }
                // New user turn starts: clear previous turn's assistant text so
                // a subsequent Stop error before any new response never pushes
                // the previous turn's answer as this turn's result.
                summary.last_assistant_text = None;
                summary.full_last_assistant_text = None;
                summary.last_assistant_step_index = None;
                summary.last_assistant_created_at = None;
                summary.last_assistant_truncated = false;
                summary.after_auto_recover = false;
                summary.post_auto_recover_full_text = None;
                summary.post_auto_recover_step_index = None;
                summary.post_auto_recover_created_at = None;
                summary.post_auto_recover_truncated = false;
                summary.pending_tool_use = None;
                summary.last_record_type = Some("user".to_string());
                prev_turn_ended = false;
            }
            "SYSTEM_MESSAGE" => {
                let content = record.get("content").and_then(Value::as_str).unwrap_or("");
                if content.contains("[Message] timestamp=") && prev_turn_ended {
                    // Async wakeup starting a new turn after an idle/completed
                    // turn (mid-turn background notifications arriving right
                    // after GENERIC tool results keep `prev_turn_ended == false`
                    // so they do not wipe in-turn state).
                    summary.last_assistant_text = None;
                    summary.full_last_assistant_text = None;
                    summary.last_assistant_step_index = None;
                    summary.last_assistant_created_at = None;
                    summary.last_assistant_truncated = false;
                    summary.after_auto_recover = false;
                    summary.post_auto_recover_full_text = None;
                    summary.post_auto_recover_step_index = None;
                    summary.post_auto_recover_created_at = None;
                    summary.post_auto_recover_truncated = false;
                    summary.pending_tool_use = None;
                    summary.last_record_type = Some("user".to_string());
                    prev_turn_ended = false;
                } else if content.contains(AUTO_RECOVER_MARKER) {
                    // Everything before `[tinyATB auto-recover]` was already
                    // spooled on Stop #1; Stop #2 must only push new assistant
                    // output (or errors) produced after the recovery boundary.
                    summary.after_auto_recover = true;
                    summary.post_auto_recover_full_text = None;
                    summary.post_auto_recover_step_index = None;
                    summary.post_auto_recover_created_at = None;
                    summary.post_auto_recover_truncated = false;
                    summary.pending_tool_use = None;
                    prev_turn_ended = false;
                }
            }
            "PLANNER_RESPONSE" => {
                let has_tools = record
                    .get("tool_calls")
                    .and_then(Value::as_array)
                    .is_some_and(|arr| !arr.is_empty());
                if let Some(content) = record.get("content").and_then(Value::as_str) {
                    let trimmed = content.trim();
                    if !trimmed.is_empty() {
                        let is_truncated = record
                            .get("truncated_fields")
                            .and_then(Value::as_array)
                            .is_some_and(|arr| arr.iter().any(|v| v.as_str() == Some("content")));
                        let step_idx = record.get("step_index").and_then(Value::as_i64);
                        let created_at = ts_str.map(str::to_string);
                        summary.last_assistant_text =
                            Some(truncate_chars(trimmed, MAX_PREVIEW_CHARS));
                        let full = truncate_chars(trimmed, MAX_FULL_ANSWER_CHARS);
                        if summary.after_auto_recover {
                            summary.post_auto_recover_full_text = Some(full.clone());
                            summary.post_auto_recover_step_index = step_idx;
                            summary.post_auto_recover_created_at = created_at.clone();
                            summary.post_auto_recover_truncated = is_truncated;
                        }
                        summary.full_last_assistant_text = Some(full);
                        summary.last_assistant_step_index = step_idx;
                        summary.last_assistant_created_at = created_at;
                        summary.last_assistant_truncated = is_truncated;
                    }
                }
                summary.pending_tool_use = summarize_agy_tool_calls(record.get("tool_calls"));
                summary.last_record_type = Some("assistant".to_string());
                prev_turn_ended = !has_tools;
            }
            "GENERIC" => {
                // A tool execution result step resolves the previous tool call.
                summary.pending_tool_use = None;
                prev_turn_ended = false;
            }
            _ => {}
        }
    }
    summary.name = fallback_title;
    summary
}

pub(crate) fn parse_transcript_messages(path: &Path, limit: usize) -> Result<Vec<Value>> {
    let raw = fs::read_to_string(path).with_context(|| {
        format!(
            "failed to read Antigravity transcript at {}",
            path.display()
        )
    })?;
    let mut messages = Vec::new();
    for line in raw.lines() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let Ok(record) = serde_json::from_str::<Value>(line) else {
            continue;
        };
        let record_type = record.get("type").and_then(Value::as_str).unwrap_or("");
        let ts = record
            .get("created_at")
            .or_else(|| record.get("timestamp"))
            .cloned()
            .unwrap_or(Value::Null);
        match record_type {
            "USER_INPUT" => {
                let Some(text) = record
                    .get("content")
                    .and_then(Value::as_str)
                    .and_then(extract_user_request_text)
                else {
                    continue;
                };
                messages.push(json!({
                    "role": "user",
                    "text": text,
                    "timestamp": ts
                }));
            }
            "PLANNER_RESPONSE" => {
                let Some(text) = record
                    .get("content")
                    .and_then(Value::as_str)
                    .and_then(|s| normalized_message(Some(s)))
                else {
                    continue;
                };
                messages.push(json!({
                    "role": "assistant",
                    "text": text,
                    "timestamp": ts
                }));
            }
            _ => {}
        }
    }
    if messages.len() > limit {
        messages = messages.split_off(messages.len() - limit);
    }
    Ok(messages)
}

fn scan_snapshot(
    info: &SessionFileInfo,
    now: u64,
) -> (
    BridgeThreadSnapshot,
    Option<(crate::state::UpdatedAt, FileFingerprint)>,
) {
    let (summary, fingerprint) = read_transcript_summary(&info.path, now).unwrap_or_default();
    let measured_at = summary.last_record_at;
    let status_type = match summary.last_record_type.as_deref() {
        Some("user") => "active",
        _ => "idle",
    };
    let snapshot = BridgeThreadSnapshot {
        thread_id: info.session_id.clone(),
        name: summary.name,
        cwd: summary.cwd,
        updated_at: Some(measured_at.unwrap_or(info.mtime_ms)),
        status_type: status_type.to_string(),
        status_flags: Vec::new(),
        last_turn_status: None,
        last_preview: summary.last_assistant_text,
        pending_prompt: None,
        event_uid: None,
    };
    let source = fingerprint.map(|fp| {
        let kind = if measured_at.is_some() {
            crate::state::UpdatedAt::Measured
        } else {
            crate::state::UpdatedAt::Guessed
        };
        (kind, fp)
    });
    (snapshot, source)
}

pub(crate) fn prompt_resolved_in_transcript(prompt: &PendingPrompt, transcript: &Path) -> bool {
    let Some(boundary) = prompt.transcript_bytes else {
        return false;
    };
    fs::metadata(transcript)
        .map(|meta| meta.len() > boundary)
        .unwrap_or(false)
}

// ---------------------------------------------------------------------------
// Hook event spool & ingestion

#[derive(Debug, Clone)]
pub(crate) struct SessionSocket {
    pub(crate) path: String,
    pub(crate) inode: Option<u64>,
    pub(crate) boot_id: Option<String>,
}

/// Find the ancestor `agy` process PID of a hook subprocess so we can track
/// whether that session is still alive and whether it holds a terminal `pts`.
fn detect_owning_agy_pid() -> Option<u32> {
    #[cfg(target_os = "linux")]
    {
        let mut pid = unsafe { libc::getppid() } as u32;
        let mut fallback = (pid > 1).then_some(pid);
        for _ in 0..4 {
            if pid <= 1 {
                break;
            }
            if let Ok(comm) = fs::read_to_string(format!("/proc/{pid}/comm")) {
                let name = comm.trim();
                if name == "agy" || name.starts_with("antigravity") {
                    return Some(pid);
                }
                if fallback.is_none() && name != "sh" && name != "bash" {
                    fallback = Some(pid);
                }
            }
            let Ok(stat) = fs::read_to_string(format!("/proc/{pid}/stat")) else {
                break;
            };
            let Some((_, rest)) = stat.rsplit_once(')') else {
                break;
            };
            let Some(ppid) = rest
                .split_whitespace()
                .nth(1)
                .and_then(|v| v.parse::<u32>().ok())
            else {
                break;
            };
            pid = ppid;
        }
        fallback
    }
    #[cfg(not(target_os = "linux"))]
    {
        None
    }
}

pub(crate) const AUTO_RECOVER_MARKER: &str = "[tinyATB auto-recover]";
const AUTO_RECOVER_REASON: &str = "[tinyATB auto-recover] You ended your message with a choice or confirmation lead-in ending in a colon without invoking `ask_question`, so no option buttons were shown to the user. Invoke `ask_question` immediately now with clear options (do not repeat the preceding report).";
const TRANSCRIPT_TAIL_SCAN_BYTES: u64 = 512 * 1024;
const AUTO_RECOVER_STAMP_TTL_MS: u64 = 24 * 60 * 60 * 1000;
const AUTO_RECOVER_STAMP_MAX_ENTRIES: usize = 64;

/// Pure check on `agy` argv tokens (`args[0]` is the executable path): true
/// when the process was invoked in one-shot non-interactive print mode (`-p`,
/// `--print`, `--prompt`), where interactive `ask_question` dialogs are not
/// available.
pub(crate) fn argv_has_noninteractive_prompt_flag(args: &[&str]) -> bool {
    let mut iter = args.iter().copied().skip(1);
    while let Some(arg) = iter.next() {
        if arg == "--" {
            break;
        }
        if matches!(arg, "-p" | "--print" | "-print" | "--prompt" | "-prompt")
            || arg.starts_with("-p=")
            || arg.starts_with("--print=")
            || arg.starts_with("-print=")
            || arg.starts_with("--prompt=")
            || arg.starts_with("-prompt=")
        {
            return true;
        }
        // Skip the value token of flags that consume a separate argument so e.g.
        // `agy -i "-p"` (interactive initial prompt literally "-p") is not
        // misclassified as print mode.
        if matches!(
            arg,
            "--add-dir"
                | "-add-dir"
                | "--agent"
                | "-agent"
                | "--conversation"
                | "-conversation"
                | "--effort"
                | "-effort"
                | "--hub-port"
                | "-hub-port"
                | "-i"
                | "--prompt-interactive"
                | "-prompt-interactive"
                | "--input-format"
                | "-input-format"
                | "--json-schema"
                | "-json-schema"
                | "--log-file"
                | "-log-file"
                | "--mode"
                | "-mode"
                | "--model"
                | "-model"
                | "--output-format"
                | "-output-format"
                | "--print-timeout"
                | "-print-timeout"
                | "--project"
                | "-project"
                | "-r"
                | "--resume"
                | "-resume"
                | "--settings"
                | "-settings"
        ) {
            let _ = iter.next();
        }
    }
    false
}

/// Parse exact NUL-delimited `argv[0..argc]` from a macOS `sysctl`
/// `CTL_KERN` / `KERN_PROCARGS2` buffer (`i32 argc` in native endian, followed
/// by `exec_path\0`, NUL alignment padding, and `argc` NUL-terminated argv
/// strings). Unlike `ps -o args=`, this preserves exact argument boundaries
/// even when interactive prompt text itself contains `-p`.
#[cfg_attr(not(target_os = "macos"), allow(dead_code))]
pub(crate) fn parse_macos_kern_procargs2(buf: &[u8]) -> Option<Vec<String>> {
    if buf.len() < 5 {
        return None;
    }
    let argc_raw = i32::from_ne_bytes(buf[0..4].try_into().ok()?);
    if argc_raw <= 0 || argc_raw > 4096 {
        return None;
    }
    let argc = argc_raw as usize;

    // Skip `exec_path\0` and any NUL padding bytes up to `argv[0]`.
    let exec_nul = buf[4..].iter().position(|b| *b == 0)?;
    let mut pos = 4 + exec_nul + 1;
    while pos < buf.len() && buf[pos] == 0 {
        pos += 1;
    }
    if pos >= buf.len() {
        return None;
    }

    let mut args = Vec::with_capacity(argc.min(32));
    for _ in 0..argc {
        if pos >= buf.len() {
            break;
        }
        let end = buf[pos..]
            .iter()
            .position(|b| *b == 0)
            .map(|rel| pos + rel)
            .unwrap_or(buf.len());
        let arg = std::str::from_utf8(&buf[pos..end]).ok()?;
        args.push(arg.to_string());
        pos = end + 1;
    }
    (!args.is_empty()).then_some(args)
}

#[cfg(all(not(test), target_os = "macos"))]
fn macos_pid_argv(pid: u32) -> Option<Vec<String>> {
    let Ok(pid_i32) = libc::c_int::try_from(pid) else {
        return None;
    };
    let mut mib = [libc::CTL_KERN, libc::KERN_PROCARGS2, pid_i32];
    let mut size: libc::size_t = 0;
    let rc1 = unsafe {
        libc::sysctl(
            mib.as_mut_ptr(),
            3,
            std::ptr::null_mut(),
            &mut size,
            std::ptr::null_mut(),
            0,
        )
    };
    if rc1 != 0 || size == 0 || size > 1024 * 1024 {
        return None;
    }
    let mut alloc_size: libc::size_t = size.saturating_add(64);
    let mut buf = vec![0u8; alloc_size];
    let rc2 = unsafe {
        libc::sysctl(
            mib.as_mut_ptr(),
            3,
            buf.as_mut_ptr().cast::<libc::c_void>(),
            &mut alloc_size,
            std::ptr::null_mut(),
            0,
        )
    };
    if rc2 != 0 || alloc_size == 0 {
        return None;
    }
    parse_macos_kern_procargs2(&buf[..alloc_size.min(buf.len())])
}

#[cfg(all(not(test), target_os = "macos"))]
fn macos_parent_pid(pid: u32) -> Option<u32> {
    let out = Command::new("ps")
        .args(["-o", "ppid=", "-p", &pid.to_string()])
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    String::from_utf8_lossy(&out.stdout)
        .trim()
        .parse::<u32>()
        .ok()
}

fn is_agy_executable_name(prog: &str) -> bool {
    let base = Path::new(prog)
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or(prog);
    base == "agy" || base.starts_with("antigravity")
}

pub(crate) fn owning_agy_is_noninteractive() -> bool {
    if env::var("AGY_CLI_NONINTERACTIVE_HEADLESS")
        .ok()
        .is_some_and(|v| {
            let t = v.trim();
            !t.is_empty() && t != "0"
        })
    {
        return true;
    }
    #[cfg(test)]
    {
        env::var("TINYATB_TEST_NONINTERACTIVE_AGY").ok().as_deref() == Some("1")
    }
    #[cfg(not(test))]
    {
        #[cfg(target_os = "linux")]
        {
            let Some(pid) = detect_owning_agy_pid() else {
                return false;
            };
            let Ok(raw) = fs::read(format!("/proc/{pid}/cmdline")) else {
                return false;
            };
            let mut parts: Vec<&str> = raw
                .split(|b| *b == 0)
                .filter_map(|s| std::str::from_utf8(s).ok())
                .collect();
            while parts.last().is_some_and(|s| s.is_empty()) {
                parts.pop();
            }
            let Some(prog) = parts.first().copied() else {
                return false;
            };
            if !is_agy_executable_name(prog) {
                return false;
            }
            argv_has_noninteractive_prompt_flag(&parts)
        }
        #[cfg(target_os = "macos")]
        {
            let mut pid = unsafe { libc::getppid() } as u32;
            for _ in 0..4 {
                if pid <= 1 {
                    break;
                }
                if let Some(words) = macos_pid_argv(pid) {
                    if is_agy_executable_name(&words[0]) {
                        let refs: Vec<&str> = words.iter().map(String::as_str).collect();
                        return argv_has_noninteractive_prompt_flag(&refs);
                    }
                }
                let Some(ppid) = macos_parent_pid(pid) else {
                    break;
                };
                pid = ppid;
            }
            false
        }
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        {
            false
        }
    }
}

fn ends_inside_unclosed_code_fence(text: &str) -> bool {
    let mut active_fence: Option<(char, usize)> = None;
    for line in text.lines() {
        let trimmed = line.trim_start();
        let fence_char = if trimmed.starts_with("```") {
            Some('`')
        } else if trimmed.starts_with("~~~") {
            Some('~')
        } else {
            None
        };
        let Some(ch) = fence_char else {
            continue;
        };
        let count = trimmed.chars().take_while(|c| *c == ch).count();
        let rest = &trimmed[count * ch.len_utf8()..];
        match active_fence {
            None => {
                if ch != '`' || !rest.contains('`') {
                    active_fence = Some((ch, count));
                }
            }
            Some((open_ch, open_len)) => {
                if ch == open_ch && count >= open_len && rest.trim().is_empty() {
                    active_fence = None;
                }
            }
        }
    }
    active_fence.is_some()
}

fn line_ends_with_colon(line: &str) -> bool {
    let stripped = line.trim_end().trim_end_matches(['*', '_']).trim_end();
    stripped.ends_with('：') || stripped.ends_with(':')
}

/// Detect when the model intended to follow up a prose summary with an
/// `ask_question` call (ending the message with a colon-terminated choice or
/// confirmation lead-in like `请确认：` or `请在下方选择…：`), but emitted EOS
/// without any `tool_calls`.
pub(crate) fn looks_like_omitted_ask_question(text: &str) -> bool {
    const CHOICE_CUES: &[&str] = &[
        "请确认",
        "确认一下",
        "跟您确认",
        "向您确认",
        "请你确认",
        "请您确认",
        "请选择",
        "请选",
        "请在下方",
        "下方选择",
        "选一下",
        "选哪",
        "选择哪",
        "请拍板",
        "请决定",
        "请指示",
        "您的选择",
        "你的选择",
        "按哪套",
        "按哪种",
        "哪套方案",
        "哪种方案",
        "如下选项",
        "以下选项",
        "please choose",
        "please select",
        "please confirm",
        "select below",
        "choose below",
        "select an option",
        "choose an option",
        "confirm below",
        "your choice",
    ];

    let trimmed = text.trim();
    if trimmed.is_empty() || ends_inside_unclosed_code_fence(trimmed) {
        return false;
    }

    let mut non_empty_rev = trimmed
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .rev();
    let Some(last_line) = non_empty_rev.next() else {
        return false;
    };
    let prev_line = non_empty_rev.next();

    if last_line.starts_with("```") || last_line.starts_with("~~~") || last_line.starts_with('|') {
        return false;
    }
    if !line_ends_with_colon(last_line) {
        return false;
    }
    // Consecutive non-heading colon-ended lines indicate fill-in-the-blank
    // templates or checklists (e.g. `审批人：\n审批单号：`), not a dangling prose
    // lead-in. A Markdown heading like `### 下一步：\n\n请选择部署方案：` is a
    // section header rather than a blank form field and must still be allowed.
    if prev_line.is_some_and(|prev| !prev.starts_with('#') && line_ends_with_colon(prev)) {
        return false;
    }

    let has_cue = |line: &str| {
        let lower = line.to_ascii_lowercase();
        CHOICE_CUES.iter().any(|cue| lower.contains(cue))
    };
    // Require the choice cue on the colon-ended line itself, or on an
    // immediately preceding Markdown section heading (`### ...请拍板`).
    has_cue(last_line) || prev_line.is_some_and(|prev| prev.starts_with('#') && has_cue(prev))
}

#[derive(Debug, Default)]
struct TurnStopInspection {
    saw_turn_boundary: bool,
    prev_turn_ended: Option<bool>,
    saw_auto_recover: bool,
    question_blocked_stop: bool,
    question_asked_without_subsequent_work: bool,
    last_step_has_tool_calls: bool,
    last_step_is_plain_planner_response: bool,
    last_planner_content: Option<String>,
    last_planner_truncated_content: bool,
    last_planner_step_index: Option<i64>,
    last_planner_created_at: Option<String>,
}

impl TurnStopInspection {
    fn observe_line(&mut self, line: &str) {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            return;
        }
        let Ok(record) = serde_json::from_str::<Value>(trimmed) else {
            return;
        };
        let record_type = record.get("type").and_then(Value::as_str).unwrap_or("");
        match record_type {
            "USER_INPUT" => {
                self.reset_for_new_turn();
            }
            "SYSTEM_MESSAGE" => {
                let content = record.get("content").and_then(Value::as_str).unwrap_or("");
                if content.contains("[Message] timestamp=") {
                    // Only treat `[Message] timestamp=` as starting a new wakeup
                    // turn when the preceding turn had already ended (or at the
                    // start of the slice); mid-turn background notifications
                    // arriving right after GENERIC tool results must not reset
                    // in-turn markers.
                    if self.prev_turn_ended.unwrap_or(true) {
                        self.reset_for_new_turn();
                    }
                } else if content.contains(AUTO_RECOVER_MARKER) {
                    self.saw_auto_recover = true;
                    self.prev_turn_ended = Some(false);
                }
            }
            "PLANNER_RESPONSE" => {
                let tool_calls = record.get("tool_calls").and_then(Value::as_array);
                let has_tools = tool_calls.is_some_and(|arr| !arr.is_empty());
                if has_tools {
                    if let Some(arr) = tool_calls {
                        let called_question = arr.iter().any(|tc| {
                            matches!(
                                tc.get("name").and_then(Value::as_str),
                                Some("ask_question" | "AskUserQuestion")
                            )
                        });
                        let called_work_tool = arr.iter().any(|tc| {
                            !matches!(
                                tc.get("name").and_then(Value::as_str),
                                Some("ask_question" | "AskUserQuestion" | "update_steps") | None
                            )
                        });
                        if called_question {
                            self.question_asked_without_subsequent_work = true;
                        } else if called_work_tool {
                            self.question_asked_without_subsequent_work = false;
                        }
                    }
                    self.last_step_has_tool_calls = true;
                    self.last_step_is_plain_planner_response = false;
                    self.last_planner_content = None;
                    self.last_planner_truncated_content = false;
                    self.last_planner_step_index = None;
                    self.last_planner_created_at = None;
                    self.prev_turn_ended = Some(false);
                } else {
                    self.last_step_has_tool_calls = false;
                    self.last_step_is_plain_planner_response = true;
                    self.last_planner_content = record
                        .get("content")
                        .and_then(Value::as_str)
                        .map(str::to_string);
                    self.last_planner_truncated_content = record
                        .get("truncated_fields")
                        .and_then(Value::as_array)
                        .is_some_and(|arr| arr.iter().any(|v| v.as_str() == Some("content")));
                    self.last_planner_step_index = record.get("step_index").and_then(Value::as_i64);
                    self.last_planner_created_at = record
                        .get("created_at")
                        .or_else(|| record.get("timestamp"))
                        .and_then(Value::as_str)
                        .map(str::to_string);
                    self.prev_turn_ended = Some(true);
                }
            }
            "GENERIC" => {
                self.last_step_has_tool_calls = false;
                self.last_step_is_plain_planner_response = false;
                self.prev_turn_ended = Some(false);
                let content = record.get("content").and_then(Value::as_str).unwrap_or("");
                if content.contains("Nobody answered `ask_question`")
                    || content.contains("so `ask_question` was denied")
                    || content.contains("was stopped while waiting for `ask_question`")
                {
                    self.question_blocked_stop = true;
                }
            }
            _ => {}
        }
    }

    fn reset_for_new_turn(&mut self) {
        self.saw_turn_boundary = true;
        self.prev_turn_ended = Some(false);
        self.saw_auto_recover = false;
        self.question_blocked_stop = false;
        self.question_asked_without_subsequent_work = false;
        self.last_step_has_tool_calls = false;
        self.last_step_is_plain_planner_response = false;
        self.last_planner_content = None;
        self.last_planner_truncated_content = false;
        self.last_planner_step_index = None;
        self.last_planner_created_at = None;
    }
}

fn resolve_full_planner_content_inner(
    transcript_path: &Path,
    step_index: Option<i64>,
    created_at: Option<&str>,
    allow_unindexed_last: bool,
) -> Option<String> {
    if step_index.is_none() && created_at.is_none() && !allow_unindexed_last {
        return None;
    }
    let full_path = transcript_path.with_file_name("transcript_full.jsonl");
    let mut file = fs::File::open(&full_path).ok()?;
    let len = file.metadata().ok()?.len();
    let offset = len.saturating_sub(TRANSCRIPT_TAIL_SCAN_BYTES);
    file.seek(SeekFrom::Start(offset)).ok()?;
    let mut buf = Vec::new();
    file.read_to_end(&mut buf).ok()?;
    let slice = if offset > 0 {
        match buf.iter().position(|b| *b == b'\n') {
            Some(pos) => &buf[pos + 1..],
            None => &[][..],
        }
    } else {
        &buf[..]
    };

    let extract_match = |line: &str| -> Option<String> {
        let record = serde_json::from_str::<Value>(line.trim()).ok()?;
        if record.get("type").and_then(Value::as_str) != Some("PLANNER_RESPONSE") {
            return None;
        }
        if let Some(target_idx) = step_index {
            if record.get("step_index").and_then(Value::as_i64) != Some(target_idx) {
                return None;
            }
        }
        if let Some(target_ts) = created_at {
            let rec_ts = record
                .get("created_at")
                .or_else(|| record.get("timestamp"))
                .and_then(Value::as_str);
            if rec_ts != Some(target_ts) {
                return None;
            }
        }
        record
            .get("content")
            .and_then(Value::as_str)
            .map(str::to_string)
    };

    let mut found = None;
    if !slice.is_empty() {
        let text = String::from_utf8_lossy(slice);
        for line in text.lines() {
            if let Some(c) = extract_match(line) {
                found = Some(c);
            }
        }
    }
    if found.is_some() || offset == 0 {
        return found;
    }

    // Fallback stream from byte 0 when a backlogged sliced Stop references a
    // record older than the last 512 KB of `transcript_full.jsonl`. Do not
    // break early when `created_at` is absent because `step_index` can repeat
    // across resumed `agy` sessions — taking the latest match avoids returning
    // a stale hours-old entry.
    let full_file = fs::File::open(&full_path).ok()?;
    for line in BufReader::new(full_file).lines().map_while(Result::ok) {
        if let Some(c) = extract_match(&line) {
            found = Some(c);
            if step_index.is_some() && created_at.is_some() {
                break;
            }
        }
    }
    found
}

fn resolve_full_planner_content(
    transcript_path: &Path,
    step_index: Option<i64>,
    created_at: Option<&str>,
) -> Option<String> {
    resolve_full_planner_content_inner(transcript_path, step_index, created_at, true)
}

fn hydrate_truncated_summary_from_full(
    transcript_path: &Path,
    summary: &mut TranscriptSummary,
    allow_unindexed_last: bool,
) {
    if !summary.last_assistant_truncated && !summary.post_auto_recover_truncated {
        return;
    }
    if !transcript_path
        .with_file_name("transcript_full.jsonl")
        .is_file()
    {
        // Legacy or cleaned sessions without `transcript_full.jsonl` can never
        // be hydrated; keep `unhydrated_truncation == false` so the compact
        // summary still caches instead of re-reading multi-MB transcripts.
        return;
    }
    let mut resolved_last: Option<String> = None;
    if summary.last_assistant_truncated {
        if let Some(full) = resolve_full_planner_content_inner(
            transcript_path,
            summary.last_assistant_step_index,
            summary.last_assistant_created_at.as_deref(),
            allow_unindexed_last,
        ) {
            let trimmed = full.trim();
            if !trimmed.is_empty() {
                summary.last_assistant_text = Some(truncate_chars(trimmed, MAX_PREVIEW_CHARS));
                summary.full_last_assistant_text =
                    Some(truncate_chars(trimmed, MAX_FULL_ANSWER_CHARS));
                resolved_last = Some(trimmed.to_string());
            }
        } else {
            summary.unhydrated_truncation = true;
        }
    }
    if summary.post_auto_recover_truncated {
        let post_full = if summary.post_auto_recover_step_index.is_some()
            && summary.post_auto_recover_step_index == summary.last_assistant_step_index
            && summary.post_auto_recover_created_at == summary.last_assistant_created_at
        {
            resolved_last
        } else {
            resolve_full_planner_content_inner(
                transcript_path,
                summary.post_auto_recover_step_index,
                summary.post_auto_recover_created_at.as_deref(),
                allow_unindexed_last,
            )
        };
        if let Some(full) = post_full {
            let trimmed = full.trim();
            if !trimmed.is_empty() {
                summary.post_auto_recover_full_text =
                    Some(truncate_chars(trimmed, MAX_FULL_ANSWER_CHARS));
            }
        } else {
            summary.unhydrated_truncation = true;
        }
    }
}

fn inspect_transcript_for_stop_recovery(transcript_path: &Path) -> Option<TurnStopInspection> {
    let mut file = fs::File::open(transcript_path).ok()?;
    let len = file.metadata().ok()?.len();
    let offset = len.saturating_sub(TRANSCRIPT_TAIL_SCAN_BYTES);
    file.seek(SeekFrom::Start(offset)).ok()?;
    let mut buf = Vec::new();
    file.read_to_end(&mut buf).ok()?;
    let slice = if offset > 0 {
        match buf.iter().position(|b| *b == b'\n') {
            Some(pos) => &buf[pos + 1..],
            None => &[][..],
        }
    } else {
        &buf[..]
    };

    let mut insp = TurnStopInspection::default();
    if !slice.is_empty() {
        let text = String::from_utf8_lossy(slice);
        for line in text.lines() {
            insp.observe_line(line);
        }
    }

    // If a single turn exceeded 512 KB of tool outputs so the tail slice did
    // not reach back to the turn boundary, stream from byte 0 so an earlier
    // `[tinyATB auto-recover]` or denied `ask_question` in the same turn is
    // never missed.
    if offset > 0 && !insp.saw_turn_boundary {
        let full_file = fs::File::open(transcript_path).ok()?;
        let reader = BufReader::new(full_file);
        insp = TurnStopInspection::default();
        for line in reader.lines() {
            let Ok(line) = line else {
                break;
            };
            insp.observe_line(&line);
        }
    }

    if insp.last_step_is_plain_planner_response && insp.last_planner_truncated_content {
        if let Some(full) = resolve_full_planner_content(
            transcript_path,
            insp.last_planner_step_index,
            insp.last_planner_created_at.as_deref(),
        ) {
            insp.last_planner_content = Some(full);
        }
    }
    Some(insp)
}

fn record_auto_recover_stamp(
    conversation_id: &str,
    fingerprint: &str,
    transcript_bytes: Option<u64>,
    now: u64,
) -> bool {
    let Ok(state_dir) = state_dir_path() else {
        return false;
    };
    if fs::create_dir_all(&state_dir).is_err() {
        return false;
    }
    let lock_path = state_dir.join("auto-recover.lock");
    let Ok(lock_file) = fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(&lock_path)
    else {
        return false;
    };
    if FileExt::lock_exclusive(&lock_file).is_err() {
        return false;
    }

    let stamp_path = state_dir.join("auto-recover.json");
    let mut map = fs::read_to_string(&stamp_path)
        .ok()
        .and_then(|raw| serde_json::from_str::<Value>(&raw).ok())
        .and_then(|v| v.as_object().cloned())
        .unwrap_or_default();

    if map
        .get(conversation_id)
        .and_then(|entry| entry.get("fp"))
        .and_then(Value::as_str)
        == Some(fingerprint)
    {
        let _ = FileExt::unlock(&lock_file);
        return false;
    }

    let cutoff = now.saturating_sub(AUTO_RECOVER_STAMP_TTL_MS);
    map.retain(|_, entry| {
        entry
            .get("at")
            .and_then(Value::as_u64)
            .is_some_and(|at| at >= cutoff)
    });
    map.insert(
        conversation_id.to_string(),
        json!({
            "fp": fingerprint,
            "bytes": transcript_bytes,
            "at": now
        }),
    );
    while map.len() > AUTO_RECOVER_STAMP_MAX_ENTRIES {
        let oldest_key = map
            .iter()
            .min_by_key(|(_, v)| v.get("at").and_then(Value::as_u64).unwrap_or(0))
            .map(|(k, _)| k.clone());
        if let Some(k) = oldest_key {
            map.remove(&k);
        } else {
            break;
        }
    }

    let tmp_path = state_dir.join(format!(".auto-recover.json.tmp.{}", std::process::id()));
    let wrote = serde_json::to_vec(&Value::Object(map))
        .ok()
        .and_then(|bytes| fs::write(&tmp_path, bytes).ok())
        .and_then(|()| fs::rename(&tmp_path, &stamp_path).ok())
        .is_some();
    if !wrote {
        let _ = fs::remove_file(&tmp_path);
    }
    let _ = FileExt::unlock(&lock_file);
    wrote
}

fn lookup_auto_recover_bytes(conversation_id: &str) -> Option<u64> {
    let state_dir = state_dir_path().ok()?;
    let raw = fs::read_to_string(state_dir.join("auto-recover.json")).ok()?;
    let val = serde_json::from_str::<Value>(&raw).ok()?;
    val.get(conversation_id)
        .and_then(|entry| entry.get("bytes"))
        .and_then(Value::as_u64)
}

fn parse_post_offset_assistant_text(
    transcript_path: &Path,
    start_bytes: u64,
    end_bytes: Option<u64>,
    now: u64,
) -> Option<String> {
    let mut file = fs::File::open(transcript_path).ok()?;
    let file_len = file.metadata().ok()?.len();
    let limit = end_bytes.unwrap_or(file_len).min(file_len);
    if limit <= start_bytes {
        return None;
    }
    file.seek(SeekFrom::Start(start_bytes)).ok()?;
    let mut buf = Vec::new();
    file.take(limit - start_bytes).read_to_end(&mut buf).ok()?;
    let raw = String::from_utf8_lossy(&buf);
    let mut slice_summary = parse_transcript_summary_str(&raw, now);
    hydrate_truncated_summary_from_full(transcript_path, &mut slice_summary, false);
    slice_summary.full_last_assistant_text
}

pub(crate) fn resolve_hook_transcript_path(
    payload: &Value,
    conversation_id: &str,
) -> Option<PathBuf> {
    payload
        .get("transcriptPath")
        .or_else(|| payload.get("transcript_path"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(PathBuf::from)
        .or_else(|| {
            if conversation_id.is_empty()
                || conversation_id.contains('/')
                || conversation_id.contains('\\')
                || conversation_id == "."
                || conversation_id == ".."
            {
                return None;
            }
            let candidate = agy_brain_dir()
                .ok()?
                .join(conversation_id)
                .join(".system_generated")
                .join("logs")
                .join("transcript.jsonl");
            candidate.is_file().then_some(candidate)
        })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CoachingMode {
    InteractiveAway,
    InteractiveBack,
    ManualPrint,
    HeadlessReply,
}

/// Return the most recent `[tinyATB ... mode]` coaching directive persisted in
/// `transcript.jsonl`, so any subsequent transition between modes (`Away ->
/// Print -> Back`, `Away -> Print -> HeadlessReply`, etc.) emits a one-time
/// superseding notice and never leaves a stale directive active.
pub(crate) fn last_transcript_coaching_mode(transcript_path: &Path) -> Option<CoachingMode> {
    fn classify_mode_tag(line: &str) -> Option<CoachingMode> {
        let Ok(record) = serde_json::from_str::<Value>(line.trim()) else {
            return None;
        };
        if record.get("type").and_then(Value::as_str) != Some("SYSTEM_MESSAGE") {
            return None;
        };
        let content = record.get("content").and_then(Value::as_str)?;
        if content.contains("[tinyATB back mode]") {
            Some(CoachingMode::InteractiveBack)
        } else if content.contains("[tinyATB print mode]") {
            Some(CoachingMode::ManualPrint)
        } else if content.contains("[tinyATB headless reply mode]") {
            Some(CoachingMode::HeadlessReply)
        } else if content.contains("[tinyATB away mode]") {
            Some(CoachingMode::InteractiveAway)
        } else {
            None
        }
    }

    let mut file = fs::File::open(transcript_path).ok()?;
    let len = file.metadata().ok()?.len();
    let offset = len.saturating_sub(TRANSCRIPT_TAIL_SCAN_BYTES);
    file.seek(SeekFrom::Start(offset)).ok()?;
    let mut buf = Vec::new();
    file.read_to_end(&mut buf).ok()?;
    let slice = if offset > 0 {
        match buf.iter().position(|b| *b == b'\n') {
            Some(pos) => &buf[pos + 1..],
            None => &[][..],
        }
    } else {
        &buf[..]
    };

    let mut last_tag: Option<CoachingMode> = None;
    if !slice.is_empty() {
        let text = String::from_utf8_lossy(slice);
        for line in text.lines() {
            if let Some(mode) = classify_mode_tag(line) {
                last_tag = Some(mode);
            }
        }
    }
    if last_tag.is_some() || offset == 0 {
        return last_tag;
    }

    let full_file = fs::File::open(transcript_path).ok()?;
    for line in BufReader::new(full_file).lines().map_while(Result::ok) {
        if let Some(mode) = classify_mode_tag(&line) {
            last_tag = Some(mode);
        }
    }
    last_tag
}

fn should_auto_recover_omitted_question(
    payload: &Value,
    conversation_id: &str,
    bridge_turn_id: Option<&str>,
    transcript_path: Option<&Path>,
    transcript_bytes: Option<u64>,
    now: u64,
) -> bool {
    if bridge_turn_id.is_some()
        || owning_agy_is_noninteractive()
        || !crate::approvals::away_mode_active()
    {
        return false;
    }
    let term_reason = payload
        .get("terminationReason")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim();
    if !matches!(
        term_reason,
        "NO_TOOL_CALL" | "EXECUTOR_TERMINATION_REASON_NO_TOOL_CALL"
    ) {
        return false;
    }
    if payload
        .get("error")
        .and_then(Value::as_str)
        .is_some_and(|e| !e.trim().is_empty())
    {
        return false;
    }
    if payload
        .get("continuationActive")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        return false;
    }

    let final_output = payload
        .get("finalModelOutput")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());

    let candidate_text: String = if let Some(path) = transcript_path.filter(|p| p.is_file()) {
        let Some(insp) = inspect_transcript_for_stop_recovery(path) else {
            return false;
        };
        if insp.saw_auto_recover
            || insp.question_blocked_stop
            || insp.question_asked_without_subsequent_work
            || insp.last_step_has_tool_calls
        {
            return false;
        }
        if let Some(direct) = final_output {
            direct.to_string()
        } else if insp.last_step_is_plain_planner_response {
            match insp.last_planner_content {
                Some(text) if !text.trim().is_empty() => text,
                _ => return false,
            }
        } else {
            return false;
        }
    } else if let Some(direct) = final_output {
        direct.to_string()
    } else {
        return false;
    };

    if !looks_like_omitted_ask_question(&candidate_text) {
        return false;
    }

    let mut hasher = Sha256::new();
    hasher.update(format!("{transcript_bytes:?}:").as_bytes());
    hasher.update(candidate_text.trim().as_bytes());
    let fp: String = hasher
        .finalize()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    record_auto_recover_stamp(conversation_id, &fp, transcript_bytes, now)
}

pub(crate) fn write_hook_event_from_reader<R: Read>(reader: &mut R, now: u64) -> Result<Value> {
    let mut raw = String::new();
    reader
        .take(MAX_HOOK_EVENT_BYTES + 1)
        .read_to_string(&mut raw)
        .context("failed to read Antigravity hook payload from stdin")?;
    if raw.len() as u64 > MAX_HOOK_EVENT_BYTES {
        bail!("hook payload exceeded {MAX_HOOK_EVENT_BYTES} bytes");
    }
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(json!({}));
    }
    let payload: Value = serde_json::from_str(trimmed).context("hook payload is not valid JSON")?;
    let event_name = payload
        .get("hookEventName")
        .or_else(|| payload.get("hook_event_name"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_string();
    let conversation_id = payload
        .get("conversationId")
        .or_else(|| payload.get("session_id"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_string();
    if event_name.is_empty() || conversation_id.is_empty() {
        return Ok(json!({}));
    }

    // Ignore subagent child events (`invoke_subagent` conversations carry their
    // own conversationId while rootConversationId names the parent).
    if let Some(root_id) = payload
        .get("rootConversationId")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if root_id != conversation_id {
            return Ok(json!({}));
        }
    }

    let bridge_turn_id = env::var(BRIDGE_TURN_ENV)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());

    let resolved_transcript_path = resolve_hook_transcript_path(&payload, &conversation_id);

    let transcript_bytes = resolved_transcript_path
        .as_deref()
        .and_then(|p| fs::metadata(p).ok())
        .map(|m| m.len());

    let auto_recover = event_name == "Stop"
        && should_auto_recover_omitted_question(
            &payload,
            &conversation_id,
            bridge_turn_id.as_deref(),
            resolved_transcript_path.as_deref(),
            transcript_bytes,
            now,
        );

    let spool_dir = events_spool_dir()?;
    fs::create_dir_all(&spool_dir)?;
    let event_uid = generate_session_uuid()?;
    let file_name = format!("{now:016}-{event_uid}.json");
    let final_path = spool_dir.join(&file_name);
    let tmp_path = spool_dir.join(format!(".{file_name}.tmp.{}", std::process::id()));

    // Record the live owning `agy` process identity (when not a headless turn)
    // so `/threads` can report 🖥 Window vs 🫥 Background vs 💤 Idle accurately.
    let (proc_path, proc_inode, proc_boot) = if bridge_turn_id.is_none() {
        if let Some(owner_pid) = detect_owning_agy_pid() {
            let p = format!("/proc/{owner_pid}");
            let (ino, stamp) = socket_identity(&p);
            (Some(p), ino, stamp)
        } else {
            (None, None, None)
        }
    } else {
        (None, None, None)
    };

    let recover_after_bytes = if event_name == "Stop"
        && !auto_recover
        && payload
            .get("continuationActive")
            .and_then(Value::as_bool)
            .unwrap_or(false)
    {
        lookup_auto_recover_bytes(&conversation_id)
            .filter(|b| transcript_bytes.map_or(true, |cur| cur >= *b))
    } else {
        None
    };

    // Always spool the Stop envelope (even when auto-recovering!) so any
    // preceding analysis report is sliced at `transcriptBytes` and delivered to
    // Telegram before/alongside the recovered `ask_question` buttons, rather
    // than being lost if the post-answer response is a short confirmation.
    let envelope = json!({
        "eventUid": event_uid,
        "receivedAt": now,
        "hookEventName": event_name,
        "conversationId": conversation_id,
        "bridgeTurnId": bridge_turn_id,
        "transcriptBytes": transcript_bytes,
        "recoverAfterBytes": recover_after_bytes,
        "messagingSocket": proc_path,
        "socketInode": proc_inode,
        "socketBootId": proc_boot,
        "payload": payload
    });
    let mut bytes = serde_json::to_vec(&envelope)?;
    bytes.push(b'\n');
    fs::write(&tmp_path, bytes)?;
    fs::rename(&tmp_path, &final_path)?;

    if auto_recover {
        return Ok(json!({
            "decision": "continue",
            "reason": AUTO_RECOVER_REASON
        }));
    }

    // Antigravity parses hook stdout with strict protojson for
    // `SessionStartHookResult` / `StopHookResult`, so return `{}`.
    Ok(json!({}))
}

pub(crate) fn requeue_due_future_entries(now: u64) -> Result<usize> {
    let future_dir = spool_future_dir()?;
    if !future_dir.is_dir() {
        return Ok(0);
    }
    let spool_dir = events_spool_dir()?;
    fs::create_dir_all(&spool_dir)?;
    let mut moved = 0usize;
    for entry in fs::read_dir(&future_dir)? {
        let Ok(entry) = entry else { continue };
        let path = entry.path();
        if path.extension().and_then(|e| e.to_str()) != Some("json") {
            continue;
        }
        let Ok(raw) = fs::read_to_string(&path) else {
            continue;
        };
        let Ok(envelope) = serde_json::from_str::<Value>(&raw) else {
            continue;
        };
        let received_at = envelope
            .get("receivedAt")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        if received_at <= now.saturating_add(FUTURE_DRIFT_TOLERANCE_MS) {
            if let Some(name) = path.file_name() {
                if fs::rename(&path, spool_dir.join(name)).is_ok() {
                    moved += 1;
                }
            }
        }
    }
    Ok(moved)
}

pub(crate) fn clear_resolved_socket_quarantines(_conn: &Connection) -> Result<usize> {
    Ok(0)
}

pub(crate) fn peek_session_sockets(conn: &Connection, now: u64) -> Result<usize> {
    let spool_dir = events_spool_dir()?;
    if !spool_dir.is_dir() {
        return Ok(0);
    }
    let mut recorded = 0usize;
    for entry in fs::read_dir(&spool_dir)? {
        let Ok(entry) = entry else { continue };
        let path = entry.path();
        if path.extension().and_then(|e| e.to_str()) != Some("json") {
            continue;
        }
        let Ok(raw) = fs::read_to_string(&path) else {
            continue;
        };
        let Ok(envelope) = serde_json::from_str::<Value>(&raw) else {
            continue;
        };
        let Some(conv_id) = envelope
            .get("conversationId")
            .or_else(|| envelope.pointer("/payload/conversationId"))
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
        else {
            continue;
        };
        let root_conv_id = envelope
            .pointer("/payload/rootConversationId")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());
        if let Some(root_id) = root_conv_id {
            if root_id != conv_id {
                // Child subagent: never register as a top-level socket or bind
                // a `/new` turn to a child subagent UUID.
                if let Some(turn_id) = envelope.get("bridgeTurnId").and_then(Value::as_str) {
                    let _ = crate::state::rebind_bridge_turn_thread_id(conn, turn_id, root_id);
                }
                continue;
            }
        }
        if let Some(turn_id) = envelope.get("bridgeTurnId").and_then(Value::as_str) {
            let _ = crate::state::rebind_bridge_turn_thread_id(conn, turn_id, conv_id);
        }
        if let Some(socket) = session_socket_from_envelope(&envelope) {
            let received_at = envelope
                .get("receivedAt")
                .and_then(Value::as_u64)
                .unwrap_or(now);
            if received_at <= now.saturating_add(FUTURE_DRIFT_TOLERANCE_MS) {
                crate::state::record_session_messaging_socket(
                    conn,
                    conv_id,
                    &socket,
                    received_at.min(now),
                    now,
                )?;
                recorded += 1;
            }
        }
    }
    Ok(recorded)
}

fn session_socket_from_envelope(envelope: &Value) -> Option<SessionSocket> {
    let path = envelope
        .get("messagingSocket")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|v| !v.is_empty())?;
    Some(SessionSocket {
        path: path.to_string(),
        inode: envelope.get("socketInode").and_then(Value::as_u64),
        boot_id: envelope
            .get("socketBootId")
            .and_then(Value::as_str)
            .map(str::to_string),
    })
}

type SpoolIngest = (
    Vec<BridgeThreadSnapshot>,
    BTreeMap<String, (SessionSocket, u64)>,
    Vec<(String, String)>,
    usize,
    Vec<PathBuf>,
);

fn ingest_spool_events(now: u64) -> Result<SpoolIngest> {
    let _ = requeue_due_future_entries(now);
    let spool_dir = events_spool_dir()?;
    if !spool_dir.is_dir() {
        return Ok((Vec::new(), BTreeMap::new(), Vec::new(), 0, Vec::new()));
    }
    let mut paths = Vec::new();
    for entry in fs::read_dir(&spool_dir)? {
        let Ok(entry) = entry else { continue };
        let path = entry.path();
        if path
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|n| !n.starts_with('.') && n.ends_with(".json"))
        {
            paths.push(path);
        }
    }
    paths.sort();
    paths.truncate(MAX_SPOOL_EVENTS_PER_CYCLE);

    let mut by_session: BTreeMap<String, BridgeThreadSnapshot> = BTreeMap::new();
    let mut carried: Vec<BridgeThreadSnapshot> = Vec::new();
    let mut sockets: BTreeMap<String, (SessionSocket, u64)> = BTreeMap::new();
    let mut turn_bindings: Vec<(String, String)> = Vec::new();
    let mut consumed = 0usize;
    let mut held = Vec::new();

    for path in paths {
        let Ok(raw) = fs::read_to_string(&path) else {
            continue;
        };
        let Ok(envelope) = serde_json::from_str::<Value>(&raw) else {
            let dead_dir = spool_dead_letter_dir()?;
            fs::create_dir_all(&dead_dir)?;
            if let Some(name) = path.file_name() {
                let _ = fs::rename(&path, dead_dir.join(name));
            }
            continue;
        };
        let Some(received_at_raw) = envelope.get("receivedAt").and_then(Value::as_u64) else {
            let dead_dir = spool_dead_letter_dir()?;
            fs::create_dir_all(&dead_dir)?;
            if let Some(name) = path.file_name() {
                let _ = fs::rename(&path, dead_dir.join(name));
            }
            continue;
        };
        if received_at_raw > now.saturating_add(FUTURE_DRIFT_TOLERANCE_MS) {
            let future_dir = spool_future_dir()?;
            fs::create_dir_all(&future_dir)?;
            if let Some(name) = path.file_name() {
                let _ = fs::rename(&path, future_dir.join(name));
            }
            continue;
        }
        let received_at = received_at_raw.min(now);
        let payload = envelope.get("payload").cloned().unwrap_or(Value::Null);
        let event_name = envelope
            .get("hookEventName")
            .or_else(|| payload.get("hookEventName"))
            .or_else(|| payload.get("hook_event_name"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let session_id = envelope
            .get("conversationId")
            .or_else(|| payload.get("conversationId"))
            .or_else(|| payload.get("session_id"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_string();

        consumed += 1;
        held.push(path);

        if session_id.is_empty() {
            continue;
        }
        // Filter child subagent conversations.
        if let Some(root_id) = payload
            .get("rootConversationId")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            if root_id != session_id {
                continue;
            }
        }
        let bridge_turn_id = envelope
            .get("bridgeTurnId")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());
        if let Some(turn_id) = bridge_turn_id {
            turn_bindings.push((turn_id.to_string(), session_id.clone()));
        }
        if let Some(socket) = session_socket_from_envelope(&envelope) {
            sockets.insert(session_id.clone(), (socket, received_at));
        }

        let transcript_path = payload
            .get("transcriptPath")
            .or_else(|| payload.get("transcript_path"))
            .and_then(Value::as_str)
            .map(PathBuf::from)
            .filter(|p| p.is_file())
            .or_else(|| {
                find_session_file(&session_id)
                    .ok()
                    .flatten()
                    .map(|info| info.path)
            });
        let transcript_bytes = envelope.get("transcriptBytes").and_then(Value::as_u64);
        let summary = transcript_path
            .as_deref()
            .and_then(|p| parse_transcript_summary_up_to(p, transcript_bytes, now).ok())
            .unwrap_or_default();

        let payload_cwd = payload
            .get("cwd")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .or_else(|| {
                payload
                    .get("workspacePaths")
                    .and_then(Value::as_array)
                    .and_then(|arr| arr.first())
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string)
            });
        let event_uid = envelope
            .get("eventUid")
            .and_then(Value::as_str)
            .map(str::to_string);

        let base = by_session.remove(&session_id);
        if let Some(prev) = base.clone() {
            if prev.last_turn_status.as_deref() == Some("completed")
                || (prev.pending_prompt.is_some()
                    && prev.updated_at.is_some_and(|at| at >= received_at))
            {
                carried.push(prev);
            }
        }

        let snapshot = match event_name.as_str() {
            "Stop" => {
                let reason = payload
                    .get("terminationReason")
                    .and_then(Value::as_str)
                    .unwrap_or("NO_TOOL_CALL");
                // Bridge-owned headless turns (`bridge_turn_id.is_some()`) have
                // their completion authoritatively delivered by `process_bridge_turns`
                // from the `--output-format json` log under `origin = "bridge"`,
                // so `/away` must not pre-push a partial/away-scoped duplicate.
                if reason == "USER_CANCELED" || bridge_turn_id.is_some() {
                    BridgeThreadSnapshot {
                        thread_id: session_id.clone(),
                        name: summary
                            .name
                            .or_else(|| base.as_ref().and_then(|b| b.name.clone())),
                        cwd: summary
                            .cwd
                            .or(payload_cwd)
                            .or_else(|| base.as_ref().and_then(|b| b.cwd.clone())),
                        updated_at: Some(received_at),
                        status_type: "idle".to_string(),
                        status_flags: Vec::new(),
                        last_turn_status: None,
                        last_preview: summary.last_assistant_text,
                        pending_prompt: None,
                        event_uid,
                    }
                } else {
                    let error_preview = payload
                        .get("error")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|e| !e.is_empty())
                        .map(|e| format!("⚠️ Stopped ({reason}): {e}"))
                        .or_else(|| (reason == "ERROR").then(|| "⚠️ Stopped (ERROR)".to_string()));
                    let recover_after = envelope
                        .get("recoverAfterBytes")
                        .and_then(Value::as_u64)
                        .filter(|b| transcript_bytes.map_or(true, |cur| cur >= *b));
                    let is_after_recover = summary.after_auto_recover || recover_after.is_some();
                    let base_text = if summary.after_auto_recover {
                        summary.post_auto_recover_full_text
                    } else if let Some(start_b) = recover_after {
                        transcript_path.as_deref().and_then(|p| {
                            parse_post_offset_assistant_text(p, start_b, transcript_bytes, now)
                        })
                    } else {
                        summary.full_last_assistant_text
                    };
                    let full_preview = match (base_text, error_preview) {
                        (Some(text), Some(err)) => Some(format!("{text}\n\n{err}")),
                        (Some(text), None) => Some(text),
                        (None, err) => err,
                    };
                    let (last_turn_status, last_preview) =
                        if is_after_recover && full_preview.is_none() {
                            // Stop #1 already pushed the pre-recovery report; if the
                            // continuation produced no new assistant prose or error,
                            // avoid emitting a blank/duplicate completion bubble while
                            // preserving the cached preview for `/threads`.
                            (None, summary.last_assistant_text)
                        } else {
                            (Some("completed".to_string()), full_preview)
                        };
                    BridgeThreadSnapshot {
                        thread_id: session_id.clone(),
                        name: summary
                            .name
                            .or_else(|| base.as_ref().and_then(|b| b.name.clone())),
                        cwd: summary
                            .cwd
                            .or(payload_cwd)
                            .or_else(|| base.as_ref().and_then(|b| b.cwd.clone())),
                        updated_at: Some(received_at),
                        status_type: "idle".to_string(),
                        status_flags: Vec::new(),
                        last_turn_status,
                        last_preview,
                        pending_prompt: None,
                        event_uid,
                    }
                }
            }
            "SessionStart" => BridgeThreadSnapshot {
                thread_id: session_id.clone(),
                name: summary.name,
                cwd: summary.cwd.or(payload_cwd),
                updated_at: Some(received_at),
                status_type: "active".to_string(),
                status_flags: Vec::new(),
                last_turn_status: None,
                last_preview: summary.last_assistant_text,
                pending_prompt: None,
                event_uid,
            },
            _ => {
                if let Some(base) = base {
                    by_session.insert(session_id, base);
                }
                continue;
            }
        };
        by_session.insert(session_id, snapshot);
    }

    carried.extend(by_session.into_values());
    Ok((carried, sockets, turn_bindings, consumed, held))
}

type ExistingThreadState = (Option<String>, Option<(PendingPrompt, i64)>);

fn existing_thread_state(conn: &Connection, thread_id: &str) -> Result<ExistingThreadState> {
    let last_turn_status: Option<String> = conn
        .query_row(
            "SELECT last_turn_status FROM threads_cache WHERE thread_id = ?1",
            params![thread_id],
            |row| row.get(0),
        )
        .optional()?
        .flatten();
    let pending: Option<(PendingPrompt, i64)> = conn
        .query_row(
            "SELECT prompt_id, prompt_kind, prompt_status, question, transcript_bytes, notification_type, revision
             FROM pending_prompts WHERE thread_id = ?1",
            params![thread_id],
            |row| {
                Ok((
                    PendingPrompt {
                        prompt_id: row.get(0)?,
                        kind: row.get(1)?,
                        status: row.get(2)?,
                        question: {
                            let q: String = row.get(3)?;
                            (!q.is_empty()).then_some(q)
                        },
                        transcript_bytes: row.get::<_, Option<i64>>(4)?.map(|b| b as u64),
                        notification_type: row.get(5)?,
                    },
                    row.get(6)?,
                ))
            },
        )
        .optional()?;
    Ok((last_turn_status, pending))
}

pub(crate) fn sync_state_from_sessions(
    conn: &Connection,
    config: &DaemonConfig,
    now: u64,
    limit: u64,
    record_deliveries: bool,
) -> Result<Value> {
    let (hook_snapshots, sockets, turn_bindings, consumed, held_spool_entries) =
        ingest_spool_events(now)?;
    for (turn_id, real_conv_id) in &turn_bindings {
        let _ = crate::state::rebind_bridge_turn_thread_id(conn, turn_id, real_conv_id);
    }
    for (session_id, (socket, received_at)) in &sockets {
        crate::state::record_session_messaging_socket(conn, session_id, socket, *received_at, now)?;
    }
    let hook_thread_ids = hook_snapshots
        .iter()
        .map(|s| s.thread_id.clone())
        .collect::<BTreeSet<_>>();
    let reconcile = reconcile_thread_snapshots(conn, now, hook_snapshots, record_deliveries)?;

    let scan_limit = config
        .agy
        .as_ref()
        .map(|agy| agy.session_scan_limit)
        .unwrap_or(50)
        .min(limit.max(1));
    let mut threads = reconcile
        .get("threads")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    for info in list_session_files(scan_limit)? {
        if hook_thread_ids.contains(&info.session_id) {
            continue;
        }
        let (mut snapshot, source) = scan_snapshot(&info, now);
        let Some((source, read_from)) = source else {
            continue;
        };
        let (last_turn_status, pending) = existing_thread_state(conn, &info.session_id)?;
        snapshot.last_turn_status = last_turn_status;
        let resolved = pending
            .as_ref()
            .filter(|(prompt, _)| prompt_resolved_in_transcript(prompt, &info.path))
            .map(|(_, revision)| *revision);
        snapshot.pending_prompt = pending
            .filter(|_| resolved.is_none())
            .map(|(prompt, _)| prompt);
        let path = info.path.clone();
        let still_current = move || file_unchanged_since(&path, read_from);
        if upsert_thread_snapshot(
            conn,
            &snapshot,
            now,
            source,
            resolved,
            Some(&still_current),
            None,
        )? == crate::state::SnapshotWrite::Applied
        {
            threads.push(thread_snapshot_json(&snapshot));
        }
    }

    let mut result = json!({
        "synced": threads.len(),
        "threads": threads,
        "overtaken": reconcile.get("overtaken").cloned().unwrap_or_else(|| json!([])),
        "events": reconcile.get("events").cloned().unwrap_or_else(|| json!([])),
        "away": reconcile.get("away").cloned().unwrap_or(Value::Bool(false)),
        "spoolConsumed": consumed
    });
    let filter = parse_event_filter(Some(&config.events));
    let mut notifiable = Vec::new();
    for event in watch_events_from_sync_result(&result, None) {
        let event_type = event.get("type").and_then(Value::as_str);
        let passes_filter = filter
            .as_ref()
            .map_or(true, |f| event_type.map(|t| f.contains(t)).unwrap_or(false));
        if passes_filter {
            notifiable.push(event);
        }
    }
    let enqueued = crate::daemon::enqueue_daemon_notification_events(conn, &notifiable, now)?;
    for path in held_spool_entries {
        if let Err(error) = fs::remove_file(&path) {
            if error.kind() != ErrorKind::NotFound {
                eprintln!(
                    "tinyatb: could not release hook spool entry {} ({error}); it will be retried",
                    path.display()
                );
            }
        }
    }
    if let Some(object) = result.as_object_mut() {
        object.insert("enqueued".to_string(), json!(enqueued));
    }
    Ok(result)
}

// ---------------------------------------------------------------------------
// Watch event helpers

pub(crate) fn parse_event_filter(input: Option<&str>) -> Option<BTreeSet<String>> {
    let raw = input?.trim();
    if raw.is_empty() || raw == "*" || raw.eq_ignore_ascii_case("all") {
        return None;
    }
    let set: BTreeSet<String> = raw
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect();
    (!set.is_empty()).then_some(set)
}

pub(crate) fn filter_watch_events(
    events: &[Value],
    filter: Option<&BTreeSet<String>>,
) -> Vec<Value> {
    let Some(filter) = filter else {
        return events.to_vec();
    };
    events
        .iter()
        .filter(|event| {
            event
                .get("type")
                .and_then(Value::as_str)
                .is_some_and(|t| filter.contains(t))
        })
        .cloned()
        .collect()
}

pub(crate) fn watch_thread_error_event(error: &anyhow::Error, now: u64) -> Value {
    json!({
        "type": "thread_error",
        "updatedAt": now,
        "error": format!("{error:#}")
    })
}

pub(crate) fn watch_events_from_sync_result(
    sync_result: &Value,
    filter: Option<&BTreeSet<String>>,
) -> Vec<Value> {
    let mut threads_by_uid: HashMap<String, Value> = HashMap::new();
    let mut threads_by_id: HashMap<String, Value> = HashMap::new();
    for key in ["overtaken", "threads"] {
        if let Some(list) = sync_result.get(key).and_then(Value::as_array) {
            for thread in list {
                if let Some(uid) = thread.get("eventUid").and_then(Value::as_str) {
                    if !uid.is_empty() {
                        threads_by_uid.insert(uid.to_string(), thread.clone());
                    }
                }
                if let Some(id) = thread.get("threadId").and_then(Value::as_str) {
                    if key == "threads" || !threads_by_id.contains_key(id) {
                        threads_by_id.insert(id.to_string(), thread.clone());
                    }
                }
            }
        }
    }
    let raw_events = sync_result
        .get("events")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let mut enriched = Vec::with_capacity(raw_events.len());
    for mut event in raw_events {
        if event.get("thread").is_none() {
            let by_uid = event
                .get("eventUid")
                .and_then(Value::as_str)
                .filter(|uid| !uid.is_empty())
                .and_then(|uid| threads_by_uid.get(uid))
                .cloned();
            let matched = by_uid.or_else(|| {
                let id = event.get("threadId").and_then(Value::as_str)?;
                let mut fallback = threads_by_id.get(id)?.clone();
                if let Some(event_preview) = event.get("lastPreview").cloned() {
                    if !event_preview.is_null() {
                        if let Some(t_obj) = fallback.as_object_mut() {
                            t_obj.insert("lastPreview".to_string(), event_preview);
                        }
                    }
                }
                Some(fallback)
            });
            if let Some(thread) = matched {
                if let Some(obj) = event.as_object_mut() {
                    obj.insert("thread".to_string(), thread);
                }
            }
        }
        enriched.push(event);
    }
    filter_watch_events(&enriched, filter)
}

// ---------------------------------------------------------------------------
// Process supervision & cgroup v2 ownership

#[cfg(test)]
#[allow(dead_code)]
pub(crate) mod test_spawn {
    use std::sync::Mutex;

    pub(crate) type SpawnRecord = (String, Vec<String>, Option<String>);
    pub(crate) static RECORDED: Mutex<Vec<SpawnRecord>> = Mutex::new(Vec::new());

    pub(crate) fn take() -> Vec<SpawnRecord> {
        std::mem::take(&mut RECORDED.lock().expect("test spawn lock"))
    }
}

#[cfg_attr(test, allow(dead_code))]
pub(crate) mod turn_cgroup {
    use std::fs;
    use std::io::ErrorKind;
    use std::path::{Path, PathBuf};

    fn own_cgroup_dir() -> Option<PathBuf> {
        let raw = fs::read_to_string("/proc/self/cgroup").ok()?;
        let rel = raw
            .lines()
            .find_map(|line| line.strip_prefix("0::"))?
            .trim();
        if rel.is_empty() || rel == "/" {
            return None;
        }
        Some(PathBuf::from(format!("/sys/fs/cgroup{rel}")))
    }

    pub(crate) fn instance_tag() -> String {
        use sha2::{Digest, Sha256};
        let dir = crate::state::state_dir_path()
            .ok()
            .and_then(|p| fs::canonicalize(&p).ok().or(Some(p)))
            .unwrap_or_else(|| PathBuf::from(".tinyatb"));
        let digest = Sha256::digest(dir.to_string_lossy().as_bytes());
        digest.iter().take(4).map(|b| format!("{b:02x}")).collect()
    }

    pub(crate) fn instance_turn_prefix() -> String {
        format!("turn-{}-", instance_tag())
    }

    pub(crate) fn owner_root() -> Option<PathBuf> {
        if let Ok(root) = std::env::var("TINYATB_CGROUP_ROOT") {
            let root = PathBuf::from(root);
            return root.is_dir().then_some(root);
        }
        #[cfg(test)]
        {
            None
        }
        #[cfg(not(test))]
        {
            // When TINYATB_STATE_DIR is overridden (a separate instance), stay
            // in this process's own delegated cgroup rather than borrowing the
            // default `tinyatb.service` cgroup.
            if std::env::var_os("TINYATB_STATE_DIR").is_some() {
                return own_cgroup_dir().filter(|dir| dir.is_dir());
            }
            let uid = unsafe { libc::getuid() };
            let service = PathBuf::from(format!(
                "/sys/fs/cgroup/user.slice/user-{uid}.slice/user@{uid}.service/app.slice/tinyatb.service"
            ));
            if service.is_dir() {
                return Some(service);
            }
            own_cgroup_dir().filter(|dir| dir.is_dir())
        }
    }

    pub(crate) fn create(turn_id: &str) -> Option<PathBuf> {
        let dir = owner_root()?.join(format!("{}{turn_id}", instance_turn_prefix()));
        match fs::create_dir(&dir) {
            Ok(()) => Some(dir),
            Err(err) if err.kind() == ErrorKind::AlreadyExists => Some(dir),
            Err(_) => None,
        }
    }

    pub(crate) fn validated(path: &str, turn_id: &str) -> Option<PathBuf> {
        let dir = PathBuf::from(path);
        let expected = format!("{}{turn_id}", instance_turn_prefix());
        if path.contains("..") {
            return None;
        }
        let allowed_root = if let Ok(root) = std::env::var("TINYATB_CGROUP_ROOT") {
            dir.starts_with(PathBuf::from(root))
        } else if let Some(root) = owner_root() {
            dir.starts_with(&root) || dir.starts_with("/sys/fs/cgroup/")
        } else {
            #[cfg(test)]
            {
                false
            }
            #[cfg(not(test))]
            {
                dir.starts_with("/sys/fs/cgroup/")
            }
        };
        if !allowed_root {
            return None;
        }
        let name = dir.file_name()?.to_str()?;
        if name != expected {
            return None;
        }
        Some(dir)
    }

    pub(crate) fn kill(dir: &Path) -> bool {
        fs::write(dir.join("cgroup.kill"), "1").is_ok()
    }

    pub(crate) fn populated(dir: &Path) -> Option<bool> {
        match fs::read_to_string(dir.join("cgroup.events")) {
            Ok(events) => Some(events.lines().any(|line| line.trim() == "populated 1")),
            Err(err) if err.kind() == ErrorKind::NotFound => Some(false),
            Err(_) => None,
        }
    }

    pub(crate) fn confirmed_empty(dir: &Path, within: std::time::Duration) -> bool {
        let deadline = std::time::Instant::now() + within;
        loop {
            match populated(dir) {
                Some(false) => return true,
                Some(true) if std::time::Instant::now() < deadline => {
                    std::thread::sleep(std::time::Duration::from_millis(50))
                }
                _ => return false,
            }
        }
    }

    #[derive(Debug, Default)]
    pub(crate) struct SweepReport {
        pub(crate) removed: usize,
        pub(crate) stubborn: Vec<PathBuf>,
    }

    pub(crate) fn sweep_all(within: std::time::Duration) -> anyhow::Result<SweepReport> {
        use anyhow::Context as _;
        let mut report = SweepReport::default();
        let Some(root) = owner_root() else {
            if std::env::var_os("TINYATB_CGROUP_ROOT").is_some() {
                anyhow::bail!("the configured cgroup root is not a usable directory");
            }
            return Ok(report);
        };
        let entries = fs::read_dir(&root).with_context(|| {
            format!("failed to enumerate turn objects under {}", root.display())
        })?;
        let prefix = instance_turn_prefix();
        for entry in entries {
            let entry = entry
                .with_context(|| format!("failed to read an entry under {}", root.display()))?;
            let name = entry.file_name();
            let Some(name) = name.to_str() else { continue };
            if !name.starts_with(&prefix) {
                continue;
            }
            let dir = entry.path();
            let _ = kill(&dir);
            if confirmed_empty(&dir, within) && remove(&dir) {
                report.removed += 1;
            } else {
                report.stubborn.push(dir);
            }
        }
        Ok(report)
    }

    /// Sweep every `cgroup_path` recorded in this instance's own `bridge_turns`
    /// table — handles the case where a custom systemd service created turn
    /// cgroups under its service slice while CLI `reset` / `uninstall` runs
    /// from an interactive terminal cgroup.
    pub(crate) fn sweep_recorded_paths(
        paths: &[String],
        within: std::time::Duration,
    ) -> SweepReport {
        let mut report = SweepReport::default();
        let prefix = instance_turn_prefix();
        for raw in paths {
            let dir = PathBuf::from(raw);
            if !dir.exists() {
                continue;
            }
            let Some(name) = dir.file_name().and_then(|n| n.to_str()) else {
                report.stubborn.push(dir);
                continue;
            };
            // Never signal another instance's cgroup (e.g. if `state.db` was
            // copied from a different state directory). If that foreign cgroup
            // is still populated, report it stubborn so we refuse to proceed
            // blindly without ever touching the foreign instance's processes.
            if !name.starts_with(&prefix) {
                if populated(&dir) != Some(false) {
                    report.stubborn.push(dir);
                }
                continue;
            }
            if raw.contains("..") {
                report.stubborn.push(dir);
                continue;
            }
            let allowed = if let Ok(root) = std::env::var("TINYATB_CGROUP_ROOT") {
                dir.starts_with(PathBuf::from(root))
            } else {
                #[cfg(test)]
                {
                    false
                }
                #[cfg(not(test))]
                {
                    dir.starts_with("/sys/fs/cgroup/")
                }
            };
            if !allowed {
                if populated(&dir) != Some(false) {
                    report.stubborn.push(dir);
                }
                continue;
            }
            let _ = kill(&dir);
            if confirmed_empty(&dir, within) && remove(&dir) {
                report.removed += 1;
            } else {
                report.stubborn.push(dir);
            }
        }
        report
    }

    pub(crate) fn remove(dir: &Path) -> bool {
        match fs::remove_dir(dir) {
            Ok(()) => true,
            Err(err) if err.kind() == ErrorKind::NotFound => true,
            Err(_) => false,
        }
    }
}

#[cfg_attr(test, allow(dead_code))]
mod turn_children {
    use std::process::Child;
    use std::sync::Mutex;

    pub(super) struct RunningTurn {
        pub(super) turn_id: String,
        pub(super) child: Child,
    }

    pub(super) static RUNNING: Mutex<Vec<RunningTurn>> = Mutex::new(Vec::new());

    pub(super) fn take(turn_id: &str) -> Option<RunningTurn> {
        let mut running = RUNNING.lock().expect("turn children lock");
        let index = running.iter().position(|entry| entry.turn_id == turn_id)?;
        Some(running.remove(index))
    }

    pub(super) fn put_back(entry: RunningTurn) {
        RUNNING.lock().expect("turn children lock").push(entry);
    }
}

#[cfg(test)]
#[allow(dead_code)]
pub(crate) mod test_kill {
    use std::cell::{Cell, RefCell};

    thread_local! {
        static KILLED: RefCell<Vec<u32>> = const { RefCell::new(Vec::new()) };
        static OUTCOME: Cell<Option<super::KillOutcome>> = const { Cell::new(None) };
    }

    pub(crate) fn record(pid: u32) {
        KILLED.with(|killed| killed.borrow_mut().push(pid));
    }

    pub(crate) fn forced_outcome() -> Option<super::KillOutcome> {
        OUTCOME.with(Cell::get)
    }

    pub(crate) fn take() -> Vec<u32> {
        KILLED.with(RefCell::take)
    }

    pub(crate) struct OutcomeGuard;

    impl OutcomeGuard {
        pub(crate) fn set(outcome: super::KillOutcome) -> Self {
            OUTCOME.with(|cell| cell.set(Some(outcome)));
            OutcomeGuard
        }
    }

    impl Drop for OutcomeGuard {
        fn drop(&mut self) {
            OUTCOME.with(|cell| cell.set(None));
        }
    }
}

fn ps_value(pid: u32, field: &str) -> Option<String> {
    let output = Command::new("ps")
        .args(["-o", field, "-p", &pid.to_string()])
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let value = String::from_utf8_lossy(&output.stdout).trim().to_string();
    (!value.is_empty()).then_some(value)
}

fn process_exe_path(pid: u32) -> Option<String> {
    fs::read_link(format!("/proc/{pid}/exe"))
        .ok()
        .map(|path| path.display().to_string())
}

pub(crate) fn process_start_ticks(pid: u32) -> Option<String> {
    let stat = fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let rest = stat.rsplit_once(')')?.1;
    rest.split_whitespace().nth(19).map(str::to_string)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Liveness {
    Ended,
    Alive,
    Unknown,
}

fn incarnation_liveness(pid: u32, expected_ticks: &str) -> Liveness {
    match fs::read_to_string(format!("/proc/{pid}/stat")) {
        Ok(stat) => liveness_from_stat(&stat, expected_ticks),
        Err(error) if error.kind() == ErrorKind::NotFound => Liveness::Ended,
        Err(_) => Liveness::Unknown,
    }
}

fn liveness_from_stat(stat: &str, expected_ticks: &str) -> Liveness {
    let Some(rest) = stat.rsplit_once(')').map(|(_, rest)| rest) else {
        return Liveness::Unknown;
    };
    let mut fields = rest.split_whitespace();
    let Some(state) = fields.next() else {
        return Liveness::Unknown;
    };
    if state == "Z" {
        return Liveness::Ended;
    }
    match fields.nth(18) {
        Some(ticks) if ticks == expected_ticks => Liveness::Alive,
        Some(_) => Liveness::Ended,
        None => Liveness::Unknown,
    }
}

fn current_boot_id() -> Option<String> {
    fs::read_to_string("/proc/sys/kernel/random/boot_id")
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

#[derive(Debug, Clone, Default)]
pub(crate) struct ProcessIdentity {
    pub(crate) lstart: Option<String>,
    pub(crate) pgid: Option<u32>,
    pub(crate) exe: Option<String>,
    pub(crate) start_ticks: Option<String>,
    pub(crate) boot_id: Option<String>,
}

pub(crate) fn capture_process_identity(pid: Option<u32>) -> ProcessIdentity {
    let Some(pid) = pid.filter(|pid| *pid > 0) else {
        return ProcessIdentity::default();
    };
    ProcessIdentity {
        lstart: ps_value(pid, "lstart="),
        #[cfg(unix)]
        pgid: Some(pid),
        #[cfg(not(unix))]
        pgid: ps_value(pid, "pgid=").and_then(|v| v.trim().parse::<u32>().ok()),
        exe: process_exe_path(pid),
        start_ticks: process_start_ticks(pid),
        boot_id: current_boot_id(),
    }
}

#[cfg_attr(test, allow(dead_code))]
fn incomplete_spawn_identity(identity: &ProcessIdentity) -> Option<&'static str> {
    if identity.pgid.is_none() {
        return Some("no process group id");
    }
    #[cfg(target_os = "linux")]
    {
        if identity.start_ticks.is_none() {
            return Some("no starttime ticks from /proc");
        }
        if identity.boot_id.is_none() {
            return Some("no boot id");
        }
    }
    None
}

#[cfg_attr(test, allow(dead_code))]
pub(crate) fn verified_restart_identity(turn: &crate::state::BridgeTurn, pid: u32) -> bool {
    let (Some(expected_boot), Some(expected_ticks), Some(expected_pgid)) = (
        turn.boot_id.as_deref(),
        turn.proc_start_ticks.as_deref(),
        turn.pgid,
    ) else {
        return false;
    };
    if current_boot_id().as_deref() != Some(expected_boot) {
        return false;
    }
    if process_start_ticks(pid).as_deref() != Some(expected_ticks) {
        return false;
    }
    expected_pgid == pid
}

#[cfg_attr(test, allow(dead_code))]
fn signal_process_group(pgid: u32, sig: i32) -> bool {
    if pgid == 0 {
        return false;
    }
    unsafe { libc::killpg(pgid as libc::pid_t, sig) == 0 }
}

#[cfg_attr(test, allow(dead_code))]
pub(crate) fn terminate_process_group(
    pid: u32,
    mut child: Option<&mut std::process::Child>,
) -> bool {
    let _ = signal_process_group(pid, libc::SIGTERM);
    if let Some(c) = child.as_deref_mut() {
        let start = std::time::Instant::now();
        while start.elapsed() < Duration::from_millis(500) {
            if matches!(c.try_wait(), Ok(Some(_))) {
                return true;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    }
    let _ = signal_process_group(pid, libc::SIGKILL);
    if let Some(c) = child {
        let start = std::time::Instant::now();
        while start.elapsed() < Duration::from_secs(2) {
            if matches!(c.try_wait(), Ok(Some(_))) {
                return true;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        false
    } else {
        true
    }
}

pub(crate) fn group_liveness(pgid: u32) -> Liveness {
    #[cfg(test)]
    if let Some(forced) = test_group_probe::injected() {
        return forced;
    }
    if pgid == 0 {
        return Liveness::Unknown;
    }
    let result = unsafe { libc::killpg(pgid as libc::pid_t, 0) };
    let errno = (result != 0)
        .then(|| std::io::Error::last_os_error().raw_os_error())
        .flatten();
    if result == 0 {
        return Liveness::Alive;
    }
    match errno {
        Some(libc::ESRCH) => Liveness::Ended,
        Some(libc::EPERM) => Liveness::Alive,
        _ => Liveness::Unknown,
    }
}

#[cfg(test)]
#[allow(dead_code)]
pub(crate) mod test_group_probe {
    use super::Liveness;
    use std::cell::Cell;

    thread_local! {
        static FORCED: Cell<Option<Liveness>> = const { Cell::new(None) };
    }

    pub(crate) fn injected() -> Option<Liveness> {
        FORCED.with(Cell::get)
    }

    pub(crate) struct ProbeGuard;

    impl ProbeGuard {
        pub(crate) fn set(liveness: Liveness) -> Self {
            FORCED.with(|cell| cell.set(Some(liveness)));
            ProbeGuard
        }
    }

    impl Drop for ProbeGuard {
        fn drop(&mut self) {
            FORCED.with(|cell| cell.set(None));
        }
    }
}

#[cfg_attr(test, allow(dead_code))]
fn confirm_reaped_leader(pid: u32, ticks: Option<&str>, pgid: Option<u32>) -> KillOutcome {
    match (ticks, pgid) {
        (Some(ticks), Some(pgid)) => confirm_group_gone(pid, pgid, ticks, Duration::from_secs(2)),
        (None, Some(pgid)) => match group_liveness(pgid) {
            Liveness::Ended => KillOutcome::Terminated,
            _ => KillOutcome::Undetermined,
        },
        (_, None) => KillOutcome::Undetermined,
    }
}

#[cfg_attr(test, allow(dead_code))]
fn confirm_group_gone(
    pid: u32,
    pgid: u32,
    expected_ticks: &str,
    deadline: Duration,
) -> KillOutcome {
    let until = std::time::Instant::now() + deadline;
    loop {
        let leader = incarnation_liveness(pid, expected_ticks);
        let group = group_liveness(pgid);
        match (leader, group) {
            (Liveness::Ended, Liveness::Ended) => return KillOutcome::Terminated,
            (Liveness::Unknown, _) | (_, Liveness::Unknown) => return KillOutcome::Undetermined,
            _ if std::time::Instant::now() >= until => return KillOutcome::Undetermined,
            _ => std::thread::sleep(Duration::from_millis(100)),
        }
    }
}

#[cfg_attr(test, allow(dead_code))]
fn terminate_verified_group(pid: u32, pgid: u32, expected_ticks: &str) -> KillOutcome {
    if process_start_ticks(pid).as_deref() != Some(expected_ticks) {
        return KillOutcome::Undetermined;
    }
    let _ = signal_process_group(pgid, libc::SIGTERM);
    let _ = signal_process_group(pgid, libc::SIGKILL);
    confirm_group_gone(pid, pgid, expected_ticks, Duration::from_secs(2))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum KillOutcome {
    Terminated,
    Undetermined,
    Unverified,
}

pub(crate) fn kill_turn_process(turn: &crate::state::BridgeTurn) -> KillOutcome {
    if let Some(tag) = turn.instance_tag.as_deref() {
        if tag != turn_cgroup::instance_tag() {
            return KillOutcome::Unverified;
        }
    }
    #[cfg(test)]
    {
        test_kill::record(turn.pid.unwrap_or(0));
        test_kill::forced_outcome().unwrap_or(KillOutcome::Terminated)
    }
    #[cfg(not(test))]
    {
        if turn.instance_tag.is_none() {
            return KillOutcome::Unverified;
        }
        if let Some(raw_cgroup) = turn.cgroup_path.as_deref() {
            let Some(dir) = turn_cgroup::validated(raw_cgroup, &turn.turn_id) else {
                // Never fall back to raw PID/PGID signalling for a turn that
                // was created under cgroup supervision whose cgroup path does
                // not validate for this instance.
                return KillOutcome::Unverified;
            };
            let entry = turn_children::take(&turn.turn_id);
            let killed = turn_cgroup::kill(&dir);
            if let Some(mut entry) = entry {
                let started = std::time::Instant::now();
                let reaped = loop {
                    match entry.child.try_wait() {
                        Ok(Some(_)) | Err(_) => break true,
                        Ok(None) if started.elapsed() >= Duration::from_secs(2) => break false,
                        Ok(None) => std::thread::sleep(Duration::from_millis(100)),
                    }
                };
                if !reaped {
                    turn_children::put_back(entry);
                }
            }
            if !killed {
                return KillOutcome::Undetermined;
            }
            let deadline = std::time::Instant::now() + Duration::from_secs(2);
            loop {
                match turn_cgroup::populated(&dir) {
                    Some(false) => return KillOutcome::Terminated,
                    Some(true) if std::time::Instant::now() < deadline => {
                        std::thread::sleep(Duration::from_millis(100))
                    }
                    _ => return KillOutcome::Undetermined,
                }
            }
        }
        if let Some(mut entry) = turn_children::take(&turn.turn_id) {
            let pid = entry.child.id();
            let reaped = terminate_process_group(pid, Some(&mut entry.child));
            let confirmed = if reaped {
                confirm_reaped_leader(pid, turn.proc_start_ticks.as_deref(), turn.pgid)
            } else {
                KillOutcome::Undetermined
            };
            if confirmed == KillOutcome::Terminated {
                KillOutcome::Terminated
            } else if reaped {
                KillOutcome::Undetermined
            } else {
                turn_children::put_back(entry);
                KillOutcome::Undetermined
            }
        } else {
            let Some(pid) = turn.pid.filter(|pid| *pid > 0) else {
                return KillOutcome::Unverified;
            };
            match (turn.proc_start_ticks.as_deref(), turn.pgid) {
                (Some(ticks), Some(pgid)) if verified_restart_identity(turn, pid) => {
                    terminate_verified_group(pid, pgid, ticks)
                }
                _ => KillOutcome::Unverified,
            }
        }
    }
}

pub(crate) fn reap_finished_turn_processes() -> Vec<(String, Option<i32>)> {
    #[cfg(test)]
    {
        Vec::new()
    }
    #[cfg(not(test))]
    {
        let mut running = turn_children::RUNNING.lock().expect("turn children lock");
        let mut finished = Vec::new();
        running.retain_mut(|entry| match entry.child.try_wait() {
            Ok(Some(status)) => {
                finished.push((entry.turn_id.clone(), status.code()));
                false
            }
            Ok(None) => true,
            Err(_) => {
                finished.push((entry.turn_id.clone(), None));
                false
            }
        });
        finished
    }
}

// ---------------------------------------------------------------------------
// Terminal presence & tty discovery

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SessionTerminal {
    pub(crate) pid: u32,
    pub(crate) start: String,
    pub(crate) tty: PathBuf,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TerminalPresence {
    Window,
    Background,
    Unverified,
    Gone,
}

#[allow(dead_code)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SessionWindow {
    Window,
    Background,
    Unverified,
}

pub(crate) fn socket_identity(socket_path: &str) -> (Option<u64>, Option<String>) {
    #[cfg(unix)]
    {
        let pid = socket_path
            .strip_prefix("/proc/")
            .and_then(|s| s.parse::<u32>().ok())
            .or_else(|| {
                Path::new(socket_path)
                    .file_stem()
                    .and_then(|s| s.to_str())
                    .and_then(|s| s.parse::<u32>().ok())
            });
        if let Some(pid) = pid {
            let Some(ticks) = process_start_ticks(pid) else {
                return (None, None);
            };
            let Some(boot) = current_boot_id() else {
                return (None, None);
            };
            return (Some(u64::from(pid)), Some(format!("{boot}:{ticks}")));
        }
        use std::os::unix::fs::MetadataExt;
        let inode = fs::metadata(socket_path).ok().map(|m| m.ino());
        (inode, current_boot_id())
    }
    #[cfg(not(unix))]
    {
        let _ = socket_path;
        (None, None)
    }
}

fn pid_tty_path(pid: u32) -> Option<PathBuf> {
    for fd in [0, 1, 2] {
        let Ok(target) = fs::read_link(format!("/proc/{pid}/fd/{fd}")) else {
            continue;
        };
        let text = target.to_string_lossy();
        if text.starts_with("/dev/pts/") || text.starts_with("/dev/tty") {
            return Some(target);
        }
    }
    None
}

pub(crate) fn session_terminal_presence(
    conn: &rusqlite::Connection,
    thread_id: &str,
) -> Result<TerminalPresence> {
    let Some(socket) = crate::state::session_messaging_socket(conn, thread_id)? else {
        return Ok(TerminalPresence::Gone);
    };
    if !Path::new(&socket.path).exists() {
        return Ok(TerminalPresence::Gone);
    }
    let (Some(expected_inode), Some(expected_boot)) = (socket.inode, socket.boot_id) else {
        return Ok(TerminalPresence::Gone);
    };
    let (current_inode, current_boot) = socket_identity(&socket.path);
    if current_inode != Some(expected_inode)
        || current_boot.as_deref() != Some(expected_boot.as_str())
    {
        return Ok(TerminalPresence::Gone);
    }
    let pid = socket
        .path
        .strip_prefix("/proc/")
        .and_then(|s| s.parse::<u32>().ok());
    let Some(pid) = pid else {
        return Ok(TerminalPresence::Unverified);
    };
    if !Path::new(&format!("/proc/{pid}/fd")).is_dir() {
        return Ok(TerminalPresence::Unverified);
    }
    Ok(if pid_tty_path(pid).is_some() {
        TerminalPresence::Window
    } else {
        TerminalPresence::Background
    })
}

pub(crate) fn session_tty_path() -> Option<PathBuf> {
    #[cfg(test)]
    {
        None
    }
    #[cfg(not(test))]
    {
        if env::var_os(BRIDGE_TURN_ENV).is_some() {
            return None;
        }
        let pid = detect_owning_agy_pid()?;
        pid_tty_path(pid)
    }
}

pub(crate) fn session_terminal() -> Option<SessionTerminal> {
    #[cfg(test)]
    {
        if let Ok(raw) = env::var("TINYATB_TEST_SESSION_TERMINAL") {
            let mut parts = raw.splitn(3, ':');
            let pid = parts.next()?.parse::<u32>().ok()?;
            let start = parts.next()?.to_string();
            let tty = PathBuf::from(parts.next()?);
            return Some(SessionTerminal { pid, start, tty });
        }
        None
    }
    #[cfg(not(test))]
    {
        if env::var_os(BRIDGE_TURN_ENV).is_some() {
            return None;
        }
        let pid = detect_owning_agy_pid()?;
        let start = process_start_ticks(pid)?;
        let tty = pid_tty_path(pid)?;
        Some(SessionTerminal { pid, start, tty })
    }
}

pub(crate) fn current_session_window() -> SessionWindow {
    #[cfg(test)]
    {
        match env::var("TINYATB_TEST_SESSION_WINDOW").as_deref() {
            Ok("window") => SessionWindow::Window,
            Ok("background") => SessionWindow::Background,
            _ => SessionWindow::Unverified,
        }
    }
    #[cfg(not(test))]
    {
        if env::var_os(BRIDGE_TURN_ENV).is_some() {
            return SessionWindow::Background;
        }
        let Some(pid) = detect_owning_agy_pid() else {
            return SessionWindow::Unverified;
        };
        if !Path::new(&format!("/proc/{pid}/fd")).is_dir() {
            return SessionWindow::Unverified;
        }
        if pid_tty_path(pid).is_some() {
            SessionWindow::Window
        } else {
            SessionWindow::Background
        }
    }
}

/// Live socket injection placeholder: `agy` uses headless `agy -p --resume`
/// in Step 1 rather than a local Unix messaging socket, so returning `Ok(false)`
/// cleanly routes Telegram replies through `send_user_message`.
#[allow(dead_code)]
pub(crate) fn inject_into_live_session(_socket: &SessionSocket, _message: &str) -> Result<bool> {
    Ok(false)
}

// ---------------------------------------------------------------------------
// Headless `agy -p` turn spawning & result parsing

fn agy_config(config: &DaemonConfig) -> AgyConfig {
    config.agy.clone().unwrap_or_default()
}

enum SessionRef<'a> {
    Resume(&'a str),
    New,
}

fn headless_command_args(agy: &AgyConfig, message: &str, session: SessionRef<'_>) -> Vec<String> {
    let prefixed = if message.starts_with("telegram：") {
        message.to_string()
    } else {
        format!("telegram：{message}")
    };
    let mut args = vec![
        "-p".to_string(),
        prefixed,
        "--output-format".to_string(),
        "json".to_string(),
        "--disable-slash-commands".to_string(),
    ];
    match session {
        SessionRef::Resume(session_id) => {
            args.push("--conversation".to_string());
            args.push(session_id.to_string());
        }
        SessionRef::New => {
            // `agy -p` mints its own conversation UUID on new turns (passing an
            // unknown UUID to `--conversation` fails with "conversation not
            // found"). `SessionStart` and the JSON result rebind the turn row.
        }
    }
    match agy.execution_mode.as_str() {
        "dangerouslySkipPermissions" | "bypassPermissions" => {
            args.push("--dangerously-skip-permissions".to_string());
        }
        "auto" => {
            args.push("--mode".to_string());
            args.push("auto".to_string());
        }
        "accept-edits" | "acceptEdits" => {
            args.push("--mode".to_string());
            args.push("accept-edits".to_string());
        }
        "plan" => {
            args.push("--mode".to_string());
            args.push("plan".to_string());
        }
        _ => {}
    }
    if let Some(model) = agy
        .model
        .as_deref()
        .map(str::trim)
        .filter(|m| !m.is_empty())
    {
        args.push("--model".to_string());
        args.push(model.to_string());
    }
    args
}

fn persist_spawn_identity(
    conn: &Connection,
    turn_id: &str,
    pid: Option<u32>,
    identity: &ProcessIdentity,
) -> Result<()> {
    let mut last_err = None;
    for attempt in 0..3 {
        match crate::state::record_bridge_turn_spawn(
            conn,
            turn_id,
            pid,
            identity.lstart.as_deref(),
            identity.exe.as_deref(),
            identity.pgid,
            identity.start_ticks.as_deref(),
            identity.boot_id.as_deref(),
        ) {
            Ok(1) => return Ok(()),
            Ok(_) => {
                bail!(
                    "bridge turn {turn_id} was settled before its spawn identity could be recorded"
                )
            }
            Err(err) => {
                last_err = Some(err);
                if attempt < 2 {
                    std::thread::sleep(Duration::from_millis(40));
                }
            }
        }
    }
    Err(last_err.unwrap_or_else(|| anyhow::anyhow!("failed to persist spawn identity")))
}

fn settle_failed_turn(
    conn: &Connection,
    turn_id: &str,
    now: u64,
    cause: anyhow::Error,
) -> anyhow::Error {
    for attempt in 0..3 {
        match crate::state::settle_unwound_turn_failed(conn, turn_id, now) {
            Ok(()) => return cause,
            Err(err) => {
                if attempt == 2 {
                    return cause.context(format!(
                        "and failed to settle bridge_turns row {turn_id} as failed: {err:#}"
                    ));
                }
                std::thread::sleep(Duration::from_millis(30));
            }
        }
    }
    cause
}

fn settle_unwound_spawn(
    conn: &Connection,
    turn_id: &str,
    cleanup: KillOutcome,
    now: u64,
    cause: anyhow::Error,
) -> anyhow::Error {
    if cleanup == KillOutcome::Terminated {
        return settle_failed_turn(conn, turn_id, now, cause);
    }
    let _ = crate::state::set_failure_cleanup_marker(conn, turn_id);
    cause
}

#[cfg_attr(test, allow(dead_code))]
fn kill_spawned_child(
    turn_id: &str,
    pid: Option<u32>,
    ticks: Option<&str>,
    cgroup: Option<&Path>,
) -> KillOutcome {
    if let Some(dir) = cgroup {
        let killed = turn_cgroup::kill(dir);
        if let Some(mut entry) = turn_children::take(turn_id) {
            let _ = entry.child.wait();
        }
        if killed && turn_cgroup::confirmed_empty(dir, Duration::from_secs(2)) {
            let _ = turn_cgroup::remove(dir);
            return KillOutcome::Terminated;
        }
        return KillOutcome::Undetermined;
    }
    if let Some(mut entry) = turn_children::take(turn_id) {
        let p = entry.child.id();
        if terminate_process_group(p, Some(&mut entry.child)) {
            return confirm_reaped_leader(p, ticks, Some(p));
        }
        turn_children::put_back(entry);
        return KillOutcome::Undetermined;
    }
    if let (Some(p), Some(t)) = (pid, ticks) {
        return terminate_verified_group(p, p, t);
    }
    KillOutcome::Unverified
}

fn spawn_detached_headless(
    binary: &Path,
    args: &[String],
    cwd: Option<&str>,
    turn_id: &str,
    log_path: &Path,
    cgroup: Option<&Path>,
) -> Result<Option<u32>> {
    #[cfg(test)]
    {
        let _ = (binary, log_path, cgroup);
        test_spawn::RECORDED.lock().expect("test spawn lock").push((
            turn_id.to_string(),
            args.to_vec(),
            cwd.map(str::to_string),
        ));
        Ok(Some(42424))
    }
    #[cfg(not(test))]
    {
        if let Some(parent) = log_path.parent() {
            fs::create_dir_all(parent)?;
        }
        let stdout_file = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(log_path)
            .with_context(|| format!("failed to open turn log {}", log_path.display()))?;
        let stderr_file = stdout_file
            .try_clone()
            .context("failed to clone turn log descriptor")?;

        let abs_state_dir = state_dir_path()?;
        let mut command = Command::new(binary);
        command
            .args(args)
            .env(BRIDGE_TURN_ENV, turn_id)
            .env("TINYATB_STATE_DIR", &abs_state_dir)
            .env("AGY_CLI_NONINTERACTIVE_HEADLESS", "1")
            .stdin(Stdio::null())
            .stdout(Stdio::from(stdout_file))
            .stderr(Stdio::from(stderr_file));
        if let Some(cwd) = cwd.map(str::trim).filter(|c| !c.is_empty()) {
            command.current_dir(cwd);
        }

        #[cfg(unix)]
        {
            use std::os::unix::process::CommandExt;
            let cgroup_procs = cgroup.map(|dir| dir.join("cgroup.procs"));
            unsafe {
                command.pre_exec(move || {
                    if libc::setpgid(0, 0) != 0 {
                        return Err(std::io::Error::last_os_error());
                    }
                    if let Some(procs_path) = &cgroup_procs {
                        use std::io::Write as _;
                        let mut file = fs::OpenOptions::new().write(true).open(procs_path)?;
                        file.write_all(b"0")?;
                    }
                    Ok(())
                });
            }
        }

        let child = command
            .spawn()
            .with_context(|| format!("failed to spawn headless agy at {}", binary.display()))?;
        let pid = child.id();
        turn_children::RUNNING
            .lock()
            .expect("turn children lock")
            .push(turn_children::RunningTurn {
                turn_id: turn_id.to_string(),
                child,
            });
        Ok(Some(pid))
    }
}

#[allow(clippy::too_many_arguments)]
fn spawn_registered_headless(
    conn: &rusqlite::Connection,
    binary: &Path,
    args: &[String],
    cwd: Option<&str>,
    turn_id: &str,
    thread_id: &str,
    log_path: &Path,
    now: u64,
) -> Result<Option<u32>> {
    #[cfg(not(test))]
    let _spawn_permit = crate::daemon::hold_spawn_lock_shared()?;
    #[cfg(test)]
    let cgroup: Option<PathBuf> = None;
    #[cfg(not(test))]
    let cgroup = turn_cgroup::create(turn_id);
    #[cfg(all(target_os = "linux", not(test)))]
    if cgroup.is_none()
        && env::var("TINYATB_LEGACY_PROCESS_SUPERVISION")
            .ok()
            .as_deref()
            != Some("1")
    {
        bail!(
            "no cgroup v2 subtree is available for turn supervision; refusing to spawn an \
             unsupervisable process. Reinstall the daemon unit (Delegate=yes) or set \
             TINYATB_LEGACY_PROCESS_SUPERVISION=1 to accept the legacy killpg regime."
        );
    }

    let registered = (|| -> Result<()> {
        let tx = conn.unchecked_transaction()?;
        crate::state::register_bridge_turn(
            &tx,
            turn_id,
            thread_id,
            &log_path.display().to_string(),
            None,
            None,
            None,
            None,
            None,
            None,
            now,
        )?;
        if let Some(dir) = &cgroup {
            crate::state::record_turn_cgroup(&tx, turn_id, &dir.display().to_string())?;
        }
        tx.commit()?;
        Ok(())
    })();
    if let Err(err) = registered {
        if let Some(dir) = &cgroup {
            let _ = turn_cgroup::remove(dir);
        }
        return Err(err);
    }

    let pid = match spawn_detached_headless(binary, args, cwd, turn_id, log_path, cgroup.as_deref())
    {
        Ok(pid) => pid,
        Err(err) => {
            if let Some(dir) = &cgroup {
                let _ = turn_cgroup::remove(dir);
            }
            let _ = crate::state::mark_bridge_turn_pre_spawn_failed(conn, turn_id);
            return Err(settle_failed_turn(conn, turn_id, now, err));
        }
    };

    let identity = capture_process_identity(pid);
    #[cfg(not(test))]
    if let Some(missing) = incomplete_spawn_identity(&identity) {
        let cleanup = kill_spawned_child(
            turn_id,
            pid,
            identity.start_ticks.as_deref(),
            cgroup.as_deref(),
        );
        let err = anyhow::anyhow!(
            "the spawned turn's identity is incomplete ({missing}); terminated ({cleanup:?})"
        );
        return Err(settle_unwound_spawn(conn, turn_id, cleanup, now, err));
    }
    if let Err(err) = persist_spawn_identity(conn, turn_id, pid, &identity) {
        let cleanup = kill_spawned_child(
            turn_id,
            pid,
            identity.start_ticks.as_deref(),
            cgroup.as_deref(),
        );
        let err = err.context(format!(
            "could not record spawned turn identity; terminated ({cleanup:?})"
        ));
        return Err(settle_unwound_spawn(conn, turn_id, cleanup, now, err));
    }
    Ok(pid)
}

fn ensure_headless_hooks_ready(agy: &AgyConfig) -> Result<()> {
    // `--dangerously-skip-permissions` delegates all mutating tool authorization
    // to `tinyatb headless-approval-gate` in `hooks.json`. Never launch it
    // unless the active hooks file actually has the gate installed and enabled.
    // (`bypassPermissions` is the explicit opt-out, though `SessionStart` hooks
    // are still recommended for `/new` rebinding.)
    if agy.execution_mode != "bypassPermissions" {
        crate::hooks::verify_headless_hooks_installed()?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn existing_turn_spawn_result(
    conn: &rusqlite::Connection,
    turn_id: &str,
    action: &str,
    message: &str,
    cwd: Option<String>,
    agy: &AgyConfig,
    binary: &ResolvedBinary,
    now: u64,
) -> Result<Option<Value>> {
    let row: Option<(String, String, Option<i64>, String, i64)> = conn
        .query_row(
            "SELECT thread_id, log_path, pid, status, COALESCE(pre_spawn_failed, 0)
             FROM bridge_turns WHERE turn_id = ?1",
            params![turn_id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
        )
        .optional()?;
    let Some((recorded_tid, log_path, pid, status, pre_spawn_failed)) = row else {
        return Ok(None);
    };
    // Polarity-safe retry: `pre_spawn_failed` defaults to `0` (assumed started)
    // and is ONLY set to `1` when `Command::spawn()` itself returned `Err`
    // before any child process existed. If that write failed, `pre_spawn_failed`
    // remains `0` and fails closed rather than risking duplicate execution.
    if pre_spawn_failed == 1 && pid.is_none() && status == "failed" {
        conn.execute(
            "DELETE FROM bridge_turns WHERE turn_id = ?1 AND COALESCE(pre_spawn_failed, 0) = 1 AND pid IS NULL AND status = 'failed'",
            params![turn_id],
        )?;
        return Ok(None);
    }
    if status == "failed" {
        bail!("the headless turn for this Telegram message failed during startup; send a new message to retry");
    }
    let canonical_tid = crate::state::resolve_rebound_thread_id(conn, &recorded_tid)?;
    let pid_u32 = pid.and_then(|p| u32::try_from(p).ok());
    let delivery_status = if status == "running" {
        "turn_started"
    } else {
        status.as_str()
    };
    Ok(Some(json!({
        "ok": true,
        "deduplicated": true,
        "turnStatus": status,
        "alreadySettled": status != "running",
        "action": action,
        "threadId": canonical_tid,
        "message": message,
        "cwd": cwd,
        "agy": {
            "transport": "headless-cli",
            "binary": binary.path.display().to_string(),
            "binarySource": binary.source,
            "pid": pid_u32,
            "executionMode": agy.execution_mode,
            "turnId": turn_id,
            "logPath": log_path
        },
        "delivery": {
            "mode": "turn_log",
            "status": delivery_status
        },
        "sentAt": now
    })))
}

pub(crate) fn send_user_message(
    conn: &rusqlite::Connection,
    config: &DaemonConfig,
    session_id: &str,
    message: &str,
    cwd_hint: Option<&str>,
    now: u64,
) -> Result<Value> {
    send_user_message_with_turn_id(conn, config, session_id, message, cwd_hint, None, now)
}

pub(crate) fn send_user_message_with_turn_id(
    conn: &rusqlite::Connection,
    config: &DaemonConfig,
    session_id: &str,
    message: &str,
    cwd_hint: Option<&str>,
    turn_id_override: Option<&str>,
    now: u64,
) -> Result<Value> {
    let message = normalized_message(Some(message)).context("reply message cannot be empty")?;
    // Peek any pending spool bindings first so CLI `tinyatb reply <pending-...>`
    // resolves to the real `conversation_id` even before a daemon sync cycle.
    let _ = peek_session_sockets(conn, now);
    let resolved_session_id = crate::state::resolve_rebound_thread_id(conn, session_id)?;
    if resolved_session_id.starts_with("pending-") {
        bail!(
            "new Antigravity session `{resolved_session_id}` is still initializing; wait a moment and try again"
        );
    }
    let session_id = resolved_session_id.as_str();
    let agy = agy_config(config);
    ensure_headless_hooks_ready(&agy)?;
    let binary = resolve_agy_binary()?;
    let cwd = cwd_hint.map(str::to_string).or_else(|| {
        find_session_file(session_id)
            .ok()
            .flatten()
            .and_then(|info| parse_transcript_summary(&info.path, now).ok())
            .and_then(|summary| summary.cwd)
    });
    if let Some(tid) = turn_id_override.filter(|s| !s.trim().is_empty()) {
        if let Some(existing) = existing_turn_spawn_result(
            conn,
            tid,
            "reply_started",
            &message,
            cwd.clone(),
            &agy,
            &binary,
            now,
        )? {
            return Ok(existing);
        }
    }
    let turn_id = match turn_id_override.filter(|s| !s.trim().is_empty()) {
        Some(tid) => tid.to_string(),
        None => format!("{session_id}-{now}-{}", &generate_session_uuid()?[..8]),
    };
    let log_path = turn_logs_dir()?.join(format!("{turn_id}.log"));
    let args = headless_command_args(&agy, &message, SessionRef::Resume(session_id));
    let pid = spawn_registered_headless(
        conn,
        &binary.path,
        &args,
        cwd.as_deref(),
        &turn_id,
        session_id,
        &log_path,
        now,
    )?;
    let identity = capture_process_identity(pid);
    Ok(json!({
        "ok": true,
        "action": "reply_started",
        "threadId": session_id,
        "message": message,
        "cwd": cwd,
        "agy": {
            "transport": "headless-cli",
            "binary": binary.path.display().to_string(),
            "binarySource": binary.source,
            "pid": pid,
            "procStart": identity.lstart,
            "pgid": identity.pgid,
            "procExe": identity.exe,
            "procStartTicks": identity.start_ticks,
            "procBootId": identity.boot_id,
            "executionMode": agy.execution_mode,
            "turnId": turn_id,
            "logPath": log_path.display().to_string()
        },
        "delivery": {
            "mode": "turn_log",
            "status": "turn_started"
        },
        "sentAt": now
    }))
}

pub(crate) fn start_thread_in_cwd(
    conn: &rusqlite::Connection,
    config: &DaemonConfig,
    cwd: Option<&str>,
    message: Option<&str>,
    now: u64,
) -> Result<Value> {
    start_thread_in_cwd_with_turn_id(conn, config, cwd, message, None, now)
}

pub(crate) fn start_thread_in_cwd_with_turn_id(
    conn: &rusqlite::Connection,
    config: &DaemonConfig,
    cwd: Option<&str>,
    message: Option<&str>,
    turn_id_override: Option<&str>,
    now: u64,
) -> Result<Value> {
    let message = normalized_message(message).context("new session prompt cannot be empty")?;
    let agy = agy_config(config);
    ensure_headless_hooks_ready(&agy)?;
    let binary = resolve_agy_binary()?;
    if let Some(tid) = turn_id_override.filter(|s| !s.trim().is_empty()) {
        if let Some(existing) = existing_turn_spawn_result(
            conn,
            tid,
            "new",
            &message,
            cwd.map(str::to_string),
            &agy,
            &binary,
            now,
        )? {
            return Ok(existing);
        }
    }
    let placeholder_id = format!("pending-{}", generate_session_uuid()?);
    let turn_id = match turn_id_override.filter(|s| !s.trim().is_empty()) {
        Some(tid) => tid.to_string(),
        None => format!("new-{now}-{}", &generate_session_uuid()?[..8]),
    };
    let log_path = turn_logs_dir()?.join(format!("{turn_id}.log"));
    let args = headless_command_args(&agy, &message, SessionRef::New);
    let pid = spawn_registered_headless(
        conn,
        &binary.path,
        &args,
        cwd,
        &turn_id,
        &placeholder_id,
        &log_path,
        now,
    )?;
    let identity = capture_process_identity(pid);
    Ok(json!({
        "ok": true,
        "action": "new",
        "threadId": placeholder_id,
        "cwd": cwd,
        "message": message,
        "agy": {
            "transport": "headless-cli",
            "binary": binary.path.display().to_string(),
            "binarySource": binary.source,
            "pid": pid,
            "procStart": identity.lstart,
            "pgid": identity.pgid,
            "procExe": identity.exe,
            "procStartTicks": identity.start_ticks,
            "procBootId": identity.boot_id,
            "executionMode": agy.execution_mode,
            "turnId": turn_id,
            "logPath": log_path.display().to_string()
        },
        "delivery": {
            "mode": "turn_log",
            "status": "turn_started"
        },
        "sentAt": now
    }))
}

#[derive(Debug, Clone)]
pub(crate) struct BridgeTurnResult {
    pub(crate) conversation_id: Option<String>,
    pub(crate) is_error: bool,
    pub(crate) text: String,
}

/// Parse the final `agy -p --output-format json` result object from a turn log:
/// `{"conversation_id":"...","status":"SUCCESS"|"ERROR","response":"...","error":"..."}`.
pub(crate) fn read_bridge_turn_result(log_path: &Path) -> Option<BridgeTurnResult> {
    let raw = fs::read_to_string(log_path).ok()?;
    for line in raw.lines().rev() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let Ok(record) = serde_json::from_str::<Value>(line) else {
            continue;
        };
        // Antigravity (`agy -p --output-format json`) envelope:
        if let Some(status) = record.get("status").and_then(Value::as_str) {
            let conversation_id = record
                .get("conversation_id")
                .or_else(|| record.get("conversationId"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string);
            let is_error = !status.eq_ignore_ascii_case("SUCCESS");
            let text = if is_error {
                record
                    .get("error")
                    .or_else(|| record.get("response"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string)
                    .unwrap_or_else(|| {
                        format!("(turn ended with status `{status}` and no message)")
                    })
            } else {
                record
                    .get("response")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string)
                    .unwrap_or_else(|| "(turn completed with empty response)".to_string())
            };
            return Some(BridgeTurnResult {
                conversation_id,
                is_error,
                text,
            });
        }
        // Fallback compatibility for synthetic `{"type":"result",...}` test logs:
        if record.get("type").and_then(Value::as_str) == Some("result") {
            let is_error = record
                .get("is_error")
                .and_then(Value::as_bool)
                .unwrap_or(false)
                || record.get("subtype").and_then(Value::as_str) != Some("success");
            let text = record
                .get("result")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .unwrap_or_else(|| "(turn ended with no result text)".to_string());
            return Some(BridgeTurnResult {
                conversation_id: None,
                is_error,
                text,
            });
        }
    }
    None
}

pub(crate) fn turn_log_tail(log_path: &Path, max_chars: usize) -> String {
    let Ok(raw) = fs::read_to_string(log_path) else {
        return String::new();
    };
    let trimmed = raw.trim();
    let count = trimmed.chars().count();
    if count <= max_chars {
        return trimmed.to_string();
    }
    trimmed.chars().skip(count - max_chars).collect()
}

// ---------------------------------------------------------------------------
// Daemon wakeup watcher (hook spool dir)

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WatchWake {
    Spool,
}

pub(crate) struct AgyWatchReceiver {
    rx: std::sync::mpsc::Receiver<WatchWake>,
    _watcher: notify::RecommendedWatcher,
}

impl AgyWatchReceiver {
    pub(crate) fn recv_timeout(&self, timeout: Duration) -> bool {
        self.rx.recv_timeout(timeout).is_ok()
    }
}

pub(crate) fn start_agy_watch_receiver() -> Result<AgyWatchReceiver> {
    let spool = events_spool_dir()?;
    fs::create_dir_all(&spool)?;
    let (tx, rx) = std::sync::mpsc::channel();
    let mut watcher = notify::recommended_watcher(move |res: notify::Result<notify::Event>| {
        if let Ok(event) = res {
            if matches!(
                event.kind,
                notify::EventKind::Create(_) | notify::EventKind::Modify(_)
            ) {
                let _ = tx.send(WatchWake::Spool);
            }
        }
    })?;
    watcher.watch(&spool, notify::RecursiveMode::NonRecursive)?;
    Ok(AgyWatchReceiver {
        rx,
        _watcher: watcher,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::create_state_db_in_memory;

    #[test]
    fn parses_pbtxt_titles_including_cjk_and_octal_escapes() {
        let raw_utf8 = r#"title:"mahjong-日麻Ai训练" last_user_view_time:{seconds:1797751189}"#;
        assert_eq!(
            parse_pbtxt_title(raw_utf8).as_deref(),
            Some("mahjong-日麻Ai训练")
        );

        let octal = "title: \"Agy\\346\\265\\213\\350\\257\\225\"";
        assert_eq!(parse_pbtxt_title(octal).as_deref(), Some("Agy测试"));
    }

    #[test]
    fn extracts_clean_user_request_from_agy_wrapper() {
        let wrapped = "<USER_REQUEST>\n更新readme，整理文档。\n</USER_REQUEST>\n<ADDITIONAL_METADATA>\nThe current local time is: 2026-12-20T15:11:00+08:00.\n</ADDITIONAL_METADATA>";
        assert_eq!(
            extract_user_request_text(wrapped).as_deref(),
            Some("更新readme，整理文档。")
        );
        assert_eq!(
            extract_user_request_text("plain prompt").as_deref(),
            Some("plain prompt")
        );
    }

    #[test]
    fn parses_agy_transcript_and_prefers_rename_annotation_over_summaries_db() {
        let _guard = crate::state::test_env_lock();
        let root = std::env::temp_dir().join(format!("tinyatb-agy-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let app_dir = root.join("app");
        let conv_id = "2f4ad54a-b875-409e-b776-ba05d1967b2b";
        let logs_dir = app_dir
            .join("brain")
            .join(conv_id)
            .join(".system_generated")
            .join("logs");
        let ann_dir = app_dir.join("annotations");
        fs::create_dir_all(&logs_dir).unwrap();
        fs::create_dir_all(&ann_dir).unwrap();
        std::env::set_var("TINYATB_AGY_APP_DATA_DIR", &app_dir);

        // Create summaries DB with one top-level conversation and one subagent
        let db = Connection::open(app_dir.join("conversation_summaries.db")).unwrap();
        db.execute_batch(
            "CREATE TABLE conversation_summaries (
                conversation_id TEXT PRIMARY KEY,
                title TEXT NOT NULL DEFAULT '',
                workspace_uris TEXT NOT NULL DEFAULT '[]',
                parent_conversation_id TEXT NOT NULL DEFAULT '',
                nesting_depth INTEGER NOT NULL DEFAULT 0
            );",
        )
        .unwrap();
        db.execute(
            "INSERT INTO conversation_summaries VALUES (?1, ?2, ?3, '', 0)",
            params![
                conv_id,
                "Auto Summary Title",
                r#"["file:///home/charles/tinyATB"]"#
            ],
        )
        .unwrap();
        let sub_id = "subagent-child-1111";
        let sub_logs = app_dir
            .join("brain")
            .join(sub_id)
            .join(".system_generated")
            .join("logs");
        fs::create_dir_all(&sub_logs).unwrap();
        fs::write(sub_logs.join("transcript.jsonl"), "{}\n").unwrap();
        db.execute(
            "INSERT INTO conversation_summaries VALUES (?1, 'Subagent', '[]', ?2, 1)",
            params![sub_id, conv_id],
        )
        .unwrap();
        drop(db);

        let transcript = logs_dir.join("transcript.jsonl");
        fs::write(
            &transcript,
            concat!(
                r#"{"step_index":0,"source":"USER_EXPLICIT","type":"USER_INPUT","status":"DONE","created_at":"2026-12-20T07:05:54Z","content":"<USER_REQUEST>\n看下md\n</USER_REQUEST>"}"#,
                "\n",
                r#"{"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","created_at":"2026-12-20T07:06:10.123456789Z","content":"已看完 README.md。"}"#,
                "\n"
            ),
        )
        .unwrap();

        // Subagent must be filtered out of list_session_files
        let listed = list_session_files(10).unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].session_id, conv_id);

        // Before /rename annotation: summaries DB title is used
        let summary = parse_transcript_summary(&transcript, u64::MAX / 2).unwrap();
        assert_eq!(summary.name.as_deref(), Some("Auto Summary Title"));
        assert_eq!(summary.cwd.as_deref(), Some("/home/charles/tinyATB"));
        assert_eq!(
            summary.last_assistant_text.as_deref(),
            Some("已看完 README.md。")
        );

        // After /rename annotation: user's annotation title wins
        fs::write(
            ann_dir.join(format!("{conv_id}.pbtxt")),
            r#"title:"AgyTelegramBridge""#,
        )
        .unwrap();
        let summary2 = parse_transcript_summary(&transcript, u64::MAX / 2).unwrap();
        assert_eq!(summary2.name.as_deref(), Some("AgyTelegramBridge"));

        let msgs = parse_transcript_messages(&transcript, 10).unwrap();
        assert_eq!(msgs.len(), 2);
        assert_eq!(msgs[0]["role"], "user");
        assert_eq!(msgs[0]["text"], "看下md");
        assert_eq!(msgs[1]["role"], "assistant");

        std::env::remove_var("TINYATB_AGY_APP_DATA_DIR");
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn reads_agy_json_turn_result_success_and_error() {
        let path =
            std::env::temp_dir().join(format!("tinyatb-turn-res-{}.log", std::process::id()));
        fs::write(
            &path,
            concat!(
                "some stderr line\n",
                r#"{"conversation_id":"2d0f31b3-bf28-4630-9e45-3a983f18e004","status":"SUCCESS","response":"OK\n","duration_seconds":1.2}"#,
                "\n"
            ),
        )
        .unwrap();
        let res = read_bridge_turn_result(&path).expect("parsed success");
        assert!(!res.is_error);
        assert_eq!(
            res.conversation_id.as_deref(),
            Some("2d0f31b3-bf28-4630-9e45-3a983f18e004")
        );
        assert_eq!(res.text, "OK");

        fs::write(
            &path,
            r#"{"conversation_id":"","status":"ERROR","response":"","error":"quota exceeded"}"#,
        )
        .unwrap();
        let err_res = read_bridge_turn_result(&path).expect("parsed error");
        assert!(err_res.is_error);
        assert_eq!(err_res.text, "quota exceeded");
        let _ = fs::remove_file(&path);
    }

    #[test]
    fn session_start_rebinds_new_turn_placeholder_and_filters_subagents() {
        let _guard = crate::state::test_env_lock();
        let root = std::env::temp_dir().join(format!("tinyatb-spool-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();
        std::env::set_var("TINYATB_STATE_DIR", root.join("state"));
        std::env::set_var("TINYATB_AGY_APP_DATA_DIR", root.join("app"));

        let conn = create_state_db_in_memory().unwrap();
        crate::state::register_bridge_turn(
            &conn,
            "turn-new-1",
            "pending-1111",
            "/tmp/turn.log",
            Some(123),
            None,
            None,
            Some(123),
            None,
            None,
            1000,
        )
        .unwrap();
        crate::state::insert_telegram_message_route(
            &conn,
            "chat1",
            77,
            "pending-1111",
            "ev-new-1",
            1000,
        )
        .unwrap();

        // Subagent hook payload must be dropped at spool time
        let sub_payload = r#"{"hookEventName":"Stop","conversationId":"child-sub","rootConversationId":"real-conv-999","cwd":"/tmp"}"#;
        let out = write_hook_event_from_reader(&mut sub_payload.as_bytes(), 1010).unwrap();
        assert_eq!(out, json!({}));

        // Main turn SessionStart carrying TINYATB_BRIDGE_TURN rebinds pending-1111 -> real-conv-999
        std::env::set_var(BRIDGE_TURN_ENV, "turn-new-1");
        let start_payload = r#"{"hookEventName":"SessionStart","conversationId":"real-conv-999","rootConversationId":"real-conv-999","cwd":"/tmp"}"#;
        let out2 = write_hook_event_from_reader(&mut start_payload.as_bytes(), 1020).unwrap();
        std::env::remove_var(BRIDGE_TURN_ENV);
        assert_eq!(out2, json!({}));

        let cfg = DaemonConfig {
            version: 1,
            bridge_command: "tinyatb".into(),
            events: "thread_waiting,thread_completed".into(),
            telegram: None,
            agy: Some(AgyConfig::default()),
            projects: vec![],
        };
        let synced = sync_state_from_sessions(&conn, &cfg, 1030, 25, false).unwrap();
        assert_eq!(
            synced["spoolConsumed"], 1,
            "only top-level hook was spooled"
        );

        let routed = crate::state::lookup_telegram_message_route(&conn, "chat1", 77).unwrap();
        assert_eq!(routed.as_deref(), Some("real-conv-999"));

        std::env::remove_var("TINYATB_STATE_DIR");
        std::env::remove_var("TINYATB_AGY_APP_DATA_DIR");
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn stop_error_on_second_turn_is_not_masked_by_previous_turn_answer_and_keeps_long_answers() {
        let _guard = crate::state::test_env_lock();
        let root =
            std::env::temp_dir().join(format!("tinyatb-stop-err-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(root.join("state")).unwrap();
        let logs_dir = root
            .join("app")
            .join("brain")
            .join("conv-err")
            .join(".system_generated")
            .join("logs");
        fs::create_dir_all(&logs_dir).unwrap();
        std::env::set_var("TINYATB_STATE_DIR", root.join("state"));
        std::env::set_var("TINYATB_AGY_APP_DATA_DIR", root.join("app"));

        let transcript = logs_dir.join("transcript.jsonl");
        let long_answer = "X".repeat(3500);
        fs::write(
            &transcript,
            format!(
                "{}\n{}\n",
                json!({"type":"USER_INPUT","content":"<USER_REQUEST>turn 1</USER_REQUEST>"}),
                json!({"type":"PLANNER_RESPONSE","content":long_answer}),
            ),
        )
        .unwrap();
        let sum1 = parse_transcript_summary(&transcript, 2000).unwrap();
        assert_eq!(sum1.last_assistant_text.as_ref().unwrap().len(), 2000);
        assert_eq!(sum1.full_last_assistant_text.as_ref().unwrap().len(), 3500);

        // Turn 2 starts and fails before any PLANNER_RESPONSE
        fs::write(
            &transcript,
            format!(
                "{}\n{}\n{}\n",
                json!({"type":"USER_INPUT","content":"<USER_REQUEST>turn 1</USER_REQUEST>"}),
                json!({"type":"PLANNER_RESPONSE","content":long_answer}),
                json!({"type":"USER_INPUT","content":"<USER_REQUEST>turn 2</USER_REQUEST>"}),
            ),
        )
        .unwrap();
        let sum2 = parse_transcript_summary(&transcript, 3000).unwrap();
        assert!(
            sum2.last_assistant_text.is_none() && sum2.full_last_assistant_text.is_none(),
            "new USER_INPUT must clear stale assistant text"
        );

        std::env::remove_var("TINYATB_STATE_DIR");
        std::env::remove_var("TINYATB_AGY_APP_DATA_DIR");
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn backlogged_stop_events_slice_transcript_at_recorded_bytes() {
        let _guard = crate::state::test_env_lock();
        let root = std::env::temp_dir().join(format!("tinyatb-slice-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let logs_dir = root
            .join("app")
            .join("brain")
            .join("conv-slice")
            .join(".system_generated")
            .join("logs");
        fs::create_dir_all(&logs_dir).unwrap();
        std::env::set_var("TINYATB_STATE_DIR", root.join("state"));
        std::env::set_var("TINYATB_AGY_APP_DATA_DIR", root.join("app"));

        let transcript = logs_dir.join("transcript.jsonl");
        let turn1 = format!(
            "{}\n{}\n",
            json!({"type":"USER_INPUT","content":"<USER_REQUEST>q1</USER_REQUEST>"}),
            json!({"type":"PLANNER_RESPONSE","content":"First turn answer"}),
        );
        fs::write(&transcript, &turn1).unwrap();
        let stop1 = json!({
            "hookEventName": "Stop",
            "conversationId": "conv-slice",
            "transcriptPath": transcript.display().to_string(),
            "terminationReason": "NO_TOOL_CALL"
        })
        .to_string();
        write_hook_event_from_reader(&mut stop1.as_bytes(), 1000).unwrap();

        let turn1_and_2 = format!(
            "{turn1}{}\n{}\n",
            json!({"type":"USER_INPUT","content":"<USER_REQUEST>q2</USER_REQUEST>"}),
            json!({"type":"PLANNER_RESPONSE","content":"Second turn answer"}),
        );
        fs::write(&transcript, &turn1_and_2).unwrap();
        let stop2 = json!({
            "hookEventName": "Stop",
            "conversationId": "conv-slice",
            "transcriptPath": transcript.display().to_string(),
            "terminationReason": "NO_TOOL_CALL"
        })
        .to_string();
        write_hook_event_from_reader(&mut stop2.as_bytes(), 2000).unwrap();

        let (snaps, _, _, consumed, _) = ingest_spool_events(3000).unwrap();
        assert_eq!(consumed, 2);
        assert_eq!(snaps.len(), 2);
        assert_eq!(snaps[0].last_preview.as_deref(), Some("First turn answer"));
        assert_eq!(snaps[1].last_preview.as_deref(), Some("Second turn answer"));

        let conn = crate::state::create_state_db(&crate::state::state_db_path().unwrap()).unwrap();
        set_away_mode(&conn, true, 500).unwrap();
        let sync = crate::state::reconcile_thread_snapshots(&conn, 3000, snaps, false).unwrap();
        let events = watch_events_from_sync_result(&sync, None);
        assert_eq!(events.len(), 2);
        let prep1 = crate::telegram::render::prepare_telegram_delivery("999", &events[0]).unwrap();
        let prep2 = crate::telegram::render::prepare_telegram_delivery("999", &events[1]).unwrap();
        let text1 = prep1.payloads[0]["text"].as_str().unwrap();
        let text2 = prep2.payloads[0]["text"].as_str().unwrap();
        assert!(
            text1.contains("First turn answer") && !text1.contains("Second turn answer"),
            "first event must keep its own slice preview: {text1}"
        );
        assert!(
            text2.contains("Second turn answer"),
            "second event must render second preview: {text2}"
        );

        std::env::remove_var("TINYATB_STATE_DIR");
        std::env::remove_var("TINYATB_AGY_APP_DATA_DIR");
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn argv_noninteractive_prompt_flag_distinguishes_print_from_interactive_flags() {
        assert!(!argv_has_noninteractive_prompt_flag(&["agy"]));
        assert!(!argv_has_noninteractive_prompt_flag(&[
            "agy",
            "--hub",
            "--hub-port=38343"
        ]));
        assert!(!argv_has_noninteractive_prompt_flag(&[
            "agy",
            "--prompt-interactive",
            "hello"
        ]));
        assert!(!argv_has_noninteractive_prompt_flag(&["agy", "-i", "-p"]));
        assert!(!argv_has_noninteractive_prompt_flag(&[
            "agy", "--model", "-p"
        ]));
        assert!(!argv_has_noninteractive_prompt_flag(&["agy", "--", "-p"]));

        assert!(argv_has_noninteractive_prompt_flag(&[
            "agy",
            "--no-server",
            "--sandbox",
            "-p",
            "review this"
        ]));
        assert!(argv_has_noninteractive_prompt_flag(&[
            "agy", "--print", "hi"
        ]));
        assert!(argv_has_noninteractive_prompt_flag(&["agy", "--prompt=hi"]));
        assert!(argv_has_noninteractive_prompt_flag(&["agy", "-p=hi"]));
    }

    #[test]
    fn looks_like_omitted_ask_question_matches_real_dangling_prompts_without_false_positives() {
        // Real historical cases from mahjong-ai & cchess sessions:
        assert!(looks_like_omitted_ask_question(
            "`.166` 再过几分钟打完最后 8 局就会空闲下来，接下来 `.166` 的接力安排请确认："
        ));
        assert!(looks_like_omitted_ask_question(
            "刚才漏弹了按钮选项——`.166` 已打到最后第 `100` 束牌山，想跟您确认 `.166` 今晚空出后的接力任务："
        ));
        assert!(looks_like_omitted_ask_question(
            "现在 `.166` 已彻底空出，请选一下 `.166` 今晚的接力安排："
        ));
        assert!(looks_like_omitted_ask_question(
            "### 3. `23:31` 后 `.200` 的三套夜间安排方案\n请在下方选择今晚 `23:31` 后的执行路线（无论选哪套，`.166` 保持不动）："
        ));
        assert!(looks_like_omitted_ask_question(
            "### 3. `.200` 接下来 ~24h 窗口派活与 `.183` `V8c` 片数请拍板\n`.200` 现空闲（余盘 `853 GiB`），正好够再跑完一轮 10 轮单变量实验："
        ));
        assert!(looks_like_omitted_ask_question(
            "**请确认下一步部署方案：**"
        ));
        assert!(looks_like_omitted_ask_question(
            "Build finished cleanly. Please select an option below:"
        ));

        // Normal completions and non-choice prompts must NOT trigger:
        assert!(!looks_like_omitted_ask_question(""));
        assert!(!looks_like_omitted_ask_question(
            "已全部部署完毕，明早统一向您汇报完整成绩单。晚安！"
        ));
        assert!(!looks_like_omitted_ask_question(
            "请输入您的 SSH 登录密码："
        ));
        assert!(!looks_like_omitted_ask_question("请提供完整的报错日志："));
        assert!(!looks_like_omitted_ask_question(
            "请确认以下脚本：\n```python\nif ready:\n"
        ));
        assert!(!looks_like_omitted_ask_question(
            "请确认以下脚本：\n```python\nif ready:\n    pass\n```"
        ));
        assert!(!looks_like_omitted_ask_question(
            "| 节点 | 状态 |\n| :--- | :--- |"
        ));
        // Multi-line templates/forms must NOT trigger even if an earlier prose
        // sentence mentions "请确认":
        assert!(!looks_like_omitted_ask_question(
            "发布前请确认变更范围。\n审批人：\n审批单号："
        ));
        assert!(!looks_like_omitted_ask_question(
            "发布前请确认变更范围。\n审批单号："
        ));
        assert!(!looks_like_omitted_ask_question(
            "- 请确认数据库备份：\n- 请确认灰度开关："
        ));
        // A colon-ended Markdown section heading (`### 下一步：`) followed by an
        // explicit choice lead-in MUST still trigger recovery:
        assert!(looks_like_omitted_ask_question(
            "### 下一步：\n\n请选择部署方案："
        ));

        // macOS `KERN_PROCARGS2` NUL-delimited argv parsing preserves argument
        // boundaries even when `-i`'s interactive prompt mentions `agy -p`:
        let build_procargs2 = |exec_path: &str, argv: &[&str]| -> Vec<u8> {
            let mut buf = Vec::new();
            buf.extend_from_slice(&(argv.len() as i32).to_ne_bytes());
            buf.extend_from_slice(exec_path.as_bytes());
            buf.extend_from_slice(&[0, 0, 0]); // NUL + alignment padding
            for arg in argv {
                buf.extend_from_slice(arg.as_bytes());
                buf.push(0);
            }
            buf.extend_from_slice(b"HOME=/Users/charles\0");
            buf
        };

        let interactive_buf = build_procargs2(
            "/usr/local/bin/agy",
            &["/usr/local/bin/agy", "-i", "请解释 agy -p 的行为"],
        );
        let interactive_words = parse_macos_kern_procargs2(&interactive_buf).unwrap();
        let interactive_refs: Vec<&str> = interactive_words.iter().map(String::as_str).collect();
        assert!(is_agy_executable_name(interactive_refs[0]));
        assert!(
            !argv_has_noninteractive_prompt_flag(&interactive_refs),
            "interactive `-i '请解释 agy -p 的行为'` must not be misclassified as print mode"
        );

        let print_buf = build_procargs2(
            "/usr/local/bin/agy",
            &[
                "/usr/local/bin/agy",
                "--no-server",
                "--model",
                "claude-opus-5-5-high",
                "-p",
                "review this",
            ],
        );
        let print_words = parse_macos_kern_procargs2(&print_buf).unwrap();
        let print_refs: Vec<&str> = print_words.iter().map(String::as_str).collect();
        assert!(argv_has_noninteractive_prompt_flag(&print_refs));
    }

    #[test]
    fn stop_hook_auto_recovers_omitted_ask_question_once_per_turn_and_never_loops() {
        let _guard = crate::state::test_env_lock();
        let root =
            std::env::temp_dir().join(format!("tinyatb-auto-recover-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let logs_dir = root
            .join("app")
            .join("brain")
            .join("conv-recover")
            .join(".system_generated")
            .join("logs");
        fs::create_dir_all(&logs_dir).unwrap();
        std::env::set_var("TINYATB_STATE_DIR", root.join("state"));
        std::env::set_var("TINYATB_AGY_APP_DATA_DIR", root.join("app"));
        std::env::remove_var(BRIDGE_TURN_ENV);
        std::env::remove_var("TINYATB_TEST_NONINTERACTIVE_AGY");

        let conn = crate::state::create_state_db(&crate::state::state_db_path().unwrap()).unwrap();
        let transcript = logs_dir.join("transcript.jsonl");
        let spool_dir = events_spool_dir().unwrap();

        let count_spooled = || -> usize {
            if !spool_dir.is_dir() {
                return 0;
            }
            fs::read_dir(&spool_dir)
                .unwrap()
                .filter_map(|e| e.ok())
                .filter(|e| e.path().extension().and_then(|x| x.to_str()) == Some("json"))
                .count()
        };
        let clear_spool = || {
            if spool_dir.is_dir() {
                for entry in fs::read_dir(&spool_dir).unwrap().flatten() {
                    let _ = fs::remove_file(entry.path());
                }
            }
        };

        let dangling_turn = format!(
            "{}\n{}\n",
            json!({"type":"USER_INPUT","content":"<USER_REQUEST>规划今晚 200 任务</USER_REQUEST>"}),
            json!({"step_index":10,"type":"PLANNER_RESPONSE","content":"### 夜间完整评测报告（关键指标 +3.77 pt90）\n请在下方选择今晚 23:31 后的执行路线："}),
        );
        fs::write(&transcript, &dangling_turn).unwrap();

        // 1. Away mode OFF -> must NOT auto-recover; spools normally.
        set_away_mode(&conn, false, 100).unwrap();
        let stop_payload = json!({
            "hookEventName": "Stop",
            "conversationId": "conv-recover",
            "transcriptPath": transcript.display().to_string(),
            "terminationReason": "NO_TOOL_CALL",
            "continuationActive": false
        })
        .to_string();
        let out_off = write_hook_event_from_reader(&mut stop_payload.as_bytes(), 200).unwrap();
        assert_eq!(out_off, json!({}));
        assert_eq!(count_spooled(), 1);
        clear_spool();

        // 2. Away mode ON -> triggers strict protojson StopHookResult `decision=continue`
        //    AND spools Stop #1 sliced at `transcriptBytes` so Telegram receives the
        //    full pre-question report before the user answers!
        set_away_mode(&conn, true, 300).unwrap();
        let out_recover = write_hook_event_from_reader(&mut stop_payload.as_bytes(), 400).unwrap();
        let obj = out_recover.as_object().expect("StopHookResult JSON object");
        assert_eq!(obj.len(), 2, "must emit strict 2-field StopHookResult");
        assert_eq!(out_recover["decision"], "continue");
        assert!(out_recover["reason"]
            .as_str()
            .unwrap()
            .contains(AUTO_RECOVER_MARKER));
        assert_eq!(
            count_spooled(),
            1,
            "Stop #1 must still be spooled so Telegram receives the preceding report"
        );

        // Simulate post-recovery completion: Stop #2 after user answers with a short
        // reply ("收到，按方案 A 执行。") -> BOTH the pre-question report AND the final
        // confirmation are delivered, with zero loss and zero duplication.
        let post_answer_turn = format!(
            "{dangling_turn}{}\n{}\n{}\n{}\n",
            json!({"type":"SYSTEM_MESSAGE","content":format!("<SYSTEM_MESSAGE>{AUTO_RECOVER_REASON}</SYSTEM_MESSAGE>")}),
            json!({"type":"PLANNER_RESPONSE","tool_calls":[{"name":"ask_question"}]}),
            json!({"type":"GENERIC","content":"Duration: 5s\nA1: 方案 A"}),
            json!({"step_index":13,"type":"PLANNER_RESPONSE","content":"收到，按方案 A 执行。"}),
        );
        fs::write(&transcript, &post_answer_turn).unwrap();
        let stop2_payload = json!({
            "hookEventName": "Stop",
            "conversationId": "conv-recover",
            "transcriptPath": transcript.display().to_string(),
            "terminationReason": "NO_TOOL_CALL",
            "continuationActive": true
        })
        .to_string();
        let out_stop2 = write_hook_event_from_reader(&mut stop2_payload.as_bytes(), 420).unwrap();
        assert_eq!(out_stop2, json!({}));
        let (snaps, _, _, consumed, _) = ingest_spool_events(430).unwrap();
        assert_eq!(consumed, 2);
        assert_eq!(snaps.len(), 2);
        assert!(snaps[0]
            .last_preview
            .as_deref()
            .unwrap()
            .contains("夜间完整评测报告"));
        assert_eq!(
            snaps[1].last_preview.as_deref(),
            Some("收到，按方案 A 执行。")
        );
        clear_spool();

        // If a continuation stops WITHOUT emitting any new assistant text or error
        // (even if `agy` did not write `[tinyATB auto-recover]` as a SYSTEM_MESSAGE!),
        // `recoverAfterBytes` ensures Stop #2 still does not duplicate Stop #1's report.
        let empty_cont_turn = format!(
            "{dangling_turn}{}\n",
            json!({"step_index":11,"type":"PLANNER_RESPONSE","content":""}),
        );
        fs::write(&transcript, &empty_cont_turn).unwrap();
        let _ = write_hook_event_from_reader(&mut stop2_payload.as_bytes(), 440).unwrap();
        let (snaps_empty, _, _, _, _) = ingest_spool_events(445).unwrap();
        assert_eq!(snaps_empty.len(), 1);
        assert_eq!(
            snaps_empty[0].last_turn_status, None,
            "empty continuation after auto-recover must not emit duplicate/blank thread_completed"
        );
        assert!(
            snaps_empty[0].last_preview.is_some(),
            "cached preview for /threads must still be preserved"
        );
        clear_spool();

        // 3. Duplicate call at the exact same state -> stamp blocks repeat.
        fs::write(&transcript, &dangling_turn).unwrap();
        let out_dup = write_hook_event_from_reader(&mut stop_payload.as_bytes(), 450).unwrap();
        assert_eq!(out_dup, json!({}));
        clear_spool();

        // 4. `continuationActive: true` -> never continues a second time.
        let stop_cont = json!({
            "hookEventName": "Stop",
            "conversationId": "conv-recover",
            "transcriptPath": transcript.display().to_string(),
            "terminationReason": "NO_TOOL_CALL",
            "continuationActive": true,
            "finalModelOutput": "仍然漏调请确认："
        })
        .to_string();
        let out_cont = write_hook_event_from_reader(&mut stop_cont.as_bytes(), 500).unwrap();
        assert_eq!(out_cont, json!({}));
        clear_spool();

        // 5. Even if `continuationActive` were false, `[tinyATB auto-recover]` in the
        //    same turn (even followed by >550 KB of multibyte Chinese tool output!)
        //    blocks any second recovery in that turn.
        let huge_chinese_chunk = "牌谱评测数据正常。".repeat(25_000); // > 675 KB UTF-8
        let continued_same_turn = format!(
            "{dangling_turn}{}\n{}\n{}\n{}\n",
            json!({"type":"SYSTEM_MESSAGE","content":format!("<SYSTEM_MESSAGE>{AUTO_RECOVER_REASON}</SYSTEM_MESSAGE>")}),
            json!({"type":"PLANNER_RESPONSE","tool_calls":[{"name":"run_command"}]}),
            json!({"type":"GENERIC","content":huge_chinese_chunk}),
            json!({"step_index":14,"type":"PLANNER_RESPONSE","content":"还是漏调工具请确认："}),
        );
        fs::write(&transcript, &continued_same_turn).unwrap();
        let out_after_huge =
            write_hook_event_from_reader(&mut stop_payload.as_bytes(), 600).unwrap();
        assert_eq!(
            out_after_huge,
            json!({}),
            "streaming fallback past >512KB must find earlier auto-recover marker in same turn"
        );
        clear_spool();

        // 6. New async wakeup turn (`[Message] timestamp=...`) AFTER a completed turn
        //    resets turn state and allows auto-recovery again, including disambiguating
        //    duplicate `step_index` values in `transcript_full.jsonl` via `created_at`!
        let full_transcript = logs_dir.join("transcript_full.jsonl");
        let wakeup_turn = format!(
            "{continued_same_turn}{}\n{}\n",
            json!({"type":"SYSTEM_MESSAGE","content":"<SYSTEM_MESSAGE>\n[Message] timestamp=2027-01-01T15:32:00Z sender=conv-recover/task-9 priority=MESSAGE_PRIORITY_HIGH content=Timer fired\n</SYSTEM_MESSAGE>"}),
            json!({"step_index":20,"created_at":"2027-01-01T15:32:10Z","type":"PLANNER_RESPONSE","truncated_fields":["content"],"content":"truncated head..."}),
        );
        fs::write(&transcript, &wakeup_turn).unwrap();
        let full_wakeup_report = format!(
            "### 训练完整复盘\n{}\n请在下方选择下一步部署方案：",
            "关键指标详细对比与消融结论。".repeat(220)
        );
        // Put an older duplicate `step_index: 20` with a different `created_at`
        // AND >600 KB of filler so `resolve_full_planner_content_inner` exercises
        // `created_at` disambiguation cleanly:
        fs::write(
            &full_transcript,
            format!(
                "{}\n{}\n{}\n",
                json!({"step_index":20,"created_at":"2026-12-30T01:00:00Z","type":"PLANNER_RESPONSE","content":"几小时前同 step_index 的旧消息。"}),
                json!({"step_index":20,"created_at":"2027-01-01T15:32:10Z","type":"PLANNER_RESPONSE","content":full_wakeup_report}),
                json!({"type":"GENERIC","content":"填充数据。".repeat(45_000)})
            ),
        )
        .unwrap();
        let out_wakeup_recover =
            write_hook_event_from_reader(&mut stop_payload.as_bytes(), 700).unwrap();
        assert_eq!(out_wakeup_recover["decision"], "continue");
        let (wakeup_snaps, _, _, wakeup_consumed, _) = ingest_spool_events(710).unwrap();
        assert_eq!(wakeup_consumed, 1);
        assert_eq!(
            wakeup_snaps[0].last_preview.as_deref(),
            Some(full_wakeup_report.as_str()),
            "Stop #1 delivery must disambiguate duplicate step_index via created_at"
        );
        clear_spool();

        // 7. Interactive native `ask_question` already invoked in the turn (even when a
        //    mid-turn `[Message] timestamp=` background notification arrives right after
        //    a GENERIC tool result!) must NOT re-trigger auto-recover unless real work ran.
        let interactive_q_turn = format!(
            "{wakeup_turn}{}\n{}\n{}\n{}\n{}\n",
            json!({"type":"USER_INPUT","content":"<USER_REQUEST>继续</USER_REQUEST>"}),
            json!({"type":"PLANNER_RESPONSE","tool_calls":[{"name":"ask_question"}]}),
            json!({"type":"GENERIC","content":"User dismissed prompt"}),
            json!({"type":"SYSTEM_MESSAGE","content":"<SYSTEM_MESSAGE>\n[Message] timestamp=2027-01-01T15:35:00Z sender=conv-recover/task-bg content=Mid-turn bg output\n</SYSTEM_MESSAGE>"}),
            json!({"step_index":25,"type":"PLANNER_RESPONSE","content":"由于暂未选择，回来后请确认下一步方案："}),
        );
        fs::write(&transcript, &interactive_q_turn).unwrap();
        let out_already_asked =
            write_hook_event_from_reader(&mut stop_payload.as_bytes(), 800).unwrap();
        assert_eq!(
            out_already_asked,
            json!({}),
            "must not re-ask ask_question in the same turn without subsequent work"
        );

        // Once real work (`run_command`) runs after an earlier `ask_question`, a
        // brand-new omitted follow-up question in the same turn CAN be recovered:
        let follow_up_work_turn = format!(
            "{interactive_q_turn}{}\n{}\n{}\n",
            json!({"type":"PLANNER_RESPONSE","tool_calls":[{"name":"run_command"}]}),
            json!({"type":"GENERIC","content":"Command exited with code 0."}),
            json!({"step_index":28,"type":"PLANNER_RESPONSE","content":"新检查出了分支冲突，请选择合并策略："}),
        );
        fs::write(&transcript, &follow_up_work_turn).unwrap();
        let out_after_work =
            write_hook_event_from_reader(&mut stop_payload.as_bytes(), 850).unwrap();
        assert_eq!(out_after_work["decision"], "continue");

        std::env::remove_var("TINYATB_STATE_DIR");
        std::env::remove_var("TINYATB_AGY_APP_DATA_DIR");
        let _ = fs::remove_dir_all(&root);
    }
}
