//! Remote approvals and `ask_question` answering for Google Antigravity (`agy`).
//!
//! Hooks follow Antigravity's strict protojson contracts:
//! - `PreToolUse` outputs ONLY `{"decision": "allow"}`,
//!   `{"decision": "deny", "reason": "..."}`, or `{}` (pass through to TUI).
//!   Unknown JSON keys cause `agy` protojson deserialization to fail open, so
//!   every gate output is minimal and strictly typed.
//! - `PreInvocation` (`prompt-context`) outputs `{"injectSteps": [...],
//!   "terminationBehavior": ""}` on `invocationNum == 0` while away mode is on.

use anyhow::{Context, Result};
use rusqlite::{params, OptionalExtension};
use serde_json::{json, Value};
use std::io::{Read, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicI32, Ordering};
use std::time::{Duration, Instant};

use crate::agy::{
    current_session_window, generate_session_uuid, session_tty_path, truncate_tool_detail,
    SessionWindow, BRIDGE_TURN_ENV,
};
use crate::config::load_daemon_config;
use crate::state::{
    approval_auto_allowed, approval_decision, create_state_db, enqueue_outbound_event,
    insert_telegram_callback_route, remote_mode_status_path, set_approval_auto_allow,
    state_db_path, TelegramCallbackAction, TelegramCallbackRoute,
};

const POLL_INTERVAL: Duration = Duration::from_millis(100);
const WAIT_BAR_REFRESH: Duration = Duration::from_secs(5);
pub(crate) const WINDOWLESS_APPROVAL_WAIT: Duration = Duration::from_secs(86_400);
pub(crate) const BATCH_REMINDER_QUIET_MS: u64 = 60_000;
pub(crate) const CHECKBOX_SUBMIT_TEXT: &str = "📨 提交这题";
pub(crate) const MAX_INLINE_OPTION_BUTTONS: usize = 26;

fn clamp_wait_to_owning_turn(
    conn: &rusqlite::Connection,
    owning_turn: Option<&str>,
    now: u64,
    desired: Duration,
) -> Duration {
    let Some(turn_id) = owning_turn else {
        return desired;
    };
    let started_at: Option<i64> = conn
        .query_row(
            "SELECT started_at FROM bridge_turns WHERE turn_id = ?1",
            params![turn_id],
            |r| r.get(0),
        )
        .optional()
        .ok()
        .flatten();
    let Some(started_at) = started_at.and_then(|v| u64::try_from(v).ok()) else {
        return desired;
    };
    let turn_deadline =
        started_at.saturating_add(crate::daemon::BRIDGE_TURN_MAX_RUNTIME_MS.saturating_sub(15_000));
    let remaining_ms = turn_deadline.saturating_sub(now).max(5_000);
    desired.min(Duration::from_millis(remaining_ms))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum GateKind {
    Interactive,
    Headless,
}

impl GateKind {
    fn allow(self) -> Value {
        json!({ "decision": "allow" })
    }

    fn deny(self, reason: &str) -> Value {
        json!({
            "decision": "deny",
            "reason": reason
        })
    }
}

fn no_opinion() -> Value {
    json!({})
}

pub(crate) fn away_mode_active() -> bool {
    let Ok(path) = remote_mode_status_path() else {
        return false;
    };
    let Ok(raw) = std::fs::read_to_string(path) else {
        return false;
    };
    serde_json::from_str::<Value>(&raw)
        .ok()
        .and_then(|v| v.get("away").and_then(Value::as_bool))
        .unwrap_or(false)
}

fn read_hook_payload<R: Read>(reader: &mut R) -> Result<Value> {
    let mut raw = String::new();
    reader
        .take(1024 * 1024)
        .read_to_string(&mut raw)
        .context("failed to read Antigravity hook payload")?;
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(json!({}));
    }
    serde_json::from_str(trimmed).context("hook payload is not valid JSON")
}

fn extract_thread_id(payload: &Value) -> String {
    payload
        .get("conversationId")
        .or_else(|| payload.get("session_id"))
        .and_then(Value::as_str)
        .unwrap_or_default()
        .trim()
        .to_string()
}

/// Canonical top-level conversation ID for approvals, questions, and `/new`
/// turn rebinding: prefers `rootConversationId` when non-empty so child
/// subagents never rebind `/new` to a child subagent UUID, while still gating
/// subagent tool calls under the parent conversation on Telegram.
fn extract_root_thread_id(payload: &Value) -> String {
    payload
        .get("rootConversationId")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| extract_thread_id(payload))
}

fn extract_tool_name(payload: &Value) -> String {
    payload
        .pointer("/toolCall/name")
        .or_else(|| payload.get("tool_name"))
        .and_then(Value::as_str)
        .unwrap_or_default()
        .trim()
        .to_string()
}

fn extract_tool_args(payload: &Value) -> Option<&Value> {
    payload
        .pointer("/toolCall/args")
        .or_else(|| payload.get("tool_input"))
}

fn extract_tool_call_id(payload: &Value) -> Option<String> {
    payload
        .pointer("/toolCall/id")
        .or_else(|| payload.get("tool_use_id"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

// ---------------------------------------------------------------------------
// PreInvocation away-mode coaching (`prompt-context`)

pub(crate) const AWAY_MODE_PROMPT_CONTEXT: &str = "[tinyATB away mode] The user is currently away and receiving notifications on Telegram. When you need choices, confirmation, or decisions from the user, you MUST invoke the `ask_question` tool in that same response with clear options rather than asking in plain prose, so they can answer via Telegram buttons or polls. Never end a response with a lead-in like '请确认：' or '请在下方选择：' without actually emitting the `ask_question` tool call.";
pub(crate) const BACK_MODE_PROMPT_CONTEXT: &str = "[tinyATB back mode] The user is back at the computer (away mode is off). Previous tinyATB away-mode instructions in this conversation no longer apply; follow normal interaction rules.";
pub(crate) const PRINT_MODE_PROMPT_CONTEXT: &str = "[tinyATB print mode] Running a non-interactive `-p` print turn without an interactive UI. Previous tinyATB away-mode instructions in this conversation no longer apply; answer directly without calling `ask_question`.";
pub(crate) const HEADLESS_REPLY_MODE_PROMPT_CONTEXT: &str = "[tinyATB headless reply mode] Running a headless Telegram reply (`-p`) turn. Previous tinyATB away-mode rules forcing `ask_question` do not apply unless you genuinely need a follow-up choice from the user.";

fn inject_prompt_context_message(message: &str) -> Value {
    json!({
        "injectSteps": [
            {
                "systemMessage": {
                    "systemMessage": message
                }
            }
        ],
        "terminationBehavior": ""
    })
}

pub(crate) fn run_prompt_context<R: Read>(reader: &mut R) -> Value {
    let Ok(payload) = read_hook_payload(reader) else {
        return no_opinion();
    };
    // `PreInvocation` fires before EVERY model call in a turn (0, 1, 2...).
    // Gate strictly on `invocationNum == 0` so we inject once per user turn.
    let invocation_num = payload
        .get("invocationNum")
        .and_then(Value::as_i64)
        .unwrap_or(0);
    if invocation_num != 0 {
        return no_opinion();
    }
    // Skip child subagents (`rootConversationId != conversationId`).
    let conv_id = extract_thread_id(&payload);
    if let Some(root_id) = payload
        .get("rootConversationId")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if !conv_id.is_empty() && root_id != conv_id {
            return no_opinion();
        }
    }

    let is_bridge_turn = std::env::var_os(BRIDGE_TURN_ENV).is_some();
    let is_manual_print = !is_bridge_turn && crate::agy::owning_agy_is_noninteractive();
    let is_away = away_mode_active();

    let current_mode = if !is_away {
        crate::agy::CoachingMode::InteractiveBack
    } else if is_manual_print {
        crate::agy::CoachingMode::ManualPrint
    } else if is_bridge_turn {
        crate::agy::CoachingMode::HeadlessReply
    } else {
        crate::agy::CoachingMode::InteractiveAway
    };

    if current_mode == crate::agy::CoachingMode::InteractiveAway {
        return inject_prompt_context_message(AWAY_MODE_PROMPT_CONTEXT);
    }

    // `PreInvocation` `systemMessage` steps persist in `transcript.jsonl` across
    // turns. Whenever a session already carries a prior `[tinyATB ... mode]`
    // directive from a different mode (e.g. `Away -> ManualPrint -> Back` or
    // `Away -> ManualPrint -> HeadlessReply`), emit a one-time superseding
    // notice for `current_mode` so neither stale away-mode forcing nor stale
    // print-mode suppression leaks into subsequent turns.
    let last_mode = crate::agy::resolve_hook_transcript_path(&payload, &conv_id)
        .and_then(|path| crate::agy::last_transcript_coaching_mode(&path));
    let Some(prev_mode) = last_mode else {
        return no_opinion();
    };
    if prev_mode == current_mode {
        return no_opinion();
    }
    match current_mode {
        crate::agy::CoachingMode::InteractiveBack => {
            inject_prompt_context_message(BACK_MODE_PROMPT_CONTEXT)
        }
        crate::agy::CoachingMode::ManualPrint => {
            inject_prompt_context_message(PRINT_MODE_PROMPT_CONTEXT)
        }
        crate::agy::CoachingMode::HeadlessReply => {
            inject_prompt_context_message(HEADLESS_REPLY_MODE_PROMPT_CONTEXT)
        }
        crate::agy::CoachingMode::InteractiveAway => {
            inject_prompt_context_message(AWAY_MODE_PROMPT_CONTEXT)
        }
    }
}

// ---------------------------------------------------------------------------
// PreToolUse approval gates (interactive `/away` vs headless fail-closed)

pub(crate) fn run_approval_gate<R: Read>(reader: &mut R, now: u64) -> Result<Value> {
    // Headless turns are owned exclusively by `run_headless_approval_gate`.
    if std::env::var_os(BRIDGE_TURN_ENV).is_some_and(|v| !v.to_string_lossy().trim().is_empty()) {
        return Ok(no_opinion());
    }
    if !away_mode_active() {
        return Ok(no_opinion());
    }
    let payload = read_hook_payload(reader)?;
    let tool_name = extract_tool_name(&payload);
    if tool_name.is_empty() || tool_name == "ask_question" || tool_name == "AskUserQuestion" {
        return Ok(no_opinion());
    }
    let Ok(config) = load_daemon_config() else {
        return Ok(no_opinion());
    };
    let agy = config.agy.clone().unwrap_or_default();
    if !agy
        .approval_tools
        .iter()
        .any(|t| !t.trim().is_empty() && t.trim() == tool_name)
    {
        return Ok(no_opinion());
    }
    gate_tool_call(&payload, &config, GateKind::Interactive, None, now)
}

/// Headless approval gate: infallible and FAIL CLOSED once `TINYATB_BRIDGE_TURN`
/// is present and the tool is in `headlessApprovalTools`. Any error or timeout
/// emits valid `{"decision": "deny", "reason": "..."}` so `agy` never runs an
/// unapproved mutating call behind the user's back.
pub(crate) fn run_headless_approval_gate<R: Read>(reader: &mut R, now: u64) -> Value {
    let Some(turn_id) = std::env::var(BRIDGE_TURN_ENV)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
    else {
        return no_opinion();
    };
    let payload = match read_hook_payload(reader) {
        Ok(payload) => payload,
        Err(error) => {
            return GateKind::Headless.deny(&format!(
                "tinyATB headless approval gate refused to run tool: invalid hook payload ({error:#}). Do not retry; report this error."
            ));
        }
    };
    let tool_name = extract_tool_name(&payload);
    if tool_name.is_empty() || tool_name == "ask_question" || tool_name == "AskUserQuestion" {
        return no_opinion();
    }
    let config = match load_daemon_config() {
        Ok(config) => config,
        Err(error) => {
            return GateKind::Headless.deny(&format!(
                "tinyATB headless approval gate refused `{tool_name}`: failed to load config ({error:#}). Do not retry; stop."
            ));
        }
    };
    let agy = config.agy.clone().unwrap_or_default();
    // Explicit empty list turns the headless gate off. Trim entries to match
    // `hooks.rs` matcher construction even if config JSON had stray spaces.
    if !agy
        .headless_approval_tools
        .iter()
        .any(|configured| !configured.trim().is_empty() && configured.trim() == tool_name)
    {
        return no_opinion();
    }
    match gate_tool_call(&payload, &config, GateKind::Headless, Some(&turn_id), now) {
        Ok(decision) => decision,
        Err(error) => GateKind::Headless.deny(&format!(
            "tinyATB headless approval gate failed closed on `{tool_name}` ({error:#}). Do not retry; tell the user and stop."
        )),
    }
}

fn telegram_recipient_key(telegram: &crate::config::TelegramConfig) -> String {
    let bot_id = crate::telegram::telegram_bot_id(&telegram.bot_token);
    format!("{bot_id}:{}", telegram.chat_id.trim())
}

fn gate_tool_call(
    payload: &Value,
    config: &crate::config::DaemonConfig,
    kind: GateKind,
    owning_turn: Option<&str>,
    now: u64,
) -> Result<Value> {
    let Some(telegram) = config.telegram.as_ref() else {
        return Ok(match kind {
            GateKind::Interactive => no_opinion(),
            GateKind::Headless => kind
                .deny("Telegram is not configured in tinyATB; headless mutating tool call denied."),
        });
    };
    let current_recipient = telegram_recipient_key(telegram);
    let tool_name = extract_tool_name(payload);
    let mut thread_id = extract_root_thread_id(payload);
    let conn = create_state_db(&state_db_path()?)?;

    if let Some(turn_id) = owning_turn {
        if !thread_id.is_empty() {
            let _ = crate::state::rebind_bridge_turn_thread_id(&conn, turn_id, &thread_id);
        } else if let Some(recorded_thread) = conn
            .query_row(
                "SELECT thread_id FROM bridge_turns WHERE turn_id = ?1",
                params![turn_id],
                |row| row.get::<_, String>(0),
            )
            .optional()?
        {
            thread_id = recorded_thread;
        }
        if !crate::state::bridge_turn_running_for_recipient(&conn, turn_id, &current_recipient)? {
            return Ok(kind.deny(&format!(
                "this Telegram bridge turn is no longer active for the configured recipient, so `{tool_name}` was denied. Do not retry; stop."
            )));
        }
    }
    if thread_id.is_empty() {
        return Ok(match kind {
            GateKind::Interactive => no_opinion(),
            GateKind::Headless => {
                kind.deny("missing conversationId in hook payload; headless tool call denied.")
            }
        });
    }

    if approval_auto_allowed(&conn, &thread_id, &tool_name)? {
        return Ok(kind.allow());
    }

    let agy = config.agy.clone().unwrap_or_default();
    let session_window = match kind {
        GateKind::Headless => None,
        GateKind::Interactive => Some(current_session_window()),
    };
    let windowless =
        kind == GateKind::Headless || session_window == Some(SessionWindow::Background);
    let desired_wait = if windowless {
        WINDOWLESS_APPROVAL_WAIT
    } else {
        Duration::from_secs(agy.approval_timeout_seconds.clamp(5, 86_400))
    };
    let wait = clamp_wait_to_owning_turn(&conn, owning_turn, now, desired_wait);

    let approval_id = match (kind, extract_tool_call_id(payload)) {
        (GateKind::Headless, Some(call_id)) => {
            format!("ah-{turn}-{call_id}", turn = owning_turn.unwrap_or("h"))
        }
        _ => format!("ap{}", generate_session_uuid()?.replace('-', "")),
    };
    let summary = tool_call_summary(&tool_name, extract_tool_args(payload));
    let cwd = payload
        .get("cwd")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty());

    match publish_approval_request(
        &conn,
        &telegram.chat_id,
        &approval_id,
        &thread_id,
        &tool_name,
        &summary,
        kind == GateKind::Headless,
        session_window,
        owning_turn,
        cwd,
        now,
        now + wait.as_millis() as u64,
    )? {
        Publication::Published | Publication::AlreadyPublished => {}
        Publication::AlreadyDecided(decision) => {
            return apply_approval_decision(&conn, kind, &thread_id, &tool_name, &decision, now);
        }
        Publication::OwnerNotRunning => {
            return Ok(kind.deny(&format!(
                "this bridge turn is being stopped, so `{tool_name}` was not run. Do not retry; stop."
            )));
        }
    }

    let mut banner = QuestionBanner::open_for_session(kind == GateKind::Interactive);
    banner.paint_approval(&tool_name);
    let gate_clock = Instant::now();
    let deadline = gate_clock + wait;
    let mut last_paint = Instant::now();

    while Instant::now() < deadline {
        std::thread::sleep(POLL_INTERVAL);
        if last_paint.elapsed() >= WAIT_BAR_REFRESH {
            banner.paint_approval(&tool_name);
            last_paint = Instant::now();
        }
        if let Some(decision) = approval_decision(&conn, &approval_id)? {
            banner.finish();
            return apply_approval_decision(&conn, kind, &thread_id, &tool_name, &decision, now);
        }
        if kind == GateKind::Interactive && !away_mode_active() {
            let settle_now = now.saturating_add(gate_clock.elapsed().as_millis() as u64);
            let outcome =
                crate::state::settle_expired_and_cancel_push(&conn, &approval_id, settle_now)?;
            banner.finish();
            return match outcome {
                crate::state::SettleOutcome::Answered => {
                    let decision = approval_decision(&conn, &approval_id)?
                        .unwrap_or_else(|| "expired".to_string());
                    apply_approval_decision(
                        &conn, kind, &thread_id, &tool_name, &decision, settle_now,
                    )
                }
                crate::state::SettleOutcome::Expired => Ok(no_opinion()),
            };
        }
    }

    let settle_now = now.saturating_add(gate_clock.elapsed().as_millis() as u64);
    let outcome = crate::state::settle_expired_and_cancel_push(&conn, &approval_id, settle_now)?;
    banner.finish();
    match outcome {
        crate::state::SettleOutcome::Answered => {
            let decision =
                approval_decision(&conn, &approval_id)?.unwrap_or_else(|| "expired".to_string());
            apply_approval_decision(&conn, kind, &thread_id, &tool_name, &decision, settle_now)
        }
        crate::state::SettleOutcome::Expired => Ok(match kind {
            GateKind::Interactive => no_opinion(),
            GateKind::Headless => kind.deny(&format!(
                "Nobody approved `{tool_name}` from Telegram in time, so it was not run. Do not retry it; tell the user what you planned to do and stop."
            )),
        }),
    }
}

fn apply_approval_decision(
    conn: &rusqlite::Connection,
    kind: GateKind,
    thread_id: &str,
    tool_name: &str,
    decision: &str,
    now: u64,
) -> Result<Value> {
    match decision {
        "allow" => Ok(kind.allow()),
        "allow_session" => {
            set_approval_auto_allow(conn, thread_id, tool_name, now)?;
            Ok(kind.allow())
        }
        "deny" => Ok(kind.deny(&format!(
            "The user denied `{tool_name}` from Telegram. Do not retry this action unless the user asks for it."
        ))),
        "expired" => Ok(match kind {
            GateKind::Interactive => no_opinion(),
            GateKind::Headless => kind.deny(&format!(
                "The Telegram approval window for `{tool_name}` expired without approval, so it was denied. Do not retry; stop."
            )),
        }),
        other => Ok(match kind {
            GateKind::Interactive => no_opinion(),
            GateKind::Headless => kind.deny(&format!(
                "Unrecognized approval decision `{other}` for `{tool_name}`; failing closed."
            )),
        }),
    }
}

// ---------------------------------------------------------------------------
// PreToolUse `ask_question` gate (single question & multi-question held batch)

#[derive(Debug, Clone)]
struct ParsedQuestion {
    question_raw: String,
    question_display: String,
    options: Vec<String>,
    multi_select: bool,
}

fn parse_questions_array(payload: &Value) -> Vec<ParsedQuestion> {
    let items = extract_tool_args(payload)
        .and_then(|args| args.get("questions"))
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let mut out = Vec::new();
    for item in items {
        let raw = item
            .get("question")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        let display = raw.trim().to_string();
        if display.is_empty() {
            continue;
        }
        let multi_select = item
            .get("is_multi_select")
            .or_else(|| item.get("multiSelect"))
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let options = item
            .get("options")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(|opt| {
                        opt.as_str()
                            .or_else(|| opt.get("label").and_then(Value::as_str))
                    })
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string)
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        out.push(ParsedQuestion {
            question_raw: raw,
            question_display: display,
            options,
            multi_select,
        });
    }
    out
}

pub(crate) fn run_question_gate<R: Read>(reader: &mut R, now: u64) -> Result<Value> {
    let owning_turn = std::env::var(BRIDGE_TURN_ENV)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let is_headless = owning_turn.is_some();
    if !is_headless && !away_mode_active() {
        return Ok(no_opinion());
    }
    let payload = read_hook_payload(reader)?;
    let tool_name = extract_tool_name(&payload);
    if tool_name != "ask_question" && tool_name != "AskUserQuestion" {
        return Ok(no_opinion());
    }
    let Ok(config) = load_daemon_config() else {
        return Ok(no_opinion());
    };
    let Some(telegram) = config.telegram.clone() else {
        return Ok(no_opinion());
    };
    let current_recipient = telegram_recipient_key(&telegram);
    let conn = create_state_db(&state_db_path()?)?;
    let mut thread_id = extract_root_thread_id(&payload);
    if let Some(turn_id) = owning_turn.as_deref() {
        if !thread_id.is_empty() {
            let _ = crate::state::rebind_bridge_turn_thread_id(&conn, turn_id, &thread_id);
        } else if let Some(recorded) = conn
            .query_row(
                "SELECT thread_id FROM bridge_turns WHERE turn_id = ?1",
                params![turn_id],
                |row| row.get::<_, String>(0),
            )
            .optional()?
        {
            thread_id = recorded;
        }
        if !crate::state::bridge_turn_running_for_recipient(&conn, turn_id, &current_recipient)? {
            return Ok(GateKind::Headless.deny(
                "this Telegram bridge turn is no longer active for the configured recipient, so `ask_question` was denied. Do not retry; stop.",
            ));
        }
    }
    if thread_id.is_empty() {
        return Ok(no_opinion());
    }
    let questions = parse_questions_array(&payload);
    if questions.is_empty() {
        return Ok(no_opinion());
    }

    let session_window = if is_headless {
        SessionWindow::Background
    } else {
        current_session_window()
    };
    let windowless = session_window == SessionWindow::Background;
    let agy = config.agy.clone().unwrap_or_default();
    let desired_wait = if windowless {
        WINDOWLESS_APPROVAL_WAIT
    } else {
        Duration::from_secs(agy.approval_timeout_seconds.clamp(5, 86_400))
    };
    let wait = clamp_wait_to_owning_turn(&conn, owning_turn.as_deref(), now, desired_wait);
    let cwd = payload
        .get("cwd")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty());

    let xtest_terminal = (!is_headless
        && session_window == SessionWindow::Window
        && xinput_listener_healthy(now)
        && crate::xtest_dialog::xtest_environment_ready())
    .then(crate::agy::session_terminal)
    .flatten();
    if let Some(terminal) = xtest_terminal {
        return release_xtest_question_batch(
            &conn,
            &telegram.chat_id,
            &thread_id,
            extract_tool_call_id(&payload).as_deref(),
            &questions,
            cwd,
            session_window,
            &terminal,
            now,
        );
    }

    if questions.len() > 1 {
        return run_held_question_batch(
            &conn,
            &telegram.chat_id,
            &current_recipient,
            &thread_id,
            extract_tool_call_id(&payload).as_deref(),
            &questions,
            cwd,
            session_window,
            owning_turn.as_deref(),
            is_headless,
            wait,
            now,
        );
    }

    let q = &questions[0];
    let question_id = format!("q{}", generate_session_uuid()?.replace('-', ""));
    let expires_at = now + wait.as_millis() as u64;

    {
        let tx = conn.unchecked_transaction()?;
        if let Some(turn_id) = owning_turn.as_deref() {
            if !crate::state::bridge_turn_running_for_recipient(&tx, turn_id, &current_recipient)? {
                return Ok(GateKind::Headless.deny(
                    "this Telegram bridge turn is no longer active for the configured recipient, so `ask_question` was denied. Do not retry; stop.",
                ));
            }
        }
        crate::state::create_pending_question(
            &tx,
            &question_id,
            &thread_id,
            &q.question_display,
            &q.options,
            q.multi_select,
            now,
            expires_at,
        )?;
        if let Some(turn_id) = owning_turn.as_deref() {
            crate::state::set_question_turn_owner(&tx, &question_id, turn_id)?;
        }
        let event = build_question_outbound_event(
            &tx,
            &telegram.chat_id,
            &thread_id,
            &question_id,
            &q.question_display,
            &q.options,
            q.multi_select,
            cwd,
            session_window,
            now,
        )?;
        enqueue_outbound_event(&tx, &event, now, "bridge")?;
        tx.commit()?;
    }

    let resolve_single = |answer: &str| -> String {
        if q.multi_select {
            answer.to_string()
        } else {
            resolve_answer(answer, &q.options)
        }
    };

    let mut banner = QuestionBanner::open_for_session(!is_headless);
    banner.paint_question(&q.question_display);
    let gate_clock = Instant::now();
    let deadline = gate_clock + wait;
    let mut last_paint = Instant::now();

    while Instant::now() < deadline {
        std::thread::sleep(POLL_INTERVAL);
        if last_paint.elapsed() >= WAIT_BAR_REFRESH {
            banner.paint_question(&q.question_display);
            last_paint = Instant::now();
        }
        if let Some(answer) = crate::state::question_answer(&conn, &question_id)? {
            banner.finish();
            if answer.as_str() == crate::state::QUESTION_EXPIRED {
                return Ok(expired_question_result(is_headless));
            }
            let resolved = resolve_single(&answer);
            return Ok(answered_questions_result(&[(
                &q.question_raw,
                Some(resolved),
            )]));
        }
        if let Some(turn_id) = owning_turn.as_deref() {
            if crate::state::bridge_turn_status(&conn, turn_id)?.as_deref() != Some("running") {
                let settle_now = now.saturating_add(gate_clock.elapsed().as_millis() as u64);
                let _ = crate::state::settle_expired_question_and_cancel_push(
                    &conn,
                    &question_id,
                    settle_now,
                );
                banner.finish();
                return Ok(GateKind::Headless.deny(
                    "this Telegram bridge turn was stopped while waiting for `ask_question`. Stop.",
                ));
            }
        }
        if !is_headless && !away_mode_active() {
            let settle_now = now.saturating_add(gate_clock.elapsed().as_millis() as u64);
            let outcome = crate::state::settle_expired_question_and_cancel_push(
                &conn,
                &question_id,
                settle_now,
            )?;
            banner.finish();
            return match outcome {
                Some(answer) if answer.as_str() != crate::state::QUESTION_EXPIRED => {
                    let resolved = resolve_single(&answer);
                    Ok(answered_questions_result(&[(
                        &q.question_raw,
                        Some(resolved),
                    )]))
                }
                _ => Ok(no_opinion()),
            };
        }
    }

    let settle_now = now.saturating_add(gate_clock.elapsed().as_millis() as u64);
    let outcome =
        crate::state::settle_expired_question_and_cancel_push(&conn, &question_id, settle_now)?;
    banner.finish();
    match outcome {
        Some(answer) if answer.as_str() != crate::state::QUESTION_EXPIRED => {
            let resolved = resolve_single(&answer);
            Ok(answered_questions_result(&[(
                &q.question_raw,
                Some(resolved),
            )]))
        }
        _ => Ok(expired_question_result(is_headless)),
    }
}

#[allow(clippy::too_many_arguments)]
fn run_held_question_batch(
    conn: &rusqlite::Connection,
    chat_id: &str,
    current_recipient: &str,
    thread_id: &str,
    tool_call_id: Option<&str>,
    questions: &[ParsedQuestion],
    cwd: Option<&str>,
    session_window: SessionWindow,
    owning_turn: Option<&str>,
    is_headless: bool,
    wait: Duration,
    now: u64,
) -> Result<Value> {
    let total = questions.len();
    let batch_id = match tool_call_id {
        Some(id) if !id.is_empty() => id.to_string(),
        _ => format!("batch-{}", generate_session_uuid()?.replace('-', "")),
    };
    let expires_at = now + wait.as_millis() as u64;
    let mut question_ids = Vec::with_capacity(total);

    {
        let tx = conn.unchecked_transaction()?;
        if let Some(turn_id) = owning_turn {
            if !crate::state::bridge_turn_running_for_recipient(&tx, turn_id, current_recipient)? {
                return Ok(GateKind::Headless.deny(
                    "this Telegram bridge turn is no longer active for the configured recipient, so `ask_question` was denied. Do not retry; stop.",
                ));
            }
        }
        for (seq, q) in questions.iter().enumerate() {
            let qid = format!("q{}", generate_session_uuid()?.replace('-', ""));
            crate::state::create_pending_question(
                &tx,
                &qid,
                thread_id,
                &q.question_display,
                &q.options,
                q.multi_select,
                now,
                expires_at,
            )?;
            crate::state::set_question_batch(&tx, &qid, &batch_id, seq, total)?;
            if let Some(turn_id) = owning_turn {
                crate::state::set_question_turn_owner(&tx, &qid, turn_id)?;
            }
            let titled = format!("【第 {}/{total} 问】{}", seq + 1, q.question_display);
            let event = build_question_outbound_event(
                &tx,
                chat_id,
                thread_id,
                &qid,
                &titled,
                &q.options,
                q.multi_select,
                cwd,
                session_window,
                now,
            )?;
            enqueue_outbound_event(&tx, &event, now, "bridge")?;
            question_ids.push(qid);
        }
        let anchor_id = &question_ids[0];
        let submit_body = format!(
            "📋 以上共 {total} 道题：全部作答后会自动提交；若只想回答其中一部分，选好后点下方「📨 提交已答的」。"
        );
        let submit_ev = batch_submit_event(
            &tx,
            chat_id,
            thread_id,
            &batch_id,
            anchor_id,
            &submit_body,
            cwd,
            &format!("question-batch-submit:{batch_id}"),
            now,
        )?;
        enqueue_outbound_event(&tx, &submit_ev, now, "bridge")?;
        tx.commit()?;
    }

    let banner_title = format!("共 {total} 道题 · {}", questions[0].question_display);
    let mut banner = QuestionBanner::open_for_session(!is_headless);
    banner.paint_question(&banner_title);
    let gate_clock = Instant::now();
    let deadline = gate_clock + wait;
    let mut last_paint = Instant::now();

    while Instant::now() < deadline {
        std::thread::sleep(POLL_INTERVAL);
        if last_paint.elapsed() >= WAIT_BAR_REFRESH {
            banner.paint_question(&banner_title);
            last_paint = Instant::now();
        }
        if let Some(done) = try_finalize_held_batch(
            conn,
            &batch_id,
            thread_id,
            &question_ids,
            questions,
            is_headless,
            now.saturating_add(gate_clock.elapsed().as_millis() as u64),
        )? {
            banner.finish();
            return Ok(done);
        }
        if let Some(turn_id) = owning_turn {
            if crate::state::bridge_turn_status(conn, turn_id)?.as_deref() != Some("running") {
                let settle_now = now.saturating_add(gate_clock.elapsed().as_millis() as u64);
                for qid in &question_ids {
                    let _ = crate::state::settle_expired_question_and_cancel_push(
                        conn, qid, settle_now,
                    );
                }
                banner.finish();
                return Ok(GateKind::Headless.deny(
                    "this Telegram bridge turn was stopped while waiting for `ask_question`. Stop.",
                ));
            }
        }
        if !is_headless && !away_mode_active() {
            let settle_now = now.saturating_add(gate_clock.elapsed().as_millis() as u64);
            for qid in &question_ids {
                let _ =
                    crate::state::settle_expired_question_and_cancel_push(conn, qid, settle_now);
            }
            banner.finish();
            return Ok(no_opinion());
        }
    }

    let settle_now = now.saturating_add(gate_clock.elapsed().as_millis() as u64);
    if let Some(done) = try_finalize_held_batch(
        conn,
        &batch_id,
        thread_id,
        &question_ids,
        questions,
        is_headless,
        settle_now,
    )? {
        banner.finish();
        return Ok(done);
    }
    for qid in &question_ids {
        let _ = crate::state::settle_expired_question_and_cancel_push(conn, qid, settle_now);
    }
    banner.finish();
    Ok(expired_question_result(is_headless))
}

fn try_finalize_held_batch(
    conn: &rusqlite::Connection,
    batch_id: &str,
    thread_id: &str,
    question_ids: &[String],
    questions: &[ParsedQuestion],
    is_headless: bool,
    now: u64,
) -> Result<Option<Value>> {
    let submitted = crate::state::batch_submitted(conn, &question_ids[0])?;
    let mut answers: Vec<Option<String>> = Vec::with_capacity(question_ids.len());
    let mut expired_count = 0usize;
    for (qid, q) in question_ids.iter().zip(questions.iter()) {
        let resolve_tab = |raw: &str| -> String {
            if q.multi_select {
                raw.to_string()
            } else {
                resolve_answer(raw, &q.options)
            }
        };
        let ans = crate::state::question_answer(conn, qid)?;
        match ans {
            Some(a) if a.as_str() != crate::state::QUESTION_EXPIRED => {
                answers.push(Some(resolve_tab(&a)));
            }
            Some(_) => {
                expired_count += 1;
                answers.push(None);
            }
            None => {
                // Also check `staged_answer` if staged before submission
                let staged: Option<String> = conn
                    .query_row(
                        "SELECT staged_answer FROM pending_questions WHERE question_id = ?1",
                        params![qid],
                        |row| row.get(0),
                    )
                    .optional()?
                    .flatten();
                answers.push(staged.map(|s| resolve_tab(&s)));
            }
        }
    }
    if !submitted && !question_ids.is_empty() && expired_count == question_ids.len() {
        return Ok(Some(expired_question_result(is_headless)));
    }
    let all_answered = answers.iter().all(Option::is_some);
    if !all_answered && !submitted {
        return Ok(None);
    }

    // Persist finalized answers / expire skipped tabs so the daemon finalizer
    // collapses every message and poll in the batch on Telegram.
    let tx = conn.unchecked_transaction()?;
    crate::state::mark_batch_submitted(&tx, batch_id, thread_id, now)?;
    for (qid, ans) in question_ids.iter().zip(answers.iter()) {
        match ans {
            Some(resolved) => {
                let _ = crate::state::record_question_answer(&tx, qid, resolved, now)?;
            }
            None => {
                let _ = crate::state::expire_or_take_answer(&tx, qid, now)?;
            }
        }
    }
    tx.commit()?;

    let pairs: Vec<(&str, Option<String>)> = questions
        .iter()
        .zip(answers)
        .map(|(q, a)| (q.question_raw.as_str(), a))
        .collect();
    Ok(Some(answered_questions_result(&pairs)))
}

fn answered_questions_result(pairs: &[(&str, Option<String>)]) -> Value {
    let mut lines = Vec::with_capacity(pairs.len() + 2);
    lines.push("The user answered your `ask_question` prompt via Telegram:".to_string());
    for (idx, (question, answer)) in pairs.iter().enumerate() {
        let q = question.trim();
        let a = answer.as_deref().unwrap_or("(skipped / left unanswered)");
        lines.push(format!("{}. Question: {q}\n   Answer: {a}", idx + 1));
    }
    lines.push(
        "Treat these as the user's authoritative answers and proceed directly without calling `ask_question` again for the same questions."
            .to_string(),
    );
    GateKind::Interactive.deny(&lines.join("\n"))
}

fn expired_question_result(is_headless: bool) -> Value {
    if is_headless {
        GateKind::Headless.deny(
            "Nobody answered `ask_question` on Telegram before the timeout expired. State your open question in your final message and stop.",
        )
    } else {
        no_opinion()
    }
}

#[allow(clippy::too_many_arguments)]
fn build_question_outbound_event(
    conn: &rusqlite::Connection,
    chat_id: &str,
    thread_id: &str,
    question_id: &str,
    display_question: &str,
    options: &[String],
    multi_select: bool,
    cwd: Option<&str>,
    session_window: SessionWindow,
    now: u64,
) -> Result<Value> {
    let fits_inline = !options.is_empty() && options.len() <= MAX_INLINE_OPTION_BUTTONS;
    let use_poll = multi_select && poll_fits(options);
    let use_checkboxes = multi_select && !use_poll && fits_inline;
    let use_single_buttons = !multi_select && fits_inline;
    let buttons = if use_single_buttons {
        question_answer_buttons(conn, chat_id, thread_id, question_id, options, now)?
    } else if use_checkboxes {
        checkbox_buttons(conn, chat_id, thread_id, question_id, options, now)?
    } else {
        Vec::new()
    };
    let colored_buttons = if use_single_buttons { buttons.len() } else { 0 };
    let all_options_on_widget = use_poll
        || use_checkboxes
        || (use_single_buttons && !buttons.is_empty() && buttons.len() >= options.len());
    let body = question_body_with_widget(
        display_question,
        options,
        multi_select,
        colored_buttons,
        all_options_on_widget,
    );
    let mut event = json!({
        "type": "question_request",
        "threadId": thread_id,
        "questionId": question_id,
        "observedAt": now,
        "eventKey": format!("question:{question_id}"),
        "lastPreview": body,
        "buttons": buttons,
        "checkboxes": use_checkboxes,
        "terminalVisibility": terminal_visibility(session_window),
        "thread": {
            "threadId": thread_id,
            "cwd": cwd,
            "project": crate::projects::derive_project_label(cwd),
            "lastPreview": body
        }
    });
    if use_poll {
        event["poll"] = json!({
            "question": display_question,
            "options": options
        });
    }
    Ok(event)
}

// ---------------------------------------------------------------------------
// Unanswered batch reminders

pub(crate) fn enqueue_batch_reminders(conn: &rusqlite::Connection, now: u64) -> Result<usize> {
    let Ok(config) = load_daemon_config() else {
        return Ok(0);
    };
    let Some(telegram) = config.telegram.as_ref() else {
        return Ok(0);
    };
    conn.execute_batch("BEGIN IMMEDIATE")?;
    let result = (|| -> Result<usize> {
        let due = crate::state::due_batch_reminders(conn, now, BATCH_REMINDER_QUIET_MS)?;
        let mut queued = 0;
        for reminder in due {
            let names = |seqs: &[usize]| {
                seqs.iter()
                    .map(|seq| format!("第 {} 问", seq + 1))
                    .collect::<Vec<_>>()
                    .join("、")
            };
            let mut body = format!(
                "⏰ 这组 {} 道题还没答完：已答 {} 题",
                reminder.total, reminder.answered
            );
            if !reminder.missing.is_empty() {
                body.push_str(&format!(
                    "，还差{}（往上翻找到这些题点选项即可）",
                    names(&reminder.missing)
                ));
            }
            body.push_str("。\n不想再答了，点下面的按钮只提交已答的。");
            let event = batch_submit_event(
                conn,
                &telegram.chat_id,
                &reminder.thread_id,
                &reminder.batch_id,
                &reminder.anchor_question_id,
                &body,
                None,
                &format!("question-remind:{}:{now}", reminder.batch_id),
                now,
            )?;
            enqueue_outbound_event(conn, &event, now, "bridge")?;
            crate::state::mark_batch_reminded(conn, &reminder.batch_id, &reminder.thread_id, now)?;
            queued += 1;
        }
        Ok(queued)
    })();
    match result {
        Ok(queued) => {
            conn.execute_batch("COMMIT")?;
            Ok(queued)
        }
        Err(error) => {
            let _ = conn.execute_batch("ROLLBACK");
            Err(error)
        }
    }
}

// ---------------------------------------------------------------------------
// Top single-line reverse-video terminal status bar (`QuestionBanner`)

static BANNER_SIGNAL_TTY_FD: AtomicI32 = AtomicI32::new(-1);

#[cfg(unix)]
extern "C" fn banner_signal_handler(sig: libc::c_int) {
    let fd = BANNER_SIGNAL_TTY_FD.swap(-1, Ordering::SeqCst);
    if fd >= 0 {
        unsafe {
            trigger_sigwinch_repaint_fd(fd);
            libc::close(fd);
        }
    }
    unsafe {
        libc::_exit(128 + sig);
    }
}

#[cfg(unix)]
unsafe fn trigger_sigwinch_repaint_fd(fd: libc::c_int) {
    let mut ws: libc::winsize = std::mem::zeroed();
    if libc::ioctl(fd, libc::TIOCGWINSZ, &mut ws) == 0 && ws.ws_col > 2 {
        let mut narrow = ws;
        narrow.ws_col = ws.ws_col - 1;
        let _ = libc::ioctl(fd, libc::TIOCSWINSZ, &narrow);
        let pause = libc::timespec {
            tv_sec: 0,
            tv_nsec: 120_000_000,
        };
        let _ = libc::nanosleep(&pause, std::ptr::null_mut());
        let _ = libc::ioctl(fd, libc::TIOCSWINSZ, &ws);
    }
}

struct QuestionBanner {
    tty: Option<std::fs::File>,
    finished: bool,
}

impl QuestionBanner {
    fn open_for_session(enabled: bool) -> Self {
        if !enabled {
            return Self {
                tty: None,
                finished: true,
            };
        }
        let tty = session_tty_path().and_then(|path: PathBuf| {
            std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(path)
                .ok()
        });
        #[cfg(unix)]
        if let Some(file) = &tty {
            use std::os::unix::io::AsRawFd;
            let dup_fd = unsafe { libc::dup(file.as_raw_fd()) };
            if dup_fd >= 0 {
                BANNER_SIGNAL_TTY_FD.store(dup_fd, Ordering::SeqCst);
                unsafe {
                    libc::signal(
                        libc::SIGINT,
                        banner_signal_handler as *const () as libc::sighandler_t,
                    );
                    libc::signal(
                        libc::SIGTERM,
                        banner_signal_handler as *const () as libc::sighandler_t,
                    );
                    libc::signal(
                        libc::SIGHUP,
                        banner_signal_handler as *const () as libc::sighandler_t,
                    );
                }
            }
        }
        let finished = tty.is_none();
        Self { tty, finished }
    }

    fn terminal_cols(file: &std::fs::File) -> usize {
        #[cfg(unix)]
        {
            use std::os::unix::io::AsRawFd;
            unsafe {
                let mut ws: libc::winsize = std::mem::zeroed();
                if libc::ioctl(file.as_raw_fd(), libc::TIOCGWINSZ, &mut ws) == 0 && ws.ws_col > 0 {
                    return usize::from(ws.ws_col);
                }
            }
        }
        let _ = file;
        80
    }

    fn paint_question(&mut self, question: &str) {
        let Some(file) = self.tty.as_mut() else {
            return;
        };
        let cols = Self::terminal_cols(file);
        let line = format_status_bar_line(
            &[
                (
                    "⏳ tinyATB：有提问在等手机作答（/back 收回到本终端）· ",
                    true,
                ),
                ("⏳ 提问在等手机（/back 收回）· ", true),
                ("⏳ 等手机 /back", false),
                ("/back", false),
            ],
            question,
            cols,
        );
        let _ = write!(file, "\x1b7\x1b[1;1H\x1b[2K\x1b[7m{line}\x1b[0m\x1b8");
        let _ = file.flush();
    }

    fn paint_approval(&mut self, tool_name: &str) {
        let Some(file) = self.tty.as_mut() else {
            return;
        };
        let cols = Self::terminal_cols(file);
        let line = format_status_bar_line(
            &[
                (
                    "⏳ tinyATB：有操作在等手机审批（/back 收回到本终端）· ",
                    true,
                ),
                ("⏳ 审批在等手机（/back 收回）· ", true),
                ("⏳ 等手机 /back", false),
                ("/back", false),
            ],
            tool_name,
            cols,
        );
        let _ = write!(file, "\x1b7\x1b[1;1H\x1b[2K\x1b[7m{line}\x1b[0m\x1b8");
        let _ = file.flush();
    }

    fn finish(&mut self) {
        if self.finished {
            return;
        }
        self.finished = true;
        #[cfg(unix)]
        {
            let sig_fd = BANNER_SIGNAL_TTY_FD.swap(-1, Ordering::SeqCst);
            if sig_fd >= 0 {
                unsafe {
                    libc::signal(libc::SIGINT, libc::SIG_DFL);
                    libc::signal(libc::SIGTERM, libc::SIG_DFL);
                    libc::signal(libc::SIGHUP, libc::SIG_DFL);
                    libc::close(sig_fd);
                }
            }
            if let Some(file) = &self.tty {
                use std::os::unix::io::AsRawFd;
                unsafe {
                    trigger_sigwinch_repaint_fd(file.as_raw_fd());
                }
            }
        }
    }
}

impl Drop for QuestionBanner {
    fn drop(&mut self) {
        self.finish();
    }
}

fn char_cells(ch: char) -> usize {
    if (ch as u32) >= 0x1100 && !ch.is_ascii() {
        2
    } else {
        1
    }
}

fn terminal_safe(text: &str) -> String {
    text.chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

fn truncate_to_cells(text: &str, budget: usize) -> String {
    let mut used = 0usize;
    let mut out = String::new();
    for ch in text.chars() {
        let w = char_cells(ch);
        if used + w > budget {
            break;
        }
        used += w;
        out.push(ch);
    }
    out
}

fn format_status_bar_line(tiers: &[(&str, bool)], subject: &str, cols: usize) -> String {
    let budget = cols.saturating_sub(1);
    if budget == 0 {
        return String::new();
    }
    let clean_subject = terminal_safe(subject);
    for (prefix, append_subject) in tiers {
        let pw: usize = prefix.chars().map(char_cells).sum();
        if pw <= budget {
            if *append_subject && budget > pw {
                let tail = truncate_to_cells(&clean_subject, budget - pw);
                return format!("{prefix}{tail}");
            }
            return (*prefix).to_string();
        }
    }
    truncate_to_cells("/back", budget)
}

// ---------------------------------------------------------------------------
// Answer resolution, publication, buttons & polls

/// Resolve a user's Telegram reply against option labels:
/// 1. Exact case-sensitive or case-insensitive full match to an option label wins.
/// 2. Only when EVERY comma-separated token is a single valid option letter (`A`..),
///    expand letters to their option labels.
/// 3. Otherwise preserve the user's text verbatim (never mangling prose like
///    `A, but only locally` or labels containing commas like `Washington, D.C.`).
pub(crate) fn resolve_answer(answer: &str, options: &[String]) -> String {
    let trimmed = answer.trim();
    if trimmed.is_empty() || options.is_empty() {
        return trimmed.to_string();
    }
    if let Some(exact) = options.iter().find(|opt| opt.as_str() == trimmed) {
        return exact.clone();
    }
    if let Some(ci) = options.iter().find(|opt| opt.eq_ignore_ascii_case(trimmed)) {
        return ci.clone();
    }
    let parts: Vec<&str> = trimmed.split(',').map(str::trim).collect();
    if options.len() > MAX_INLINE_OPTION_BUTTONS && parts.len() == 1 {
        if let Ok(num) = parts[0].parse::<usize>() {
            if (1..=options.len()).contains(&num) {
                return options[num - 1].clone();
            }
        }
    }
    if parts.iter().all(|part| {
        let mut chars = part.chars();
        matches!(
            (chars.next(), chars.next()),
            (Some(c), None)
                if c.is_ascii_alphabetic()
                    && usize::from(c.to_ascii_uppercase() as u8 - b'A') < options.len()
        )
    }) {
        let mut chosen = Vec::new();
        for part in parts {
            let c = part.chars().next().unwrap().to_ascii_uppercase();
            let idx = usize::from(c as u8 - b'A');
            let label = &options[idx];
            if !chosen.contains(label) {
                chosen.push(label.clone());
            }
        }
        return chosen.join(", ");
    }
    trimmed.to_string()
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn publish_approval_request(
    conn: &rusqlite::Connection,
    chat_id: &str,
    approval_id: &str,
    thread_id: &str,
    tool_name: &str,
    summary: &str,
    headless: bool,
    session_window: Option<SessionWindow>,
    owning_turn: Option<&str>,
    cwd: Option<&str>,
    now: u64,
    expires_at: u64,
) -> Result<Publication> {
    let tx = rusqlite::Transaction::new_unchecked(conn, rusqlite::TransactionBehavior::Immediate)?;
    if let Some(turn_id) = owning_turn {
        let expected_rec = crate::config::read_daemon_config_raw()
            .ok()
            .flatten()
            .and_then(|c| c.telegram)
            .map(|tg| telegram_recipient_key(&tg))
            .unwrap_or_default();
        if !crate::state::bridge_turn_running_for_recipient(&tx, turn_id, &expected_rec)? {
            return Ok(Publication::OwnerNotRunning);
        }
    }
    let existing: Option<(Option<String>, i64)> = tx
        .query_row(
            "SELECT decision, expires_at FROM pending_approvals WHERE approval_id = ?1",
            params![approval_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    if let Some((decision, existing_expires)) = existing {
        return Ok(match decision {
            Some(decision) => Publication::AlreadyDecided(decision),
            None if (existing_expires as u64) < now => {
                let outcome =
                    crate::state::settle_expired_and_cancel_push_inner(&tx, approval_id, now)?;
                let decision = match outcome {
                    crate::state::SettleOutcome::Answered => {
                        crate::state::approval_decision(&tx, approval_id)?
                            .unwrap_or_else(|| "expired".to_string())
                    }
                    crate::state::SettleOutcome::Expired => "expired".to_string(),
                };
                tx.commit()?;
                return Ok(Publication::AlreadyDecided(decision));
            }
            None => Publication::AlreadyPublished,
        });
    }
    crate::state::create_pending_approval(
        &tx,
        approval_id,
        thread_id,
        tool_name,
        summary,
        headless,
        now,
        expires_at,
    )?;
    if let Some(turn_id) = owning_turn {
        crate::state::record_approval_turn_owner(&tx, approval_id, turn_id)?;
    }
    let buttons = approval_answer_buttons(&tx, chat_id, thread_id, approval_id, now)?;
    let mut event = json!({
        "type": "approval_request",
        "threadId": thread_id,
        "approvalId": approval_id,
        "toolName": tool_name,
        "observedAt": now,
        "eventKey": format!("approval:{approval_id}"),
        "lastPreview": summary,
        "buttons": buttons,
        "headless": headless,
        "thread": {
            "threadId": thread_id,
            "cwd": cwd,
            "project": crate::projects::derive_project_label(cwd),
            "lastPreview": summary
        }
    });
    if let Some(window) = session_window {
        event["terminalVisibility"] = json!(terminal_visibility(window));
    }
    enqueue_outbound_event(&tx, &event, now, "bridge")?;
    tx.commit()?;
    Ok(Publication::Published)
}

fn terminal_visibility(window: SessionWindow) -> &'static str {
    match window {
        SessionWindow::Background => crate::telegram::render::TERMINAL_VISIBILITY_BACKGROUND,
        SessionWindow::Window => crate::telegram::render::TERMINAL_VISIBILITY_WINDOW,
        SessionWindow::Unverified => crate::telegram::render::TERMINAL_VISIBILITY_UNVERIFIED,
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Publication {
    Published,
    AlreadyPublished,
    AlreadyDecided(String),
    OwnerNotRunning,
}

pub(crate) fn approval_answer_buttons(
    conn: &rusqlite::Connection,
    chat_id: &str,
    thread_id: &str,
    approval_id: &str,
    now: u64,
) -> Result<Vec<Value>> {
    let mut buttons = Vec::new();
    for (action, label) in [
        (TelegramCallbackAction::Approve, "✅ 允许"),
        (TelegramCallbackAction::ApproveSession, "🔁 本会话都允许"),
        (TelegramCallbackAction::Deny, "❌ 拒绝"),
    ] {
        let callback_id = format!(
            "ap{}",
            generate_session_uuid()?
                .replace('-', "")
                .chars()
                .take(16)
                .collect::<String>()
        );
        insert_telegram_callback_route(
            conn,
            &TelegramCallbackRoute {
                callback_id: callback_id.clone(),
                chat_id: chat_id.to_string(),
                message_id: None,
                thread_id: thread_id.to_string(),
                action,
                approval_id: Some(approval_id.to_string()),
                question_id: None,
                answer: None,
            },
            now,
        )?;
        buttons.push(json!({
            "text": label,
            "callbackId": callback_id,
            "action": action.as_str()
        }));
    }
    Ok(buttons)
}

pub(crate) fn question_answer_buttons(
    conn: &rusqlite::Connection,
    chat_id: &str,
    thread_id: &str,
    question_id: &str,
    options: &[String],
    now: u64,
) -> Result<Vec<Value>> {
    let mut buttons = Vec::new();
    for (index, label) in options.iter().enumerate().take(MAX_INLINE_OPTION_BUTTONS) {
        let callback_id = format!(
            "qa{}",
            generate_session_uuid()?
                .replace('-', "")
                .chars()
                .take(16)
                .collect::<String>()
        );
        insert_telegram_callback_route(
            conn,
            &TelegramCallbackRoute {
                callback_id: callback_id.clone(),
                chat_id: chat_id.to_string(),
                message_id: None,
                thread_id: thread_id.to_string(),
                action: TelegramCallbackAction::AnswerQuestion,
                approval_id: None,
                question_id: Some(question_id.to_string()),
                answer: Some(label.clone()),
            },
            now,
        )?;
        buttons.push(json!({
            "text": option_button_text(index, label, false),
            "callbackId": callback_id,
            "action": TelegramCallbackAction::AnswerQuestion.as_str(),
            "answer": label
        }));
    }
    Ok(buttons)
}

const OPTION_MARKERS: [&str; 8] = ["🔴", "🟠", "🟡", "🟢", "🔵", "🟣", "🟤", "⚫"];

fn option_marker(index: usize) -> &'static str {
    OPTION_MARKERS[index % OPTION_MARKERS.len()]
}

pub(crate) fn option_button_text(index: usize, label: &str, chosen: bool) -> String {
    let marker = if chosen { "✅" } else { option_marker(index) };
    let letter = if index < 26 {
        ((b'A' + index as u8) as char).to_string()
    } else {
        (index + 1).to_string()
    };
    format!("{marker}{letter} {}", truncate_tool_detail(label))
}

pub(crate) fn poll_fits(options: &[String]) -> bool {
    (2..=10).contains(&options.len())
}

pub(crate) fn checkbox_text(index: usize, label: &str, checked: bool) -> String {
    let letter = if index < 26 {
        ((b'A' + index as u8) as char).to_string()
    } else {
        (index + 1).to_string()
    };
    let mark = if checked { "✅" } else { "⬜" };
    format!("{mark} {letter} {}", truncate_tool_detail(label))
}

pub(crate) fn checkbox_buttons(
    conn: &rusqlite::Connection,
    chat_id: &str,
    thread_id: &str,
    question_id: &str,
    options: &[String],
    now: u64,
) -> Result<Vec<Value>> {
    let new_id = |prefix: &str| -> Result<String> {
        Ok(format!(
            "{prefix}{}",
            generate_session_uuid()?
                .replace('-', "")
                .chars()
                .take(16)
                .collect::<String>()
        ))
    };
    let mut buttons = Vec::new();
    for (index, label) in options.iter().enumerate().take(MAX_INLINE_OPTION_BUTTONS) {
        let callback_id = new_id("qt")?;
        insert_telegram_callback_route(
            conn,
            &TelegramCallbackRoute {
                callback_id: callback_id.clone(),
                chat_id: chat_id.to_string(),
                message_id: None,
                thread_id: thread_id.to_string(),
                action: TelegramCallbackAction::ToggleOption,
                approval_id: None,
                question_id: Some(question_id.to_string()),
                answer: Some(label.clone()),
            },
            now,
        )?;
        buttons.push(json!({
            "text": checkbox_text(index, label, false),
            "callbackId": callback_id,
            "action": TelegramCallbackAction::ToggleOption.as_str(),
            "answer": label
        }));
    }
    let callback_id = new_id("qc")?;
    insert_telegram_callback_route(
        conn,
        &TelegramCallbackRoute {
            callback_id: callback_id.clone(),
            chat_id: chat_id.to_string(),
            message_id: None,
            thread_id: thread_id.to_string(),
            action: TelegramCallbackAction::SubmitChecked,
            approval_id: None,
            question_id: Some(question_id.to_string()),
            answer: None,
        },
        now,
    )?;
    buttons.push(json!({
        "text": CHECKBOX_SUBMIT_TEXT,
        "callbackId": callback_id,
        "action": TelegramCallbackAction::SubmitChecked.as_str()
    }));
    Ok(buttons)
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn batch_submit_event(
    conn: &rusqlite::Connection,
    chat_id: &str,
    thread_id: &str,
    batch_id: &str,
    anchor_question_id: &str,
    body: &str,
    cwd: Option<&str>,
    event_key: &str,
    now: u64,
) -> Result<Value> {
    let callback_id = format!(
        "qs{}",
        generate_session_uuid()?
            .replace('-', "")
            .chars()
            .take(16)
            .collect::<String>()
    );
    insert_telegram_callback_route(
        conn,
        &TelegramCallbackRoute {
            callback_id: callback_id.clone(),
            chat_id: chat_id.to_string(),
            message_id: None,
            thread_id: thread_id.to_string(),
            action: TelegramCallbackAction::SubmitQuestionBatch,
            approval_id: None,
            question_id: Some(anchor_question_id.to_string()),
            answer: None,
        },
        now,
    )?;
    Ok(json!({
        "type": "question_request",
        "threadId": thread_id,
        "observedAt": now,
        "eventKey": event_key,
        "batchSubmit": true,
        "batchId": batch_id,
        "batchQuestionId": anchor_question_id,
        "lastPreview": body,
        "buttons": [{
            "text": "📨 提交已答的",
            "callbackId": callback_id,
            "action": TelegramCallbackAction::SubmitQuestionBatch.as_str()
        }],
        "thread": {
            "threadId": thread_id,
            "cwd": cwd,
            "project": crate::projects::derive_project_label(cwd),
            "lastPreview": body
        }
    }))
}

pub(crate) fn question_body_with_widget(
    question: &str,
    options: &[String],
    multi_select: bool,
    colored_buttons: usize,
    all_options_on_widget: bool,
) -> String {
    if options.is_empty() {
        return question.to_string();
    }
    let use_numbers = options.len() > MAX_INLINE_OPTION_BUTTONS;
    let sep = if options.len() <= 10 { "\n\n" } else { "\n" };
    let listed = options
        .iter()
        .enumerate()
        .map(|(index, label)| {
            if use_numbers {
                format!("{}. {label}", index + 1)
            } else if !multi_select && index < colored_buttons {
                format!(
                    "{}{}. {label}",
                    option_marker(index),
                    (b'A' + index as u8) as char
                )
            } else {
                format!("{}. {label}", (b'A' + index as u8) as char)
            }
        })
        .collect::<Vec<_>>()
        .join(sep);
    if all_options_on_widget {
        format!("{question}\n\n{listed}")
    } else if multi_select {
        let example = if use_numbers { "1,3" } else { "A,C" };
        format!("{question}\n\n{listed}\n\n（多选）回复本消息，逗号分隔，例如 {example}")
    } else {
        let example = if use_numbers { "1" } else { "A" };
        format!("{question}\n\n{listed}\n\n回复本消息编号（例如 {example}）或选项文本作答")
    }
}

pub(crate) fn tool_call_summary(tool_name: &str, tool_input: Option<&Value>) -> String {
    let Some(input) = tool_input else {
        return tool_name.to_string();
    };
    let detail = match tool_name {
        "run_command" | "Bash" => input
            .get("CommandLine")
            .or_else(|| input.get("command"))
            .and_then(Value::as_str)
            .map(str::to_string),
        "send_command_input" => input
            .get("Input")
            .and_then(Value::as_str)
            .map(str::to_string),
        "write_file"
        | "edit_file"
        | "read_file"
        | "delete_file"
        | "delete_directory"
        | "edit_notebook"
        | "execute_notebook"
        | "write_to_file"
        | "replace_file_content"
        | "multi_replace_file_content" => input
            .get("Path")
            .or_else(|| input.get("TargetFile"))
            .or_else(|| input.get("file_path"))
            .and_then(Value::as_str)
            .map(str::to_string),
        "search_web" => input
            .get("query")
            .and_then(Value::as_str)
            .map(str::to_string),
        _ => serde_json::to_string(input)
            .ok()
            .filter(|raw| raw != "{}" && raw != "null"),
    };
    match detail {
        Some(detail) if !detail.trim().is_empty() => {
            format!("{tool_name}: {}", truncate_tool_detail(detail.trim()))
        }
        _ => tool_name.to_string(),
    }
}

pub(crate) const INPUT_LISTENER_FILE: &str = "input-listener.json";
pub(crate) const INPUT_ACTIVITY_FILE: &str = "input-activity.json";
const INPUT_LISTENER_MAX_STALE_MS: u64 = 15_000;

/// True when the daemon's XInput2 physical-keyboard listener has written a
/// fresh heartbeat recently.
pub(crate) fn xinput_listener_healthy(now_ms: u64) -> bool {
    #[cfg(test)]
    if let Ok(raw) = std::env::var("TINYATB_TEST_LOCAL_INPUT") {
        return raw != "dead";
    }
    let Ok(dir) = crate::state::state_dir_path() else {
        return false;
    };
    let Ok(raw) = std::fs::read_to_string(dir.join(INPUT_LISTENER_FILE)) else {
        return false;
    };
    let Ok(v) = serde_json::from_str::<Value>(&raw) else {
        return false;
    };
    let Some(alive_at) = v.get("aliveAtMs").and_then(Value::as_u64) else {
        return false;
    };
    now_ms.saturating_sub(alive_at) <= INPUT_LISTENER_MAX_STALE_MS
}

/// Has a physical key been pressed on the X11 desktop at or after `since_ms`?
///
/// Returns:
/// - `Some(false)`: listener was continuously up since `<= since_ms`, its
///   heartbeat is fresh, and no physical key was pressed at or after `since_ms`.
/// - `Some(true)`: a physical key was pressed at or after `since_ms`.
/// - `None`: listener unavailable, stale, or restarted after `since_ms`
///   (`电脑优先` treats `None` conservatively as not provably untouched).
pub(crate) fn local_input_since(since_ms: u64) -> Option<bool> {
    #[cfg(test)]
    if let Ok(raw) = std::env::var("TINYATB_TEST_LOCAL_INPUT") {
        return match raw.as_str() {
            "clean" => Some(false),
            "touched" => Some(true),
            "dead" => None,
            _ => raw
                .strip_prefix("at:")
                .and_then(|s| s.parse::<u64>().ok())
                .map(|at| at >= since_ms),
        };
    }
    let now_ms = crate::now_millis().ok()?;
    let dir = crate::state::state_dir_path().ok()?;
    let hb_raw = std::fs::read_to_string(dir.join(INPUT_LISTENER_FILE)).ok()?;
    let hb: Value = serde_json::from_str(&hb_raw).ok()?;
    let alive_at = hb.get("aliveAtMs").and_then(Value::as_u64)?;
    let up_since = hb.get("upSinceMs").and_then(Value::as_u64)?;
    if now_ms.saturating_sub(alive_at) > INPUT_LISTENER_MAX_STALE_MS || up_since > since_ms {
        return None;
    }
    let act_path = dir.join(INPUT_ACTIVITY_FILE);
    if !act_path.exists() {
        return Some(false);
    }
    let act_raw = std::fs::read_to_string(&act_path).ok()?;
    let act: Value = serde_json::from_str(&act_raw).ok()?;
    let last_at = act.get("lastInputAtMs").and_then(Value::as_u64)?;
    Some(last_at >= since_ms)
}

fn transcript_mtime_ms(thread_id: &str) -> Option<u64> {
    let info = crate::agy::find_session_file(thread_id).ok()??;
    let modified = std::fs::metadata(info.path).ok()?.modified().ok()?;
    let dur = modified.duration_since(std::time::UNIX_EPOCH).ok()?;
    Some(dur.as_millis() as u64)
}

/// True when a reopened XTEST question's conversation wrote to its transcript
/// after the unconfirmed sweep's quiet proof — meaning the session already
/// moved on and retyping would hit a later prompt.
pub(crate) fn reopened_session_moved(
    conn: &rusqlite::Connection,
    question_id: &str,
    thread_id: &str,
) -> bool {
    let Ok(Some(proof_ms)) = crate::state::reopened_quiet_proof(conn, question_id) else {
        return false;
    };
    transcript_mtime_ms(thread_id).is_some_and(|mtime| mtime > proof_ms.saturating_add(1_000))
}

#[allow(clippy::too_many_arguments)]
fn release_xtest_question_batch(
    conn: &rusqlite::Connection,
    chat_id: &str,
    thread_id: &str,
    tool_call_id: Option<&str>,
    questions: &[ParsedQuestion],
    cwd: Option<&str>,
    session_window: SessionWindow,
    terminal: &crate::agy::SessionTerminal,
    now: u64,
) -> Result<Value> {
    let total = questions.len();
    let batch_id = match tool_call_id {
        Some(id) if !id.is_empty() => id.to_string(),
        _ => format!("batch-{}", generate_session_uuid()?.replace('-', "")),
    };
    let expires_at = now + WINDOWLESS_APPROVAL_WAIT.as_millis() as u64;
    let mut question_ids = Vec::with_capacity(total);

    let tx = conn.unchecked_transaction()?;
    for (seq, q) in questions.iter().enumerate() {
        let qid = format!("q{}", generate_session_uuid()?.replace('-', ""));
        crate::state::create_pending_question(
            &tx,
            &qid,
            thread_id,
            &q.question_display,
            &q.options,
            q.multi_select,
            now,
            expires_at,
        )?;
        crate::state::set_question_batch(&tx, &qid, &batch_id, seq, total)?;
        crate::state::mark_question_xtest_window(&tx, &qid, 0, terminal)?;
        let display = if total > 1 {
            format!("【第 {}/{total} 问】{}", seq + 1, q.question_display)
        } else {
            q.question_display.clone()
        };
        let event = build_question_outbound_event(
            &tx,
            chat_id,
            thread_id,
            &qid,
            &display,
            &q.options,
            q.multi_select,
            cwd,
            session_window,
            now,
        )?;
        enqueue_outbound_event(&tx, &event, now, "bridge")?;
        question_ids.push(qid);
    }
    let _ = crate::state::settle_stale_native_questions(&tx, thread_id, &batch_id, now)?;
    if total > 1 {
        let anchor_id = &question_ids[0];
        let submit_body = format!(
            "📋 以上共 {total} 道题（终端弹窗与手机同步开启，谁先答算谁的）：全部作答后自动提交；若只想答一部分，选好后点下方「📨 提交已答的」。"
        );
        let submit_ev = batch_submit_event(
            &tx,
            chat_id,
            thread_id,
            &batch_id,
            anchor_id,
            &submit_body,
            cwd,
            &format!("question-batch-submit:{batch_id}"),
            now,
        )?;
        enqueue_outbound_event(&tx, &submit_ev, now, "bridge")?;
    }
    tx.commit()?;

    // Return `{}` immediately so `agy`'s native BubbleTea `AskQuestionModel`
    // renders in the terminal while Telegram pushes the buttons/polls.
    Ok(no_opinion())
}

fn parse_native_answers_from_transcript(
    transcript_path: &str,
    min_step_idx: Option<u64>,
    questions: &[ParsedQuestion],
) -> Vec<(String, String)> {
    use std::io::{Read as _, Seek as _, SeekFrom};
    if transcript_path.trim().is_empty() || questions.is_empty() {
        return Vec::new();
    }
    let Ok(mut file) = std::fs::File::open(transcript_path) else {
        return Vec::new();
    };
    let Ok(meta) = file.metadata() else {
        return Vec::new();
    };
    let tail_start = meta.len().saturating_sub(65_536);
    if file.seek(SeekFrom::Start(tail_start)).is_err() {
        return Vec::new();
    }
    let mut buf = Vec::new();
    if file.read_to_end(&mut buf).is_err() {
        return Vec::new();
    }
    let text = String::from_utf8_lossy(&buf);
    for line in text.lines().rev() {
        let trimmed = line.trim();
        if !trimmed.starts_with('{') || !trimmed.contains("A1:") {
            continue;
        }
        let Ok(entry) = serde_json::from_str::<Value>(trimmed) else {
            continue;
        };
        if entry.get("type").and_then(Value::as_str) != Some("GENERIC") {
            continue;
        }
        if let Some(min_idx) = min_step_idx {
            let entry_idx = entry.get("step_index").and_then(Value::as_u64).unwrap_or(0);
            if entry_idx < min_idx {
                continue;
            }
        }
        let Some(content) = entry.get("content").and_then(Value::as_str) else {
            continue;
        };
        let mut by_num: std::collections::HashMap<usize, String> = std::collections::HashMap::new();
        for raw_line in content.lines() {
            let l = raw_line.trim();
            let Some(rest) = l.strip_prefix('A') else {
                continue;
            };
            let Some((digits, val)) = rest.split_once(':') else {
                continue;
            };
            let Ok(num) = digits.parse::<usize>() else {
                continue;
            };
            if (1..=questions.len()).contains(&num) {
                let ans = val.trim();
                let formatted = if ans == "User Skipped" {
                    "（已跳过）".to_string()
                } else {
                    ans.to_string()
                };
                by_num.insert(num, formatted);
            }
        }
        if !by_num.is_empty() {
            let mut pairs = Vec::with_capacity(by_num.len());
            for (idx, q) in questions.iter().enumerate() {
                if let Some(ans) = by_num.remove(&(idx + 1)) {
                    pairs.push((q.question_display.clone(), ans));
                }
            }
            return pairs;
        }
    }
    Vec::new()
}

/// `PostToolUse(ask_question)` (`tinyatb question-answered-gate`): settles
/// XTEST-released interactive `ask_question` prompts when `agy`'s native TUI
/// dialog finishes (whether answered at the PC keyboard or via phone XTEST).
pub(crate) fn run_question_answered_gate<R: Read>(reader: &mut R, now: u64) -> Result<Value> {
    let Ok(payload) = read_hook_payload(reader) else {
        return Ok(no_opinion());
    };
    let tool_name = extract_tool_name(&payload);
    if tool_name != "ask_question" && tool_name != "AskUserQuestion" {
        return Ok(no_opinion());
    }
    let thread_id = extract_root_thread_id(&payload);
    if thread_id.is_empty() {
        return Ok(no_opinion());
    }
    let db_path = state_db_path()?;
    if !crate::state::session_has_open_native_question_readonly(&db_path, &thread_id) {
        return Ok(no_opinion());
    }
    let questions = parse_questions_array(&payload);
    let min_step_idx = payload.get("stepIdx").and_then(Value::as_u64);
    let transcript_path = payload
        .get("transcriptPath")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .map(str::to_string)
        .or_else(|| {
            crate::agy::find_session_file(&thread_id)
                .ok()
                .flatten()
                .map(|info| info.path.display().to_string())
        });
    let answers = transcript_path
        .as_deref()
        .map(|p| parse_native_answers_from_transcript(p, min_step_idx, &questions))
        .unwrap_or_default();

    let conn = create_state_db(&db_path)?;
    let pc_answered = crate::state::waiting_batches_for_thread(&conn, &thread_id, now)?;
    let _ = crate::state::record_native_answers_from_hook(&conn, &thread_id, &answers, now)?;
    for anchor in pc_answered {
        if let Err(err) = crate::telegram::declare_pc_won(&conn, &anchor, &thread_id, now) {
            eprintln!("tinyatb question-answered-gate: pc-won notice failed: {err:#}");
        }
    }
    Ok(no_opinion())
}

pub(crate) fn terminal_process_alive(terminal: &crate::agy::SessionTerminal) -> bool {
    #[cfg(test)]
    {
        let _ = terminal;
        std::env::var("TINYATB_TEST_TERMINAL_DEAD").as_deref() != Ok("1")
    }
    #[cfg(not(test))]
    {
        crate::agy::process_start_ticks(terminal.pid).as_deref() == Some(terminal.start.as_str())
    }
}

/// Daemon sweep: fold open XTEST prompts immediately when a physical key is
/// pressed on the PC desktop (`电脑优先`), and expire orphan XTEST prompts whose
/// owning terminal `agy` process has exited without firing `PostToolUse`.
pub(crate) fn sweep_pc_keyboard_wins(conn: &rusqlite::Connection, now: u64) -> Result<usize> {
    let live = crate::state::live_batches(conn, now)?;
    let mut declared = 0usize;
    for (anchor, thread_id, created_at) in live {
        let Some(rows) = crate::state::batch_rows(conn, &anchor, now).ok().flatten() else {
            continue;
        };
        if rows.inject_window.is_none() {
            continue;
        }
        if let Some(term) = rows.inject_terminal.as_ref() {
            if !terminal_process_alive(term) {
                let _ = crate::state::expire_xtest_batch_for_dead_terminal(
                    conn,
                    &rows.batch_id,
                    &thread_id,
                    now,
                )?;
                declared += 1;
                continue;
            }
        }
        if matches!(local_input_since(created_at), Some(true)) {
            crate::telegram::declare_pc_won(conn, &anchor, &thread_id, now)?;
            declared += 1;
        }
    }
    Ok(declared)
}

/// Daemon sweep: detect XTEST deliveries that received no `PostToolUse`
/// confirmation within [`crate::state::UNCONFIRMED_DELIVERY_MS`] (15s), reopen
/// single-select deliveries when safe, and notify Telegram.
pub(crate) fn reopen_unconfirmed_deliveries(
    conn: &rusqlite::Connection,
    now: u64,
) -> Result<usize> {
    let due = crate::state::unconfirmed_xtest_deliveries(
        conn,
        now,
        crate::state::UNCONFIRMED_DELIVERY_MS,
    )?;
    let mut handled = 0usize;
    for found in due {
        let moved = transcript_mtime_ms(&found.thread_id)
            .is_some_and(|mtime| mtime > found.typed_at.saturating_add(1_000));
        let pc_quiet = matches!(
            local_input_since(
                found
                    .typed_at
                    .saturating_add(crate::state::TYPED_PUBLISH_MS)
            ),
            Some(false)
        );
        let reopen = found.stamped && !found.multi_select && !moved && pc_quiet;
        if !crate::state::mark_unconfirmed_delivery(conn, &found, reopen, now)? {
            continue;
        }
        let label = crate::telegram::short_thread_id(&found.thread_id);
        let detail = if moved {
            "会话日志显示已继续推进，不再重复补打字。"
        } else if reopen {
            "已重新打开手机作答窗口，可再点一次按钮重试，或直接在电脑窗口确认。"
        } else {
            "为防重复切换勾选项，未自动重打，请到电脑终端窗口核对后按回车提交。"
        };
        let event = json!({
            "type": "bridge_notice",
            "threadId": found.thread_id,
            "observedAt": now,
            "eventKey": format!("xtest-unconfirmed:{}:{}", found.key, found.delivered_at),
            "message": format!(
                "⚠️ 🧵 {label} — 刚才发往终端弹窗「{}」的按键超过 15 秒未收到完成确认。{detail}",
                crate::telegram::render::trim_for_telegram_line(&found.question, 60)
            ),
        });
        let _ = enqueue_outbound_event(conn, &event, now, "bridge");
        handled += 1;
    }
    Ok(handled)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{write_daemon_config, AgyConfig, DaemonConfig, TelegramConfig};

    #[test]
    fn resolve_answer_preserves_commas_in_labels_and_free_text() {
        let opts = vec![
            "Washington, D.C.".to_string(),
            "New York".to_string(),
            "Boston".to_string(),
        ];
        assert_eq!(
            resolve_answer("Washington, D.C.", &opts),
            "Washington, D.C."
        );
        assert_eq!(resolve_answer("A", &opts), "Washington, D.C.");
        assert_eq!(resolve_answer("a, c", &opts), "Washington, D.C., Boston");
        assert_eq!(
            resolve_answer("A, but only locally", &opts),
            "A, but only locally"
        );
    }

    #[test]
    fn headless_gate_fast_exits_without_token_even_on_broken_state_dir() {
        let _guard = crate::state::test_env_lock();
        let bad_file =
            std::env::temp_dir().join(format!("tinyatb-not-a-dir-{}", std::process::id()));
        std::fs::write(&bad_file, "x").unwrap();
        std::env::set_var("TINYATB_STATE_DIR", &bad_file);
        std::env::remove_var(BRIDGE_TURN_ENV);

        let payload = r#"{"conversationId":"c1","toolCall":{"id":"t1","name":"run_command","args":{"CommandLine":"rm -rf /"}}}"#;
        let out = run_headless_approval_gate(&mut payload.as_bytes(), 1000);
        assert_eq!(out, json!({}));

        std::env::remove_var("TINYATB_STATE_DIR");
        let _ = std::fs::remove_file(&bad_file);
    }

    #[test]
    fn headless_gate_fails_closed_when_state_is_broken_or_turn_not_running() {
        let _guard = crate::state::test_env_lock();
        let bad_file =
            std::env::temp_dir().join(format!("tinyatb-broken-state-{}", std::process::id()));
        std::fs::write(&bad_file, "x").unwrap();
        std::env::set_var("TINYATB_STATE_DIR", &bad_file);
        std::env::set_var(BRIDGE_TURN_ENV, "turn-123");

        let payload = r#"{"conversationId":"c1","toolCall":{"id":"t1","name":"run_command","args":{"CommandLine":"touch x"}}}"#;
        let out = run_headless_approval_gate(&mut payload.as_bytes(), 1000);
        assert_eq!(out["decision"], "deny", "must fail closed: {out}");

        std::env::remove_var(BRIDGE_TURN_ENV);
        std::env::remove_var("TINYATB_STATE_DIR");
        let _ = std::fs::remove_file(&bad_file);
    }

    #[test]
    fn prompt_context_injects_only_on_first_invocation_in_away_mode() {
        let _guard = crate::state::test_env_lock();
        let root = std::env::temp_dir().join(format!("tinyatb-prompt-ctx-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        std::env::set_var("TINYATB_STATE_DIR", &root);
        std::env::remove_var(BRIDGE_TURN_ENV);

        let conn = create_state_db(&state_db_path().unwrap()).unwrap();
        crate::agy::set_away_mode(&conn, true, 1000).unwrap();

        let p0 = r#"{"conversationId":"c1","rootConversationId":"c1","invocationNum":0}"#;
        let out0 = run_prompt_context(&mut p0.as_bytes());
        let obj = out0.as_object().expect("PreInvocationHookResult object");
        assert_eq!(
            obj.len(),
            2,
            "must contain only injectSteps and terminationBehavior: {out0}"
        );
        assert_eq!(out0["terminationBehavior"], "");
        let sys_msg = out0["injectSteps"][0]["systemMessage"]["systemMessage"]
            .as_str()
            .expect("nested systemMessage string");
        assert!(sys_msg.contains("ask_question"), "{sys_msg}");
        assert!(sys_msg.contains("Never end a response"), "{sys_msg}");

        let p1 = r#"{"conversationId":"c1","rootConversationId":"c1","invocationNum":1}"#;
        let out1 = run_prompt_context(&mut p1.as_bytes());
        assert_eq!(out1, json!({}), "subsequent model calls must not re-inject");

        let sub = r#"{"conversationId":"sub-2","rootConversationId":"c1","invocationNum":0}"#;
        assert_eq!(run_prompt_context(&mut sub.as_bytes()), json!({}));

        std::env::set_var("TINYATB_TEST_NONINTERACTIVE_AGY", "1");
        assert_eq!(
            run_prompt_context(&mut p0.as_bytes()),
            json!({}),
            "fresh one-shot agy -p without prior away coaching must inject nothing"
        );
        std::env::remove_var("TINYATB_TEST_NONINTERACTIVE_AGY");

        // Once `[tinyATB away mode]` has been persisted into `transcript.jsonl`,
        // switching to `/back` or resuming via `agy -p` must emit a one-time
        // superseding notice, and stay silent once superseded.
        let transcript = root.join("transcript.jsonl");
        let payload_with_tx = json!({
            "conversationId": "c1",
            "rootConversationId": "c1",
            "invocationNum": 0,
            "transcriptPath": transcript.display().to_string()
        })
        .to_string();
        std::fs::write(
            &transcript,
            format!(
                "{}\n",
                json!({"type":"SYSTEM_MESSAGE","content":format!("<SYSTEM_MESSAGE>{AWAY_MODE_PROMPT_CONTEXT}</SYSTEM_MESSAGE>")})
            ),
        )
        .unwrap();

        crate::agy::set_away_mode(&conn, false, 2000).unwrap();
        let back_out = run_prompt_context(&mut payload_with_tx.as_bytes());
        let back_msg = back_out["injectSteps"][0]["systemMessage"]["systemMessage"]
            .as_str()
            .expect("superseding back notice");
        assert!(back_msg.contains("[tinyATB back mode]"), "{back_msg}");

        std::fs::write(
            &transcript,
            format!(
                "{}\n{}\n",
                json!({"type":"SYSTEM_MESSAGE","content":format!("<SYSTEM_MESSAGE>{AWAY_MODE_PROMPT_CONTEXT}</SYSTEM_MESSAGE>")}),
                json!({"type":"SYSTEM_MESSAGE","content":format!("<SYSTEM_MESSAGE>{back_msg}</SYSTEM_MESSAGE>")}),
            ),
        )
        .unwrap();
        assert_eq!(
            run_prompt_context(&mut payload_with_tx.as_bytes()),
            json!({}),
            "already-superseded transcript must not re-inject on subsequent /back turns"
        );

        // Resuming an away-coached transcript via manual `-p` while away is ON:
        crate::agy::set_away_mode(&conn, true, 3000).unwrap();
        std::fs::write(
            &transcript,
            format!(
                "{}\n",
                json!({"type":"SYSTEM_MESSAGE","content":format!("<SYSTEM_MESSAGE>{AWAY_MODE_PROMPT_CONTEXT}</SYSTEM_MESSAGE>")})
            ),
        )
        .unwrap();
        std::env::set_var("TINYATB_TEST_NONINTERACTIVE_AGY", "1");
        let print_out = run_prompt_context(&mut payload_with_tx.as_bytes());
        std::env::remove_var("TINYATB_TEST_NONINTERACTIVE_AGY");
        let print_msg = print_out["injectSteps"][0]["systemMessage"]["systemMessage"]
            .as_str()
            .expect("superseding print notice");
        assert!(print_msg.contains("[tinyATB print mode]"), "{print_msg}");

        // Transitioning AFTER manual `-p` (`[tinyATB print mode]`) into `/back`
        // interactive TUI or a Telegram `BRIDGE_TURN_ENV` headless reply must
        // supersede the print-mode "without calling ask_question" directive too:
        std::fs::write(
            &transcript,
            format!(
                "{}\n{}\n",
                json!({"type":"SYSTEM_MESSAGE","content":format!("<SYSTEM_MESSAGE>{AWAY_MODE_PROMPT_CONTEXT}</SYSTEM_MESSAGE>")}),
                json!({"type":"SYSTEM_MESSAGE","content":format!("<SYSTEM_MESSAGE>{print_msg}</SYSTEM_MESSAGE>")}),
            ),
        )
        .unwrap();

        std::env::set_var(BRIDGE_TURN_ENV, "turn-after-print");
        let headless_out = run_prompt_context(&mut payload_with_tx.as_bytes());
        std::env::remove_var(BRIDGE_TURN_ENV);
        let headless_msg = headless_out["injectSteps"][0]["systemMessage"]["systemMessage"]
            .as_str()
            .expect("superseding headless reply notice after print mode");
        assert!(
            headless_msg.contains("[tinyATB headless reply mode]"),
            "{headless_msg}"
        );

        crate::agy::set_away_mode(&conn, false, 4000).unwrap();
        let back_after_print = run_prompt_context(&mut payload_with_tx.as_bytes());
        let back_after_print_msg = back_after_print["injectSteps"][0]["systemMessage"]
            ["systemMessage"]
            .as_str()
            .expect("superseding back notice after print mode");
        assert!(
            back_after_print_msg.contains("[tinyATB back mode]"),
            "{back_after_print_msg}"
        );

        std::env::remove_var("TINYATB_STATE_DIR");
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn question_gate_answers_agy_ask_question_via_deny_reason_contract() {
        let _guard = crate::state::test_env_lock();
        let root = std::env::temp_dir().join(format!("tinyatb-qgate-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        std::env::set_var("TINYATB_STATE_DIR", &root);
        std::env::remove_var(BRIDGE_TURN_ENV);

        write_daemon_config(&DaemonConfig {
            version: 1,
            bridge_command: "tinyatb".into(),
            events: "thread_waiting,thread_completed".into(),
            telegram: Some(TelegramConfig {
                bot_token: "123:tok".into(),
                chat_id: "456".into(),
                allowed_user_id: None,
            }),
            agy: Some(AgyConfig {
                approval_timeout_seconds: 5,
                ..AgyConfig::default()
            }),
            projects: vec![],
        })
        .unwrap();

        let conn = create_state_db(&state_db_path().unwrap()).unwrap();
        crate::agy::set_away_mode(&conn, true, 1000).unwrap();
        drop(conn);

        let root_bg = root.clone();
        let answerer = std::thread::spawn(move || {
            let db = root_bg.join("state.db");
            let conn = create_state_db(&db).unwrap();
            for _ in 0..100 {
                let qid: Option<String> = conn
                    .query_row(
                        "SELECT question_id FROM pending_questions LIMIT 1",
                        [],
                        |r| r.get(0),
                    )
                    .optional()
                    .unwrap();
                if let Some(qid) = qid {
                    crate::state::record_question_answer(&conn, &qid, "B", 1100).unwrap();
                    return;
                }
                std::thread::sleep(Duration::from_millis(50));
            }
            panic!("pending question row never appeared");
        });

        let payload = r#"{
            "conversationId": "conv-q1",
            "cwd": "/tmp",
            "toolCall": {
                "id": "call_q1",
                "name": "ask_question",
                "args": {
                    "questions": [{
                        "question": "Which database?",
                        "options": ["Postgres", "SQLite"],
                        "is_multi_select": false
                    }]
                }
            }
        }"#;
        let result = run_question_gate(&mut payload.as_bytes(), 1050).unwrap();
        answerer.join().unwrap();

        assert_eq!(result["decision"], "deny");
        let reason = result["reason"].as_str().unwrap();
        assert!(reason.contains("Which database?"), "{reason}");
        assert!(reason.contains("SQLite"), "{reason}");

        std::env::remove_var("TINYATB_STATE_DIR");
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn large_option_sets_never_silently_drop_candidates() {
        let conn = crate::state::create_state_db_in_memory().unwrap();
        let twelve: Vec<String> = (1..=12).map(|i| format!("Opt-{i}")).collect();
        let ev12 = build_question_outbound_event(
            &conn,
            "chat1",
            "conv1",
            "q12",
            "Pick many",
            &twelve,
            true,
            None,
            SessionWindow::Background,
            1000,
        )
        .unwrap();
        // 12 checkboxes + 1 submit button = 13 buttons, and full options stay in body
        assert_eq!(ev12["buttons"].as_array().unwrap().len(), 13);
        let body12 = ev12["lastPreview"].as_str().unwrap();
        assert!(body12.contains("A. Opt-1"), "{body12}");
        assert!(body12.contains("L. Opt-12"), "{body12}");

        // Long single-select and poll options are always listed untruncated in the bubble body.
        let long_a = format!("(Recommended) {}", "搜索防守补丁与蒸馏验证".repeat(35));
        let long_b = format!(
            "现在先用验证最稳的模型开跑排位 {}",
            "后台并行开发".repeat(35)
        );
        let ev_long = build_question_outbound_event(
            &conn,
            "chat1",
            "conv1",
            "q_long",
            "今天按哪个节奏推进？",
            &[long_a.clone(), long_b.clone()],
            false,
            None,
            SessionWindow::Background,
            1000,
        )
        .unwrap();
        let body_long = ev_long["lastPreview"].as_str().unwrap();
        assert!(
            body_long.contains(&format!("🔴A. {long_a}")),
            "full >300-char option A must appear untruncated in body: {body_long}"
        );
        assert!(
            body_long.contains(&format!("🟠B. {long_b}")),
            "full >300-char option B must appear untruncated in body: {body_long}"
        );
        assert!(
            !body_long.contains("回复本消息编号"),
            "widget-backed single-select body omits redundant text-only footer: {body_long}"
        );

        let ev_poll = build_question_outbound_event(
            &conn,
            "chat1",
            "conv1",
            "q_poll",
            "多选测试？",
            &[long_a.clone(), long_b.clone()],
            true,
            None,
            SessionWindow::Background,
            1000,
        )
        .unwrap();
        let body_poll = ev_poll["lastPreview"].as_str().unwrap();
        assert!(
            body_poll.contains(&format!("A. {long_a}")),
            "poll body must preserve >100-char option A in full: {body_poll}"
        );
        assert!(
            body_poll.contains(&format!("B. {long_b}")),
            "poll body must preserve >100-char option B in full: {body_poll}"
        );
        assert!(
            !body_poll.contains("逗号分隔"),
            "poll body relies on TELEGRAM_POLL_HINT without duplicating reply footer: {body_poll}"
        );

        let twenty_eight: Vec<String> = (1..=28).map(|i| format!("Candidate-{i}")).collect();
        let ev28 = build_question_outbound_event(
            &conn,
            "chat1",
            "conv1",
            "q28",
            "Pick one of 28",
            &twenty_eight,
            false,
            None,
            SessionWindow::Background,
            1000,
        )
        .unwrap();
        assert!(ev28["buttons"].as_array().unwrap().is_empty());
        let body = ev28["lastPreview"].as_str().unwrap();
        assert!(body.contains("28. Candidate-28"), "{body}");
        assert_eq!(resolve_answer("28", &twenty_eight), "Candidate-28");
    }

    #[test]
    fn xtest_window_question_releases_to_tui_and_phone_tap_types_then_post_hook_settles() {
        let _guard = crate::state::test_env_lock();
        let root = std::env::temp_dir().join(format!(
            "tinyatb-xtest-e2e-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&root).unwrap();
        std::env::set_var("TINYATB_STATE_DIR", &root);
        std::env::remove_var(BRIDGE_TURN_ENV);
        std::env::set_var("TINYATB_TEST_SESSION_WINDOW", "window");
        std::env::set_var("TINYATB_TEST_SESSION_TERMINAL", "4242:98765:/dev/pts/9");
        std::env::set_var("TINYATB_TEST_XTEST_READY", "1");
        std::env::set_var("TINYATB_TEST_LOCAL_INPUT", "clean");
        std::env::set_var("TINYATB_TEST_XTEST", "ok");
        let _ = crate::xtest_dialog::take_recorded_xtest_steps();

        write_daemon_config(&DaemonConfig {
            version: 1,
            bridge_command: "tinyatb".into(),
            events: "thread_waiting,thread_completed".into(),
            telegram: Some(TelegramConfig {
                bot_token: "123:tok".into(),
                chat_id: "456".into(),
                allowed_user_id: None,
            }),
            agy: Some(AgyConfig::default()),
            projects: vec![],
        })
        .unwrap();

        let conn = create_state_db(&state_db_path().unwrap()).unwrap();
        crate::agy::set_away_mode(&conn, true, 1_000).unwrap();

        let payload = r#"{
            "conversationId": "conv-xtest-1",
            "cwd": "/tmp",
            "toolCall": {
                "id": "call_xtest_1",
                "name": "ask_question",
                "args": {
                    "questions": [
                        {
                            "question": "Pick runtime?",
                            "options": ["Tokio", "Smol", "Std"],
                            "is_multi_select": false
                        },
                        {
                            "question": "Pick features?",
                            "options": ["TLS", "Metrics", "Tracing"],
                            "is_multi_select": true
                        }
                    ]
                }
            }
        }"#;
        // 1. PreToolUse releases immediately with `{}` so agy's native TUI opens!
        let pre = run_question_gate(&mut payload.as_bytes(), 2_000).unwrap();
        assert_eq!(pre, json!({}), "XTEST window gate must release to TUI");

        // Verify both rows were created with `inject_window = Some(0)` and `native_attach = 1`
        let qids: Vec<String> = {
            let mut stmt = conn
                .prepare(
                    "SELECT question_id FROM pending_questions
                     WHERE thread_id = 'conv-xtest-1' ORDER BY batch_seq ASC",
                )
                .unwrap();
            stmt.query_map([], |r| r.get(0))
                .unwrap()
                .collect::<rusqlite::Result<Vec<_>>>()
                .unwrap()
        };
        assert_eq!(qids.len(), 2);

        // 2. Phone stages Q1 ("Smol", index 1) and submits Q2 checkboxes ([0, 2] -> "TLS, Tracing"),
        //    which triggers `type_interactive_xtest_batch`!
        assert!(crate::state::stage_batch_answer(&conn, &qids[0], "Smol", 2_500).unwrap());
        let rows = crate::state::batch_rows(&conn, &qids[1], 2_550)
            .unwrap()
            .unwrap();
        assert_eq!(rows.inject_window, Some(0));

        assert!(crate::state::set_checked_options(&conn, &qids[1], &[0, 2]).unwrap());
        let (toast, retryable) = crate::telegram::submit_checked(&conn, &qids[1], 3_000).unwrap();
        assert!(!retryable, "toast={toast}");
        assert!(
            toast.contains("已把 2/2 题的答案送进电脑上的终端对话框"),
            "{toast}"
        );

        let steps = crate::xtest_dialog::take_recorded_xtest_steps();
        // Q1 index 1 (`D`), `E` advance to Q2, Q2 `[0, 2]` (`S,D,D,S`), then `enter`!
        assert!(
            steps
                .iter()
                .any(|s| s == "batch 44377815 tinyatb-mark D,E,S,D,D,S"),
            "unexpected XTEST steps: {steps:?}"
        );
        assert!(
            steps.iter().any(|s| s == "enter 44377815 tinyatb-mark"),
            "missing final enter: {steps:?}"
        );
        assert_eq!(steps.last().map(String::as_str), Some("pop"));

        // 3. PostToolUse (`question-answered-gate`) reads transcript.jsonl and finalizes!
        let transcript = root.join("transcript.jsonl");
        std::fs::write(
            &transcript,
            format!(
                "{}\n{}\n",
                json!({"step_index": 5, "type": "GENERIC", "content": "A1: OldAnswer\nA2: Old"}),
                json!({"step_index": 12, "type": "GENERIC", "content": "Created At: now\nA1: Smol\nA2: TLS, Tracing"}),
            ),
        )
        .unwrap();
        let post_payload = json!({
            "conversationId": "conv-xtest-1",
            "stepIdx": 12,
            "transcriptPath": transcript.display().to_string(),
            "toolCall": {
                "id": "call_xtest_1",
                "name": "ask_question",
                "args": {
                    "questions": [
                        { "question": "Pick runtime?", "options": ["Tokio", "Smol", "Std"], "is_multi_select": false },
                        { "question": "Pick features?", "options": ["TLS", "Metrics", "Tracing"], "is_multi_select": true }
                    ]
                }
            }
        })
        .to_string();
        let post = run_question_answered_gate(&mut post_payload.as_bytes(), 3_500).unwrap();
        assert_eq!(post, json!({}));
        assert_eq!(
            crate::state::question_answer(&conn, &qids[0])
                .unwrap()
                .as_deref(),
            Some("Smol")
        );
        assert_eq!(
            crate::state::question_answer(&conn, &qids[1])
                .unwrap()
                .as_deref(),
            Some("TLS, Tracing")
        );

        std::env::remove_var("TINYATB_TEST_SESSION_WINDOW");
        std::env::remove_var("TINYATB_TEST_SESSION_TERMINAL");
        std::env::remove_var("TINYATB_TEST_XTEST_READY");
        std::env::remove_var("TINYATB_TEST_LOCAL_INPUT");
        std::env::remove_var("TINYATB_TEST_XTEST");
        std::env::remove_var("TINYATB_STATE_DIR");
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn pc_physical_keypress_wins_race_and_blocks_phone_xtest() {
        let _guard = crate::state::test_env_lock();
        let root = std::env::temp_dir().join(format!(
            "tinyatb-pc-wins-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&root).unwrap();
        std::env::set_var("TINYATB_STATE_DIR", &root);
        std::env::remove_var(BRIDGE_TURN_ENV);
        std::env::set_var("TINYATB_TEST_SESSION_WINDOW", "window");
        std::env::set_var("TINYATB_TEST_SESSION_TERMINAL", "4242:98765:/dev/pts/9");
        std::env::set_var("TINYATB_TEST_XTEST_READY", "1");
        std::env::set_var("TINYATB_TEST_LOCAL_INPUT", "clean");
        std::env::set_var("TINYATB_TEST_XTEST", "ok");
        let _ = crate::xtest_dialog::take_recorded_xtest_steps();

        write_daemon_config(&DaemonConfig {
            version: 1,
            bridge_command: "tinyatb".into(),
            events: "thread_waiting,thread_completed".into(),
            telegram: Some(TelegramConfig {
                bot_token: "123:tok".into(),
                chat_id: "456".into(),
                allowed_user_id: None,
            }),
            agy: Some(AgyConfig::default()),
            projects: vec![],
        })
        .unwrap();

        let conn = create_state_db(&state_db_path().unwrap()).unwrap();
        crate::agy::set_away_mode(&conn, true, 1_000).unwrap();

        let payload = r#"{
            "conversationId": "conv-pc-win",
            "toolCall": {
                "id": "call_pc_1",
                "name": "ask_question",
                "args": {
                    "questions": [{
                        "question": "Continue?",
                        "options": ["Yes", "No"],
                        "is_multi_select": false
                    }]
                }
            }
        }"#;
        assert_eq!(
            run_question_gate(&mut payload.as_bytes(), 2_000).unwrap(),
            json!({})
        );
        let qid: String = conn
            .query_row(
                "SELECT question_id FROM pending_questions WHERE thread_id = 'conv-pc-win'",
                [],
                |r| r.get(0),
            )
            .unwrap();

        // Simulate a physical keypress on the PC after the question opened (`电脑优先`)
        std::env::set_var("TINYATB_TEST_LOCAL_INPUT", "touched");
        assert_eq!(sweep_pc_keyboard_wins(&conn, 2_500).unwrap(), 1);
        assert!(crate::state::batch_pc_won(&conn, &qid).unwrap());
        assert!(crate::xtest_dialog::take_recorded_xtest_steps().is_empty());
        // Once PC won, `open_prompts` / `waiting` must immediately report 0 open prompts
        assert!(crate::state::open_prompts(&conn, 2_600).unwrap().is_empty());
        assert_eq!(
            crate::state::list_waiting_from_db_at(&conn, 2_600, None, 10)
                .unwrap()
                .summary
                .count,
            0
        );

        // Open a second XTEST question and verify `/back` (`away off`) settles it immediately
        std::env::set_var("TINYATB_TEST_LOCAL_INPUT", "clean");
        let payload2 = r#"{
            "conversationId": "conv-back-settle",
            "toolCall": {
                "id": "call_back_2",
                "name": "ask_question",
                "args": {
                    "questions": [{
                        "question": "Still away?",
                        "options": ["Yes", "No"],
                        "is_multi_select": false
                    }]
                }
            }
        }"#;
        assert_eq!(
            run_question_gate(&mut payload2.as_bytes(), 3_000).unwrap(),
            json!({})
        );
        assert_eq!(crate::state::open_prompts(&conn, 3_100).unwrap().len(), 1);
        crate::agy::set_away_mode(&conn, false, 3_200).unwrap();
        assert!(
            crate::state::open_prompts(&conn, 3_300).unwrap().is_empty(),
            "/back must expire open XTEST questions"
        );

        // Open a third XTEST question and verify dead terminal process expires it (`retryable = false`)
        crate::agy::set_away_mode(&conn, true, 4_000).unwrap();
        let payload3 = r#"{
            "conversationId": "conv-dead-term",
            "toolCall": {
                "id": "call_dead_3",
                "name": "ask_question",
                "args": {
                    "questions": [{
                        "question": "Dead terminal?",
                        "options": ["A", "B"],
                        "is_multi_select": true
                    }]
                }
            }
        }"#;
        assert_eq!(
            run_question_gate(&mut payload3.as_bytes(), 4_100).unwrap(),
            json!({})
        );
        let qid3: String = conn
            .query_row(
                "SELECT question_id FROM pending_questions WHERE thread_id = 'conv-dead-term'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        std::env::set_var("TINYATB_TEST_TERMINAL_DEAD", "1");
        let _ = crate::state::set_checked_options(&conn, &qid3, &[0]).unwrap();
        let (toast, retryable) = crate::telegram::submit_checked(&conn, &qid3, 4_500).unwrap();
        assert!(
            !retryable,
            "dead terminal must not advertise retry: {toast}"
        );
        assert!(crate::state::open_prompts(&conn, 4_600).unwrap().is_empty());
        std::env::remove_var("TINYATB_TEST_TERMINAL_DEAD");

        std::env::remove_var("TINYATB_TEST_SESSION_WINDOW");
        std::env::remove_var("TINYATB_TEST_SESSION_TERMINAL");
        std::env::remove_var("TINYATB_TEST_XTEST_READY");
        std::env::remove_var("TINYATB_TEST_LOCAL_INPUT");
        std::env::remove_var("TINYATB_TEST_XTEST");
        std::env::remove_var("TINYATB_STATE_DIR");
        let _ = std::fs::remove_dir_all(&root);
    }
}
