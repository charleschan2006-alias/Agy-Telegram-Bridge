#[cfg(test)]
pub(crate) mod api;
#[cfg(not(test))]
mod api;
pub(crate) mod render;

use anyhow::{bail, Context, Result};
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::{json, Value};
use std::thread;
use std::time::{Duration, Instant};

use crate::agy::{
    normalized_message, resolve_agy_binary, send_user_message_with_turn_id, set_away_mode,
    start_thread_in_cwd_with_turn_id, sync_state_from_sessions,
};
use crate::hooks::{hooks_status, install_hooks};
use crate::projects::{resolve_new_thread_request, resolve_project_query};
use crate::state::{
    delete_setting, get_setting_number, get_telegram_current_project_id,
    insert_telegram_command_route, insert_telegram_message_route,
    list_recent_thread_snapshots_from_db, lookup_telegram_command_route,
    lookup_telegram_message_route, mark_telegram_callback_route_used,
    mark_telegram_command_route_used, observed_workspaces_from_db, record_action,
    record_telegram_inbound_processed, set_setting, set_setting_text,
    set_telegram_current_project_id, telegram_inbound_processed,
    update_telegram_callback_message_id, ApprovalAnswer, BridgeThreadSnapshot,
    TelegramCallbackAction, TelegramCommandRouteKind, TelegramInboundLogContext,
};
use crate::{
    daemon_config_path, load_daemon_config, merged_daemon_config, read_daemon_config_raw,
    redacted_daemon_config, resolve_telegram_bot_token, write_daemon_config, DaemonConfig,
    RegisteredProject, TelegramConfig, TelegramSetupOptions,
};

use self::api::{
    telegram_bot_commands, telegram_chat_id, telegram_delete_webhook, telegram_from_user_id,
    telegram_get_me, telegram_get_updates, telegram_message_id, telegram_send_chat_action,
    telegram_send_message, telegram_send_text, telegram_send_text_message_id,
    telegram_updates_array,
};
use self::render::{
    prepare_telegram_delivery, prepare_telegram_thread_snapshot_delivery, telegram_help_text,
    telegram_new_thread_confirmation_text, telegram_project_text, telegram_projects_text,
    telegram_status_text, PreparedTelegramDelivery,
};

pub(crate) use self::api::{telegram_bot_id, telegram_set_my_commands};

#[derive(Debug, Clone, PartialEq, Eq)]
enum TelegramInboundCommand {
    Start,
    Help,
    Away,
    Back,
    Repair,
    Status,
    Threads(Option<String>),
    Stop(Option<String>),
    NewThread(Option<String>),
    Project(Option<String>),
    Unknown(String),
}

const DEFAULT_TELEGRAM_THREADS_LIMIT: u64 = 5;
const MAX_TELEGRAM_THREADS_LIMIT: u64 = 25;
const TELEGRAM_TYPING_TTL_MS: u64 = 120_000;
const TELEGRAM_TYPING_REFRESH_MS: u64 = 4_000;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RoutedTelegramCommandPromptReply {
    pub(crate) kind: TelegramCommandRouteKind,
    pub(crate) message: String,
    pub(crate) project_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RoutedTelegramReply {
    pub(crate) thread_id: String,
    pub(crate) message: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RoutedTelegramCallback {
    pub(crate) callback_query_id: String,
    pub(crate) callback_id: String,
    pub(crate) thread_id: String,
    pub(crate) action: TelegramCallbackAction,
    pub(crate) approval_id: Option<String>,
    pub(crate) question_id: Option<String>,
    pub(crate) answer: Option<String>,
}

pub(crate) fn telegram_setup_result(options: TelegramSetupOptions<'_>) -> Result<Value> {
    let bot_token = resolve_telegram_bot_token(options.bot_token)?;
    let events = options.events.trim();
    let bridge_command = options.bridge_command.trim();
    if events.is_empty() {
        bail!("telegram setup events cannot be empty");
    }
    if bridge_command.is_empty() {
        bail!("telegram setup bridge command cannot be empty");
    }
    if !options.dry_run {
        telegram_delete_webhook(&bot_token, Duration::from_secs(10))
            .context("failed to clear existing Telegram webhook before enabling long polling")?;
    }

    let pair_hint = json!({
        "message": "Send /start to the Telegram bot to pair this chat automatically.",
        "timeoutMs": options.pair_timeout_ms
    });
    let requested_allowed_user_id = options
        .allowed_user_id
        .map(str::trim)
        .filter(|value| !value.is_empty());
    let paired = if let Some(chat_id) = options.chat_id.map(str::trim).filter(|v| !v.is_empty()) {
        TelegramConfig {
            bot_token: bot_token.clone(),
            chat_id: chat_id.to_string(),
            allowed_user_id: requested_allowed_user_id.map(str::to_string),
        }
    } else if options.dry_run {
        TelegramConfig {
            bot_token: bot_token.clone(),
            chat_id: "<paired by /start>".to_string(),
            allowed_user_id: requested_allowed_user_id.map(str::to_string),
        }
    } else {
        discover_telegram_pairing(
            &bot_token,
            requested_allowed_user_id,
            options.pair_timeout_ms,
        )?
    };

    let existing = read_daemon_config_raw()?;
    let claude = existing
        .as_ref()
        .and_then(|config| config.agy.clone())
        .unwrap_or_default();
    let config = merged_daemon_config(
        existing.as_ref(),
        bridge_command,
        events,
        paired.clone(),
        claude,
    );
    let commands = telegram_bot_commands();
    let commands_registration = if options.dry_run {
        json!({ "registered": false, "dryRun": true, "commands": commands })
    } else {
        json!({
            "registered": true,
            "commands": commands,
            "response": telegram_set_my_commands(&paired, Duration::from_secs(10))
                .context("failed to register Telegram slash commands")?
        })
    };

    let config_path = if options.dry_run {
        daemon_config_path()?
    } else {
        let written = write_daemon_config(&config)?;
        if let Ok(db_path) = crate::state::state_db_path() {
            if db_path.exists() {
                if let Ok(conn) = crate::state::create_state_db(&db_path) {
                    if let Ok(now) = crate::now_millis() {
                        let _ = crate::state::ensure_telegram_recipient_epoch(
                            &conn,
                            &telegram_bot_id(&paired.bot_token),
                            &paired.chat_id,
                            now,
                        );
                    }
                }
            }
        }
        written
    };

    Ok(json!({
        "ok": true,
        "action": "telegram_setup",
        "dryRun": options.dry_run,
        "configPath": config_path.display().to_string(),
        "telegram": {
            "configured": true,
            "botToken": "<redacted>",
            "chatId": paired.chat_id,
            "allowedUserId": paired.allowed_user_id,
            "pairing": if options.chat_id.is_some() { Value::Null } else { pair_hint },
            "commands": commands_registration
        },
        "config": redacted_daemon_config(&config),
        "daemonCommand": crate::daemon_run_command(bridge_command),
        "daemonInstallCommand": format!(
            "{} daemon install --bridge-command {}",
            crate::shell_quote(bridge_command),
            crate::shell_quote(bridge_command)
        ),
        "nextStep": "Install and start the daemon. Send /away to the Telegram bot before leaving; replies and new sessions run through headless Antigravity (agy)."
    }))
}

pub(crate) fn telegram_status_result() -> Result<Value> {
    let config = read_daemon_config_raw()?;
    let telegram = config.as_ref().and_then(|config| config.telegram.as_ref());
    Ok(json!({
        "ok": true,
        "action": "telegram_status",
        "configPath": daemon_config_path()?.display().to_string(),
        "configured": telegram.is_some(),
        "config": config.as_ref().map(redacted_daemon_config)
    }))
}

#[cfg(not(test))]
fn send_telegram_command_text(
    telegram: &TelegramConfig,
    text: &str,
    timeout: Duration,
) -> Result<Value> {
    telegram_send_text(telegram, text, timeout)
}

/// The test transport RECORDS what it was asked to send.
///
/// It used to only echo the text back, so a command could stop sending a
/// message entirely and every assertion about the returned numbers stayed
/// green (Sol proved exactly that by deleting the shortfall send). Tests can
/// now read the message history — in order — and see what a user would have
/// received.
/// The one place the reply lane reaches for the network. Wrapped so a test
/// can COUNT the reaching without any of it happening: whether this lane ran
/// at all is a wiring question, and answering it by watching for a real
/// request would put DNS, timeouts and a bot token's behaviour between the
/// test and the thing it means to check.
fn fetch_telegram_updates(
    bot_token: &str,
    offset: Option<i64>,
    timeout: Duration,
) -> Result<Value> {
    #[cfg(test)]
    if let Some(canned) = update_fetch_probe::observe() {
        return Ok(canned);
    }
    telegram_get_updates(bot_token, offset, 0, timeout)
}

/// Counts calls to the update fetch, and answers them, so no request leaves
/// the machine. Thread-local with an RAII guard: a process-wide counter would
/// couple every test in the suite to every other one.
#[cfg(test)]
#[allow(dead_code)]
pub(crate) mod update_fetch_probe {
    use serde_json::{json, Value};

    type Poll = Box<dyn Fn() -> Value>;

    thread_local! {
        static CALLS: std::cell::Cell<Option<u32>> = const { std::cell::Cell::new(None) };
        static POLL: std::cell::RefCell<Option<Poll>> = const { std::cell::RefCell::new(None) };
    }

    pub(crate) struct Armed;

    impl Drop for Armed {
        fn drop(&mut self) {
            CALLS.with(|calls| calls.set(None));
            POLL.with(|poll| *poll.borrow_mut() = None);
        }
    }

    /// Arm the probe on THIS thread until the returned guard is dropped.
    pub(crate) fn arm() -> Armed {
        CALLS.with(|calls| calls.set(Some(0)));
        POLL.with(|poll| *poll.borrow_mut() = None);
        Armed
    }

    /// Arm it with a body for the poll — which may also DO something, the
    /// way a real long poll lets the world move while it waits. A probe that
    /// only ever returned an empty batch made every assertion about what
    /// happens to the batch vacuously true.
    pub(crate) fn arm_polling(poll: impl Fn() -> Value + 'static) -> Armed {
        CALLS.with(|calls| calls.set(Some(0)));
        POLL.with(|slot| *slot.borrow_mut() = Some(Box::new(poll)));
        Armed
    }

    /// Called from the fetch itself: counts, and stands in for the response.
    pub(crate) fn observe() -> Option<Value> {
        let armed = CALLS.with(|calls| {
            let seen = calls.get()?;
            calls.set(Some(seen + 1));
            Some(())
        });
        armed?;
        Some(POLL.with(|poll| {
            poll.borrow()
                .as_ref()
                .map_or_else(|| json!({ "ok": true, "result": [] }), |poll| poll())
        }))
    }

    /// How many times the reply lane went for updates on this thread.
    pub(crate) fn calls() -> u32 {
        CALLS.with(|calls| calls.get().unwrap_or(0))
    }
}

#[cfg(test)]
#[allow(dead_code)]
pub(crate) mod test_transport {
    thread_local! {
        // Thread-local, not a global: the suite runs tests in parallel, and
        // a shared log would let one test's messages appear in another's
        // history. Every send happens on the thread that drove it.
        static SENT: std::cell::RefCell<Vec<String>> = const { std::cell::RefCell::new(Vec::new()) };
    }

    pub(crate) fn record(text: &str) {
        SENT.with(|sent| sent.borrow_mut().push(text.to_string()));
    }
    /// Everything sent on this thread since the last call, oldest first.
    pub(crate) fn take() -> Vec<String> {
        SENT.with(|sent| std::mem::take(&mut *sent.borrow_mut()))
    }
}

#[cfg(test)]
fn send_telegram_command_text(
    _telegram: &TelegramConfig,
    text: &str,
    _timeout: Duration,
) -> Result<Value> {
    test_transport::record(text);
    Ok(json!({
        "ok": true,
        "result": {
            "message_id": 1,
            "text": text
        }
    }))
}

pub(crate) fn telegram_test_result(
    message: &str,
    timeout: Duration,
    dry_run: bool,
) -> Result<Value> {
    let config = load_daemon_config()?;
    let telegram = config
        .telegram
        .as_ref()
        .context("Telegram is not configured. Run telegram setup first.")?;
    let text = normalized_message(Some(message))
        .unwrap_or_else(|| "tinyATB Telegram bridge test".to_string());
    let payload = json!({
        "chat_id": telegram.chat_id,
        "text": text,
        "disable_web_page_preview": true
    });
    if dry_run {
        return Ok(json!({
            "ok": true,
            "action": "telegram_test",
            "dryRun": true,
            "payload": payload
        }));
    }
    let sent = telegram_send_message(telegram, &payload, timeout)?;
    Ok(json!({
        "ok": true,
        "action": "telegram_test",
        "dryRun": false,
        "messageId": sent.pointer("/result/message_id").cloned().unwrap_or(Value::Null)
    }))
}

fn resolve_own_bot_username(
    conn: Option<&Connection>,
    bot_token: &str,
    timeout: Duration,
) -> Option<String> {
    let bot_id = telegram_bot_id(bot_token);
    let key = format!("telegram_bot_username:{bot_id}");
    if let Some(conn) = conn {
        if let Ok(Some(cached)) = crate::state::get_setting_text(conn, &key) {
            let trimmed = cached.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_string());
            }
        }
    }
    let fetched = telegram_get_me(bot_token, timeout)
        .ok()
        .and_then(|res| {
            res.pointer("/result/username")
                .and_then(Value::as_str)
                .map(|s| s.trim().to_string())
        })
        .filter(|s| !s.is_empty())?;
    if let Some(conn) = conn {
        let _ = set_setting_text(conn, &key, &fetched);
    }
    Some(fetched)
}

fn command_addresses_this_bot(
    raw_command: &str,
    conn: Option<&Connection>,
    bot_token: &str,
    timeout: Duration,
) -> bool {
    let Some((_, mentioned)) = raw_command.split_once('@') else {
        return true;
    };
    let mentioned = mentioned.trim();
    if mentioned.is_empty() {
        return false;
    }
    // Fail closed when `@BotName` is present: only execute if it matches our
    // own verified Bot username.
    resolve_own_bot_username(conn, bot_token, timeout)
        .is_some_and(|own| own.eq_ignore_ascii_case(mentioned))
}

fn discover_telegram_pairing(
    bot_token: &str,
    required_user_id: Option<&str>,
    timeout_ms: u64,
) -> Result<TelegramConfig> {
    let deadline = std::time::Instant::now() + Duration::from_millis(timeout_ms.max(1));
    let mut offset = None;
    while std::time::Instant::now() < deadline {
        let updates = telegram_get_updates(bot_token, offset, 10, Duration::from_secs(15))?;
        for update in telegram_updates_array(&updates)? {
            if let Some(update_id) = update.get("update_id").and_then(Value::as_i64) {
                offset = Some(update_id.saturating_add(1));
            }
            if let Some(message) = update.get("message") {
                let text = message.get("text").and_then(Value::as_str).unwrap_or("");
                let trimmed = text.trim();
                let raw_cmd = trimmed.split_whitespace().next().unwrap_or("");
                let base_cmd = raw_cmd.split_once('@').map(|(c, _)| c).unwrap_or(raw_cmd);
                let is_start = base_cmd.eq_ignore_ascii_case("/start")
                    && trimmed == raw_cmd
                    && command_addresses_this_bot(raw_cmd, None, bot_token, Duration::from_secs(5));
                if !is_start {
                    continue;
                }
                let sender_user_id = telegram_from_user_id(message);
                if let Some(required) = required_user_id {
                    if sender_user_id.as_deref() != Some(required) {
                        continue;
                    }
                }
                let chat_id = telegram_chat_id(message)
                    .context("Telegram /start update did not include chat.id")?;
                return Ok(TelegramConfig {
                    bot_token: bot_token.to_string(),
                    chat_id,
                    allowed_user_id: required_user_id.map(str::to_string).or(sender_user_id),
                });
            }
        }
        thread::sleep(Duration::from_millis(500));
    }
    bail!("Timed out waiting for Telegram /start. Send /start to the bot and rerun telegram setup.")
}

fn telegram_authorized(
    telegram: &TelegramConfig,
    chat_id: Option<&str>,
    user_id: Option<&str>,
) -> bool {
    if chat_id != Some(telegram.chat_id.as_str()) {
        return false;
    }
    match telegram.allowed_user_id.as_deref() {
        Some(allowed) => user_id == Some(allowed),
        None => true,
    }
}

fn parse_telegram_command_text(text: &str) -> Option<TelegramInboundCommand> {
    let trimmed = text.trim();
    if !trimmed.starts_with('/') {
        return None;
    }
    let mut parts = trimmed.splitn(2, char::is_whitespace);
    let raw_command = parts.next().unwrap_or_default();
    let rest = parts
        .next()
        .map(str::trim)
        .filter(|value| !value.is_empty());
    let command = raw_command
        .split_once('@')
        .map(|(name, _)| name)
        .unwrap_or(raw_command)
        .to_ascii_lowercase();
    match command.as_str() {
        "/start" => Some(TelegramInboundCommand::Start),
        "/help" => Some(TelegramInboundCommand::Help),
        "/away" => Some(TelegramInboundCommand::Away),
        "/back" => Some(TelegramInboundCommand::Back),
        "/repair" => Some(TelegramInboundCommand::Repair),
        "/status" => Some(TelegramInboundCommand::Status),
        "/threads" => Some(TelegramInboundCommand::Threads(rest.map(str::to_string))),
        "/stop" => Some(TelegramInboundCommand::Stop(rest.map(str::to_string))),
        "/new" => Some(TelegramInboundCommand::NewThread(rest.map(str::to_string))),
        "/project" => Some(TelegramInboundCommand::Project(rest.map(str::to_string))),
        _ => Some(TelegramInboundCommand::Unknown(raw_command.to_string())),
    }
}

fn parse_telegram_threads_limit(raw: Option<&str>) -> Result<u64> {
    let Some(raw) = raw.map(str::trim).filter(|value| !value.is_empty()) else {
        return Ok(DEFAULT_TELEGRAM_THREADS_LIMIT);
    };
    let limit = raw.parse::<u64>().with_context(|| {
        format!(
            "Use /threads or /threads <count>, with count between 1 and {MAX_TELEGRAM_THREADS_LIMIT}"
        )
    })?;
    if !(1..=MAX_TELEGRAM_THREADS_LIMIT).contains(&limit) {
        bail!(
            "Use /threads or /threads <count>, with count between 1 and {MAX_TELEGRAM_THREADS_LIMIT}"
        );
    }
    Ok(limit)
}

fn extract_telegram_command(
    conn: &Connection,
    message: &Value,
    telegram: &TelegramConfig,
    timeout: Duration,
) -> Result<Option<TelegramInboundCommand>> {
    let chat_id = telegram_chat_id(message);
    let user_id = telegram_from_user_id(message);
    if !telegram_authorized(telegram, chat_id.as_deref(), user_id.as_deref()) {
        return Ok(None);
    }
    if message.get("reply_to_message").is_some() {
        return Ok(None);
    }
    let Some(text) = message.get("text").and_then(Value::as_str) else {
        return Ok(None);
    };
    let raw_cmd = text.split_whitespace().next().unwrap_or("");
    if raw_cmd.starts_with('/')
        && !command_addresses_this_bot(raw_cmd, Some(conn), &telegram.bot_token, timeout)
    {
        return Ok(None);
    }
    Ok(parse_telegram_command_text(text))
}

pub(crate) fn extract_telegram_reply_route(
    conn: &Connection,
    message: &Value,
    telegram: &TelegramConfig,
) -> Result<Option<RoutedTelegramReply>> {
    let chat_id = telegram_chat_id(message);
    let user_id = telegram_from_user_id(message);
    if !telegram_authorized(telegram, chat_id.as_deref(), user_id.as_deref()) {
        return Ok(None);
    }
    let reply_message_id = message
        .get("reply_to_message")
        .and_then(telegram_message_id);
    let Some(reply_message_id) = reply_message_id else {
        return Ok(None);
    };
    let text = message
        .get("text")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty());
    let Some(text) = text else {
        return Ok(None);
    };
    let Some(chat_id) = chat_id else {
        return Ok(None);
    };
    let thread_id = lookup_telegram_message_route(conn, &chat_id, reply_message_id)?;
    Ok(thread_id.map(|thread_id| RoutedTelegramReply {
        thread_id,
        message: text.to_string(),
    }))
}

pub(crate) fn extract_telegram_command_prompt_reply(
    conn: &Connection,
    message: &Value,
    telegram: &TelegramConfig,
) -> Result<Option<RoutedTelegramCommandPromptReply>> {
    let chat_id = telegram_chat_id(message);
    let user_id = telegram_from_user_id(message);
    if !telegram_authorized(telegram, chat_id.as_deref(), user_id.as_deref()) {
        return Ok(None);
    }
    let Some(chat_id) = chat_id else {
        return Ok(None);
    };
    let Some(reply_message_id) = message
        .get("reply_to_message")
        .and_then(telegram_message_id)
    else {
        return Ok(None);
    };
    let Some(message_text) = message
        .get("text")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
    else {
        return Ok(None);
    };
    let Some((kind, payload)) = lookup_telegram_command_route(conn, &chat_id, reply_message_id)?
    else {
        return Ok(None);
    };
    Ok(Some(RoutedTelegramCommandPromptReply {
        kind,
        message: message_text.to_string(),
        project_id: payload
            .as_ref()
            .and_then(|value| value.get("projectId"))
            .and_then(Value::as_str)
            .map(str::to_string),
    }))
}

/// What a callback tap resolved to. The distinction the caller must not
/// collapse: a SPENT button still deserves an `answerCallbackQuery` — without
/// one the Telegram client spins on the tap for ~30s and then shows nothing,
/// which reads as "the bridge hung" (observed live, 2026-08-13). Only taps
/// that are not ours to answer stay silent.
#[derive(Debug)]
pub(crate) enum TelegramCallbackLookup {
    /// An unused route: record the answer and consume it.
    Route(RoutedTelegramCallback),
    /// Ours and authorized, but already used (or pruned): toast the truth.
    Spent {
        callback_query_id: String,
        toast: &'static str,
    },
    /// Unauthorized or not our data format: ignore silently, as ever.
    Foreign,
}

pub(crate) fn extract_telegram_callback_route(
    conn: &Connection,
    callback_query: &Value,
    telegram: &TelegramConfig,
) -> Result<TelegramCallbackLookup> {
    let message = callback_query.get("message");
    let chat_id = message.and_then(telegram_chat_id);
    let user_id = callback_query
        .get("from")
        .and_then(|from| from.get("id"))
        .and_then(|value| {
            value
                .as_i64()
                .map(|id| id.to_string())
                .or_else(|| value.as_str().map(str::to_string))
        });
    if !telegram_authorized(telegram, chat_id.as_deref(), user_id.as_deref()) {
        return Ok(TelegramCallbackLookup::Foreign);
    }
    let callback_query_id = callback_query
        .get("id")
        .and_then(Value::as_str)
        .context("callback query missing id")?;
    let Some(callback_id) = callback_query
        .get("data")
        .and_then(Value::as_str)
        .and_then(|data| data.strip_prefix("claude:"))
    else {
        return Ok(TelegramCallbackLookup::Foreign);
    };
    let route = conn
        .query_row(
            "SELECT thread_id, action, approval_id, question_id, answer, used_at
             FROM telegram_callback_routes
             WHERE callback_id = ?1",
            params![callback_id],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, Option<String>>(2)?,
                    row.get::<_, Option<String>>(3)?,
                    row.get::<_, Option<String>>(4)?,
                    row.get::<_, Option<i64>>(5)?,
                ))
            },
        )
        .optional()?;
    let Some((thread_id, action, approval_id, question_id, answer, used_at)) = route else {
        // Never existed or pruned away: the button outlived its row.
        return Ok(TelegramCallbackLookup::Spent {
            callback_query_id: callback_query_id.to_string(),
            toast: "这个按钮已经失效了。",
        });
    };
    if used_at.is_some() {
        // One answer per button (used_at) is a security rule; saying so is
        // not optional politeness but the only feedback the tap gets.
        return Ok(TelegramCallbackLookup::Spent {
            callback_query_id: callback_query_id.to_string(),
            toast: "这个按钮已经处理过了。",
        });
    }
    match TelegramCallbackAction::from_str(&action) {
        Some(action) => Ok(TelegramCallbackLookup::Route(RoutedTelegramCallback {
            callback_query_id: callback_query_id.to_string(),
            callback_id: callback_id.to_string(),
            thread_id,
            action,
            approval_id,
            question_id,
            answer,
        })),
        None => Ok(TelegramCallbackLookup::Spent {
            callback_query_id: callback_query_id.to_string(),
            toast: "这个按钮已经失效了。",
        }),
    }
}

pub(crate) fn deliver_telegram_event(
    conn: &Connection,
    telegram: &TelegramConfig,
    event: &Value,
    now: u64,
    timeout: Duration,
) -> Result<Value> {
    let bot_id = telegram_bot_id(&telegram.bot_token);
    let _ = crate::state::ensure_telegram_recipient_epoch(conn, &bot_id, &telegram.chat_id, now)?;
    let current_recipient = format!("{bot_id}:{}", telegram.chat_id.trim());
    if let Some(target_rec) = event
        .get("targetRecipient")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if target_rec != current_recipient {
            return Ok(json!({
                "ok": true,
                "droppedRecipientChanged": true,
                "targetRecipient": target_rec,
                "currentRecipient": current_recipient
            }));
        }
    }
    let named = event_with_session_name(conn, event);
    let mut prepared = prepare_telegram_delivery(&telegram.chat_id, &named)?;
    deliver_prepared_telegram_delivery(conn, telegram, &mut prepared, now, timeout)
}

/// A gate's own push (a question, an approval) is built inside the hook,
/// which knows the session id and cwd but not what the session is called —
/// so the phone showed a bare 36-character id above every question while the
/// terminal showed the name the user gave it. The cache row has that name;
/// an event that already names its session is left exactly as it is, and a
/// lookup that fails costs the name, never the message.
fn event_with_session_name(conn: &Connection, event: &Value) -> Value {
    let stated = |pointer: &str| {
        event
            .pointer(pointer)
            .and_then(Value::as_str)
            .is_some_and(|value| !value.trim().is_empty())
    };
    if stated("/thread/displayName") || stated("/thread/name") {
        return event.clone();
    }
    let Some(thread_id) = event.get("threadId").and_then(Value::as_str) else {
        return event.clone();
    };
    let name = conn
        .query_row(
            "SELECT name FROM threads_cache WHERE thread_id = ?1",
            rusqlite::params![thread_id],
            |row| row.get::<_, Option<String>>(0),
        )
        .ok()
        .flatten()
        .map(|name| name.trim().to_string())
        .filter(|name| !name.is_empty());
    let Some(name) = name else {
        return event.clone();
    };
    let mut named = event.clone();
    let Some(object) = named.as_object_mut() else {
        return event.clone();
    };
    let thread = object.entry("thread").or_insert_with(|| json!({}));
    match thread.as_object_mut() {
        Some(thread) => {
            thread.insert("displayName".to_string(), Value::String(name));
            named
        }
        None => event.clone(),
    }
}

fn deliver_prepared_telegram_delivery(
    conn: &Connection,
    telegram: &TelegramConfig,
    prepared: &mut PreparedTelegramDelivery,
    now: u64,
    timeout: Duration,
) -> Result<Value> {
    let _ = crate::state::ensure_telegram_recipient_epoch(
        conn,
        &telegram_bot_id(&telegram.bot_token),
        &telegram.chat_id,
        now,
    )?;
    let mut message_ids = Vec::with_capacity(prepared.payloads.len());
    for payload in &prepared.payloads {
        let response = telegram_send_message(telegram, payload, timeout)?;
        let message_id = response
            .pointer("/result/message_id")
            .and_then(Value::as_i64)
            .context("Telegram sendMessage response missing result.message_id")?;
        // A notify-only question message (a tab the phone cannot answer) gets
        // NO reply route: a reply to it is not an answer to anything and must
        // not land in the session as a prompt.
        if let Some(thread_id) = prepared
            .thread_id
            .as_deref()
            .filter(|_| !prepared.notify_only)
        {
            insert_telegram_message_route(
                conn,
                &telegram.chat_id,
                message_id,
                thread_id,
                &prepared.event_id,
                now,
            )?;
        }
        // Remember which message carries a question, so a text reply to it
        // is recognised as the answer.
        // Record EVERY chunk, so a reply to any part of a long dialog is
        // recognised as belonging to it.
        if let Some(question_id) = prepared.question_id.as_deref() {
            crate::state::attach_question_message_id(conn, question_id, message_id)?;
            crate::state::record_dialog_message(
                conn,
                &telegram.chat_id,
                message_id,
                "question",
                question_id,
                now,
            )?;
        }
        if let Some(approval_id) = prepared.approval_id.as_deref() {
            crate::state::attach_approval_message_id(conn, approval_id, message_id)?;
            crate::state::record_dialog_message(
                conn,
                &telegram.chat_id,
                message_id,
                "approval",
                approval_id,
                now,
            )?;
        }
        message_ids.push(message_id);
    }
    let first_message_id = *message_ids
        .first()
        .context("Telegram delivery did not send any messages")?;
    // The keyboard rides on the LAST chunk, so that is the message a button
    // belongs to.
    let keyboard_message_id = *message_ids.last().unwrap_or(&first_message_id);
    let bot_id = telegram_bot_id(&telegram.bot_token);
    for route in &mut prepared.callback_routes {
        route.message_id = Some(keyboard_message_id);
        update_telegram_callback_message_id(
            conn,
            &route.callback_id,
            &bot_id,
            &telegram.chat_id,
            keyboard_message_id,
            now,
        )?;
    }
    // A multi-select question's poll goes right under its text (v0.2.21).
    // Best-effort: the text is already out (failing the delivery now would
    // resend it), and it tells the user they can also reply with letters.
    let mut poll_error = None;
    if let (Some(poll), Some(question_id)) =
        (prepared.poll.as_ref(), prepared.question_id.as_deref())
    {
        match send_question_poll(conn, telegram, poll, question_id, prepared, now, timeout) {
            Ok(message_id) => message_ids.push(message_id),
            Err(error) => {
                eprintln!("tinyatb: question poll not sent: {error:#}");
                poll_error = Some(format!("{error:#}"));
                let option_lines: Vec<&str> = poll
                    .get("options")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                    .filter_map(|item| item.get("text").and_then(Value::as_str))
                    .collect();
                if !option_lines.is_empty() {
                    let fallback_payload = json!({
                        "chat_id": telegram.chat_id,
                        "text": format!(
                            "⚠️ Telegram 投票发送失败，请直接 Reply 本条消息输入字母（可多选，逗号分隔，如 A,C）：\n\n{}",
                            option_lines.join("\n")
                        )
                    });
                    if let Ok(fallback_resp) =
                        telegram_send_message(telegram, &fallback_payload, timeout)
                    {
                        if let Some(fallback_mid) = fallback_resp
                            .pointer("/result/message_id")
                            .and_then(Value::as_i64)
                        {
                            let _ = crate::state::record_dialog_message(
                                conn,
                                &telegram.chat_id,
                                fallback_mid,
                                "question",
                                question_id,
                                now,
                            );
                            if let Some(thread_id) = prepared.thread_id.as_deref() {
                                let _ = insert_telegram_message_route(
                                    conn,
                                    &telegram.chat_id,
                                    fallback_mid,
                                    thread_id,
                                    &prepared.event_id,
                                    now,
                                );
                            }
                            message_ids.push(fallback_mid);
                        }
                    }
                }
            }
        }
    }
    if let Some(thread_id) = prepared.thread_id.as_deref() {
        clear_telegram_typing_indicator(conn, telegram, thread_id)?;
    }
    Ok(json!({
        "ok": true,
        "transport": "telegram",
        "messageId": first_message_id,
        "messageIds": message_ids,
        "chunks": prepared.payloads.len(),
        "threadId": prepared.thread_id,
        "callbacks": prepared.callback_routes.len(),
        "pollError": poll_error
    }))
}

/// Send a question's poll and remember it: the poll id maps a
/// vote back to the question, and the message is registered like the text
/// so a reply to the poll (`A,C`) answers the question too.
fn send_question_poll(
    conn: &Connection,
    telegram: &TelegramConfig,
    poll: &Value,
    question_id: &str,
    prepared: &PreparedTelegramDelivery,
    now: u64,
    timeout: Duration,
) -> Result<i64> {
    // Never retried (Sol v0.2.21 r1): a timeout may hide a poll Telegram DID
    // post, and a second one would leave the first unregistered — its votes
    // matched to nothing. A vote on an unknown poll is told to reply instead.
    let response = self::api::telegram_api_post(&telegram.bot_token, "sendPoll", poll, timeout)?;
    let message_id = response
        .pointer("/result/message_id")
        .and_then(Value::as_i64)
        .context("Telegram sendPoll response missing result.message_id")?;
    let poll_id = response
        .pointer("/result/poll/id")
        .and_then(Value::as_str)
        .context("Telegram sendPoll response missing result.poll.id")?;
    crate::state::attach_question_poll(conn, question_id, poll_id, message_id)?;
    crate::state::record_dialog_message(
        conn,
        &telegram.chat_id,
        message_id,
        "question",
        question_id,
        now,
    )?;
    if let Some(thread_id) = prepared.thread_id.as_deref() {
        insert_telegram_message_route(
            conn,
            &telegram.chat_id,
            message_id,
            thread_id,
            &prepared.event_id,
            now,
        )?;
    }
    Ok(message_id)
}

/// Feedback for an authorized message that matched no route. Plain text never
/// reaches a session on its own — say so loudly instead of dropping it.
fn unrouted_message_hint_text(message: &Value) -> String {
    match message
        .get("text")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|text| !text.is_empty())
    {
        Some(text) => format!(
            "This message isn't routed to any Antigravity session, so nothing happened.\n\nTo continue a session: use Telegram's Reply action on one of its messages (list them with /threads).\nTo start a new session with it, send:\n/new {}",
            render::trim_for_telegram_line(text, 200)
        ),
        None => "Only text messages can reach Antigravity sessions. Use /threads to list sessions, or /new <prompt> to start one.".to_string(),
    }
}

fn telegram_typing_key(chat_id: &str, thread_id: &str) -> String {
    format!("telegram_typing:{chat_id}:{thread_id}")
}

fn register_telegram_typing_indicator(
    conn: &Connection,
    telegram: &TelegramConfig,
    thread_id: &str,
    now: u64,
) -> Result<()> {
    set_setting_text(
        conn,
        &telegram_typing_key(&telegram.chat_id, thread_id),
        &json!({
            "chatId": telegram.chat_id,
            "threadId": thread_id,
            "until": now + TELEGRAM_TYPING_TTL_MS,
            "nextAt": now
        })
        .to_string(),
    )
}

/// Keep an existing typing indicator alive without resetting its send cadence
/// (used every daemon cycle while a bridge turn is queued or running, so long
/// waits stay visible in the chat). Registers a fresh one if none exists.
pub(crate) fn extend_telegram_typing_indicator(
    conn: &Connection,
    telegram: &TelegramConfig,
    thread_id: &str,
    now: u64,
) -> Result<()> {
    let key = telegram_typing_key(&telegram.chat_id, thread_id);
    let Some(raw) = crate::state::get_setting_text(conn, &key)? else {
        return register_telegram_typing_indicator(conn, telegram, thread_id, now);
    };
    let Ok(mut value) = serde_json::from_str::<Value>(&raw) else {
        return register_telegram_typing_indicator(conn, telegram, thread_id, now);
    };
    if let Some(object) = value.as_object_mut() {
        object.insert("until".to_string(), json!(now + TELEGRAM_TYPING_TTL_MS));
    }
    set_setting_text(conn, &key, &value.to_string())
}

pub(crate) fn refresh_telegram_typing_indicators(
    conn: &Connection,
    telegram: &TelegramConfig,
    now: u64,
    timeout: Duration,
) -> Result<Value> {
    let rows = crate::state::list_settings_with_prefix(conn, "telegram_typing:")?;
    let mut active = 0usize;
    let mut sent = 0usize;
    let mut expired = 0usize;
    let mut failed = 0usize;
    for (key, raw) in rows {
        let value: Value = match serde_json::from_str(&raw) {
            Ok(value) => value,
            Err(_) => {
                delete_setting(conn, &key)?;
                expired += 1;
                continue;
            }
        };
        let chat_id = value.get("chatId").and_then(Value::as_str);
        if chat_id != Some(telegram.chat_id.as_str()) {
            continue;
        }
        let until = value.get("until").and_then(Value::as_u64).unwrap_or(0);
        if until <= now {
            delete_setting(conn, &key)?;
            expired += 1;
            continue;
        }
        active += 1;
        let next_at = value.get("nextAt").and_then(Value::as_u64).unwrap_or(0);
        if next_at > now {
            continue;
        }
        match telegram_send_chat_action(telegram, "typing", timeout) {
            Ok(_) => {
                sent += 1;
                set_setting_text(
                    conn,
                    &key,
                    &json!({
                        "chatId": telegram.chat_id,
                        "threadId": value.get("threadId").cloned().unwrap_or(Value::Null),
                        "until": until,
                        "nextAt": now + TELEGRAM_TYPING_REFRESH_MS
                    })
                    .to_string(),
                )?;
            }
            Err(_) => failed += 1,
        }
    }
    Ok(json!({
        "ok": failed == 0,
        "transport": "telegram",
        "active": active,
        "sent": sent,
        "expired": expired,
        "failed": failed
    }))
}

/// Clear the typing bubble for a thread, for callers outside this module
/// that do not hold a `TelegramConfig` (the daemon's stop recovery).
pub(crate) fn clear_typing_for_thread(conn: &Connection, thread_id: &str) -> Result<()> {
    let Some(config) = load_daemon_config().ok().and_then(|config| config.telegram) else {
        return Ok(());
    };
    clear_telegram_typing_indicator(conn, &config, thread_id)
}

fn clear_telegram_typing_indicator(
    conn: &Connection,
    telegram: &TelegramConfig,
    thread_id: &str,
) -> Result<()> {
    delete_setting(conn, &telegram_typing_key(&telegram.chat_id, thread_id))
}

fn backend_log_context_from_result<'a>(
    result: &'a Value,
    thread_id: Option<&'a str>,
    route_message_id: Option<i64>,
) -> TelegramInboundLogContext<'a> {
    TelegramInboundLogContext {
        thread_id,
        route_message_id,
        result_action: result.get("action").and_then(Value::as_str),
        backend_transport: result.pointer("/agy/transport").and_then(Value::as_str),
        backend_pid: result
            .pointer("/agy/pid")
            .and_then(Value::as_u64)
            .and_then(|value| {
                if value <= u32::MAX as u64 {
                    Some(value as u32)
                } else {
                    None
                }
            }),
    }
}

fn telegram_spawn_turn_id(
    telegram: &TelegramConfig,
    chat_id: &str,
    message: &Value,
) -> Option<String> {
    let msg_id = telegram_message_id(message)?;
    let bot_id = telegram_bot_id(&telegram.bot_token);
    let safe_bot: String = bot_id
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
        .collect();
    let safe_chat: String = chat_id
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
        .collect();
    Some(format!("tg-b{safe_bot}-c{safe_chat}-m{msg_id}"))
}

fn send_claude_reply_to_thread(
    conn: &Connection,
    config: &DaemonConfig,
    thread_id: &str,
    message: &str,
    turn_id_override: Option<&str>,
    now: u64,
) -> Result<Value> {
    let cwd_hint: Option<String> = conn
        .query_row(
            "SELECT cwd FROM threads_cache WHERE thread_id = ?1",
            params![thread_id],
            |row| row.get(0),
        )
        .optional()?
        .flatten();
    // The `telegram：` prefix makes remote-injected messages recognizable in
    // the session transcript (and tells the model the user is on the phone).
    let prefixed = format!("telegram：{message}");
    let result = send_user_message_with_turn_id(
        conn,
        config,
        thread_id,
        &prefixed,
        cwd_hint.as_deref(),
        turn_id_override,
        now,
    )?;
    record_action(
        conn,
        thread_id,
        "telegram_reply",
        json!({
            "message": message,
            "result": result.clone(),
            "sentAt": now
        }),
        now,
    )?;
    let already_settled = result
        .get("alreadySettled")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    if !already_settled {
        if let Some(telegram) = config.telegram.as_ref() {
            register_telegram_typing_indicator(conn, telegram, thread_id, now)?;
            let _ = refresh_telegram_typing_indicators(conn, telegram, now, Duration::from_secs(5));
        }
    }
    let mut reply = result;
    if let Some(object) = reply.as_object_mut() {
        object.insert("action".to_string(), json!("telegram_reply"));
    }
    Ok(reply)
}

fn current_project_for_identity<'a>(
    config: &'a DaemonConfig,
    conn: &Connection,
    chat_id: &str,
    user_id: Option<&str>,
) -> Result<Option<&'a RegisteredProject>> {
    if let Some(project_id) = get_telegram_current_project_id(conn, chat_id, user_id)? {
        if let Some(project) = config
            .projects
            .iter()
            .find(|project| project.id == project_id)
        {
            return Ok(Some(project));
        }
    }
    if config.projects.len() == 1 {
        return Ok(config.projects.first());
    }
    Ok(None)
}

fn start_new_thread_from_telegram(
    conn: &Connection,
    config: &DaemonConfig,
    project: &RegisteredProject,
    message: &str,
    turn_id_override: Option<&str>,
    now: u64,
) -> Result<Value> {
    // The bridge_turns row is written by the spawn itself, before the
    // process exists, so the daemon watches the log (and the headless gate
    // recognises the turn) from the first instant.
    let result = start_thread_in_cwd_with_turn_id(
        conn,
        config,
        Some(&project.cwd),
        Some(message),
        turn_id_override,
        now,
    )?;
    let thread_id = result
        .get("threadId")
        .and_then(Value::as_str)
        .context("new Antigravity session result missing threadId")?
        .to_string();
    let deduplicated = result
        .get("deduplicated")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let already_settled = result
        .get("alreadySettled")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    if !deduplicated {
        record_action(
            conn,
            &thread_id,
            "telegram_new_thread",
            json!({
                "projectId": project.id,
                "projectLabel": project.label,
                "cwd": project.cwd,
                "message": message,
                "result": result.clone(),
                "sentAt": now
            }),
            now,
        )?;
        // Register the freshly started session so /threads and reply routing see it
        // before the first hook event arrives. No transcript was read, so no
        // freshness check is handed over and nothing can refuse this write.
        let write = crate::state::upsert_thread_snapshot(
            conn,
            &BridgeThreadSnapshot {
                thread_id: thread_id.clone(),
                name: None,
                cwd: Some(project.cwd.clone()),
                updated_at: Some(now),
                status_type: "active".to_string(),
                status_flags: Vec::new(),
                last_turn_status: None,
                last_preview: None,
                pending_prompt: None,
                event_uid: None,
            },
            now,
            // A session we just started: real activity, observed here.
            crate::state::UpdatedAt::Observed,
            None,
            None,
            None,
        )?;
        debug_assert_eq!(write, crate::state::SnapshotWrite::Applied);
    }
    if !already_settled {
        if let Some(telegram) = config.telegram.as_ref() {
            register_telegram_typing_indicator(conn, telegram, &thread_id, now)?;
            let _ = refresh_telegram_typing_indicators(conn, telegram, now, Duration::from_secs(5));
        }
    }
    Ok(result)
}

fn send_new_thread_confirmation(
    conn: &Connection,
    telegram: &TelegramConfig,
    project: &RegisteredProject,
    result: &Value,
    timeout: Duration,
    now: u64,
) -> Result<Value> {
    let raw_thread_id = result
        .get("threadId")
        .and_then(Value::as_str)
        .context("new thread result missing threadId")?;
    let resolve_current_tid = || -> Result<String> {
        if let Some(turn_id) = result.pointer("/agy/turnId").and_then(Value::as_str) {
            if let Some(live_tid) = conn
                .query_row(
                    "SELECT thread_id FROM bridge_turns WHERE turn_id = ?1",
                    params![turn_id],
                    |row| row.get::<_, String>(0),
                )
                .optional()?
            {
                return crate::state::resolve_rebound_thread_id(conn, &live_tid);
            }
        }
        crate::state::resolve_rebound_thread_id(conn, raw_thread_id)
    };
    let mut current_result = result.clone();
    let initial_tid = resolve_current_tid()?;
    if result
        .get("alreadySettled")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        return Ok(json!({
            "ok": true,
            "skippedAlreadySettled": true,
            "action": "telegram_new_thread_confirmation",
            "threadId": initial_tid
        }));
    }
    if let Some(obj) = current_result.as_object_mut() {
        obj.insert("threadId".to_string(), json!(initial_tid));
    }
    let text = telegram_new_thread_confirmation_text(project, &current_result)?;
    match telegram_send_text_message_id(telegram, &text, timeout) {
        Ok(message_id) => {
            // Re-check AFTER the HTTP send: a fast SessionStart/PreToolUse hook may
            // have rebound `pending-...` while the Telegram network call was in flight.
            let final_thread_id = resolve_current_tid()?;
            insert_telegram_message_route(
                conn,
                &telegram.chat_id,
                message_id,
                &final_thread_id,
                &format!("telegram_new_thread:{final_thread_id}"),
                now,
            )?;
            Ok(json!({
                "ok": true,
                "action": "telegram_new_thread_confirmation",
                "threadId": final_thread_id,
                "messageId": message_id
            }))
        }
        Err(send_err) => {
            // The headless `agy -p` turn is ALREADY running: never propagate a
            // transient confirmation network error into `update_error` ("Your
            // message could not be processed"), which would mislead the user
            // into sending `/new` a second time. Enqueue the confirmation into
            // the durable outbox instead; delivery retries with backoff and
            // binds `telegram_message_routes` automatically upon arrival.
            let final_thread_id = resolve_current_tid()?;
            let key_ref = result
                .pointer("/agy/turnId")
                .and_then(Value::as_str)
                .unwrap_or(&final_thread_id);
            let event = json!({
                "type": "bridge_notice",
                "threadId": final_thread_id,
                "observedAt": now,
                "eventKey": format!("telegram_new_thread_confirm:{key_ref}"),
                "message": text
            });
            crate::state::enqueue_outbound_event(conn, &event, now, "bridge")?;
            Ok(json!({
                "ok": true,
                "queued": true,
                "sendError": format!("{send_err:#}"),
                "action": "telegram_new_thread_confirmation",
                "threadId": final_thread_id
            }))
        }
    }
}

fn send_new_thread_prompt_for_project(
    conn: &Connection,
    telegram: &TelegramConfig,
    project: &RegisteredProject,
    timeout: Duration,
    now: u64,
) -> Result<Value> {
    let text = format!(
        "What should Antigravity work on in {}?\n{}\n\nUse Telegram's Reply action on this message with the prompt for the new session.",
        project.label, project.cwd
    );
    let message_id = telegram_send_text_message_id(telegram, &text, timeout)?;
    insert_telegram_command_route(
        conn,
        &telegram.chat_id,
        message_id,
        TelegramCommandRouteKind::NewThread,
        Some(&json!({ "projectId": project.id })),
        now,
    )?;
    Ok(json!({
        "ok": true,
        "action": "telegram_new_thread_prompt",
        "projectId": project.id,
        "messageId": message_id
    }))
}

/// Verify the Antigravity (agy) backend is usable and (re)install hooks when
/// missing. This is the /away and /repair backbone: without a shared server
/// process there is nothing to spawn, so backend health means "claude binary
/// resolves + hooks installed".
fn ensure_claude_backend(config: &DaemonConfig, force_reinstall: bool) -> Result<Value> {
    let binary = resolve_agy_binary()?;
    let status = hooks_status()?;
    let installed = status.get("installed").and_then(Value::as_bool) == Some(true);
    let install_result = if !installed || force_reinstall {
        Some(install_hooks(&config.bridge_command, false)?)
    } else {
        None
    };
    Ok(json!({
        "ok": true,
        "binary": binary.path.display().to_string(),
        "binarySource": binary.source,
        "hooksWereInstalled": installed,
        "hooksInstall": install_result,
        "action": if force_reinstall { "repaired" } else if installed { "reused" } else { "installed" }
    }))
}

fn telegram_backend_text(title: &str, backend: &Value, away: &Value) -> String {
    let away_state = if away.get("away").and_then(Value::as_bool) == Some(true) {
        "on"
    } else {
        "off"
    };
    format!(
        "{title}\nBackend: hooks {action}, agy binary ok.\nAway mode: {away_state}.",
        action = backend
            .get("action")
            .and_then(Value::as_str)
            .unwrap_or("unknown")
    )
}

fn telegram_backend_failure_text(title: &str, error: &anyhow::Error) -> String {
    format!("{title}\nError: {error:#}\nTry /repair. If that keeps failing, check `tinyatb doctor` locally.")
}

fn telegram_backend_failure_result(
    telegram: &TelegramConfig,
    action: &str,
    title: &str,
    error: anyhow::Error,
    timeout: Duration,
) -> Result<Value> {
    let message = telegram_backend_failure_text(title, &error);
    let sent = send_telegram_command_text(telegram, &message, timeout)?;
    Ok(json!({
        "ok": false,
        "action": action,
        "error": format!("{error:#}"),
        "sent": sent
    }))
}

fn execute_away_command(
    conn: &Connection,
    telegram: &TelegramConfig,
    now: u64,
    timeout: Duration,
) -> Result<Value> {
    let config = load_daemon_config()?;
    let backend = ensure_claude_backend(&config, false)?;
    let away = set_away_mode(conn, true, now)?;
    let message = telegram_backend_text("Remote Antigravity mode is on.", &backend, &away);
    let sent = send_telegram_command_text(telegram, &message, timeout)?;
    Ok(json!({
        "ok": true,
        "action": "telegram_away",
        "backend": backend,
        "away": away,
        "sent": sent
    }))
}

fn execute_repair_command(
    conn: &Connection,
    telegram: &TelegramConfig,
    now: u64,
    timeout: Duration,
) -> Result<Value> {
    let config = load_daemon_config()?;
    let backend = ensure_claude_backend(&config, true)?;
    let away = set_away_mode(conn, true, now)?;
    let message = telegram_backend_text("Remote Antigravity mode was repaired.", &backend, &away);
    let sent = send_telegram_command_text(telegram, &message, timeout)?;
    Ok(json!({
        "ok": true,
        "action": "telegram_repair",
        "backend": backend,
        "away": away,
        "sent": sent
    }))
}

fn telegram_threads_limit_error_text(error: &anyhow::Error) -> String {
    format!(
        "{error:#}\n\nExamples:\n/threads\n/threads 10\n\nThe maximum is {MAX_TELEGRAM_THREADS_LIMIT}."
    )
}

fn telegram_threads_failure_text(error: &anyhow::Error) -> String {
    format!("I couldn't fetch recent Antigravity sessions.\nError: {error:#}\n\nTry /repair if the backend looks broken.")
}

/// How many recent sessions compete for the /threads list before the limit
/// cut. Big enough that a live terminal older than a screenful of idle
/// churn still makes the list.
const THREADS_CLASSIFY_POOL: u64 = 50;

/// Assemble and classify the /threads candidates.
///
/// The pool is the recent `threads_cache` rows UNIONED with every running
/// bridge turn: a turn started moments ago (CLI `tinyatb new`, a fresh
/// Telegram task) has a `bridge_turns` row before its transcript or first
/// hook produces a snapshot, and a cache-only pool made exactly those
/// in-flight tasks vanish from the list. Missing snapshots get a minimal
/// placeholder — better a sparse row than an invisible running task.
/// One `list_running_bridge_turns` query serves both the union and the
/// per-candidate headless flag.
/// The /threads row for a session whose prompt is still open: shaped exactly
/// like the gate's original approval/question event, so the whole delivery
/// machinery (inline keyboard, route stamping, dialog registration for text
/// replies) applies unchanged.
fn reoffer_prompt_event(
    conn: &Connection,
    telegram: &TelegramConfig,
    snapshot: &crate::state::BridgeThreadSnapshot,
    liveness: render::ThreadLiveness,
    prompt: &crate::state::OpenPrompt,
    now: u64,
) -> Result<Value> {
    let short_id = snapshot.thread_id.chars().take(8).collect::<String>();
    let display_name = match snapshot.name.as_deref() {
        Some(name) if !name.trim().is_empty() => format!("{name} · {short_id}"),
        _ => short_id.clone(),
    };
    let thread = json!({
        "threadId": snapshot.thread_id,
        "displayName": display_name,
        "project": crate::projects::derive_project_label(snapshot.cwd.as_deref()),
        "cwd": snapshot.cwd,
    });
    // Re-measured here rather than replayed from the gate: a session can be
    // backgrounded (or attached) after it asked, and the hint this drives —
    // whether a terminal dialog is a real fallback — must describe the
    // session as it is NOW. Three states, not two: a read failure or a dead
    // socket confirms nothing, and claiming a window there would contradict
    // the ❓/💤 status line printed right above it.
    let visibility = if liveness.unknown {
        render::TERMINAL_VISIBILITY_UNVERIFIED
    } else {
        match liveness.presence {
            crate::agy::TerminalPresence::Background => render::TERMINAL_VISIBILITY_BACKGROUND,
            crate::agy::TerminalPresence::Window => render::TERMINAL_VISIBILITY_WINDOW,
            crate::agy::TerminalPresence::Unverified | crate::agy::TerminalPresence::Gone => {
                render::TERMINAL_VISIBILITY_UNVERIFIED
            }
        }
    };
    match prompt {
        crate::state::OpenPrompt::Approval {
            approval_id,
            summary,
            headless,
        } => {
            let buttons = crate::approvals::approval_answer_buttons(
                conn,
                &telegram.chat_id,
                &snapshot.thread_id,
                approval_id,
                now,
            )?;
            Ok(json!({
                "type": "approval_request",
                "threadId": snapshot.thread_id,
                "approvalId": approval_id,
                "observedAt": now,
                "eventKey": format!("approval-reoffer:{approval_id}:{now}"),
                "lastPreview": summary,
                "buttons": buttons,
                // The gate kind persisted at creation, NOT the session's
                // current look: what a timeout does was fixed when the hook
                // started waiting, and the hint must not lie about it.
                "headless": headless,
                "terminalVisibility": visibility,
                "statusLine": liveness.prompt_status_line(),
                "thread": thread
            }))
        }
        crate::state::OpenPrompt::Question {
            question_id,
            question,
            options,
            multi_select,
        } => {
            let fits_inline =
                !options.is_empty() && options.len() <= crate::approvals::MAX_INLINE_OPTION_BUTTONS;
            let buttons = if *multi_select || !fits_inline {
                Vec::new()
            } else {
                crate::approvals::question_answer_buttons(
                    conn,
                    &telegram.chat_id,
                    &snapshot.thread_id,
                    question_id,
                    options,
                    now,
                )?
            };
            let colored_buttons = buttons.len();
            let all_options_on_widget = !buttons.is_empty() && buttons.len() >= options.len();
            let body = crate::approvals::question_body_with_widget(
                question,
                options,
                *multi_select,
                colored_buttons,
                all_options_on_widget,
            );
            Ok(json!({
                "type": "question_request",
                "threadId": snapshot.thread_id,
                "questionId": question_id,
                "observedAt": now,
                "eventKey": format!("question-reoffer:{question_id}:{now}"),
                "lastPreview": body,
                "buttons": buttons,
                "terminalVisibility": visibility,
                "statusLine": liveness.prompt_status_line(),
                "thread": thread
            }))
        }
    }
}

type ClassifiedThread = (
    crate::state::BridgeThreadSnapshot,
    render::ThreadLiveness,
    Option<crate::state::OpenPrompt>,
);

fn classify_recent_threads(
    conn: &Connection,
    classify_pool: u64,
    now: u64,
) -> Result<Vec<ClassifiedThread>> {
    let mut pool = list_recent_thread_snapshots_from_db(conn, classify_pool)?;
    let running_turns = crate::state::list_running_bridge_turns(conn)?;
    // Aggregate BY SESSION first: one session can have several running turns
    // (concurrent replies), and one placeholder per TURN would list the
    // session twice, double it in the census, and register duplicate reply
    // routes. The newest start stamps the placeholder's recency.
    let mut latest_running = std::collections::HashMap::new();
    for turn in &running_turns {
        let started = latest_running
            .entry(turn.thread_id.clone())
            .or_insert(turn.started_at);
        *started = (*started).max(turn.started_at);
    }
    let running = latest_running
        .keys()
        .cloned()
        .collect::<std::collections::HashSet<_>>();
    let known = pool
        .iter()
        .map(|snapshot| snapshot.thread_id.clone())
        .collect::<std::collections::HashSet<_>>();
    for (thread_id, started_at) in &latest_running {
        if known.contains(thread_id) {
            continue;
        }
        pool.push(crate::state::BridgeThreadSnapshot {
            thread_id: thread_id.clone(),
            name: None,
            cwd: None,
            updated_at: Some(*started_at),
            status_type: "active".to_string(),
            status_flags: Vec::new(),
            last_turn_status: None,
            last_preview: Some("（任务刚启动，还没有可显示的输出）".to_string()),
            pending_prompt: None,
            event_uid: None,
        });
    }
    // Open prompts ride along: a waiting session's /threads row re-offers
    // the very question, so a missed notification stops mattering. And they
    // UNION into the pool like running turns do — an open ask on a session
    // outside the recent-50 cache (or with no cache row at all) is the most
    // urgent row of the whole list, not one to silently drop.
    let mut prompts = crate::state::open_prompts(conn, now)?;
    let mut known = pool
        .iter()
        .map(|snapshot| snapshot.thread_id.clone())
        .collect::<std::collections::HashSet<_>>();
    for thread_id in prompts.keys() {
        if known.contains(thread_id) {
            continue;
        }
        known.insert(thread_id.clone());
        pool.push(crate::state::BridgeThreadSnapshot {
            thread_id: thread_id.clone(),
            name: None,
            cwd: None,
            // `now`: waiting rows sort by their own tier anyway; recency only
            // breaks ties between several waiting sessions.
            updated_at: Some(now),
            status_type: "active".to_string(),
            status_flags: Vec::new(),
            last_turn_status: None,
            last_preview: None,
            pending_prompt: None,
            event_uid: None,
        });
    }
    // Sessions stuck at a TERMINAL prompt union in too — such a session may
    // have waited longer than the whole recent-cache window (a dialog that
    // sat for eight hours was exactly how this gap was found), and falling
    // off the pool would deny it the waiting tier it exists to occupy.
    for (thread_id, prompt, created_at) in
        crate::state::threads_with_pending_terminal_prompts(conn)?
    {
        if known.contains(&thread_id) {
            continue;
        }
        known.insert(thread_id.clone());
        pool.push(crate::state::BridgeThreadSnapshot {
            thread_id,
            name: None,
            cwd: None,
            updated_at: Some(created_at),
            status_type: "active".to_string(),
            status_flags: Vec::new(),
            last_turn_status: None,
            last_preview: None,
            pending_prompt: Some(prompt),
            event_uid: None,
        });
    }
    Ok(pool
        .into_iter()
        .map(|snapshot| {
            let liveness = classify_thread_liveness(conn, &snapshot.thread_id, &running);
            let prompt = prompts.remove(&snapshot.thread_id);
            (snapshot, liveness, prompt)
        })
        .collect())
}

/// Classify one candidate. A terminal-state read failure becomes the
/// `unknown` condition — displayed as exactly that; calling it "idle" would
/// be a silent lie about a session that may be live. Loud on stderr as well.
/// The headless flag comes from the batch set either way: the socket being
/// unreadable does not un-know that a turn is running.
fn classify_thread_liveness(
    conn: &Connection,
    thread_id: &str,
    running: &std::collections::HashSet<String>,
) -> render::ThreadLiveness {
    match crate::agy::session_terminal_presence(conn, thread_id) {
        Ok(presence) => render::ThreadLiveness {
            presence,
            headless: running.contains(thread_id),
            unknown: false,
        },
        Err(error) => {
            eprintln!("tinyatb: liveness read failed for {thread_id}: {error:#}");
            render::ThreadLiveness {
                presence: crate::agy::TerminalPresence::Gone,
                headless: running.contains(thread_id),
                unknown: true,
            }
        }
    }
}

/// What is waiting on the user comes first — that is the list's whole
/// point. Two waiting flavours, remote-answerable ahead of terminal-bound:
/// 0 = an OPEN gate prompt (/threads re-offers it with buttons);
/// 1 = a terminal dialog observed by the hooks (`pending_prompt`) on a
///     session whose terminal is verifiably ALIVE — a session that has sat
///     waiting for hours is exactly what the user runs /threads to discover
///     (measured live: an 8-hour-old dialog was ranked third and read as a
///     bug). The liveness requirement keeps ghosts out: a `pending` row can
///     outlive its session (crash, plain non-gate notification), and a dead
///     session's stale prompt must not squat on the top of the list;
/// 2 = everything else.
fn waiting_rank(
    snapshot: &crate::state::BridgeThreadSnapshot,
    liveness: render::ThreadLiveness,
    prompt: Option<&crate::state::OpenPrompt>,
) -> u8 {
    if prompt.is_some() {
        0
    } else if liveness.presence == crate::agy::TerminalPresence::Window
        && snapshot
            .pending_prompt
            .as_ref()
            .is_some_and(|pending| pending.status == "pending")
    {
        1
    } else {
        2
    }
}

/// Order by liveness class (alive first), newest first inside each class,
/// THEN cut to the display limit.
///
/// Recency is part of the sort KEY, not an assumption about input order: the
/// pool mixes cache rows (DB returns newest first) with running-turn
/// placeholders (hash-map order), and a stable sort over that mix would keep
/// whatever accident it was handed — truncation could then keep an old task
/// and drop a new one.
fn order_threads_for_display(
    mut threads: Vec<ClassifiedThread>,
    limit: usize,
) -> Vec<ClassifiedThread> {
    threads.sort_by_key(|(snapshot, liveness, prompt)| {
        (
            waiting_rank(snapshot, *liveness, prompt.as_ref()),
            liveness.order(),
            std::cmp::Reverse(snapshot.updated_at.unwrap_or(0)),
        )
    });
    threads.truncate(limit);
    threads
}

/// `/stop <id>` needs at least this many characters. Session ids are UUIDs
/// and this is the short form `/threads` prints; anything shorter is asking
/// the bridge to guess, and a wrong guess kills work the user wanted.
const STOP_TARGET_MIN_CHARS: usize = 8;

/// A prefix long enough to tell this id apart from the others offered.
/// Printing the same truncated 8 characters twice ("abcd1234、abcd1234") is
/// worse than useless: it asks for a longer prefix while hiding the
/// characters that would make one.
fn disambiguating_prefix(id: &str, others: &std::collections::BTreeSet<&str>) -> String {
    let chars: Vec<char> = id.chars().collect();
    for take in STOP_TARGET_MIN_CHARS..=chars.len() {
        let candidate: String = chars.iter().take(take).collect();
        if others
            .iter()
            .filter(|other| other.starts_with(&candidate))
            .count()
            == 1
        {
            return candidate;
        }
    }
    id.to_string()
}

pub(crate) fn short_thread_id(thread_id: &str) -> String {
    thread_id.chars().take(8).collect()
}

/// `/stop` — the emergency brake for a headless turn that is running away.
///
/// Scope is deliberately narrow: only rows in `bridge_turns` with status
/// `running`, i.e. turns THIS bridge started for a Telegram message. A
/// session the user opened in their own terminal has no such row and cannot
/// be reached from here at all.
fn execute_stop_command(
    conn: &Connection,
    telegram: &TelegramConfig,
    target: Option<&str>,
    invocation_id: &str,
    now: u64,
    timeout: Duration,
) -> Result<Value> {
    // A redelivered update resumes its RECORDED operation — never a fresh
    // interpretation over whatever happens to be running by now. Without
    // this, a crash after the stops committed replayed into "nothing is
    // running" while the outbox was saying "stopped"; and an early exit
    // ("nothing to stop", "ambiguous") replayed after new turns started
    // would reinterpret into stopping work that did not exist when the
    // user sent the command.
    if let Some(stored) = crate::state::stop_operation(conn, invocation_id)? {
        return resume_stop_operation(conn, telegram, &stored, invocation_id, now, timeout);
    }

    let target = target.map(str::trim).filter(|value| !value.is_empty());
    let current_recipient = format!(
        "{}:{}",
        telegram_bot_id(&telegram.bot_token),
        telegram.chat_id.trim()
    );
    let running = crate::state::list_running_bridge_turns(conn)?
        .into_iter()
        .filter(|turn| match turn.target_recipient.as_deref() {
            Some(rec) if !rec.trim().is_empty() => rec.trim() == current_recipient,
            _ => true,
        })
        .collect::<Vec<_>>();

    if let Some(prefix) = target {
        if prefix.chars().count() < STOP_TARGET_MIN_CHARS {
            let text = format!(
                "`{prefix}` 太短了，至少要 {STOP_TARGET_MIN_CHARS} 位（/threads 显示的短 ID 就是这个长度）。"
            );
            // Frozen BEFORE the reply: this resolution is what a redelivery
            // of the same update must repeat, whatever is running by then.
            crate::state::record_stop_operation(
                conn,
                invocation_id,
                "too_short",
                &[],
                Some(&text),
                now,
            )?;
            let sent = send_telegram_command_text(telegram, &text, timeout).ok();
            return Ok(json!({
                "ok": false, "action": "telegram_stop", "reason": "target_too_short",
                "stopped": 0, "sent": sent
            }));
        }
    }

    // Match the SESSION id only. `turn_id` is an internal handle the user
    // never sees, and matching it too would let one prefix mean two things.
    let selected = running
        .iter()
        .filter(|turn| match target {
            Some(prefix) => turn.thread_id.starts_with(prefix),
            None => true,
        })
        .collect::<Vec<_>>();

    if let Some(prefix) = target {
        let distinct = selected
            .iter()
            .map(|turn| turn.thread_id.as_str())
            .collect::<std::collections::BTreeSet<_>>();
        if distinct.len() > 1 {
            // Refuse rather than fan out: a `/stop` that kills more sessions
            // than the user meant is exactly the damage this command can do.
            let text = format!(
                "`{prefix}` 匹配到 {} 个会话：{}。请给出更长的前缀——我不会替你猜该停哪个。",
                distinct.len(),
                distinct
                    .iter()
                    .map(|id| disambiguating_prefix(id, &distinct))
                    .collect::<Vec<_>>()
                    .join("、")
            );
            // Frozen: a replay after one candidate finished must NOT
            // reinterpret and kill the survivor the user never confirmed.
            crate::state::record_stop_operation(
                conn,
                invocation_id,
                "ambiguous",
                &[],
                Some(&text),
                now,
            )?;
            let sent = send_telegram_command_text(telegram, &text, timeout).ok();
            return Ok(json!({
                "ok": false, "action": "telegram_stop", "reason": "ambiguous_target",
                "matched": distinct.len(), "stopped": 0, "sent": sent
            }));
        }
    }

    if selected.is_empty() {
        let text = match target {
            Some(prefix) if !running.is_empty() => format!(
                "没有匹配 `{prefix}` 的运行中回合。当前运行中：{}",
                running
                    .iter()
                    .map(|turn| short_thread_id(&turn.thread_id))
                    .collect::<Vec<_>>()
                    .join("、")
            ),
            Some(prefix) => format!("没有匹配 `{prefix}` 的运行中回合，当前也没有无头回合在跑。"),
            None => "没有正在运行的无头回合。".to_string(),
        };
        // Frozen: "nothing to stop" is this update's answer FOREVER — a
        // replay must never become "stop everything" just because new turns
        // started before the redelivery.
        crate::state::record_stop_operation(conn, invocation_id, "empty", &[], Some(&text), now)?;
        // A failed reply must not fail the command: nothing was stopped, but
        // erroring here would ack the update while reporting "not handled".
        let sent = send_telegram_command_text(telegram, &text, timeout).ok();
        return Ok(json!({
            "ok": sent.is_some(), "action": "telegram_stop", "stopped": 0,
            "running": running.len(), "sent": sent
        }));
    }

    // ONE transaction for the whole ACCEPTANCE: the operation record and,
    // for every selected turn, its `stopping` CAS, its dialog sweep, and
    // its REQUESTED receipt. Any failure rolls the entire command back to
    // "never happened". There is NO automatic retry — the dispatcher
    // records the error and advances the offset — but because nothing
    // committed, the user's next /stop interprets a clean world; what the
    // rollback rules out is the half-accepted state. After the commit, the
    // daemon owns completion for every turn even if none of the signalling
    // below ever runs. Committing the acceptance piecemeal was the
    // review's P1: an intent error midway left earlier turns stopped,
    // later ones running forever, receipts delivered and the offset
    // advanced past the update.
    let turn_ids: Vec<String> = selected.iter().map(|turn| turn.turn_id.clone()).collect();
    let tx = conn.unchecked_transaction()?;
    crate::state::record_stop_operation(&tx, invocation_id, "turns", &turn_ids, None, now)?;
    let mut swept = Vec::with_capacity(selected.len());
    for turn in &selected {
        swept.push(stop_intent(&tx, turn, invocation_id, now)?);
    }
    tx.commit()?;

    let mut lines = Vec::new();
    let mut stopped = 0usize;
    for (turn, settled_prompts) in selected.iter().zip(swept) {
        let outcome = stop_execute(conn, telegram, turn, invocation_id, settled_prompts, now)?;
        if outcome.claimed {
            stopped += 1;
        }
        lines.push(outcome.summary);
    }
    // No direct send of the outcomes: every summary is already an OUTBOX
    // row committed with its turn's state change (see `stop_bridge_turn`),
    // so a crash from here on can neither lose a story nor need a receipt
    // fallback. The fast lane delivers them within a cycle.
    Ok(json!({
        "ok": true, "action": "telegram_stop", "stopped": stopped,
        "attempted": selected.len(), "queuedSummaries": lines.len(),
        "summaries": lines
    }))
}

/// Resume a `/stop` whose Telegram update was redelivered — strictly from
/// its RECORDED interpretation. An early-exit resolution replays its stored
/// reply verbatim. A turn resolution handles each recorded turn by what the
/// DATABASE says about it now: still running → the stop is performed (the
/// crash interrupted it); `stopping` → the intent already committed, and
/// the requested receipt committed with the operation itself, so the daemon
/// owns the rest; settled → its terminal receipt already committed. Nothing
/// here re-reads the running set.
fn resume_stop_operation(
    conn: &Connection,
    telegram: &TelegramConfig,
    operation: &crate::state::StopOperation,
    invocation_id: &str,
    now: u64,
    timeout: Duration,
) -> Result<Value> {
    if operation.kind != "turns" {
        // The frozen answer, repeated verbatim; best-effort like the
        // original (nothing was stopped then, nothing is stopped now).
        let sent = operation
            .reply
            .as_deref()
            .and_then(|reply| send_telegram_command_text(telegram, reply, timeout).ok());
        return Ok(json!({
            "ok": true, "action": "telegram_stop", "replayed": true,
            "kind": operation.kind, "stopped": 0, "sent": sent
        }));
    }
    let mut lines = Vec::new();
    let mut stopped = 0usize;
    for turn_id in &operation.turn_ids {
        let Some(turn) = crate::state::bridge_turn_by_id(conn, turn_id)? else {
            lines.push(format!("回合 {turn_id} 已不在记录中"));
            continue;
        };
        match crate::state::bridge_turn_status(conn, turn_id)?.as_deref() {
            Some("running") => {
                let outcome = stop_bridge_turn(conn, telegram, &turn, invocation_id, now)?;
                if outcome.claimed {
                    stopped += 1;
                }
                lines.push(outcome.summary);
            }
            Some("stopping") => lines.push(format!(
                "🧵 {} — 停止中，daemon 在继续确认",
                short_thread_id(&turn.thread_id)
            )),
            status => lines.push(format!(
                "🧵 {} — 已结束（{}）",
                short_thread_id(&turn.thread_id),
                status.unwrap_or("unknown")
            )),
        }
    }
    Ok(json!({
        "ok": true, "action": "telegram_stop", "replayed": true,
        "stopped": stopped, "attempted": operation.turn_ids.len(), "summaries": lines
    }))
}

struct StopOutcome {
    claimed: bool,
    summary: String,
}

/// Kill one turn and settle it, in the order crash-consistency demands.
///
/// The kill happens BEFORE anything commits: a daemon dying in between
/// leaves a row still marked `running`, which the next cycle re-examines and
/// kills again (idempotent). Committing first and crashing before the kill
/// would instead leave a live process that nothing tracks any more.
/// The per-turn summary is enqueued into the OUTBOX inside the same
/// transaction as the turn's state change — never direct-sent. A crash
/// anywhere after that commit can therefore not stop a turn and lose the
/// story; the fast lane delivers within a cycle, and per-turn messages stay
/// far below Telegram's length limit (joint bodies were what once forced
/// chunking and per-chunk receipts here). The key carries the originating
/// command, so two `/stop`s against one turn keep both their receipts.
/// The INTENT half of stopping one turn, run inside the CALLER's
/// transaction: the CAS to `stopping`, the sweep of the dialogs the turn
/// owns (from the moment the user said stop, no owned button may accept an
/// answer), and the REQUESTED receipt. The fresh command path calls this
/// for every selected turn inside ONE transaction — a failure on any turn
/// rolls back all of them plus the operation record, because the
/// alternative left an accepted operation half-executed forever: offset
/// advanced, receipts delivered, later turns still `running` with no
/// scanner ever coming back for them.
fn stop_intent(
    conn: &Connection,
    turn: &crate::state::BridgeTurn,
    invocation_id: &str,
    now: u64,
) -> Result<usize> {
    let label = short_thread_id(&turn.thread_id);
    crate::state::mark_bridge_turn_stopping(conn, &turn.turn_id, now)?;
    let settled_prompts = crate::state::settle_prompts_for_turn(conn, &turn.turn_id, now)?;
    let requested = format!(
        "🧵 {label} — 停止请求已受理，正在终止…{}",
        if settled_prompts > 0 {
            format!("（已关闭 {settled_prompts} 个等待中的对话框）")
        } else {
            String::new()
        }
    );
    enqueue_stop_summary(conn, turn, invocation_id, "requested", &requested, now)?;
    Ok(settled_prompts)
}

/// The SIGNALLING half, strictly AFTER the intent committed. From that
/// commit on the daemon's recovery loop owns completion: an error here (or
/// a crash) leaves the turn `stopping` — re-killed with backoff, settled
/// with its terminal receipt — never a `running` row nobody scans.
///
/// Settle only what we can PROVE is gone. `kill_turn_process` declines to
/// signal when the recorded identity no longer matches the pid (restarted
/// daemon, recycled pid), and reports separately when it signalled but
/// could not reap in the bound. Recording either as `stopped` would drop a
/// live process out of every later scan.
fn stop_execute(
    conn: &Connection,
    telegram: &TelegramConfig,
    turn: &crate::state::BridgeTurn,
    invocation_id: &str,
    settled_prompts: usize,
    now: u64,
) -> Result<StopOutcome> {
    use crate::agy::KillOutcome;
    let label = short_thread_id(&turn.thread_id);
    // The command's own kill is attempt zero — unrecorded, the daemon's
    // next tick would fire a second kill within a second of this one.
    crate::state::record_stop_attempt(conn, &turn.turn_id, now)?;
    // `exited` only means the LEADER was reaped. A grandchild can outlive
    // it and keep doing exactly what the turn was doing, so the kill path
    // runs regardless and the group is what decides.
    let outcome = crate::agy::kill_turn_process(turn);
    if outcome != KillOutcome::Terminated {
        let reason = match outcome {
            KillOutcome::Unverified => {
                "无法确认进程身份（daemon 重启过或 pid 已被复用），拒绝发信号"
            }
            KillOutcome::Undetermined => "已发送终止信号，但未能在限期内确认退出",
            KillOutcome::Terminated => unreachable!(),
        };
        let dialog = if settled_prompts > 0 {
            format!("已关闭其 {settled_prompts} 个等待中的对话框；")
        } else {
            String::new()
        };
        let summary = format!(
            "🧵 {label} — 未确认停止：{reason}。{dialog}回合已标记为停止中，daemon 会持续确认直到整组退出。"
        );
        // Best-effort detail: the durable story is already complete without
        // it (the requested receipt committed with the operation, and the
        // daemon's recovery settle enqueues the final confirmation) — but a
        // failure to record it must still be heard somewhere. The SAME
        // invocation's undelivered "requested" is withdrawn in the same
        // transaction: retried out of order it would arrive after this,
        // promising a termination this message already reported on.
        let queued = (|| -> Result<()> {
            let tx = conn.unchecked_transaction()?;
            crate::state::cancel_pending_push_inner(
                &tx,
                &format!("stop-summary:{invocation_id}:{}:requested", turn.turn_id),
                now,
            )?;
            enqueue_stop_summary(&tx, turn, invocation_id, "outcome", &summary, now)?;
            tx.commit()?;
            Ok(())
        })();
        if let Err(err) = queued {
            eprintln!(
                "tinyatb: failed to queue the stop outcome detail for {}: {err:#}",
                turn.turn_id
            );
        }
        return Ok(StopOutcome {
            claimed: false,
            summary,
        });
    }

    // The log tail is read BEFORE the settle transaction so the summary can
    // commit inside it; the process is dead, the log is stable.
    let tail = crate::agy::turn_log_tail(std::path::Path::new(&turn.log_path), 300);
    let ran_for = now.saturating_sub(turn.started_at) / 1000;

    let tx = conn.unchecked_transaction()?;
    let claimed = crate::state::settle_stopping_turn(&tx, &turn.turn_id, now)?;
    // The dialogs were already swept in the intent transaction; re-running
    // is an idempotent no-op that also catches any prompt that raced its
    // way in between (creation refuses non-running owners, so this is belt
    // and braces, not load-bearing).
    let late_prompts = crate::state::settle_prompts_for_turn(&tx, &turn.turn_id, now)?;
    let settled_prompts = settled_prompts + late_prompts;
    let summary = if !claimed {
        format!("🧵 {label} — 已经结束了，无需停止")
    } else {
        let dialog = if settled_prompts > 0 {
            format!("\n同时关闭了 {settled_prompts} 个等待中的对话框")
        } else {
            String::new()
        };
        format!(
            "🧵 {label} — 已停止（跑了 {ran_for} 秒）{dialog}\n日志尾部：\n{}",
            if tail.is_empty() {
                "(空日志)".to_string()
            } else {
                tail
            }
        )
    };
    // The terminal receipt supersedes every UNDELIVERED "正在终止"/"未确认"
    // still in the queue — for any invocation: row ordering cannot keep a
    // failed-and-retried pre-phase from arriving after this one, so the
    // stale chatter is withdrawn instead. Delivered history stays.
    crate::state::withdraw_undelivered_stop_chatter(&tx, &turn.turn_id, now)?;
    enqueue_stop_summary(&tx, turn, invocation_id, "final", &summary, now)?;
    tx.commit()?;

    if claimed {
        if let Some(dir) = turn
            .cgroup_path
            .as_deref()
            .and_then(|path| crate::agy::turn_cgroup::validated(path, &turn.turn_id))
        {
            // Proven empty and settled: the ownership object has served.
            let _ = crate::agy::turn_cgroup::remove(&dir);
        }
        // Only once NOTHING is still running for this session. Clearing per
        // stopped turn would cancel the bubble for a sibling turn that is
        // still working — including one whose kill could not be confirmed.
        let still_running = crate::state::list_running_bridge_turns(conn)?
            .iter()
            .any(|other| other.thread_id == turn.thread_id);
        if !still_running {
            // Otherwise the "typing…" bubble keeps promising an answer that
            // is never coming, for the rest of its TTL.
            let _ = clear_telegram_typing_indicator(conn, telegram, &turn.thread_id);
        }
    }
    Ok(StopOutcome { claimed, summary })
}

/// One turn end to end — the RESUME path and direct tests: its own intent
/// transaction, then the signalling half. The fresh command path does NOT
/// come through here; its intents batch into a single transaction across
/// every selected turn.
fn stop_bridge_turn(
    conn: &Connection,
    telegram: &TelegramConfig,
    turn: &crate::state::BridgeTurn,
    invocation_id: &str,
    now: u64,
) -> Result<StopOutcome> {
    let tx = conn.unchecked_transaction()?;
    let settled_prompts = stop_intent(&tx, turn, invocation_id, now)?;
    tx.commit()?;
    stop_execute(conn, telegram, turn, invocation_id, settled_prompts, now)
}

/// One durable receipt per (invocation, turn, phase). The invocation keeps
/// two distinct `/stop`s from deduplicating each other's story away while a
/// redelivery of the SAME update stays idempotent; the PHASE keeps a later
/// "final" from colliding with the "requested" receipt of an earlier pass —
/// with a shared key, `INSERT OR IGNORE` kept the stale unconfirmed text
/// and the final outcome was lost.
fn enqueue_stop_summary(
    conn: &Connection,
    turn: &crate::state::BridgeTurn,
    invocation_id: &str,
    phase: &str,
    summary: &str,
    now: u64,
) -> Result<()> {
    let mut event = json!({
        "type": "bridge_notice",
        "threadId": turn.thread_id,
        "observedAt": now,
        "eventKey": format!("stop-summary:{invocation_id}:{}:{phase}", turn.turn_id),
        // Structured duplicates of what the key encodes: the terminal
        // withdrawal matches on THESE, exactly — parsing the key with LIKE
        // made `_`/`%` in a turn id act as wildcards.
        "stopTurn": turn.turn_id,
        "stopPhase": phase,
        "message": summary,
    });
    if let Some(rec) = turn.target_recipient.as_deref() {
        event["targetRecipient"] = Value::String(rec.to_string());
    }
    crate::state::enqueue_outbound_event(conn, &event, now, "bridge")?;
    Ok(())
}

/// The one-line census that heads a `/threads` listing, so the grouping
/// reads as intentional. The window/background split is its whole point: the
/// window count must match what the user can actually see on screen.
///
/// Counted by primary CLASS — the same named classification the ordering
/// uses, never a raw rank number. The two shared a bare `u8` for one
/// release, and inserting a state into the middle of that scale silently
/// relabelled every bucket below it: `Unverified` sessions were counted as
/// headless, headless as idle, idle as unknown, and plain unknown fell out
/// of the line entirely while the buckets stopped summing to the total.
fn threads_census(snapshots: &[ClassifiedThread]) -> String {
    let count = |wanted: render::LivenessClass| {
        snapshots
            .iter()
            .filter(|(_, liveness, _)| liveness.class() == wanted)
            .count()
    };
    let buckets = render::LivenessClass::ALL
        .iter()
        // The four familiar ones always appear, even at zero, so the line
        // keeps its shape between calls; the rarer states show up only when
        // someone is actually in them.
        .filter(|class| render::LivenessClass::ALWAYS_SHOWN.contains(class) || count(**class) > 0)
        .map(|class| format!("{} {}", class.census_label(), count(*class)))
        .collect::<Vec<_>>();
    let mut census = format!("🧵 {} 个会话：{}", snapshots.len(), buckets.join(" · "));
    let terminal_waiting = snapshots
        .iter()
        .filter(|(snapshot, liveness, prompt)| {
            waiting_rank(snapshot, *liveness, prompt.as_ref()) == 1
        })
        .count();
    if terminal_waiting > 0 {
        census = format!("🔐 {terminal_waiting} 个会话在终端等你作答\n{census}");
    }
    let waiting = snapshots
        .iter()
        .filter(|(_, _, prompt)| prompt.is_some())
        .count();
    if waiting > 0 {
        census = format!("⏳ {waiting} 个会话在等你作答！\n{census}");
    }
    census
}

/// What to tell the user when the listing stopped short of its own census.
///
/// The census counts what EXISTS and is sent first; the rows follow one by
/// one under a time budget that syncing, classification and the census have
/// already been spending. When that budget runs out mid-listing, "共 N 个
/// 会话" is left standing over a partial — or empty — listing, so say so.
///
/// It deliberately does NOT promise the rest: the command has no cursor and
/// re-runs from the top after re-classifying, so a retry under a stable
/// budget would re-send the same first rows and never reach the tail.
/// "Try again later" is what this code can actually keep — paging is a
/// separate feature, tracked as such.
fn threads_shortfall_notice(total: usize, listed: usize) -> Option<String> {
    if listed >= total {
        return None;
    }
    Some(format!(
        "⚠️ 本轮只列出 {listed}/{total} 个会话（时间预算用完了）。稍后可以再试 /threads。"
    ))
}

fn execute_threads_command(
    conn: &Connection,
    telegram: &TelegramConfig,
    raw_limit: Option<String>,
    now: u64,
    timeout: Duration,
    deadline: Option<Instant>,
) -> Result<Value> {
    let limit = match parse_telegram_threads_limit(raw_limit.as_deref()) {
        Ok(limit) => limit,
        Err(error) => {
            let text = telegram_threads_limit_error_text(&error);
            let sent = telegram_send_text(telegram, &text, timeout)?;
            return Ok(json!({
                "ok": true,
                "action": "telegram_threads_invalid_limit",
                "error": format!("{error:#}"),
                "sent": sent
            }));
        }
    };

    let config = load_daemon_config()?;
    let classify_pool = limit.max(THREADS_CLASSIFY_POOL);
    sync_state_from_sessions(conn, &config, now, classify_pool, false)?;
    // Classify BEFORE cutting to `limit`: the limit bounds what is shown,
    // not what competes. Cutting by recency first let a fresh idle session
    // push a slightly older LIVE terminal off the default list — the exact
    // sessions the grouping exists to surface.
    let classified = classify_recent_threads(conn, classify_pool, now)?;
    let snapshots = order_threads_for_display(classified, limit as usize);
    if snapshots.is_empty() {
        let sent = telegram_send_text(
            telegram,
            "No recent Antigravity sessions are cached yet. Open Antigravity (agy) locally or try again after the daemon syncs.",
            timeout,
        )?;
        return Ok(json!({
            "ok": true,
            "action": "telegram_threads_empty",
            "limit": limit,
            "sent": sent
        }));
    }

    let census = threads_census(&snapshots);
    let census_sent = send_telegram_command_text(telegram, &census, timeout)?;

    let mut sent = Vec::with_capacity(snapshots.len());
    let mut render_failed = 0usize;
    for (snapshot, liveness, prompt) in &snapshots {
        if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
            break;
        }
        // A waiting session's row IS the ask, buttons included — answered
        // through the same pending row the original notification feeds, so
        // whichever message the user answers first wins and the other gets
        // an honest "already handled".
        let prepared = match prompt {
            Some(prompt) => {
                let event = reoffer_prompt_event(conn, telegram, snapshot, *liveness, prompt, now)?;
                prepare_telegram_delivery(&telegram.chat_id, &event)
            }
            None => {
                prepare_telegram_thread_snapshot_delivery(&telegram.chat_id, snapshot, *liveness)
            }
        };
        // ONLY a rendering failure is isolated: it is specific to this one
        // snapshot while the transport still works, so report it in place and
        // keep listing the rest.
        let mut prepared = match prepared {
            Ok(prepared) => prepared,
            Err(error) => {
                render_failed += 1;
                let notice = format!(
                    "⚠️ Could not render session {}: {error:#}",
                    snapshot.thread_id.chars().take(8).collect::<String>()
                );
                // Propagate if even this cannot be sent — that is a
                // transport failure, not a per-snapshot problem.
                telegram_send_text(telegram, &notice, timeout)?;
                sent.push(json!({
                    "ok": false,
                    "threadId": snapshot.thread_id,
                    "stage": "render",
                    "error": format!("{error:#}")
                }));
                continue;
            }
        };
        // Delivery and reply-route persistence failures are transport/state
        // level, not snapshot level: reporting them as "could not render"
        // would be wrong, and a half-delivered snapshot (sent but unroutable)
        // must surface as a real error rather than be swallowed here.
        sent.push(deliver_prepared_telegram_delivery(
            conn,
            telegram,
            &mut prepared,
            now,
            timeout,
        )?);
    }

    // The census counted what EXISTS; `sent` is what the user actually got.
    // A budget that runs out mid-listing (sync, classification and the census
    // itself all spend it) used to leave "共 N 个会话" standing over a
    // partial — or empty — listing, while the result still claimed all N and
    // the update was acked as fully handled.
    let listed = sent.len();
    let missing = snapshots.len().saturating_sub(listed);
    // EVERY message this command sent is reported, not just the per-session
    // rows: the census and the shortfall notice are messages the user
    // received and message ids an audit may need, and dropping their results
    // also meant a test could delete the shortfall send without a single
    // assertion noticing.
    let shortfall_sent = match threads_shortfall_notice(snapshots.len(), listed) {
        Some(notice) => Some(send_telegram_command_text(telegram, &notice, timeout)?),
        None => None,
    };
    Ok(json!({
        "ok": render_failed == 0 && missing == 0,
        "action": "telegram_threads",
        "limit": limit,
        // What the user received, not what the census counted.
        "count": listed,
        "total": snapshots.len(),
        "missing": missing,
        "renderFailed": render_failed,
        "censusSent": census_sent,
        "shortfallSent": shortfall_sent,
        // `sent` is what this command has always returned for the per-session
        // rows; `sentRows` is the same list under the name the other two
        // receipts made necessary. Both are emitted so a CLI reader, an
        // archived `telegram_inbound_log.result_json` or an external script
        // keeps working.
        "sent": sent.clone(),
        "sentRows": sent
    }))
}

/// The coarse `update_kind` for a dialog reply, taken from the dialog KIND
/// the handler already looked up — not guessed from the action string.
///
/// Both columns land in the inbound log; hard-coding one of them was how
/// four kinds of APPROVAL reply came to be recorded as questions, and
/// pattern-matching the action instead would fail OPEN: any unknown or
/// future action would quietly file itself as a question. An unrecognised
/// kind gets its own generic value and stays visible as such.
fn telegram_dialog_reply_update_kind(result: &Value) -> &'static str {
    match result.get("dialogKind").and_then(Value::as_str) {
        Some("approval") => "telegram_approval_reply",
        Some("question") => "telegram_question_reply",
        _ => "telegram_dialog_reply",
    }
}

fn execute_telegram_command(
    conn: &Connection,
    telegram: &TelegramConfig,
    message: &Value,
    command: TelegramInboundCommand,
    now: u64,
    timeout: Duration,
    deadline: Option<Instant>,
) -> Result<Value> {
    let chat_id = telegram_chat_id(message).context("Telegram command missing chat.id")?;
    let user_id = telegram_from_user_id(message);
    // Stable and unique per command: the same message replayed keys the same
    // (so a retry deduplicates correctly), while two distinct `/stop`s never
    // collide however similar their effects.
    let bot_id = telegram_bot_id(&telegram.bot_token);
    let command_invocation_id = format!(
        "{bot_id}:{chat_id}:{}",
        telegram_message_id(message)
            .map(|id| id.to_string())
            .unwrap_or_else(|| now.to_string())
    );
    match command {
        TelegramInboundCommand::Start | TelegramInboundCommand::Help => {
            let sent = telegram_send_text(telegram, &telegram_help_text(), timeout)?;
            Ok(json!({ "ok": true, "action": "telegram_help", "sent": sent }))
        }
        TelegramInboundCommand::Back => {
            let state = set_away_mode(conn, false, now)?;
            let cleared = state
                .get("clearedPendingNotifications")
                .and_then(Value::as_u64)
                .unwrap_or(0);
            let sent = send_telegram_command_text(
                telegram,
                &format!(
                    "Remote Antigravity mode is off. Cleared {cleared} pending notification(s)."
                ),
                timeout,
            )?;
            Ok(json!({ "ok": true, "action": "telegram_back", "state": state, "sent": sent }))
        }
        TelegramInboundCommand::Status => {
            let sent = telegram_send_text(telegram, &telegram_status_text(conn)?, timeout)?;
            Ok(json!({ "ok": true, "action": "telegram_status", "sent": sent }))
        }
        TelegramInboundCommand::Stop(target) => execute_stop_command(
            conn,
            telegram,
            target.as_deref(),
            &command_invocation_id,
            now,
            timeout,
        ),
        TelegramInboundCommand::Threads(raw_limit) => execute_threads_command(
            conn, telegram, raw_limit, now, timeout, deadline,
        )
        .or_else(|error| {
            let message = telegram_threads_failure_text(&error);
            let sent = telegram_send_text(telegram, &message, timeout)?;
            Ok(json!({
                "ok": false,
                "action": "telegram_threads_failed",
                "error": format!("{error:#}"),
                "sent": sent
            }))
        }),
        TelegramInboundCommand::Away => {
            execute_away_command(conn, telegram, now, timeout).or_else(|error| {
                telegram_backend_failure_result(
                    telegram,
                    "telegram_away_failed",
                    "Remote Antigravity mode could not start.",
                    error,
                    timeout,
                )
            })
        }
        TelegramInboundCommand::Repair => execute_repair_command(conn, telegram, now, timeout)
            .or_else(|error| {
                telegram_backend_failure_result(
                    telegram,
                    "telegram_repair_failed",
                    "Remote Antigravity mode could not repair.",
                    error,
                    timeout,
                )
            }),
        TelegramInboundCommand::NewThread(Some(prompt)) => {
            let config = load_daemon_config()?;
            let current_project =
                current_project_for_identity(&config, conn, &chat_id, user_id.as_deref())?;
            match resolve_new_thread_request(&config.projects, current_project, Some(&prompt)) {
                Ok(request) => {
                    if let Some(prompt) = request.prompt.as_deref() {
                        let spawn_turn_id = telegram_spawn_turn_id(telegram, &chat_id, message);
                        let result = start_new_thread_from_telegram(
                            conn,
                            &config,
                            request.project,
                            prompt,
                            spawn_turn_id.as_deref(),
                            now,
                        )?;
                        let confirmation = send_new_thread_confirmation(
                            conn,
                            telegram,
                            request.project,
                            &result,
                            timeout,
                            now,
                        )?;
                        Ok(json!({
                            "ok": true,
                            "action": "telegram_new_thread",
                            "projectId": request.project.id,
                            "result": result,
                            "confirmation": confirmation
                        }))
                    } else {
                        send_new_thread_prompt_for_project(
                            conn,
                            telegram,
                            request.project,
                            timeout,
                            now,
                        )
                    }
                }
                Err(error) => {
                    let observed = observed_workspaces_from_db(conn, 5).unwrap_or_default();
                    let sent = telegram_send_text(
                        telegram,
                        &format!(
                            "{}\n\n{}",
                            error,
                            telegram_projects_text(&config, current_project, &observed)
                        ),
                        timeout,
                    )?;
                    Ok(json!({
                        "ok": true,
                        "action": "telegram_new_thread_needs_project",
                        "sent": sent
                    }))
                }
            }
        }
        TelegramInboundCommand::NewThread(None) => {
            let config = load_daemon_config()?;
            let current_project =
                current_project_for_identity(&config, conn, &chat_id, user_id.as_deref())?;
            match resolve_new_thread_request(&config.projects, current_project, None) {
                Ok(request) => send_new_thread_prompt_for_project(
                    conn,
                    telegram,
                    request.project,
                    timeout,
                    now,
                ),
                Err(error) => {
                    let observed = observed_workspaces_from_db(conn, 5).unwrap_or_default();
                    let sent = telegram_send_text(
                        telegram,
                        &format!(
                            "{}\n\n{}",
                            error,
                            telegram_projects_text(&config, current_project, &observed)
                        ),
                        timeout,
                    )?;
                    Ok(json!({
                        "ok": true,
                        "action": "telegram_new_thread_needs_project",
                        "sent": sent
                    }))
                }
            }
        }
        TelegramInboundCommand::Project(Some(query)) => {
            let config = load_daemon_config()?;
            match resolve_project_query(&config.projects, &query) {
                Ok(project) => {
                    set_telegram_current_project_id(
                        conn,
                        &chat_id,
                        user_id.as_deref(),
                        &project.id,
                    )?;
                    let sent = telegram_send_text(
                        telegram,
                        &telegram_project_text(Some(project)),
                        timeout,
                    )?;
                    Ok(json!({
                        "ok": true,
                        "action": "telegram_project_set",
                        "projectId": project.id,
                        "sent": sent
                    }))
                }
                Err(error) => {
                    let current_project =
                        current_project_for_identity(&config, conn, &chat_id, user_id.as_deref())?;
                    let observed = observed_workspaces_from_db(conn, 5).unwrap_or_default();
                    let sent = telegram_send_text(
                        telegram,
                        &format!(
                            "{}\n\n{}",
                            error,
                            telegram_projects_text(&config, current_project, &observed)
                        ),
                        timeout,
                    )?;
                    Ok(json!({
                        "ok": true,
                        "action": "telegram_project_not_found",
                        "sent": sent
                    }))
                }
            }
        }
        TelegramInboundCommand::Project(None) => {
            let config = load_daemon_config()?;
            let current_project =
                current_project_for_identity(&config, conn, &chat_id, user_id.as_deref())?;
            let observed = observed_workspaces_from_db(conn, 5).unwrap_or_default();
            let sent = telegram_send_text(
                telegram,
                &telegram_projects_text(&config, current_project, &observed),
                timeout,
            )?;
            Ok(json!({ "ok": true, "action": "telegram_project", "sent": sent }))
        }
        TelegramInboundCommand::Unknown(command) => {
            let sent = telegram_send_text(
                telegram,
                &format!("I don't know {command} yet.\n\n{}", telegram_help_text()),
                timeout,
            )?;
            Ok(json!({
                "ok": true,
                "action": "telegram_unknown_command",
                "command": command,
                "sent": sent
            }))
        }
    }
}

fn execute_telegram_command_prompt_reply(
    conn: &Connection,
    telegram: &TelegramConfig,
    message: &Value,
    route: RoutedTelegramCommandPromptReply,
    now: u64,
    timeout: Duration,
) -> Result<Value> {
    let chat_id =
        telegram_chat_id(message).context("Telegram command prompt reply missing chat.id")?;
    let user_id = telegram_from_user_id(message);
    let reply_message_id = message
        .get("reply_to_message")
        .and_then(telegram_message_id)
        .context("Telegram command prompt reply missing reply_to_message.message_id")?;
    match route.kind {
        TelegramCommandRouteKind::NewThread => {
            let config = load_daemon_config()?;
            let current_project =
                current_project_for_identity(&config, conn, &chat_id, user_id.as_deref())?;
            let project = match route.project_id.as_deref() {
                Some(project_id) => match config
                    .projects
                    .iter()
                    .find(|project| project.id == project_id)
                {
                    Some(project) => Some(project),
                    None => {
                        let observed = observed_workspaces_from_db(conn, 5).unwrap_or_default();
                        let sent = telegram_send_text(
                            telegram,
                            &format!(
                                "That project is no longer available. Pick a project first, then start the session again.\n\n{}",
                                telegram_projects_text(&config, current_project, &observed)
                            ),
                            timeout,
                        )?;
                        mark_telegram_command_route_used(conn, &chat_id, reply_message_id, now)?;
                        return Ok(json!({
                            "ok": true,
                            "action": "telegram_new_thread_prompt_missing_project",
                            "sent": sent
                        }));
                    }
                },
                None => current_project,
            };
            let Some(project) = project else {
                let observed = observed_workspaces_from_db(conn, 5).unwrap_or_default();
                let sent = telegram_send_text(
                    telegram,
                    &format!(
                        "No project is selected for that prompt. Use /project <id> first, then try /new again.\n\n{}",
                        telegram_projects_text(&config, current_project, &observed)
                    ),
                    timeout,
                )?;
                mark_telegram_command_route_used(conn, &chat_id, reply_message_id, now)?;
                return Ok(json!({
                    "ok": true,
                    "action": "telegram_new_thread_prompt_needs_project",
                    "sent": sent
                }));
            };
            let spawn_turn_id = telegram_spawn_turn_id(telegram, &chat_id, message);
            let result = start_new_thread_from_telegram(
                conn,
                &config,
                project,
                &route.message,
                spawn_turn_id.as_deref(),
                now,
            )?;
            mark_telegram_command_route_used(conn, &chat_id, reply_message_id, now)?;
            let confirmation =
                send_new_thread_confirmation(conn, telegram, project, &result, timeout, now)?;
            Ok(json!({
                "ok": true,
                "action": "telegram_new_thread_prompt_reply",
                "projectId": project.id,
                "result": result,
                "confirmation": confirmation
            }))
        }
    }
}

fn held_answer_toast(conn: &Connection, question_id: &str, answer: &str) -> String {
    match crate::state::question_prompt(conn, question_id) {
        Ok(Some(prompt)) => format!(
            "已作答：{}",
            crate::approvals::resolve_answer(answer, &prompt.options)
        ),
        _ => format!("已作答：{answer}"),
    }
}

const BATCH_HANDED_OFF: &str = "这组题已经提交过了。";
const PC_WON_TOAST: &str = "🖥️ 电脑上已经在操作这道题，以电脑上的答案为准。";

/// Declare `anchor_question_id`'s batch won by the PC keyboard (`电脑优先`):
/// stamps `pc_won_at` + `submitted_at`, withdraws any pending batch reminder,
/// and enqueues a one-time notice to Telegram.
pub(crate) fn declare_pc_won(
    conn: &Connection,
    anchor_question_id: &str,
    thread_id: &str,
    now: u64,
) -> Result<()> {
    if !crate::state::mark_batch_pc_won(conn, anchor_question_id, now)? {
        return Ok(());
    }
    if let Ok(Some(rows)) = crate::state::batch_rows(conn, anchor_question_id, now) {
        let _ = crate::state::cancel_pending_push_inner(
            conn,
            &format!("question-batch-submit:{}", rows.batch_id),
            now,
        );
    }
    let label = short_thread_id(thread_id);
    let event = json!({
        "type": "bridge_notice",
        "threadId": thread_id,
        "observedAt": now,
        "eventKey": format!("pc-won:{anchor_question_id}"),
        "message": format!("🖥️ 🧵 {label} — 检测到电脑端已作答或正在按键，本题以电脑端为准（手机按钮已收起）。"),
    });
    let _ = crate::state::enqueue_outbound_event(conn, &event, now, "bridge");
    Ok(())
}

/// Drive an XTEST-released interactive question or multi-question batch into
/// `agy`'s native BubbleTea v2 `AskQuestionModel` dialog on the session's X11
/// terminal window, honoring `电脑优先`.
fn type_interactive_xtest_batch(
    conn: &Connection,
    batch: &crate::state::BatchRows,
    now: u64,
) -> Result<(String, ApprovalAnswer, bool)> {
    use crate::xtest_dialog::{InjectOutcome, TabPick, XtestGates};
    let picks: Vec<TabPick> = (0..batch.total)
        .map(|seq| {
            let Some(tab) = batch.tabs.iter().find(|t| t.seq == seq) else {
                return TabPick::Skip {
                    multi_select: true,
                    options_len: 0,
                };
            };
            let Some(staged) = tab.staged_answer.as_ref() else {
                return TabPick::Skip {
                    multi_select: tab.multi_select,
                    options_len: tab.options.len(),
                };
            };
            if tab.multi_select {
                if tab.checked.is_empty() {
                    return TabPick::Skip {
                        multi_select: true,
                        options_len: tab.options.len(),
                    };
                }
                return TabPick::Multi(tab.checked.clone());
            }
            match tab.options.iter().position(|opt| opt == staged) {
                Some(idx) => TabPick::Single(idx),
                None => TabPick::WriteIn {
                    text: staged.clone(),
                    options_len: tab.options.len(),
                },
            }
        })
        .collect();

    let answered = picks
        .iter()
        .filter(|p| !matches!(p, TabPick::Skip { .. }))
        .count();
    if answered == 0 {
        return Ok((
            "还没有任何题答了，先点题目的选项。".to_string(),
            ApprovalAnswer::Unknown,
            true,
        ));
    }
    let Some(terminal) = batch.inject_terminal.as_ref() else {
        return Ok((
            "没能定位电脑上的终端进程，请在电脑窗口作答（未记录）。".to_string(),
            ApprovalAnswer::Unknown,
            false,
        ));
    };
    if crate::agy::get_away_mode(conn)?["away"].as_bool() != Some(true) {
        let _ = crate::state::expire_open_native_questions_on_back(conn, now);
        return Ok((
            "已切回电脑模式（/back），请在电脑终端窗口直接作答。".to_string(),
            ApprovalAnswer::Expired,
            false,
        ));
    }
    if !crate::approvals::terminal_process_alive(terminal) {
        let _ = crate::state::expire_xtest_batch_for_dead_terminal(
            conn,
            &batch.batch_id,
            &batch.thread_id,
            now,
        );
        return Ok((
            "该终端会话已结束，问题窗口已关闭。".to_string(),
            ApprovalAnswer::Expired,
            false,
        ));
    }
    let anchor = batch.tabs[0].question_id.clone();
    let since = batch.created_at;
    if !matches!(crate::approvals::local_input_since(since), Some(false)) {
        let _ = declare_pc_won(conn, &anchor, &batch.thread_id, now);
        return Ok((
            PC_WON_TOAST.to_string(),
            ApprovalAnswer::AlreadyAnswered,
            false,
        ));
    }
    if crate::approvals::reopened_session_moved(conn, &anchor, &batch.thread_id) {
        return Ok((
            "这个会话已经继续往下走了，手机不再补打字；请用 /threads 查看最新状态。".to_string(),
            ApprovalAnswer::AlreadyAnswered,
            false,
        ));
    }

    let clock = {
        let started = std::time::Instant::now();
        move || now.saturating_add(started.elapsed().as_millis() as u64)
    };
    let pc_touched = std::cell::Cell::new(false);
    let typing_stamp = clock().max(1);
    let _ = crate::state::set_batch_phone_typing(conn, &anchor, typing_stamp);

    let (batch_id, thread_id, expected_rows) =
        (&batch.batch_id, &batch.thread_id, batch.tabs.len());
    let still_open = || {
        let cur = clock();
        let open = matches!(
            crate::state::batch_rows(conn, &anchor, cur),
            Ok(Some(b)) if b.live() && b.tabs.iter().all(|t| !t.delivered)
        );
        if open && !matches!(crate::approvals::local_input_since(since), Some(false)) {
            pc_touched.set(true);
            return false;
        }
        open
    };
    let still_ours = || {
        let cur = clock();
        matches!(
            crate::state::batch_rows(conn, &anchor, cur),
            Ok(Some(b)) if !b.expired && b.tabs.iter().all(|t| !t.answered)
        )
    };
    let gates = XtestGates {
        still_open: &still_open,
        claim: &|| {
            crate::state::claim_batch_delivery(conn, batch_id, thread_id, expected_rows, clock())
                .unwrap_or(false)
        },
        still_ours: &still_ours,
        release: &|| {
            let _ = crate::state::release_batch_delivery(conn, batch_id, thread_id);
        },
    };
    let outcome =
        crate::xtest_dialog::inject_via_xtest(thread_id, terminal, &picks, &gates, &|| {
            pc_touched.set(true)
        });
    let _ = crate::state::clear_batch_phone_typing(conn, &anchor, typing_stamp);

    if outcome == InjectOutcome::Delivered && !pc_touched.get() {
        let ended = clock();
        let _ = crate::state::mark_delivery_typed(conn, &anchor, ended);
    }
    if pc_touched.get() {
        let _ = declare_pc_won(conn, &anchor, &batch.thread_id, now);
        return Ok((
            PC_WON_TOAST.to_string(),
            ApprovalAnswer::AlreadyAnswered,
            false,
        ));
    }
    Ok(match outcome {
        InjectOutcome::Delivered => {
            let msg = if batch.total == 1 {
                let shown = batch.tabs[0]
                    .staged_answer
                    .as_deref()
                    .unwrap_or("答案");
                format!("已把「{shown}」送进电脑上的终端对话框，由 agy 确认后记录。")
            } else {
                format!(
                    "已把 {answered}/{} 题的答案送进电脑上的终端对话框并提交，由 agy 确认后记录。",
                    batch.total
                )
            };
            (msg, ApprovalAnswer::Delivered, false)
        }
        InjectOutcome::SubmitPending | InjectOutcome::PartlyTyped => (
            "答案未能完整送进电脑终端并提交（可能窗口焦点切换或键盘同时操作），请到电脑上核对后提交。"
                .to_string(),
            ApprovalAnswer::Delivered,
            false,
        ),
        InjectOutcome::Unreachable => (
            if batch.total == 1 {
                "没能把答案送进电脑上的终端对话框（未打字，可再次点击重试或在电脑上作答）。".to_string()
            } else {
                "没能送进电脑上的终端对话框（已暂存答案仍在，可点「提交已答的」重试或在电脑上作答）。"
                    .to_string()
            },
            ApprovalAnswer::Unknown,
            true,
        ),
    })
}

/// Record an answer for a held single question or stage a tab of a held
/// multi-question batch (auto-submitting once all tabs are staged).
fn record_held_question_answer(
    conn: &Connection,
    question_id: &str,
    answer: &str,
    now: u64,
) -> Result<(String, ApprovalAnswer, bool)> {
    let Some(prompt) = crate::state::question_prompt(conn, question_id)? else {
        return Ok((
            "这个按钮已经失效了。".to_string(),
            ApprovalAnswer::Unknown,
            false,
        ));
    };
    if prompt.multi_select && !prompt.options.is_empty() {
        let Some(checked) = checked_from_answer(answer, &prompt.options) else {
            return Ok((
                format!(
                    "“{}”不是这个问题的选项，没能作答（未记录）。",
                    answer.trim()
                ),
                ApprovalAnswer::Unknown,
                false,
            ));
        };
        let _ = crate::state::set_checked_options(conn, question_id, &checked)?;
        let labels = checked_labels(&checked, &prompt.options);
        return record_resolved_held_question_answer(conn, question_id, &prompt, &labels, now);
    }
    let resolved = if prompt.batch.is_some() {
        crate::approvals::resolve_answer(answer, &prompt.options)
    } else {
        answer.to_string()
    };
    record_resolved_held_question_answer(conn, question_id, &prompt, &resolved, now)
}

/// Record or stage an ALREADY-RESOLVED answer string for a held question or
/// batch tab without re-parsing option letters or splitting on commas. Poll
/// votes and checkbox submissions call this directly with labels built from
/// exact 0-based option indices (`["B", "A"]` index 0 -> `"B"`, or labels
/// containing commas like `"Washington, D.C."`).
fn record_resolved_held_question_answer(
    conn: &Connection,
    question_id: &str,
    prompt: &crate::state::QuestionPrompt,
    resolved: &str,
    now: u64,
) -> Result<(String, ApprovalAnswer, bool)> {
    if let Some(batch) = prompt.batch {
        if crate::state::batch_submitted(conn, question_id)? {
            return Ok((
                BATCH_HANDED_OFF.to_string(),
                ApprovalAnswer::AlreadyAnswered,
                false,
            ));
        }
        match crate::state::pending_question_status(conn, question_id, now)? {
            crate::state::QuestionStatus::Expired => {
                return Ok((
                    "这个问题的手机答复窗口已关闭。用 /threads 看这个会话现在停在哪里。"
                        .to_string(),
                    ApprovalAnswer::Expired,
                    false,
                ));
            }
            crate::state::QuestionStatus::Answered => {
                return Ok((
                    "这个问题已经回答过了。".to_string(),
                    ApprovalAnswer::AlreadyAnswered,
                    false,
                ));
            }
            crate::state::QuestionStatus::Missing => {
                return Ok((
                    "这个按钮已经失效了。".to_string(),
                    ApprovalAnswer::Unknown,
                    false,
                ));
            }
            _ => {}
        }
        if !crate::state::stage_batch_answer(conn, question_id, resolved, now)? {
            return Ok((
                BATCH_HANDED_OFF.to_string(),
                ApprovalAnswer::AlreadyAnswered,
                false,
            ));
        }
        if let Some(rows) = crate::state::batch_rows(conn, question_id, now)? {
            if rows
                .tabs
                .iter()
                .all(|t| t.staged_answer.is_some() || t.answered)
            {
                if rows.inject_window.is_some() {
                    return type_interactive_xtest_batch(conn, &rows, now);
                }
                crate::state::mark_batch_submitted(conn, &rows.batch_id, &rows.thread_id, now)?;
                return Ok((
                    format!(
                        "已作答：{resolved}（本组 {} 题全部答完，已提交）",
                        rows.total
                    ),
                    ApprovalAnswer::Recorded,
                    false,
                ));
            }
        }
        return Ok((
            format!(
                "已暂存第 {}/{} 问：{resolved}（全部答完自动提交，或点「提交已答的」）",
                batch.seq + 1,
                batch.total
            ),
            ApprovalAnswer::Recorded,
            false,
        ));
    }

    let outcome = crate::state::record_question_answer(conn, question_id, resolved, now)?;
    let toast = match outcome {
        ApprovalAnswer::Recorded | ApprovalAnswer::Delivered => {
            held_answer_toast(conn, question_id, resolved)
        }
        ApprovalAnswer::AlreadyAnswered => "这个问题已经回答过了。".to_string(),
        ApprovalAnswer::Expired => {
            "这个问题的手机答复窗口已关闭。用 /threads 看这个会话现在停在哪里。".to_string()
        }
        ApprovalAnswer::Unknown => "这个按钮已经失效了。".to_string(),
    };
    Ok((toast, outcome, false))
}

fn submit_question_batch(conn: &Connection, question_id: &str, now: u64) -> Result<(String, bool)> {
    let Some(batch) = crate::state::batch_rows(conn, question_id, now)? else {
        return Ok(("这个按钮已经失效了。".to_string(), false));
    };
    if batch.submitted || batch.tabs.iter().all(|t| t.answered) {
        return Ok((BATCH_HANDED_OFF.to_string(), false));
    }
    if batch.expired {
        return Ok((
            "这组题的手机答复窗口已关闭。用 /threads 看这个会话现在停在哪里。".to_string(),
            false,
        ));
    }
    if !batch
        .tabs
        .iter()
        .any(|t| t.staged_answer.is_some() || t.answered)
    {
        return Ok(("还没有任何题答了，先点题目的选项。".to_string(), true));
    }
    if batch.inject_window.is_some() {
        let (toast, _outcome, retryable) = type_interactive_xtest_batch(conn, &batch, now)?;
        return Ok((toast, retryable));
    }
    crate::state::mark_batch_submitted(conn, &batch.batch_id, &batch.thread_id, now)?;
    Ok(("已提交已答的题（没答的留空）。".to_string(), false))
}

/// A multi-select answer as ticked option indexes: one exact label, or a
/// comma list of labels / letters (`A,C`). `None` if any part is not an
/// option (or nothing is named).
fn checked_from_answer(answer: &str, options: &[String]) -> Option<Vec<usize>> {
    let trimmed = answer.trim();
    // A single letter is the BUTTON letter first (Sol r14): the checkboxes
    // read `⬜ A <label>` and the hint says to reply with letters, so `A`
    // must mean the first box even when another option's label is `A`.
    let letter = |part: &str| -> Option<usize> {
        if options.len() > crate::approvals::MAX_INLINE_OPTION_BUTTONS {
            let num: usize = part.parse().ok()?;
            return (1..=options.len()).contains(&num).then(|| num - 1);
        }
        let mut chars = part.chars();
        match (chars.next(), chars.next()) {
            (Some(c), None) if c.is_ascii_alphabetic() => {
                let index = usize::from(c.to_ascii_uppercase() as u8 - b'A');
                (index < options.len()).then_some(index)
            }
            _ => None,
        }
    };
    let parts: Vec<&str> = trimmed
        .split([',', '，', '、'])
        .map(str::trim)
        .filter(|p| !p.is_empty())
        .collect();
    // A reply made ONLY of button letters (`A`, `a, c`) is letters, before
    // any label match (Sol r15: with labels `A`, `B`, `A, B`, the reply
    // `A, B` means the first two boxes, not the third).
    if !parts.is_empty() {
        if let Some(mut checked) = parts.iter().map(|p| letter(p)).collect::<Option<Vec<_>>>() {
            checked.sort_unstable();
            checked.dedup();
            return Some(checked);
        }
    }
    if let Some(index) = options.iter().position(|opt| opt == trimmed) {
        return Some(vec![index]);
    }
    // Token by token: each is a letter (`a` / `C`) or a label, mixed freely.
    let mut checked = Vec::new();
    for part in parts {
        let index = match letter(part) {
            Some(index) => index,
            None => options.iter().position(|opt| opt == part)?,
        };
        checked.push(index);
    }
    checked.sort_unstable();
    checked.dedup();
    (!checked.is_empty()).then_some(checked)
}

/// The ticked options as the native dialog reports them: `Cheese, Olives`.
fn checked_labels(checked: &[usize], options: &[String]) -> String {
    checked
        .iter()
        .filter_map(|i| options.get(*i).cloned())
        .collect::<Vec<_>>()
        .join(", ")
}

/// Daemon sweep (v0.2.21): close the phone messages of questions that have
/// settled — answered (either side), won by the PC, or past their deadline.
/// Each keyboard collapses to one line saying how it ended (its button still
/// answers a tap with the status), and a poll is stopped so it can take no
/// more votes. Best-effort: a failed edit is not retried forever. Returns how
/// many questions were closed.
pub(crate) fn finalize_settled_question_messages(
    conn: &Connection,
    telegram: &TelegramConfig,
    now: u64,
    timeout: Duration,
) -> Result<usize> {
    // A transient failure (network, 429, 5xx) pauses the whole sweep for a
    // while: with Telegram unreachable, every wake would otherwise spend its
    // budget on calls that cannot land.
    if crate::state::get_setting_number(conn, FINALIZE_PAUSE_KEY)?.is_some_and(|until| now < until)
    {
        return Ok(0);
    }
    let since = now.saturating_sub(24 * 60 * 60 * 1000);
    let bot_id = telegram_bot_id(&telegram.bot_token);
    let settled = crate::state::settled_unfinalized_questions(conn, now, since)?;
    let batches = crate::state::settled_batch_messages(conn, now, since)?;
    let approvals =
        crate::state::settled_unfinalized_approvals(conn, &bot_id, &telegram.chat_id, now, since)?;
    // Bounded per wake (Sol v0.2.21 r2/r3): every call gets at most what is
    // left of the wake's budget; once it is spent the sweep stops. Progress
    // is kept PER MESSAGE (Sol v0.2.21 r4), so the next wake resumes after
    // the last message it closed instead of starting the question over.
    let deadline = std::time::Instant::now() + FINALIZE_WAKE_BUDGET;
    let call_timeout = || {
        let left = deadline.saturating_duration_since(std::time::Instant::now());
        // Every call gets its FULL timeout or is not started (v0.2.31): a
        // call squeezed into the budget's leftovers timed out on a merely
        // slow Telegram, read as a transient failure, and paused the whole
        // sweep — a batch's last tab stayed unclosed for 30s on the real
        // machine. Not started = resumed on the next wake.
        let call = timeout.min(FINALIZE_CALL_TIMEOUT);
        (left >= call).then_some(call)
    };
    // One call: `Some(true)` closed (or can never be), `Some(false)` a
    // transient failure, `None` out of budget (not attempted).
    let close = |method: &str, payload: &Value| -> Option<bool> {
        let call_timeout = call_timeout()?;
        match self::api::telegram_api_post(&telegram.bot_token, method, payload, call_timeout) {
            Ok(_) => Some(true),
            Err(error) => {
                let error = format!("{error:#}");
                if !error.contains("message is not modified")
                    && !error.contains("poll has already been closed")
                {
                    eprintln!("tinyatb: closing question message ({method}) failed: {error}");
                }
                Some(telegram_error_is_final(&error))
            }
        }
    };
    let one_button = |message_id: i64, text: &str, callback_id: &str| {
        json!({
            "chat_id": telegram.chat_id,
            "message_id": message_id,
            "reply_markup": { "inline_keyboard": [[{
                "text": text,
                "callback_data": format!("claude:{callback_id}")
            }]] }
        })
    };
    let mut closed = 0;
    let mut pause = false;
    'questions: for question in &settled {
        let label = settled_question_label(question);
        let mut calls: Vec<(i64, &str, &str, Value)> = question
            .keyboards
            .iter()
            .map(|(message_id, callback_id)| {
                (
                    *message_id,
                    "keyboard",
                    "editMessageReplyMarkup",
                    one_button(*message_id, &label, callback_id),
                )
            })
            .collect();
        if let Some(message_id) = question.poll_message_id {
            calls.push((
                message_id,
                "poll",
                "stopPoll",
                json!({ "chat_id": telegram.chat_id, "message_id": message_id }),
            ));
        }
        let mut transient = false;
        for (message_id, kind, method, payload) in &calls {
            if crate::state::question_message_closed(conn, *message_id, kind)? {
                continue;
            }
            match close(method, payload) {
                None => {
                    // Out of budget — but a transient failure earlier in
                    // this question still counts (Sol v0.2.21 r5): back off,
                    // or a flaky network re-spends every wake on it.
                    if transient {
                        crate::state::mark_question_finalize_failed(
                            conn,
                            &question.question_id,
                            now,
                        )?;
                        pause = true;
                    }
                    break 'questions;
                }
                Some(true) => {
                    crate::state::mark_question_message_closed(conn, *message_id, kind, now)?
                }
                Some(false) => transient = true,
            }
        }
        if transient {
            crate::state::mark_question_finalize_failed(conn, &question.question_id, now)?;
            pause = true;
            break;
        }
        crate::state::mark_question_finalized(conn, &question.question_id, now)?;
        closed += 1;
    }
    if !pause {
        for (message_id, callback_id, pc_won) in &batches {
            let text = if *pc_won {
                "🖥️ 电脑已抢答"
            } else {
                "✅ 这组题已结束"
            };
            match close(
                "editMessageReplyMarkup",
                &one_button(*message_id, text, callback_id),
            ) {
                None => break,
                Some(true) => {
                    crate::state::mark_question_message_closed(conn, *message_id, "keyboard", now)?
                }
                Some(false) => {
                    pause = true;
                    break;
                }
            }
        }
    }
    if !pause {
        let approval_kind = crate::state::approval_keyboard_close_kind(&bot_id, &telegram.chat_id);
        'approvals: for approval in &approvals {
            let label = settled_approval_label(approval);
            let mut transient = false;
            for (message_id, callback_id) in &approval.keyboards {
                if crate::state::question_message_closed(conn, *message_id, &approval_kind)? {
                    continue;
                }
                match close(
                    "editMessageReplyMarkup",
                    &one_button(*message_id, &label, callback_id),
                ) {
                    None => {
                        if transient {
                            crate::state::mark_approval_finalize_failed(
                                conn,
                                &approval.approval_id,
                                now,
                            )?;
                            pause = true;
                        }
                        break 'approvals;
                    }
                    Some(true) => {
                        crate::state::unspend_approval_status_route(conn, callback_id)?;
                        crate::state::mark_question_message_closed(
                            conn,
                            *message_id,
                            &approval_kind,
                            now,
                        )?;
                    }
                    Some(false) => transient = true,
                }
            }
            if transient {
                crate::state::mark_approval_finalize_failed(conn, &approval.approval_id, now)?;
                pause = true;
                break;
            }
            crate::state::mark_approval_finalized(conn, &approval.approval_id, now)?;
            closed += 1;
        }
    }
    if pause {
        crate::state::set_setting(
            conn,
            FINALIZE_PAUSE_KEY,
            now.saturating_add(crate::state::FINALIZE_RETRY_MS),
        )?;
    }
    Ok(closed)
}

/// Settings key: no closing sweep before this time (after a transient
/// Telegram failure).
const FINALIZE_PAUSE_KEY: &str = "question_finalize_paused_until";

/// Per-call timeout and per-wake budget of the closing sweep (v0.2.31: a
/// budget of two full calls, so a batch's tabs close in one or two wakes).
const FINALIZE_CALL_TIMEOUT: Duration = Duration::from_secs(3);
const FINALIZE_WAKE_BUDGET: Duration = Duration::from_secs(6);

/// A Telegram refusal that retrying cannot change (400 / 403: the message is
/// gone, cannot be edited, is unchanged, the poll is already closed).
fn telegram_error_is_final(error: &str) -> bool {
    [
        "status: 400",
        "status: 403",
        "\"error_code\":400",
        "\"error_code\":403",
    ]
    .iter()
    .any(|marker| error.contains(marker))
}

/// The one line a settled question's buttons collapse to.
fn settled_question_label(question: &crate::state::SettledQuestion) -> String {
    if question.pc_won {
        return "🖥️ 电脑已抢答".to_string();
    }
    match question.answer.as_deref() {
        Some(crate::state::QUESTION_ANSWERED_ELSEWHERE) => "🖥️ 已在电脑上作答".to_string(),
        Some(answer) if !answer.starts_with('\u{0}') => {
            let display_answer = if !question.multi_select && !question.options.is_empty() {
                crate::approvals::resolve_answer(answer, &question.options)
            } else {
                answer.to_string()
            };
            let letter_prefix = (!question.multi_select
                && display_answer.chars().count() > 16
                && question
                    .options
                    .iter()
                    .filter(|o| o.as_str() == display_answer)
                    .count()
                    == 1)
                .then(|| {
                    question
                        .options
                        .iter()
                        .position(|o| o.as_str() == display_answer)
                        .map(|idx| {
                            if idx < 26 {
                                format!("{}. ", (b'A' + idx as u8) as char)
                            } else {
                                format!("{}. ", idx + 1)
                            }
                        })
                })
                .flatten()
                .unwrap_or_default();
            let mut shown: String = display_answer.chars().take(40).collect();
            if display_answer.chars().count() > 40 {
                shown.push('…');
            }
            format!("✅ 已作答：{letter_prefix}{shown}")
        }
        _ if question.expired => "⌛ 手机答复窗口已关闭".to_string(),
        _ => "✅ 已结束".to_string(),
    }
}

/// The one line a settled permission approval's buttons collapse to.
fn settled_approval_label(approval: &crate::state::SettledApproval) -> String {
    match approval.decision.as_deref() {
        Some("allow") => "✅ 已允许".to_string(),
        Some("allow_session") => "🔁 已允许（本会话不再询问）".to_string(),
        Some("deny") => "❌ 已拒绝".to_string(),
        _ if approval.expired => "⌛ 手机答复窗口已关闭".to_string(),
        _ => "✅ 已处理".to_string(),
    }
}

/// A vote on a multi-select question's poll (v0.2.21): the ticks were set on
/// the phone itself, and the vote submits them exactly as「提交这题」does
/// (stage / inject / record). A retracted vote (no options) un-stages a tab
/// that is still only staged. The outcome goes back as a short message — a
/// vote has no toast.
fn answer_question_poll(
    conn: &Connection,
    poll_answer: &Value,
    telegram: &TelegramConfig,
    now: u64,
    timeout: Duration,
) -> Result<Value> {
    let ignored = |why: &str| json!({ "ok": true, "action": "telegram_poll_ignored", "why": why });
    let user_id = poll_answer
        .pointer("/user/id")
        .and_then(|value| value.as_i64().map(|id| id.to_string()));
    if !telegram_authorized(
        telegram,
        Some(telegram.chat_id.as_str()),
        user_id.as_deref(),
    ) {
        return Ok(ignored("unauthorized"));
    }
    let Some(poll_id) = poll_answer.get("poll_id").and_then(Value::as_str) else {
        return Ok(ignored("no poll id"));
    };
    let Some(question_id) = crate::state::question_for_poll(conn, poll_id)? else {
        // Not silently dropped: a poll whose send timed out was never
        // registered, and the user believes they answered.
        let notice =
            "这个投票没能对应到题目上，答案没有记下。请直接回复题目消息，用字母作答（如 A,C）。";
        let sent = send_telegram_command_text(telegram, notice, timeout)?;
        return Ok(json!({
            "ok": true,
            "action": "telegram_poll_unknown",
            "pollId": poll_id,
            "notice": notice,
            "sent": sent
        }));
    };
    let option_ids: Vec<usize> = poll_answer
        .get("option_ids")
        .and_then(Value::as_array)
        .map(|ids| {
            ids.iter()
                .filter_map(Value::as_u64)
                .filter_map(|id| usize::try_from(id).ok())
                .collect()
        })
        .unwrap_or_default();
    let notice = record_poll_vote(conn, &question_id, &option_ids, now)?;
    let sent = send_telegram_command_text(telegram, &notice, timeout)?;
    Ok(json!({
        "ok": true,
        "action": "telegram_question_poll",
        "questionId": question_id,
        "optionIds": option_ids,
        "notice": notice,
        "sent": sent
    }))
}

/// The state change behind a poll vote; returns what to tell the user.
fn record_poll_vote(
    conn: &Connection,
    question_id: &str,
    option_ids: &[usize],
    now: u64,
) -> Result<String> {
    let Some(prompt) = crate::state::question_prompt(conn, question_id)? else {
        return Ok("这个投票对应的问题已经失效了。".to_string());
    };

    let mut ticked: Vec<usize> = option_ids
        .iter()
        .copied()
        .filter(|index| *index < prompt.options.len())
        .collect();
    ticked.sort_unstable();
    ticked.dedup();
    if ticked.is_empty() {
        // Retracted. Only a tab that is still just staged (an interactive
        // batch not typed yet) can take it back; anything submitted stays.
        if matches!(
            crate::state::pending_question_status(conn, question_id, now)?,
            crate::state::QuestionStatus::Expired
        ) {
            return Ok("这个问题的手机答复窗口已关闭。".to_string());
        }
        let still_staged =
            prompt.batch.is_some() && !crate::state::batch_submitted(conn, question_id)?;
        if still_staged {
            // Only what the poll itself set (Sol v0.2.21 r1): a text reply
            // that changed the ticks since is newer than this retraction.
            // The poll's vote is remembered only until anything else writes
            // the ticks (`set_checked_options` forgets it).
            let current = crate::state::checked_options(conn, question_id)?;
            if crate::state::poll_vote(conn, question_id)?.as_deref() != Some(current.as_slice()) {
                return Ok(format!(
                    "这题后来用文字回复改过答案（现在是：{}），撤回投票不影响它。",
                    checked_labels(&current, &prompt.options)
                ));
            }
            if crate::state::set_checked_options(conn, question_id, &[])? {
                crate::state::set_poll_vote(conn, question_id, &[])?;
                return Ok("已撤回这题的选择，重新投票即可。".to_string());
            }
        }
        // Nothing went in for this row (Sol v0.2.21 r4: a fork tab whose
        // injection failed before any key stays open) — say so, rather than
        // "already submitted".
        if !crate::state::batch_submitted(conn, question_id)?
            && matches!(
                crate::state::pending_question_status(conn, question_id, now)?,
                crate::state::QuestionStatus::Open
            )
        {
            return Ok(
                "已撤回。这题之前的投票没能送进电脑，答案没有提交，重新投票即可。".to_string(),
            );
        }
        // This tab's ticks are in the dialog, but the batch is still open on
        // the phone (Sol v0.2.21 r6): the other tabs and「提交已答的」work.
        if !crate::state::batch_submitted(conn, question_id)?
            && matches!(
                crate::state::pending_question_status(conn, question_id, now)?,
                crate::state::QuestionStatus::Delivered
            )
        {
            // A single question (a one-tab batch) has no other tabs and no
            // 「提交已答的」: voting again re-tries its Submit (v0.2.33).
            if prompt.batch.is_some_and(|b| b.total == 1) {
                return Ok(
                    "这题的勾选已经送进电脑上的对话框，撤回投票改不了它；如果对话框还没提交，再投一次票可以重试提交。"
                        .to_string(),
                );
            }
            return Ok(
                "这题的勾选已经送进电脑上的对话框，撤回投票改不了它；其余题照常作答，或点「提交已答的」。"
                    .to_string(),
            );
        }
        // Handed to the PC but not recorded yet (Sol v0.2.21 r5: e.g. only
        // some of a fork tab's ticks went in): the dialog is still waiting.
        if !matches!(
            crate::state::pending_question_status(conn, question_id, now)?,
            crate::state::QuestionStatus::Answered
        ) {
            return Ok(
                "这组题已经交给电脑上的对话框，撤回投票改不了它；如果电脑上还没提交，请到电脑上核对后提交。"
                    .to_string(),
            );
        }
        return Ok("这题已经提交了，撤回投票不会改变已交的答案。".to_string());
    }
    // A row that no longer takes ticks keeps its old set; `submit_checked`
    // then reports why (submitted, answered, expired, handed off).
    let fresh = crate::state::set_checked_options(conn, question_id, &ticked)?;
    let (toast, _) = submit_checked(conn, question_id, now)?;
    // Remembered AFTER the submit (whose staging rewrites the ticks too),
    // and only if the poll's set is what now stands.
    if fresh && crate::state::checked_options(conn, question_id)? == ticked {
        crate::state::set_poll_vote(conn, question_id, &ticked)?;
    }
    Ok(toast)
}

/// Tick / untick one checkbox (v0.2.20). Answers nothing — the「提交这题」
/// button does — and returns the redrawn keyboard for the dispatcher to put
/// on the tapped message. The route is never consumed.
fn toggle_checkbox(conn: &Connection, route: &RoutedTelegramCallback, now: u64) -> Result<Value> {
    let reply = |toast: &str, keep: bool, keyboard: Option<Value>| {
        json!({
            "ok": true,
            "action": "telegram_question_toggle",
            "questionId": route.question_id,
            "threadId": route.thread_id,
            "keepRoute": keep,
            "keyboard": keyboard,
            "toast": toast
        })
    };
    let (Some(question_id), Some(label)) = (route.question_id.as_deref(), route.answer.as_deref())
    else {
        return Ok(reply("这个按钮已经失效了。", false, None));
    };
    let Some(prompt) = crate::state::question_prompt(conn, question_id)? else {
        return Ok(reply("这个按钮已经失效了。", false, None));
    };
    match crate::state::pending_question_status(conn, question_id, now)? {
        crate::state::QuestionStatus::Open => {}
        crate::state::QuestionStatus::Delivered => {
            return Ok(reply("这题已经提交了，不能再改。", true, None));
        }
        crate::state::QuestionStatus::Answered => {
            return Ok(reply("这个问题已经回答过了。", false, None));
        }
        crate::state::QuestionStatus::Expired => {
            return Ok(reply("这个问题的手机答复窗口已关闭。", false, None));
        }
        crate::state::QuestionStatus::Missing => {
            return Ok(reply("这个按钮已经失效了。", false, None));
        }
    }
    // The box's index is the tapped button's POSITION among its message's
    // checkboxes (Sol r16): two options may share a label (with different
    // descriptions), and a label lookup would always toggle the first.
    let routes = crate::state::sibling_question_routes(conn, &route.callback_id)?;
    let by_position = routes
        .iter()
        .filter(|(_, action, _)| action == "toggle_option")
        .position(|(id, _, _)| *id == route.callback_id)
        .filter(|i| prompt.options.get(*i).map(String::as_str) == Some(label));
    let Some(index) = by_position.or_else(|| prompt.options.iter().position(|opt| opt == label))
    else {
        return Ok(reply("这个按钮已经失效了。", false, None));
    };
    let was_staged = crate::state::batch_rows(conn, question_id, now)?
        .and_then(|b| b.tabs.into_iter().find(|t| t.question_id == question_id))
        .is_some_and(|t| t.staged_answer.is_some());
    let tap_dedup_key = (!route.callback_query_id.trim().is_empty()).then(|| {
        format!(
            "checkbox_tap:{}:{}",
            question_id,
            route.callback_query_id.trim()
        )
    });
    let existing_tap = match tap_dedup_key.as_deref() {
        Some(key) => crate::state::get_setting_text(conn, key)?,
        None => None,
    };
    let (mut checked, ticked) = if let Some(prev) = existing_tap {
        // Crash-redelivered callback_query for an already-applied tap: do not
        // flip the checkbox back!
        let current = crate::state::checked_options(conn, question_id)?;
        (current, prev == "1")
    } else {
        let tx = conn.unchecked_transaction()?;
        let mut checked = crate::state::checked_options(&tx, question_id)?;
        let ticked = if let Some(at) = checked.iter().position(|i| *i == index) {
            checked.remove(at);
            false
        } else {
            checked.push(index);
            true
        };
        if !crate::state::set_checked_options(&tx, question_id, &checked)? {
            return Ok(reply("这题已经提交了，不能再改。", true, None));
        }
        if let Some(key) = tap_dedup_key.as_deref() {
            set_setting_text(&tx, key, if ticked { "1" } else { "0" })?;
        }
        tx.commit()?;
        (checked, ticked)
    };
    checked.sort_unstable();
    let keyboard = checkbox_keyboard(conn, &route.callback_id, &prompt.options, &checked)?;
    // The toast carries the WHOLE ticked set: if the keyboard redraw fails
    // the screen is stale, and the toast is still the truth.
    let now_ticked = if checked.is_empty() {
        "无".to_string()
    } else {
        checked
            .iter()
            .filter_map(|i| prompt.options.get(*i).map(String::as_str))
            .collect::<Vec<_>>()
            .join("、")
    };
    let mut toast = format!(
        "{}：{label}。现在勾选的是：{now_ticked}",
        if ticked { "已勾选" } else { "已取消" },
    );
    if was_staged {
        toast.push_str("——这题需要重新点「提交这题」");
    }
    Ok(reply(&toast, true, keyboard))
}

/// A single-select question's keyboard with the picked option ticked
/// (v0.2.21). The pick is the tapped button (`tapped` = its callback id,
/// passed only when the tap was accepted), or else the staged answer of an
/// interactive batch tab. `None` when there is nothing to show — no pick, no
/// buttons on that message, or the question is no longer live there.
fn chosen_option_keyboard(
    conn: &Connection,
    question_id: &str,
    message_id: i64,
    tapped: Option<&str>,
    now: u64,
) -> Result<Option<Value>> {
    let Some(prompt) = crate::state::question_prompt(conn, question_id)? else {
        return Ok(None);
    };
    // Only while the question is still live on the phone (Sol v0.2.21 r1): a
    // closed message (settled, won by the PC) must not get its options back.
    if crate::state::question_finalized(conn, question_id)?
        || (prompt.batch.is_some() && crate::state::batch_pc_won(conn, question_id)?)
        || !matches!(
            crate::state::pending_question_status(conn, question_id, now)?,
            crate::state::QuestionStatus::Open | crate::state::QuestionStatus::Delivered
        )
    {
        return Ok(None);
    }
    let staged = crate::state::batch_rows(conn, question_id, now)?
        .and_then(|b| b.tabs.into_iter().find(|t| t.question_id == question_id))
        .and_then(|t| t.staged_answer);
    let routes_for_tap = crate::state::message_question_routes(conn, question_id, message_id)?;
    // The TAPPED button is the pick when the tap was accepted (Sol v0.2.21
    // r1: two options may share a label); otherwise the staged label.
    let tapped_index = tapped.and_then(|callback_id| {
        routes_for_tap
            .iter()
            .filter(|(_, action, _)| action == "answer_question")
            .position(|(id, _, _)| id == callback_id)
    });
    let picked = match (tapped_index, staged.as_deref()) {
        (Some(_), _) => None,
        (None, Some(label)) => Some(label),
        (None, None) => return Ok(None),
    };
    let answers: Vec<_> = routes_for_tap
        .iter()
        .filter(|(_, action, _)| action == "answer_question")
        .collect();
    if answers.is_empty() {
        return Ok(None);
    }
    let mut chosen_seen = false;
    let buttons: Vec<(String, String)> = answers
        .iter()
        .enumerate()
        .map(|(index, (callback_id, _, answer))| {
            let label = answer.as_deref().unwrap_or_default();
            // The tapped button, or the FIRST with the staged label.
            let chosen = match tapped_index {
                Some(tapped) => index == tapped,
                None => !chosen_seen && Some(label) == picked,
            };
            chosen_seen |= chosen;
            let shown = prompt
                .options
                .get(index)
                .map(String::as_str)
                .unwrap_or(label);
            (
                crate::approvals::option_button_text(index, shown, chosen),
                callback_id.clone(),
            )
        })
        .collect();
    let rows = self::render::layout_button_rows(&buttons, true);
    Ok(Some(json!({ "inline_keyboard": rows })))
}

/// Redraw a checkbox message's keyboard — best-effort, retried once; the
/// toast (or reply) already named the whole ticked set if this fails.
fn edit_checkbox_markup(
    telegram: &TelegramConfig,
    message_id: i64,
    keyboard: Value,
    timeout: Duration,
) {
    let edit = json!({
        "chat_id": telegram.chat_id,
        "message_id": message_id,
        "reply_markup": keyboard
    });
    let mut result = Ok(Value::Null);
    for attempt in 0..2 {
        if attempt > 0 {
            std::thread::sleep(Duration::from_millis(300));
        }
        result = self::api::telegram_api_post(
            &telegram.bot_token,
            "editMessageReplyMarkup",
            &edit,
            timeout,
        );
        if result.is_ok() {
            break;
        }
    }
    if let Err(error) = result {
        eprintln!("tinyatb: checkbox redraw failed: {error:#}");
    }
}

/// A typed reply (`A,C`) changed a multi-select question's ticks (Sol r12):
/// redraw its checkbox message to match, or the stale ⬜/✅ on screen would
/// make the next tap toggle the opposite way of what the user sees.
fn redraw_question_checkboxes(
    conn: &Connection,
    telegram: &TelegramConfig,
    question_id: &str,
    now: u64,
    timeout: Duration,
) -> Result<()> {
    let Some(prompt) = crate::state::question_prompt(conn, question_id)? else {
        return Ok(());
    };
    if !prompt.multi_select {
        // A single-select tab staged by a typed reply ticks the staged
        // option on its message too (Sol v0.2.21 r3) — or the ✅ left by an
        // earlier tap would show the answer the reply just replaced.
        if let Some((_, message_id)) =
            crate::state::question_route_message(conn, question_id, "answer_question")?
        {
            if let Some(keyboard) =
                chosen_option_keyboard(conn, question_id, message_id, None, now)?
            {
                edit_checkbox_markup(telegram, message_id, keyboard, timeout);
            }
        }
        return Ok(());
    }
    let Some((callback_id, message_id)) = crate::state::question_checkbox_route(conn, question_id)?
    else {
        return Ok(());
    };
    let checked = crate::state::checked_options(conn, question_id)?;
    if let Some(keyboard) = checkbox_keyboard(conn, &callback_id, &prompt.options, &checked)? {
        edit_checkbox_markup(telegram, message_id, keyboard, timeout);
    }
    Ok(())
}

/// The tapped message's checkbox keyboard redrawn for `checked`, from the
/// routes it was sent with (`None` if they cannot be found).
fn checkbox_keyboard(
    conn: &Connection,
    callback_id: &str,
    options: &[String],
    checked: &[usize],
) -> Result<Option<Value>> {
    let routes = crate::state::sibling_question_routes(conn, callback_id)?;
    // Box N is the N-th checkbox route (Sol r16: labels may repeat).
    let toggles: Vec<_> = routes
        .iter()
        .filter(|(_, action, _)| action == "toggle_option")
        .collect();
    let mut rows = Vec::new();
    for (index, label) in options.iter().enumerate() {
        if let Some((id, _, _)) = toggles
            .get(index)
            .filter(|(_, _, answer)| answer.as_deref() == Some(label))
        {
            rows.push(json!([{
                "text": crate::approvals::checkbox_text(index, label, checked.contains(&index)),
                "callback_data": format!("claude:{id}")
            }]));
        }
    }
    if let Some((id, _, _)) = routes
        .iter()
        .find(|(_, action, _)| action == "submit_checked")
    {
        rows.push(json!([{
            "text": crate::approvals::CHECKBOX_SUBMIT_TEXT,
            "callback_data": format!("claude:{id}")
        }]));
    }
    Ok((!rows.is_empty()).then(|| json!({ "inline_keyboard": rows })))
}

/// 「提交这题」(v0.2.20): answer a multi-select question with its ticked
/// boxes. A held question records the answer for its blocked hook; an
/// interactive batch tab is staged (and the batch typed once complete); a
/// background fork's tab is typed into its dialog. Returns the toast and
/// whether the button stays live.
pub(crate) fn submit_checked(
    conn: &Connection,
    question_id: &str,
    now: u64,
) -> Result<(String, bool)> {
    let Some(prompt) = crate::state::question_prompt(conn, question_id)? else {
        return Ok(("这个按钮已经失效了。".to_string(), false));
    };
    if prompt.batch.is_some() && crate::state::batch_submitted(conn, question_id)? {
        return Ok((BATCH_HANDED_OFF.to_string(), false));
    }
    match crate::state::pending_question_status(conn, question_id, now)? {
        crate::state::QuestionStatus::Expired => {
            return Ok((
                "这个问题的手机答复窗口已关闭。用 /threads 看这个会话现在停在哪里。".to_string(),
                false,
            ));
        }
        crate::state::QuestionStatus::Answered => {
            return Ok(("这个问题已经回答过了。".to_string(), false));
        }
        _ => {}
    }
    let checked = crate::state::checked_options(conn, question_id)?;
    if checked.is_empty() {
        return Ok(("还没勾选任何选项，先点选项再提交。".to_string(), true));
    }
    let labels = checked_labels(&checked, &prompt.options);
    let (toast, _outcome, retryable) =
        record_resolved_held_question_answer(conn, question_id, &prompt, &labels, now)?;
    Ok((toast, retryable))
}

fn record_callback_answer(
    conn: &Connection,
    route: &RoutedTelegramCallback,
    now: u64,
) -> Result<Value> {
    // A checkbox of a multi-select question (v0.2.20): tick / untick and
    // redraw the keyboard; the button stays live.
    if route.action == TelegramCallbackAction::ToggleOption {
        return toggle_checkbox(conn, route, now);
    }
    // 「提交这题」under the checkboxes.
    if route.action == TelegramCallbackAction::SubmitChecked {
        let (toast, retryable) = match route.question_id.as_deref() {
            Some(question_id) => submit_checked(conn, question_id, now)?,
            None => ("这个按钮已经失效了。".to_string(), false),
        };
        return Ok(json!({
            "ok": true,
            "action": "telegram_question_checked_submit",
            "questionId": route.question_id,
            "threadId": route.thread_id,
            "retryable": retryable,
            // Never consumed: ticks changed after a submit need it again, and
            // every later tap is judged by the row's own state.
            "keepRoute": true,
            "toast": toast
        }));
    }
    // 「提交已答的」(v0.2.20): submit a multi-question batch as answered so far.
    if route.action == TelegramCallbackAction::SubmitQuestionBatch {
        let (toast, retryable) = match route.question_id.as_deref() {
            Some(question_id) => submit_question_batch(conn, question_id, now)?,
            None => ("这个按钮已经失效了。".to_string(), false),
        };
        return Ok(json!({
            "ok": true,
            "action": "telegram_question_batch_submit",
            "questionId": route.question_id,
            "threadId": route.thread_id,
            "retryable": retryable,
            // Judged by the batch's state on every tap (see above).
            "keepRoute": true,
            "toast": toast
        }));
    }
    // A question button carries the chosen option rather than a permission
    // decision; the blocked hook is waiting on the answer text.
    if let (Some(question_id), Some(answer)) =
        (route.question_id.as_deref(), route.answer.as_deref())
    {
        // A released background fork is answered by DELIVERING keys into its
        // native dialog; the phone side records NOTHING — the PostToolUse hook
        // records the fork's own result. Every other question keeps the held
        // path: finalise the row so the blocked hook reads the answer.
        let (toast, outcome, retryable) =
            record_held_question_answer(conn, question_id, answer, now)?;
        // An interactive batch tab's options are STAGED, not typed, so a
        // later tap may change its mind (A, B, then A again — Sol r6): its
        // buttons stay live; every tap is judged by the row's own state.
        // Every batch tab's buttons stay live (Sol r6/r8): an interactive tab
        // is only staged, and any batch may later be won by the PC — the
        // same button must then keep saying so rather than "already used".
        let keep_route =
            crate::state::question_prompt(conn, question_id)?.is_some_and(|p| p.batch.is_some());
        return Ok(json!({
            "ok": true,
            "action": "telegram_question_answer",
            "questionId": question_id,
            "threadId": route.thread_id,
            "answer": answer,
            "outcome": format!("{outcome:?}"),
            "recorded": outcome == ApprovalAnswer::Recorded,
            // A retryable failure (the dialog could not be reached) keeps the
            // button live: the dispatcher does not consume the route.
            "retryable": retryable,
            "keepRoute": keep_route,
            "toast": toast
        }));
    }
    let Some(approval_id) = route.approval_id.as_deref() else {
        return Ok(json!({
            "ok": true,
            "action": "callback_without_approval",
            "toast": "这个按钮已经失效了。"
        }));
    };
    let decision = match route.action {
        TelegramCallbackAction::Approve => "allow",
        TelegramCallbackAction::ApproveSession => "allow_session",
        TelegramCallbackAction::Deny => "deny",
        // Reached only if a question button lost its answer text; refuse
        // rather than guess a permission decision from it.
        TelegramCallbackAction::AnswerQuestion
        | TelegramCallbackAction::SubmitQuestionBatch
        | TelegramCallbackAction::ToggleOption
        | TelegramCallbackAction::SubmitChecked => {
            return Ok(json!({
                "ok": true,
                "action": "telegram_callback_incomplete",
                "toast": "这个按钮已经失效了。"
            }))
        }
    };
    let outcome = crate::state::record_approval_decision(conn, approval_id, decision, now)?;
    let tool_name = crate::state::pending_approval_row(conn, approval_id)?
        .map(|(_, tool_name, _)| tool_name)
        .unwrap_or_else(|| "该工具".to_string());
    // The toast must not claim success for an answer that can no longer take
    // effect. It must not describe where the session went either: a
    // background session has no visible prompt to "fall back" to, and this
    // very message may have told the reader so minutes earlier.
    let toast = match outcome {
        ApprovalAnswer::Recorded => match route.action {
            TelegramCallbackAction::Approve => "已允许。".to_string(),
            TelegramCallbackAction::ApproveSession => {
                format!("已允许，本会话内 {tool_name} 不再询问。")
            }
            TelegramCallbackAction::Deny
            | TelegramCallbackAction::AnswerQuestion
            | TelegramCallbackAction::SubmitQuestionBatch
            | TelegramCallbackAction::ToggleOption
            | TelegramCallbackAction::SubmitChecked => "已拒绝。".to_string(),
        },
        ApprovalAnswer::AlreadyAnswered => "这条请求已经处理过了。".to_string(),
        ApprovalAnswer::Expired => {
            "这条请求的手机答复窗口已关闭。用 /threads 看这个会话现在停在哪里。".to_string()
        }
        // An approval decision never yields `Delivered` (native-inject only); the
        // match must be exhaustive, so fold it in with the invalid-button case.
        ApprovalAnswer::Unknown | ApprovalAnswer::Delivered => "这个按钮已经失效了。".to_string(),
    };
    Ok(json!({
        "ok": true,
        "action": "telegram_approval_answer",
        "approvalId": approval_id,
        "threadId": route.thread_id,
        "decision": decision,
        "outcome": format!("{outcome:?}"),
        "recorded": outcome == ApprovalAnswer::Recorded,
        // Keep status/sibling routes unconsumed once the approval has settled
        // so tapping the collapsed status pill repeatedly always reports the
        // approval's standing rather than degrading to "button already used".
        "keepRoute": matches!(
            outcome,
            ApprovalAnswer::AlreadyAnswered | ApprovalAnswer::Expired
        ),
        "toast": toast
    }))
}

/// Handle a reply that targets something the session is blocked on: a
/// question (the text IS the answer) or an approval (text is refused —
/// permission needs a button). Returns None for an ordinary reply so normal
/// routing continues.
fn answer_pending_question_from_reply(
    conn: &Connection,
    message: &Value,
    telegram: &TelegramConfig,
    now: u64,
    timeout: Duration,
) -> Result<Option<Value>> {
    let chat_id = telegram_chat_id(message);
    let user_id = telegram_from_user_id(message);
    if !telegram_authorized(telegram, chat_id.as_deref(), user_id.as_deref()) {
        return Ok(None);
    }
    let Some(reply_to) = message
        .get("reply_to_message")
        .and_then(telegram_message_id)
    else {
        return Ok(None);
    };
    let Some(text) = message
        .get("text")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
    else {
        return Ok(None);
    };
    let Some(chat_id) = chat_id else {
        return Ok(None);
    };
    // Recognition is by message, NOT by pending state: a reply to a dialog
    // that has already been answered or timed out is still a reply to that
    // dialog. Treating it as ordinary chat would inject it into the session
    // and leave the user thinking they answered something.
    let Some((kind, ref_id)) = crate::state::dialog_for_message(conn, &chat_id, reply_to)? else {
        return Ok(None);
    };

    // The kind comes out of the database as free text — no CHECK constraint,
    // and the writer accepts any string — so an unknown value must not fall
    // through to the question path, where it would try to record an answer,
    // read as a question to the user, and file itself as one in the audit.
    // It still CONSUMES the reply: a dialog message's reply is never
    // ordinary chat, whatever the row says.
    if kind != "approval" && kind != "question" {
        let notice =
            "这条消息挂在一个我认不出来的对话上，没有作答。用 /threads 看这个会话现在停在哪里。";
        let sent = send_telegram_command_text(telegram, notice, timeout)?;
        eprintln!("tinyatb: dialog message {reply_to} has unknown kind {kind:?}");
        return Ok(Some(json!({
            "ok": false,
            "action": "telegram_dialog_unknown_kind",
            "dialogKind": kind,
            "refId": ref_id,
            "sent": sent
        })));
    }

    if kind == "approval" {
        // Granting permission must stay a deliberate, unambiguous act: a
        // button. Free text can mean anything ("ok", "算了", "不要删"), and
        // mis-reading it as consent is exactly the mistake this feature must
        // never make.
        //
        // Classified by decision AND deadline, exactly as a tap is: between
        // the deadline passing and the gate stamping "expired" this used to
        // tell the user to press buttons that would have answered "已超时".
        // The audit action follows the ANSWER, not the message kind: only
        // the open case is "go press the buttons", and an action name that
        // says otherwise lands in the inbound log contradicting the text the
        // user was actually sent.
        let standing = crate::state::approval_standing(conn, &ref_id, now)?;
        let (notice, action) = match standing {
            Some(crate::state::ApprovalStanding::Open) => (
                "这条是审批请求，文字回复不算授权。请点消息下面的按钮作答（允许 / 本会话都允许 / 拒绝）。",
                "telegram_approval_needs_button",
            ),
            // No row at all: a stale dialog mapping, or a database that lost
            // the request. Pointing at buttons that cannot record anything
            // is worse than saying the request is gone.
            None => (
                "找不到这条审批了（可能已经结算并清理）。文字回复不算授权。",
                "telegram_approval_missing",
            ),
            Some(crate::state::ApprovalStanding::Expired) => (
                "这条审批的手机答复窗口已关闭，文字回复不算授权。用 /threads 看这个会话现在停在哪里。",
                "telegram_approval_window_closed",
            ),
            Some(crate::state::ApprovalStanding::Decided) => (
                "这条审批已经处理过了。文字回复不算授权。",
                "telegram_approval_already_settled",
            ),
        };
        let sent = send_telegram_command_text(telegram, notice, timeout)?;
        return Ok(Some(json!({
            "ok": true,
            "action": action,
            // The dialog kind the lookup ALREADY established, carried so the
            // audit's coarse column never has to guess from the action.
            "dialogKind": "approval",
            "approvalId": ref_id,
            "sent": sent
        })));
    }

    let question_id = ref_id;
    // Same split as the button path: a released background fork's typed answer is
    // DELIVERED into its native dialog (the hook records the result); every other
    // question finalises the row for the blocked hook.
    // A typed reply that fails to reach the dialog need not carry a retry flag:
    // re-replying is a fresh message with its own route, so the retryable bit is
    // only meaningful for the button dispatcher.
    let (notice, outcome, _retryable) = record_held_question_answer(conn, &question_id, text, now)?;
    let _ = redraw_question_checkboxes(conn, telegram, &question_id, now, timeout);
    let sent = send_telegram_command_text(telegram, &notice, timeout)?;
    Ok(Some(json!({
        "ok": true,
        "action": "telegram_question_reply",
        "dialogKind": "question",
        "questionId": question_id,
        "answer": text,
        "outcome": format!("{outcome:?}"),
        "sent": sent
    })))
}

/// answerCallbackQuery gets its own SHORT timeout. The tap's validity is
/// ~30s total on Telegram's side, so inheriting the general API timeout
/// (10s) would let three attempts run to ~30.4s worst case — past the very
/// window the retries exist to hit, while dragging the whole update batch
/// behind one tap. Two seconds is generous for this tiny call; three
/// attempts plus backoff bound the worst case at ~6.4s.
const CALLBACK_ACK_ATTEMPT_TIMEOUT: Duration = Duration::from_secs(2);

/// Answer a callback tap, retrying transient API failures WITHIN the tap's
/// own validity window (a callback id dies on Telegram's side after ~30s —
/// `CALLBACK_ACK_ATTEMPT_TIMEOUT` is what keeps the retries inside it).
///
/// Deliberately NOT retried across cycles: parking the failed update for a
/// later retry would either wedge the whole queue behind one poison update
/// (the batch design acks failures precisely to avoid that) or be skipped by
/// the batch offset anyway — and by the next cycle the id is likely a corpse
/// no answer can reach. So: three spaced attempts here, and past that the
/// failure goes into the inbound log next to the update instead of vanishing
/// into a discarded Result.
fn acknowledge_callback_tap(
    telegram: &TelegramConfig,
    callback_query_id: &str,
    toast: &str,
    timeout: Duration,
) -> std::result::Result<(), String> {
    let attempt_timeout = timeout.min(CALLBACK_ACK_ATTEMPT_TIMEOUT);
    let mut last_error = String::new();
    for attempt in 0..3 {
        if attempt > 0 {
            std::thread::sleep(Duration::from_millis(200));
        }
        match send_callback_ack(telegram, callback_query_id, toast, attempt_timeout) {
            Ok(()) => return Ok(()),
            Err(err) => last_error = format!("{err:#}"),
        }
    }
    eprintln!("tinyatb: callback ack failed after retries: {last_error}");
    Err(last_error)
}

fn send_callback_ack(
    telegram: &TelegramConfig,
    callback_query_id: &str,
    toast: &str,
    timeout: Duration,
) -> Result<()> {
    #[cfg(test)]
    {
        let _ = telegram;
        test_callback_acks::attempt(callback_query_id, toast, timeout)
    }
    #[cfg(not(test))]
    {
        self::api::telegram_answer_callback_query(telegram, callback_query_id, toast, timeout)
            .map(|_| ())
    }
}

/// Observation seam for the dispatch layer: tests assert that a tap actually
/// SENT an ack (and what it said), and can inject persistent API failure.
/// Without this, deleting the send call would leave every toast test green.
#[cfg(test)]
#[allow(dead_code)]
pub(crate) mod test_callback_acks {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::Mutex;

    pub(crate) static FAIL: AtomicBool = AtomicBool::new(false);
    pub(crate) static ATTEMPTS: AtomicUsize = AtomicUsize::new(0);
    pub(crate) static RECORDED: Mutex<Vec<(String, String)>> = Mutex::new(Vec::new());
    pub(crate) static TIMEOUTS: Mutex<Vec<std::time::Duration>> = Mutex::new(Vec::new());

    /// RAII failure switch: `FAIL` resets on drop even when the test body
    /// panics, so one red test cannot leak `FAIL=true` into every later
    /// test that sends an ack.
    pub(crate) struct FailGuard;

    impl FailGuard {
        pub(crate) fn engage() -> Self {
            FAIL.store(true, Ordering::SeqCst);
            FailGuard
        }
    }

    impl Drop for FailGuard {
        fn drop(&mut self) {
            FAIL.store(false, Ordering::SeqCst);
        }
    }

    pub(crate) fn attempt(
        callback_query_id: &str,
        toast: &str,
        timeout: std::time::Duration,
    ) -> anyhow::Result<()> {
        ATTEMPTS.fetch_add(1, Ordering::SeqCst);
        TIMEOUTS.lock().expect("ack lock").push(timeout);
        if FAIL.load(Ordering::SeqCst) {
            anyhow::bail!("injected ack failure");
        }
        RECORDED
            .lock()
            .expect("ack lock")
            .push((callback_query_id.to_string(), toast.to_string()));
        Ok(())
    }

    pub(crate) fn take_timeouts() -> Vec<std::time::Duration> {
        std::mem::take(&mut TIMEOUTS.lock().expect("ack lock"))
    }

    pub(crate) fn take() -> Vec<(String, String)> {
        std::mem::take(&mut RECORDED.lock().expect("ack lock"))
    }

    pub(crate) fn reset_attempts() -> usize {
        ATTEMPTS.swap(0, Ordering::SeqCst)
    }
}

pub(crate) fn process_telegram_updates(
    conn: &Connection,
    config: &DaemonConfig,
    now: u64,
    timeout: Duration,
    deadline: Option<Instant>,
    // Run immediately before a PLAIN SESSION REPLY is routed, once per such
    // reply — not once for the batch, and not for any other kind of update.
    //
    // Once per reply, because the picture goes stale while the batch is
    // being worked through: the fetch is a long poll that blocks for
    // seconds, and each update handled before this one took time of its own.
    // A session's first hook — the one that says where it listens — can land
    // in any of that, and answering from the older picture reads "no route".
    //
    // Only for that branch, because "no route" is only dangerous where the
    // fallback is a headless `--resume`, which forks the session. Commands,
    // approvals and the answer to a question a session is blocked on reach
    // their session by other means or by none, and holding THEM back on an
    // unreadable spool would take `/repair` offline exactly when it is what
    // you need.
    //
    // An error means the reply is not routed and the batch stops there. The
    // prefix already handled keeps its markers and its offset; this update
    // and everything behind it are left unacknowledged, so Telegram
    // delivers them again.
    before_routing: Option<&dyn Fn() -> Result<()>>,
) -> Result<Value> {
    if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
        return Ok(json!({
            "ok": true,
            "transport": "telegram",
            "seen": 0,
            "skipped": "cycle_deadline"
        }));
    }
    let telegram = config
        .telegram
        .as_ref()
        .context("Telegram is not configured. Run setup first.")?;
    let bot_id = telegram_bot_id(&telegram.bot_token);
    let _ = crate::state::ensure_telegram_recipient_epoch(conn, &bot_id, &telegram.chat_id, now)?;
    let key = format!("telegram_offset:{bot_id}");
    let offset = get_setting_number(conn, &key)?.map(|value| value as i64 + 1);
    let updates = fetch_telegram_updates(&telegram.bot_token, offset, timeout)?;
    let updates = telegram_updates_array(&updates)?;
    process_telegram_update_batch(
        conn,
        config,
        telegram,
        &bot_id,
        &key,
        updates,
        now,
        timeout,
        deadline,
        before_routing,
    )
}

fn advance_telegram_ack_offset(max_acked: &mut Option<i64>, update_id: Option<i64>) {
    if let Some(update_id) = update_id {
        *max_acked = Some(max_acked.map_or(update_id, |current: i64| current.max(update_id)));
    }
}

#[allow(clippy::too_many_arguments)]
/// What makes a refusal notice the SAME refusal notice.
///
/// Inbound updates are deduplicated on `(bot_id, update_id)`, and the key
/// here has to cover at least as much or it collapses cases the caller keeps
/// apart: two bots share every update id Telegram has ever issued, so
/// changing the token could silently swallow a notice that matched an old
/// one. And an update with no id at all had them ALL collapse onto the word
/// "unknown" — every future refusal deduplicated against the first.
fn refusal_notice_key(bot_id: &str, update_id: Option<i64>, update: &Value) -> String {
    match update_id {
        Some(update_id) => format!("update-refused:{bot_id}:{update_id}"),
        // No update id: fall back to what does identify this message.
        None => {
            let message = update.get("message");
            let chat = message
                .and_then(|message| message.get("chat"))
                .and_then(|chat| chat.get("id"))
                .map_or_else(|| "unknown".to_string(), |id| id.to_string());
            let message_id = message
                .and_then(telegram_message_id)
                .map_or_else(|| "unknown".to_string(), |id| id.to_string());
            format!("update-refused:{bot_id}:chat-{chat}:msg-{message_id}")
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn process_telegram_update_batch(
    conn: &Connection,
    config: &DaemonConfig,
    telegram: &TelegramConfig,
    bot_id: &str,
    offset_key: &str,
    updates: &[Value],
    now: u64,
    timeout: Duration,
    deadline: Option<Instant>,
    before_routing: Option<&dyn Fn() -> Result<()>>,
) -> Result<Value> {
    let mut seen = 0usize;
    let mut replies = 0usize;
    let mut command_prompt_replies = 0usize;
    let mut commands = 0usize;
    let mut callbacks = 0usize;
    let mut duplicate = 0usize;
    let mut ignored = 0usize;
    let mut failed = 0usize;
    // The Telegram offset only advances past updates that were durably acked in
    // telegram_inbound_log. Unprocessed tail updates are left to the next cycle,
    // so a slow message or an expired batch budget can never skip later messages.
    let mut max_acked_update_id = None;
    let mut stopped_early: Option<String> = None;
    for update in updates {
        if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
            break;
        }
        seen += 1;
        let update_id = update.get("update_id").and_then(Value::as_i64);
        if let Some(update_id) = update_id {
            if telegram_inbound_processed(conn, bot_id, update_id)? {
                duplicate += 1;
                advance_telegram_ack_offset(&mut max_acked_update_id, Some(update_id));
                continue;
            }
        }
        // Set by the one branch that needs a current picture, when it cannot
        // get one. Not an error ABOUT this update — the ground gave way —
        // so it is handled outside the per-update failure path below, which
        // would otherwise mark the update as dealt with and move on.
        let preflight_failure: std::cell::RefCell<Option<String>> = std::cell::RefCell::new(None);
        let outcome: Result<()> = (|| {
            if let Some(message) = update.get("message") {
                let route_message_id = message
                    .get("reply_to_message")
                    .and_then(telegram_message_id);
                // Top-level group-chat mention filter: any `/cmd@OtherBot`
                // message (even if replying to one of our messages) is meant
                // for another bot — never feed it into question answers,
                // session replies, or unrouted hints.
                if let Some(text) = message.get("text").and_then(Value::as_str) {
                    let raw_cmd = text.split_whitespace().next().unwrap_or("");
                    if raw_cmd.starts_with('/')
                        && raw_cmd.contains('@')
                        && !command_addresses_this_bot(
                            raw_cmd,
                            Some(conn),
                            &telegram.bot_token,
                            timeout,
                        )
                    {
                        if let Some(update_id) = update_id {
                            record_telegram_inbound_processed(
                                conn,
                                bot_id,
                                update_id,
                                "foreign_bot_command_ignored",
                                &json!({ "ignored": true, "reason": "other_bot_mention" }),
                                TelegramInboundLogContext {
                                    route_message_id,
                                    ..TelegramInboundLogContext::default()
                                },
                                now,
                            )?;
                        }
                        ignored += 1;
                        return Ok(());
                    }
                }
                // A reply to a question the session is blocked on IS the
                // answer — injecting it as a new user message would leave
                // the question hanging.
                if let Some(result) =
                    answer_pending_question_from_reply(conn, message, telegram, now, timeout)?
                {
                    if let Some(update_id) = update_id {
                        // The coarse kind must not contradict the fine one:
                        // an approval reply logged as `telegram_question_reply`
                        // reads, in the audit table's own column, as a
                        // question that was answered.
                        let update_kind = telegram_dialog_reply_update_kind(&result);
                        record_telegram_inbound_processed(
                            conn,
                            bot_id,
                            update_id,
                            update_kind,
                            &result,
                            TelegramInboundLogContext {
                                route_message_id,
                                result_action: result.get("action").and_then(Value::as_str),
                                ..TelegramInboundLogContext::default()
                            },
                            now,
                        )?;
                    }
                    replies += 1;
                } else if let Some(route) = extract_telegram_reply_route(conn, message, telegram)? {
                    // HERE, and only here. This is the one branch that can
                    // end in a headless spawn, and a spawn is what forks a
                    // session. Everything above — commands, approvals, the
                    // answer to a question a session is blocked on — reaches
                    // its session by other means or by none, and blocking
                    // those on an unreadable spool would take `/repair`
                    // offline exactly when it is needed.
                    //
                    // Redone per update, not per batch: handling the ones
                    // before this took time, and a session's first hook can
                    // land in it. And quarantine belongs in here too — a
                    // clock that stepped back during the poll leaves a
                    // sighting from the future standing, and a route nothing
                    // has vouched for is the one that must not be trusted
                    // when it fails to answer.
                    if let Some(before_routing) = before_routing {
                        if let Err(error) = before_routing() {
                            *preflight_failure.borrow_mut() = Some(format!("{error:#}"));
                            anyhow::bail!("session sockets could not be read: {error:#}");
                        }
                    }
                    let effective_thread_id =
                        crate::state::resolve_rebound_thread_id(conn, &route.thread_id)?;
                    if effective_thread_id.starts_with("pending-") {
                        anyhow::bail!(
                            "the new Antigravity session is still initializing; please wait a moment and reply again"
                        );
                    }
                    let spawn_turn_id =
                        telegram_spawn_turn_id(telegram, &telegram.chat_id, message);
                    let result = send_claude_reply_to_thread(
                        conn,
                        config,
                        &effective_thread_id,
                        &route.message,
                        spawn_turn_id.as_deref(),
                        now,
                    )?;
                    if let Some(update_id) = update_id {
                        record_telegram_inbound_processed(
                            conn,
                            bot_id,
                            update_id,
                            "telegram_reply",
                            &result,
                            backend_log_context_from_result(
                                &result,
                                Some(&effective_thread_id),
                                route_message_id,
                            ),
                            now,
                        )?;
                    }
                    replies += 1;
                } else if let Some(route) =
                    extract_telegram_command_prompt_reply(conn, message, telegram)?
                {
                    let result = execute_telegram_command_prompt_reply(
                        conn, telegram, message, route, now, timeout,
                    )?;
                    if let Some(update_id) = update_id {
                        record_telegram_inbound_processed(
                            conn,
                            bot_id,
                            update_id,
                            "telegram_command_prompt_reply",
                            &result,
                            TelegramInboundLogContext {
                                thread_id: result
                                    .pointer("/result/threadId")
                                    .and_then(Value::as_str),
                                route_message_id,
                                result_action: result.get("action").and_then(Value::as_str),
                                backend_transport: result
                                    .pointer("/result/agy/transport")
                                    .and_then(Value::as_str),
                                backend_pid: result
                                    .pointer("/result/agy/pid")
                                    .and_then(Value::as_u64)
                                    .and_then(|value| {
                                        if value <= u32::MAX as u64 {
                                            Some(value as u32)
                                        } else {
                                            None
                                        }
                                    }),
                            },
                            now,
                        )?;
                    }
                    command_prompt_replies += 1;
                } else if let Some(command) =
                    extract_telegram_command(conn, message, telegram, timeout)?
                {
                    let result = execute_telegram_command(
                        conn, telegram, message, command, now, timeout, deadline,
                    )?;
                    if let Some(update_id) = update_id {
                        record_telegram_inbound_processed(
                            conn,
                            bot_id,
                            update_id,
                            "telegram_command",
                            &result,
                            TelegramInboundLogContext {
                                route_message_id,
                                result_action: result.get("action").and_then(Value::as_str),
                                ..TelegramInboundLogContext::default()
                            },
                            now,
                        )?;
                    }
                    commands += 1;
                } else {
                    // A message we cannot route must not vanish silently: the
                    // user typed it expecting an answer. The hint goes through
                    // the persistent outbox so a transient Telegram failure
                    // retries with backoff instead of dropping it.
                    let mut hinted = false;
                    if telegram_authorized(
                        telegram,
                        telegram_chat_id(message).as_deref(),
                        telegram_from_user_id(message).as_deref(),
                    ) {
                        let hint = unrouted_message_hint_text(message);
                        let discriminator = update_id
                            .map(|update_id| update_id.to_string())
                            .unwrap_or_else(|| {
                                format!(
                                    "{now}-{}",
                                    telegram_message_id(message).unwrap_or_default()
                                )
                            });
                        let event = json!({
                            "type": "bridge_notice",
                            "observedAt": now,
                            "message": hint,
                            "eventKey": format!("unrouted-hint:{bot_id}:{discriminator}")
                        });
                        hinted = crate::state::enqueue_outbound_event(conn, &event, now, "bridge")?;
                    }
                    if let Some(update_id) = update_id {
                        record_telegram_inbound_processed(
                            conn,
                            bot_id,
                            update_id,
                            "message_ignored",
                            &json!({ "ignored": true, "hinted": hinted }),
                            TelegramInboundLogContext {
                                route_message_id,
                                ..TelegramInboundLogContext::default()
                            },
                            now,
                        )?;
                    }
                    ignored += 1;
                }
            } else if let Some(callback_query) = update.get("callback_query") {
                // tinyATB does not attach inline approval buttons; any residual
                // callback taps are answered with a pointer to the terminal.
                let route_message_id = callback_query
                    .get("message")
                    .and_then(|message| message.get("message_id"))
                    .and_then(Value::as_i64);
                match extract_telegram_callback_route(conn, callback_query, telegram)? {
                    TelegramCallbackLookup::Route(route) => {
                        if let (Some(approval_id), Some(message_id)) =
                            (route.approval_id.as_deref(), route_message_id)
                        {
                            crate::state::record_approval_keyboard_message(
                                conn,
                                approval_id,
                                bot_id,
                                &telegram.chat_id,
                                message_id,
                                now,
                            )?;
                        }
                        let mut answer = record_callback_answer(conn, &route, now)?;
                        // A retryable failure (the fork's dialog could not be
                        // reached) keeps the button live for another tap; every
                        // settled outcome consumes the route.
                        let retryable = answer
                            .get("retryable")
                            .and_then(Value::as_bool)
                            .unwrap_or(false)
                            // A checkbox can be tapped again (v0.2.20).
                            || answer.get("keepRoute").and_then(Value::as_bool) == Some(true);
                        if !retryable {
                            mark_telegram_callback_route_used(conn, &route.callback_id, now)?;
                        }
                        // Answer the tap FIRST (v0.2.21): the client spins
                        // the button until it hears back, and every redraw
                        // done before the answer was dead time in the user's
                        // hand.
                        let ack = acknowledge_callback_tap(
                            telegram,
                            &route.callback_query_id,
                            answer
                                .get("toast")
                                .and_then(Value::as_str)
                                .unwrap_or("已收到"),
                            timeout,
                        );
                        // A tick redraws the tapped message's checkboxes.
                        if let (Some(keyboard), Some(message_id)) = (
                            answer.get("keyboard").filter(|k| !k.is_null()).cloned(),
                            route_message_id,
                        ) {
                            edit_checkbox_markup(telegram, message_id, keyboard, timeout);
                        }
                        // A single-select choice ticks its own button, so the
                        // message shows what was picked (v0.2.21).
                        if let (Some(question_id), Some(message_id)) =
                            (route.question_id.as_deref(), route_message_id)
                        {
                            if route.action == TelegramCallbackAction::AnswerQuestion {
                                let accepted = matches!(
                                    answer.get("outcome").and_then(Value::as_str),
                                    Some("Delivered") | Some("Recorded")
                                );
                                if let Some(keyboard) = chosen_option_keyboard(
                                    conn,
                                    question_id,
                                    message_id,
                                    accepted.then_some(route.callback_id.as_str()),
                                    now,
                                )? {
                                    edit_checkbox_markup(telegram, message_id, keyboard, timeout);
                                }
                            }
                        }
                        // The update stays acked even when the toast could
                        // not be delivered (queue protection), but the
                        // failure is recorded, not discarded.
                        if let Some(object) = answer.as_object_mut() {
                            object.insert("ackDelivered".to_string(), json!(ack.is_ok()));
                            if let Err(error) = &ack {
                                object.insert("ackError".to_string(), json!(error));
                            }
                        }
                        if let Some(update_id) = update_id {
                            record_telegram_inbound_processed(
                                conn,
                                bot_id,
                                update_id,
                                "callback_query_answered",
                                &answer,
                                TelegramInboundLogContext {
                                    thread_id: Some(&route.thread_id),
                                    route_message_id,
                                    result_action: answer.get("action").and_then(Value::as_str),
                                    ..TelegramInboundLogContext::default()
                                },
                                now,
                            )?;
                        }
                        callbacks += 1;
                    }
                    TelegramCallbackLookup::Spent {
                        callback_query_id,
                        toast,
                    } => {
                        if let (Some(message_id), Some(callback_id)) = (
                            route_message_id,
                            callback_query
                                .get("data")
                                .and_then(Value::as_str)
                                .and_then(|d| d.strip_prefix("claude:")),
                        ) {
                            if let Some(approval_id) =
                                crate::state::approval_id_for_callback(conn, callback_id)?
                            {
                                crate::state::record_approval_keyboard_message(
                                    conn,
                                    &approval_id,
                                    bot_id,
                                    &telegram.chat_id,
                                    message_id,
                                    now,
                                )?;
                            }
                        }
                        // The tap gets its toast even though nothing changed;
                        // silence here left the client spinning for ~30s and
                        // then showing nothing at all.
                        let ack =
                            acknowledge_callback_tap(telegram, &callback_query_id, toast, timeout);
                        if let Some(update_id) = update_id {
                            record_telegram_inbound_processed(
                                conn,
                                bot_id,
                                update_id,
                                "callback_query_spent",
                                &json!({
                                    "toast": toast,
                                    "ackDelivered": ack.is_ok(),
                                    "ackError": ack.err()
                                }),
                                TelegramInboundLogContext {
                                    route_message_id,
                                    ..TelegramInboundLogContext::default()
                                },
                                now,
                            )?;
                        }
                        ignored += 1;
                    }
                    TelegramCallbackLookup::Foreign => {
                        if let Some(update_id) = update_id {
                            record_telegram_inbound_processed(
                                conn,
                                bot_id,
                                update_id,
                                "callback_query_ignored",
                                &json!({ "ignored": true }),
                                TelegramInboundLogContext {
                                    route_message_id,
                                    ..TelegramInboundLogContext::default()
                                },
                                now,
                            )?;
                        }
                        ignored += 1;
                    }
                }
            } else if let Some(poll_answer) = update.get("poll_answer") {
                // A vote on a multi-select question's poll (v0.2.21).
                let result = answer_question_poll(conn, poll_answer, telegram, now, timeout)?;
                if let Some(update_id) = update_id {
                    record_telegram_inbound_processed(
                        conn,
                        bot_id,
                        update_id,
                        "poll_answer",
                        &result,
                        TelegramInboundLogContext {
                            result_action: result.get("action").and_then(Value::as_str),
                            ..TelegramInboundLogContext::default()
                        },
                        now,
                    )?;
                }
                replies += 1;
            }
            Ok(())
        })();
        if let Some(error) = preflight_failure.take() {
            println!(
                "{}",
                json!({
                    "ok": false,
                    "transport": "telegram",
                    "action": "session_sockets_unreadable",
                    "detail": "stopped before acting on this reply; it will be delivered again \
                               rather than answered from a picture that could not be taken",
                    "error": error
                })
            );
            stopped_early = Some(error);
            break;
        }
        if let Err(error) = outcome {
            failed += 1;
            // ONE TRANSACTION for the two halves of "this update is done
            // with". The marker alone means the next cycle sees a duplicate
            // and skips it; the notice alone means it can be queued twice.
            // Committed apart, a failure between them left the marker
            // standing and the telling gone for good — the update refused,
            // recorded as handled, and the person who sent it never told.
            //
            // The in-memory offset moves only AFTER the commit, so a failure
            // here leaves the update for Telegram to redeliver rather than
            // acknowledging something that was not written down.
            let notice = format!("Your message could not be processed: {error:#}");
            let tx = rusqlite::Transaction::new_unchecked(
                conn,
                rusqlite::TransactionBehavior::Immediate,
            )?;
            if let Some(update_id) = update_id {
                record_telegram_inbound_processed(
                    &tx,
                    bot_id,
                    update_id,
                    "update_error",
                    &json!({ "error": format!("{error:#}") }),
                    TelegramInboundLogContext::default(),
                    now,
                )?;
            }
            if update.get("message").is_some() {
                // QUEUED, not fired and forgotten: a send attempted here
                // would be the only telling there is, and Telegram being
                // briefly unreachable would take it with it.
                crate::state::enqueue_outbound_event(
                    &tx,
                    &json!({
                        "type": "bridge_notice",
                        "observedAt": now,
                        "eventKey": refusal_notice_key(bot_id, update_id, update),
                        "message": notice,
                    }),
                    now,
                    "bridge",
                )?;
            }
            tx.commit()?;
            advance_telegram_ack_offset(&mut max_acked_update_id, update_id);
        } else {
            advance_telegram_ack_offset(&mut max_acked_update_id, update_id);
        }
    }
    if let Some(update_id) = max_acked_update_id {
        set_setting(conn, offset_key, update_id as u64)?;
    }
    if let Some(error) = stopped_early {
        // The prefix that WAS handled keeps its markers and its offset; the
        // rest is simply not claimed. Reported as a failure, because a batch
        // that stopped part-way is not a batch that was processed.
        return Ok(json!({
            "ok": false,
            "transport": "telegram",
            "seen": seen,
            "replies": replies,
            "stopped": "session_sockets_unreadable",
            "error": error
        }));
    }
    Ok(json!({
        "ok": true,
        "transport": "telegram",
        "seen": seen,
        "replies": replies,
        "commandPromptReplies": command_prompt_replies,
        "commands": commands,
        "callbacks": callbacks,
        "duplicate": duplicate,
        "ignored": ignored,
        "failed": failed
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::create_state_db_in_memory;

    #[test]
    fn parses_all_core_telegram_slash_commands() {
        assert_eq!(
            parse_telegram_command_text("/away"),
            Some(TelegramInboundCommand::Away)
        );
        assert_eq!(
            parse_telegram_command_text("/back"),
            Some(TelegramInboundCommand::Back)
        );
        assert_eq!(
            parse_telegram_command_text("/threads 10"),
            Some(TelegramInboundCommand::Threads(Some("10".into())))
        );
        assert_eq!(
            parse_telegram_command_text("/stop abc"),
            Some(TelegramInboundCommand::Stop(Some("abc".into())))
        );
        assert_eq!(
            parse_telegram_command_text("/new build tinyatb"),
            Some(TelegramInboundCommand::NewThread(Some(
                "build tinyatb".into()
            )))
        );
        assert_eq!(
            parse_telegram_command_text("/project myproj"),
            Some(TelegramInboundCommand::Project(Some("myproj".into())))
        );
        assert_eq!(
            parse_telegram_command_text("/repair"),
            Some(TelegramInboundCommand::Repair)
        );
    }

    #[test]
    fn held_multi_question_batch_stages_supports_poll_retraction_and_auto_submits() {
        let conn = create_state_db_in_memory().unwrap();
        crate::state::create_pending_question(
            &conn,
            "q1",
            "conv-1",
            "Q1 single",
            &["Red".into(), "Blue".into()],
            false,
            1000,
            60_000,
        )
        .unwrap();
        crate::state::set_question_batch(&conn, "q1", "b1", 0, 2).unwrap();

        crate::state::create_pending_question(
            &conn,
            "q2",
            "conv-1",
            "Q2 multi",
            &["Cheese".into(), "Ham".into(), "Pepper".into()],
            true,
            1000,
            60_000,
        )
        .unwrap();
        crate::state::set_question_batch(&conn, "q2", "b1", 1, 2).unwrap();

        // Stage Q1
        let (toast1, outcome1, _) = record_held_question_answer(&conn, "q1", "A", 1100).unwrap();
        assert_eq!(outcome1, ApprovalAnswer::Recorded);
        assert!(toast1.contains("已暂存"), "{toast1}");
        assert!(!crate::state::batch_submitted(&conn, "q1").unwrap());

        // Partial submit works or can test poll vote + retraction first:
        // Vote on Q2 via poll indices [0, 2] -> auto-submits whole batch!
        let vote_msg = record_poll_vote(&conn, "q2", &[0, 2], 1200).unwrap();
        assert!(vote_msg.contains("全部答完"), "{vote_msg}");
        assert!(crate::state::batch_submitted(&conn, "q1").unwrap());
    }

    #[test]
    fn poll_retraction_unstages_unsubmitted_batch_tab() {
        let conn = create_state_db_in_memory().unwrap();
        crate::state::create_pending_question(
            &conn,
            "q1",
            "conv-2",
            "Q1 multi",
            &["Alpha".into(), "Beta".into()],
            true,
            1000,
            60_000,
        )
        .unwrap();
        crate::state::set_question_batch(&conn, "q1", "b2", 0, 2).unwrap();
        crate::state::create_pending_question(
            &conn,
            "q2",
            "conv-2",
            "Q2 single",
            &["Yes".into(), "No".into()],
            false,
            1000,
            60_000,
        )
        .unwrap();
        crate::state::set_question_batch(&conn, "q2", "b2", 1, 2).unwrap();

        let msg1 = record_poll_vote(&conn, "q1", &[1], 1100).unwrap();
        assert!(msg1.contains("Beta"), "{msg1}");

        // Retract poll before Q2 is answered
        let msg2 = record_poll_vote(&conn, "q1", &[], 1150).unwrap();
        assert!(msg2.contains("已撤回"), "{msg2}");
        let rows = crate::state::batch_rows(&conn, "q1", 1160)
            .unwrap()
            .unwrap();
        assert!(rows.tabs[0].staged_answer.is_none());
    }

    #[test]
    fn text_reply_to_approval_message_is_rejected_and_never_authorizes() {
        let conn = create_state_db_in_memory().unwrap();
        crate::state::create_pending_approval(
            &conn,
            "ap-1",
            "conv-3",
            "run_command",
            "run_command: touch x",
            true,
            1000,
            60_000,
        )
        .unwrap();
        crate::state::record_dialog_message(&conn, "chat-9", 888, "approval", "ap-1", 1000)
            .unwrap();

        let _probe = self::api::outbound_probe::arm_acting(|| {});
        let tg = TelegramConfig {
            bot_token: "123:tok".into(),
            chat_id: "chat-9".into(),
            allowed_user_id: Some("42".into()),
        };
        let msg = json!({
            "message_id": 889,
            "chat": { "id": "chat-9" },
            "from": { "id": 42 },
            "reply_to_message": { "message_id": 888 },
            "text": "yes allow"
        });
        let handled =
            answer_pending_question_from_reply(&conn, &msg, &tg, 1100, Duration::from_secs(2))
                .unwrap()
                .expect("must intercept dialog reply");
        assert_eq!(handled["action"], "telegram_approval_needs_button");
        assert!(crate::state::approval_decision(&conn, "ap-1")
            .unwrap()
            .is_none());
    }

    #[test]
    fn poll_vote_preserves_exact_indices_for_letter_and_comma_labels() {
        let conn = create_state_db_in_memory().unwrap();
        crate::state::create_pending_question(
            &conn,
            "q-letters",
            "conv-l",
            "Pick first",
            &["B".into(), "A".into(), "Washington, D.C.".into()],
            true,
            1000,
            60_000,
        )
        .unwrap();
        // Select index 0 ("B") and index 2 ("Washington, D.C."): must NOT
        // reinterpret "B" as index 1 ("A") or fail on the comma inside index 2!
        let toast = record_poll_vote(&conn, "q-letters", &[0, 2], 1100).unwrap();
        assert!(toast.contains("B, Washington, D.C."), "{toast}");
        assert_eq!(
            crate::state::question_answer(&conn, "q-letters")
                .unwrap()
                .as_deref(),
            Some("B, Washington, D.C.")
        );
    }

    #[test]
    fn late_new_thread_confirmation_resolves_rebound_placeholder() {
        let conn = create_state_db_in_memory().unwrap();
        crate::state::register_bridge_turn(
            &conn,
            "turn-fast-1",
            "pending-fast-1",
            "/tmp/fast.log",
            Some(99),
            None,
            None,
            Some(99),
            None,
            None,
            1000,
        )
        .unwrap();
        // Hook rebinds BEFORE confirmation message finishes sending
        assert!(
            crate::state::rebind_bridge_turn_thread_id(&conn, "turn-fast-1", "real-uuid-777")
                .unwrap()
        );
        // Even if an older caller inserts a route with `pending-fast-1`, it
        // transparently resolves to `real-uuid-777`.
        insert_telegram_message_route(
            &conn,
            "chat-7",
            555,
            "pending-fast-1",
            "telegram_new_thread:pending-fast-1",
            1050,
        )
        .unwrap();
        assert_eq!(
            crate::state::lookup_telegram_message_route(&conn, "chat-7", 555)
                .unwrap()
                .as_deref(),
            Some("real-uuid-777")
        );
    }

    #[test]
    fn checkbox_toggle_is_idempotent_across_redelivered_callback_query() {
        let conn = create_state_db_in_memory().unwrap();
        crate::state::create_pending_question(
            &conn,
            "q-cb-idem",
            "conv-cb",
            "Pick",
            &["One".into(), "Two".into()],
            true,
            1000,
            60_000,
        )
        .unwrap();
        let _ = crate::approvals::checkbox_buttons(
            &conn,
            "chat-cb",
            "conv-cb",
            "q-cb-idem",
            &["One".into(), "Two".into()],
            1000,
        )
        .unwrap();
        let cb_id: String = conn
            .query_row(
                "SELECT callback_id FROM telegram_callback_routes
                 WHERE question_id = 'q-cb-idem' AND action = 'toggle_option'
                 ORDER BY rowid ASC LIMIT 1",
                [],
                |r| r.get(0),
            )
            .unwrap();
        let route = RoutedTelegramCallback {
            callback_query_id: "cq-same-123".into(),
            callback_id: cb_id.clone(),
            thread_id: "conv-cb".into(),
            action: TelegramCallbackAction::ToggleOption,
            approval_id: None,
            question_id: Some("q-cb-idem".into()),
            answer: Some("One".into()),
        };
        let first = toggle_checkbox(&conn, &route, 1100).unwrap();
        assert!(first["toast"].as_str().unwrap().contains("已勾选"));
        assert_eq!(
            crate::state::checked_options(&conn, "q-cb-idem").unwrap(),
            vec![0]
        );

        // Redelivery of the exact same callback_query_id must NOT untick index 0!
        let replay = toggle_checkbox(&conn, &route, 1105).unwrap();
        assert!(replay["toast"].as_str().unwrap().contains("已勾选"));
        assert_eq!(
            crate::state::checked_options(&conn, "q-cb-idem").unwrap(),
            vec![0]
        );

        // A distinct new tap with a new callback_query_id unticks normally
        let second_tap = RoutedTelegramCallback {
            callback_query_id: "cq-new-456".into(),
            ..route
        };
        let second = toggle_checkbox(&conn, &second_tap, 1200).unwrap();
        assert!(second["toast"].as_str().unwrap().contains("已取消"));
        assert!(crate::state::checked_options(&conn, "q-cb-idem")
            .unwrap()
            .is_empty());
    }

    #[test]
    fn settled_approvals_collapse_buttons_across_decisions_reoffers_and_overnight_expiry() {
        let _guard = crate::state::test_env_lock();
        let conn = create_state_db_in_memory().unwrap();
        let tg = TelegramConfig {
            bot_token: "123:tok".into(),
            chat_id: "chat-9".into(),
            allowed_user_id: Some("42".into()),
        };
        let base = 1_800_000_000_000u64;

        // 1. `allow` on a single message: tapped route is marked used, and the
        //    collapsed single pill rides on an unused sibling route so a later
        //    tap gets "这条请求已经处理过了。" rather than "这个按钮已经处理过了。".
        crate::state::create_pending_approval(
            &conn,
            "ap-allow",
            "conv-1",
            "run_command",
            "run_command: ls",
            true,
            base,
            base + 600_000,
        )
        .unwrap();
        crate::approvals::approval_answer_buttons(&conn, "chat-9", "conv-1", "ap-allow", base)
            .unwrap();
        conn.execute(
            "UPDATE telegram_callback_routes SET message_id = 183 WHERE approval_id = 'ap-allow'",
            [],
        )
        .unwrap();
        let used_allow: String = conn
            .query_row(
                "SELECT callback_id FROM telegram_callback_routes
                 WHERE approval_id = 'ap-allow' AND action = 'approve'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        mark_telegram_callback_route_used(&conn, &used_allow, base + 1_000).unwrap();
        assert_eq!(
            crate::state::record_approval_decision(&conn, "ap-allow", "allow", base + 1_000)
                .unwrap(),
            ApprovalAnswer::Recorded
        );

        // 2. `allow_session` on an approval that also had a `/threads` re-offer
        //    card (messages 185 and 189): BOTH cards must collapse.
        crate::state::create_pending_approval(
            &conn,
            "ap-session",
            "conv-1",
            "run_command",
            "run_command: python3",
            true,
            base + 2_000,
            base + 600_000,
        )
        .unwrap();
        crate::approvals::approval_answer_buttons(
            &conn,
            "chat-9",
            "conv-1",
            "ap-session",
            base + 2_000,
        )
        .unwrap();
        conn.execute(
            "UPDATE telegram_callback_routes SET message_id = 185 WHERE approval_id = 'ap-session'",
            [],
        )
        .unwrap();
        crate::approvals::approval_answer_buttons(
            &conn,
            "chat-9",
            "conv-1",
            "ap-session",
            base + 3_000,
        )
        .unwrap();
        conn.execute(
            "UPDATE telegram_callback_routes SET message_id = 189
             WHERE approval_id = 'ap-session' AND message_id IS NULL",
            [],
        )
        .unwrap();
        assert_eq!(
            crate::state::record_approval_decision(
                &conn,
                "ap-session",
                "allow_session",
                base + 4_000
            )
            .unwrap(),
            ApprovalAnswer::Recorded
        );

        // 3. `deny`
        crate::state::create_pending_approval(
            &conn,
            "ap-deny",
            "conv-1",
            "write_file",
            "write_file: x",
            true,
            base + 5_000,
            base + 600_000,
        )
        .unwrap();
        crate::approvals::approval_answer_buttons(
            &conn,
            "chat-9",
            "conv-1",
            "ap-deny",
            base + 5_000,
        )
        .unwrap();
        conn.execute(
            "UPDATE telegram_callback_routes SET message_id = 190 WHERE approval_id = 'ap-deny'",
            [],
        )
        .unwrap();
        crate::state::record_approval_decision(&conn, "ap-deny", "deny", base + 6_000).unwrap();

        // 4. A 24h overnight approval created 24h + 1s before the sweep whose
        //    24h deadline just passed 1s ago: must still be closed!
        let overnight_created = base + 10_000;
        let overnight_expires = overnight_created + 86_400_000;
        let sweep_now = overnight_created + 86_401_000;
        crate::state::create_pending_approval(
            &conn,
            "ap-overnight",
            "conv-1",
            "run_command",
            "run_command: overnight",
            true,
            overnight_created,
            overnight_expires,
        )
        .unwrap();
        crate::approvals::approval_answer_buttons(
            &conn,
            "chat-9",
            "conv-1",
            "ap-overnight",
            overnight_created,
        )
        .unwrap();
        conn.execute(
            "UPDATE telegram_callback_routes SET message_id = 191 WHERE approval_id = 'ap-overnight'",
            [],
        )
        .unwrap();

        // 5. An open approval with `expires_at == 0` (no deadline) must NOT be
        //    mistaken for expired.
        crate::state::create_pending_approval(
            &conn,
            "ap-no-deadline",
            "conv-2",
            "run_command",
            "run_command: open",
            false,
            sweep_now - 1_000,
            0,
        )
        .unwrap();
        crate::approvals::approval_answer_buttons(
            &conn,
            "chat-9",
            "conv-2",
            "ap-no-deadline",
            sweep_now - 1_000,
        )
        .unwrap();
        conn.execute(
            "UPDATE telegram_callback_routes SET message_id = 192 WHERE approval_id = 'ap-no-deadline'",
            [],
        )
        .unwrap();

        let _probe = self::api::outbound_probe::arm_acting(|| {});
        let closed =
            finalize_settled_question_messages(&conn, &tg, sweep_now, Duration::from_secs(1))
                .unwrap();
        assert_eq!(
            closed, 4,
            "4 settled approvals must close; open no-deadline stays open"
        );

        let sent = self::api::outbound_probe::sent();
        let edits: Vec<(i64, String, String)> = sent
            .iter()
            .filter(|(m, _)| m == "editMessageReplyMarkup")
            .map(|(_, p)| {
                (
                    p["message_id"].as_i64().unwrap(),
                    p["reply_markup"]["inline_keyboard"][0][0]["text"]
                        .as_str()
                        .unwrap()
                        .to_string(),
                    p["reply_markup"]["inline_keyboard"][0][0]["callback_data"]
                        .as_str()
                        .unwrap()
                        .to_string(),
                )
            })
            .collect();
        assert_eq!(edits.len(), 5, "{edits:?}");
        assert_eq!(edits[0].0, 183);
        assert_eq!(edits[0].1, "✅ 已允许");
        assert_ne!(
            edits[0].2,
            format!("claude:{used_allow}"),
            "collapsed status pill must ride on an unused sibling route"
        );
        // Tapping the collapsed pill on 183 TWICE through the full update
        // batch dispatcher reports "这条请求已经处理过了。" both times (Sol r1 #1).
        let cfg = DaemonConfig {
            version: 1,
            bridge_command: "tinyatb".into(),
            events: "thread_waiting,thread_completed".into(),
            telegram: Some(tg.clone()),
            agy: Some(crate::config::AgyConfig::default()),
            projects: vec![],
        };
        let bot_id = telegram_bot_id(&tg.bot_token);
        let offset_key = format!("telegram_offset:{bot_id}");
        let _ = test_callback_acks::take();
        for (uid, qid) in [(9001i64, "cq-pill-1"), (9002, "cq-pill-2")] {
            let upd = json!([{
                "update_id": uid,
                "callback_query": {
                    "id": qid,
                    "from": { "id": 42 },
                    "message": { "message_id": 183, "chat": { "id": "chat-9" } },
                    "data": edits[0].2
                }
            }]);
            process_telegram_update_batch(
                &conn,
                &cfg,
                &tg,
                &bot_id,
                &offset_key,
                upd.as_array().unwrap(),
                sweep_now + 100 + uid as u64,
                Duration::from_secs(1),
                None,
                None,
            )
            .unwrap();
        }
        let acks = test_callback_acks::take();
        assert_eq!(
            acks,
            vec![
                ("cq-pill-1".into(), "这条请求已经处理过了。".into()),
                ("cq-pill-2".into(), "这条请求已经处理过了。".into()),
            ]
        );

        assert_eq!(edits[1].0, 185);
        assert_eq!(edits[1].1, "🔁 已允许（本会话不再询问）");
        assert_eq!(edits[2].0, 189);
        assert_eq!(edits[2].1, "🔁 已允许（本会话不再询问）");
        assert_eq!(edits[3].0, 190);
        assert_eq!(edits[3].1, "❌ 已拒绝");
        assert_eq!(edits[4].0, 191);
        assert_eq!(edits[4].1, "⌛ 手机答复窗口已关闭");
        assert!(!crate::state::approval_finalized(&conn, "ap-no-deadline").unwrap());

        // Second sweep is a no-op.
        assert_eq!(
            finalize_settled_question_messages(&conn, &tg, sweep_now + 500, Duration::from_secs(1))
                .unwrap(),
            0
        );
    }

    #[test]
    fn approval_close_transient_failure_backs_off_and_resumes_per_message() {
        let _guard = crate::state::test_env_lock();
        let conn = create_state_db_in_memory().unwrap();
        let tg = TelegramConfig {
            bot_token: "123:tok".into(),
            chat_id: "chat-9".into(),
            allowed_user_id: Some("42".into()),
        };
        let base = 1_800_000_000_000u64;
        crate::state::create_pending_approval(
            &conn,
            "ap-retry",
            "conv-r",
            "run_command",
            "run_command: echo",
            true,
            base,
            base + 600_000,
        )
        .unwrap();
        crate::approvals::approval_answer_buttons(&conn, "chat-9", "conv-r", "ap-retry", base)
            .unwrap();
        conn.execute(
            "UPDATE telegram_callback_routes SET message_id = 201 WHERE approval_id = 'ap-retry'",
            [],
        )
        .unwrap();
        crate::approvals::approval_answer_buttons(
            &conn,
            "chat-9",
            "conv-r",
            "ap-retry",
            base + 500,
        )
        .unwrap();
        conn.execute(
            "UPDATE telegram_callback_routes SET message_id = 202
             WHERE approval_id = 'ap-retry' AND message_id IS NULL",
            [],
        )
        .unwrap();
        // Message 201 already closed on an earlier wake; 202 hits a transient error.
        let bot_id = telegram_bot_id(&tg.bot_token);
        crate::state::mark_question_message_closed(
            &conn,
            201,
            &crate::state::approval_keyboard_close_kind(&bot_id, "chat-9"),
            base + 600,
        )
        .unwrap();
        crate::state::record_approval_decision(&conn, "ap-retry", "allow", base + 1_000).unwrap();

        {
            let _down = self::api::outbound_probe::arm_failing();
            assert_eq!(
                finalize_settled_question_messages(
                    &conn,
                    &tg,
                    base + 2_000,
                    Duration::from_secs(1)
                )
                .unwrap(),
                0
            );
        }
        assert!(!crate::state::approval_finalized(&conn, "ap-retry").unwrap());

        let _up = self::api::outbound_probe::arm_acting(|| {});
        assert_eq!(
            finalize_settled_question_messages(&conn, &tg, base + 3_000, Duration::from_secs(1))
                .unwrap(),
            0,
            "backoff window must suppress immediate retry"
        );
        assert_eq!(
            finalize_settled_question_messages(
                &conn,
                &tg,
                base + 2_000 + crate::state::FINALIZE_RETRY_MS,
                Duration::from_secs(1)
            )
            .unwrap(),
            1
        );
        assert!(crate::state::approval_finalized(&conn, "ap-retry").unwrap());
        let sent = self::api::outbound_probe::sent();
        assert_eq!(sent.len(), 1, "only message 202 should be edited: {sent:?}");
        assert_eq!(sent[0].1["message_id"], 202);
    }

    #[test]
    fn approval_close_handles_chat_switch_and_duplicate_or_lost_response_cards() {
        let _guard = crate::state::test_env_lock();
        let conn = create_state_db_in_memory().unwrap();
        let base = 1_800_000_000_000u64;

        let tg = TelegramConfig {
            bot_token: "123:tok".into(),
            chat_id: "new-chat".into(),
            allowed_user_id: Some("42".into()),
        };
        let bot_id = telegram_bot_id(&tg.bot_token);

        // Foreign bot card on the SAME private `new-chat` must never be edited
        // by `tg`'s token!
        crate::state::create_pending_approval(
            &conn,
            "ap-foreign-bot",
            "conv-s",
            "run_command",
            "run_command: oldbot",
            true,
            base,
            base + 600_000,
        )
        .unwrap();
        let fb_btns = crate::approvals::approval_answer_buttons(
            &conn,
            "new-chat",
            "conv-s",
            "ap-foreign-bot",
            base,
        )
        .unwrap();
        for b in &fb_btns {
            update_telegram_callback_message_id(
                &conn,
                b["callbackId"].as_str().unwrap(),
                "old-bot-id",
                "new-chat",
                77,
                base + 50,
            )
            .unwrap();
        }
        crate::state::record_approval_decision(&conn, "ap-foreign-bot", "allow", base + 60)
            .unwrap();

        // Old chat and old bot already closed message_id 50.
        crate::state::mark_question_message_closed(&conn, 50, "keyboard", base).unwrap();
        crate::state::mark_question_message_closed(
            &conn,
            50,
            &crate::state::approval_keyboard_close_kind(&bot_id, "old-chat"),
            base,
        )
        .unwrap();
        crate::state::mark_question_message_closed(
            &conn,
            50,
            &crate::state::approval_keyboard_close_kind("old-bot-id", "new-chat"),
            base,
        )
        .unwrap();

        // Pre-queued approval created under `old-chat`, delivered after
        // switching to `new-chat` onto 50 and retried onto 51, with all 3
        // routes pre-spent (upgrade edge case).
        crate::state::create_pending_approval(
            &conn,
            "ap-switch",
            "conv-s",
            "run_command",
            "run_command: ls",
            true,
            base,
            base + 600_000,
        )
        .unwrap();
        let btns = crate::approvals::approval_answer_buttons(
            &conn,
            "old-chat",
            "conv-s",
            "ap-switch",
            base,
        )
        .unwrap();
        let cbs: Vec<String> = btns
            .iter()
            .map(|b| b["callbackId"].as_str().unwrap().to_string())
            .collect();
        for cb in &cbs {
            update_telegram_callback_message_id(&conn, cb, &bot_id, "new-chat", 50, base + 100)
                .unwrap();
        }
        for cb in &cbs {
            update_telegram_callback_message_id(&conn, cb, &bot_id, "new-chat", 51, base + 200)
                .unwrap();
            mark_telegram_callback_route_used(&conn, cb, base + 250).unwrap();
        }
        crate::state::record_approval_decision(&conn, "ap-switch", "allow", base + 300).unwrap();

        // Lost send-response card created >48h earlier and tapped now!
        let two_days_ms = 48 * 60 * 60 * 1000u64;
        crate::state::create_pending_approval(
            &conn,
            "ap-lost-resp",
            "conv-s",
            "run_command",
            "run_command: date",
            true,
            base - two_days_ms,
            base - two_days_ms + 600_000,
        )
        .unwrap();
        crate::state::record_approval_decision(
            &conn,
            "ap-lost-resp",
            "allow",
            base - two_days_ms + 1_000,
        )
        .unwrap();
        let lost_btns = crate::approvals::approval_answer_buttons(
            &conn,
            "new-chat",
            "conv-s",
            "ap-lost-resp",
            base - two_days_ms,
        )
        .unwrap();
        let lost_approve_cb = lost_btns[0]["callbackId"].as_str().unwrap();

        let cfg = DaemonConfig {
            version: 1,
            bridge_command: "tinyatb".into(),
            events: "thread_waiting,thread_completed".into(),
            telegram: Some(tg.clone()),
            agy: Some(crate::config::AgyConfig::default()),
            projects: vec![],
        };
        let offset_key = format!("telegram_offset:{bot_id}");
        let tap = json!([{
            "update_id": 9100,
            "callback_query": {
                "id": "cq-lost-60",
                "from": { "id": 42 },
                "message": { "message_id": 60, "chat": { "id": "new-chat" } },
                "data": format!("claude:{lost_approve_cb}")
            }
        }]);
        process_telegram_update_batch(
            &conn,
            &cfg,
            &tg,
            &bot_id,
            &offset_key,
            tap.as_array().unwrap(),
            base + 500,
            Duration::from_secs(1),
            None,
            None,
        )
        .unwrap();

        // Chat A -> B -> A ping-pong: card 81 in `old-chat` and re-offer 82 in
        // `new-chat`, finalized in `new-chat`, then switched back to `old-chat`.
        crate::state::create_pending_approval(
            &conn,
            "ap-ab",
            "conv-s",
            "run_command",
            "run_command: pwd",
            true,
            base + 450,
            base + 600_000,
        )
        .unwrap();
        let ab1 = crate::approvals::approval_answer_buttons(
            &conn,
            "old-chat",
            "conv-s",
            "ap-ab",
            base + 450,
        )
        .unwrap();
        for b in &ab1 {
            update_telegram_callback_message_id(
                &conn,
                b["callbackId"].as_str().unwrap(),
                &bot_id,
                "old-chat",
                81,
                base + 460,
            )
            .unwrap();
        }
        let ab2 = crate::approvals::approval_answer_buttons(
            &conn,
            "new-chat",
            "conv-s",
            "ap-ab",
            base + 470,
        )
        .unwrap();
        for b in &ab2 {
            update_telegram_callback_message_id(
                &conn,
                b["callbackId"].as_str().unwrap(),
                &bot_id,
                "new-chat",
                82,
                base + 480,
            )
            .unwrap();
        }
        crate::state::record_approval_decision(&conn, "ap-ab", "allow", base + 490).unwrap();

        let _probe = self::api::outbound_probe::arm_acting(|| {});
        let closed =
            finalize_settled_question_messages(&conn, &tg, base + 600, Duration::from_secs(1))
                .unwrap();
        assert_eq!(closed, 3);
        let sent_edits: Vec<(i64, String)> = self::api::outbound_probe::sent()
            .iter()
            .filter(|(m, _)| m == "editMessageReplyMarkup")
            .map(|(_, p)| {
                (
                    p["message_id"].as_i64().unwrap(),
                    p["reply_markup"]["inline_keyboard"][0][0]["callback_data"]
                        .as_str()
                        .unwrap()
                        .to_string(),
                )
            })
            .collect();
        let edited_ids: Vec<i64> = sent_edits.iter().map(|(id, _)| *id).collect();
        assert_eq!(
            edited_ids,
            vec![60, 50, 51, 82],
            "foreign bot 77 untouched; new-chat cards 60, 50, 51, 82 closed"
        );

        // Verify unspent status pill on 50 answers "这条请求已经处理过了。"
        let _ = test_callback_acks::take();
        let pill_tap = json!([{
            "update_id": 9101,
            "callback_query": {
                "id": "cq-unspent-50",
                "from": { "id": 42 },
                "message": { "message_id": 50, "chat": { "id": "new-chat" } },
                "data": sent_edits[1].1
            }
        }]);
        process_telegram_update_batch(
            &conn,
            &cfg,
            &tg,
            &bot_id,
            &offset_key,
            pill_tap.as_array().unwrap(),
            base + 700,
            Duration::from_secs(1),
            None,
            None,
        )
        .unwrap();
        assert_eq!(
            test_callback_acks::take(),
            vec![("cq-unspent-50".into(), "这条请求已经处理过了。".into())]
        );

        // Switch back to `old-chat`: card 81 must now re-open and close!
        let tg_old = TelegramConfig {
            chat_id: "old-chat".into(),
            ..tg
        };
        let closed_back =
            finalize_settled_question_messages(&conn, &tg_old, base + 800, Duration::from_secs(1))
                .unwrap();
        assert_eq!(closed_back, 1);
        let back_ids: Vec<i64> = self::api::outbound_probe::sent()
            .iter()
            .filter(|(m, _)| m == "editMessageReplyMarkup")
            .map(|(_, p)| p["message_id"].as_i64().unwrap())
            .collect();
        assert_eq!(back_ids, vec![60, 50, 51, 82, 81]);
    }

    #[test]
    fn settled_question_label_prefixes_option_letter_for_long_unique_answers() {
        let long_a = "先在 .166 机器上启动现役 v2a_s44k 模型跑排位，暂不打搜索补丁".to_string();
        let long_b =
            "先在 .166 机器上启动现役 v2a_s44k 模型跑排位，同时后台打搜索补丁并蒸馏".to_string();
        let settled_long = crate::state::SettledQuestion {
            question_id: "ql".into(),
            answer: Some(long_b.clone()),
            options: vec![long_a.clone(), long_b.clone()],
            multi_select: false,
            pc_won: false,
            expired: false,
            poll_message_id: None,
            keyboards: vec![],
        };
        let label = settled_question_label(&settled_long);
        assert!(
            label.starts_with("✅ 已作答：B. 先在 .166 机器上启动现役"),
            "long settled answer must lead with its option letter: {label}"
        );
        assert!(label.ends_with('…'), "{label}");

        // Answering a held single-select question via letter reply `"B"` must
        // resolve `"B"` against `options` and show the same `B. <prefix>…` pill.
        let settled_letter = crate::state::SettledQuestion {
            answer: Some("B".into()),
            ..settled_long.clone()
        };
        assert_eq!(settled_question_label(&settled_letter), label);

        // Multi-select joined answers (`"foo, bar"`) must NEVER be mislabeled
        // as a single option `C.` even if Option C literally equals `"foo, bar"`.
        let combined = "选项甲内容较长超过八个字, 选项乙内容较长超过八个字".to_string();
        let settled_multi = crate::state::SettledQuestion {
            question_id: "qm".into(),
            answer: Some(combined.clone()),
            options: vec![
                "选项甲内容较长超过八个字".into(),
                "选项乙内容较长超过八个字".into(),
                combined.clone(),
            ],
            multi_select: true,
            pc_won: false,
            expired: false,
            poll_message_id: None,
            keyboards: vec![],
        };
        assert_eq!(
            settled_question_label(&settled_multi),
            format!("✅ 已作答：{combined}")
        );

        let settled_short = crate::state::SettledQuestion {
            question_id: "qs".into(),
            answer: Some("乙".into()),
            options: vec!["甲".into(), "乙".into()],
            multi_select: false,
            pc_won: false,
            expired: false,
            poll_message_id: None,
            keyboards: vec![],
        };
        assert_eq!(settled_question_label(&settled_short), "✅ 已作答：乙");

        // Over-4096-char plain text notices (e.g. receipts echoing several huge
        // options) must split across Telegram messages rather than fail with 400.
        let _probe = self::api::outbound_probe::arm_acting(|| {});
        let tg = TelegramConfig {
            bot_token: "123:tok".into(),
            chat_id: "456".into(),
            allowed_user_id: None,
        };
        let huge_receipt = format!("已作答：{}", "长选项".repeat(2_000));
        telegram_send_text(&tg, &huge_receipt, Duration::from_secs(1)).unwrap();
        let calls = self::api::outbound_probe::sent();
        assert_eq!(calls.len(), 2, "6000+ char text must split into 2 chunks");
        for (method, payload) in &calls {
            assert_eq!(method, "sendMessage");
            assert!(payload["text"].as_str().unwrap().chars().count() <= 4096);
        }

        // Over-200-char callback query toasts must clip cleanly to Telegram's
        // 200-char `answerCallbackQuery` ceiling while preserving both leading
        // option prefix and trailing batch/retry instructions.
        self::api::telegram_answer_callback_query(
            &tg,
            "cb-long",
            &format!("已暂存：{}（已答 1/2 题）", "超长按钮选项".repeat(60)),
            Duration::from_secs(1),
        )
        .unwrap();
        let all_calls = self::api::outbound_probe::sent();
        let (cb_method, cb_payload) = all_calls.last().expect("callback query call");
        assert_eq!(cb_method, "answerCallbackQuery");
        let toast_sent = cb_payload["text"].as_str().unwrap();
        assert_eq!(toast_sent.chars().count(), 200);
        assert!(
            toast_sent.starts_with("已暂存：超长按钮选项"),
            "{toast_sent}"
        );
        assert!(toast_sent.ends_with("（已答 1/2 题）"), "{toast_sent}");
    }
}
