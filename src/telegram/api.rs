use anyhow::{anyhow, bail, Context, Result};
use serde_json::{json, Value};
use std::time::Duration;

use crate::config::TelegramConfig;

/// One shared HTTP agent per 250ms-rounded timeout bucket so repeat calls to
/// `api.telegram.org` reuse the TLS connection pool without unbounded growth.
fn shared_agent(timeout: Duration) -> ureq::Agent {
    use std::collections::HashMap;
    use std::sync::Mutex;
    static AGENTS: Mutex<Option<HashMap<u128, ureq::Agent>>> = Mutex::new(None);
    let step = 250u128;
    let rounded = timeout.as_millis().div_ceil(step).max(1) * step;
    let timeout = Duration::from_millis(u64::try_from(rounded).unwrap_or(u64::MAX));
    let mut agents = AGENTS.lock().expect("agent cache lock");
    let agents = agents.get_or_insert_with(HashMap::new);
    agents
        .entry(rounded)
        .or_insert_with(|| {
            ureq::Agent::config_builder()
                .timeout_global(Some(timeout))
                .build()
                .new_agent()
        })
        .clone()
}

#[cfg(test)]
#[allow(dead_code)]
pub(crate) mod outbound_probe {
    use serde_json::{json, Value};

    type During = Box<dyn Fn()>;

    thread_local! {
        static SENT: std::cell::RefCell<Option<Vec<(String, Value)>>> =
            const { std::cell::RefCell::new(None) };
        static DURING: std::cell::RefCell<Option<During>> = const { std::cell::RefCell::new(None) };
    }

    pub(crate) struct Armed;

    impl Drop for Armed {
        fn drop(&mut self) {
            SENT.with(|sent| *sent.borrow_mut() = None);
            DURING.with(|during| *during.borrow_mut() = None);
        }
    }

    pub(crate) fn arm_failing() -> Armed {
        SENT.with(|sent| *sent.borrow_mut() = Some(Vec::new()));
        DURING.with(|during| *during.borrow_mut() = None);
        Armed
    }

    pub(crate) fn arm_acting(action: impl Fn() + 'static) -> Armed {
        SENT.with(|sent| *sent.borrow_mut() = Some(Vec::new()));
        DURING.with(|during| *during.borrow_mut() = Some(Box::new(action)));
        Armed
    }

    pub(crate) fn sent() -> Vec<(String, Value)> {
        SENT.with(|sent| sent.borrow().clone().unwrap_or_default())
    }

    pub(crate) fn observe(method: &str, payload: &Value) -> Option<super::Result<Value>> {
        SENT.with(|sent| {
            let mut sent = sent.borrow_mut();
            let log = sent.as_mut()?;
            log.push((method.to_string(), payload.clone()));
            let calls = log.len();
            drop(sent);
            let acting = DURING.with(|during| {
                if let Some(action) = during.borrow().as_ref() {
                    action();
                    true
                } else {
                    false
                }
            });
            if acting {
                return Some(Ok(json!({
                    "ok": true,
                    "result": {
                        "message_id": calls,
                        "poll": { "id": format!("poll-{calls}") }
                    }
                })));
            }
            Some(Err(anyhow::anyhow!(
                "Telegram API {method} request failed: probe armed to fail"
            )))
        })
    }
}

pub(crate) fn telegram_api_post(
    bot_token: &str,
    method: &str,
    payload: &Value,
    timeout: Duration,
) -> Result<Value> {
    #[cfg(test)]
    if let Some(canned) = outbound_probe::observe(method, payload) {
        return canned;
    }
    let agent = shared_agent(timeout);
    let url = format!(
        "https://api.telegram.org/bot{}/{}",
        bot_token.trim(),
        method.trim()
    );
    let mut response = agent
        .post(&url)
        .send_json(payload.clone())
        .map_err(|error| {
            anyhow!(
                "Telegram API {method} request failed: {}",
                crate::redact_secret_text(&error.to_string(), bot_token)
            )
        })?;
    let value: Value = response
        .body_mut()
        .read_json()
        .with_context(|| format!("Telegram API {method} returned invalid JSON"))?;
    if value.get("ok").and_then(Value::as_bool) != Some(true) {
        bail!("Telegram API {method} returned error: {value}");
    }
    Ok(value)
}

pub(crate) fn telegram_delete_webhook(bot_token: &str, timeout: Duration) -> Result<Value> {
    telegram_api_post(
        bot_token,
        "deleteWebhook",
        &json!({ "drop_pending_updates": false }),
        timeout,
    )
}

pub(crate) fn telegram_get_me(bot_token: &str, timeout: Duration) -> Result<Value> {
    telegram_api_post(bot_token, "getMe", &json!({}), timeout)
}

pub(crate) fn telegram_get_updates(
    bot_token: &str,
    offset: Option<i64>,
    timeout_seconds: u64,
    timeout: Duration,
) -> Result<Value> {
    let mut body = serde_json::Map::new();
    if let Some(offset) = offset {
        body.insert("offset".to_string(), json!(offset));
    }
    body.insert("timeout".to_string(), json!(timeout_seconds));
    body.insert(
        "allowed_updates".to_string(),
        json!(["message", "callback_query", "poll_answer"]),
    );
    telegram_api_post(bot_token, "getUpdates", &Value::Object(body), timeout)
}

pub(crate) fn telegram_send_message(
    telegram: &TelegramConfig,
    payload: &Value,
    timeout: Duration,
) -> Result<Value> {
    telegram_api_post(&telegram.bot_token, "sendMessage", payload, timeout)
}

pub(crate) fn telegram_send_text(
    telegram: &TelegramConfig,
    text: &str,
    timeout: Duration,
) -> Result<Value> {
    let chunks =
        super::render::split_telegram_text(text, super::render::TELEGRAM_MESSAGE_CHAR_LIMIT);
    let mut last = Value::Null;
    for chunk in chunks {
        last = telegram_send_message(
            telegram,
            &json!({
                "chat_id": telegram.chat_id,
                "text": chunk,
                "disable_web_page_preview": true
            }),
            timeout,
        )?;
    }
    Ok(last)
}

pub(crate) fn telegram_send_text_message_id(
    telegram: &TelegramConfig,
    text: &str,
    timeout: Duration,
) -> Result<i64> {
    telegram_send_text(telegram, text, timeout)?
        .pointer("/result/message_id")
        .and_then(Value::as_i64)
        .context("Telegram sendMessage response missing result.message_id")
}

#[cfg(not(test))]
pub(crate) fn telegram_send_chat_action(
    telegram: &TelegramConfig,
    action: &str,
    timeout: Duration,
) -> Result<Value> {
    telegram_api_post(
        &telegram.bot_token,
        "sendChatAction",
        &json!({
            "chat_id": telegram.chat_id,
            "action": action
        }),
        timeout,
    )
}

#[cfg(test)]
pub(crate) fn telegram_send_chat_action(
    telegram: &TelegramConfig,
    action: &str,
    _timeout: Duration,
) -> Result<Value> {
    Ok(json!({
        "ok": true,
        "result": true,
        "chat_id": telegram.chat_id,
        "action": action
    }))
}

pub(crate) fn telegram_bot_commands() -> Vec<Value> {
    vec![
        json!({ "command": "away", "description": "Start remote Antigravity (agy) mode" }),
        json!({ "command": "back", "description": "Stop remote Antigravity (agy) mode" }),
        json!({ "command": "threads", "description": "Show recent Antigravity conversations" }),
        json!({ "command": "stop", "description": "Stop ALL running headless turns (or one by id)" }),
        json!({ "command": "new", "description": "Start a new Antigravity conversation" }),
        json!({ "command": "project", "description": "Show or switch the current project" }),
        json!({ "command": "status", "description": "Show remote Antigravity status" }),
        json!({ "command": "start", "description": "Pair and show remote control help" }),
        json!({ "command": "repair", "description": "Reinstall hooks and check agy binary" }),
        json!({ "command": "help", "description": "Show Telegram remote control commands" }),
    ]
}

pub(crate) fn telegram_set_my_commands(
    telegram: &TelegramConfig,
    timeout: Duration,
) -> Result<Value> {
    telegram_api_post(
        &telegram.bot_token,
        "setMyCommands",
        &json!({ "commands": telegram_bot_commands() }),
        timeout,
    )
}

/// Telegram caps `answerCallbackQuery.text` at 200 characters; middle-clipping
/// keeps both the leading action/option prefix and any trailing batch status or
/// retry instruction (e.g. `（已答 1/2 题）` / `再点一次可触发提交`).
pub(super) const TELEGRAM_CALLBACK_TOAST_CHAR_LIMIT: usize = 200;

fn clip_callback_toast(text: &str) -> String {
    let total = text.chars().count();
    if total <= TELEGRAM_CALLBACK_TOAST_CHAR_LIMIT {
        return text.to_string();
    }
    const HEAD: usize = 110;
    const TAIL: usize = TELEGRAM_CALLBACK_TOAST_CHAR_LIMIT - HEAD - 1;
    let head: String = text.chars().take(HEAD).collect();
    let tail: String = text.chars().skip(total - TAIL).collect();
    format!("{head}…{tail}")
}

#[cfg_attr(test, allow(dead_code))]
pub(crate) fn telegram_answer_callback_query(
    telegram: &TelegramConfig,
    callback_query_id: &str,
    text: &str,
    timeout: Duration,
) -> Result<Value> {
    let clipped = clip_callback_toast(text);
    telegram_api_post(
        &telegram.bot_token,
        "answerCallbackQuery",
        &json!({
            "callback_query_id": callback_query_id,
            "text": clipped,
            "show_alert": false
        }),
        timeout,
    )
}

pub(crate) fn telegram_updates_array(updates: &Value) -> Result<&[Value]> {
    updates
        .get("result")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .context("Telegram getUpdates response did not contain result array")
}

pub(crate) fn telegram_chat_id(message: &Value) -> Option<String> {
    message
        .get("chat")
        .and_then(|chat| chat.get("id"))
        .and_then(|value| {
            value
                .as_i64()
                .map(|id| id.to_string())
                .or_else(|| value.as_str().map(str::to_string))
        })
}

pub(crate) fn telegram_from_user_id(message: &Value) -> Option<String> {
    message
        .get("from")
        .and_then(|from| from.get("id"))
        .and_then(|value| {
            value
                .as_i64()
                .map(|id| id.to_string())
                .or_else(|| value.as_str().map(str::to_string))
        })
}

pub(crate) fn telegram_message_id(message: &Value) -> Option<i64> {
    message.get("message_id").and_then(Value::as_i64)
}

pub(crate) fn telegram_bot_id(bot_token: &str) -> String {
    crate::sha256_hex(bot_token.as_bytes())[..16].to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn telegram_bot_commands_are_registered_for_core_remote_actions() {
        let commands = telegram_bot_commands();
        let names = commands
            .iter()
            .filter_map(|command| command.get("command").and_then(Value::as_str))
            .collect::<Vec<_>>();

        assert_eq!(&names[..3], &["away", "back", "threads"]);
        assert_eq!(
            names,
            vec![
                "away", "back", "threads", "stop", "new", "project", "status", "start", "repair",
                "help",
            ]
        );
        for command in commands {
            assert!(command["command"].as_str().unwrap().len() <= 32);
            assert!(!command["description"].as_str().unwrap().trim().is_empty());
        }
    }
}
