use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::env;
use std::fs;
use std::path::PathBuf;

use crate::state_dir_path;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub(crate) struct DaemonConfig {
    pub(crate) version: u32,
    pub(crate) bridge_command: String,
    pub(crate) events: String,
    #[serde(default)]
    pub(crate) telegram: Option<TelegramConfig>,
    #[serde(default, alias = "claude")]
    pub(crate) agy: Option<AgyConfig>,
    #[serde(default)]
    pub(crate) projects: Vec<RegisteredProject>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AgyConfig {
    /// Execution mode passed to headless `agy -p` turns started from Telegram:
    /// `dangerouslySkipPermissions` (default, paired with `headlessApprovalTools`
    /// so mutating tools are approved via Telegram), `auto`, `accept-edits`,
    /// `plan`, or `default`.
    #[serde(default = "default_execution_mode", alias = "permissionMode")]
    pub(crate) execution_mode: String,
    /// Optional `--model` override for headless turns (None uses `agy`'s
    /// configured default model).
    #[serde(default)]
    pub(crate) model: Option<String>,
    #[serde(default = "default_session_scan_limit")]
    pub(crate) session_scan_limit: u64,
    /// Optional list of tools that interactive sessions must confirm via
    /// Telegram while `/away` is enabled (`PreToolUse`). Empty (the default)
    /// disables the interactive `PreToolUse` approval gate so autonomous local
    /// sessions are not blocked on every call.
    #[serde(default)]
    pub(crate) approval_tools: Vec<String>,
    /// Tools that a headless turn (started by tinyATB for Telegram) must get
    /// approved via Telegram before running (`PreToolUse`). Empty list
    /// explicitly turns the headless gate off.
    #[serde(default = "default_headless_approval_tools")]
    pub(crate) headless_approval_tools: Vec<String>,
    /// Seconds an approval or held question waits before timing out (clamped
    /// `5..=86400`, default `300`). Interactive gates hand back to the TUI on
    /// timeout; headless turns deny on timeout (fail closed).
    #[serde(default = "default_approval_timeout_seconds")]
    pub(crate) approval_timeout_seconds: u64,
}

fn default_approval_timeout_seconds() -> u64 {
    300
}

pub(crate) fn default_headless_approval_tools() -> Vec<String> {
    [
        "run_command",
        "write_file",
        "edit_file",
        "send_command_input",
        "delete_file",
        "delete_directory",
        "edit_notebook",
        "execute_notebook",
    ]
    .into_iter()
    .map(str::to_string)
    .collect()
}

fn default_execution_mode() -> String {
    "dangerouslySkipPermissions".to_string()
}

fn default_session_scan_limit() -> u64 {
    50
}

impl Default for AgyConfig {
    fn default() -> Self {
        AgyConfig {
            execution_mode: default_execution_mode(),
            model: None,
            session_scan_limit: default_session_scan_limit(),
            approval_tools: Vec::new(),
            headless_approval_tools: default_headless_approval_tools(),
            approval_timeout_seconds: default_approval_timeout_seconds(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub(crate) struct TelegramConfig {
    pub(crate) bot_token: String,
    pub(crate) chat_id: String,
    #[serde(default)]
    pub(crate) allowed_user_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub(crate) struct RegisteredProject {
    pub(crate) id: String,
    pub(crate) label: String,
    pub(crate) cwd: String,
    #[serde(default)]
    pub(crate) aliases: Vec<String>,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct TelegramSetupOptions<'a> {
    pub(crate) bot_token: Option<&'a str>,
    pub(crate) chat_id: Option<&'a str>,
    pub(crate) allowed_user_id: Option<&'a str>,
    pub(crate) events: &'a str,
    pub(crate) bridge_command: &'a str,
    pub(crate) dry_run: bool,
    pub(crate) pair_timeout_ms: u64,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct SetupOptions<'a> {
    pub(crate) bot_token: Option<&'a str>,
    pub(crate) chat_id: Option<&'a str>,
    pub(crate) allowed_user_id: Option<&'a str>,
    pub(crate) events: &'a str,
    pub(crate) bridge_command: &'a str,
    pub(crate) daemon_label: &'a str,
    pub(crate) install_daemon: bool,
    pub(crate) start_daemon: bool,
    pub(crate) install_hooks: bool,
    pub(crate) dry_run: bool,
    pub(crate) pair_timeout_ms: u64,
}

pub(crate) fn daemon_config_path() -> Result<PathBuf> {
    Ok(state_dir_path()?.join("config.json"))
}

pub(crate) fn merged_daemon_config(
    existing: Option<&DaemonConfig>,
    bridge_command: &str,
    events: &str,
    telegram: TelegramConfig,
    agy: AgyConfig,
) -> DaemonConfig {
    DaemonConfig {
        version: 1,
        bridge_command: bridge_command.to_string(),
        events: events.to_string(),
        telegram: Some(telegram),
        agy: Some(agy),
        projects: existing
            .map(|config| config.projects.clone())
            .unwrap_or_default(),
    }
}

pub(crate) fn write_daemon_config(config: &DaemonConfig) -> Result<PathBuf> {
    let path = daemon_config_path()?;
    if let Some(parent) = path.parent() {
        let is_tinyctb = parent.file_name().and_then(|s| s.to_str()) == Some(".tinyctb")
            || parent.join(".tinyctb-dir").exists()
            || fs::read_to_string(&path)
                .ok()
                .and_then(|raw| serde_json::from_str::<serde_json::Value>(&raw).ok())
                .is_some_and(|v| v.get("claude").is_some() && v.get("agy").is_none());
        if is_tinyctb {
            bail!(
                "refusing to write tinyATB config into tinyCTB state directory {}",
                parent.display()
            );
        }
        fs::create_dir_all(parent)?;
        let _ = fs::write(parent.join(".tinyatb-dir"), b"tinyatb\n");
    }
    fs::write(&path, serde_json::to_vec_pretty(config)?)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600))?;
    }
    Ok(path)
}

const VALID_EXECUTION_MODES: &[&str] = &[
    "dangerouslySkipPermissions",
    "bypassPermissions",
    "auto",
    "accept-edits",
    "acceptEdits",
    "plan",
    "default",
];

pub(crate) fn load_daemon_config() -> Result<DaemonConfig> {
    let path = daemon_config_path()?;
    let raw = fs::read_to_string(&path)
        .with_context(|| format!("daemon config not found at {}", path.display()))?;
    let mut config: DaemonConfig = serde_json::from_str(&raw)
        .with_context(|| format!("failed to parse daemon config at {}", path.display()))?;
    if config.agy.is_none() {
        config.agy = Some(AgyConfig::default());
    }
    if config.events.trim().is_empty() {
        bail!("daemon config events cannot be empty");
    }
    if let Some(telegram) = config.telegram.as_ref() {
        if telegram.bot_token.trim().is_empty() {
            bail!("daemon config telegram.botToken cannot be empty");
        }
        if telegram.chat_id.trim().is_empty() {
            bail!("daemon config telegram.chatId cannot be empty");
        }
    }
    if config.telegram.is_none() {
        bail!("daemon config must include Telegram configuration. Run `tinyatb setup`.");
    }
    let agy = config.agy.as_ref().expect("agy config defaulted");
    if !VALID_EXECUTION_MODES.contains(&agy.execution_mode.as_str()) {
        bail!(
            "daemon config agy.executionMode must be one of {:?}",
            VALID_EXECUTION_MODES
        );
    }
    for project in &config.projects {
        if project.id.trim().is_empty() {
            bail!("daemon config project id cannot be empty");
        }
        if project.label.trim().is_empty() {
            bail!("daemon config project label cannot be empty");
        }
        if project.cwd.trim().is_empty() {
            bail!("daemon config project cwd cannot be empty");
        }
    }
    Ok(config)
}

pub(crate) fn redacted_daemon_config(config: &DaemonConfig) -> Value {
    json!({
        "version": config.version,
        "bridgeCommand": config.bridge_command,
        "events": config.events,
        "agy": config.agy.as_ref().map(|agy| json!({
            "executionMode": agy.execution_mode,
            "model": agy.model,
            "sessionScanLimit": agy.session_scan_limit,
            "approvalTools": agy.approval_tools,
            "headlessApprovalTools": agy.headless_approval_tools,
            "approvalTimeoutSeconds": agy.approval_timeout_seconds
        })),
        "telegram": config.telegram.as_ref().map(|telegram| json!({
            "botToken": "<redacted>",
            "chatId": telegram.chat_id,
            "allowedUserId": telegram.allowed_user_id
        })),
        "projects": config.projects.iter().map(|project| json!({
            "id": project.id,
            "label": project.label,
            "cwd": project.cwd,
            "aliases": project.aliases
        })).collect::<Vec<_>>()
    })
}

pub(crate) fn read_daemon_config_raw() -> Result<Option<DaemonConfig>> {
    let path = daemon_config_path()?;
    if !path.exists() {
        return Ok(None);
    }
    let raw = fs::read_to_string(&path)
        .with_context(|| format!("failed to read daemon config at {}", path.display()))?;
    let mut config: DaemonConfig = serde_json::from_str(&raw)
        .with_context(|| format!("failed to parse daemon config at {}", path.display()))?;
    if config.agy.is_none() {
        config.agy = Some(AgyConfig::default());
    }
    Ok(Some(config))
}

pub(crate) fn resolve_telegram_bot_token(explicit: Option<&str>) -> Result<String> {
    explicit
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
        .or_else(|| {
            env::var("TELEGRAM_BOT_TOKEN")
                .ok()
                .map(|value| value.trim().to_string())
                .filter(|value| !value.is_empty())
        })
        .context(
            "Telegram bot token is required. Pass --bot-token or set TELEGRAM_BOT_TOKEN after creating a bot with @BotFather.",
        )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    fn config_test_lock() -> std::sync::MutexGuard<'static, ()> {
        crate::state::test_env_lock()
    }

    struct TempConfigDir {
        previous_state_dir: Option<String>,
        root: std::path::PathBuf,
    }

    impl TempConfigDir {
        fn new(name: &str) -> Self {
            let root =
                std::env::temp_dir().join(format!("tinyatb-config-{name}-{}", std::process::id()));
            let _ = fs::remove_dir_all(&root);
            fs::create_dir_all(&root).expect("create temp config dir");
            let previous_state_dir = std::env::var("TINYATB_STATE_DIR").ok();
            std::env::set_var("TINYATB_STATE_DIR", &root);
            Self {
                previous_state_dir,
                root,
            }
        }
    }

    impl Drop for TempConfigDir {
        fn drop(&mut self) {
            if let Some(previous_state_dir) = &self.previous_state_dir {
                std::env::set_var("TINYATB_STATE_DIR", previous_state_dir);
            } else {
                std::env::remove_var("TINYATB_STATE_DIR");
            }
            let _ = fs::remove_dir_all(&self.root);
        }
    }

    #[test]
    fn merged_daemon_config_preserves_existing_projects() {
        let merged = merged_daemon_config(
            Some(&DaemonConfig {
                version: 1,
                bridge_command: "old-bridge".to_string(),
                events: "thread_waiting".to_string(),
                telegram: Some(TelegramConfig {
                    bot_token: "old".to_string(),
                    chat_id: "old-chat".to_string(),
                    allowed_user_id: None,
                }),
                agy: Some(AgyConfig::default()),
                projects: vec![RegisteredProject {
                    id: "bridge".to_string(),
                    label: "tinyATB".to_string(),
                    cwd: "/home/user/tinyATB".to_string(),
                    aliases: vec!["atb".to_string()],
                }],
            }),
            "tinyatb",
            crate::DEFAULT_NOTIFICATION_EVENTS,
            TelegramConfig {
                bot_token: "123:secret".to_string(),
                chat_id: "456".to_string(),
                allowed_user_id: Some("789".to_string()),
            },
            AgyConfig::default(),
        );

        assert_eq!(merged.version, 1);
        assert_eq!(merged.projects.len(), 1);
        assert_eq!(merged.projects[0].id, "bridge");
        assert_eq!(merged.telegram.as_ref().unwrap().chat_id, "456");
        let agy = merged.agy.as_ref().expect("agy config");
        assert_eq!(agy.execution_mode, "dangerouslySkipPermissions");
    }

    #[test]
    fn load_daemon_config_defaults_agy_config() {
        let _guard = config_test_lock();
        let _state = TempConfigDir::new("defaults");
        write_daemon_config(&DaemonConfig {
            version: 1,
            bridge_command: "tinyatb".to_string(),
            events: crate::DEFAULT_NOTIFICATION_EVENTS.to_string(),
            telegram: Some(TelegramConfig {
                bot_token: "123:secret".to_string(),
                chat_id: "456".to_string(),
                allowed_user_id: Some("789".to_string()),
            }),
            agy: None,
            projects: vec![],
        })
        .expect("write config");

        let loaded = load_daemon_config().expect("load config");
        assert_eq!(loaded.agy, Some(AgyConfig::default()));
    }

    #[test]
    fn load_daemon_config_rejects_invalid_execution_mode() {
        let _guard = config_test_lock();
        let _state = TempConfigDir::new("bad-execution-mode");
        write_daemon_config(&DaemonConfig {
            version: 1,
            bridge_command: "tinyatb".to_string(),
            events: crate::DEFAULT_NOTIFICATION_EVENTS.to_string(),
            telegram: Some(TelegramConfig {
                bot_token: "123:secret".to_string(),
                chat_id: "456".to_string(),
                allowed_user_id: None,
            }),
            agy: Some(AgyConfig {
                execution_mode: "yolo".to_string(),
                model: None,
                session_scan_limit: 50,
                approval_tools: Vec::new(),
                headless_approval_tools: default_headless_approval_tools(),
                approval_timeout_seconds: 300,
            }),
            projects: vec![],
        })
        .expect("write config");

        let error = load_daemon_config().expect_err("load should reject bad execution mode");
        assert!(
            format!("{error:#}").contains("executionMode"),
            "unexpected error: {error:#}"
        );
    }
}
