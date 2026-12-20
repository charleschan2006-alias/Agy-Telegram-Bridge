//! Idempotent installation of tinyATB hook entries into Antigravity's global
//! `~/.gemini/config/hooks.json`.
//!
//! Antigravity's `hooks.json` schema maps top-level named hook keys (here
//! `"tinyatb"`) to event configurations:
//! - `SessionStart`, `Stop`, `PreInvocation`: flat arrays of handler objects
//!   `[{"type": "command", "command": "...", "timeout": 10}]`.
//! - `PreToolUse`: grouped arrays with regex matchers
//!   `[{"matcher": "...", "hooks": [{"type": "command", ...}]}]`.

use anyhow::{Context, Result};
use serde_json::{json, Map, Value};
use std::env;
use std::fs;
use std::path::PathBuf;

use crate::agy::{agy_hooks_path, events_spool_dir};
use crate::shell_quote;

pub(crate) const NAMED_HOOK_KEY: &str = "tinyatb";
pub(crate) const SPOOL_EVENTS: &[&str] = &["SessionStart", "Stop"];
pub(crate) const PROMPT_CONTEXT_EVENT: &str = "PreInvocation";
pub(crate) const PRE_TOOL_EVENT: &str = "PreToolUse";
pub(crate) const POST_TOOL_EVENT: &str = "PostToolUse";
pub(crate) const QUESTION_MATCHER: &str = "ask_question";

const HOOK_EVENT_MARKER: &str = "hook-event";
const PROMPT_CONTEXT_MARKER: &str = "prompt-context";
const QUESTION_GATE_MARKER: &str = "question-gate";
const QUESTION_ANSWERED_GATE_MARKER: &str = "question-answered-gate";
const HEADLESS_APPROVAL_MARKER: &str = "headless-approval-gate";
const INTERACTIVE_APPROVAL_MARKER: &str = "approval-gate";
const HOOK_TIMEOUT_SECONDS: u64 = 10;

/// Escape regex metacharacters in a literal tool name before joining into an
/// Antigravity `PreToolUse` regexp matcher.
fn escape_matcher_token(tool: &str) -> String {
    let mut out = String::with_capacity(tool.len());
    for ch in tool.chars() {
        if matches!(
            ch,
            '\\' | '.' | '+' | '*' | '?' | '(' | ')' | '|' | '[' | ']' | '{' | '}' | '^' | '$'
        ) {
            out.push('\\');
        }
        out.push(ch);
    }
    out
}

fn join_tool_matcher(tools: &[String]) -> String {
    let mut unique: Vec<String> = Vec::new();
    for tool in tools {
        let trimmed = tool.trim();
        if trimmed.is_empty() {
            continue;
        }
        let escaped = escape_matcher_token(trimmed);
        if !unique.contains(&escaped) {
            unique.push(escaped);
        }
    }
    unique.join("|")
}

/// Matcher for `headless-approval-gate`: union of built-in mutating tools and
/// `config.agy.headlessApprovalTools` so built-in tools remain matched even if
/// the config is edited later (runtime `headlessApprovalTools: []` still acts
/// as the off switch inside the gate).
pub(crate) fn headless_approval_matcher() -> String {
    let mut tools = crate::config::default_headless_approval_tools();
    if let Ok(Some(config)) = crate::config::read_daemon_config_raw() {
        if let Some(agy) = config.agy {
            for tool in agy.headless_approval_tools {
                if !tools.contains(&tool) {
                    tools.push(tool);
                }
            }
        }
    }
    join_tool_matcher(&tools)
}

/// Optional matcher for `approval-gate` (interactive `/away` tool approvals).
/// Empty when `config.agy.approvalTools` is empty (the default), so no extra
/// hook subprocess runs during local interactive sessions unless requested.
pub(crate) fn interactive_approval_matcher() -> String {
    let tools = crate::config::read_daemon_config_raw()
        .ok()
        .flatten()
        .and_then(|config| config.agy)
        .map(|agy| agy.approval_tools)
        .unwrap_or_default();
    join_tool_matcher(&tools)
}

fn resolve_bridge_binary_for_hooks(bridge_command: &str) -> Result<PathBuf> {
    let trimmed = bridge_command.trim();
    if trimmed.contains('/') {
        let path = PathBuf::from(trimmed);
        if path.is_absolute() {
            return Ok(path);
        }
        return Ok(env::current_dir()?.join(path));
    }
    if let Ok(path) = which::which(trimmed) {
        return Ok(path);
    }
    env::current_exe().context("failed to resolve the tinyatb binary path for hook installation")
}

fn approval_hook_timeout_seconds() -> u64 {
    let configured = crate::config::read_daemon_config_raw()
        .ok()
        .flatten()
        .and_then(|config| config.agy)
        .map(|agy| agy.approval_timeout_seconds)
        .unwrap_or(300)
        .clamp(5, 86_400);
    configured.max(crate::approvals::WINDOWLESS_APPROVAL_WAIT.as_secs()) + 15
}

fn read_hooks_file() -> Result<(PathBuf, Map<String, Value>)> {
    let path = agy_hooks_path()?;
    let root = if path.exists() {
        let raw = fs::read_to_string(&path).with_context(|| {
            format!(
                "failed to read Antigravity hooks.json at {}",
                path.display()
            )
        })?;
        if raw.trim().is_empty() {
            Map::new()
        } else {
            serde_json::from_str::<Value>(&raw)
                .with_context(|| {
                    format!(
                        "failed to parse Antigravity hooks.json at {}",
                        path.display()
                    )
                })?
                .as_object()
                .cloned()
                .context("Antigravity hooks.json must contain a top-level JSON object")?
        }
    } else {
        Map::new()
    };
    Ok((path, root))
}

fn write_hooks_file(path: &PathBuf, root: &Map<String, Value>) -> Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let mut contents = serde_json::to_string_pretty(&Value::Object(root.clone()))?;
    contents.push('\n');
    let tmp = path.with_extension(format!("json.tmp.{}", std::process::id()));
    fs::write(&tmp, contents)?;
    fs::rename(&tmp, path)?;
    Ok(())
}

pub(crate) fn install_hooks(bridge_command: &str, dry_run: bool) -> Result<Value> {
    let binary = shell_quote(
        &resolve_bridge_binary_for_hooks(bridge_command)?
            .display()
            .to_string(),
    );
    let spool_cmd = format!("{binary} {HOOK_EVENT_MARKER}");
    let prompt_cmd = format!("{binary} {PROMPT_CONTEXT_MARKER}");
    let question_cmd = format!("{binary} {QUESTION_GATE_MARKER}");
    let question_answered_cmd = format!("{binary} {QUESTION_ANSWERED_GATE_MARKER}");
    let headless_cmd = format!("{binary} {HEADLESS_APPROVAL_MARKER}");
    let interactive_cmd = format!("{binary} {INTERACTIVE_APPROVAL_MARKER}");
    let approval_timeout = approval_hook_timeout_seconds();

    let headless_matcher = headless_approval_matcher();
    let interactive_matcher = interactive_approval_matcher();

    let (path, mut root) = read_hooks_file()?;

    let mut installed = Vec::new();
    let mut pre_tool_groups = Vec::new();

    pre_tool_groups.push(json!({
        "matcher": QUESTION_MATCHER,
        "hooks": [{
            "type": "command",
            "command": question_cmd,
            "timeout": approval_timeout
        }]
    }));
    installed.push(format!("{PRE_TOOL_EVENT}({QUESTION_MATCHER})"));

    if !headless_matcher.is_empty() {
        pre_tool_groups.push(json!({
            "matcher": headless_matcher,
            "hooks": [{
                "type": "command",
                "command": headless_cmd,
                "timeout": approval_timeout
            }]
        }));
        installed.push(format!("{PRE_TOOL_EVENT}({headless_matcher})"));
    }

    if !interactive_matcher.is_empty() {
        pre_tool_groups.push(json!({
            "matcher": interactive_matcher,
            "hooks": [{
                "type": "command",
                "command": interactive_cmd,
                "timeout": approval_timeout
            }]
        }));
        installed.push(format!("{PRE_TOOL_EVENT}(away:{interactive_matcher})"));
    }

    let mut spec = Map::new();
    spec.insert("enabled".to_string(), Value::Bool(true));
    for event in SPOOL_EVENTS {
        spec.insert(
            (*event).to_string(),
            json!([{
                "type": "command",
                "command": spool_cmd,
                "timeout": HOOK_TIMEOUT_SECONDS
            }]),
        );
        installed.push((*event).to_string());
    }
    spec.insert(
        PROMPT_CONTEXT_EVENT.to_string(),
        json!([{
            "type": "command",
            "command": prompt_cmd,
            "timeout": HOOK_TIMEOUT_SECONDS
        }]),
    );
    installed.push(PROMPT_CONTEXT_EVENT.to_string());
    spec.insert(PRE_TOOL_EVENT.to_string(), Value::Array(pre_tool_groups));
    spec.insert(
        POST_TOOL_EVENT.to_string(),
        json!([{
            "matcher": QUESTION_MATCHER,
            "hooks": [{
                "type": "command",
                "command": question_answered_cmd,
                "timeout": HOOK_TIMEOUT_SECONDS
            }]
        }]),
    );
    installed.push(format!("{POST_TOOL_EVENT}({QUESTION_MATCHER})"));

    root.insert(NAMED_HOOK_KEY.to_string(), Value::Object(spec));

    if !dry_run {
        write_hooks_file(&path, &root)?;
        fs::create_dir_all(events_spool_dir()?)?;
    }

    Ok(json!({
        "ok": true,
        "action": "hooks_install",
        "dryRun": dry_run,
        "hooksPath": path.display().to_string(),
        "namedHook": NAMED_HOOK_KEY,
        "command": spool_cmd,
        "promptContextCommand": prompt_cmd,
        "questionCommand": question_cmd,
        "questionAnsweredCommand": question_answered_cmd,
        "headlessApprovalCommand": headless_cmd,
        "headlessApprovalMatcher": headless_matcher,
        "interactiveApprovalMatcher": interactive_matcher,
        "approvalTimeoutSeconds": approval_timeout,
        "events": installed,
        "note": "Restart running Antigravity CLI sessions (or `agy server restart --wait`) so they reload ~/.gemini/config/hooks.json.",
        "matcherNote": "PreToolUse matchers are written at install time. Re-run `tinyatb hooks install` (or send /away or /repair) after editing approvalTools or headlessApprovalTools."
    }))
}

pub(crate) fn uninstall_hooks(dry_run: bool) -> Result<Value> {
    let (path, mut root) = read_hooks_file()?;
    let removed = usize::from(root.remove(NAMED_HOOK_KEY).is_some());
    if !dry_run && removed > 0 {
        write_hooks_file(&path, &root)?;
    }
    Ok(json!({
        "ok": true,
        "action": "hooks_uninstall",
        "dryRun": dry_run,
        "hooksPath": path.display().to_string(),
        "removed": removed
    }))
}

fn shell_unquote_single_token(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.len() >= 2 && trimmed.starts_with('\'') && trimmed.ends_with('\'') {
        return trimmed[1..trimmed.len() - 1].replace("'\\''", "'");
    }
    if trimmed.len() >= 2 && trimmed.starts_with('"') && trimmed.ends_with('"') {
        return trimmed[1..trimmed.len() - 1].to_string();
    }
    trimmed.to_string()
}

fn expand_tilde_path(raw: &str) -> PathBuf {
    if let Some(rest) = raw.strip_prefix("~/") {
        if let Some(home) = dirs::home_dir() {
            return home.join(rest);
        }
    }
    PathBuf::from(raw)
}

fn binary_path_is_executable(path: &std::path::Path) -> bool {
    let Ok(meta) = fs::metadata(path) else {
        return false;
    };
    if !meta.is_file() {
        return false;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        (meta.permissions().mode() & 0o111) != 0
    }
    #[cfg(not(unix))]
    {
        true
    }
}

fn is_tinyatb_command(cmd: &str, marker: &str) -> bool {
    let trimmed = cmd.trim();
    let Some(before_marker) = trimmed.strip_suffix(marker) else {
        return false;
    };
    // Ensure `marker` is a distinct trailing token (preceded by whitespace).
    if !before_marker.ends_with(char::is_whitespace) {
        return false;
    }
    let bin_token = shell_unquote_single_token(before_marker.trim_end());
    if bin_token.is_empty() {
        return false;
    }
    if bin_token.contains('/') {
        binary_path_is_executable(&expand_tilde_path(&bin_token))
    } else {
        which::which(&bin_token).is_ok()
    }
}

fn flat_marker_installed(spec: &Map<String, Value>, event: &str, marker: &str) -> bool {
    spec.get(event)
        .and_then(Value::as_array)
        .map(|handlers| {
            handlers.iter().any(|handler| {
                handler
                    .get("command")
                    .and_then(Value::as_str)
                    .is_some_and(|cmd| is_tinyatb_command(cmd, marker))
            })
        })
        .unwrap_or(false)
}

fn installed_group_matcher(spec: &Map<String, Value>, event: &str, marker: &str) -> Option<String> {
    spec.get(event)
        .and_then(Value::as_array)?
        .iter()
        .find(|group| {
            group
                .get("hooks")
                .and_then(Value::as_array)
                .map(|entries| {
                    entries.iter().any(|entry| {
                        entry
                            .get("command")
                            .and_then(Value::as_str)
                            .is_some_and(|cmd| is_tinyatb_command(cmd, marker))
                    })
                })
                .unwrap_or(false)
        })?
        .get("matcher")
        .and_then(Value::as_str)
        .map(str::to_string)
}

pub(crate) fn hooks_status() -> Result<Value> {
    let (path, root) = read_hooks_file()?;
    let spec = root.get(NAMED_HOOK_KEY).and_then(Value::as_object);
    let enabled = spec
        .and_then(|s| s.get("enabled"))
        .and_then(Value::as_bool)
        .unwrap_or(true);

    let mut events = Map::new();
    let mut missing = Vec::new();
    let mut check = |label: String, ok: bool| {
        let active = ok && enabled;
        if !active {
            missing.push(label.clone());
        }
        events.insert(label, Value::Bool(active));
    };

    for event in SPOOL_EVENTS {
        let present = spec
            .map(|s| flat_marker_installed(s, event, HOOK_EVENT_MARKER))
            .unwrap_or(false);
        check((*event).to_string(), present);
    }

    let prompt_present = spec
        .map(|s| flat_marker_installed(s, PROMPT_CONTEXT_EVENT, PROMPT_CONTEXT_MARKER))
        .unwrap_or(false);
    check(PROMPT_CONTEXT_EVENT.to_string(), prompt_present);

    let current_question_matcher =
        spec.and_then(|s| installed_group_matcher(s, PRE_TOOL_EVENT, QUESTION_GATE_MARKER));
    check(
        format!("{PRE_TOOL_EVENT}({QUESTION_MATCHER})"),
        current_question_matcher.as_deref() == Some(QUESTION_MATCHER),
    );

    let current_question_answered_matcher = spec
        .and_then(|s| installed_group_matcher(s, POST_TOOL_EVENT, QUESTION_ANSWERED_GATE_MARKER));
    check(
        format!("{POST_TOOL_EVENT}({QUESTION_MATCHER})"),
        current_question_answered_matcher.as_deref() == Some(QUESTION_MATCHER),
    );

    let expected_headless = headless_approval_matcher();
    let current_headless =
        spec.and_then(|s| installed_group_matcher(s, PRE_TOOL_EVENT, HEADLESS_APPROVAL_MARKER));
    check(
        format!("{PRE_TOOL_EVENT}({expected_headless})"),
        current_headless.as_deref() == Some(expected_headless.as_str()),
    );

    let expected_interactive = interactive_approval_matcher();
    let current_interactive =
        spec.and_then(|s| installed_group_matcher(s, PRE_TOOL_EVENT, INTERACTIVE_APPROVAL_MARKER));
    if expected_interactive.is_empty() {
        if current_interactive.is_some() {
            // Stale interactive gate left behind after approvalTools was cleared:
            // mark incomplete so `/away` or `/repair` refreshes `hooks.json`.
            check(format!("{PRE_TOOL_EVENT}(away:<none>)"), false);
        }
    } else {
        check(
            format!("{PRE_TOOL_EVENT}(away:{expected_interactive})"),
            current_interactive.as_deref() == Some(expected_interactive.as_str()),
        );
    }

    let spool = events_spool_dir()?;
    Ok(json!({
        "ok": true,
        "action": "hooks_status",
        "hooksPath": path.display().to_string(),
        "hooksExists": path.exists(),
        "namedHook": NAMED_HOOK_KEY,
        "enabled": spec.is_some() && enabled,
        "events": events,
        "installed": spec.is_some() && enabled && missing.is_empty(),
        "missing": missing,
        "headlessApprovalMatcher": current_headless,
        "headlessApprovalMatcherExpected": expected_headless,
        "interactiveApprovalMatcher": current_interactive,
        "interactiveApprovalMatcherExpected": expected_interactive,
        "spoolDir": spool.display().to_string(),
        "spoolDirExists": spool.exists()
    }))
}

/// Fail-closed preflight before spawning `agy -p --dangerously-skip-permissions`:
/// verifies that the active `hooks.json` has an enabled `"tinyatb"` named hook
/// with `SessionStart`, `Stop`, `PreToolUse(ask_question)` (`question-gate`),
/// and `PreToolUse(<headless_matcher>)` (`headless-approval-gate`) installed.
pub(crate) fn verify_headless_hooks_installed() -> Result<()> {
    let (path, root) = read_hooks_file()?;
    let Some(spec) = root.get(NAMED_HOOK_KEY).and_then(Value::as_object) else {
        anyhow::bail!(
            "refusing to launch headless Antigravity turn because tinyatb hooks are not installed in {}; run `tinyatb hooks install` (or send /away or /repair) first",
            path.display()
        );
    };
    let enabled = spec.get("enabled").and_then(Value::as_bool).unwrap_or(true);
    if !enabled {
        anyhow::bail!(
            "refusing to launch headless Antigravity turn because named hook `{NAMED_HOOK_KEY}` is disabled in {}; run `tinyatb hooks install` (or send /repair) first",
            path.display()
        );
    }
    let mut missing = Vec::new();
    for event in SPOOL_EVENTS {
        if !flat_marker_installed(spec, event, HOOK_EVENT_MARKER) {
            missing.push((*event).to_string());
        }
    }
    let expected_headless = headless_approval_matcher();
    if installed_group_matcher(spec, PRE_TOOL_EVENT, HEADLESS_APPROVAL_MARKER).as_deref()
        != Some(expected_headless.as_str())
    {
        missing.push(format!("{PRE_TOOL_EVENT}({expected_headless})"));
    }
    if installed_group_matcher(spec, PRE_TOOL_EVENT, QUESTION_GATE_MARKER).as_deref()
        != Some(QUESTION_MATCHER)
    {
        missing.push(format!("{PRE_TOOL_EVENT}({QUESTION_MATCHER})"));
    }
    if !missing.is_empty() {
        anyhow::bail!(
            "refusing to launch headless Antigravity turn because required tinyatb hooks ({}) are missing in {}; run `tinyatb hooks install` (or send /repair) first",
            missing.join(", "),
            path.display()
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    struct HookTestEnv {
        root: PathBuf,
        bin_path: PathBuf,
    }

    impl HookTestEnv {
        fn new(name: &str) -> Self {
            let root =
                std::env::temp_dir().join(format!("tinyatb-hooks-{name}-{}", std::process::id()));
            let _ = fs::remove_dir_all(&root);
            fs::create_dir_all(&root).expect("create hook test root");
            let bin_path = root.join("tinyatb");
            fs::write(&bin_path, "#!/bin/sh\nexit 0\n").expect("create test tinyatb stub");
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                fs::set_permissions(&bin_path, fs::Permissions::from_mode(0o755))
                    .expect("chmod +x test tinyatb stub");
            }
            std::env::set_var(
                "TINYATB_AGY_HOOKS_PATH",
                root.join("hooks.json").display().to_string(),
            );
            std::env::set_var(
                "TINYATB_STATE_DIR",
                root.join("state").display().to_string(),
            );
            Self { root, bin_path }
        }

        fn bin_str(&self) -> String {
            self.bin_path.display().to_string()
        }
    }

    impl Drop for HookTestEnv {
        fn drop(&mut self) {
            std::env::remove_var("TINYATB_AGY_HOOKS_PATH");
            std::env::remove_var("TINYATB_STATE_DIR");
            let _ = fs::remove_dir_all(&self.root);
        }
    }

    #[test]
    fn install_is_idempotent_and_preserves_other_named_hooks() {
        let _guard = crate::state::test_env_lock();
        let env = HookTestEnv::new("idempotent");
        let hooks_path = env.root.join("hooks.json");
        fs::write(
            &hooks_path,
            json!({
                "lint-checker": {
                    "PostToolUse": [{
                        "matcher": "run_command",
                        "hooks": [{ "type": "command", "command": "./lint.sh" }]
                    }]
                }
            })
            .to_string(),
        )
        .expect("seed hooks");

        install_hooks(&env.bin_str(), false).expect("install 1");
        install_hooks(&env.bin_str(), false).expect("install 2");

        let parsed: Value =
            serde_json::from_str(&fs::read_to_string(&hooks_path).expect("read hooks"))
                .expect("parse hooks");
        assert!(parsed.get("lint-checker").is_some(), "foreign hook lost");
        let spec = &parsed[NAMED_HOOK_KEY];
        assert_eq!(spec["enabled"], true);
        // Flat arrays for SessionStart, Stop, PreInvocation
        assert_eq!(spec["SessionStart"].as_array().unwrap().len(), 1);
        assert_eq!(spec["Stop"].as_array().unwrap().len(), 1);
        assert_eq!(spec["PreInvocation"].as_array().unwrap().len(), 1);
        // Grouped PreToolUse entries
        let groups = spec["PreToolUse"].as_array().expect("PreToolUse groups");
        assert_eq!(groups.len(), 2);
        assert_eq!(groups[0]["matcher"], "ask_question");
        let matcher = groups[1]["matcher"].as_str().expect("headless matcher");
        for tool in ["run_command", "write_file", "edit_file"] {
            assert!(matcher.split('|').any(|part| part == tool), "{matcher}");
        }
        assert!(!matcher.split('|').any(|part| part == "read_file"));

        let status = hooks_status().expect("status");
        assert_eq!(status["installed"], true, "{status}");

        let removed = uninstall_hooks(false).expect("uninstall");
        assert_eq!(removed["removed"], 1);
        let after: Value =
            serde_json::from_str(&fs::read_to_string(&hooks_path).expect("read hooks"))
                .expect("parse hooks");
        assert!(after.get(NAMED_HOOK_KEY).is_none());
        assert!(after.get("lint-checker").is_some());
    }

    #[test]
    fn status_flags_disabled_or_stale_matcher() {
        let _guard = crate::state::test_env_lock();
        let env = HookTestEnv::new("stale");
        install_hooks(&env.bin_str(), false).expect("install");
        let hooks_path = env.root.join("hooks.json");

        let mut parsed: Value =
            serde_json::from_str(&fs::read_to_string(&hooks_path).unwrap()).unwrap();
        parsed[NAMED_HOOK_KEY]["enabled"] = Value::Bool(false);
        fs::write(&hooks_path, serde_json::to_string_pretty(&parsed).unwrap()).unwrap();
        let status = hooks_status().unwrap();
        assert_eq!(
            status["installed"], false,
            "disabled hook must report false"
        );

        parsed[NAMED_HOOK_KEY]["enabled"] = Value::Bool(true);
        parsed[NAMED_HOOK_KEY]["PreToolUse"][1]["matcher"] = Value::String("run_command".into());
        fs::write(&hooks_path, serde_json::to_string_pretty(&parsed).unwrap()).unwrap();
        let status = hooks_status().unwrap();
        assert_eq!(
            status["installed"], false,
            "stale matcher must trigger reinstall: {status}"
        );
    }

    #[test]
    fn approval_hook_timeout_covers_day_long_wait() {
        let expected = crate::approvals::WINDOWLESS_APPROVAL_WAIT.as_secs() + 15;
        assert_eq!(approval_hook_timeout_seconds(), expected);
        assert!(expected > 86_400);
    }

    #[test]
    fn verify_headless_hooks_installed_fails_closed_when_missing_or_disabled() {
        let _guard = crate::state::test_env_lock();
        let env = HookTestEnv::new("preflight");
        assert!(
            verify_headless_hooks_installed().is_err(),
            "must refuse before hooks are installed"
        );

        install_hooks(&env.bin_str(), false).expect("install");
        verify_headless_hooks_installed().expect("installed hooks pass preflight");

        // Moving/deleting the referenced tinyatb binary must invalidate both
        // `hooks_status` and `verify_headless_hooks_installed`.
        fs::remove_file(&env.bin_path).unwrap();
        assert_eq!(hooks_status().unwrap()["installed"], false);
        assert!(
            verify_headless_hooks_installed().is_err(),
            "deleted hook binary must fail preflight"
        );

        // Restore binary and verify disabled flag also fails preflight
        fs::write(&env.bin_path, "#!/bin/sh\nexit 0\n").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&env.bin_path, fs::Permissions::from_mode(0o755)).unwrap();
        }
        verify_headless_hooks_installed().expect("restored binary passes preflight");

        let hooks_path = env.root.join("hooks.json");
        let mut parsed: Value =
            serde_json::from_str(&fs::read_to_string(&hooks_path).unwrap()).unwrap();
        parsed[NAMED_HOOK_KEY]["enabled"] = Value::Bool(false);
        fs::write(&hooks_path, serde_json::to_string_pretty(&parsed).unwrap()).unwrap();
        assert!(
            verify_headless_hooks_installed().is_err(),
            "disabled named hook must fail preflight"
        );
    }

    #[test]
    fn custom_bridge_command_name_passes_status_and_preflight() {
        let _guard = crate::state::test_env_lock();
        let env = HookTestEnv::new("custom-name");
        let custom_bin = env.root.join("agy-bridge-wrapper");
        fs::write(&custom_bin, "#!/bin/sh\nexit 0\n").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&custom_bin, fs::Permissions::from_mode(0o755)).unwrap();
        }
        install_hooks(&custom_bin.display().to_string(), false).expect("install custom name");
        assert_eq!(hooks_status().unwrap()["installed"], true);
        verify_headless_hooks_installed().expect("custom wrapper name passes preflight");
    }
}
