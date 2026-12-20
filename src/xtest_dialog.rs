//! Bidirectional X11 terminal TUI racing (`XTEST` + `XInput2` physical-key
//! fence + `OSC 2` per-session window identity) for Google Antigravity (`agy`).
//!
//! When an interactive `agy` session running in an X11 terminal calls
//! `ask_question` while `/away` is enabled, `question-gate` records the
//! session's `pts` + process incarnation (`SessionTerminal`), enqueues the
//! Telegram buttons / poll, and returns `{}` so `agy`'s BubbleTea v2
//! `AskQuestionModel` renders natively on the desktop screen.
//!
//! - If the user answers at the PC keyboard, `PostToolUse(ask_question)`
//!   (`tinyatb question-answered-gate`) records `agy`'s authoritative answer
//!   from `transcript.jsonl`, folds the phone keyboards/polls, and notifies
//!   Telegram (`🖥️ 电脑已抢答`).
//! - If the user answers on Telegram while the PC keyboard has not been
//!   touched (`电脑优先`), this module marks the session's `pts` with a one-off
//!   `OSC 2` title (`CSI 22;2 t` push -> `OSC 2` mark -> `CSI 23;2 t` pop on
//!   drop), focuses that exact X11 terminal window, and drives `AskQuestionModel`
//!   under a continuous `XInput2` `RawKeyPress` physical-key fence.

#[cfg(not(test))]
use std::path::PathBuf;
#[cfg(not(test))]
use std::process::{Command, Stdio};
#[cfg(not(test))]
use std::time::Duration;

#[cfg(not(test))]
const XTEST_HELPER_PY: &str = include_str!("xtest_answer.py");

/// Outcome of an XTEST delivery pass into `agy`'s native `AskQuestionModel`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum InjectOutcome {
    /// Every action and the final submitting `Return` reached the terminal.
    Delivered,
    /// Pre-submit actions went out, then final `Return` was withheld because
    /// the rows settled or the session left its `pts`.
    SubmitPending,
    /// The pass was cut short after at least one key/paste (or by a physical
    /// key mid-pass); never retried automatically.
    PartlyTyped,
    /// Refused before any key was typed (window not found/unfocused, `pts`
    /// moved, or claim not acquired); safe to retry or answer at the PC.
    Unreachable,
}

/// One question tab's compiled choice for `agy`'s `AskQuestionModel`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum TabPick {
    /// Single-select regular option index `0 <= k < options_len`.
    Single(usize),
    /// Single-select custom free-text reply via the trailing `"Other"` row
    /// (`index == options_len`).
    WriteIn { text: String, options_len: usize },
    /// Multi-select 0-based option indices (will be sorted & deduplicated).
    Multi(Vec<usize>),
    /// Unanswered tab in a partial batch submission (`"📨 提交已答的"`).
    Skip {
        multi_select: bool,
        options_len: usize,
    },
}

/// Compile `picks` (`1..=N` tabs of one `ask_question` call) into the
/// comma-separated token string consumed by `xtest_answer.py batch`.
///
/// Every tab in `agy`'s `AskQuestionModel` initializes at `cursor = 0,
/// writingIn = false` and advances/submits on `KeyEnter` (`XK_Return`).
/// Intermediate tabs (`0..N-1`) end with `"E"`, while the final tab's `Return`
/// is sent by `xtest_answer.py batch`'s `enter` phase.
pub(crate) fn compile_agy_batch_tokens(picks: &[TabPick]) -> Option<String> {
    if picks.is_empty() {
        return None;
    }
    let mut tokens: Vec<String> = Vec::new();
    let last_tab = picks.len() - 1;
    for (tab_idx, pick) in picks.iter().enumerate() {
        match pick {
            TabPick::Single(k) => {
                for _ in 0..*k {
                    tokens.push("D".to_string());
                }
            }
            TabPick::WriteIn { text, options_len } => {
                let cleaned = text.replace(['\r', '\n'], " ");
                let trimmed = cleaned.trim();
                if trimmed.is_empty() {
                    return None;
                }
                for _ in 0..*options_len {
                    tokens.push("D".to_string());
                }
                // First Enter on the "Other" row opens the write-in input box.
                tokens.push("E".to_string());
                let hex: String = trimmed
                    .as_bytes()
                    .iter()
                    .map(|b| format!("{b:02x}"))
                    .collect();
                tokens.push(format!("P:{hex}"));
            }
            TabPick::Multi(indices) => {
                let mut sorted = indices.clone();
                sorted.sort_unstable();
                sorted.dedup();
                let mut pos = 0usize;
                for idx in sorted {
                    for _ in 0..idx.saturating_sub(pos) {
                        tokens.push("D".to_string());
                    }
                    tokens.push("S".to_string());
                    pos = idx;
                }
            }
            TabPick::Skip {
                multi_select,
                options_len,
            } => {
                if !*multi_select {
                    // Move to "Other" (`options_len`) and press Enter to open
                    // empty write-in; the tab's trailing Enter submits empty
                    // write-in as `User Skipped` without triggering Esc cancel.
                    for _ in 0..*options_len {
                        tokens.push("D".to_string());
                    }
                    tokens.push("E".to_string());
                }
                // For multi_select, 0 toggled checkboxes + trailing Enter
                // directly records `User Skipped` and advances/submits.
            }
        }
        if tab_idx < last_tab {
            tokens.push("E".to_string());
        }
    }
    if tokens.is_empty() {
        Some("NOP".to_string())
    } else {
        Some(tokens.join(","))
    }
}

pub(crate) struct XtestGates<'a> {
    pub(crate) still_open: &'a dyn Fn() -> bool,
    pub(crate) claim: &'a dyn Fn() -> bool,
    pub(crate) still_ours: &'a dyn Fn() -> bool,
    pub(crate) release: &'a dyn Fn(),
}

/// Pure environment predicate for `question-gate`: requires an explicit X11
/// `DISPLAY` in the asking `agy` session's own environment, and rejects SSH,
/// terminal multiplexers (`TMUX` / GNU `screen` `STY`), and native Wayland
/// sessions (`WAYLAND_DISPLAY` / `XDG_SESSION_TYPE=wayland`) where `OSC 2`
/// `pts` titles cannot address a local X11 terminal window.
pub(crate) fn session_env_supports_x11_window(get_var: &dyn Fn(&str) -> Option<String>) -> bool {
    let non_empty = |k: &str| get_var(k).map(|v| !v.trim().is_empty()).unwrap_or(false);
    if !non_empty("DISPLAY") {
        return false;
    }
    for blocked in [
        "TMUX",
        "STY",
        "SSH_TTY",
        "SSH_CONNECTION",
        "SSH_CLIENT",
        "WAYLAND_DISPLAY",
    ] {
        if non_empty(blocked) {
            return false;
        }
    }
    if get_var("XDG_SESSION_TYPE").is_some_and(|v| v.trim().eq_ignore_ascii_case("wayland")) {
        return false;
    }
    true
}

/// True when the asking session runs directly inside a local X11 terminal
/// window and `python3` + the XTEST helper are available so `question-gate`
/// may safely release an interactive `Window` question to `agy`'s native TUI.
pub(crate) fn xtest_environment_ready() -> bool {
    #[cfg(test)]
    {
        if std::env::var("TINYATB_TEST_XTEST_READY").as_deref() != Ok("1") {
            return false;
        }
        // Still reject simulated SSH/tmux/Wayland overrides when tests set them.
        if std::env::var("TINYATB_TEST_CHECK_SESSION_ENV").as_deref() == Ok("1") {
            return session_env_supports_x11_window(&|k| std::env::var(k).ok());
        }
        true
    }
    #[cfg(not(test))]
    {
        if !session_env_supports_x11_window(&|k| std::env::var(k).ok()) {
            return false;
        }
        materialize_helper().is_some() && which::which("python3").is_ok()
    }
}

#[cfg(not(test))]
fn fill_x_env(cmd: &mut Command) {
    if let Some((display, xauth)) = discover_x11_env() {
        cmd.env("DISPLAY", display);
        if let Some(xauth) = xauth {
            cmd.env("XAUTHORITY", xauth);
        }
    }
}

/// Discover `(DISPLAY, Option<XAUTHORITY>)` from current env or local X11
/// sockets (`/tmp/.X11-unix/X*` + GDM / XDG runtime Xauthority), preferring
/// sockets owned by the current UID (so user `:1` beats GDM greeter `:0`).
#[cfg_attr(test, allow(dead_code))]
pub(crate) fn discover_x11_env() -> Option<(String, Option<String>)> {
    #[cfg(unix)]
    use std::os::unix::fs::MetadataExt as _;

    let uid = unsafe { libc::getuid() };
    let runtime_dir =
        std::env::var("XDG_RUNTIME_DIR").unwrap_or_else(|_| format!("/run/user/{uid}"));
    let default_xauth = || -> Option<String> {
        if let Ok(xa) = std::env::var("XAUTHORITY") {
            if !xa.trim().is_empty() && std::path::Path::new(&xa).is_file() {
                return Some(xa);
            }
        }
        let gdm = format!("{runtime_dir}/gdm/Xauthority");
        if std::path::Path::new(&gdm).is_file() {
            return Some(gdm);
        }
        if let Some(home) = dirs::home_dir() {
            let dot = home.join(".Xauthority");
            if dot.is_file() {
                return Some(dot.display().to_string());
            }
        }
        None
    };
    if let Ok(disp) = std::env::var("DISPLAY") {
        if !disp.trim().is_empty() {
            return Some((disp, default_xauth()));
        }
    }
    let mut own_displays: Vec<u32> = Vec::new();
    let mut other_displays: Vec<u32> = Vec::new();
    for entry in std::fs::read_dir("/tmp/.X11-unix").ok()?.flatten() {
        let Some(num) = entry
            .file_name()
            .to_str()
            .and_then(|n| n.strip_prefix('X'))
            .and_then(|s| s.parse::<u32>().ok())
        else {
            continue;
        };
        #[cfg(unix)]
        let is_own = entry.metadata().map(|m| m.uid() == uid).unwrap_or(false);
        #[cfg(not(unix))]
        let is_own = true;
        if is_own {
            own_displays.push(num);
        } else {
            other_displays.push(num);
        }
    }
    own_displays.sort_unstable();
    other_displays.sort_unstable();
    let num = own_displays
        .first()
        .or_else(|| other_displays.first())
        .copied()?;
    Some((format!(":{num}"), default_xauth()))
}

#[cfg(not(test))]
pub(crate) fn materialize_helper() -> Option<PathBuf> {
    let base = std::env::var_os("XDG_CACHE_HOME")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .or_else(|| dirs::home_dir().map(|h| h.join(".cache")))?;
    let dir = base.join("tinyatb");
    std::fs::create_dir_all(&dir).ok()?;
    let path = dir.join("xtest_answer.py");
    let current = std::fs::read_to_string(&path).ok();
    if current.as_deref() != Some(XTEST_HELPER_PY) {
        let tmp = dir.join(format!("xtest_answer.py.tmp.{}", std::process::id()));
        std::fs::write(&tmp, XTEST_HELPER_PY).ok()?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o700));
        }
        std::fs::rename(&tmp, &path).ok()?;
    }
    Some(path)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StepResult {
    Done,
    Failed,
}

#[cfg(not(test))]
fn kill_and_reap(mut child: std::process::Child) {
    let _ = child.kill();
    let _ = child.wait();
}

#[cfg(not(test))]
fn run_helper_bounded(args: &[&str], budget: Duration) -> (StepResult, String) {
    use std::io::Read as _;
    let Some(helper) = materialize_helper() else {
        return (StepResult::Failed, String::new());
    };
    let mut cmd = Command::new("python3");
    cmd.arg(&helper)
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    fill_x_env(&mut cmd);
    let Ok(mut child) = cmd.spawn() else {
        return (StepResult::Failed, String::new());
    };
    let deadline = std::time::Instant::now() + budget;
    loop {
        match child.try_wait() {
            Ok(Some(status)) => {
                let mut out = String::new();
                if let Some(mut stdout) = child.stdout.take() {
                    let _ = stdout.read_to_string(&mut out);
                }
                return if status.success() {
                    (StepResult::Done, out)
                } else {
                    (StepResult::Failed, out)
                };
            }
            Ok(None) if std::time::Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(20));
            }
            _ => {
                kill_and_reap(child);
                return (StepResult::Failed, String::new());
            }
        }
    }
}

#[cfg(test)]
thread_local! {
    pub(crate) static XTEST_STEPS: std::cell::RefCell<Vec<String>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

#[cfg(test)]
pub(crate) fn take_recorded_xtest_steps() -> Vec<String> {
    XTEST_STEPS.with(|s| std::mem::take(&mut *s.borrow_mut()))
}

#[cfg(test)]
fn run_xtest_step(args: &[&str]) -> StepResult {
    let mode = std::env::var("TINYATB_TEST_XTEST").unwrap_or_default();
    if mode.is_empty() || mode == "unreachable" {
        return StepResult::Failed;
    }
    let step = args.first().copied().unwrap_or_default();
    if mode == format!("fail-{step}") {
        return StepResult::Failed;
    }
    XTEST_STEPS.with(|s| s.borrow_mut().push(args.join(" ")));
    StepResult::Done
}

struct SessionPts {
    #[cfg_attr(test, allow(dead_code))]
    terminal: crate::agy::SessionTerminal,
    #[cfg(not(test))]
    file: std::fs::File,
}

impl SessionPts {
    #[cfg(not(test))]
    fn open(terminal: &crate::agy::SessionTerminal) -> Option<Self> {
        use std::os::unix::fs::OpenOptionsExt as _;
        if crate::agy::process_start_ticks(terminal.pid).as_deref() != Some(terminal.start.as_str())
        {
            return None;
        }
        let file = std::fs::OpenOptions::new()
            .append(true)
            .custom_flags(libc::O_NONBLOCK | libc::O_NOCTTY)
            .open(&terminal.tty)
            .ok()?;
        let pts = Self {
            terminal: terminal.clone(),
            file,
        };
        pts.still_session().then_some(pts)
    }

    #[cfg(not(test))]
    fn still_session(&self) -> bool {
        use std::os::unix::fs::{FileTypeExt as _, MetadataExt as _};
        let pid = self.terminal.pid;
        let same_incarnation = || {
            crate::agy::process_start_ticks(pid).as_deref() == Some(self.terminal.start.as_str())
        };
        let Ok(ours) = self.file.metadata() else {
            return false;
        };
        if !ours.file_type().is_char_device() || !same_incarnation() {
            return false;
        }
        let held = [0u32, 1, 2].iter().any(|fd| {
            std::fs::metadata(format!("/proc/{pid}/fd/{fd}"))
                .is_ok_and(|meta| meta.file_type().is_char_device() && meta.rdev() == ours.rdev())
        });
        held && same_incarnation()
    }

    #[cfg(not(test))]
    fn write(&self, _step: &str, bytes: &[u8]) -> bool {
        use std::io::Write as _;
        let mut written = 0usize;
        let deadline = std::time::Instant::now() + Duration::from_millis(300);
        while written < bytes.len() {
            match (&self.file).write(&bytes[written..]) {
                Ok(0) => return false,
                Ok(n) => written += n,
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    if std::time::Instant::now() >= deadline {
                        return false;
                    }
                    std::thread::sleep(Duration::from_millis(10));
                }
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(_) => return false,
            }
        }
        true
    }

    #[cfg(test)]
    fn open(terminal: &crate::agy::SessionTerminal) -> Option<Self> {
        if std::env::var("TINYATB_TEST_PTS_MOVED").as_deref() == Ok("1") {
            return None;
        }
        Some(Self {
            terminal: terminal.clone(),
        })
    }

    #[cfg(test)]
    fn still_session(&self) -> bool {
        std::env::var("TINYATB_TEST_PTS_LEAVES").as_deref() != Ok("1")
    }

    #[cfg(test)]
    fn write(&self, step: &str, _bytes: &[u8]) -> bool {
        run_xtest_step(&[step]) == StepResult::Done
    }
}

struct TitleMark<'a> {
    pts: &'a SessionPts,
    text: String,
    set_incomplete: bool,
}

impl<'a> TitleMark<'a> {
    fn set(pts: &'a SessionPts) -> Option<Self> {
        let text = title_mark_text()?;
        if !pts.write("push", b"\x1b[22;2t") {
            let _ = pts.write("cancel", b"\x18");
            return None;
        }
        let mut mark = Self {
            pts,
            text,
            set_incomplete: true,
        };
        let osc = format!("\x1b]2;{}\x07", mark.text);
        if !pts.write("set", osc.as_bytes()) {
            return None;
        }
        mark.set_incomplete = false;
        Some(mark)
    }
}

impl Drop for TitleMark<'_> {
    fn drop(&mut self) {
        if self.set_incomplete {
            let _ = self.pts.write("cancel+pop", b"\x18\x1b[23;2t");
        } else {
            let _ = self.pts.write("pop", b"\x1b[23;2t");
        }
    }
}

fn title_mark_text() -> Option<String> {
    #[cfg(test)]
    {
        Some("tinyatb-mark".to_string())
    }
    #[cfg(not(test))]
    {
        crate::agy::generate_session_uuid().ok().map(|id| {
            format!(
                "tinyatb-{}",
                id.replace('-', "").get(..16).unwrap_or_default()
            )
        })
    }
}

#[cfg(not(test))]
fn run_xtest_find(mark: &str) -> Option<i64> {
    match run_helper_bounded(&["find", mark], Duration::from_millis(2_500)) {
        (StepResult::Done, out) => out.trim().parse::<i64>().ok(),
        _ => None,
    }
}

#[cfg(test)]
fn run_xtest_find(mark: &str) -> Option<i64> {
    (run_xtest_step(&["find", mark]) == StepResult::Done).then_some(0x2a526d7)
}

#[cfg(not(test))]
fn run_xtest_focus(window: &str, mark: &str) -> StepResult {
    run_helper_bounded(&["focus", window, mark], Duration::from_millis(4_500)).0
}

#[cfg(test)]
fn run_xtest_focus(window: &str, mark: &str) -> StepResult {
    run_xtest_step(&["focus", window, mark])
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BatchPass {
    NothingTyped,
    TypedNoEnter,
    Entered,
    PcKey { typed: bool },
    NoFence,
}

#[cfg(not(test))]
fn batch_typing_budget(tokens: &str) -> Duration {
    let count = if tokens == "NOP" {
        1
    } else {
        tokens.split(',').count()
    };
    let paste_extra_ms = tokens.split(',').filter(|t| t.starts_with("P:")).count() as u64 * 1_000;
    Duration::from_millis(2_500 + count as u64 * 350 + paste_extra_ms)
}

#[cfg(not(test))]
fn run_batch_pass(
    window: &str,
    mark: &str,
    tokens: &str,
    on_ready: &dyn Fn() -> bool,
    on_typed: &dyn Fn() -> bool,
) -> BatchPass {
    use std::io::{BufRead as _, Write as _};
    let Some(helper) = materialize_helper() else {
        return BatchPass::NothingTyped;
    };
    let mut cmd = Command::new("python3");
    cmd.arg(&helper)
        .args(["batch", window, mark, tokens])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    fill_x_env(&mut cmd);
    let Ok(mut child) = cmd.spawn() else {
        return BatchPass::NothingTyped;
    };
    let (Some(mut stdin), Some(stdout)) = (child.stdin.take(), child.stdout.take()) else {
        kill_and_reap(child);
        return BatchPass::NothingTyped;
    };
    let (tx, rx) = std::sync::mpsc::channel::<String>();
    std::thread::spawn(move || {
        for line in std::io::BufReader::new(stdout).lines() {
            let Ok(line) = line else { break };
            if tx.send(line.trim().to_string()).is_err() {
                break;
            }
        }
    });
    let wait_for = |word: &str, budget: Duration| -> Option<bool> {
        let deadline = std::time::Instant::now() + budget;
        loop {
            let left = deadline.saturating_duration_since(std::time::Instant::now());
            if left.is_zero() {
                return None;
            }
            match rx.recv_timeout(left) {
                Ok(line) if line == word => return Some(true),
                Ok(_) => continue,
                Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => return Some(false),
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => return None,
            }
        }
    };
    let exit_code = |child: &mut std::process::Child| -> Option<i32> {
        let deadline = std::time::Instant::now() + Duration::from_secs(3);
        loop {
            match child.try_wait() {
                Ok(Some(status)) => return status.code(),
                Ok(None) if std::time::Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(20));
                }
                _ => return None,
            }
        }
    };
    match wait_for("ready", Duration::from_secs(4)) {
        Some(true) => {}
        Some(false) => {
            return match exit_code(&mut child) {
                Some(1) => BatchPass::NoFence,
                _ => BatchPass::NothingTyped,
            };
        }
        None => {
            kill_and_reap(child);
            return BatchPass::NoFence;
        }
    }
    if !on_ready() {
        let _ = stdin.write_all(b"abort\n");
        drop(stdin);
        if exit_code(&mut child).is_none() {
            kill_and_reap(child);
        }
        return BatchPass::NothingTyped;
    }
    if stdin
        .write_all(b"go\n")
        .and_then(|_| stdin.flush())
        .is_err()
    {
        kill_and_reap(child);
        return BatchPass::NothingTyped;
    }
    match wait_for("typed", batch_typing_budget(tokens)) {
        Some(true) => {}
        Some(false) => {
            return match exit_code(&mut child) {
                Some(13) => BatchPass::PcKey { typed: false },
                Some(4) | Some(6) | Some(3) | Some(1) | Some(2) => BatchPass::NothingTyped,
                Some(_) => BatchPass::PcKey { typed: true },
                None => {
                    kill_and_reap(child);
                    let _ = run_helper_bounded(&["release"], Duration::from_secs(2));
                    BatchPass::PcKey { typed: true }
                }
            };
        }
        None => {
            kill_and_reap(child);
            let _ = run_helper_bounded(&["release"], Duration::from_secs(2));
            return BatchPass::PcKey { typed: true };
        }
    }
    let word: &[u8] = if on_typed() { b"enter\n" } else { b"abort\n" };
    if stdin.write_all(word).and_then(|_| stdin.flush()).is_err() {
        kill_and_reap(child);
        return BatchPass::TypedNoEnter;
    }
    drop(stdin);
    match exit_code(&mut child) {
        Some(0) => BatchPass::Entered,
        Some(11) => BatchPass::TypedNoEnter,
        Some(_) => BatchPass::PcKey { typed: true },
        None => {
            kill_and_reap(child);
            let _ = run_helper_bounded(&["release"], Duration::from_secs(2));
            BatchPass::PcKey { typed: true }
        }
    }
}

#[cfg(test)]
fn run_batch_pass(
    window: &str,
    mark: &str,
    tokens: &str,
    on_ready: &dyn Fn() -> bool,
    on_typed: &dyn Fn() -> bool,
) -> BatchPass {
    let mode = std::env::var("TINYATB_TEST_XTEST").unwrap_or_default();
    if mode.is_empty() || mode == "unreachable" || mode == "fail-batch" {
        return BatchPass::NothingTyped;
    }
    if mode == "batch-nofence" {
        return BatchPass::NoFence;
    }
    if !on_ready() {
        return BatchPass::NothingTyped;
    }
    match mode.as_str() {
        "batch-stop" => return BatchPass::NothingTyped,
        "batch-pc" => return BatchPass::PcKey { typed: false },
        "batch-pc-typed" => return BatchPass::PcKey { typed: true },
        _ => {}
    }
    XTEST_STEPS.with(|s| {
        s.borrow_mut()
            .push(format!("batch {window} {mark} {tokens}"))
    });
    if !on_typed() {
        return BatchPass::TypedNoEnter;
    }
    if mode == "fail-enter" {
        return BatchPass::PcKey { typed: true };
    }
    XTEST_STEPS.with(|s| s.borrow_mut().push(format!("enter {window} {mark}")));
    BatchPass::Entered
}

/// Drive `picks` into `terminal`'s X11 window for `thread_id` under `gates`.
pub(crate) fn inject_via_xtest(
    _thread_id: &str,
    terminal: &crate::agy::SessionTerminal,
    picks: &[TabPick],
    gates: &XtestGates<'_>,
    on_pc_key: &dyn Fn(),
) -> InjectOutcome {
    let Some(tokens) = compile_agy_batch_tokens(picks) else {
        return InjectOutcome::Unreachable;
    };
    if !(gates.still_open)() {
        return InjectOutcome::Unreachable;
    }
    let Some(pts) = SessionPts::open(terminal) else {
        return InjectOutcome::Unreachable;
    };
    let Some(mark) = TitleMark::set(&pts) else {
        return InjectOutcome::Unreachable;
    };
    let Some(found_wid) = run_xtest_find(&mark.text) else {
        return InjectOutcome::Unreachable;
    };
    let window = found_wid.to_string();
    if !(gates.still_open)() || !pts.still_session() {
        return InjectOutcome::Unreachable;
    }
    if run_xtest_focus(&window, &mark.text) != StepResult::Done {
        return InjectOutcome::Unreachable;
    }
    let claimed = std::cell::Cell::new(false);
    let pass = run_batch_pass(
        &window,
        &mark.text,
        &tokens,
        &|| {
            if !pts.still_session() || !(gates.still_open)() {
                return false;
            }
            let ok = (gates.claim)();
            claimed.set(ok);
            ok
        },
        &|| pts.still_session() && (gates.still_ours)(),
    );
    match pass {
        BatchPass::Entered => InjectOutcome::Delivered,
        BatchPass::TypedNoEnter => InjectOutcome::SubmitPending,
        BatchPass::NothingTyped => {
            if claimed.get() {
                (gates.release)();
            }
            InjectOutcome::Unreachable
        }
        BatchPass::NoFence => {
            on_pc_key();
            if claimed.get() {
                (gates.release)();
            }
            InjectOutcome::Unreachable
        }
        BatchPass::PcKey { typed: false } => {
            on_pc_key();
            if claimed.get() {
                (gates.release)();
            }
            InjectOutcome::Unreachable
        }
        BatchPass::PcKey { typed: true } => {
            on_pc_key();
            InjectOutcome::PartlyTyped
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compile_tokens_handles_single_multi_writein_and_skip() {
        // 1-question single-select option 0 -> NOP (final Return submits option 0)
        assert_eq!(
            compile_agy_batch_tokens(&[TabPick::Single(0)]).as_deref(),
            Some("NOP")
        );
        // 1-question single-select option 3 -> D,D,D
        assert_eq!(
            compile_agy_batch_tokens(&[TabPick::Single(3)]).as_deref(),
            Some("D,D,D")
        );
        // 1-question multi-select [2, 0, 4] -> S,D,D,S,D,D,S
        assert_eq!(
            compile_agy_batch_tokens(&[TabPick::Multi(vec![2, 0, 4])]).as_deref(),
            Some("S,D,D,S,D,D,S")
        );
        // 2-question batch: Q0 write-in "ok" (options_len=2), Q1 skipped single-select (options_len=3)
        assert_eq!(
            compile_agy_batch_tokens(&[
                TabPick::WriteIn {
                    text: "ok".to_string(),
                    options_len: 2,
                },
                TabPick::Skip {
                    multi_select: false,
                    options_len: 3,
                },
            ])
            .as_deref(),
            Some("D,D,E,P:6f6b,E,D,D,D,E")
        );
    }

    #[test]
    fn session_env_rejects_ssh_tmux_screen_wayland_and_missing_display() {
        use std::collections::HashMap;
        let check = |pairs: &[(&str, &str)]| -> bool {
            let map: HashMap<&str, String> =
                pairs.iter().map(|(k, v)| (*k, (*v).to_string())).collect();
            session_env_supports_x11_window(&|k| map.get(k).cloned())
        };
        assert!(!check(&[]), "missing DISPLAY must reject");
        assert!(check(&[("DISPLAY", ":1"), ("XDG_SESSION_TYPE", "x11")]));
        assert!(!check(&[
            ("DISPLAY", ":1"),
            ("TMUX", "/tmp/tmux-1000/default,1,0")
        ]));
        assert!(!check(&[("DISPLAY", ":1"), ("STY", "1234.pts-0.host")]));
        assert!(!check(&[
            ("DISPLAY", ":1"),
            ("SSH_CONNECTION", "10.0.0.1 555 10.0.0.2 22")
        ]));
        assert!(!check(&[("DISPLAY", ":1"), ("SSH_TTY", "/dev/pts/3")]));
        assert!(!check(&[
            ("DISPLAY", ":1"),
            ("WAYLAND_DISPLAY", "wayland-0")
        ]));
        assert!(!check(&[
            ("DISPLAY", ":1"),
            ("XDG_SESSION_TYPE", "wayland")
        ]));
    }
}
