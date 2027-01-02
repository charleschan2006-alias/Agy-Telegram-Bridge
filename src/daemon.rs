use anyhow::{bail, Context, Result};
use fs2::FileExt;
use rusqlite::Connection;
use serde_json::{json, Value};
use std::env;
use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::thread;
use std::time::{Duration, Instant};

use crate::agy::{
    filter_watch_events, parse_event_filter, read_bridge_turn_result, start_agy_watch_receiver,
    sync_state_from_sessions, turn_log_tail, watch_events_from_sync_result,
    watch_thread_error_event,
};
use crate::state::{
    create_state_db, delete_setting, deliver_due_outbound_events, enqueue_outbound_event,
    get_setting_text, mark_bridge_turn_finished, pending_outbound_count, prune_state_logs,
    record_transport_delivery, set_setting_text, should_emit_for_away_window, state_db_path,
    transport_delivered_at, BridgeTurn, OutboxDeliverySummary,
};
use crate::telegram::{
    deliver_telegram_event, extend_telegram_typing_indicator, process_telegram_updates,
    refresh_telegram_typing_indicators, telegram_set_my_commands,
};
use crate::{
    daemon_config_path, load_daemon_config, notification_event_id, now_millis, shell_quote,
    state_dir_path, DaemonConfig,
};

#[derive(Debug, Clone)]
pub(crate) struct DaemonServiceSpec {
    pub(crate) service_path: PathBuf,
    pub(crate) stdout_log: PathBuf,
    pub(crate) stderr_log: PathBuf,
    pub(crate) unit_name: String,
    pub(crate) contents: String,
    pub(crate) install_command: String,
    pub(crate) uninstall_command: String,
    pub(crate) start_command: String,
    pub(crate) stop_command: String,
    pub(crate) status_command: String,
}

pub(crate) const DEFAULT_DAEMON_LABEL: &str = "tinyatb";
const DAEMON_PRUNE_INTERVAL_MS: u64 = 10 * 60 * 1000;
const DAEMON_LOCK_TIMEOUT: Duration = Duration::from_secs(2);

struct DaemonLock {
    file: fs::File,
}

impl Drop for DaemonLock {
    fn drop(&mut self) {
        let _ = FileExt::unlock(&self.file);
    }
}

fn daemon_lock_path() -> Result<PathBuf> {
    Ok(state_db_path()?.with_file_name("daemon.lock"))
}

pub(crate) fn spawn_lock_path() -> Result<PathBuf> {
    Ok(state_db_path()?.with_file_name("spawn.lock"))
}

/// SHARED lock every spawner holds across create→register→spawn, so a
/// teardown holding it EXCLUSIVELY is provably alone: no daemon `/new` and
/// no CLI `new/reply` can slip a fresh turn in between the sweep and the
/// ledger deletion.
#[cfg_attr(test, allow(dead_code))]
pub(crate) fn hold_spawn_lock_shared() -> Result<fs::File> {
    let path = spawn_lock_path()?;
    let file = fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(&path)
        .with_context(|| format!("failed to open spawn lock at {}", path.display()))?;
    match FileExt::try_lock_shared(&file) {
        Ok(()) => Ok(file),
        Err(error) if error.kind() == ErrorKind::WouldBlock => {
            bail!("bridge maintenance (reset/uninstall) is in progress; try again shortly")
        }
        Err(error) => {
            Err(error).with_context(|| format!("failed to lock spawn lock at {}", path.display()))
        }
    }
}

/// The teardown side: EXCLUSIVE, bounded wait, held by the caller through
/// the sweep and the deletion.
pub(crate) fn hold_spawn_lock_exclusive(wait: Duration) -> Result<fs::File> {
    let path = spawn_lock_path()?;
    let file = fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(&path)
        .with_context(|| format!("failed to open spawn lock at {}", path.display()))?;
    let started = Instant::now();
    loop {
        match FileExt::try_lock_exclusive(&file) {
            Ok(()) => return Ok(file),
            Err(error) if error.kind() == ErrorKind::WouldBlock => {
                if started.elapsed() >= wait {
                    bail!("a spawn is still in flight (spawn lock busy); try again");
                }
                thread::sleep(Duration::from_millis(100));
            }
            Err(error) => {
                return Err(error)
                    .with_context(|| format!("failed to lock spawn lock at {}", path.display()))
            }
        }
    }
}

fn acquire_daemon_lock() -> Result<DaemonLock> {
    let path = daemon_lock_path()?;
    let file = fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(&path)
        .with_context(|| format!("failed to open daemon lock at {}", path.display()))?;
    let started = Instant::now();
    loop {
        match FileExt::try_lock_exclusive(&file) {
            Ok(()) => return Ok(DaemonLock { file }),
            Err(error) if error.kind() == ErrorKind::WouldBlock => {
                if started.elapsed() >= DAEMON_LOCK_TIMEOUT {
                    bail!(
                        "another daemon instance is already running (lock: {})",
                        path.display()
                    );
                }
                thread::sleep(Duration::from_millis(100));
            }
            Err(error) => {
                return Err(error).with_context(|| {
                    format!("failed to lock daemon instance at {}", path.display())
                })
            }
        }
    }
}

pub(crate) fn daemon_lock_free() -> Result<bool> {
    let path = daemon_lock_path()?;
    let file = match fs::OpenOptions::new().read(true).write(true).open(&path) {
        Ok(file) => file,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(true),
        Err(error) => {
            return Err(error)
                .with_context(|| format!("failed to open daemon lock at {}", path.display()))
        }
    };
    match FileExt::try_lock_exclusive(&file) {
        Ok(()) => Ok(true),
        Err(error) if error.kind() == ErrorKind::WouldBlock => Ok(false),
        Err(error) => {
            Err(error).with_context(|| format!("failed to probe daemon lock at {}", path.display()))
        }
    }
}

fn event_observed_at(event: &Value) -> Option<u64> {
    event
        .get("updatedAt")
        .and_then(Value::as_u64)
        .or_else(|| event.get("observedAt").and_then(Value::as_u64))
        .or_else(|| event.pointer("/thread/updatedAt").and_then(Value::as_u64))
}

fn should_enqueue_away_notification(conn: &Connection, event: &Value) -> Result<bool> {
    let away_status = crate::get_away_mode(conn)?;
    if !away_notifications_enabled_from_status(&away_status) {
        return Ok(false);
    }
    let away_started_at = away_status.get("awayStartedAt").and_then(Value::as_u64);
    Ok(should_emit_for_away_window(
        away_started_at,
        event_observed_at(event),
    ))
}

/// Is this event the 60s idle reminder repeating what the user was already
/// sent? True only when BOTH ends of the echo are positively identified:
/// the current wait must literally be an `idle_prompt` notification (the
/// prompt's raw notification_type — the folded "reply" kind also covers
/// `agent_needs_input` and MCP elicitations, which are genuine questions
/// that may fire right after a completion while lastPreview still shows the
/// completion text), and its preview must EXACTLY match a completion push
/// delivered to the same thread moments ago (type and recency constraints
/// live in `last_delivered_completion_preview`). Anything unknown or
/// mismatched keeps the notification — fail open to noise, never to
/// silence.
fn redundant_idle_reminder(
    conn: &Connection,
    event: &Value,
    thread_id: Option<&str>,
    now: u64,
) -> Result<bool> {
    if event.get("type").and_then(Value::as_str) != Some("thread_waiting") {
        return Ok(false);
    }
    let notification_type = event
        .pointer("/thread/pendingPrompt/notificationType")
        .and_then(Value::as_str);
    if notification_type != Some("idle_prompt") {
        return Ok(false);
    }
    let Some(thread_id) = thread_id else {
        return Ok(false);
    };
    let preview = event
        .get("lastPreview")
        .or_else(|| event.pointer("/thread/lastPreview"))
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or("");
    if preview.is_empty() {
        return Ok(false);
    }
    Ok(
        crate::state::last_delivered_completion_preview(conn, thread_id, now)?.as_deref()
            == Some(preview),
    )
}

pub(crate) fn enqueue_daemon_notification_events(
    conn: &Connection,
    events: &[Value],
    now: u64,
) -> Result<usize> {
    let mut enqueued = 0usize;
    for event in events {
        // An answer owed to a Telegram message injected into a live session
        // is bridge traffic: it bypasses the away gate and survives /back,
        // like any other reply the user asked for from their phone.
        let thread_id = crate::event_thread_id(event);
        let event_at = event_observed_at(event);
        // EVERY decision about this event is taken inside one IMMEDIATE
        // transaction, the debt included. Asking "is an answer owed?" before
        // the transaction and settling it inside was a read of a value
        // another writer could still change: two completions both read the
        // same open debt, each declared itself the promised answer, and the
        // user was pushed the same reply twice.
        let tx =
            rusqlite::Transaction::new_unchecked(conn, rusqlite::TransactionBehavior::Immediate)?;
        // Any event from a session that owes an answer is bridge traffic —
        // a session asked from the phone may answer with a question of its
        // own, and dropping that unless away mode happens to be on would
        // strand the user mid-conversation. Only a COMPLETION may settle the
        // debt, and settling it is what makes this event the promised reply.
        let debt_open = match thread_id.as_deref() {
            Some(thread_id) => crate::state::live_injection_pending(&tx, thread_id, event_at, now)?,
            None => false,
        };
        let claimed = match thread_id.as_deref() {
            Some(thread_id)
                if event.get("type").and_then(Value::as_str) == Some("thread_completed") =>
            {
                crate::state::consume_live_injection(&tx, thread_id, event_at, now)?
            }
            _ => false,
        };
        let owed = debt_open || claimed;
        if !owed && !should_enqueue_away_notification(&tx, event)? {
            continue;
        }
        // Antigravity fires an idle reminder 60s after every turn ends, carrying
        // the SAME text as the completion push a minute earlier — the user
        // reads every answer twice. An idle wait whose preview matches the
        // last delivered push adds nothing: drop it. Approval waits and
        // owed bridge answers are never suppressed.
        if !owed && redundant_idle_reminder(&tx, event, thread_id.as_deref(), now)? {
            eprintln!(
                "tinyatb: suppressed redundant idle reminder for {}",
                thread_id.as_deref().unwrap_or("?")
            );
            continue;
        }
        // The delivery marker and the outbound row are ONE decision. Written
        // apart (marker during the sync, row here), a failure in between left
        // the marker standing and the row missing — and the marker then
        // silenced every retry, so the notification was lost permanently.
        let first_time = crate::state::record_delivery(
            &tx,
            &crate::notification_event_id(event),
            thread_id.as_deref().unwrap_or(""),
            event.get("type").and_then(Value::as_str).unwrap_or("event"),
            now,
        )?;
        if !first_time {
            continue;
        }
        let inserted =
            enqueue_outbound_event(&tx, event, now, if owed { "bridge" } else { "away" })?;
        // Nothing to settle down here any more: the claim IS the question,
        // and it was asked above. Nothing to undo on the way out either —
        // every `continue` drops the transaction, so a debt claimed by a
        // push that did not happen rolls back with it and the next
        // completion can still claim it.
        tx.commit()?;
        if inserted {
            enqueued += 1;
        }
    }
    Ok(enqueued)
}

const BRIDGE_TURN_FAILURE_GRACE_MS: u64 = 10_000;
/// Absolute backstop: exceeds the 24-hour overnight `WINDOWLESS_APPROVAL_WAIT`
/// window by 2 hours so sleeping remote approvals and `ask_question` prompts
/// never get reaped before their own 24-hour deadline.
pub(crate) const BRIDGE_TURN_MAX_RUNTIME_MS: u64 = 26 * 60 * 60 * 1000;

fn bridge_turn_process_alive(pid: Option<u32>) -> bool {
    let Some(pid) = pid.filter(|pid| *pid > 0) else {
        return false;
    };
    Command::new("kill")
        .arg("-0")
        .arg(pid.to_string())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .map(|status| status.success())
        .unwrap_or(false)
}

/// Thread context for rendering a bridge-turn message (display name, project).
fn bridge_turn_thread_json(conn: &Connection, turn: &BridgeTurn, preview: &str) -> Result<Value> {
    use rusqlite::OptionalExtension;
    let (name, cwd): (Option<String>, Option<String>) = conn
        .query_row(
            "SELECT name, cwd FROM threads_cache WHERE thread_id = ?1",
            rusqlite::params![turn.thread_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?
        .unwrap_or((None, None));
    let project = crate::projects::derive_project_label(cwd.as_deref());
    let display_name = crate::state::derive_thread_display_name(
        name.as_deref(),
        project.as_deref(),
        None,
        &turn.thread_id,
    );
    Ok(json!({
        "threadId": turn.thread_id,
        "name": name,
        "displayName": display_name,
        "project": project,
        "cwd": cwd,
        "lastPreview": preview
    }))
}

/// Apply a "this turn is dead" verdict that was formed from a snapshot.
///
/// The verdict must be CLAIMED before it is announced, because the snapshot
/// can be stale in one dangerous way: a turn read as `pid NULL` (registered,
/// identity not yet written) whose identity write lands in between. The old
/// order — enqueue the failure notice, then unconditionally write `failed` —
/// would close a turn whose caller was just told "started": its token then
/// points at a failed row, every gated call gets denied, and the eventual
/// answer is never delivered. `claim_bridge_turn_failure` re-asserts
/// `pid IS NULL` for exactly that verdict, so losing the race skips both the
/// write and the notice; the turn is simply still running.
///
/// The verdict's side effects are ordered for CRASH consistency, because the
/// terminal status is unrecoverable the moment it commits — a settled turn
/// is invisible to every future `list_running_bridge_turns` scan:
/// - the kill runs BEFORE anything commits. Dying right after it leaves the
///   turn `running`, and the next cycle re-judges the timeout and repeats
///   the (idempotent) kill — whereas a committed `expired` with the process
///   alive would orphan it forever;
/// - the claim and the failure notice commit in ONE transaction. Dying (or
///   an enqueue error) between them can therefore not produce a settled
///   turn whose user was never told: the claim rolls back, the turn stays
///   `running`, and the next cycle retries the whole verdict.
///
/// Returns whether the failure was claimed (false = verdict dropped).
/// Drive a turn the user asked to stop towards a settled state.
///
/// `/stop` records the intent and signals, but it cannot be the place that
/// PROVES the process died: it may crash before signalling, the leader may
/// die while a grandchild keeps working, or it may be killed between the
/// kill and the settle. Recovery therefore lives here, in the loop that runs
/// every cycle, and it has exactly three answers:
///  - group provably gone → settle as `stopped`, and close the prompts and
///    queued buttons the turn owned, in ONE transaction;
///  - group still alive → signal again (the kill is idempotent) and wait;
///  - cannot tell → stay `stopping`. Never settle on ignorance; a settled
///    turn is invisible to this loop forever after.
fn advance_stopping_turn(
    conn: &Connection,
    turn: &crate::state::BridgeTurn,
    now: u64,
) -> Result<bool> {
    use crate::agy::{KillOutcome, Liveness};
    // Owned dialogs die at the INTENT, not at the settle — `/stop` closes
    // them in its own transaction, and creation refuses owners that are not
    // running. Rows written by an older binary (or an interrupted recovery)
    // may still carry open prompts, so every pass re-closes idempotently:
    // stopping turns are rare and the sweep is a no-op when clean.
    {
        let tx = conn.unchecked_transaction()?;
        crate::state::settle_prompts_for_turn(&tx, &turn.turn_id, now)?;
        tx.commit()?;
    }
    // The ownership object outranks every pid-derived probe: `populated`
    // is a kernel fact about OUR object, immune to reuse and recycling.
    let cgroup = turn
        .cgroup_path
        .as_deref()
        .and_then(|path| crate::agy::turn_cgroup::validated(path, &turn.turn_id));
    let group = match &cgroup {
        Some(dir) => match crate::agy::turn_cgroup::populated(dir) {
            Some(true) => Liveness::Alive,
            Some(false) => Liveness::Ended,
            None => Liveness::Unknown,
        },
        None => match turn.pgid {
            Some(pgid) => crate::agy::group_liveness(pgid),
            // No persisted group id: nothing here can be proven, and
            // guessing `pid` as the group would risk signalling an
            // unrelated one.
            None => Liveness::Unknown,
        },
    };
    match group {
        Liveness::Alive => {
            // Idempotent — but not free: an attempt can hold this loop for
            // ~2s of confirmation, so re-kills back off exponentially
            // (1s → 64s cap) instead of burning that cost every cycle
            // against a group that shrugs KILL off (uninterruptible IO, a
            // descendant under another uid).
            let (attempts, last) = crate::state::stop_attempt_state(conn, &turn.turn_id)?;
            let delay_ms = 1_000u64 << attempts.min(6);
            // `last <= now` fails OPEN on wall-clock regression: a stamp
            // from the future would otherwise freeze retries until the
            // clock catches back up.
            if last <= now && now < last.saturating_add(delay_ms) {
                return Ok(false);
            }
            crate::state::record_stop_attempt(conn, &turn.turn_id, now)?;
            let _ = crate::agy::kill_turn_process(turn);
            Ok(false)
        }
        Liveness::Unknown => Ok(false),
        Liveness::Ended => {
            let tx = conn.unchecked_transaction()?;
            // The terminal is chosen from PERSISTED intent, never guessed:
            // `stopping` status is the user's stop; a failure-flavoured
            // marker (2) is a spawn failure's cleanup — reporting that as
            // "已停止" claimed a stop the user never made.
            let (row_status, marker): (String, i64) = tx.query_row(
                "SELECT status, cleanup_pending FROM bridge_turns WHERE turn_id = ?1",
                rusqlite::params![turn.turn_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )?;
            let failure_cleanup = row_status != "stopping" && marker == 2;
            let terminal = if failure_cleanup { "failed" } else { "stopped" };
            let settled = crate::state::settle_supervised_turn(&tx, &turn.turn_id, terminal, now)?;
            if settled {
                crate::state::settle_prompts_for_turn(&tx, &turn.turn_id, now)?;
                // The final confirmation, in the SAME transaction as the
                // settle: a stop that was only confirmed by this recovery
                // loop would otherwise end silently — the `/stop` reply
                // already said "unconfirmed" and nothing else would follow.
                // Undelivered pre-final chatter is withdrawn first: retried
                // out of order it would arrive AFTER this terminal answer.
                crate::state::withdraw_undelivered_stop_chatter(&tx, &turn.turn_id, now)?;
                let label = crate::telegram::short_thread_id(&turn.thread_id);
                let mut event = if failure_cleanup {
                    json!({
                        "type": "thread_error",
                        "threadId": turn.thread_id,
                        "observedAt": now,
                        "eventKey": format!("cleanup-settled:{}", turn.turn_id),
                        "message": format!(
                            "🧵 {label} — 启动失败的回合已清理完毕（进程组确认退出，按失败结算）"
                        ),
                    })
                } else {
                    json!({
                        "type": "bridge_notice",
                        "threadId": turn.thread_id,
                        "observedAt": now,
                        "eventKey": format!("stop-settled:{}", turn.turn_id),
                        "message": format!("🧵 {label} — 已停止（daemon 确认整组退出）"),
                    })
                };
                if let Some(rec) = turn.target_recipient.as_deref() {
                    event["targetRecipient"] = Value::String(rec.to_string());
                }
                enqueue_outbound_event(&tx, &event, now, "bridge")?;
            }
            // Supervision ends HERE either way: the group is provably
            // empty. (A row that was already terminal keeps its status;
            // only the marker is lifted.)
            crate::state::clear_cleanup_pending(&tx, &turn.turn_id)?;
            tx.commit()?;
            if let Some(dir) = &cgroup {
                // Emptiness is proven and settled; the object has served.
                // Removal refuses a non-empty directory by construction.
                let _ = crate::agy::turn_cgroup::remove(dir);
            }
            if settled {
                // Only once nothing is left running for this session.
                let others = crate::state::list_running_bridge_turns(conn)?;
                if !others.iter().any(|other| other.thread_id == turn.thread_id) {
                    let _ = crate::telegram::clear_typing_for_thread(conn, &turn.thread_id);
                }
            }
            let _ = KillOutcome::Terminated; // documents the state we reached
            Ok(settled)
        }
    }
}

/// How long a registered turn may sit with NO identity before the bridge
/// concludes the identity will never land. Normal spawns record it within
/// milliseconds; the unwinding paths within seconds. Generous on purpose.
const IDENTITY_GRACE_MS: u64 = 60_000;

/// A supervised turn with NO identity: nothing can be killed or probed,
/// and — decisively — nothing can be PROVEN. Sixty quiet seconds prove
/// only that the identity write is late, not that no process exists (the
/// CLI can die between a successful spawn and the write, leaving a live
/// group). So this NEVER settles: within the grace the row is left
/// entirely alone (a healthy newborn's first approval must survive the
/// tick), and past it the user is alarmed ONCE — the row stays visible
/// and supervised until something with evidence resolves it: the identity
/// handshake a gated tool call performs, the turn's own completion, or
/// the hard timeout.
fn alarm_identityless_turn(
    conn: &Connection,
    turn: &crate::state::BridgeTurn,
    now: u64,
) -> Result<()> {
    if now.saturating_sub(turn.started_at) <= IDENTITY_GRACE_MS {
        return Ok(());
    }
    let mut event = json!({
        "type": "thread_error",
        "threadId": turn.thread_id,
        "observedAt": now,
        "eventKey": format!("identityless-turn:{}", turn.turn_id),
        "message": format!(
            "🧵 {} 的进程身份仍未落库：无法监管也无法安全终止。回合保持可见，直到它自证身份（下一次工具调用）、自行完成或到达硬超时。若怀疑有失控进程请人工检查。",
            crate::telegram::short_thread_id(&turn.thread_id)
        ),
    });
    if let Some(rec) = turn.target_recipient.as_deref() {
        event["targetRecipient"] = Value::String(rec.to_string());
    }
    // Keyed once per turn; the outbox deduplicates re-attempts away.
    enqueue_outbound_event(conn, &event, now, "bridge")?;
    Ok(())
}

/// Reclaim ownership objects NO ROW references — the crash window between
/// `create` and the registration commit, or a red test run that panicked
/// before its cleanup, leaves a directory nobody will ever settle. The
/// name alone proves it is ours (it lives under our owner root and is
/// shaped `turn-*`), so an empty one is removed and a populated one is
/// killed first, loudly: work with no owning row is work nobody asked to
/// keep.
fn gc_orphan_turn_objects(conn: &Connection, grace: std::time::Duration) -> Result<()> {
    let Some(root) = crate::agy::turn_cgroup::owner_root() else {
        return Ok(());
    };
    let Ok(entries) = std::fs::read_dir(&root) else {
        return Ok(());
    };
    let prefix = crate::agy::turn_cgroup::instance_turn_prefix();
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        if !name.starts_with(&prefix) {
            continue;
        }
        // The GRACE is load-bearing twice over: a CLI in its create→register
        // window, and parallel tests owning rows in their own databases,
        // both look "unreferenced" for a moment. Crash orphans have all the
        // time in the world.
        let fresh = match entry
            .metadata()
            .and_then(|meta| meta.modified())
            .ok()
            .and_then(|modified| modified.elapsed().ok())
        {
            Some(age) => age < grace,
            // Unreadable age: err on the side of keeping it.
            None => true,
        };
        if fresh {
            continue;
        }
        let path = entry.path();
        let Some(path_str) = path.to_str() else {
            continue;
        };
        let referenced: i64 = conn.query_row(
            "SELECT COUNT(*) FROM bridge_turns WHERE cgroup_path = ?1",
            rusqlite::params![path_str],
            |row| row.get(0),
        )?;
        if referenced > 0 {
            continue;
        }
        if crate::agy::turn_cgroup::populated(&path) == Some(true) {
            eprintln!(
                "tinyatb: killing ORPHAN turn object {} — populated but referenced by no row",
                path.display()
            );
            let _ = crate::agy::turn_cgroup::kill(&path);
            if !crate::agy::turn_cgroup::confirmed_empty(&path, std::time::Duration::from_secs(2)) {
                continue;
            }
        }
        let _ = crate::agy::turn_cgroup::remove(&path);
    }
    Ok(())
}

/// Terminal settlement of a cgroup-owned turn: mark terminal AND set the
/// cleanup marker in ONE transaction, then kill the object and attempt a
/// quick confirmation. Confirmed → marker released, object removed. Not
/// confirmed → the marker keeps the row in the supervised loop until
/// `populated 0` is a fact. A turn's end means its whole tree's end —
/// including any background processes it started.
fn finish_turn_and_sweep(
    conn: &Connection,
    turn: &crate::state::BridgeTurn,
    status: &str,
    now: u64,
) -> Result<()> {
    let tx = conn.unchecked_transaction()?;
    mark_bridge_turn_finished(&tx, &turn.turn_id, status, now)?;
    // A finished turn's dialogs finish WITH it, atomically: the only other
    // sweeper is the stopping-recovery path, which a turn that terminates
    // cleanly (and proves empty in the quick window) never visits — its
    // approval rows and queued buttons would otherwise stay answerable.
    crate::state::settle_prompts_for_turn(&tx, &turn.turn_id, now)?;
    if turn.cgroup_path.is_some() {
        crate::state::set_cleanup_marker(&tx, &turn.turn_id)?;
    }
    tx.commit()?;
    sweep_terminal_turn_object(conn, turn, now)?;
    Ok(())
}

/// Kill the settled turn's object and, on a quick proof of emptiness,
/// release the marker and remove it. A missed confirmation leaves the
/// marker: the supervised loop owns the rest.
fn sweep_terminal_turn_object(
    conn: &Connection,
    turn: &crate::state::BridgeTurn,
    now: u64,
) -> Result<()> {
    let _ = now;
    let Some(dir) = turn
        .cgroup_path
        .as_deref()
        .and_then(|path| crate::agy::turn_cgroup::validated(path, &turn.turn_id))
    else {
        return Ok(());
    };
    let _ = crate::agy::turn_cgroup::kill(&dir);
    if crate::agy::turn_cgroup::confirmed_empty(&dir, std::time::Duration::from_secs(2)) {
        crate::state::clear_cleanup_pending(conn, &turn.turn_id)?;
        let _ = crate::agy::turn_cgroup::remove(&dir);
    }
    Ok(())
}

fn settle_dead_turn(
    conn: &Connection,
    turn: &crate::state::BridgeTurn,
    timed_out: bool,
    now: u64,
) -> Result<bool> {
    // Killing before the claim can in principle kill a turn whose claim then
    // loses (another writer settled it in between) — acceptable, and not
    // new: a process past the hard timeout is dead by fiat, and the old code
    // killed it unconditionally too.
    if timed_out && !turn.exited {
        // Outcome deliberately ignored here: a turn past the hard timeout is
        // dead by fiat and gets settled either way, which is the pre-existing
        // contract. `/stop` is the caller that must respect the outcome.
        let _ = crate::agy::kill_turn_process(turn);
    }
    let reason = if turn.exited {
        format!(
            "exited (status {}) without producing an answer",
            turn.exit_code
                .map(|code| code.to_string())
                .unwrap_or_else(|| "unknown".to_string())
        )
    } else if timed_out {
        "ran past the hard timeout without producing an answer".to_string()
    } else {
        "exited without producing an answer".to_string()
    };
    let tail = turn_log_tail(std::path::Path::new(&turn.log_path), 400);
    let mut event = json!({
        "type": "thread_error",
        "threadId": turn.thread_id,
        "observedAt": now,
        "eventKey": format!("bridge-turn-failed:{}", turn.turn_id),
        "message": format!(
            "The headless turn {reason}.\nLog tail:\n{}",
            if tail.is_empty() { "(empty log)".to_string() } else { tail }
        ),
    });
    if let Some(rec) = turn.target_recipient.as_deref() {
        event["targetRecipient"] = Value::String(rec.to_string());
    }
    let tx = conn.unchecked_transaction()?;
    // A timed-out turn is dead by fiat, not by snapshot evidence, so its
    // claim does not depend on the pid still being missing. Only the
    // "no pid ever recorded" verdict is snapshot-fragile.
    let pid_still_missing = turn.pid.is_none() && !turn.exited && !timed_out;
    let claimed = crate::state::claim_bridge_turn_failure(
        &tx,
        &turn.turn_id,
        if timed_out { "expired" } else { "failed" },
        now,
        pid_still_missing,
    )?;
    if claimed {
        enqueue_outbound_event(&tx, &event, now, "bridge")?;
        // The failed turn's dialogs close with it, atomically — this row
        // will not pass the stopping-recovery sweeper again.
        crate::state::settle_prompts_for_turn(&tx, &turn.turn_id, now)?;
        // A cgroup-owned turn's end is its whole TREE's end: the marker
        // commits with the terminal status, and the sweep (or the
        // supervised loop, if the quick confirmation misses) releases it
        // only on proven emptiness. Without this, a terminal row left a
        // populated object outside every future scan.
        if turn.cgroup_path.is_some() {
            crate::state::set_cleanup_marker(&tx, &turn.turn_id)?;
        }
    }
    tx.commit()?;
    if claimed {
        sweep_terminal_turn_object(conn, turn, now)?;
    }
    Ok(claimed)
}

/// Deliver answers of bridge-initiated turns from their own turn logs.
/// This is attribution by construction: the log is this turn's output, so a
/// concurrently active session cannot mislabel its own Stop as the answer.
/// Pushes bypass away gating and the events filter (origin 'bridge').
pub(crate) fn process_bridge_turns(
    conn: &Connection,
    config: &DaemonConfig,
    now: u64,
) -> Result<Value> {
    // Reap finished children first: this prevents zombies (which would fool
    // `kill -0`) and records authoritative exit facts for crash detection.
    for (turn_id, exit_code) in crate::agy::reap_finished_turn_processes() {
        crate::state::record_bridge_turn_exit(conn, &turn_id, exit_code)?;
    }
    // The SUPERVISED set, not just running/stopping: a cleanup-marked row
    // whose status a racing writer already made terminal still needs its
    // group probed until it is proven empty.
    let turns = crate::state::list_supervised_bridge_turns(conn)?;
    gc_orphan_turn_objects(conn, std::time::Duration::from_secs(600))?;
    let mut answered = 0usize;
    let mut failed = 0usize;
    let mut running = 0usize;
    for turn in turns {
        // A turn the user asked to stop follows its own path: it must not be
        // read for an answer (there will not be one worth pushing), and it
        // must not be reported as a failure. Its only question is whether the
        // process group is really gone yet.
        if crate::state::needs_stop_supervision(conn, &turn.turn_id)? {
            // Two very different supervised shapes, split on EVIDENCE. An
            // identity (pgid) to act on means real cleanup: sweep, re-kill,
            // probe — and nothing else this cycle.
            if turn.pgid.is_some() || turn.cgroup_path.is_some() {
                if advance_stopping_turn(conn, &turn, now)? {
                    failed += 1; // counted as settled work, not as an answer
                } else {
                    running += 1;
                }
                continue;
            }
            // NO identity: alarm once past the grace, and for a row still
            // RUNNING fall through — the ordinary flow below (answer
            // delivery, exit accounting, the six-hour hard timeout) must
            // stay reachable, or a turn that completed without ever making
            // a gated call would show running forever, its answer never
            // delivered. An unconditional `continue` here was exactly that
            // bug. Non-running identityless rows (a raced stop, a fiat
            // timeout) have nothing below for them: alarmed and kept.
            alarm_identityless_turn(conn, &turn, now)?;
            if crate::state::bridge_turn_status(conn, &turn.turn_id)?.as_deref() != Some("running")
            {
                running += 1;
                continue;
            }
        }
        let log_path = std::path::PathBuf::from(&turn.log_path);
        let mut turn = turn;
        match read_bridge_turn_result(&log_path) {
            Some(result) => {
                if let Some(real_id) = result
                    .conversation_id
                    .as_deref()
                    .filter(|id| !id.trim().is_empty())
                {
                    if crate::state::rebind_bridge_turn_thread_id(conn, &turn.turn_id, real_id)? {
                        turn.thread_id = real_id.to_string();
                    }
                }
                // `Stop` hooks carrying `TINYATB_BRIDGE_TURN` never emit an
                // `origin = "away"` completion (only unmanaged local sessions
                // do), so every headless bridge turn delivers its authoritative
                // `--output-format json` answer here under `origin = "bridge"`
                // (deduplicated idempotently by `eventKey`).
                let preview = if result.is_error {
                    format!("⚠️ The turn ended with an error:\n{}", result.text)
                } else {
                    result.text.clone()
                };
                let mut event = json!({
                    "type": "thread_completed",
                    "threadId": turn.thread_id,
                    "eventUid": turn.turn_id,
                    "updatedAt": now,
                    "lastPreview": preview,
                    "eventKey": format!("bridge-turn-result:{}", turn.turn_id),
                    "thread": bridge_turn_thread_json(conn, &turn, &preview)?
                });
                if let Some(rec) = turn.target_recipient.as_deref() {
                    event["targetRecipient"] = Value::String(rec.to_string());
                }
                enqueue_outbound_event(conn, &event, now, "bridge")?;
                finish_turn_and_sweep(
                    conn,
                    &turn,
                    if result.is_error { "error" } else { "done" },
                    now,
                )?;
                answered += 1;
            }
            None => {
                let age = now.saturating_sub(turn.started_at);
                let timed_out = age > BRIDGE_TURN_MAX_RUNTIME_MS;
                // `exited` is authoritative (the daemon reaped the child);
                // `kill -0` is a best-effort fallback for turns that survived
                // a daemon restart, backstopped by the hard timeout because
                // PID reuse can make it lie forever.
                let alive = !turn.exited && !timed_out && bridge_turn_process_alive(turn.pid);
                if alive || (!turn.exited && !timed_out && age <= BRIDGE_TURN_FAILURE_GRACE_MS) {
                    // Still queued or working: keep the chat's typing
                    // indicator alive so the wait is visible.
                    if alive {
                        if let Some(telegram) = config.telegram.as_ref() {
                            extend_telegram_typing_indicator(conn, telegram, &turn.thread_id, now)?;
                        }
                    }
                    running += 1;
                } else if settle_dead_turn(conn, &turn, timed_out, now)? {
                    failed += 1;
                } else {
                    // The identity write won the race (see
                    // `settle_dead_turn`): the turn is alive after all.
                    running += 1;
                }
            }
        }
    }
    Ok(json!({
        "ok": true,
        "answered": answered,
        "failed": failed,
        "running": running
    }))
}

fn away_notifications_enabled_from_status(away_status: &Value) -> bool {
    away_status.get("away").and_then(Value::as_bool) == Some(true)
}

/// One event's trip through the transports: skip what the transport log
/// already recorded, send the rest. `send` is the real Telegram call in
/// production and a stub under test, so the skip/timestamp logic below is
/// exercised as written rather than re-implemented in the test.
///
/// The send-then-record-then-mark sequence is crash-visible at both seams.
/// When recovery finds a transport record without a delivered outbound row,
/// the SEND already happened at the logged time — that timestamp travels
/// back as `deliveredAt` so the outbound row is stamped with when the user
/// actually saw the message, not with the recovery cycle's clock. Ordering
/// by a recovery-cycle stamp would rank a message the user read before the
/// crash *after* everything they received later.
fn deliver_event_through_transports<S>(
    conn: &Connection,
    config: &DaemonConfig,
    event: &Value,
    now: u64,
    send: S,
) -> Result<Value>
where
    S: FnOnce(&crate::TelegramConfig) -> Result<Value>,
{
    let event_id = notification_event_id(event);
    let mut delivered_at = None;
    let telegram = if let Some(telegram) = config.telegram.as_ref() {
        match transport_delivered_at(conn, &event_id, "telegram")? {
            Some(sent_at) => {
                delivered_at = Some(sent_at);
                json!({
                    "ok": true,
                    "transport": "telegram",
                    "skipped": "already_delivered",
                    "sentAt": sent_at
                })
            }
            None => {
                let result = send(telegram)?;
                record_transport_delivery(conn, &event_id, "telegram", &result, now)?;
                result
            }
        }
    } else {
        Value::Null
    };
    Ok(json!({ "telegram": telegram, "deliveredAt": delivered_at }))
}

fn deliver_outbound_events(
    conn: &Connection,
    config: &DaemonConfig,
    now: u64,
    timeout: Duration,
    deadline: Instant,
) -> Result<OutboxDeliverySummary> {
    deliver_due_outbound_events(conn, now, 100, Some(deadline), |event| {
        deliver_event_through_transports(conn, config, event, now, |telegram| {
            deliver_telegram_event(conn, telegram, event, now, timeout)
        })
    })
}

fn daemon_cycle_budget(timeout: Duration) -> Duration {
    timeout.max(Duration::from_secs(5)).saturating_mul(3)
}

/// Fingerprint of the sync error the user has already been notified about.
/// While set, identical errors on subsequent cycles stay quiet; a successful
/// sync clears it so the same error recurring later is a fresh incident.
const SYNC_ERROR_NOTIFIED_KEY: &str = "sync_error_notified_fingerprint";

/// Also called when away mode turns off: /back may delete an undelivered
/// error notification from the outbox, so the streak must re-arm or the same
/// persistent error would stay silent for the whole next away session.
pub(crate) fn end_sync_error_streak(conn: &Connection) -> Result<()> {
    delete_setting(conn, SYNC_ERROR_NOTIFIED_KEY)
}

fn enqueue_sync_error_notification(
    conn: &Connection,
    filter: Option<&std::collections::BTreeSet<String>>,
    error: &anyhow::Error,
    now: u64,
) -> Result<(Vec<Value>, u64)> {
    let fingerprint = crate::sha256_hex(error.to_string().as_bytes());
    let already_notified =
        get_setting_text(conn, SYNC_ERROR_NOTIFIED_KEY)?.as_deref() == Some(fingerprint.as_str());
    let events = filter_watch_events(&[watch_thread_error_event(error, now)], filter);
    let mut enqueued = 0u64;
    if !already_notified {
        // thread_error events (for users who opt into them via the events
        // config) go through the normal enqueue policy (away gating included).
        enqueued = enqueue_daemon_notification_events(conn, &events, now)? as u64;
        // Only a notification that actually went out starts a quiet streak:
        // an error observed while not away must still notify once the user
        // leaves (or enables the event type).
        if enqueued > 0 {
            set_setting_text(conn, SYNC_ERROR_NOTIFIED_KEY, &fingerprint)?;
        }
    }
    Ok((events, enqueued))
}

/// Is this cycle result worth a log line? Anything observed, enqueued,
/// delivered, attempted, answered, received from Telegram, or any failure.
fn cycle_is_noteworthy(result: &Value) -> bool {
    let count = |pointer: &str| result.pointer(pointer).and_then(Value::as_u64).unwrap_or(0);
    let failed = |pointer: &str| {
        result
            .pointer(pointer)
            .and_then(|lane| lane.get("ok"))
            .and_then(Value::as_bool)
            == Some(false)
    };
    result.get("ok").and_then(Value::as_bool) == Some(false)
        || [
            "/enqueued",
            "/observed",
            "/delivery/attempted",
            "/delivery/delivered",
            "/delivery/failed",
            "/bridgeTurns/answered",
            "/bridgeTurns/failed",
            "/telegramUpdates/seen",
            "/telegramUpdates/failed",
        ]
        .iter()
        .any(|pointer| count(pointer) > 0)
        || failed("/telegramUpdates")
        || failed("/bridgeTurns")
}

/// When a daemon log (its stdout / stderr file) passes this size, its last
/// [`DAEMON_LOG_KEEP_BYTES`] are kept as `<name>.1` and it starts over.
const DAEMON_LOG_MAX_BYTES: u64 = 64 * 1024 * 1024;
const DAEMON_LOG_KEEP_BYTES: u64 = 16 * 1024 * 1024;

/// Rotate the daemon's own stdout / stderr log files (v0.2.24). systemd opens
/// them in append mode and hands over the descriptors, so the daemon cannot
/// reopen them; it copies the tail aside and truncates the descriptor in
/// place (with O_APPEND the next line lands at the new start). Only regular
/// files — a terminal or pipe (a manual run) is left alone.
fn rotate_daemon_logs() {
    let Ok(logs_dir) = state_dir_path().map(|dir| dir.join("logs")) else {
        return;
    };
    let own = [
        logs_dir.join("daemon.out.log"),
        logs_dir.join("daemon.err.log"),
    ];
    for fd in [1, 2] {
        if let Err(error) = rotate_log_fd(fd, &own, DAEMON_LOG_MAX_BYTES, DAEMON_LOG_KEEP_BYTES) {
            // Never panic on a failed stderr write (a full disk).
            use std::io::Write;
            let _ = writeln!(
                std::io::stderr(),
                "tinyatb: log rotation of fd {fd} failed: {error:#}"
            );
        }
    }
}

fn resolved_fd_path(fd: i32) -> Result<PathBuf> {
    #[cfg(target_os = "macos")]
    {
        let mut buf = vec![0u8; libc::PATH_MAX as usize];
        let rc = unsafe { libc::fcntl(fd, libc::F_GETPATH, buf.as_mut_ptr()) };
        if rc == -1 {
            return Err(std::io::Error::last_os_error().into());
        }
        let nul = buf.iter().position(|&b| b == 0).unwrap_or(buf.len());
        Ok(PathBuf::from(
            String::from_utf8_lossy(&buf[..nul]).into_owned(),
        ))
    }
    #[cfg(not(target_os = "macos"))]
    {
        Ok(std::fs::read_link(format!("/proc/self/fd/{fd}"))?)
    }
}

/// Rotate `fd`'s file — only if it is one of `own` (Sol v0.2.24 r2): the
/// logs the service unit points at (`daemon_service_spec`). A daemon run by
/// hand into some shared file (`>> app.log`) never truncates it.
fn rotate_log_fd(fd: i32, own: &[PathBuf], max_bytes: u64, keep_bytes: u64) -> Result<bool> {
    use std::io::{Read, Seek, SeekFrom, Write};
    use std::os::fd::FromRawFd;
    // Borrow the descriptor without ever closing it.
    let file = std::mem::ManuallyDrop::new(unsafe { std::fs::File::from_raw_fd(fd) });
    let meta = file.metadata()?;
    if !meta.is_file() || meta.len() <= max_bytes {
        return Ok(false);
    }
    let path = resolved_fd_path(fd)?;
    // Compared canonically by DIRECTORY only: the descriptor's path is
    // resolved and our state directory may be a symlink, but the log file
    // itself must be a real file with our name (Sol v0.2.24 r3) — a
    // `daemon.out.log` symlinked to some shared log is not ours to cut.
    let ours = own.iter().any(|candidate| {
        let (Some(parent), Some(name)) = (candidate.parent(), candidate.file_name()) else {
            return false;
        };
        std::fs::symlink_metadata(candidate).is_ok_and(|meta| meta.file_type().is_file())
            && std::fs::canonicalize(parent).is_ok_and(|dir| dir.join(name) == path)
    });
    if path.to_string_lossy().ends_with(" (deleted)") || !ours {
        return Ok(false);
    }
    let mut rotated = path.clone().into_os_string();
    rotated.push(".1");
    let mut staged = path.clone().into_os_string();
    staged.push(".1.tmp");
    // Keep the tail (from a line boundary) as `.1`. If that fails — a full
    // disk is the likely cause (Sol v0.2.24 r4) — drop the partial copy and
    // truncate ANYWAY: freeing the space matters more than the history, and
    // keeping the log would hit the same wall every sweep.
    let archive = || -> Result<()> {
        let mut reader = std::fs::File::open(&path)?;
        let start = meta.len().saturating_sub(keep_bytes);
        reader.seek(SeekFrom::Start(start))?;
        let mut tail = Vec::new();
        reader.read_to_end(&mut tail)?;
        let tail = match (start > 0, tail.iter().position(|b| *b == b'\n')) {
            (true, Some(newline)) => &tail[newline + 1..],
            _ => &tail[..],
        };
        let mut out = std::fs::File::create(&staged)?;
        out.write_all(tail)?;
        drop(out);
        std::fs::rename(&staged, &rotated)?;
        Ok(())
    };
    let archived = archive();
    if archived.is_err() {
        let _ = std::fs::remove_file(&staged);
    }
    file.set_len(0)?;
    // Back to the start too (Sol v0.2.24 r1): a plain `>` redirect (no
    // O_APPEND) keeps its old offset after the truncation, and the next
    // line would land past a hole of zeros. Harmless under O_APPEND.
    (&*file).seek(SeekFrom::Start(0))?;
    // Said only AFTER the truncation, and without `eprintln!` (Sol v0.2.24
    // r5): on a full disk the stderr write itself can fail, and `eprintln!`
    // would panic before the space was freed.
    if let Err(error) = archived {
        let _ = writeln!(
            std::io::stderr(),
            "tinyatb: could not keep the tail of {path:?} ({error:#}); truncated anyway"
        );
    }
    Ok(true)
}

/// Which lanes a wake runs. The 500ms base tick must stay CHEAP: the full
/// transcript sync (parsing up to 50 session files) and the Telegram
/// getUpdates HTTP round trip cannot run on every tick — the first for CPU,
/// the second because Telegram treats aggressive short-polling as abuse. Local
/// work (outbound delivery, headless turn logs, socket peek) runs every
/// wake; the expensive lanes keep their own floors.
#[derive(Debug, Clone, Copy)]
struct CycleLanes {
    telegram_updates: bool,
    full_sync: bool,
}

const TELEGRAM_UPDATES_MIN_INTERVAL_MS: u64 = 250;
/// How long after the last phone update the daemon keeps waking fast.
const PHONE_ACTIVE_WINDOW_MS: u64 = 60_000;
const FULL_SYNC_MIN_INTERVAL_MS: u64 = 1500;

fn daemon_cycle(
    conn: &Connection,
    config: &DaemonConfig,
    now: u64,
    timeout: Duration,
) -> Result<Value> {
    daemon_cycle_lanes(
        conn,
        config,
        now,
        timeout,
        CycleLanes {
            telegram_updates: true,
            full_sync: true,
        },
    )
}

fn daemon_cycle_lanes(
    conn: &Connection,
    config: &DaemonConfig,
    now: u64,
    timeout: Duration,
    lanes: CycleLanes,
) -> Result<Value> {
    let deadline = Instant::now() + daemon_cycle_budget(timeout);
    let filter = parse_event_filter(Some(&config.events));
    // Learn where live sessions listen BEFORE handling Telegram updates: a
    // reply arriving in the same cycle as that session's first hook event
    // must already find the mapping, or it would fall back to a headless
    // `--resume` and fork the session this feature exists to protect.
    // Non-destructive — the spool is still consumed by the sync below.
    //
    // And if that lookup FAILS, the answer is not "carry on without it". The
    // one thing a reply needs is the socket, and without it the fallback is
    // a headless `--resume` that forks the session -- irreversibly, before
    // the sync that would have found the mapping ever runs. A reply that
    // waits is not lost: it is still on Telegram's side and the next cycle
    // collects it. Waiting is recoverable; forking a session is not.
    // Two different jobs, on two different clocks.
    //
    // Tending the routes — bringing back hooks that came due, marking
    // sightings that cannot be believed, settling the ones the filesystem
    // can settle — is about the session table and belongs to the cycle. It
    // happens whether or not anyone wrote in.
    if lanes.telegram_updates {
        let tend_now = crate::now_millis().unwrap_or(now);
        if let Err(error) = crate::agy::requeue_due_future_entries(tend_now) {
            println!(
                "{}",
                json!({
                    "ok": false,
                    "action": "parked_hook_requeue_error",
                    "error": format!("{error:#}")
                })
            );
        }
        match crate::state::quarantine_future_socket_sightings(conn, tend_now)
            .and_then(|_| crate::agy::clear_resolved_socket_quarantines(conn))
        {
            Ok(0) => {}
            Ok(unresolved) => println!(
                "{}",
                json!({
                    "ok": true,
                    "action": "session_socket_unverified",
                    "sessions": unresolved,
                    "detail": "route has no recorded identity to check; a reply will try it and \
                               will not fall back to a second session if it stays silent"
                })
            ),
            Err(error) => println!(
                "{}",
                json!({
                    "ok": false,
                    "action": "session_socket_verify_error",
                    "error": format!("{error:#}")
                })
            ),
        }
    }

    // Knowing WHERE a session listens is the other job, and it goes stale
    // fast: the long poll blocks for seconds, and each update handled before
    // this one took time of its own. So it is redone immediately before each
    // PLAIN REPLY is routed — not once per cycle, not once per batch, and
    // not for commands or approvals, which cannot fork anything — on a clock
    // read at that moment. If it cannot be done, that reply is not routed
    // and the batch stops there: the prefix already handled keeps its
    // offset, the rest comes back next time.
    let sockets_before_routing = |now: u64| -> Result<()> {
        let check_now = crate::now_millis().unwrap_or(now);
        crate::agy::requeue_due_future_entries(check_now)?;
        // Quarantine belongs HERE, not only once a cycle. The clock can step
        // back during the poll or while an earlier update was being handled,
        // and a sighting from before that step is then from the future — a
        // route nothing has vouched for, which is exactly the one a silent
        // socket must not be taken as proof about. Every failure is raised,
        // because a picture that could not be taken is not a picture.
        crate::state::quarantine_future_socket_sightings(conn, check_now)?;
        crate::agy::clear_resolved_socket_quarantines(conn)?;
        crate::agy::peek_session_sockets(conn, check_now)?;
        Ok(())
    };

    let telegram_updates = {
        match config.telegram.as_ref().filter(|_| lanes.telegram_updates) {
            Some(telegram) => {
                let mut result = match process_telegram_updates(
                    conn,
                    config,
                    now,
                    timeout,
                    Some(deadline),
                    Some(&|| sockets_before_routing(now)),
                ) {
                    Ok(result) => result,
                    // Including a socket picture that could not be taken:
                    // nothing in the batch was acted on, and the offset did
                    // not move, so it all comes back next cycle.
                    Err(error) => json!({
                        "ok": false,
                        "transport": "telegram",
                        "error": format!("{error:#}")
                    }),
                };
                let typing = if Instant::now() < deadline {
                    refresh_telegram_typing_indicators(conn, telegram, now, timeout).unwrap_or_else(
                        |error| {
                            json!({
                                "ok": false,
                                "transport": "telegram",
                                "error": format!("{error:#}")
                            })
                        },
                    )
                } else {
                    json!({
                        "ok": true,
                        "transport": "telegram",
                        "skipped": "cycle_deadline"
                    })
                };
                if let Some(object) = result.as_object_mut() {
                    object.insert("typing".to_string(), typing);
                }
                result
            }
            None => Value::Null,
        }
    };
    // Notification enqueueing happens inside the sync (spool consumption and
    // notification persistence must be atomic from the caller's perspective).
    let (events, enqueued) = if lanes.full_sync {
        // A FRESH reading of the clock, because `now` was taken at the top of
        // the cycle and the reply lane above it does network I/O — seconds
        // can pass. Hooks that land in that gap are stamped after `now` and
        // look like they came from the future, so every one of them was
        // parked, or before that written off entirely. Proven in production:
        // seven real Stops and Notifications, from live sessions, sitting in
        // the dead letter box with perfectly ordinary timestamps.
        //
        // AS IT READS, including backwards. Clamping it up to the cycle's
        // `now` looked like prudence and was the opposite: the repair that
        // rescues a session after a clock correction triggers on a stored
        // high point being ahead of the clock, so holding the clock up hides
        // the very condition it exists to notice. A step back would then
        // leave every real hook judged against a mark from before it, with
        // the status, the prompt and the route all stuck where the old clock
        // left them — and the spool entries consumed on the way past.
        let sync_now = crate::now_millis().unwrap_or(now);
        match sync_state_from_sessions(conn, config, sync_now, 50, true) {
            Ok(sync_result) => {
                end_sync_error_streak(conn)?;
                (
                    watch_events_from_sync_result(&sync_result, filter.as_ref()),
                    sync_result
                        .get("enqueued")
                        .and_then(Value::as_u64)
                        .unwrap_or(0),
                )
            }
            Err(error) => enqueue_sync_error_notification(conn, filter.as_ref(), &error, now)?,
        }
    } else {
        (Vec::new(), 0)
    };
    // Bridge-turn answers are collected AFTER the sync so the away-duplicate
    // check can see anything the sync just enqueued for the same completion.
    let bridge_turns = process_bridge_turns(conn, config, now)
        .unwrap_or_else(|error| json!({ "ok": false, "error": format!("{error:#}") }));
    // A half-answered multi-question batch left alone for a minute gets one
    // 「还没答完」reminder (v0.2.20); queued before delivery so it goes out now.
    if lanes.full_sync {
        if let Err(error) = crate::approvals::enqueue_batch_reminders(conn, now) {
            println!(
                "{}",
                json!({
                    "ok": false,
                    "action": "batch_reminder_error",
                    "error": format!("{error:#}")
                })
            );
        }
        if let Err(error) = crate::approvals::sweep_pc_keyboard_wins(conn, now) {
            println!(
                "{}",
                json!({
                    "ok": false,
                    "action": "pc_keyboard_sweep_error",
                    "error": format!("{error:#}")
                })
            );
        }
        if let Err(error) = crate::approvals::reopen_unconfirmed_deliveries(conn, now) {
            println!(
                "{}",
                json!({
                    "ok": false,
                    "action": "unconfirmed_xtest_sweep_error",
                    "error": format!("{error:#}")
                })
            );
        }
    }
    // Settled questions close their phone messages (v0.2.21): buttons become
    // one line saying how it ended, polls stop taking votes. Every wake: the
    // user is looking at the phone right after a submit.
    if let Some(telegram) = config.telegram.as_ref() {
        if let Err(error) =
            crate::telegram::finalize_settled_question_messages(conn, telegram, now, timeout)
        {
            println!(
                "{}",
                json!({
                    "ok": false,
                    "action": "question_finalize_error",
                    "error": format!("{error:#}")
                })
            );
        }
    }
    // Delivery is not gated on away mode: enqueueing is the policy point.
    // While the user is present the outbox only ever holds answers to turns
    // they started from Telegram, which must always be delivered.
    let delivery = deliver_outbound_events(conn, config, now, timeout, deadline)?;
    Ok(json!({
        "ok": true,
        "action": "daemon_cycle",
        "observed": events.len(),
        "enqueued": enqueued,
        "bridgeTurns": bridge_turns,
        "delivery": delivery,
        "telegramUpdates": telegram_updates,
        "pending": pending_outbound_count(conn)?
    }))
}

#[cfg_attr(test, allow(dead_code))]
const INPUT_LISTENER_PIDS_FILE: &str = "input-listener.pids";

struct X11KeyboardListenerGuard {
    stop: std::sync::Arc<std::sync::atomic::AtomicBool>,
    child: std::sync::Arc<std::sync::Mutex<Option<std::process::Child>>>,
    threads: Vec<thread::JoinHandle<()>>,
}

impl Drop for X11KeyboardListenerGuard {
    fn drop(&mut self) {
        self.stop.store(true, std::sync::atomic::Ordering::SeqCst);
        if let Ok(mut guard) = self.child.lock() {
            if let Some(mut c) = guard.take() {
                let _ = c.kill();
                let _ = c.wait();
            }
        }
        for handle in self.threads.drain(..) {
            let _ = handle.join();
        }
    }
}

#[cfg_attr(test, allow(dead_code))]
fn is_our_recorded_listener(pid: u32, expected_ticks: &str) -> bool {
    crate::agy::process_start_ticks(pid).as_deref() == Some(expected_ticks)
        && std::fs::read(format!("/proc/{pid}/cmdline")).is_ok_and(|cmdline| {
            let s = String::from_utf8_lossy(&cmdline);
            s.contains("xtest_answer.py") && s.contains("listen")
        })
}

#[cfg_attr(test, allow(dead_code))]
fn cleanup_recorded_listener_pids(dir: &Path) {
    let pids_path = dir.join(INPUT_LISTENER_PIDS_FILE);
    let raw = std::fs::read_to_string(&pids_path).unwrap_or_default();
    for line in raw.lines() {
        let Some((pid_str, ticks)) = line.split_once(' ') else {
            continue;
        };
        let Ok(pid) = pid_str.trim().parse::<u32>() else {
            continue;
        };
        if is_our_recorded_listener(pid, ticks.trim()) {
            if let Ok(kpid) = libc::pid_t::try_from(pid) {
                unsafe {
                    libc::kill(kpid, libc::SIGTERM);
                }
            }
        }
    }
    let _ = std::fs::write(&pids_path, "");
}

#[cfg_attr(test, allow(dead_code))]
fn remember_listener_pid(dir: &Path, pid: u32) {
    let Some(ticks) = crate::agy::process_start_ticks(pid) else {
        return;
    };
    let _ = std::fs::write(
        dir.join(INPUT_LISTENER_PIDS_FILE),
        format!("{pid} {ticks}\n"),
    );
}

#[cfg_attr(test, allow(dead_code))]
fn atomic_write_json(dir: &Path, filename: &str, value: &Value) {
    static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let n = SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let tmp = dir.join(format!(".{filename}.{}.{n}.tmp", std::process::id()));
    if std::fs::write(&tmp, value.to_string()).is_err()
        || std::fs::rename(&tmp, dir.join(filename)).is_err()
    {
        let _ = std::fs::remove_file(&tmp);
    }
}

#[cfg(test)]
fn start_x11_keyboard_listener() -> Option<X11KeyboardListenerGuard> {
    None
}

#[cfg(not(test))]
fn start_x11_keyboard_listener() -> Option<X11KeyboardListenerGuard> {
    use std::io::BufRead as _;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::{Arc, Mutex};

    let dir = state_dir_path().ok()?;
    cleanup_recorded_listener_pids(&dir);

    let stop = Arc::new(AtomicBool::new(false));
    let child_slot: Arc<Mutex<Option<std::process::Child>>> = Arc::new(Mutex::new(None));
    let up_since_ms = Arc::new(AtomicU64::new(0));
    let pending_key_ms = Arc::new(AtomicU64::new(0));
    let last_activity_write: Arc<Mutex<Option<Instant>>> = Arc::new(Mutex::new(None));

    // 1. Heartbeat + trailing-flush thread (every 1s while connected)
    let hb_stop = Arc::clone(&stop);
    let hb_dir = dir.clone();
    let hb_up = Arc::clone(&up_since_ms);
    let hb_pending = Arc::clone(&pending_key_ms);
    let hb_last_write = Arc::clone(&last_activity_write);
    let hb_thread = thread::spawn(move || {
        while !hb_stop.load(Ordering::Relaxed) {
            thread::sleep(Duration::from_secs(1));
            if hb_stop.load(Ordering::Relaxed) {
                break;
            }
            let up = hb_up.load(Ordering::SeqCst);
            if up == 0 {
                continue;
            }
            let pend = hb_pending.swap(0, Ordering::SeqCst);
            if pend > 0 {
                atomic_write_json(
                    &hb_dir,
                    crate::approvals::INPUT_ACTIVITY_FILE,
                    &json!({ "lastInputAtMs": pend }),
                );
                if let Ok(mut lw) = hb_last_write.lock() {
                    *lw = Some(Instant::now());
                }
            }
            if let Ok(now) = now_millis() {
                atomic_write_json(
                    &hb_dir,
                    crate::approvals::INPUT_LISTENER_FILE,
                    &json!({ "aliveAtMs": now, "upSinceMs": up }),
                );
            }
        }
    });

    // 2. XInput2 RawKeyPress reader thread (`python3 xtest_answer.py listen`)
    let rd_stop = Arc::clone(&stop);
    let rd_child = Arc::clone(&child_slot);
    let rd_up = Arc::clone(&up_since_ms);
    let rd_pending = Arc::clone(&pending_key_ms);
    let rd_last_write = Arc::clone(&last_activity_write);
    let rd_dir = dir;
    let rd_thread = thread::spawn(move || {
        while !rd_stop.load(Ordering::Relaxed) {
            let Some(helper) = crate::xtest_dialog::materialize_helper() else {
                thread::sleep(Duration::from_secs(5));
                continue;
            };
            let Some((display, xauth)) = crate::xtest_dialog::discover_x11_env() else {
                thread::sleep(Duration::from_secs(5));
                continue;
            };
            let mut cmd = Command::new("python3");
            cmd.arg(&helper)
                .arg("listen")
                .env("DISPLAY", display)
                .stdin(std::process::Stdio::null())
                .stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::null());
            if let Some(xa) = xauth {
                cmd.env("XAUTHORITY", xa);
            }
            #[cfg(target_os = "linux")]
            unsafe {
                use std::os::unix::process::CommandExt as _;
                cmd.pre_exec(|| {
                    libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGTERM);
                    Ok(())
                });
            }
            let Ok(mut child) = cmd.spawn() else {
                thread::sleep(Duration::from_secs(3));
                continue;
            };
            remember_listener_pid(&rd_dir, child.id());
            let Some(stdout) = child.stdout.take() else {
                let _ = child.kill();
                let _ = child.wait();
                thread::sleep(Duration::from_secs(2));
                continue;
            };
            {
                let mut guard = rd_child.lock().unwrap_or_else(|p| p.into_inner());
                if rd_stop.load(Ordering::SeqCst) {
                    let _ = child.kill();
                    let _ = child.wait();
                    break;
                }
                *guard = Some(child);
            }

            let reader = std::io::BufReader::new(stdout);
            for line in reader.lines().map_while(Result::ok) {
                if rd_stop.load(Ordering::Relaxed) {
                    break;
                }
                let trimmed = line.trim();
                if trimmed == "READY" {
                    if let Ok(now) = now_millis() {
                        rd_up.store(now, Ordering::SeqCst);
                        atomic_write_json(
                            &rd_dir,
                            crate::approvals::INPUT_LISTENER_FILE,
                            &json!({ "aliveAtMs": now, "upSinceMs": now }),
                        );
                    }
                } else if trimmed == "KEY" {
                    if let Ok(now) = now_millis() {
                        let should_write_now = rd_last_write
                            .lock()
                            .map(|lw| {
                                lw.map(|t| t.elapsed() >= Duration::from_secs(1))
                                    .unwrap_or(true)
                            })
                            .unwrap_or(true);
                        if should_write_now {
                            rd_pending.store(0, Ordering::SeqCst);
                            atomic_write_json(
                                &rd_dir,
                                crate::approvals::INPUT_ACTIVITY_FILE,
                                &json!({ "lastInputAtMs": now }),
                            );
                            if let Ok(mut lw) = rd_last_write.lock() {
                                *lw = Some(Instant::now());
                            }
                        } else {
                            rd_pending.fetch_max(now, Ordering::SeqCst);
                        }
                    }
                }
            }

            rd_up.store(0, Ordering::SeqCst);
            if let Ok(mut guard) = rd_child.lock() {
                if let Some(mut c) = guard.take() {
                    let _ = c.kill();
                    let _ = c.wait();
                }
            }
            if !rd_stop.load(Ordering::Relaxed) {
                thread::sleep(Duration::from_secs(2));
            }
        }
    });

    Some(X11KeyboardListenerGuard {
        stop,
        child: child_slot,
        threads: vec![hb_thread, rd_thread],
    })
}

pub(crate) fn run_daemon(once: bool, poll_interval: u64, timeout: Duration) -> Result<()> {
    let _daemon_lock = acquire_daemon_lock()?;
    let db_path = state_db_path()?;
    let conn = create_state_db(&db_path)?;
    // Under the daemon lock no injection of ours can be running, so any
    // phone-typing mark left behind is stale (Sol r11).
    crate::state::clear_stale_phone_typing(&conn)?;
    let config = load_daemon_config()?;
    if once {
        let result = daemon_cycle(&conn, &config, now_millis()?, timeout)?;
        println!("{}", serde_json::to_string(&result)?);
        return Ok(());
    }

    let telegram_commands = config.telegram.as_ref().map(|telegram| {
        telegram_set_my_commands(telegram, timeout)
            .map(|_| json!({ "registered": true }))
            .unwrap_or_else(|error| {
                json!({
                    "registered": false,
                    "error": format!("{error:#}")
                })
            })
    });

    println!(
        "{}",
        serde_json::to_string(&json!({
            "ok": true,
            "action": "daemon_started",
            "configPath": daemon_config_path()?.display().to_string(),
            "events": config.events,
            "telegramCommands": telegram_commands
        }))?
    );
    let watch_rx = start_agy_watch_receiver().ok();
    let _input_listener = start_x11_keyboard_listener();
    // Monotonic OS clock for loop scheduling: immune to NTP / VM backward or
    // forward wall-clock jumps so Telegram polling and sync never stall.
    let mut last_prune_at: Option<Instant> = None;
    let mut last_phone_activity_at: Option<Instant> = None;
    let mut last_updates_at: Option<Instant> = None;
    let mut last_sync_at: Option<Instant> = None;
    let mut last_config_refresh_at: Option<Instant> = None;
    // A spool/projects wake means a hook just fired: the next cycle must run
    // the full sync immediately, whatever the cadence says — that is the
    // push-latency path.
    let mut woken = true;
    let mut cached_config: Option<DaemonConfig> = None;
    loop {
        // Dedicated config refresh timer: decoupled from `last_sync_at` so a
        // continuous stream of hook events (< 1.5s apart) cannot starve
        // reloading `config.json`.
        if cached_config.is_none()
            || last_config_refresh_at
                .map(|at| at.elapsed() >= Duration::from_millis(FULL_SYNC_MIN_INTERVAL_MS))
                .unwrap_or(true)
        {
            cached_config = None;
        }
        let config = match cached_config.clone() {
            Some(config) => config,
            None => match load_daemon_config() {
                Ok(config) => {
                    last_config_refresh_at = Some(Instant::now());
                    cached_config = Some(config.clone());
                    config
                }
                Err(error) => {
                    println!(
                        "{}",
                        json!({
                            "ok": false,
                            "action": "daemon_config_error",
                            "error": format!("{error:#}")
                        })
                    );
                    thread::sleep(Duration::from_millis(poll_interval));
                    continue;
                }
            },
        };
        let now = match now_millis() {
            Ok(now) => now,
            Err(error) => {
                println!(
                    "{}",
                    json!({
                        "ok": false,
                        "action": "daemon_clock_error",
                        "error": format!("{error:#}")
                    })
                );
                thread::sleep(Duration::from_millis(poll_interval));
                continue;
            }
        };
        if last_prune_at
            .map(|at| at.elapsed() >= Duration::from_millis(DAEMON_PRUNE_INTERVAL_MS))
            .unwrap_or(true)
        {
            rotate_daemon_logs();
            match prune_state_logs(&conn, now) {
                Ok(removed) => {
                    println!(
                        "{}",
                        json!({
                            "ok": true,
                            "action": "daemon_logs_pruned",
                            "removed": removed
                        })
                    );
                }
                Err(error) => {
                    println!(
                        "{}",
                        json!({
                            "ok": false,
                            "action": "daemon_logs_prune_error",
                            "error": format!("{error:#}")
                        })
                    );
                }
            }
            last_prune_at = Some(Instant::now());
        }
        let lanes = CycleLanes {
            telegram_updates: last_updates_at
                .map(|at| at.elapsed() >= Duration::from_millis(TELEGRAM_UPDATES_MIN_INTERVAL_MS))
                .unwrap_or(true),
            full_sync: woken
                || last_sync_at
                    .map(|at| at.elapsed() >= Duration::from_millis(FULL_SYNC_MIN_INTERVAL_MS))
                    .unwrap_or(true),
        };
        let tick_mono = Instant::now();
        if lanes.telegram_updates {
            last_updates_at = Some(tick_mono);
        }
        if lanes.full_sync {
            last_sync_at = Some(tick_mono);
        }
        match daemon_cycle_lanes(&conn, &config, now, timeout, lanes) {
            // Ten JSON lines a second would drown the log in idle ticks:
            // fast lanes stay silent unless something actually happened.
            Ok(result) => {
                if result
                    .pointer("/telegramUpdates/seen")
                    .and_then(Value::as_u64)
                    .unwrap_or(0)
                    > 0
                {
                    last_phone_activity_at = Some(Instant::now());
                }
                // Only cycles where something HAPPENED (v0.2.24): an idle
                // full-sync line every 1.5s was ~25MB a day of nothing and
                // grew the log to 1.9GB.
                let noteworthy = cycle_is_noteworthy(&result);
                if noteworthy {
                    println!("{}", result);
                }
            }
            Err(error) => {
                println!(
                    "{}",
                    json!({
                        "ok": false,
                        "action": "daemon_cycle_error",
                        "error": format!("{error:#}")
                    })
                );
            }
        }
        // While the user is tapping on the phone, wake at the Telegram
        // lane's own floor (v0.2.21): the next tap is picked up within ~a
        // quarter second instead of up to the full poll interval.
        let wait = if last_phone_activity_at
            .is_some_and(|at| at.elapsed() < Duration::from_millis(PHONE_ACTIVE_WINDOW_MS))
        {
            poll_interval.min(TELEGRAM_UPDATES_MIN_INTERVAL_MS)
        } else {
            poll_interval
        };
        woken = match watch_rx.as_ref() {
            Some(rx) => rx.recv_timeout(Duration::from_millis(wait)),
            None => {
                thread::sleep(Duration::from_millis(wait));
                false
            }
        };
    }
}

fn validate_daemon_label(label: &str) -> Result<&str> {
    let trimmed = label.trim();
    if trimmed.is_empty() {
        bail!("daemon label cannot be empty");
    }
    if trimmed.contains('/') || trimmed.contains('\\') || trimmed.contains('\'') {
        bail!("daemon label contains unsupported characters");
    }
    Ok(trimmed)
}

fn push_path_entry(entries: &mut Vec<String>, path: impl Into<String>) {
    let path = path.into();
    if path.trim().is_empty() || entries.iter().any(|entry| entry == &path) {
        return;
    }
    entries.push(path);
}

fn push_home_path(entries: &mut Vec<String>, home: &Path, suffix: &str) {
    push_path_entry(entries, home.join(suffix).display().to_string());
}

fn push_node_version_bins(entries: &mut Vec<String>, versions_dir: PathBuf) {
    let Ok(children) = fs::read_dir(versions_dir) else {
        return;
    };
    let mut bins = children
        .filter_map(Result::ok)
        .map(|entry| entry.path().join("bin"))
        .filter(|path| path.is_dir())
        .map(|path| path.display().to_string())
        .collect::<Vec<_>>();
    bins.sort();
    for bin in bins {
        push_path_entry(entries, bin);
    }
}

fn daemon_runtime_path() -> String {
    let mut entries = Vec::new();
    if let Some(home) = dirs::home_dir() {
        push_home_path(&mut entries, &home, ".local/bin");
        push_home_path(&mut entries, &home, ".gemini/bin");
        push_home_path(&mut entries, &home, ".gemini/antigravity-cli/bin");
        push_home_path(&mut entries, &home, ".bun/bin");
        push_home_path(&mut entries, &home, ".cargo/bin");
        push_home_path(&mut entries, &home, ".deno/bin");
        push_home_path(&mut entries, &home, ".pyenv/shims");
        push_home_path(&mut entries, &home, ".asdf/shims");
        push_home_path(&mut entries, &home, "Library/pnpm");
        push_home_path(&mut entries, &home, "go/bin");
        push_node_version_bins(&mut entries, home.join(".config/nvm/versions/node"));
        push_node_version_bins(&mut entries, home.join(".nvm/versions/node"));
    }

    for path in [
        "/opt/homebrew/bin",
        "/opt/homebrew/sbin",
        "/usr/local/bin",
        "/usr/bin",
        "/bin",
        "/usr/sbin",
        "/sbin",
    ] {
        push_path_entry(&mut entries, path);
    }

    if let Some(current) = env::var_os("PATH").and_then(|value| value.into_string().ok()) {
        for path in current.split(':') {
            push_path_entry(&mut entries, path);
        }
    }

    entries.join(":")
}

fn systemd_escape_env(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('%', "%%")
}

/// Directory holding the service definition (`~/.config/systemd/user` /
/// `~/Library/LaunchAgents`). `TINYATB_SERVICE_DIR` overrides it so tests
/// never see — let alone stop — the user's real daemon service.
fn service_definition_dir(platform_default: PathBuf) -> PathBuf {
    match env::var("TINYATB_SERVICE_DIR") {
        Ok(dir) if !dir.trim().is_empty() => PathBuf::from(dir),
        _ => platform_default,
    }
}

pub(crate) fn daemon_service_spec(label: &str, bridge_command: &str) -> Result<DaemonServiceSpec> {
    let label = validate_daemon_label(label)?;
    let bridge_command = bridge_command.trim();
    if bridge_command.is_empty() {
        bail!("bridge command cannot be empty");
    }
    let service_bridge_command = resolve_service_bridge_command(bridge_command);
    let state_dir = state_dir_path()?;
    let logs_dir = state_dir.join("logs");
    let stdout_log = logs_dir.join("daemon.out.log");
    let stderr_log = logs_dir.join("daemon.err.log");
    let runtime_path = daemon_runtime_path();
    // A user-set AGY_BIN is authoritative for the backend (no fallback), so
    // it must reach the service environment too — otherwise the terminal and
    // the background daemon would resolve different claude binaries.
    // Relative AGY_BIN values are resolved against the install-time cwd:
    // the service manager starts the daemon from a different working directory,
    // so a relative path that works in the terminal would break in the agent.
    // Symlinks are deliberately NOT resolved (a claude upgrade may repoint them).
    let agy_bin_override = env::var("AGY_BIN")
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
        .map(|value| absolutize_env_path(&value));
    // A TINYATB_STATE_DIR override must reach the service environment for the
    // same reason: an isolated run (tests, scripts/verify_macos.sh) that
    // installs a service against an alternate state dir needs the daemon it
    // starts to read that same directory instead of the real ~/.tinyatb.
    let state_dir_override = env::var("TINYATB_STATE_DIR")
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
        .map(|value| absolutize_env_path(&value));
    if cfg!(target_os = "macos") {
        let launch_agents_dir = service_definition_dir(
            dirs::home_dir()
                .context("home directory is not available")?
                .join("Library")
                .join("LaunchAgents"),
        );
        return Ok(macos_launchd_spec(
            label,
            &service_bridge_command,
            &launch_agents_dir,
            &stdout_log,
            &stderr_log,
            &runtime_path,
            agy_bin_override.as_deref(),
            state_dir_override.as_deref(),
        ));
    }
    if cfg!(target_os = "linux") {
        let unit_name = if label.ends_with(".service") {
            label.to_string()
        } else {
            format!("{label}.service")
        };
        let service_path = service_definition_dir(
            dirs::home_dir()
                .context("home directory is not available")?
                .join(".config")
                .join("systemd")
                .join("user"),
        )
        .join(&unit_name);
        let extra_env = [
            ("AGY_BIN", agy_bin_override.as_deref()),
            ("TINYATB_STATE_DIR", state_dir_override.as_deref()),
        ]
        .iter()
        .filter_map(|(key, value)| {
            value.map(|value| format!("Environment=\"{key}={}\"\n", systemd_escape_env(value)))
        })
        .collect::<String>();
        let contents = format!(
            // Delegate=yes: systemd hands the service its cgroup SUBTREE,
            // which is what lets the daemon create one cgroup per headless
            // turn — the ownership object the whole /stop machinery kills
            // and probes. Without it, sub-cgroup writes are unsupported.
            "# tinyatb-managed-unit=1\n[Unit]\nDescription=tinyATB Antigravity Telegram bridge daemon\n\n[Service]\nType=simple\nDelegate=yes\nKillMode=process\nEnvironment=\"PATH={}\"\n{}ExecStart={} daemon run\nRestart=always\nRestartSec=2\nStandardOutput=append:{}\nStandardError=append:{}\n\n[Install]\nWantedBy=default.target\n",
            systemd_escape_env(&runtime_path),
            extra_env,
            shell_quote(&service_bridge_command),
            stdout_log.display(),
            stderr_log.display()
        );
        Ok(DaemonServiceSpec {
            service_path,
            stdout_log,
            stderr_log,
            unit_name: unit_name.clone(),
            contents,
            install_command: format!(
                "systemctl --user daemon-reload && systemctl --user enable {} && systemctl --user restart {}",
                shell_quote(&unit_name),
                shell_quote(&unit_name)
            ),
            uninstall_command: format!(
                "systemctl --user disable --now {} 2>/dev/null || true",
                shell_quote(&unit_name)
            ),
            start_command: format!(
                "systemctl --user daemon-reload && systemctl --user enable {} && systemctl --user restart {}",
                shell_quote(&unit_name),
                shell_quote(&unit_name)
            ),
            stop_command: format!("systemctl --user stop {}", shell_quote(&unit_name)),
            status_command: format!("systemctl --user status {}", shell_quote(&unit_name)),
        })
    } else {
        bail!("daemon service install is only supported on macOS launchd and Linux systemd")
    }
}

/// Resolve an env-var path override (AGY_BIN, TINYATB_STATE_DIR) to an
/// absolute path against the current working directory. The service manager
/// launches the daemon from a different cwd, so a relative value that works in
/// the terminal would otherwise break. Symlinks are intentionally NOT resolved
/// (a claude upgrade may repoint them).
fn absolutize_env_path(value: &str) -> String {
    let path = PathBuf::from(value);
    if path.is_absolute() {
        return value.to_string();
    }
    env::current_dir()
        .map(|cwd| cwd.join(&path).display().to_string())
        .unwrap_or_else(|_| value.to_string())
}

/// Pure builder for the macOS LaunchAgent spec so the generated plist and
/// launchctl commands can be unit-tested on any platform.
#[allow(clippy::too_many_arguments)]
fn macos_launchd_spec(
    label: &str,
    service_bridge_command: &str,
    launch_agents_dir: &Path,
    stdout_log: &Path,
    stderr_log: &Path,
    runtime_path: &str,
    agy_bin_override: Option<&str>,
    state_dir_override: Option<&str>,
) -> DaemonServiceSpec {
    let service_path = launch_agents_dir.join(format!("{label}.plist"));
    let run_args = [
        service_bridge_command.to_string(),
        "daemon".to_string(),
        "run".to_string(),
    ];
    let args_xml = run_args
        .iter()
        .map(|arg| format!("        <string>{}</string>", xml_escape(arg)))
        .collect::<Vec<_>>()
        .join("\n");
    let extra_env_xml = [
        ("AGY_BIN", agy_bin_override),
        ("TINYATB_STATE_DIR", state_dir_override),
    ]
    .iter()
    .filter_map(|(key, value)| {
        value.map(|value| {
            format!(
                "        <key>{key}</key>\n        <string>{}</string>\n",
                xml_escape(value)
            )
        })
    })
    .collect::<String>();
    let contents = format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
    <key>Label</key>
    <!-- tinyatb-managed-unit=1 -->
    <string>{}</string>
    <key>ProgramArguments</key>
    <array>
{}
    </array>
    <key>EnvironmentVariables</key>
    <dict>
        <key>PATH</key>
        <string>{}</string>
{}    </dict>
    <key>RunAtLoad</key>
    <true/>
    <key>KeepAlive</key>
    <true/>
    <key>StandardOutPath</key>
    <string>{}</string>
    <key>StandardErrorPath</key>
    <string>{}</string>
</dict>
</plist>
"#,
        xml_escape(label),
        args_xml,
        xml_escape(runtime_path),
        extra_env_xml,
        xml_escape(&stdout_log.display().to_string()),
        xml_escape(&stderr_log.display().to_string())
    );
    let quoted_path = shell_quote(&service_path.display().to_string());
    let bootstrap_command = format!("launchctl bootstrap gui/$(id -u) {quoted_path}");
    let bootout_command = format!("launchctl bootout gui/$(id -u)/{}", shell_quote(label));
    // Reload semantics: an already-loaded agent keeps its old definition, so
    // both install and start must bootout the existing job (ignoring "not
    // loaded" failures) before bootstrapping the current plist.
    let reload_command = format!("{bootout_command} 2>/dev/null; {bootstrap_command}");
    DaemonServiceSpec {
        service_path,
        stdout_log: stdout_log.to_path_buf(),
        stderr_log: stderr_log.to_path_buf(),
        unit_name: label.to_string(),
        contents,
        install_command: reload_command.clone(),
        uninstall_command: format!("{bootout_command} 2>/dev/null || true"),
        start_command: reload_command,
        stop_command: bootout_command,
        status_command: format!("launchctl print gui/$(id -u)/{}", shell_quote(label)),
    }
}

fn resolve_service_bridge_command(bridge_command: &str) -> String {
    let trimmed = bridge_command.trim();
    if trimmed.contains('/') {
        let path = PathBuf::from(trimmed);
        return if path.is_absolute() {
            path.display().to_string()
        } else {
            env::current_dir()
                .map(|cwd| cwd.join(path).display().to_string())
                .unwrap_or_else(|_| trimmed.to_string())
        };
    }
    if let Ok(path) = which::which(trimmed) {
        return path.display().to_string();
    }
    // The service's first ProgramArguments/ExecStart entry must be an absolute
    // path — a bare name would depend on the service manager's own PATH.
    env::current_exe()
        .map(|path| path.display().to_string())
        .unwrap_or_else(|_| trimmed.to_string())
}

fn extract_unit_state_dir(contents: &str) -> Option<PathBuf> {
    // Linux systemd: Environment="TINYATB_STATE_DIR=..."
    for line in contents.lines() {
        let trimmed = line.trim();
        if let Some(rest) = trimmed.strip_prefix("Environment=\"TINYATB_STATE_DIR=") {
            if let Some(raw) = rest.strip_suffix('"') {
                let unescaped = raw.replace("\\\"", "\"").replace("\\\\", "\\");
                if !unescaped.trim().is_empty() {
                    return Some(PathBuf::from(unescaped.trim()));
                }
            }
        }
    }
    // macOS launchd plist: <key>TINYATB_STATE_DIR</key>\n<string>...</string>
    if let Some(pos) = contents.find("<key>TINYATB_STATE_DIR</key>") {
        let after = &contents[pos + "<key>TINYATB_STATE_DIR</key>".len()..];
        if let Some(s_start) = after.find("<string>") {
            let after_s = &after[s_start + "<string>".len()..];
            if let Some(s_end) = after_s.find("</string>") {
                let val = after_s[..s_end].trim();
                if !val.is_empty() {
                    return Some(PathBuf::from(val));
                }
            }
        }
    }
    None
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum UnitOwnership {
    Missing,
    ForeignService,
    OtherTinyatbInstance(PathBuf),
    OwnedByThisInstance,
}

fn is_tinyatb_managed_unit_contents(contents: &str) -> bool {
    contents.contains("tinyatb-managed-unit=1")
        || contents.contains("Description=tinyATB Antigravity Telegram bridge daemon")
        || (contents.contains("tinyatb")
            && contents.contains("<string>daemon</string>")
            && contents.contains("<string>run</string>"))
}

fn inspect_unit_ownership(spec: &DaemonServiceSpec, state_dir: &Path) -> Result<UnitOwnership> {
    if !spec.service_path.exists() {
        return Ok(UnitOwnership::Missing);
    }
    let raw = fs::read_to_string(&spec.service_path)?;
    if !is_tinyatb_managed_unit_contents(&raw) {
        return Ok(UnitOwnership::ForeignService);
    }
    let configured = match extract_unit_state_dir(&raw) {
        Some(dir) => dir,
        None => {
            let home = dirs::home_dir().context("home directory is not available")?;
            home.join(".tinyatb")
        }
    };
    let configured_canon = fs::canonicalize(&configured).unwrap_or(configured);
    let target_canon = fs::canonicalize(state_dir).unwrap_or_else(|_| state_dir.to_path_buf());
    if configured_canon == target_canon {
        Ok(UnitOwnership::OwnedByThisInstance)
    } else {
        Ok(UnitOwnership::OtherTinyatbInstance(configured_canon))
    }
}

/// True only when the installed service `label` is a tinyATB-managed unit that
/// actually owns `state_dir`.
pub(crate) fn daemon_service_uses_state_dir(label: &str, state_dir: &Path) -> Result<bool> {
    let spec = daemon_service_spec(label, "tinyatb")?;
    Ok(inspect_unit_ownership(&spec, state_dir)? == UnitOwnership::OwnedByThisInstance)
}

pub(crate) fn install_daemon_service(
    label: &str,
    bridge_command: &str,
    dry_run: bool,
) -> Result<Value> {
    let spec = daemon_service_spec(label, bridge_command)?;
    let state_dir = state_dir_path()?;
    let ownership = inspect_unit_ownership(&spec, &state_dir)?;
    match &ownership {
        UnitOwnership::Missing | UnitOwnership::OwnedByThisInstance => {}
        UnitOwnership::ForeignService => {
            bail!(
                "refusing to overwrite foreign service file {} (not managed by tinyATB)",
                spec.service_path.display()
            );
        }
        UnitOwnership::OtherTinyatbInstance(other) => {
            bail!(
                "refusing to overwrite service `{}` because it manages another tinyATB state directory ({}); pass a distinct --label for {}",
                spec.unit_name,
                other.display(),
                state_dir.display()
            );
        }
    }
    if !dry_run
        && cfg!(target_os = "linux")
        && ownership == UnitOwnership::Missing
        && env::var_os("TINYATB_SERVICE_DIR").is_none()
    {
        let show_cmd = format!(
            "systemctl --user show -p FragmentPath --value {}",
            shell_quote(&spec.unit_name)
        );
        if let Ok(out) = run_shell_command(&show_cmd) {
            let frag = out
                .get("stdout")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim();
            if !frag.is_empty() && Path::new(frag) != spec.service_path && Path::new(frag).exists()
            {
                bail!(
                    "refusing to shadow existing system-provided user service `{}` at {}; pass a distinct --label",
                    spec.unit_name,
                    frag
                );
            }
        }
    }
    let mut reloaded_running = false;
    if !dry_run {
        let was_running = spec.service_path.exists()
            && service_runtime_status(&spec)
                .ok()
                .and_then(|s| s.get("running").and_then(Value::as_bool))
                .unwrap_or(false);
        if let Some(parent) = spec.service_path.parent() {
            fs::create_dir_all(parent)?;
        }
        if let Some(parent) = spec.stdout_log.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::write(&spec.service_path, &spec.contents)?;
        if cfg!(target_os = "linux") {
            let reload = run_shell_command("systemctl --user daemon-reload")?;
            if reload.get("success").and_then(Value::as_bool) != Some(true) {
                bail!(
                    "systemctl --user daemon-reload failed: {}",
                    reload.get("stderr").and_then(Value::as_str).unwrap_or("")
                );
            }
            if was_running {
                let restart_cmd =
                    format!("systemctl --user restart {}", shell_quote(&spec.unit_name));
                let out = run_shell_command(&restart_cmd)?;
                if out.get("success").and_then(Value::as_bool) != Some(true) {
                    bail!(
                        "failed to restart running service `{}` after updating unit: {}",
                        spec.unit_name,
                        out.get("stderr").and_then(Value::as_str).unwrap_or("")
                    );
                }
                reloaded_running = true;
            }
        }
    }
    Ok(json!({
        "ok": true,
        "action": "daemon_install",
        "dryRun": dry_run,
        "restartedRunning": reloaded_running,
        "label": spec.unit_name,
        "servicePath": spec.service_path,
        "runCommand": crate::daemon_run_command(bridge_command),
        "installCommand": spec.install_command,
        "startCommand": spec.start_command,
        "stopCommand": spec.stop_command,
        "statusCommand": spec.status_command,
        "logs": {
            "stdout": spec.stdout_log,
            "stderr": spec.stderr_log
        },
        "contents": if dry_run { Some(spec.contents) } else { None }
    }))
}

pub(crate) fn uninstall_daemon_service(label: &str, dry_run: bool) -> Result<Value> {
    let spec = daemon_service_spec(label, "tinyatb")?;
    let state_dir = state_dir_path()?;
    match inspect_unit_ownership(&spec, &state_dir)? {
        UnitOwnership::OwnedByThisInstance => {}
        UnitOwnership::Missing => {
            return Ok(json!({
                "ok": true,
                "alreadyUninstalled": true,
                "action": "daemon_uninstall",
                "dryRun": dry_run,
                "label": spec.unit_name,
                "servicePath": spec.service_path,
                "uninstallCommand": spec.uninstall_command,
                "output": Value::Null
            }));
        }
        UnitOwnership::ForeignService => {
            bail!(
                "refusing to uninstall {}: service file is not managed by tinyATB",
                spec.service_path.display()
            );
        }
        UnitOwnership::OtherTinyatbInstance(other) => {
            bail!(
                "refusing to uninstall service `{}`: its configured state directory ({}) does not match the active state directory ({})",
                spec.unit_name,
                other.display(),
                state_dir.display()
            );
        }
    }
    let output = if dry_run {
        None
    } else {
        Some(run_shell_command(&spec.uninstall_command)?)
    };
    // The uninstall command tolerates failures (`|| true`), so "stopped"
    // must be PROVEN, not assumed: the daemon lock has to be free, the
    // spawn lock held exclusively, and only then are the turn objects
    // swept — with KillMode=process sparing sub-trees, walking away here
    // would strand them. Anything that cannot be proven empty and removed
    // aborts before the unit file is touched.
    // Held past the unit-file removal below.
    let mut _spawn_freeze: Option<fs::File> = None;
    if !dry_run {
        let started = Instant::now();
        loop {
            if daemon_lock_free()? {
                break;
            }
            if started.elapsed() >= Duration::from_secs(5) {
                bail!("the daemon is still running despite the stop; refusing to uninstall");
            }
            thread::sleep(Duration::from_millis(200));
        }
        _spawn_freeze = Some(hold_spawn_lock_exclusive(Duration::from_secs(5))?);
        let report = crate::agy::turn_cgroup::sweep_all(std::time::Duration::from_secs(5))?;
        if !report.stubborn.is_empty() {
            bail!(
                "refusing to uninstall: {} turn cgroup(s) could not be proven empty and removed                  ({}); stop the work they contain first",
                report.stubborn.len(),
                report
                    .stubborn
                    .iter()
                    .map(|dir| dir.display().to_string())
                    .collect::<Vec<_>>()
                    .join(", ")
            );
        }
        let db_path = state_db_path()?;
        if db_path.exists() {
            match crate::state::create_state_db(&db_path) {
                Ok(conn) => {
                    let recorded = crate::state::active_recorded_turn_cgroups(&conn)?;
                    let rec_report = crate::agy::turn_cgroup::sweep_recorded_paths(
                        &recorded,
                        std::time::Duration::from_secs(5),
                    );
                    if !rec_report.stubborn.is_empty() {
                        bail!(
                            "refusing to uninstall: {} recorded turn cgroup(s) could not be proven empty and removed ({}); stop the work they contain first",
                            rec_report.stubborn.len(),
                            rec_report
                                .stubborn
                                .iter()
                                .map(|dir| dir.display().to_string())
                                .collect::<Vec<_>>()
                                .join(", ")
                        );
                    }
                    let legacy_active = crate::state::count_active_legacy_turns(&conn)?;
                    if legacy_active > 0 {
                        bail!(
                            "refusing to uninstall: {legacy_active} legacy-supervised turn(s) \
                             (no cgroup) are still active; stop them or let them finish first"
                        );
                    }
                }
                Err(err) => {
                    // FAIL CLOSED, same as reset: unreadable is not empty.
                    bail!(
                        "refusing to uninstall: state.db exists but is unreadable ({err:#}); \
                         verify no legacy-supervised process survives, remove the file \
                         manually, then uninstall again"
                    );
                }
            }
        }
    }
    if !dry_run && spec.service_path.exists() {
        fs::remove_file(&spec.service_path)?;
    }
    Ok(json!({
        "ok": true,
        "action": "daemon_uninstall",
        "dryRun": dry_run,
        "label": spec.unit_name,
        "servicePath": spec.service_path,
        "uninstallCommand": spec.uninstall_command,
        "output": output
    }))
}

fn run_shell_command(command: &str) -> Result<Value> {
    let output = Command::new("/bin/sh")
        .arg("-c")
        .arg(command)
        .output()
        .with_context(|| format!("failed to run `{command}`"))?;
    Ok(json!({
        "status": output.status.code(),
        "success": output.status.success(),
        "stdout": String::from_utf8_lossy(&output.stdout).trim(),
        "stderr": String::from_utf8_lossy(&output.stderr).trim()
    }))
}

fn macos_service_runtime(output: &Value) -> Value {
    let stdout = output
        .get("stdout")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let stderr = output
        .get("stderr")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let success = output
        .get("success")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    if !success {
        let not_loaded = stderr.contains("Could not find service")
            || stderr.contains("could not find service")
            || stderr.contains("service not found");
        return json!({
            "loaded": !not_loaded,
            "running": false,
            "state": Value::Null,
            "raw": output
        });
    }

    let state = stdout.lines().find_map(|line| {
        line.trim()
            .strip_prefix("state = ")
            .map(|value| value.trim().to_string())
    });
    let running = matches!(state.as_deref(), Some("running"));
    json!({
        "loaded": true,
        "running": running,
        "state": state,
        "raw": output
    })
}

fn linux_service_runtime(unit_name: &str, status_output: &Value) -> Result<Value> {
    let active_output = run_shell_command(&format!(
        "systemctl --user is-active {}",
        shell_quote(unit_name)
    ))?;
    let active = active_output
        .get("stdout")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .trim()
        .to_string();
    let loaded = status_output
        .get("success")
        .and_then(Value::as_bool)
        .unwrap_or(false)
        || active != "inactive";
    Ok(json!({
        "loaded": loaded,
        "running": active == "active",
        "state": if active.is_empty() { Value::Null } else { json!(active) },
        "raw": {
            "status": status_output,
            "isActive": active_output
        }
    }))
}

fn service_runtime_status(spec: &DaemonServiceSpec) -> Result<Value> {
    if !spec.service_path.exists() {
        return Ok(json!({
            "loaded": false,
            "running": false,
            "state": Value::Null,
            "raw": Value::Null
        }));
    }

    if cfg!(target_os = "macos") {
        let output = run_shell_command(&spec.status_command)?;
        return Ok(macos_service_runtime(&output));
    }

    if cfg!(target_os = "linux") {
        let output = run_shell_command(&spec.status_command)?;
        return linux_service_runtime(&spec.unit_name, &output);
    }

    Ok(json!({
        "loaded": false,
        "running": false,
        "state": Value::Null,
        "raw": Value::Null
    }))
}

pub(crate) fn start_daemon_service(label: &str, dry_run: bool) -> Result<Value> {
    let spec = daemon_service_spec(label, "tinyatb")?;
    let command = spec.start_command.clone();
    if dry_run {
        return Ok(json!({
            "ok": true,
            "action": "daemon_start",
            "dryRun": true,
            "label": spec.unit_name,
            "command": command,
            "output": Value::Null
        }));
    }
    let state_dir = state_dir_path()?;
    match inspect_unit_ownership(&spec, &state_dir)? {
        UnitOwnership::OwnedByThisInstance => {}
        UnitOwnership::Missing => {
            bail!(
                "service `{}` is not installed at {}; run `tinyatb daemon install` first",
                spec.unit_name,
                spec.service_path.display()
            );
        }
        UnitOwnership::ForeignService => {
            bail!(
                "refusing to start {}: service file is not managed by tinyATB",
                spec.service_path.display()
            );
        }
        UnitOwnership::OtherTinyatbInstance(other) => {
            bail!(
                "refusing to start service `{}`: it manages another tinyATB state directory ({})",
                spec.unit_name,
                other.display()
            );
        }
    }
    let output = run_shell_command(&command)?;
    let command_ok = output
        .get("success")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    // The start command returning 0 does not prove the daemon stayed up (bad
    // plist/unit contents, wrong binary path, crash on boot). Poll the service
    // manager until it reports running or the grace window expires.
    let mut verified_running = false;
    let mut runtime = Value::Null;
    if command_ok {
        for _ in 0..15 {
            runtime = service_runtime_status(&spec)?;
            if runtime.get("running").and_then(Value::as_bool) == Some(true) {
                verified_running = true;
                break;
            }
            thread::sleep(Duration::from_millis(400));
        }
    }
    // A failed start is a hard error so `tinyatb daemon start` exits non-zero
    // and callers (setup) cannot silently report success.
    if !command_ok {
        bail!(
            "daemon start command failed (`{}`): status {:?}, stderr: {}",
            command,
            output.get("status").and_then(Value::as_i64),
            output.get("stderr").and_then(Value::as_str).unwrap_or("")
        );
    }
    if !verified_running {
        bail!(
            "daemon start command succeeded but service `{}` never reached running state within the grace window; check the daemon logs ({})",
            spec.unit_name,
            spec.stderr_log.display()
        );
    }
    Ok(json!({
        "ok": true,
        "action": "daemon_start",
        "dryRun": false,
        "label": spec.unit_name,
        "command": command,
        "output": output,
        "verifiedRunning": true,
        "serviceStatus": runtime
    }))
}

pub(crate) fn stop_daemon_service(label: &str, dry_run: bool) -> Result<Value> {
    let spec = daemon_service_spec(label, "tinyatb")?;
    let state_dir = state_dir_path()?;
    if !dry_run {
        match inspect_unit_ownership(&spec, &state_dir)? {
            UnitOwnership::OwnedByThisInstance => {}
            UnitOwnership::Missing => {
                bail!(
                    "service `{}` is not installed at {}",
                    spec.unit_name,
                    spec.service_path.display()
                );
            }
            UnitOwnership::ForeignService => {
                bail!(
                    "refusing to stop {}: service file is not managed by tinyATB",
                    spec.service_path.display()
                );
            }
            UnitOwnership::OtherTinyatbInstance(other) => {
                bail!(
                    "refusing to stop service `{}`: it manages another tinyATB state directory ({})",
                    spec.unit_name,
                    other.display()
                );
            }
        }
    }
    let command = spec.stop_command.clone();
    let output = if dry_run {
        None
    } else {
        let out = run_shell_command(&command)?;
        if out.get("success").and_then(Value::as_bool) != Some(true) {
            bail!(
                "daemon stop command failed (`{}`): status {:?}, stderr: {}",
                command,
                out.get("status").and_then(Value::as_i64),
                out.get("stderr").and_then(Value::as_str).unwrap_or("")
            );
        }
        Some(out)
    };
    Ok(json!({
        "ok": true,
        "action": "daemon_stop",
        "dryRun": dry_run,
        "label": spec.unit_name,
        "command": command,
        "output": output
    }))
}

pub(crate) fn daemon_service_status(label: &str) -> Result<Value> {
    let spec = daemon_service_spec(label, "tinyatb")?;
    let config_path = daemon_config_path()?;
    let service_status = service_runtime_status(&spec)?;
    let running = service_status
        .get("running")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let healthy = config_path.exists() && spec.service_path.exists() && running;
    Ok(json!({
        "ok": true,
        "action": "daemon_status",
        "label": spec.unit_name,
        "healthy": healthy,
        "configPath": config_path,
        "configExists": config_path.exists(),
        "servicePath": spec.service_path,
        "serviceExists": spec.service_path.exists(),
        "serviceStatus": service_status,
        "nextStep": if healthy {
            Value::Null
        } else {
            json!("Run `tinyatb daemon start` to restore background Telegram delivery.")
        },
        "statusCommand": spec.status_command,
        "logs": {
            "stdout": spec.stdout_log,
            "stderr": spec.stderr_log
        }
    }))
}

pub(crate) fn daemon_service_logs(label: &str) -> Result<Value> {
    let spec = daemon_service_spec(label, "tinyatb")?;
    Ok(json!({
        "ok": true,
        "action": "daemon_logs",
        "label": spec.unit_name,
        "stdout": spec.stdout_log,
        "stderr": spec.stderr_log,
        "tailCommand": format!(
            "tail -f {} {}",
            shell_quote(&spec.stdout_log.display().to_string()),
            shell_quote(&spec.stderr_log.display().to_string())
        )
    }))
}

fn xml_escape(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&apos;")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{AgyConfig, DaemonConfig, TelegramConfig};
    use crate::state::create_state_db_in_memory;

    #[test]
    fn daemon_service_spec_renders_systemd_or_launchd_for_tinyatb() {
        let _guard = crate::state::test_env_lock();
        let root = std::env::temp_dir().join(format!("tinyatb-svc-spec-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();
        std::env::set_var("TINYATB_STATE_DIR", root.join("state"));
        std::env::set_var("TINYATB_SERVICE_DIR", root.join("svc"));

        let spec = daemon_service_spec("tinyatb", "/usr/local/bin/tinyatb").unwrap();
        assert!(spec.contents.contains("tinyatb"));
        assert!(spec.contents.contains("daemon"));
        if cfg!(target_os = "linux") {
            assert!(spec.contents.contains("Delegate=yes"));
            assert!(spec.contents.contains("KillMode=process"));
        }

        std::env::remove_var("TINYATB_SERVICE_DIR");
        std::env::remove_var("TINYATB_STATE_DIR");
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn process_bridge_turns_rebinds_new_turn_placeholder_and_enqueues_answer() {
        let conn = create_state_db_in_memory().unwrap();
        let log_path =
            std::env::temp_dir().join(format!("tinyatb-daemon-turn-{}.log", std::process::id()));
        fs::write(
            &log_path,
            r#"{"conversation_id":"real-agy-uuid-42","status":"SUCCESS","response":"Hello from agy!\n"}"#,
        )
        .unwrap();

        crate::state::register_bridge_turn(
            &conn,
            "turn-new-42",
            "pending-placeholder-42",
            &log_path.display().to_string(),
            Some(99999),
            None,
            None,
            Some(99999),
            Some("12345"),
            Some("boot-1"),
            1000,
        )
        .unwrap();
        crate::state::insert_telegram_message_route(
            &conn,
            "chat-1",
            501,
            "pending-placeholder-42",
            "ev-new-42",
            1000,
        )
        .unwrap();

        let cfg = DaemonConfig {
            version: 1,
            bridge_command: "tinyatb".into(),
            events: "thread_waiting,thread_completed".into(),
            telegram: Some(TelegramConfig {
                bot_token: "123:tok".into(),
                chat_id: "chat-1".into(),
                allowed_user_id: None,
            }),
            agy: Some(AgyConfig::default()),
            projects: vec![],
        };

        let out = process_bridge_turns(&conn, &cfg, 1200).unwrap();
        assert_eq!(out["answered"], 1);
        let rebound = crate::state::lookup_telegram_message_route(&conn, "chat-1", 501).unwrap();
        assert_eq!(rebound.as_deref(), Some("real-agy-uuid-42"));
        assert_eq!(crate::state::pending_outbound_count(&conn).unwrap(), 1);

        let _ = fs::remove_file(&log_path);
    }
}
