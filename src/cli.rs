use clap::{Parser, Subcommand};

#[derive(Parser, Debug)]
#[command(name = "tinyatb")]
#[command(version)]
#[command(
    about = "Control local Google Antigravity (agy) sessions and keep working through Telegram when away"
)]
pub(crate) struct Cli {
    #[command(subcommand)]
    pub(crate) command: Commands,
}

#[derive(Subcommand, Debug)]
pub(crate) enum Commands {
    #[command(
        about = "Configure Telegram delivery, Antigravity (agy) hooks, and the daemon service in one step"
    )]
    Setup {
        #[arg(long)]
        bot_token: Option<String>,
        #[arg(long)]
        chat_id: Option<String>,
        #[arg(long)]
        allowed_user_id: Option<String>,
        #[arg(long, default_value = crate::DEFAULT_NOTIFICATION_EVENTS)]
        events: String,
        #[arg(long, default_value = "tinyatb")]
        bridge_command: String,
        #[arg(long, default_value = crate::DEFAULT_DAEMON_LABEL)]
        daemon_label: String,
        #[arg(long = "no-install-daemon", default_value_t = true, action = clap::ArgAction::SetFalse)]
        install_daemon: bool,
        #[arg(long = "no-start-daemon", default_value_t = true, action = clap::ArgAction::SetFalse)]
        start_daemon: bool,
        #[arg(long = "no-install-hooks", default_value_t = true, action = clap::ArgAction::SetFalse)]
        install_hooks: bool,
        #[arg(long, default_value_t = 60_000)]
        pair_timeout_ms: u64,
        #[arg(long, default_value_t = false)]
        dry_run: bool,
    },
    #[command(about = "Inspect the Antigravity (agy) and bridge setup")]
    Doctor,
    #[command(about = "Choose whether Antigravity sessions may notify you remotely")]
    Away {
        #[command(subcommand)]
        command: AwayCommands,
    },
    #[command(about = "List recent Antigravity conversations")]
    Threads {
        #[arg(long, default_value_t = 25)]
        limit: u64,
    },
    #[command(about = "List conversations waiting for user attention")]
    Waiting {
        #[arg(long)]
        project: Option<String>,
        #[arg(long, default_value_t = 25)]
        limit: u64,
    },
    #[command(about = "List actionable conversation inbox rows")]
    Inbox {
        #[arg(long)]
        project: Option<String>,
        #[arg(long)]
        status: Option<String>,
        #[arg(long)]
        attention: Option<String>,
        #[arg(long = "waiting-on")]
        waiting_on: Option<String>,
        #[arg(long, default_value_t = 25)]
        limit: u64,
    },
    #[command(about = "Run and manage the proactive notification daemon")]
    Daemon {
        #[command(subcommand)]
        command: DaemonCommands,
    },
    #[command(about = "Configure direct Telegram delivery and reply routing")]
    Telegram {
        #[command(subcommand)]
        command: TelegramCommands,
    },
    #[command(about = "Manage Antigravity (agy) hook registration for tinyATB")]
    Hooks {
        #[command(subcommand)]
        command: HookCommands,
    },
    #[command(
        hide = true,
        about = "Receive one Antigravity hook payload on stdin and spool it for the daemon"
    )]
    HookEvent,
    #[command(
        hide = true,
        about = "PreToolUse hook: confirm a gated tool call from Telegram in away mode"
    )]
    ApprovalGate,
    #[command(
        hide = true,
        about = "PreToolUse hook: confirm a gated tool call inside a headless Telegram turn"
    )]
    HeadlessApprovalGate,
    #[command(
        hide = true,
        about = "PreToolUse hook: answer an ask_question call from Telegram while away"
    )]
    QuestionGate,
    #[command(
        hide = true,
        about = "PostToolUse hook: record native ask_question completion and settle phone prompts"
    )]
    QuestionAnsweredGate,
    #[command(
        hide = true,
        about = "PreInvocation hook: teach away-mode sessions to ask choices via ask_question"
    )]
    PromptContext,
    #[command(about = "Manage the curated project registry for Telegram-created conversations")]
    Projects {
        #[command(subcommand)]
        command: ProjectCommands,
    },
    #[command(
        hide = true,
        about = "Sync local Antigravity conversation state into the cache"
    )]
    Sync {
        #[arg(long, default_value_t = 50)]
        limit: u64,
    },
    #[command(about = "Start a new Antigravity conversation in a project directory")]
    New {
        #[arg(long)]
        cwd: Option<String>,
        #[arg(long, short = 'm')]
        message: Option<String>,
        #[arg(long, default_value_t = false)]
        dry_run: bool,
        prompt: Vec<String>,
    },
    #[command(about = "Show a conversation with derived bridge state and recent messages")]
    Show {
        thread_id: String,
        #[arg(long, default_value_t = 20)]
        messages: usize,
    },
    #[command(about = "Send a follow-up message into an existing Antigravity conversation")]
    Reply {
        thread_id: String,
        #[arg(long, short = 'm')]
        message: Option<String>,
        #[arg(long, default_value_t = false)]
        dry_run: bool,
        prompt: Vec<String>,
    },
    #[command(about = "Reset runtime state to initial (keeps config.json)")]
    Reset {
        #[arg(long, default_value_t = false)]
        dry_run: bool,
    },
}

#[derive(Subcommand, Debug)]
pub(crate) enum AwayCommands {
    On,
    Off,
    Status,
}

#[derive(Subcommand, Debug)]
pub(crate) enum HookCommands {
    #[command(about = "Install tinyATB hooks into ~/.gemini/config/hooks.json")]
    Install {
        #[arg(long, default_value = "tinyatb")]
        bridge_command: String,
        #[arg(long, default_value_t = false)]
        dry_run: bool,
    },
    #[command(about = "Remove tinyATB hooks from ~/.gemini/config/hooks.json")]
    Uninstall {
        #[arg(long, default_value_t = false)]
        dry_run: bool,
    },
    #[command(about = "Show hook installation status")]
    Status,
}

#[derive(Subcommand, Debug)]
pub(crate) enum DaemonCommands {
    #[command(about = "Run the proactive notification daemon")]
    Run {
        #[arg(long, default_value_t = false)]
        once: bool,
        #[arg(long = "poll-interval", default_value_t = 500)]
        poll_interval: u64,
        #[arg(long, default_value_t = 10000)]
        timeout_ms: u64,
    },
    #[command(about = "Install the proactive notification daemon as a user service")]
    Install {
        #[arg(long, default_value_t = false)]
        dry_run: bool,
        #[arg(long, default_value = crate::DEFAULT_DAEMON_LABEL)]
        label: String,
        #[arg(long, default_value = "tinyatb")]
        bridge_command: String,
    },
    #[command(about = "Uninstall the proactive notification daemon user service")]
    Uninstall {
        #[arg(long, default_value_t = false)]
        dry_run: bool,
        #[arg(long, default_value = crate::DEFAULT_DAEMON_LABEL)]
        label: String,
    },
    #[command(about = "Start the proactive notification daemon user service")]
    Start {
        #[arg(long, default_value_t = false)]
        dry_run: bool,
        #[arg(long, default_value = crate::DEFAULT_DAEMON_LABEL)]
        label: String,
    },
    #[command(about = "Stop the proactive notification daemon user service")]
    Stop {
        #[arg(long, default_value_t = false)]
        dry_run: bool,
        #[arg(long, default_value = crate::DEFAULT_DAEMON_LABEL)]
        label: String,
    },
    #[command(about = "Show proactive notification daemon status")]
    Status {
        #[arg(long, default_value = crate::DEFAULT_DAEMON_LABEL)]
        label: String,
    },
    #[command(about = "Show proactive notification daemon log paths")]
    Logs {
        #[arg(long, default_value = crate::DEFAULT_DAEMON_LABEL)]
        label: String,
    },
}

#[derive(Subcommand, Debug)]
pub(crate) enum TelegramCommands {
    #[command(about = "Configure the bridge-owned Telegram bot transport")]
    Setup {
        #[arg(long)]
        bot_token: Option<String>,
        #[arg(long)]
        chat_id: Option<String>,
        #[arg(long)]
        allowed_user_id: Option<String>,
        #[arg(long, default_value = crate::DEFAULT_NOTIFICATION_EVENTS)]
        events: String,
        #[arg(long, default_value = "tinyatb")]
        bridge_command: String,
        #[arg(long, default_value_t = 60_000)]
        pair_timeout_ms: u64,
        #[arg(long, default_value_t = false)]
        dry_run: bool,
    },
    #[command(about = "Show direct Telegram transport configuration")]
    Status,
    #[command(about = "Send a test Telegram notification using the bridge config")]
    Test {
        #[arg(long, default_value = "tinyATB Telegram bridge test")]
        message: String,
        #[arg(long, default_value_t = 10000)]
        timeout_ms: u64,
        #[arg(long, default_value_t = false)]
        dry_run: bool,
    },
}

#[derive(Subcommand, Debug)]
pub(crate) enum ProjectCommands {
    #[command(about = "List configured projects and observed workspace candidates")]
    List {
        #[arg(long, default_value_t = 10)]
        observed_limit: u64,
    },
    #[command(about = "Add one curated project to the registry")]
    Add {
        cwd: String,
        #[arg(long)]
        id: Option<String>,
        #[arg(long)]
        label: Option<String>,
        #[arg(long = "alias")]
        aliases: Vec<String>,
        #[arg(long, default_value_t = false)]
        dry_run: bool,
    },
    #[command(about = "Import curated project entries from observed Antigravity workspaces")]
    Import {
        #[arg(long, default_value_t = 25)]
        limit: u64,
        #[arg(long, default_value_t = false)]
        dry_run: bool,
    },
    #[command(about = "Remove one project from the curated registry")]
    Remove {
        id: String,
        #[arg(long, default_value_t = false)]
        dry_run: bool,
    },
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    #[test]
    fn cli_accepts_daemon_lifecycle_commands() {
        for args in [
            vec!["tinyatb", "daemon", "run", "--once"],
            vec![
                "tinyatb",
                "daemon",
                "install",
                "--dry-run",
                "--bridge-command",
                "tinyatb",
            ],
            vec!["tinyatb", "daemon", "uninstall", "--dry-run"],
            vec!["tinyatb", "daemon", "start", "--dry-run"],
            vec!["tinyatb", "daemon", "stop", "--dry-run"],
            vec!["tinyatb", "daemon", "status"],
            vec!["tinyatb", "daemon", "logs"],
        ] {
            let parsed = Cli::try_parse_from(args.clone());
            assert!(
                parsed.is_ok(),
                "daemon command should parse: {args:?}: {parsed:?}"
            );
        }
    }

    #[test]
    fn cli_accepts_hook_and_reply_commands() {
        for args in [
            vec!["tinyatb", "hooks", "install", "--dry-run"],
            vec!["tinyatb", "hooks", "uninstall", "--dry-run"],
            vec!["tinyatb", "hooks", "status"],
            vec!["tinyatb", "reply", "abc", "-m", "hello"],
            vec!["tinyatb", "new", "--cwd", "/tmp", "hello"],
        ] {
            let parsed = Cli::try_parse_from(args.clone());
            assert!(parsed.is_ok(), "command should parse: {args:?}: {parsed:?}");
        }
    }
}
