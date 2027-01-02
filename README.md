# Agy-Telegram-Bridge (`tinyatb`)

**Google Antigravity (`agy`) × Telegram away-mode Bridge.** A port of
[Claude-Telegram-Bridge (`tinyCTB`)](https://github.com/charleschan2006-alias/Claude-Telegram-Bridge)
(and [codex-telegram-bridge](https://github.com/HanifCarroll/codex-telegram-bridge))
adapted for local **Google Antigravity CLI (`agy`)** conversations.

[English](#how-it-works) | [简体中文](#原理简述) | [Architecture & Hooks Guide](docs/architecture.md)

The product rule is simple:

- **At your computer (`/back`)**: nothing about local sessions is pushed remotely.
- **Stepping away (`/away`)**: every top-level Antigravity CLI conversation that
  completes a turn, hits a gated tool call, or invokes `ask_question` pushes an
  actionable notification to Telegram (internal subagent child turns are
  filtered out automatically).
- **Answer choices & approvals from your phone**:
  - `ask_question` prompts push clickable colored-dot inline buttons for
    single-select, **native Telegram multi-answer polls (`sendPoll`)** for
    multi-select (2–10 options), and multi-question batch messages (`【第 k/N 问】`
    with staging, partial submission, and 60-second unanswered reminders).
  - Mutating tool calls inside Telegram-started headless turns (and optional
    interactive `approvalTools` in `/away` mode) push **✅ Approve / 🔁 Approve
    for session / ❌ Deny** buttons.
  - While an interactive session waits on Telegram, a non-intrusive single-line
    reverse-video status bar (`⏳ tinyATB：...`) sits on row 1 of the session's
    terminal (`pts`) and clears cleanly via `SIGWINCH` repaint on exit or `/back`.
- **Reply to continue**: use Telegram's **Reply** action on any session
  notification to continue that exact conversation via a supervised headless
  `agy -p --conversation <conversation-id>`, with the answer pushed back to Telegram.
- **Telegram-initiated turns**: turns started from Telegram (a Reply or `/new`)
  always push their answer back and enforce `headlessApprovalTools` via Telegram
  whether or not `/away` is enabled — `/away` only gates notifications about
  local sessions.
- **`/threads` & `/stop`**: `/threads` lists recent conversations (preferring
  your `/rename` title from `annotations/<id>.pbtxt`) and re-offers open
  approvals/questions; `/stop` terminates running headless turns via Linux
  cgroup v2 (`cgroup.kill`).

Linux (Ubuntu, systemd user service with cgroup v2 delegation) is the primary
platform. macOS (`launchd` user agent) has experimental support.

## How it works

There is no long-running model wrapper server to maintain. `tinyatb` integrates
directly with Antigravity's documented local surfaces:

1. **Lifecycle Hooks (`~/.gemini/config/hooks.json`)** — `tinyatb setup` (or
   `tinyatb hooks install`) registers a single `"tinyatb"` named hook entry
   while preserving any other named hooks you have configured:
   - `SessionStart` & `Stop` (flat handlers) → `tinyatb hook-event` (spools
     events atomically under `~/.tinyatb/events/`, filters out child subagents
     where `rootConversationId != conversationId`, binds `/new` turns to their
     minted `conversationId`, and emits strict protojson on `stdout`: `{}` by
     default, or `{"decision": "continue", "reason": "..."}` once per turn in
     `/away` mode when the model stops after a colon-ended choice lead-in
     without invoking `ask_question`).
   - `PreInvocation` (flat handler) → `tinyatb prompt-context` (on
     `invocationNum == 0` in away mode, injects a `systemMessage` encouraging
     `agy` to ask user choices through `ask_question`).
   - `PreToolUse` (grouped regex matchers) →
     - `matcher: "ask_question"` → `tinyatb question-gate`
     - `matcher: "run_command|write_file|edit_file|..."` → `tinyatb headless-approval-gate`
     - optional `approvalTools` matcher → `tinyatb approval-gate`
   - `PostToolUse` (grouped regex matcher) →
     - `matcher: "ask_question"` → `tinyatb question-answered-gate` (settles X11
       TUI双向竞速 prompts and records authoritative answers from `transcript.jsonl`)
2. **Conversation Metadata & Transcripts** —
   - `~/.gemini/antigravity-cli/brain/<id>/.system_generated/logs/transcript.jsonl`
     (fallback `transcript_full.jsonl`) is scanned with nanosecond+inode
     fingerprint caching for user prompts and assistant responses.
   - `~/.gemini/antigravity-cli/annotations/<id>.pbtxt` provides user `/rename`
     titles (taking top priority), and `conversation_summaries.db` is queried
     **read-only** (`SQLITE_OPEN_READ_ONLY`) for workspace paths
     (`workspace_uris` `file://` → `cwd`), summary titles, and subagent
     exclusion (`nesting_depth > 0` or non-empty `parent_conversation_id`).
3. **Supervised Headless CLI (`agy -p`)** —
   - Replies spawn `agy -p "telegram：<text>" --conversation <conversation-id>
     --output-format json --disable-slash-commands` with
     `TINYATB_BRIDGE_TURN=<turn_id>`.
   - `/new` spawns `agy -p "telegram：<text>" --output-format json ...` in the
     selected project directory (without `--conversation`, since `agy` mints new
     conversation UUIDs) and atomically rebinds the local placeholder route to
     the minted `conversation_id` as soon as `SessionStart` or the turn's JSON
     output reports it.
   - Answers are read directly from each turn's dedicated log under
     `~/.tinyatb/logs/turns/` (`{"conversation_id", "status", "response"}`),
     never misattributed from concurrent terminal `Stop` hooks.
4. **Fail-Closed Headless Approvals & `ask_question` Routing** —
   - Headless turns run with `--dangerously-skip-permissions` by default so
     non-interactive mode never stalls on TUI prompts, while
     `headless-approval-gate` intercepts every tool in `headlessApprovalTools`
     (default: `run_command`, `write_file`, `edit_file`, `send_command_input`,
     `delete_file`, `delete_directory`, `edit_notebook`, `execute_notebook`).
     **Timeout, `/stop`, or any internal error outputs `{"decision": "deny",
     "reason": "..."}` (fail closed)**. User terminal sessions carry no
     `TINYATB_BRIDGE_TURN` token and exit the headless gate in < 0.5 ms without
     touching disk or SQLite.
   - `question-gate` intercepts `ask_question`:
     - **X11 Terminal TUI Bidirectional Racing (`v0.2.0`)**: when an interactive
       `agy` session runs in an X11 terminal with an active `XInput2`
       `RawKeyPressMask` keyboard listener, `question-gate` pushes buttons /
       native multi-select polls to Telegram and immediately returns `{}` so
       `agy`'s BubbleTea v2 `AskQuestionModel` opens natively on the desktop
       screen. Whichever surface answers first wins (`电脑优先` physical-key
       fence + `OSC 2` `pts` title mark + `XTEST` cursor/checkbox/PRIMARY-paste
       injection + `PostToolUse` `question-answered-gate` authoritative sync).
     - **Headless / SSH / tmux Held Gate**: when no X11 terminal window is
       attached (e.g. headless `/new` or `Reply` turns, SSH, or `tmux`), holds in
       `PreToolUse` and returns the user's authoritative choice(s) via `deny` +
       `reason`. Settled prompts automatically collapse their Telegram inline
       keyboards and stop active polls.

## Install

**Prebuilt binary (Linux x86_64 / ARM64 & macOS Apple Silicon — no Rust toolchain needed):**

```bash
curl -fsSL https://raw.githubusercontent.com/charleschan2006-alias/Agy-Telegram-Bridge/main/scripts/install.sh | bash
```

Installs the prebuilt binary (static musl on Linux `x86_64`/`aarch64`, native
Mach-O on macOS `arm64`) to `~/.local/bin/tinyatb` with `sha256` verification.

**From source (Linux / macOS, Rust ≥ 1.81):**

```bash
cargo install --locked --git https://github.com/charleschan2006-alias/Agy-Telegram-Bridge
# or, from a local checkout:
cargo install --locked --path .
```

## Quick start

```bash
# 1. One-step setup: Telegram pairing + hooks.json + systemd/launchd daemon
tinyatb setup --bot-token <telegram-bot-token>

# 2. Verify agy binary, hooks, config, and daemon health
tinyatb doctor
tinyatb telegram test --message "tinyATB is ready"
```

During interactive setup, open your bot in Telegram and send `/start` to pair
your chat automatically (or pass `--chat-id` and `--allowed-user-id` directly).
Restart any already-running `agy` sessions (or run `agy server restart --wait`)
so they reload `~/.gemini/config/hooks.json`.

> **Running alongside `tinyCTB`:** Use a **separate Telegram bot token** for
> `tinyatb` (e.g., `@your_agy_bot`). Two daemons cannot `getUpdates` long-poll
> the same Telegram bot token simultaneously.

### Telegram commands

| Command | Effect |
|---|---|
| `/away` | enable remote notifications (verifies/repairs `hooks.json` + `agy` binary first) |
| `/back` | disable local-session notifications, hand held gates back to terminal, clear pending queue |
| `/threads [n]` | list recent `agy` conversations and re-offer open approvals/questions; Reply to continue |
| `/stop [id]` | stop every running headless turn, or just `<conversation-id>` |
| `/new <prompt>` | start a new `agy` conversation in the active project |
| `/project [id]` | list or switch the project directory used by `/new` |
| `/status` | away state, `agy` binary & hook health, waiting conversations |
| `/repair` | re-install `hooks.json` entry and re-check `agy` binary |
| `/help` | show available Telegram commands |

### CLI surface

`setup`, `doctor`, `away on|off|status`, `threads`, `waiting`, `inbox`,
`show <id>`, `reply <id> -m ...`, `new --cwd ... <prompt>`,
`projects list|add|import|remove`, `hooks install|uninstall|status`,
`daemon run|install|uninstall|start|stop|status|logs`,
`telegram setup|status|test`, `reset`.

All runtime state lives in `~/.tinyatb/` (`config.json` mode `0600`,
`state.db`, `events/`, `logs/`). `tinyatb reset` wipes runtime state while
preserving `config.json`.

## Configuration

`~/.tinyatb/config.json` — see
[examples/config.example.json](examples/config.example.json).

- `agy.executionMode` — execution mode for headless `agy -p` turns started from
  Telegram: `dangerouslySkipPermissions` (default, paired with
  `headlessApprovalTools`), `auto`, `accept-edits`, `plan`, `default`.
- `agy.model` — optional `--model` override for headless turns (`null` uses
  `agy`'s configured default model in `~/.gemini/antigravity-cli/settings.json`).
- `agy.approvalTools` — optional list of tools that interactive sessions must
  confirm via Telegram while `/away` is on. Default `[]` (off, so autonomous
  local sessions are not blocked on every call).
- `agy.headlessApprovalTools` — tools a headless Telegram turn must get approved
  via Telegram before running. Default: `["run_command", "write_file",
  "edit_file", "send_command_input", "delete_file", "delete_directory",
  "edit_notebook", "execute_notebook"]`; `[]` turns the headless gate off.
  Re-run `tinyatb hooks install` (or send `/away` / `/repair`) after changing
  tool lists.
- `agy.approvalTimeoutSeconds` — seconds a gate waits before timing out
  (default `300`, clamped `5..=86400`). Interactive gates hand back to the
  terminal on timeout; headless turns deny on timeout.
- `agy.sessionScanLimit` — recent conversation transcripts scanned per sync
  cycle (default `50`).
- `AGY_BIN` — authoritative override for `agy` executable resolution.
- `TINYATB_STATE_DIR` — overrides `~/.tinyatb` (mainly for isolated tests).

## 原理简述

`tinyATB` 将 [Claude-Telegram-Bridge (`tinyCTB`)](https://github.com/charleschan2006-alias/Claude-Telegram-Bridge)
完整移植到了 **Google Antigravity CLI (`agy`)** 后端：

- **钩子注册（`~/.gemini/config/hooks.json`）**：`tinyatb setup` 在全局
  `hooks.json` 中幂等写入顶层具名钩子 `"tinyatb"`（保留其它自定义钩子）：
  - `SessionStart` / `Stop`（扁平列表）→ `tinyatb hook-event`，原子落盘至
    `~/.tinyatb/events/`，自动过滤 `rootConversationId != conversationId` 的子代
    理事件，且严格在标准输出打印 `{}` 以满足 `agy` protojson 校验。
  - `PreInvocation` → `tinyatb prompt-context`，离座且 `invocationNum == 0` 时注
    入单条提示，引导模型优先调用 `ask_question`。
  - `PreToolUse`（带正则 matcher 分组）→ `question-gate`（拦截 `ask_question`）、
    `headless-approval-gate`（拦截无头回合写/执行类工具）以及可选的
    `approval-gate`（离座交互审批）；`PostToolUse(ask_question)` →
    `question-answered-gate`（采集终端原生弹窗结果并收起手机按钮/投票）。
- **会话发现与标题优先级**：扫描
  `~/.gemini/antigravity-cli/brain/<id>/.system_generated/logs/transcript.jsonl`，
  自动剥离 `<USER_REQUEST>` 标签提取纯净对话；以只读模式查询
  `conversation_summaries.db` 获取工作区路径（`workspace_uris`）并排除子代理会话
  （`nesting_depth > 0` 或非空 `parent_conversation_id`）；优先展示用户通过
  `/rename` 设置在 `annotations/<id>.pbtxt` 中的会话名称。
- **回复续聊与新会话绑定**：在 Telegram 中对通知消息使用 **Reply** 会启动受 Linux
  cgroup v2（`Delegate=yes` + `KillMode=process` + `cgroup.kill`）监管的无头进程
  `agy -p "telegram：<内容>" --conversation <会话ID> --output-format json`，并从该回合
  专属日志读回答案。`/new` 启动新会话时不传伪造 UUID，待 `SessionStart` 或最终
  JSON 返回真实 `conversation_id` 时在单事务内把消息路由、待办审批与 typing 状态原
  子重绑到真实会话 ID。
- **远程审批与 `ask_question` 投票/按钮作答**：
  - 无头回合通过 `TINYATB_BRIDGE_TURN` 环境令牌识别，无视 `/away` 开关，所有
    `headlessApprovalTools` 工具均须点击 Telegram 按钮放行，**超时或内部故障一律
    fail-closed 返回 `deny`**；文字回复审批消息会被明确拒收且绝不注入会话。
  - `ask_question` 单选题推送彩点字母按钮（`🔴A`～`⚫H`）并支持自由文本回复，多选
    题（2–10 项）推送 **Telegram 原生多选投票（`sendPoll`）**，多题调用按序拆分为
    `【第 k/N 问】`（支持暂存改选、撤回投票、部分提交按钮与 60 秒停顿提醒）；等待
    期间在本地终端第 1 行显示反色单行状态条，答完或结算后自动收起手机按钮并停止投
    票。详见 [docs/architecture.md](docs/architecture.md)。
