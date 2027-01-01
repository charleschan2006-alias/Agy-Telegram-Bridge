# tinyATB 架构与 Antigravity (`agy`) 接口契约说明

本文档记录 `tinyATB`（移植自 [Claude-Telegram-Bridge](https://github.com/charleschan2006-alias/Claude-Telegram-Bridge)）与 Google Antigravity CLI（`agy`）对接的核心设计、实测契约与安全不变量。

---

## 一、`tinyCTB` → `tinyATB` 核心接口映射表

| 维度 | `tinyCTB`（Claude Code） | `tinyATB`（Antigravity `agy`） |
|---|---|---|
| 二进制与服务名 | `tinyctb` / `tinyctb.service` / `~/.tinyctb/` | `tinyatb` / `tinyatb.service` / `~/.tinyatb/` |
| 后端可执行文件环境变量 | `CLAUDE_BIN` | `AGY_BIN`（优先权威覆盖，回退 `~/.local/bin/agy`、`~/.gemini/bin/agy`、`PATH`） |
| 无头回合环境令牌 | `TINYCTB_BRIDGE_TURN` | `TINYATB_BRIDGE_TURN`（经 `agy 1.6.1` 真机验证可传入钩子子进程） |
| 钩子配置文件与结构 | `~/.claude/settings.json`（`hooks.<Event>` 分组数组） | `~/.gemini/config/hooks.json`（顶层具名键 `"tinyatb"`：`SessionStart`/`Stop`/`PreInvocation` 为扁平数组，`PreToolUse`/`PostToolUse` 为带正则 `matcher` 的分组数组） |
| Hook 标准输出解析 | 宽松 JSON（忽略未知字段，`hookSpecificOutput`） | **严格 protojson**（未知顶层键会导致反序列化报错并 fail open；`hook-event` 输出 `{}` 或在 `/away` 检测到漏调 `ask_question` 时单回合至多一次输出 `{"decision": "continue", "reason": "..."}`，`PreToolUse` 仅输出 `{"decision": "allow"}` / `{"decision": "deny", "reason": "..."}` / `{}`） |
| 会话转录与元数据 | `~/.claude/projects/*/<id>.jsonl` | `~/.gemini/antigravity-cli/brain/<id>/.system_generated/logs/transcript.jsonl` + 只读 `conversation_summaries.db` + `annotations/<id>.pbtxt`（`/rename` 标题） |
| 子代理过滤 | `isSidechain: true` | Hook 层过滤 `rootConversationId != conversationId`；扫描层过滤 `nesting_depth > 0` 或非空 `parent_conversation_id` |
| 无头续聊命令 | `claude -p ... --resume <id> --output-format json` | `agy -p "telegram：..." --conversation <id> --output-format json --disable-slash-commands` |
| `/new` 新会话 ID 绑定 | 本地生成 UUID 传 `--session-id <uuid>` | `agy` 拒绝未知 `--conversation <uuid>`；由 `agy -p` 自生 UUID，经 `SessionStart` 钩子与最终 JSON `conversation_id` 原子重绑 `pending-*` 路由 |
| 问题工具拦截与回传 | `PreToolUse(AskUserQuestion)` + `updatedInput.answers`（或 X11/attach 送键） | X11 桌面终端会话：`PreToolUse(ask_question)` 秒放行 `{}` 打开原生 TUI 弹窗 + `OSC 2` 标记与 `XTEST` 送键 + `PostToolUse` `question-answered-gate` 权威落库；无头/SSH/tmux：`deny` + `reason` 回灌 |

---

## 二、经 `agy 1.6.1` 真机实测确认的承重事实

1. **严格 protojson 与用户钩子默认 fail-open**
   - `agy` 使用 protojson 解析所有钩子的 `stdout`：任何多余键或语法错误都会导致钩子解析失败并对工具调用 **fail open**（放行）。
   - 因此 `tinyatb` 的所有钩子入口均保证：退出码恒为 `0`，诊断日志仅写 `stderr`，`stdout` 仅输出对应 proto 消息允许的最小字段集；`headless-approval-gate` 为不可失败函数（返回 `Value` 而非 `Result`），任何配置/数据库异常均显式构造合法的 `{"decision": "deny", "reason": "..."}`。
2. **`always-proceed` 下 `PreToolUse` `deny` 仍具硬拦截效力**
   - 即使用户在 `~/.gemini/antigravity-cli/settings.json` 配置了 `"toolPermission": "always-proceed"`，`PreToolUse` 返回 `{"decision": "deny", "reason": "..."}` 仍会硬阻止工具执行（以标记文件未生成实证），并将 `<reason>` 原文作为拒绝原因交给模型。
3. **`ask_question` 参数结构、X11 TUI 双向抢答（`v0.2.0`）与无头回灌**
   - `agy` 的 `ask_question` 入参位于 `toolCall.args.questions`，每项含 `question`、`options`（字符串数组）与 `is_multi_select`（布尔值）。
   - **X11 桌面终端双向竞速（`xtest_dialog.rs` + `xtest_answer.py`）**：当本地交互会话运行在 X11 终端且守护进程的 `XInput2` `RawKeyPressMask` 物理键盘监听器在线时（仅订阅 `RawKeyPressMask`，与 `tinyCTB` 的 `xinput test-xi2 --root` 无 `BadAccess` 冲突且无鼠标移动唤醒），`question-gate` 登记会话 `pts` 与进程启动 `ticks`、推送 Telegram 按钮/原生投票后立即返回 `{}` 放行，使 `agy` BubbleTea v2 原生 `AskQuestionModel` 选择器同步在桌面弹出：
     - **电脑端先按物理键盘（电脑优先）**：立即触发 `declare_pc_won` 或在 `PostToolUse(ask_question)`（`question-answered-gate`）读取 `transcript.jsonl`（校验 `step_index >= stepIdx`）落库真实答案，自动收起手机按钮并停止活跃投票。
     - **手机端先点按钮/投票/文字回复**：通过会话专属 `pts` 推入一次性 `OSC 2` 窗口标题（`CSI 22;2 t` 压栈、`OSC 2` 设标、`Drop` 自动 `CSI 23;2 t` 还原），精确聚焦目标终端窗口，在连续 `XInput2` 物理按键栅栏保护下按 `Down` / `Space` / `Return`（无 1..9 选项数上限；自由文本通过 X11 `PRIMARY` 选区 + `Shift+Insert` 粘贴，支持中文且不触碰系统 `CLIPBOARD`）送入原生对话框；15 秒未收到 `PostToolUse` 确认时由 `reopen_unconfirmed_deliveries` 自动告警并对单选题安全重开。
   - **无头 / SSH / tmux 阻塞回灌**：无 X11 终端窗口时，`question-gate` 保持阻塞等待并通过 `{"decision": "deny", "reason": "..."}` 将答案一次性回传模型；若用户在电脑前发送 `/back` 或等待超时，交互式网关返回 `{}` 将调用交回终端 TUI。
4. **`/new` 占位路由原子重绑（`rebind_bridge_turn_thread_id`）**
   - 对未知 UUID 调用 `agy -p --conversation <uuid>` 会立即报错 `conversation not found`。
   - `tinyatb` 在 `/new` 启动时先以 `pending-<uuid>` 登记 `bridge_turns` 与确认消息的 `telegram_message_routes`；一旦子进程触发 `SessionStart`（携带继承的 `TINYATB_BRIDGE_TURN` 与真实 `conversationId`）或回合结束写出 `{"conversation_id": "...", "status": "SUCCESS", "response": "..."}`，单事务同时将 `bridge_turns`、`telegram_message_routes`、`telegram_callback_routes`、`pending_approvals`、`pending_questions` 与 `telegram_typing:*` 迁移至真实 `conversation_id`。

---

## 三、不可妥协的安全与可靠性规则

- **超时绝不自动允许**：交互式网关超时或 `/back` 返回 `{}` 交还终端；无头回合背后无终端且默认带 `--dangerously-skip-permissions`，超时、`/stop` 或任何内部错误一律返回 `deny`（fail closed）。
- **文字永不构成工具授权**：审批仅接受 **✅ 允许 / 🔁 本会话都允许 / ❌ 拒绝** 内联按钮；对审批消息的文字 Reply 会由 `dialog_messages` 精确拦截并拒收，绝不漏进会话消息路由。
- **超时与点按原子竞争**：`settle_expired_and_cancel_push` 与 `settle_expired_question_and_cancel_push` 在同一 SQLite 事务内完成过期标记（CAS）与未发送发件箱撤回，若点按已先落库则必读回并遵守用户决定。
- **进程监管与判死崩溃一致性**：Linux 下由 systemd `Delegate=yes` + `KillMode=process` 为每个无头回合建立独立 cgroup v2 子树（`turn-<id>`），终止使用原子 `cgroup.kill` 并以 `populated 0` 确认清空；判死遵循 **先杀进程、再在同一 SQLite 事务提交状态终结与 `thread_error` 失败通知**。
- **日志自轮转与凭据脱敏**：daemon 仅记录发生实际事件的周期，并在 `daemon.out.log` / `daemon.err.log` 超过 64 MB 时就地保留尾部 16 MB 轮转为 `.1`；Bot Token 在所有输出与错误链中均被替换为 `<redacted>`。
