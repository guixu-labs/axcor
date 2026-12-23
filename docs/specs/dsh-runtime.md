---
type: design
title: "DSH Headless Runtime Driver 设计"
status: Draft
created: 2026-12-01
updated: 2026-12-20
---

# DSH Headless Runtime Driver 设计

> 为 Workflow Controller 增加正式 `runtime: dsh`。该 runtime 通过 `dsh --profile headless --json` 子进程执行，不调用 `dsh web`、claw Web UI，也不依赖本地 DSH 源码 checkout。

## 1. 目标与非目标

目标：

- `create_driver("dsh")` 返回 `DshDriver`，`runtime: dsh` 可创建并运行 Session。
- 每个 WFC query 启动一次 headless DSH 进程并消费其 NDJSON 事件流。
- 首次运行由 DSH 创建持久化 Session；从 `session` 事件读取 id，后续 iteration / WFC resume 使用 `--session-id` 继续。
- 支持 DSH headless 的 sandbox mode，并固定 approval policy。
- 把 headless NDJSON 映射为现有 WFC Event。
- 未安装 DSH runtime 时，仅选择 `runtime: dsh` 失败，且错误可操作。

非目标：

- 不调用 `dsh web`、不爬 Web UI、不调用其他 runtime 的 CLI 冒充 DSH。
- 不实现 headless 不提供的实时审批响应通道。
- 不实现工具进程 checkpoint，也不保证暂停时正在执行的工具可精确恢复。
- 不改变现有 Claude、OpenCode、Codex driver 的行为。

## 2. 执行方式

DshDriver 使用公开 headless CLI：

```bash
dsh --profile headless \
  --patch <provider-model-patch.yml> \
  --json \
  [--session-id <dsh-session-id>] \
  -
```

实际参数顺序由 launcher 语法决定；prompt 通过 stdin 发送。

- `--json` 输出 newline-delimited JSON。
- `session` 事件携带本次运行的 DSH Session id。
- `--session-id` 恢复已有持久化 Session；未知 id 会失败。
- sandbox mode 通过子进程环境 `DSH_PERMISSION_MODE` 选择。
- approval policy 通过 profile patch 固定为 `never`。
- headless 没有实时审批响应通道，因此不能用 WFC reviewer 动态回答单次工具审批。
- 进程退出码 0 且最终原因 `completed` 才视为本轮成功。

## 3. 配置

DSH 启动位置不进入 AppConfig、SessionConfig 或 config API，统一由运行
Workflow Controller 的进程环境提供：

| 环境变量 | 默认值 | 含义 |
|---|---|---|
| `DSH_HOME` | 空 | 必填；必须是隔离路径 |
| `DSH_BIN` | 空 | 可选 `dsh` 可执行文件；空时从 PATH 解析 `dsh` |

插件侧可以使用 `WFC_DSH_HOME` / `WFC_DSH_BIN` 作为 bridge 启动变量，但 bridge
必须在启动 DSH driver 前把它们归一化为 `DSH_HOME` / `DSH_BIN`。正常 worker、
provider probe、FeedbackEvaluator 和 graph session 都读取同一组进程环境变量，
不得再通过 config API、SessionConfig 或 driver 参数传递 DSH 路径。

DSH 的 `DEEPSEEK_*` provider 环境变量由 DSH 专属 `ProviderEnvBuilder`
过滤，不加入通用 driver env 白名单。FeedbackEvaluator 统一消费 driver
事件流直到 `ITERATION_END`，不通过 runtime 字符串判断 DSH 的文本时序。
所有内建 driver 的单次 query 都必须在正常结束、ERROR 收尾和 stop 收尾时发出
`ITERATION_END`；FeedbackEvaluator 以该事件作为 query 边界，不依赖
`STEP_FINISH` 截断文本。

模型统一使用通用 `model`。provider、profile 和 approval policy 由 driver 固定，首版不开放自定义。

### 3.1 Reviewer / FeedbackEvaluator 配置

FeedbackEvaluator 不在 `orchestrator_helpers.py` 里透传 Session runtime；它沿用
全局 driver runtime（由 start 时的 `set_config_runtime(runtime)` 决定），并从
Session 的 `reviewer` 快照读取 model/provider。DSH 插件通过 graph run params 注入
以下 reviewer 配置：

- `reviewer_enabled`：控制语义 ReviewerService；DSH 测试可设为 `false`，同时保留下面的 model/provider 给 FeedbackEvaluator；
- `reviewer_model`：DSH 模型名，缺省取本次 run 的 model；
- `reviewer_provider_index`：绑定 DSH-managed provider，避免 reviewer 误用其他 provider；
- `reviewer_task_goal`：可选语义目标。

这样 `_resolve_evaluator` 保持上游实现，DSH 的 reviewer 选择完全由配置驱动。
FeedbackEvaluator 消费所有 driver 事件直到 `ITERATION_END`，避免 DSH 多 step
输出在 `STEP_FINISH` 被截断。

示例：

```bash
export DSH_HOME=/absolute/path/to/workflow-controller-dsh-home
export DSH_BIN=/absolute/path/to/dsh
```

`DSH_HOME` 为空时，在启动进程前失败。不得隐式使用 `~/.dsh`。

每次 query 写一个临时 profile patch：把 `agent-default-model.provider` 固定为 `deepseek-official` 并覆盖 `model`，同时把 `approval.policy` 固定为 `never`。patch 在进程启动前写入、进程结束后删除。

## 4. 参数能力矩阵

| WFC 参数 | 状态 | 行为 |
|---|---|---|
| `cwd` | 支持 | 作为 headless 子进程 cwd |
| `model` | 支持 | 写入 agent-default-model profile patch |
| `provider` | 固定 | 首版固定 `deepseek-official`，暂不开放自定义 provider route |
| `permission_mode` | 支持 | 映射到 `DSH_PERMISSION_MODE` sandbox mode |
| approval policy | 固定 | profile patch 固定为 `never`，没有实时审批回调 |
| `system_prompt` | 不支持，启动前报错 | headless CLI 无 per-query system prompt 入口 |
| `agent_name` | 不支持，启动前报错 | headless profile 无 agent preset 选择入口 |
| `allowed_tools` / `disallowed_tools` | 不支持，兼容忽略 | 工具面由 DSH profile 决定；普通调用和 provider probe 的通用提示都不作为强制限制 |
| `max_turns` | 不支持，兼容忽略 | headless CLI 无 `--max-turns` / `--max-steps`，agent loop 也无内置 turn budget；工具调用会让当前 turn 继续。`maxTokens`（单次输出上限）和 `maxParallelToolCalls`（单步并行数）不等价；需限流时只能由 profile 插件监听 `agent/turn-stopping` 主动取消 |
| `hooks` | 不支持 | headless 是单向 NDJSON 观察流，不能回写 PreToolUse / Stop / gate 决策 |
| `cli_wrapper` | 不支持，启动前报错 | DSH headless 不允许 `cpx` 等前缀 |

permission mode 映射：

| WFC mode | DSH sandbox mode |
|---|---|
| 空 | 不传，使用 profile 默认 |
| `bypassPermissions` | `danger-full-access` |
| `read-only` / `plan` | `read-only` |
| `workspace-write` / `default` / `acceptEdits` | `workspace-write` |
| `auto` | 不支持，启动前报错 |

其他值在启动前报错。

## 5. Headless NDJSON 事件映射

| Headless 事件 | WFC Event | 说明 |
|---|---|---|
| `session` | `ITERATION_START` | `data.session_id` 填 DSH Session id |
| WFC prompt | `USER_MESSAGE` | 启动进程前发出 |
| `text` | `ASSISTANT_MESSAGE` | text block |
| `thinking` | `ASSISTANT_MESSAGE` | thinking block |
| `tool_call` | `TOOL_USE` + `TOOL_CALL` | 保留 callId / tool / input |
| `tool_result` | `TOOL_RESULT` | status error / result / structured error 进入现有字段 |
| `status phase=step_end` | `STEP_FINISH` | 有 usage 时归一化到现有 usage 字段；`inputTokens` / `outputTokens` 必填，`totalTokens` / cache usage 可选，缺失时保持缺失 |
| `status phase=turn_end` | `ITERATION_END` | reason=error 时先发 ERROR |
| `final` | 最终边界 | 若前面没有 turn_end，则补一次 ITERATION_END |
| `error` | `ERROR` + `ITERATION_END` | 进程或协议级错误 |

`turn_end` 与 `final` 必须去重，一轮只发一个 `ITERATION_END`。
DSH 可能在无法完整统计时省略 `step_end.usage`；此时 WFC 仍发 `STEP_FINISH`，
但 `usage` / `context_usage` 为空字典，下游按缺失字段兼容读取。

## 6. Pause / Resume 语义

- Pause/stop 终止 headless 子进程，query generator 结束，不发 ERROR。
- Graph 节点由现有 paused/stopped 语义落 `stopped`，不落 `failed`。
- Resume 启动新的 headless 进程并传 `--session-id <native_session_id>`。
- DSH 会话上下文由 `dsh_home` + Session id 恢复；工具调用进程不恢复。
- shell/process 节点恢复后可能重新执行，必须依赖幂等命令或落盘标记。
- 如果 Session 不存在，headless 在任务开始前报错；driver 发 ERROR + ITERATION_END，并保留明确诊断。

## 7. 打包与依赖

- `workflow-controller-kernel[dsh]` 安装 `deepseek-harness-runtime-bin`，不强制安装 SDK。
- 默认通过 PATH 查找 `dsh`；`DSH_BIN` 可覆盖。
- Provider probe 与正常 worker 使用同一进程环境中的 `DSH_HOME` / `DSH_BIN`。
- `DEEPSEEK_*` env 白名单保持在 DSH 专属能力内；evaluator 统一消费到 `ITERATION_END`，不新增 runtime 特判。
- 首版只支持 DSH `headless` profile 和 `deepseek-official` provider route；自定义 provider/profile 待后续扩展。
- 未安装 DSH runtime 时，只有选择 `runtime: dsh` 才报可操作错误。
- wheel 安装后通过已安装的 `dsh` 入口运行，不依赖 `/tmp` 或本地源码 checkout。

## 8. 测试与验收

- factory：`dsh` 返回 `DshDriver`，缺 DSH 可执行文件错误清晰。
- NDJSON 映射：session、text、thinking、tool call/result、step_end、turn_end、final、error。
- 反馈评估：`STEP_FINISH` 后继续消费到 `ITERATION_END`；DSH usage 缺失或 optional 字段缺失时不崩溃。
- 生命周期：正常 completed、stop 无 ERROR、kill 幂等、非零退出收尾。
- Resume：首次捕获 session id；后续 query 传 `--session-id`；同 `dsh_home`。
- 参数：system_prompt、agent_name、未知 permission mode、cli_wrapper fail-closed；max_turns 和工具 allowlist 作为兼容提示忽略。
- Graph：agent pause → stopped，resume → running/completed，已 passed 节点不重跑。
- 有 DSH runtime 时执行 `dsh --profile headless --json` smoke test；无模型凭据时使用本地 mock model，不伪造外部模型通过。

## 9. Workflow Bundle v1 与 Insight 兼容性

导出边界见 [架构说明](../ARCHITECTURE.md)。原生正文不经过 Claude 消息转换。
DSH 与 OpenCode 共用子代理元数据写入函数，正文按各自格式写入。
父日志中的 catalog 提供候选子 ID，子日志头确认血缘，descriptor 只作为原生事件保留。
缺少 catalog 时不遍历工作区猜测子会话。主会话完整性按 Graph 成员计算。

在 npm 发布包 `cannbot-insight@1.0.11` 的源码上复现：

1. 在仓根运行 `sample=$(mktemp -d)`，再运行
   `uv run pytest -k test_dsh_native_bundle_after_retry_and_resume --basetemp="$sample"`。
   用 `find "$sample" -name workflow.json` 找到 Bundle。样例使用合成事件，不需要模型。
2. 在发布包中调用 `src/lib/run/schema-validate.ts` 的
   `validateWithBundleSchema(bundleDir, manifest)`，结果为 `ok: true`。
3. 对 `sessions/session-retry.native` 调用 `src/lib/run/bundle-payload.ts` 的
   `resolveSessionPayload(unitDir, "session-retry")`，返回 `claude-jsonl`。
   `src/lib/run/import-service.ts` 把该类型交给导入流程。
   `src/lib/ingest/adapters/registry.ts` 使用的 `dsh-detect.ts` 对
   `session-retry.jsonl` 返回 false。强制调用 `dsh-bridge/native/source.ts`
   的 `readSession(path, "session-retry")` 也只得到 0 条交互。
4. 将同一正文单独复制为 `session-retry/session.v4.jsonl` 再测，
   检测返回 true，读取到 2 条交互。此对照文件不放入 Bundle。

建议消费侧在 Bundle 上下文中核对 `x_context_bay.data.framework`、目录 SID、文件名和 v4 头的 id，
将匹配的正文分派到 dsh-native，并让 native reader 接受该路径及同单元下的
`subagents/<childId>.jsonl`，按 parentSession 建链。保留普通目录的固定文件名规则。
