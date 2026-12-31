# Workflow Controller Headless Mode

无交互、全配置驱动的 agent 任务流水线。  
适用于 CI/CD、脚本自动化、批量任务场景。

## 配置文件一览

| 文件 | 用途 | 默认路径 |
|------|------|----------|
| `workflow-controller.yaml` | 项目配置：project_dir、reviewer、hook_server、runtime | 项目根目录 |
| `settings.conf` | 全局认证：API keys、模型、base URL | `~/.config/workflow-controller/settings.conf` |
| `auth_state.json` | 认证状态持久化：provider 轮转、reset 时间 | `~/.config/workflow-controller/auth_state.json` |

本目录 (`conf/`) 提供完整 `.example` 模板，复制后修改即可使用。

## 快速开始

### 1. 准备配置文件

```bash
# 从模板创建
cp conf/workflow-controller.yaml.example workflow-controller.yaml
cp conf/settings.conf.example ~/.config/workflow-controller/settings.conf

# 编辑 workflow-controller.yaml — 填入目标工程路径
vim workflow-controller.yaml
  # project_dir: /path/to/your/project   # 目标工程（worker cwd）

# 编辑 settings.conf — 填入 API key
vim ~/.config/workflow-controller/settings.conf
  # api_keys:
  #   - sk-ant-api03-your-key-here
```

### 2. 执行

```bash
# 最简
workflow-controller run --headless

# 指定配置文件
workflow-controller run --headless -c /path/to/workflow-controller.yaml

# 禁用 reviewer
workflow-controller run --headless --no-reviewer

# GLM / 第三方端点（走 claude_cli runtime + env）
ANTHROPIC_BASE_URL=https://open.bigmodel.cn/api/anthropic \
ANTHROPIC_AUTH_TOKEN=<glm token> \
ANTHROPIC_MODEL=glm-5.2 \
workflow-controller run --headless -c workflow-controller.yaml
```

### 3. 输出

所有输出为 JSON Lines (一行一条 JSON)，通过 stdout 输出，方便脚本解析：

```json
{"event": "auth", "mode": "api", "api_keys": 2}
{"event": "info", "msg": "Starting session: /path/to/project"}
{"event": "session_started", "id": "abc123-..."}
{"event": "pipeline", "progress": 0.0, "stages": []}
{"event": "session_update", "sessions": [{"id": "abc123", "state": "running", "iter": 3, "progress": 0, "elapsed": 120}]}
{"event": "assistant_message", "ts": "2026-06-24T...", "session": "abc123", "data": {"text": "..."}}
...
{"event": "usage", "turns": 42, "tokens_in": 123456, "tokens_out": 65432, "cost": 1.23}
{"event": "done", "msg": "All done"}
```

## CLI 完整参数

```
Usage: workflow-controller run [OPTIONS]

Options:
  -c, --config PATH         Path to workflow-controller.yaml (default: workflow-controller.yaml)
  --settings-dir PATH       Dir with settings.conf + auth_state.json
                            (default: ~/.config/workflow-controller/)
  -p, --port INTEGER        Hook server port (default: 18765)
  --headless                (default) JSON lines to stdout (CI/scripts)
  --provider-index INTEGER  Explicit Worker provider index
  --no-reviewer             Disable reviewer
  --help                    Show this message and exit.
```

> `workflow-controller run` 默认即 headless（所有输出为 JSON lines）。需要从自定义前端或外部程序发起操作时，使用 `workflow-controller serve`。

## 认证配置

- `settings.conf` → API keys、模型、base URL
- `auth_state.json` → provider 状态、reset 时间
- 环境变量 → 作为 fallback

### GLM / 第三方端点

`runtime: claude_cli` 时，Workflow Controller 把以下 env 透传给 `claude` 子进程：

| env | 说明 |
|-----|------|
| `ANTHROPIC_BASE_URL` | 第三方端点（GLM: `https://open.bigmodel.cn/api/anthropic`） |
| `ANTHROPIC_AUTH_TOKEN` | Bearer token（GLM 鉴权走它，非 `x-api-key`） |
| `ANTHROPIC_MODEL` | 模型名（如 `glm-5.2`） |

### Codex CLI 使用 ChatGPT 订阅

订阅 Worker 默认复用启动 Workflow Controller 的系统用户在 `~/.codex` 中的 Codex CLI 登录。若服务启动环境设置了 `CODEX_HOME`，新会话和供应商探测使用该目录。可以用同一用户和同一环境检查或建立登录。

```bash
codex login status
codex login  # 仅在尚未以 ChatGPT 登录时执行
```

无浏览器的主机可使用 `codex login --device-auth`。目录内的用户配置、登录凭证和会话转录由 Codex CLI 管理。恢复已有会话继续使用其记录的目录。若要让新会话也使用旧版独立登录目录，启动服务时将 `CODEX_HOME` 设为 `<服务配置目录>/codex-subscription`。

把以下条目添加到 `settings.conf` 已有的 `api_keys` 列表，每个服务配置目录限一个订阅条目。将示例模型换成订阅可用的模型 ID。订阅条目只填写类型、运行时、模型和可选的显示名。

```yaml
api_keys:
  - type: chatgpt_subscription
    runtime: codex_cli
    model: gpt-5.3-codex
    custom_name: Codex 订阅
```

启动带同一 `--settings-dir` 的 HTTP 服务后，可以先验证候选配置，再从状态响应找到该 provider 的 `index`。候选验证会执行一次只读推理。

```bash
curl -s -X POST http://127.0.0.1:18600/api/v1/auth/test-key \
  -H 'Content-Type: application/json' \
  -d '{"type":"chatgpt_subscription","runtime":"codex_cli","model":"gpt-5.3-codex"}'
curl -s http://127.0.0.1:18600/api/v1/auth/status
```

使用 Headless CLI 时，在应用配置中设置 `runtime: codex_cli`，并通过 `--provider-index` 选择对应条目。下面的命令适用于订阅条目位于列表首位的单 Worker 任务。

```bash
workflow-controller run --config workflow-controller.yaml --settings-dir "$settings_dir" \
  --provider-index 0 --no-reviewer
```

通过 HTTP 新建会话时，显式传入 `runtime: codex_cli` 和订阅条目的 `provider_index`。订阅 Worker 直接调用 Codex CLI，`cli_wrapper` 留空。需要评审时请单独绑定 API provider。

Codex Worker 启动或恢复时会在实际使用的配置目录内检查项目信任与受管 hooks，并补齐允许首次授予的权限。每轮执行前只读复查。显式禁用或移除已确认的授权后，会话将报错。若要恢复执行，可用同一个 `CODEX_HOME` 打开项目中的 Codex CLI，重新确认项目信任和 `/hooks` 中的授权。CLI 须支持 app-server 的 `hooks/list` 和配置接口。 [Driver 执行准备与查询生命周期](docs/specs/driver-execution-lifecycle.md) · [Codex hooks 文档](https://learn.chatgpt.com/docs/hooks)

## 适用于 CI/CD

```bash
#!/bin/bash
# 1. 在 CI 环境中准备配置
export WORKFLOW_CONTROLLER_CFG_DIR=/tmp/workflow-controller-ci-conf
mkdir -p "$WORKFLOW_CONTROLLER_CFG_DIR"

# 2. 写入 settings.conf (secrets from CI env vars)
cat > "$WORKFLOW_CONTROLLER_CFG_DIR/settings.conf" <<EOF
api_keys:
  - $ANTHROPIC_API_KEY
api_base_url: $ANTHROPIC_BASE_URL
api_model: $ANTHROPIC_MODEL
EOF

# 3. 执行任务
workflow-controller run \
  --config /path/to/workflow-controller.yaml \
  --settings-dir "$WORKFLOW_CONTROLLER_CFG_DIR" \
  --headless \
  > workflow-controller-output.jsonl 2> workflow-controller-errors.log
```

## 事件输出说明

| event | 说明 |
|-------|------|
| `auth` | 认证状态：mode, api_keys 数量, plan 是否可用 |
| `info` | 普通信息消息 |
| `error` | 错误消息 |
| `session_started` | session 启动，含 session id |
| `session_update` | session 状态变化：state, iter, progress, elapsed |
| `assistant_message` | worker agent 输出消息 |
| `pipeline` | 流水线进度：progress, stages |
| `usage` | Token/cost 统计 (最后 emit) |
| `interrupted` | 用户 Ctrl+C |
| `done` | 全部完成 |

## HTTP API 模式：`workflow-controller serve`

使用内核自带的 `serve` 启动常驻后端。自定义前端和命令行客户端通过同一组 HTTP/SSE 接口访问 Axcor。

```bash
# 默认 127.0.0.1:18600；hook server 端口默认 18765
workflow-controller serve

# 指定端口、设置目录与日志级别
workflow-controller serve --port 18700 --hook-port 18775 \
  --settings-dir ~/.config/workflow-controller --log-level DEBUG
```

启动后 `GET /api/v1/health` 返回 200。查看 `/docs` 或 `/openapi.json` 可以发现路由和已声明的类型。稳定性分级、状态码和 SSE 事件名见 [HTTP 与事件约定](docs/api-contract.md)。以下示例需要安装并启用 fake-driver，且 Axcor 主机上已存在首行声明 `format: fake@1` 的 YAML 程序：

```bash
curl -s http://127.0.0.1:18600/api/v1/health
curl -s -X POST http://127.0.0.1:18600/api/v1/runs \
  -H 'Content-Type: application/json' \
  -d '{"format": "fake@1", "program_path": "/abs/path/fake-program.yaml", "work_dir": "/abs/path/work"}'
```

- 配置读取启动目录的 `workflow-controller-config.yaml`。示例中的 `program_path` 与 `work_dir` 都是 Axcor 主机路径，且 `work_dir` 必须位于 Run 记录目录之外。
- 服务默认监听回环地址。浏览器可由受信任的同源反代将 `/api` 转发至 Axcor。反代负责访问控制，并应关闭 SSE 响应缓冲。对外发布前需配置访问控制，`/api/v1/auth/*` 管理的是模型供应商凭据。
- hook server 端口被占用时以退出码 3 退出，并在标准错误报告监听地址与系统错误。

### 客户端如何观察和控制 Run

1. 创建成功返回 `201`，响应包含 `run_id`、`status`、`format` 和 `kind`。保留 `run_id`，然后从 `GET /api/v1/runs/{run_id}/state` 读取当前状态。创建超时后先核对 Run 列表，再决定是否重试。
2. 通过 `EventSource('/api/v1/events/stream')` 订阅实时通知。需要控制时，向 `/api/v1/runs/{run_id}/pause`、`/resume` 或 `/stop` 发送 POST。收到 `202` 后查询状态或观察事件确认结果。对同一路径无效的操作可能返回 `409`，未知 Run 返回 `404`。恢复可选的请求体为 `{"payload": {...}}`。
3. 需要连续历史时，使用 `GET /api/v1/runs/{run_id}/events`。首次省略 `cursor`，之后传入响应中的 `next_cursor`，续读至返回的事件数少于响应中的 `limit`。将游标当成不透明字符串，在处理完一页后保存它。
4. 断线或切换客户端时重开 SSE，收到首条 `session_update` 后从已保存的游标补读，并刷新 Run 状态。需要连续历史时定期按游标查询，实时通知可用于提前触发续读。关闭客户端连接后，Run 继续由 Axcor 管理。

### 恢复运行包：`workflow-controller restore`

把带 `state.tar.gz` 的运行包目录恢复为**运行中 daemon** 里的暂停态新 run（**Experimental**，不承诺兼容；归档内容与恢复五步见 [docs/specs/run-state-archive-restore.md](docs/specs/run-state-archive-restore.md)）。命令只是对 `POST /api/v1/runs/restore` 的薄客户端：不开第二个写记录的进程，相对路径在客户端一侧解析成绝对路径后再发给 daemon。

```bash
# daemon 已在 127.0.0.1:18600 运行时，--url 可省略
workflow-controller restore /abs/path/to/bundle --work-dir /abs/path/to/work
workflow-controller restore ./bundle --work-dir ./work --reset --url http://127.0.0.1:18700

# 等价的 curl：source 须为绝对路径；端点只接受本机回环请求
curl -s -X POST http://127.0.0.1:18600/api/v1/runs/restore \
  -H 'Content-Type: application/json' \
  -d '{"source": "/abs/path/to/bundle", "work_dir": {"path": "/abs/path/to/work", "reset": false}}'
```

`--reset` 用于工作目录相对集成线有未提交改动的情形：让目录等于归档状态——覆盖与集成线不符的内容并删除未跟踪且未被忽略的文件。未跟踪以集成线为准：用户仓自己跟踪但不在集成线上的文件同样删除；用户 `.git` 不动，已提交的可从用户仓历史恢复。被忽略以检出后的 `.gitignore`（即集成线上的）为准：被忽略的文件与嵌套 git 仓保留，被忽略且不在集成线上的文件不算未提交改动（与回滚受理前的 `git status` 同语义，不带 `--reset` 也不会因此 409），留下的嵌套仓则让根检出仍不干净，回执以告警 `root_checkout_not_clean` 如实报出，移走后回滚才受理。

成功时 stdout 恰好一行 JSON，即 daemon 的 201 应答体：`{"run_id": "…", "parent_run_id": "…", "work_dir": "…", "warnings": ["environment_unverified"], "status": "paused"}`。`status` 是恢复后 run 的当前状态；若为 `failed`，说明运行时在首轮维护决策就失败（例如定义文件在归档之外被改过），恢复本身已完成。失败时 stdout 同样是一行（用法错误退出 2 时 stdout 为空）：`{"error": {"status": <HTTP 状态码，连不上为 null>, "detail": "…"}}`，人类可读说明写 stderr。续跑、回滚仍走既有端点（`/resume`、`/driver/op`）。

| 退出码 | 含义 |
|---|---|
| 0 | 成功 |
| 1 | 连不上 daemon（未启动、端口不对或超时） |
| 2 | 用法错误（目录不存在、`--url` 不是 `http://` / `https://`） |
| 3 | daemon 以其他状态拒绝：403 请求来源不是回环、404、5xx 等 |
| 4 | 422：归档与本 controller 不兼容、已损坏，目录里没有 `state.tar.gz`，或本机没有该格式的驱动（无法重建运行时） |
| 5 | 409：成员会话已在库（同一份归档只能恢复一次）、工作目录有未提交改动（加 `--reset` 放行）或被活动 run 占用 |

## 注意事项

- **headless 模式下 reviewer 自动设为 `auto`**：reviewer 自动执行，不需要手动交互
- **`workflow-controller run` 始终为 headless**：所有输出为 JSON lines。浏览器客户端由所选前端发行方提供。
- **日志文件**：仍写入项目 `.workflow-controller/` 目录下的日志文件
- **auth_state.json**：自动创建和维护，记录 provider 轮转状态
