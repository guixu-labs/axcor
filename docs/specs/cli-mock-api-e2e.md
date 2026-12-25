---
type: design
title: "Claude Code 与 OpenCode Mock API E2E"
status: Implemented
created: 2026-12-04
---

# Claude Code 与 OpenCode Mock API E2E

## 状态

- 设计阶段：已实现
- 作用范围：`claude_cli` / `opencode` 真实 CLI 二进制的集成测试

## 背景

`test_codex_mock_api_e2e.py` 已经验证真实 `codex` 二进制在 mock Responses API 下的完整链路。
它的 HTTP server 原先内联在测试文件里，无法被其他 runtime 复用：

```text
Session -> AuthRotator -> driver -> real CLI -> mock HTTP API
```

`claude_cli` 与 `opencode` 目前只有假二进制或 parser 单测。它们缺少同类覆盖，无法发现「driver 单测通过但真实 CLI 版本变化后调用链失效」的问题。

## 目标

1. 为 `claude` 与 `opencode` 分别添加真实 CLI + 本地 mock API 的 e2e 测试。
2. 覆盖主要调用链：
   - `Session.query()` 创建 driver 并转发事件；
   - `AuthRotator` 注入所选 provider 的 key/model/base URL；
   - driver 装配真实 argv 与环境；
   - 真实 CLI 请求本地 mock API；
   - driver 把 CLI 输出归一为 `Event` 流；
   - 查询正常收尾并产生 `ITERATION_END`。
3. mock server 记录请求 path、headers 与 body，验证凭证、模型与 prompt 的实际投影。
4. CLI 不存在时跳过，不在开发机强依赖外部工具。

## 非目标

1. 不调用真实模型服务；所有模型请求都指向 `127.0.0.1`。
2. 不覆盖 reviewer stop hook、MCP gate、subagent 或文件归因控制面。
3. 不改 production driver 行为；本设计只补测试与测试基建。
4. 不承诺跨 CLI 大版本的固定 stdout schema；测试使用当前已支持的 stream-json / JSON 事件面。

## 调用链设计

### Claude Code

```text
Session.query("Reply OK")
  -> AuthRotator.provider_settings()
  -> ProviderEnvBuilder.prepare_model_and_env()
  -> ClaudeCLIDriver._query_events()
  -> claude -p ... --output-format stream-json --verbose
  -> POST {base_url}/v1/messages
  -> CLI stream-json
  -> ITERATION_START / ASSISTANT_MESSAGE / STEP_FINISH / ITERATION_END
```

- provider 使用 Anthropic Messages 协议，model 为现代模型 ID
  `claude-sonnet-4-5`；真实 Claude CLI 会用它生成会话标题，伪造或已废弃
  模型 ID 会被拒绝；key 使用 `sk-ant-api03-mock...` 形态，避免 CLI 在
  本地 key 格式校验阶段直接拒绝；Anthropic SDK 的 base URL 使用服务根地址，
  由 SDK 自行拼接 `/v1/messages` 与 `/v1/models`。
- mock server 返回一条包含 `OK` 的非流式 Messages 响应。
- 真实 Claude CLI 会额外发起会话标题生成请求；测试按用户内容精确匹配
  `Reply exactly OK` 选取主查询请求，避免把标题请求当作被测调用链。
- 断言请求携带注入 key（`x-api-key` 或版本兼容的 Authorization 形式），并收到指定 model 与用户 prompt。
- 断言事件流无 `ERROR`，以 `ITERATION_START` 开始、`ITERATION_END` 收尾，
  并包含 assistant 文本 `OK` 与 usage 归一的 `STEP_FINISH.context_usage`；当前 Claude CLI
  的 stream-json 不回显用户消息，因此不伪造 `USER_MESSAGE` 断言。

### OpenCode

```text
Session.query("Reply OK")
  -> AuthRotator.provider_settings()
  -> OpenCodeProviderEnvBuilder.prepare_model_and_env()
  -> OpenCodeDriver._query_events()
  -> opencode run --format json --standalone --auto -m mock-gateway/mock-model
  -> POST {base_url}/chat/completions
  -> CLI JSON events
  -> USER_MESSAGE / ASSISTANT_MESSAGE / STEP_FINISH / ITERATION_END
```

- provider 显式标记 `@ai-sdk/openai-compatible`，model 为 `mock-gateway/mock-model`。
- AuthRotator 会生成 `OPENCODE_CONFIG_CONTENT`，driver 将其合并为本次 standalone 调用的 provider 定义。
- mock server 按请求的 `stream` 选项返回 JSON 或 SSE，文本为 `OK`。流式响应包含结束原因、用量及 `[DONE]`。
- 断言请求使用 `Authorization: Bearer`，并收到注入 provider 的 baseURL、model 与用户 prompt；
  按用户消息匹配主请求，兼容 CLI 对提示词添加的引号，忽略系统消息及标题生成请求。
- 断言事件流无 `ERROR`，包含 assistant 文本 `OK` 与 usage 归一的 `STEP_FINISH`。

## 测试基建

- 把 Codex 测试内联的回环 server 生命周期与请求捕获抽到
  `kernel_tests/integration/_mock_model_api.py`，供三个 runtime e2e 共用；
- 共享 `ThreadingHTTPServer` 处理 Responses、Anthropic Messages 与
  OpenAI chat completions 三个端点，POST 路径按 URL path 解析以兼容查询串，
  并使用 HTTP/1.0 短连接避免 CLI keep-alive 线程阻塞测试退出；
  - 捕获 path、headers 与 JSON body；
  - 返回最小合法响应；
  - 通过 context manager 启停，使用临时端口。
- 服务器对象使用类型化 holder 存放捕获结果，不用动态属性；
  Codex e2e 同步迁移到该组件，删除内联 server 与动态捕获列表。
- 新测试沿用真实 CLI skip marker（`shutil.which`），并标记 `e2e` 与 `live_llm`；
  之所以使用 `live_llm`，不是因为访问真实模型，而是因为该 marker 是仓库现有
  “真实子进程 + 本地 socket”测试解除网络沙箱的唯一开关，默认无 `--live` 时跳过。
- Claude 测试隔离 `CLAUDE_CONFIG_DIR` 与 workspace 信任配置，避免读写宿主配置。
- OpenCode 测试隔离 `XDG_DATA_HOME` / `XDG_CONFIG_HOME` / `XDG_CACHE_HOME`，避免读写宿主 OpenCode DB 和配置。

## 成功标准

1. 本机安装 `claude` 与 `opencode` 时，两个 e2e 测试都能通过真实 CLI 访问本地 mock API。
2. CLI 缺失时测试分别跳过，不产生失败。
3. 请求断言证明 provider key、base URL、model 与 prompt 都来自真实子进程调用，而非 parser 单测的构造输入。
4. 事件断言证明两个 driver 的正常路径仍收尾为 `ITERATION_END`，usage 被归一为 `STEP_FINISH`。
