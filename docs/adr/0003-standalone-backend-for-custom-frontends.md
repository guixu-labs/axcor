---
type: adr
title: "通过独立后端支持可替换前端"
status: Accepted
created: 2026-12-07
related_docs:
  - docs/adr/0002-kernel-http-api-ownership.md
  - docs/api-contract.md
  - HEADLESS.md
---

# ADR-0003：通过独立后端支持可替换前端

## 决策

用户只安装 Axcor 即可启动工作流后端。参考前端和用户自定义前端通过同一公开 HTTP/SSE 接口观察和控制现有 Run 与 Session。浏览器关闭、断线或更换界面均由客户端重连处理。Run 的存续由 Axcor 管理。

本提案修订 [ADR-0002](0002-kernel-http-api-ownership.md) 对控制台与内核同进程部署的选择。通用 HTTP 路由继续归 Axcor，`boot()` 继续统一启动内核。设计与实施范围限 Axcor。控制台页面、Insight 和 Context Bay 由各自的发行方管理。

## Axcor 的模块与公开入口

| 入口 | 归属与用途 | 本次设计 |
| --- | --- | --- |
| `workflow-controller serve` | Axcor CLI，启动独立 HTTP 应用 | 保留现有选项和默认回环监听，作为自定义前端连接的后端入口 |
| `/api/v1`、`/docs`、`/openapi.json` | Axcor HTTP 模块，提供控制、查询、事件和接口描述 | 复用现有路由，补齐首条用户操作路径的输入、输出与重连约定 |
| `workflow-controller run` | Axcor CLI，启动 Headless | 保留原有配置和调用方式 |
| `workflow-controller web` | 当前由 Axcor 注册并调用外部 Web 模块 | 从内核移除命令、Web 参数、外部导入和帮助文案，按 CLI 兼容性变更发布 |
| `boot()`、`register_kernel_routes()`、`register_plugin_routers()` | 现有 Python 嵌入和装配入口 | 保留现有调用方式。自定义前端使用公开 HTTP/SSE 接口 |

seam 位于 HTTP/SSE。HTTP 模块作为 adapter，将请求转换为 CoreAPI 操作，再返回 JSON 或事件。客户端从同一个 interface 获得启动、观察和控制能力，这是该模块的 leverage。已有的 HTTP 路由、事件查询和 manifest 继续承担这项职责。按删除测试，增加一层前端专用转发只会搬移请求解析和错误处理，直接深化现有 HTTP 模块即可。

`serve` 负责读取后端配置与启动 Hook Server，使用者按选用的前端文档启动界面。

## 一条真实调用链

1. 操作者运行 `workflow-controller serve`。Axcor CLI 将端口、Hook Server 端口、设置目录和日志级别交给 `api.http.serve`。应用工厂挂载内核路由。启动期读取配置，`boot()` 启动运行时，恢复 Session 归属与 Run，再挂载已经装载的插件路由。全部成功后开始接收请求。
2. 客户端向 `POST /api/v1/runs` 提交 `format`、`program_path`、`work_dir`。例如使用已启用的 `fake@1` 驱动和预置程序。两个路径均按 **Axcor 进程所在主机的文件系统** 解释。`runs_routes.start_run()` 解析请求后调用 `CoreAPI.run.start()`，由内核负责工作目录校验和 Run 生命周期，返回 `201` 及 `run_id`、`status`、`format`、`kind`。
3. 客户端通过 `GET /api/v1/runs/{run_id}/state` 读取当前状态，通过 `GET /api/v1/events/stream` 接收实时通知。控制使用 `POST .../pause`、`POST .../resume`、`POST .../stop`。收到 `202` 表示操作已受理，客户端用状态查询或事件确认结果。未知 Run 返回 `404`，当前状态冲突返回 `409`，请求输入非法返回 `422`，按端点逐项记录。
4. 客户端断线或换界面后，重开 SSE，收到第一条 `session_update` 后用保存的 `next_cursor` 查询 `GET /api/v1/runs/{run_id}/events?cursor=...` 补读，并重新读取状态。消费端按游标推进历史并使用实时流刷新状态。SSE 连接的游标属于连接，Run 的可补读位置来自历史查询响应。连续历史由客户端按游标定期查询，SSE 与 `server_reload` 可用于提前触发查询。

## 状态、部署与兼容

- **状态所有权。** HTTP 创建和控制、现有进程内调用、驱动事件与启动恢复均进入现有 Run/Session 模块。状态查询、SSE 与事件查询读取这些模块投影出的状态。客户端断线只关闭流，内核继续执行。控制请求超时后先查状态，创建超时按结果未知处理，避免盲目重发可能创建第二个 Run 的请求。
- **部署。** 首版使用回环监听。独立前端可由受信任的同源反代将 `/api` 转发到 `serve`，并保留 SSE 流式传输。现有 `/api/v1/auth/*` 管理执行供应商的凭据，部署访问控制由反代承担。直接对外监听、跨源浏览器访问和多租户鉴权需要另行决策。
- **接口兼容。** 沿用 manifest 的 stable、experimental、internal 分级，公开指南从 stable 条目选取最小调用面。`/openapi.json` 用于路径和已声明类型的发现，手写 JSON 请求、状态转换和 SSE 补读另在 [HEADLESS.md](../../HEADLESS.md) 说明。manifest 登记受测试约束的端点与状态码，公开清单从该文件生成。Axcor 通用插件提供的扩展路由不因 URL 前缀自动获得 stable 承诺。

## Axcor 实施顺序与验收

| 顺序 | 范围 | 从外部 interface 验证 |
| --- | --- | --- |
| 1. 独立后端接口 | `HEADLESS.md` 接入说明、必要的合同登记、独立进程验收 | 从仅安装内核和 fake-driver 的环境启动 `serve`。外部 HTTP 客户端健康检查、创建 Run、接收实时流、暂停、恢复、停止并确认状态。覆盖无效输入、未知 Run、状态冲突和客户端断线后的游标补读。 |
| 2. 回收 Web CLI | `__main__.py`、内核 CLI 隔离门禁、README、架构与发布文档 | 更新现有 CLI 测试，确认帮助只列出本发行所提供的命令，旧 `web` 调用明确失败，`serve --help`、`run`、`--version` 保持可用。复用导入守卫，验证普通 CLI、Headless 和独立后端都不导入外部 Web 模块。 |

验收使用 Axcor 仓内的测试与独立 HTTP 客户端。至少一条用例在真实监听端口走完整调用链，并用确定性 fake 驱动固定暂停、恢复和停止的时机。提交前在最新目标分支验证最终候选，执行内核 HTTP、合同、Headless 与架构门禁，再运行仓库质量门禁和内核 wheel 构建。

仓内示例使用 `serve` 或直接挂载 Axcor 的 HTTP 路由。需要浏览器界面的示例由使用者另行启动兼容前端。
