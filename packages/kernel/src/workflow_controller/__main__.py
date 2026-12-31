# Copyright (c) 2026 Workflow Controller Contributors
#
# Licensed under the MIT License (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://opensource.org/licenses/MIT
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Workflow Controller CLI — Headless runner 与独立内核 HTTP API。"""

from __future__ import annotations

import http.client
import json
import os
import urllib.error
import urllib.request
from pathlib import Path
from typing import TYPE_CHECKING, Any, NoReturn

import click

from workflow_controller.config.settings import DEFAULT_HTTP_API_PORT

if TYPE_CHECKING:
    from workflow_controller.config.settings import AppConfig


def _load_app_config(config_path: str) -> AppConfig:
    from workflow_controller.config.settings import AppConfig

    p = Path(config_path)
    if p.exists():
        return AppConfig.from_yaml(p)
    return AppConfig()


@click.group(invoke_without_command=True)
@click.version_option(package_name="workflow-controller-kernel", prog_name="workflow-controller")
@click.pass_context
def cli(ctx: click.Context) -> None:
    """Workflow Controller — headless runner + HTTP API."""
    if ctx.invoked_subcommand is None:
        click.echo(ctx.get_help())


@cli.group("provenance")
def provenance() -> None:
    """Standalone file-provenance services."""


@provenance.command("serve")
@click.option(
    "--project",
    required=True,
    type=click.Path(path_type=Path, exists=True, file_okay=False),
)
@click.option("--ignore", multiple=True, help="Additional ignore pattern (repeatable)")
@click.option("--max-file-bytes", default=2 * 1024 * 1024, type=click.IntRange(min=1))
def cmd_provenance_serve(project: Path, ignore: tuple[str, ...], max_file_bytes: int) -> None:
    """Serve the versioned file-provenance JSONL protocol on stdio."""
    from workflow_controller.plugins.file_provenance.sidecar import run_sidecar

    run_sidecar(project, ignore=list(ignore), max_file_bytes=max_file_bytes)


@cli.command("codex-hook")
@click.argument(
    "event",
    type=click.Choice(["Stop", "SubagentStart", "SubagentStop"]),
)
@click.pass_context
def cmd_codex_hook(ctx: click.Context, event: str) -> None:
    """转发 Codex 原生 command hook（内部命令，不接受端口参数）。"""
    from workflow_controller.driver.codex.hooks import run_codex_hook

    ctx.exit(run_codex_hook(event))


@provenance.command("export-audit-evidence")
@click.option(
    "--project",
    required=True,
    type=click.Path(path_type=Path, exists=True, file_okay=False),
)
@click.option("--session", "session_id", required=True, help="Root OpenCode session ID")
@click.option(
    "--opencode-db",
    type=click.Path(path_type=Path, exists=True, dir_okay=False),
    default=None,
    help="OpenCode SQLite database (auto-detected by default)",
)
@click.option(
    "--output",
    "-o",
    type=click.Path(path_type=Path, dir_okay=False),
    default=None,
    help="Output JSON path (default: ./workflow-controller-audit-<session>.json)",
)
@click.option("--force", is_flag=True, help="Atomically replace an existing output file")
def cmd_provenance_export_audit_evidence(
    project: Path,
    session_id: str,
    opencode_db: Path | None,
    output: Path | None,
    force: bool,
) -> None:
    """Export OpenCode DB + file provenance as sift-records v2."""
    from workflow_controller.driver.opencode.transcript import find_opencode_db
    from workflow_controller.plugins.file_provenance.offline_export import (
        export_opencode_audit_evidence,
        write_audit_bundle,
    )

    database = opencode_db or find_opencode_db()
    target = output or Path.cwd() / f"workflow-controller-audit-{session_id}.json"
    try:
        bundle = export_opencode_audit_evidence(project, session_id, database)
        written = write_audit_bundle(bundle, target, force=force)
    except (KeyError, OSError, RuntimeError, ValueError) as exc:
        message = exc.args[0] if isinstance(exc, KeyError) and exc.args else str(exc)
        raise click.ClickException(str(message)) from exc
    click.echo(str(written))


@cli.command("run")
@click.option(
    "--config",
    "-c",
    default="workflow-controller-config.yaml",
    help="Path to workflow-controller-config.yaml",
)
@click.option(
    "--settings-dir",
    default=None,
    help="Dir with settings.conf + auth_state.json (default: ~/.config/workflow-controller/)",
)
@click.option(
    "--hook-port",
    type=click.IntRange(min=1, max=65535),
    default=18765,
    help="Hook server port (default: 18765)",
)
@click.option("--headless", is_flag=True, help="(default) JSON lines to stdout (CI/scripts)")
@click.option("--provider-index", type=click.IntRange(min=0), help="Explicit Worker provider index")
@click.option("--no-reviewer", is_flag=True)
@click.option(
    "--log-level",
    default=None,
    help="Log level: DEBUG, INFO, WARNING, ERROR, CRITICAL (default: INFO)",
)
def cmd_run(
    config: str,
    settings_dir: str | None,
    hook_port: int,
    headless: bool,
    provider_index: int | None,
    no_reviewer: bool,
    log_level: str | None,
) -> None:
    """Run a worker session headless (JSON lines to stdout)."""
    from workflow_controller.logging_config import configure_logging

    app_cfg = _load_app_config(config)
    if no_reviewer:
        app_cfg.reviewer.enabled = False
    if log_level is not None:
        app_cfg.log_level = log_level

    log_path = configure_logging(Path(app_cfg.project_dir), level=app_cfg.log_level)

    import asyncio

    click.echo(json.dumps({"event": "info", "msg": f"Logging to {log_path}"}))
    from workflow_controller.headless import BootExitError, HeadlessRunner

    runner = HeadlessRunner(
        app_cfg,
        config,
        settings_dir=settings_dir,
        hook_port=hook_port,
        provider_index=provider_index,
    )

    async def run_and_shutdown() -> None:
        # run 与 shutdown 必须同一事件循环：runtime task / HookServer / bus 都绑定在创建它们的循环上
        try:
            await runner.run()
        finally:
            try:
                await runner.shutdown()
            except Exception as exc:  # 收尾异常只留痕，不掩盖 run() 的退出码
                click.echo(json.dumps({"event": "error", "msg": f"shutdown failed: {exc}"}))

    try:
        asyncio.run(run_and_shutdown())
    except BootExitError as exc:
        raise click.exceptions.Exit(exc.exit_code) from None


@cli.command("serve")
@click.option(
    "--port", default=DEFAULT_HTTP_API_PORT, type=int, show_default=True, help="HTTP API port"
)
@click.option("--host", default="127.0.0.1", help="Bind address")
@click.option(
    "--hook-port",
    type=click.IntRange(min=1, max=65535),
    default=None,
    help="Hook server port (default: 18765)",
)
@click.option(
    "--settings-dir",
    default=None,
    help="Dir with settings.conf + auth_state.json (default: ~/.config/workflow-controller/)",
)
@click.option(
    "--log-level",
    default=None,
    help="Log level: DEBUG, INFO, WARNING, ERROR, CRITICAL (default: INFO)",
)
def cmd_serve(
    port: int,
    host: str,
    hook_port: int | None,
    settings_dir: str | None,
    log_level: str | None,
) -> None:
    """Serve the standalone kernel HTTP API (/api/v1, /docs)."""
    if hook_port is None:
        os.environ.pop("WORKFLOW_CONTROLLER_HOOK_PORT", None)
    else:
        os.environ["WORKFLOW_CONTROLLER_HOOK_PORT"] = str(hook_port)

    # HTTP 表现住 api/http 子包，函数内懒装配保持内核 CLI 导入链干净
    from workflow_controller.api.http.serve import run_serve_command

    run_serve_command(port, host, settings_dir, log_level)


# restore 客户端等 daemon 完成恢复的上限：恢复是有限步（解包、私有仓重建、检出、导入），
# 大仓的 bundle 取回可能较慢
_RESTORE_TIMEOUT_S = 600.0
# daemon 拒绝时的退出码：422 归档不兼容 / 损坏 / 无状态 → 4，409 冲突 → 5；其余状态 → 3
_RESTORE_EXIT_BY_STATUS = {422: 4, 409: 5}


def _decode_json(raw: bytes) -> Any:
    """应答体解析为 JSON；不是 JSON 时包成 {"detail": 原文}，调用方只面对一种形状。"""
    try:
        return json.loads(raw)
    except ValueError:
        return {"detail": raw.decode("utf-8", "replace")}


def _post_restore(url: str, body: dict[str, Any]) -> tuple[int, Any]:
    """向 daemon 的恢复端点 POST 一次，返回 (HTTP 状态码, JSON 应答)；4xx / 5xx 不抛错。"""
    request = urllib.request.Request(
        f"{url.rstrip('/')}/api/v1/runs/restore",
        data=json.dumps(body).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    # 环境里的 http_proxy 会让请求绕道代理（连不上或请求行被改写），回环端点不需要代理
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    try:
        with opener.open(request, timeout=_RESTORE_TIMEOUT_S) as response:
            return response.status, _decode_json(response.read())
    except urllib.error.HTTPError as e:
        return e.code, _decode_json(e.read())


def _exit_restore(status: int | None, detail: Any, note: str, exit_code: int) -> NoReturn:
    """失败收尾：stdout 一行 {"error": {status, detail}}（detail 取 daemon 的应答）、stderr 人类可读说明，按退出码结束。"""
    click.echo(json.dumps({"error": {"status": status, "detail": detail}}, ensure_ascii=False))
    click.echo(f"restore 失败：{note}{detail}", err=True)
    raise click.exceptions.Exit(exit_code)


@cli.command("restore")
@click.argument("source", type=click.Path(path_type=Path, exists=True))
@click.option(
    "--work-dir",
    type=click.Path(path_type=Path),
    default=None,
    help="工作目录落点（缺省用归档记录里的原路径）",
)
@click.option(
    "--reset",
    is_flag=True,
    help="工作目录相对集成线有未提交改动时仍放行：覆盖与集成线不符的内容并删除未跟踪且未被忽略的文件"
    "（未跟踪以集成线为准：用户仓自己跟踪但不在集成线上的文件同样删除，用户 .git 不动；"
    "被忽略以检出后的 .gitignore 为准）",
)
@click.option(
    "--url",
    default=f"http://127.0.0.1:{DEFAULT_HTTP_API_PORT}",
    show_default=True,
    help="运行中 daemon 的 HTTP 地址（恢复端点只接受回环请求）",
)
def cmd_restore(source: Path, work_dir: Path | None, reset: bool, url: str) -> None:
    """把运行包目录（含 state.tar.gz）恢复为运行中 daemon 的暂停态新 run；stdout 恰好一行 JSON。

    成功输出 daemon 的 201 应答体 {run_id, parent_run_id, work_dir, warnings[], status}；失败输出
    {"error": {"status": <HTTP 状态码，连不上为 null>, "detail": "..."}}，说明另写 stderr。

    退出码：0 成功 / 1 连不上 daemon / 2 用法错误 / 3 daemon 以其他状态拒绝（403 非回环、404、5xx）
    / 4 归档不兼容、损坏、没有状态或本机没有该格式的驱动（422）/ 5 冲突：成员会话已在库、工作目录有未提交改动或被占用（409）。
    """
    if not url.startswith(("http://", "https://")):
        raise click.UsageError("--url 须以 http:// 或 https:// 开头")
    body: dict[str, Any] = {"source": str(source.resolve())}
    if work_dir is not None:
        body["work_dir"] = {"path": str(work_dir.expanduser().resolve()), "reset": reset}
    try:
        status, payload = _post_restore(url, body)
    except (urllib.error.URLError, OSError, http.client.HTTPException) as e:
        reason = e.reason if isinstance(e, urllib.error.URLError) else e
        _exit_restore(None, f"无法连接 daemon {url}：{reason}", "", 1)
    if 200 <= status < 300:
        click.echo(json.dumps(payload, ensure_ascii=False))
        run_id = payload.get("run_id") if isinstance(payload, dict) else None
        click.echo(f"已恢复为暂停态的新 run：{run_id}", err=True)
        return
    detail = (payload.get("detail", payload) if isinstance(payload, dict) else payload) or (
        http.client.responses.get(status, "")
    )
    _exit_restore(
        status, detail, f"daemon 返回 HTTP {status}：", _RESTORE_EXIT_BY_STATUS.get(status, 3)
    )


def main() -> int:
    # CLI help 头部品牌随全局配置的 brand_name——与 Web 品牌同源；
    # 配置缺失/损坏回落默认品牌，不阻塞 CLI。
    from workflow_controller.config.settings import DEFAULT_BRAND_NAME

    try:
        brand = _load_app_config("workflow-controller-config.yaml").brand_name.strip()
    except Exception:
        brand = ""
    cli.help = f"{brand or DEFAULT_BRAND_NAME} — headless runner + HTTP API."
    cli()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
