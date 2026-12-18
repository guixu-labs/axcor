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

"""会话转录源定位：按 runtime 解析源会话的转录落点。

claude 系 runtime 为原生 jsonl（~/.claude/projects/<cwd 编码>/
<native_session_id>.jsonl），codex 为 workspace rollout，opencode 为
opencode.db（定位优先级见 find_opencode_db）。
"""

from __future__ import annotations

import functools
import json
import os
import shutil
from dataclasses import dataclass, replace
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import Mapping

    from workflow_controller.driver.transcript.types import Transcript, TranscriptMeta
    from workflow_controller.session.audit import AuditSource

from .files import is_file, is_safe_session_id

_CLAUDE_RUNTIMES = frozenset({"claude_sdk", "claude_code", "claude_cli"})


@dataclass(frozen=True)
class TranscriptSource:
    """定位到的转录源（framework 值供 meta.json 元数据使用）。"""

    framework: str  # "claude-code" | "codex" | "opencode"
    kind: str  # "claude-jsonl" | "codex-jsonl" | "opencode-db"
    path: Path

    def export_session(self, native_id: str, target: Path) -> bool:
        """导出主会话和关联的子会话，找不到源记录时返回 False。"""
        output = target / f"{native_id}.jsonl"
        if self.kind in {"claude-jsonl", "codex-jsonl"}:
            if not self.path.is_file():
                return False
            shutil.copyfile(self.path, output)
            return True
        if self.kind == "opencode-db":
            from workflow_controller.driver.opencode.export import (
                write_opencode_session,
                write_opencode_subagents,
            )

            if not write_opencode_session(self.path, native_id, output):
                return False
            write_opencode_subagents(self.path, native_id, target)
            return True
        raise ValueError(f"Unsupported export format: {self.kind}")


@functools.lru_cache(maxsize=1)
def _cpx_capture_locations() -> dict[str, Any]:
    """随包分发的 cpx 捕获目录约定；只读一次并缓存。"""
    resource = Path(__file__).parents[2] / "resources" / "cpx_capture_locations.json"
    return json.loads(resource.read_text(encoding="utf-8"))


def _find_cpx_capture(session_id: str, cwd: str, env: Mapping[str, str] | None) -> Path | None:
    """按代理目录与压缩后缀的优先顺序查找 cpx 捕获。"""
    if not is_safe_session_id(session_id):
        return None
    locations = _cpx_capture_locations()
    effective_env = {**os.environ, **(env or {})}
    configured = effective_env.get(locations["directory_env"], "").strip()
    if configured == "~" or configured.startswith("~/"):
        # expanduser 读服务进程 HOME；会话覆盖 HOME 时须按有效 HOME 展开
        session_home = effective_env.get("HOME", "").strip() or str(Path.home())
        configured = str(Path(session_home)) + configured[1:]
    elif configured.startswith("~"):
        # ~user 仍解析为系统用户目录
        configured = str(Path(configured).expanduser())
    roots = [Path(configured)] if configured else []
    homes = [Path.home()]
    if home := effective_env.get("HOME", "").strip():
        homes.insert(0, Path(home))
    for home_dir in homes:
        roots.extend(home_dir / directory for directory in locations["home_directories"])
    workdir = Path(cwd or ".").expanduser()
    for root in dict.fromkeys((workdir / root).absolute() for root in roots):
        for suffix in (".jsonl", ".jsonl.gz", ".jsonl.7z"):
            path = root / f"cpx-{session_id}{suffix}"
            if is_file(path):
                return path
    return None


def resolve_transcript_source(
    native_session_id: str | None,
    *,
    runtime: str,
    cwd: str = ".",
    env: Mapping[str, str] | None = None,
    scan_user_homes: bool = False,
    codex_subscription_home: str | None = None,
    cli_wrapper: str = "",
) -> TranscriptSource | None:
    """按 runtime 或 cpx 包装定位转录源；runtime 不明或无原生会话 ID 返回 None。

    cpx 捕获不存在时抛 ValueError。原生 Claude 转录落点按 cwd 编码，空 cwd 也抛 ValueError。
    """
    if not native_session_id:
        return None
    if cwd:
        env = {"PWD": cwd, **(env or {})}
    if cli_wrapper == "cpx":
        capture = _find_cpx_capture(native_session_id, cwd, env)
        if capture is None:
            raise ValueError(f"cpx capture file not found for session {native_session_id}")
        return TranscriptSource("claude-code", "claude-jsonl", capture)
    if runtime in _CLAUDE_RUNTIMES:
        from workflow_controller.driver.claude.sources import source_transcript_path

        if not cwd:
            raise ValueError("Session has no cwd")
        if not is_safe_session_id(native_session_id):
            return None
        path = source_transcript_path(
            native_session_id, cwd, source_env=env, scan_user_homes=scan_user_homes
        )
        return TranscriptSource("claude-code", "claude-jsonl", path)
    if runtime == "opencode":
        from workflow_controller.driver.opencode.sources import find_opencode_db

        return TranscriptSource("opencode", "opencode-db", find_opencode_db(env))
    if runtime == "codex_cli":
        from workflow_controller.driver.codex.sources import find_codex_rollout

        if not cwd:
            raise ValueError("Session has no cwd")
        return TranscriptSource(
            "codex",
            "codex-jsonl",
            find_codex_rollout(native_session_id, cwd, codex_subscription_home),
        )
    return None


def read_audit_source(
    db_path: Path | None,
    root_session_id: str,
    project: Path,
) -> AuditSource:
    """读取独立审计命令支持的原生库，无需启动服务或创建运行中会话。"""
    from workflow_controller.driver.opencode.audit import read_audit_source as read_native

    return read_native(db_path, root_session_id, project)


def scan_user_homes_enabled(config: Any) -> bool:
    """跨系统用户查找历史需要明确打开宿主配置。"""
    return bool(getattr(config, "claude_scan_user_homes", False))


def resolve_roster_source(
    roster_row: Mapping[str, Any],
    default_runtime: str = "",
    *,
    scan_user_homes: bool = False,
) -> TranscriptSource | None:
    """导出按已绑定驱动选原生记录；代理捕获仅用于来源查询和读取。"""
    try:
        cfg = json.loads(roster_row.get("config_json") or "{}")
    except (TypeError, ValueError):
        cfg = {}
    if not isinstance(cfg, dict):
        cfg = {}
    return resolve_transcript_source(
        roster_row.get("native_session_id"),
        runtime=str(cfg.get("driver_id") or cfg.get("runtime") or default_runtime),
        cwd=str(cfg.get("cwd") or "."),
        env=cfg.get("env_overrides") or None,
        scan_user_homes=scan_user_homes,
        codex_subscription_home=cfg.get("codex_subscription_home"),
    )


def load_transcript(source: TranscriptSource, native_id: str) -> Transcript:
    """按记录的实际格式读取，兼容不同 runtime 使用同一种代理捕获格式。"""
    match source.kind:
        case "claude-jsonl":
            from workflow_controller.driver.claude import transcript as claude

            return claude.load_transcript(source.path, native_id)
        case "codex-jsonl":
            from workflow_controller.driver.codex import transcript as codex

            return codex.load_transcript(source.path, native_id)
        case "opencode-db":
            from workflow_controller.driver.opencode import transcript as opencode

            return opencode.load_transcript(source.path, native_id)
        case "dsh-ndjson":
            from workflow_controller.driver.dsh import transcript as dsh

            return dsh.load_transcript(source.path, native_id)
        case _:
            raise ValueError(f"Unsupported transcript format: {source.kind}")


@dataclass(frozen=True)
class TranscriptReader:
    """按已绑定的驱动和会话环境读取历史，不启动 Agent。"""

    driver_id: str
    cwd: str = "."
    env: Mapping[str, str] | None = None
    cli_wrapper: str = ""
    codex_subscription_home: str | None = None
    scan_user_homes: bool = False

    @classmethod
    def opencode_import(cls) -> TranscriptReader:
        """兼容现有 OpenCode 导入入口。"""
        return cls("opencode")

    @classmethod
    def claude_import(
        cls, *, scan_user_homes: bool, directory: str | None = None
    ) -> TranscriptReader:
        """列表查询允许空目录，指定会话导入沿用 SDK 恢复绑定。"""
        if directory is not None and not directory:
            raise ValueError("directory is required for Claude Code import")
        return cls("claude_code", cwd=directory or ".", scan_user_homes=scan_user_homes)

    @staticmethod
    def session_context(config: Mapping[str, Any]) -> dict[str, Any]:
        """从持久化配置中提取定位所需的字段，兼容历史订阅目录键。"""
        return {
            "runtime": config.get("driver_id") or config.get("runtime") or "",
            "cwd": config.get("cwd") or "",
            "env_overrides": config.get("env_overrides"),
            "cli_wrapper": config.get("cli_wrapper") or "",
            "codex_subscription_home": config.get("codex_subscription_home"),
        }

    @classmethod
    def from_context(
        cls, driver_id: str, context: Mapping[str, Any], *, scan_user_homes: bool
    ) -> TranscriptReader:
        """用已保存的执行环境定位会话，拒绝损坏的配置。"""
        env = context.get("env_overrides")
        if env is not None and not isinstance(env, dict):
            raise ValueError("Invalid stored env_overrides")
        return cls(
            driver_id,
            cwd=context["cwd"],
            env=env,
            cli_wrapper=context["cli_wrapper"],
            scan_user_homes=scan_user_homes,
            codex_subscription_home=context.get("codex_subscription_home"),
        )

    def locate(self, native_id: str) -> TranscriptSource:
        """根据绑定定位实际记录，缺失或不支持时给出不同错误。"""
        source = resolve_transcript_source(
            native_id,
            runtime=self.driver_id,
            cwd=self.cwd,
            env=self.env,
            cli_wrapper=self.cli_wrapper,
            codex_subscription_home=self.codex_subscription_home,
            scan_user_homes=self.scan_user_homes,
        )
        if source is None:
            raise ValueError(f"No transcript source for runtime {self.driver_id}")
        if source.kind == "opencode-db" and not source.path.is_file():
            from workflow_controller.driver.opencode.sources import local_opencode_db

            source = replace(source, path=local_opencode_db(self.env, candidate=source.path))
        if not source.path.is_file():
            raise ValueError(f"Transcript file not found for session {native_id}")
        return source

    def read_session(self, native_id: str) -> Transcript:
        """加载指定会话的元数据和按序消息。"""
        return load_transcript(self.locate(native_id), native_id)

    def list_sessions(self, directory: str = "") -> list[TranscriptMeta]:
        """列出此适配器支持导入的主会话。"""
        if self.driver_id in _CLAUDE_RUNTIMES:
            from workflow_controller.driver.claude import transcript as claude

            return claude.list_sessions(directory, scan_user_homes=self.scan_user_homes)
        if self.driver_id == "opencode":
            from workflow_controller.driver.opencode import transcript as opencode
            from workflow_controller.driver.opencode.sources import local_opencode_db

            return opencode.list_sessions(local_opencode_db(self.env), directory)
        raise NotImplementedError(f"Cannot list sessions for {self.driver_id}")

    def display_metadata(self, native_id: str) -> TranscriptMeta | None:
        """仅从支持动态标题的运行时补全展示信息，避免扫描其他会话文件。"""
        if self.driver_id != "opencode" or not native_id:
            return None
        from workflow_controller.driver.opencode.sources import local_opencode_db
        from workflow_controller.driver.opencode.transcript import get_metadata

        meta = get_metadata(local_opencode_db(self.env), native_id)
        return replace(meta, title="") if meta and meta.title.startswith("New session") else meta
