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
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

from workflow_controller.driver._transcript_paths import is_file, is_safe_session_id
from workflow_controller.driver.claude.transcript import resolve_claude_transcript_path
from workflow_controller.driver.codex.transcript import find_codex_rollout
from workflow_controller.driver.opencode.transcript import find_opencode_db

if TYPE_CHECKING:
    from collections.abc import Mapping

_CLAUDE_RUNTIMES = frozenset({"claude_sdk", "claude_code", "claude_cli"})


@dataclass(frozen=True)
class TranscriptSource:
    """定位到的转录源（framework 值供 meta.json 元数据使用）。"""

    framework: str  # "claude-code" | "codex" | "opencode"
    kind: str  # "claude-jsonl" | "codex-jsonl" | "opencode-db"
    path: Path


@functools.lru_cache(maxsize=1)
def _cpx_capture_locations() -> dict[str, Any]:
    """随包分发的 cpx 捕获目录约定；只读一次并缓存。"""
    resource = Path(__file__).parents[1] / "resources" / "cpx_capture_locations.json"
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
    if cli_wrapper == "cpx":
        capture = _find_cpx_capture(native_session_id, cwd, env)
        if capture is None:
            raise ValueError(f"cpx capture file not found for session {native_session_id}")
        return TranscriptSource("claude-code", "claude-jsonl", capture)
    if runtime in _CLAUDE_RUNTIMES:
        path = resolve_claude_transcript_path(
            native_session_id, cwd, env, scan_user_homes=scan_user_homes
        )
        if path is None:
            return None
        return TranscriptSource("claude-code", "claude-jsonl", path)
    if runtime == "opencode":
        return TranscriptSource("opencode", "opencode-db", find_opencode_db(env))
    if runtime == "codex_cli":
        return TranscriptSource(
            "codex",
            "codex-jsonl",
            find_codex_rollout(native_session_id, cwd, codex_subscription_home),
        )
    return None


def resolve_roster_source(
    roster_row: Mapping[str, Any],
    default_runtime: str = "",
    *,
    scan_user_homes: bool = False,
) -> TranscriptSource | None:
    """按实际驱动定位原生记录，旧会话沿用请求的 runtime 或全局默认值。"""
    try:
        cfg = json.loads(roster_row.get("config_json") or "{}")
    except (TypeError, ValueError):
        cfg = {}
    if not isinstance(cfg, dict):
        cfg = {}
    # 只有旧记录缺少驱动键时才回退。显式坏值不能用于猜测转录来源。
    runtime = cfg.get("driver_id", cfg.get("runtime") or default_runtime)
    if not isinstance(runtime, str) or not runtime.strip():
        return None
    return resolve_transcript_source(
        roster_row.get("native_session_id"),
        runtime=runtime,
        cwd=str(cfg.get("cwd") or "."),
        env=cfg.get("env_overrides") or None,
        scan_user_homes=scan_user_homes,
        codex_subscription_home=cfg.get("codex_subscription_home"),
    )
