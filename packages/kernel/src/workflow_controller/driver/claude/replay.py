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

"""Create a private Claude CLI transcript at a replay checkpoint."""

from __future__ import annotations

import json
import shutil
from datetime import UTC, datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING, Any
from uuid import uuid4

from workflow_controller.driver.claude.sources import (
    claude_project_key,
    source_transcript_path,
)
from workflow_controller.driver.transcript.paths import rewrite_paths
from workflow_controller.driver.transcript.replay import ForkResult

if TYPE_CHECKING:
    from workflow_controller.driver.transcript.replay import ForkRequest

# 检查点时间戳晚于 Agent 派发。匹配窗口包含调用方传入的快照超时和额外延迟。
_CHECKPOINT_MATCH_WINDOW_MARGIN = 30.0


def _is_agent_dispatch(block: dict, agent_type: str) -> bool:
    """是否为派发到 *agent_type* 的 subagent 工具调用块。

    tool_use 名称大小写不敏感地接受 ``agent``/``task``，subagent 类型同时接受
    ``subagent_type``/``mode``/``subagent_name`` 键——历史 transcript 里存在用
    ``Task`` 工具名、``mode`` 键的 CLI 版本，严格匹配会让这些检查点重放全部失败。
    """
    if not isinstance(block, dict) or block.get("type") != "tool_use":
        return False
    if str(block.get("name") or "").lower() not in ("agent", "task"):
        return False
    tool_input = block.get("input") or {}
    if not isinstance(tool_input, dict):
        return False
    subagent_type = (
        tool_input.get("subagent_type") or tool_input.get("mode") or tool_input.get("subagent_name")
    )
    return subagent_type == agent_type


def _load_transcript_rows(source: Path) -> list[dict[str, Any]]:
    """逐行读取完整的原生记录，容忍 CLI 崩溃留下的半行尾部。"""
    if not source.is_file():
        raise ValueError(f"Claude CLI source transcript not found: {source}")
    rows = []
    try:
        with source.open(encoding="utf-8") as stream:
            for line in stream:
                if not line.strip() or line.lstrip().startswith("#"):
                    continue
                try:
                    row = json.loads(line)
                except json.JSONDecodeError:
                    break
                if not isinstance(row, dict):
                    raise ValueError("Invalid Claude CLI transcript entry")
                rows.append(row)
    except (OSError, UnicodeError) as exc:
        raise ValueError(f"Cannot read Claude CLI source transcript: {exc}") from exc
    if not rows:
        raise ValueError("Claude CLI source transcript is empty")
    return rows


def _find_agent_dispatch_cutoff(
    rows: list[dict[str, Any]],
    checkpoint_at: str,
    agent_type: str,
    snapshot_timeout_seconds: float,
) -> int:
    """定位检查点前最近的 *agent_type* 派发调用行号（截断点）。"""
    try:
        local_tz = datetime.now(tz=UTC).astimezone().tzinfo
        cp_time = datetime.fromisoformat(checkpoint_at.replace("Z", "+00:00"))
        if cp_time.tzinfo is None:
            cp_time = cp_time.replace(tzinfo=local_tz)
    except ValueError as exc:
        raise ValueError(f"Invalid checkpoint timestamp: {checkpoint_at}") from exc
    match_window = timedelta(seconds=snapshot_timeout_seconds + _CHECKPOINT_MATCH_WINDOW_MARGIN)
    candidates: list[tuple[datetime, int]] = []
    for index, row in enumerate(rows):
        if row.get("type") != "assistant":
            continue
        message = row.get("message")
        if not isinstance(message, dict):
            continue
        content = message.get("content")
        if not isinstance(content, list) or not any(
            _is_agent_dispatch(block, agent_type) for block in content
        ):
            continue
        try:
            at = datetime.fromisoformat(str(row["timestamp"]).replace("Z", "+00:00"))
            if at.tzinfo is None:
                at = at.replace(tzinfo=local_tz)
        except (KeyError, ValueError):
            continue
        if at <= cp_time and cp_time - at <= match_window:
            candidates.append((at, index))
    if not candidates:
        raise ValueError(
            f"Claude CLI Agent call for {agent_type!r} was not found "
            f"before checkpoint {checkpoint_at}"
        )
    return max(candidates)[1]


def _copy_cli_config_files(source_config: Path, fork_config: Path) -> None:
    """把 CLI 配置/凭证文件（存在才拷）拷进 fork 配置目录。"""
    fork_config.mkdir(mode=0o700, parents=True, exist_ok=False)
    for name in ("settings.json", "settings.local.json", ".credentials.json"):
        source_file = source_config / name
        if source_file.is_file():
            shutil.copy2(source_file, fork_config / name)


def _write_fork_transcript(
    target: Path,
    rows: list[dict[str, Any]],
    source_cwd: str,
    fork_cwd: Path,
    new_session_id: str,
) -> None:
    """写 fork transcript JSONL（逐行改 sessionId + 路径重写）。"""
    target.parent.mkdir(parents=True, exist_ok=True)
    with target.open("x", encoding="utf-8") as out:
        for row in rows:
            row["sessionId"] = new_session_id
            rewrite_paths(row, source_cwd, str(fork_cwd))
            out.write(json.dumps(row, ensure_ascii=False, separators=(",", ":")) + "\n")


def fork_history(request: ForkRequest) -> ForkResult:
    """保留派发前的完整对话并为分支分配独立的 Claude 会话 ID 和配置目录。"""
    source = source_transcript_path(
        request.source_session_id,
        request.source_cwd,
        source_env=request.source_env,
    )
    rows = _load_transcript_rows(source)
    if not request.final_checkpoint:
        cutoff = _find_agent_dispatch_cutoff(
            rows,
            request.checkpoint_at,
            request.agent_type,
            request.snapshot_timeout_seconds,
        )
        rows = rows[:cutoff]
    if not any(row.get("type") == "user" for row in rows):
        raise ValueError("Claude CLI transcript has no user message before checkpoint")

    new_session_id = str(uuid4())
    cwd = request.target_cwd.resolve()
    fork_config = cwd / ".workflow-controller" / "claude"
    if cwd == Path(request.source_cwd).resolve() or fork_config.resolve() != fork_config:
        raise ValueError("Claude CLI replay requires an isolated configuration directory")
    project = claude_project_key(str(cwd))
    try:
        if fork_config.exists():
            raise FileExistsError(f"Claude configuration directory already exists: {fork_config}")
        fork_config.parent.mkdir(parents=True, exist_ok=True)
        # 在同一文件系统内完成复制和写入，仅在全部成功后发布包含凭据的私有目录。
        with TemporaryDirectory(dir=fork_config.parent) as scratch:
            pending = Path(scratch) / fork_config.name
            _copy_cli_config_files(source.parents[2], pending)
            target = pending / "projects" / project / f"{new_session_id}.jsonl"
            _write_fork_transcript(target, rows, request.source_cwd, cwd, new_session_id)
            pending.rename(fork_config)
    except (OSError, TypeError, ValueError) as exc:
        raise ValueError(f"Cannot seed Claude CLI transcript: {exc}") from exc
    return ForkResult(new_session_id, {"CLAUDE_CONFIG_DIR": str(fork_config)})
