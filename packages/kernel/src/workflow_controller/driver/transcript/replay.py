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

"""原生历史回放的输入、输出及旧会话来源查询。"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pathlib import Path


@dataclass(frozen=True, slots=True)
class ForkRequest:
    """同一驱动在隔离工作目录中创建可续接分支所需的检查点信息。"""

    source_session_id: str
    source_cwd: str
    source_env: dict[str, str]
    target_cwd: Path
    fork_id: str
    title: str
    checkpoint_at: str
    agent_id: str
    agent_type: str
    final_checkpoint: bool
    main_part_id: str | None
    snapshot_timeout_seconds: float


@dataclass(frozen=True, slots=True)
class ForkResult:
    """仅向编排方返回新会话的原生 ID 和执行环境。"""

    native_session_id: str
    env: dict[str, str]


def supports_replay(runtime: str) -> bool:
    """是否能从检查点派生可续跑的原生会话。"""
    return runtime in {"opencode", "claude_cli"}


def detect_replay_runtime(
    *,
    native_session_id: str,
    cwd: str,
    configured_runtime: str | None,
    default_runtime: str | None,
    source_env: dict[str, str] | None = None,
) -> str:
    """优先使用已保存的绑定，旧记录缺少绑定时才检查原生记录。"""
    if configured_runtime:
        return configured_runtime
    if native_session_id.startswith("ses_"):
        return "opencode"
    from workflow_controller.driver.claude.sources import resolve_claude_session_path

    if resolve_claude_session_path(native_session_id, cwd, source_env) is not None:
        return "claude_cli"
    from workflow_controller.driver.defaults import DEFAULT_WORKER

    return default_runtime or DEFAULT_WORKER
