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

"""原生会话文件与 cpx 捕获共用的路径检查。"""

from pathlib import Path


def is_file(path: Path) -> bool:
    """探查其他用户的目录时，权限不足的路径也视为不可用。"""
    try:
        return path.is_file()
    except OSError:
        return False


def is_safe_session_id(session_id: str) -> bool:
    """会话 id 仅作单段文件名：拒绝空值、路径穿越与 glob 元字符。

    glob 元字符（``*`` / ``?`` / ``[``）会被后续跨项目查找的 glob 解释，须在此拦截，
    避免 ``session_id`` 成为带通配的匹配模式命中非目标会话。
    """
    if not session_id or session_id in {".", ".."}:
        return False
    if Path(session_id).name != session_id:
        return False
    return not any(ch in session_id for ch in "*?[")
