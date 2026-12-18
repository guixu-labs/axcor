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

"""文件定位共用的只读检查。"""

from pathlib import Path


def is_file(path: Path) -> bool:
    """检查路径是否为文件，遇到权限等文件系统错误时返回 False。"""
    try:
        return path.is_file()
    except OSError:
        return False


def is_safe_session_id(session_id: str) -> bool:
    """确保会话 ID 是单段文件名，避免路径穿越或 glob 匹配到其他会话。"""
    if not session_id or session_id in {".", ".."}:
        return False
    if Path(session_id).name != session_id:
        return False
    return not any(ch in session_id for ch in "*?[")
