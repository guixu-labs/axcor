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

"""驱动公共入口，访问具体驱动类时才加载对应的 Agent 子包。"""

from typing import TYPE_CHECKING

from workflow_controller.driver.factory import create_driver
from workflow_controller.driver.protocol import Driver

if TYPE_CHECKING:
    from workflow_controller.driver.claude import ClaudeCLIDriver, ClaudeSDKDriver
    from workflow_controller.driver.codex import CodexCLIDriver
    from workflow_controller.driver.opencode import OpenCodeDriver


def __getattr__(name: str) -> type[Driver]:
    """按需加载公开的具体驱动类。"""
    if name in {"ClaudeCLIDriver", "ClaudeSDKDriver"}:
        from workflow_controller.driver.claude import ClaudeCLIDriver, ClaudeSDKDriver

        return ClaudeCLIDriver if name == "ClaudeCLIDriver" else ClaudeSDKDriver
    if name == "CodexCLIDriver":
        from workflow_controller.driver.codex import CodexCLIDriver

        return CodexCLIDriver
    if name == "OpenCodeDriver":
        from workflow_controller.driver.opencode import OpenCodeDriver

        return OpenCodeDriver
    raise AttributeError(name)


def __dir__() -> list[str]:
    """列出尚未加载的公开驱动类，供交互式补全使用。"""
    return sorted(set(globals()) | set(__all__))


__all__ = [
    "ClaudeCLIDriver",
    "ClaudeSDKDriver",
    "CodexCLIDriver",
    "Driver",
    "OpenCodeDriver",
    "create_driver",
]
