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

"""驱动公共入口，按需加载 Agent 子包及其驱动类。"""

from types import ModuleType
from typing import TYPE_CHECKING

from workflow_controller.driver.factory import create_driver
from workflow_controller.driver.protocol import Driver

if TYPE_CHECKING:
    from workflow_controller.driver import claude as claude
    from workflow_controller.driver import codex as codex
    from workflow_controller.driver import dsh as dsh
    from workflow_controller.driver import opencode as opencode
    from workflow_controller.driver.claude import ClaudeCLIDriver, ClaudeSDKDriver
    from workflow_controller.driver.codex import CodexCLIDriver
    from workflow_controller.driver.opencode import OpenCodeDriver


_AGENT_PACKAGES = {"claude", "codex", "dsh", "opencode"}


def __getattr__(name: str) -> type[Driver] | ModuleType:
    """直接访问子包时只加载包入口，访问驱动类时由子包加载实现。"""
    package: ModuleType
    if name in ("claude", "ClaudeCLIDriver", "ClaudeSDKDriver"):
        import workflow_controller.driver.claude as claude

        package = claude
    elif name in ("codex", "CodexCLIDriver"):
        import workflow_controller.driver.codex as codex

        package = codex
    elif name == "dsh":
        import workflow_controller.driver.dsh as dsh

        package = dsh
    elif name in ("opencode", "OpenCodeDriver"):
        import workflow_controller.driver.opencode as opencode

        package = opencode
    else:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    value = package if name in _AGENT_PACKAGES else getattr(package, name)
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    """列出所有公开名称，不触发驱动加载。"""
    return sorted(set(globals()) | set(__all__) | _AGENT_PACKAGES)


__all__ = [
    "ClaudeCLIDriver",
    "ClaudeSDKDriver",
    "CodexCLIDriver",
    "Driver",
    "OpenCodeDriver",
    "create_driver",
]
