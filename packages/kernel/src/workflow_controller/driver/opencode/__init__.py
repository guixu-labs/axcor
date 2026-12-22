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

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from workflow_controller.driver.opencode.cli import OpenCodeDriver


def __getattr__(name: str) -> type:
    """首次访问具体驱动类时加载并缓存它。"""
    if name != "OpenCodeDriver":
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    from workflow_controller.driver.opencode.cli import OpenCodeDriver

    globals()[name] = OpenCodeDriver
    return OpenCodeDriver


def __dir__() -> list[str]:
    """列出所有公开名称，不触发驱动加载。"""
    return sorted(set(globals()) | set(__all__))


__all__ = ["OpenCodeDriver"]
