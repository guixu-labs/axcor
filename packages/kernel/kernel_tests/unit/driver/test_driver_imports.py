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

"""在独立解释器中检查 Driver 公共入口的加载范围与兼容性。"""

import os
import subprocess
import sys
from pathlib import Path

import pytest

from tests.support import subprocess_python_paths

_IMPORT_PROBE = """
import sys
from workflow_controller import driver
from workflow_controller.driver import Driver, create_driver

def loaded_agents():
    names = ("claude", "codex", "dsh", "opencode")
    return {name for name in names if f"workflow_controller.driver.{name}" in sys.modules}

assert set(driver.__all__) <= set(dir(driver))
assert not loaded_agents(), loaded_agents()
class_name, agent = sys.argv[1:]
getattr(driver, class_name)
assert loaded_agents() == {agent}, loaded_agents()
"""


@pytest.mark.parametrize(
    ("class_name", "agent"),
    [
        ("ClaudeCLIDriver", "claude"),
        ("ClaudeSDKDriver", "claude"),
        ("CodexCLIDriver", "codex"),
        ("OpenCodeDriver", "opencode"),
    ],
)
def test_driver_import_isolation(class_name: str, agent: str) -> None:
    """每个类在新进程中首次访问，确保只加载对应的 Agent 子包。"""
    paths = subprocess_python_paths(Path(__file__).resolve().parent)
    result = subprocess.run(
        [sys.executable, "-c", _IMPORT_PROBE, class_name, agent],
        env={**os.environ, "PYTHONPATH": os.pathsep.join(paths)},
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr


def test_public_driver_exports_keep_their_identity() -> None:
    """原有包级导出与子模块的对象一致，未知名称仍引发属性错误。"""
    from workflow_controller import driver
    from workflow_controller.driver import (
        ClaudeCLIDriver,
        ClaudeSDKDriver,
        CodexCLIDriver,
        Driver,
        OpenCodeDriver,
        claude,
        codex,
        create_driver,
        factory,
        opencode,
        protocol,
    )

    assert set(driver.__all__) == {
        "ClaudeCLIDriver",
        "ClaudeSDKDriver",
        "CodexCLIDriver",
        "Driver",
        "OpenCodeDriver",
        "create_driver",
    }
    assert Driver is protocol.Driver
    assert create_driver is factory.create_driver
    assert ClaudeCLIDriver is claude.ClaudeCLIDriver
    assert ClaudeSDKDriver is claude.ClaudeSDKDriver
    assert CodexCLIDriver is codex.CodexCLIDriver
    assert OpenCodeDriver is opencode.OpenCodeDriver
    with pytest.raises(AttributeError):
        getattr(driver, "UnknownDriver")
