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

agents = ("claude", "codex", "dsh", "opencode")
assert set(driver.__all__) <= set(dir(driver))
assert not any(f"{driver.__name__}.{name}" in sys.modules for name in agents)
target, module = sys.argv[1:]
if target == "package-first":
    assert set(agents) <= set(dir(driver))
    codex = driver.codex
    assert codex is vars(driver)["codex"]
    assert not any(f"{driver.__name__}.{name}" in sys.modules for name in agents if name != "codex")
    assert "workflow_controller.driver.codex.cli" not in sys.modules
    cls = codex.CodexCLIDriver
    assert cls is driver.CodexCLIDriver
elif target == "session-api":
    from workflow_controller.api.session_api import SessionAPI
    assert "workflow_controller.driver.runtime_gate" not in sys.modules
elif target == "codex-hook":
    import runpy
    sys.argv = ["workflow_controller", "codex-hook", "Stop"]
    try:
        runpy.run_module("workflow_controller", run_name="__main__")
    except SystemExit as exc:
        assert exc.code == 0
    assert "workflow_controller.driver.codex.hooks" in sys.modules
elif target == "helpers-only":
    packages = (driver.claude, driver.codex, driver.dsh, driver.opencode)
    from workflow_controller.driver.claude.anthropic_http import AnthropicHttpClient
    from workflow_controller.driver.codex.hooks import run_codex_hook
    from workflow_controller.driver.opencode.gate import PerQueryGate

    for package in packages:
        assert set(package.__all__) <= set(dir(package))
else:
    if target == "DshDriver":
        from workflow_controller.driver import dsh as entry
    else:
        entry = driver
    cls = getattr(entry, target)
    package = sys.modules[f"{driver.__name__}.{module.split('.')[0]}"]
    assert vars(entry)[target] is vars(package)[target] is cls
    assert cls.__module__ == f"{driver.__name__}.{module}"

loaded = {name for name in sys.modules if name.startswith(driver.__name__ + ".")
          and name.endswith((".cli", ".sdk"))}
expected = {f"{driver.__name__}.{module}"} if module else set()
assert loaded == expected, loaded
"""


@pytest.mark.parametrize(
    ("target", "module"),
    [
        ("helpers-only", ""),
        ("package-first", "codex.cli"),
        ("session-api", ""),
        ("codex-hook", ""),
        ("ClaudeCLIDriver", "claude.cli"),
        ("ClaudeSDKDriver", "claude.sdk"),
        ("CodexCLIDriver", "codex.cli"),
        ("OpenCodeDriver", "opencode.cli"),
        ("DshDriver", "dsh.cli"),
    ],
)
def test_driver_import_isolation(target: str, module: str) -> None:
    """在新进程中检查辅助模块不加载执行代码，具体类只加载自身实现。"""
    paths = subprocess_python_paths(Path(__file__).resolve().parent)
    result = subprocess.run(
        [sys.executable, "-c", _IMPORT_PROBE, target, module],
        env={
            **os.environ,
            "PYTHONPATH": os.pathsep.join(paths),
            "WORKFLOW_CONTROLLER_HOOK_SERVER_URL": "",
        },
        input="{}",
        capture_output=True,
        text=True,
        timeout=60,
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
        dsh,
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
    for package in (driver, claude, codex, dsh, opencode):
        with pytest.raises(AttributeError) as exc:
            getattr(package, "UnknownDriver")
        assert str(exc.value) == f"module {package.__name__!r} has no attribute 'UnknownDriver'"
