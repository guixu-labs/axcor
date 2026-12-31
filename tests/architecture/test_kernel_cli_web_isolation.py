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

"""内核 CLI 隔离门禁：CLI 属于内核，HTTP 表现层按需加载。

被守的是控制台的 ``workflow_controller.web`` 与内核的 ``workflow_controller.api.http``：
导入 CLI、看帮助、解析子命令选项都不得加载二者；``serve`` 的执行体在函数内懒装配，
``restore`` 作为对 daemon 的 HTTP 客户端只用标准库发请求。
"""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

from tests.support import subprocess_python_paths

_PROBE_SCRIPT = """
import sys
from tests.support.headless_acceptance import HttpLayerImportBlocker

sys.meta_path.insert(0, HttpLayerImportBlocker())
import workflow_controller.__main__ as cli_main


def assert_http_layer_not_loaded():
    for guarded in ("workflow_controller.web", "workflow_controller.api.http"):
        loaded = [m for m in sys.modules if m == guarded or m.startswith(guarded + ".")]
        assert not loaded, f"kernel CLI import chain pulled in HTTP layer: {loaded}"


assert_http_layer_not_loaded()

from click.testing import CliRunner

help_text = CliRunner().invoke(cli_main.cli, ["--help"]).output
assert "serve" in help_text and "run" in help_text and "web" not in help_text.lower(), help_text
serve_help = CliRunner().invoke(cli_main.cli, ["serve", "--help"]).output
for option in ("--port", "--host", "--hook-port", "--settings-dir", "--log-level"):
    assert option in serve_help, serve_help
assert "restore" in help_text, help_text
restore_help = CliRunner().invoke(cli_main.cli, ["restore", "--help"]).output
for option in ("--work-dir", "--reset", "--url"):
    assert option in restore_help, restore_help
# restore 是对 daemon 的 HTTP 客户端，执行体不得为发请求而加载服务侧 HTTP 层：跑到用法错误为止再查
assert CliRunner().invoke(cli_main.cli, ["restore", ".", "--url", "ftp://x"]).exit_code == 2
assert_http_layer_not_loaded()

result = CliRunner().invoke(cli_main.cli, ["web", "--no-open"])
assert result.exit_code == 2, result.output
assert "No such command 'web'" in result.output, result.output
"""


def test_kernel_cli_exposes_backend_commands_without_importing_http_layer() -> None:
    """在干净解释器验证公开命令及旧 Web 命令的退出行为。"""
    env = dict(os.environ)
    python_path = subprocess_python_paths(Path(__file__).resolve().parent)
    if inherited := env.get("PYTHONPATH"):
        python_path.append(inherited)
    env["PYTHONPATH"] = os.pathsep.join(python_path)

    completed = subprocess.run(
        [sys.executable, "-c", _PROBE_SCRIPT],
        capture_output=True,
        text=True,
        timeout=60,
        env=env,
    )

    assert completed.returncode == 0, completed.stderr + completed.stdout
