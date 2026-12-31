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

"""restore 子命令：对运行中 daemon 的薄 HTTP 客户端——stdout 恰好一行 JSON 与退出码表（桩服务端），
以及子进程打真实 serve 真恢复一次。"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import threading
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import TYPE_CHECKING, Any

import httpx
import pytest
from click.testing import CliRunner

from workflow_controller.__main__ import cli
from workflow_controller.core.run_state_export import STATE_ARCHIVE_NAME

from ..integration.test_standalone_http import _serve
from ..unit.run_plane.test_run_restore import _exporter, _Layout
from tests.support import subprocess_python_paths

if TYPE_CHECKING:
    from collections.abc import Iterator

    from click.testing import Result

_RECEIPT_KEYS = frozenset({"run_id", "parent_run_id", "work_dir", "warnings", "status"})


@contextmanager
def _stub_daemon() -> Iterator[tuple[str, list[tuple[str, dict[str, Any]]]]]:
    """桩 daemon：按请求体 source 的目录名（HTTP 状态码）应答，并记录收到的请求。"""

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            body = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))))
            code = int(Path(body["source"]).name)
            receipt = {"run_id": "r9", "status": "paused"} if code == 201 else {}
            payload = json.dumps({"detail": f"stub {code}", **receipt}).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)
            requests.append((self.path, body))

        def log_message(self, *args: Any) -> None:
            pass

    requests: list[tuple[str, dict[str, Any]]] = []
    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        yield f"http://127.0.0.1:{server.server_address[1]}", requests
    finally:
        server.shutdown()
        server.server_close()


def _one_json_line(result: Result) -> Any:
    """stdout 必须恰好一行且是 JSON。"""
    lines = result.stdout.splitlines()
    assert len(lines) == 1, result.output
    return json.loads(lines[0])


@pytest.mark.parametrize(
    ("code", "exit_code"),
    [(201, 0), (422, 4), (409, 5), (403, 3), (500, 3)],
    ids=["201-created", "422-incompatible", "409-conflict", "403-forbidden", "500-other"],
)
def test_restore_exit_codes_follow_server_status(tmp_path: Path, code: int, exit_code: int) -> None:
    """成功输出 daemon 的 201 体、退出 0；422 → 4、409 → 5、其他 → 3，输出 {"error": {status, detail}}；
    stderr 人类可读；相对路径在客户端一侧解析成绝对路径再发给 daemon。"""
    source = tmp_path / str(code)
    source.mkdir()
    with _stub_daemon() as (url, requests):
        result = CliRunner().invoke(cli, ["restore", str(source), "--url", url + "/"])
    assert result.exit_code == exit_code, result.output
    payload = _one_json_line(result)
    if code == 201:
        assert payload == {"detail": "stub 201", "run_id": "r9", "status": "paused"}
    else:
        assert payload == {"error": {"status": code, "detail": f"stub {code}"}}
    assert result.stderr.strip()
    assert requests == [("/api/v1/runs/restore", {"source": str(source.resolve())})]


def test_restore_sends_work_dir_and_reset(tmp_path: Path) -> None:
    """--work-dir / --reset 组成 work_dir 对象（路径解析成绝对路径，--reset 缺省 False）。"""
    source = tmp_path / "201"
    source.mkdir()
    work = tmp_path / "wd"
    with _stub_daemon() as (url, requests):
        CliRunner().invoke(
            cli, ["restore", str(source), "--work-dir", str(work), "--reset", "--url", url]
        )
        CliRunner().invoke(cli, ["restore", str(source), "--work-dir", str(work), "--url", url])
    assert [body for _, body in requests] == [
        {"source": str(source), "work_dir": {"path": str(work.resolve()), "reset": True}},
        {"source": str(source), "work_dir": {"path": str(work.resolve()), "reset": False}},
    ]


def test_restore_connection_failure_and_usage_error(
    tmp_path: Path, unused_tcp_port_factory
) -> None:
    """连不上 daemon → 退出 1、error.status 为 null；用法错误（目录不存在、--url 不是 http）→ 退出 2、
    stdout 无输出；默认 URL 取 serve 的默认端口。"""
    source = tmp_path / "201"
    source.mkdir()
    port = unused_tcp_port_factory()
    result = CliRunner().invoke(cli, ["restore", str(source), "--url", f"http://127.0.0.1:{port}"])
    assert result.exit_code == 1, result.output
    assert _one_json_line(result)["error"]["status"] is None
    assert "无法连接" in result.stderr

    result = CliRunner().invoke(cli, ["restore", str(tmp_path / "missing")])
    assert result.exit_code == 2 and result.stdout == ""
    result = CliRunner().invoke(cli, ["restore", str(source), "--url", "ftp://127.0.0.1"])
    assert result.exit_code == 2 and result.stdout == ""

    help_text = CliRunner().invoke(cli, ["restore", "--help"]).output
    assert "http://127.0.0.1:18600" in help_text and "退出码" in help_text


async def test_restore_subprocess_against_running_daemon(
    tmp_path: Path, unused_tcp_port_factory
) -> None:
    """子进程 `python -m workflow_controller restore` 打到真实 serve：stdout 一行 = 端点 201 体、退出 0；
    新 run 在 daemon 的记录里是暂停态。"""
    layout = _Layout(tmp_path / "a")
    run_id = await layout.seed()
    package = tmp_path / "pkg"
    await _exporter(layout).export(run_id, dest=package / STATE_ARCHIVE_NAME)
    port = unused_tcp_port_factory()
    base_url = f"http://127.0.0.1:{port}"
    work = tmp_path / "b" / "wd"
    env = dict(os.environ)
    python_path = subprocess_python_paths(Path(__file__).resolve().parent)
    if inherited := env.get("PYTHONPATH"):
        python_path.append(inherited)
    env["PYTHONPATH"] = os.pathsep.join(python_path)

    with _serve(tmp_path, port, unused_tcp_port_factory()):
        completed = subprocess.run(
            [
                sys.executable,
                "-m",
                "workflow_controller",
                "restore",
                str(package),
                "--work-dir",
                str(work),
                "--url",
                base_url,
            ],
            capture_output=True,
            text=True,
            timeout=120,
            env=env,
            cwd=tmp_path,
        )
        assert completed.returncode == 0, completed.stdout + completed.stderr
        [line] = completed.stdout.splitlines()
        receipt = json.loads(line)
        assert set(receipt) == _RECEIPT_KEYS
        assert (receipt["parent_run_id"], receipt["status"], receipt["work_dir"]) == (
            run_id,
            "paused",
            str(work.resolve()),
        )
        with httpx.Client(base_url=base_url, trust_env=False, timeout=10) as client:
            run = client.get(f"/api/v1/runs/{receipt['run_id']}").raise_for_status().json()["run"]
        assert run["status"] == "paused"
