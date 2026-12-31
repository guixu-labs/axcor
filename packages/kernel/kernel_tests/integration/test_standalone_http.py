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

"""通过真实监听端口验证独立 HTTP 后端。"""

from __future__ import annotations

import json
import sqlite3
import subprocess
import sys
import time
from contextlib import contextmanager
from pathlib import Path
from typing import TYPE_CHECKING

import httpx

from tests.support import find_upward

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator

# 用安装环境运行实际 CLI，并把控制台导入尝试转成测试失败。
_SERVE = """
import sys

sys.path.insert(0, sys.argv.pop(1))
from tests.support.headless_acceptance import HttpLayerImportBlocker
sys.path.pop(0)
sys.meta_path.insert(0, HttpLayerImportBlocker(block_kernel_http=False))
from workflow_controller.__main__ import main
main()
"""
_REPO_ROOT = find_upward(Path(__file__).resolve().parent, "tests/support")


def _is_healthy(probe: httpx.Client, port: int) -> bool:
    """健康检查是否返回就绪；连接失败或应答不完整按未就绪处理。"""
    try:
        return bool(probe.get(f"http://127.0.0.1:{port}/api/v1/health").json()["ok"])
    except (httpx.TransportError, ValueError, KeyError):
        return False


def _wait_healthy(process: subprocess.Popen, port: int, log_path: Path) -> None:
    """轮询健康检查直到就绪；子进程提前退出或超时，则用日志内容报错。"""
    probe = httpx.Client(trust_env=False, timeout=1)
    try:
        deadline = time.monotonic() + 20
        while process.poll() is None and time.monotonic() < deadline:
            if _is_healthy(probe, port):
                return
            time.sleep(0.05)
    finally:
        probe.close()
    raise AssertionError(log_path.read_text())


def _reap(process: subprocess.Popen) -> None:
    """回收 serve 子进程：超时后只强杀、不抛出，避免掩盖 yield 体内最初的测试失败。"""
    if process.poll() is not None:
        return
    process.terminate()
    try:
        process.wait(timeout=15)
    except subprocess.TimeoutExpired:
        process.kill()


@contextmanager
def _serve(project: Path, port: int, hook_port: int) -> Iterator[subprocess.Popen]:
    """启动真实 serve，等待健康检查，并在退出后回收子进程。"""
    with (
        (project / "serve.log").open("wb") as log,
        subprocess.Popen(
            [
                sys.executable,
                "-I",
                "-c",
                _SERVE,
                str(_REPO_ROOT),
                "serve",
                "--port",
                str(port),
                "--hook-port",
                str(hook_port),
                "--settings-dir",
                str(project / "settings"),
            ],
            cwd=project,
            stdout=log,
            stderr=subprocess.STDOUT,
        ) as process,
    ):
        try:
            _wait_healthy(process, port, project / "serve.log")
            yield process
        finally:
            _reap(process)


def _wait_sse(lines: Iterator[str], event: str, run_id: str | None = None) -> None:
    """等待命名 SSE 消息，Run 事件按归属筛选；静默超时统一转为断言。"""
    deadline = time.monotonic() + 10
    event_name = ""
    try:
        for line in lines:
            assert time.monotonic() < deadline, f"未收到 SSE {event}"
            if line.startswith("event: "):
                event_name = line.removeprefix("event: ")
            if not line.startswith("data: ") or event_name != event:
                continue
            if run_id is None or json.loads(line.removeprefix("data: ")).get("run_id") == run_id:
                return
    except httpx.ReadTimeout:
        # 流静默（无新行）时读超时先于 deadline 断言触发，转成同一诊断断言。
        raise AssertionError(f"未收到 SSE {event}（流静默超时）") from None
    raise AssertionError(f"SSE 在 {event} 前断开")


def _prepare_project(tmp_path: Path) -> dict:
    """写入最小工程配置与假程序，返回恢复行为（resumable）的运行规格。"""
    (tmp_path / "workflow-controller-config.yaml").write_text(
        "project_dir: .\nhook_server:\n  enabled: true\nreviewer:\n  enabled: false\n",
        encoding="utf-8",
    )
    program = tmp_path / "fake.yaml"
    program.write_text("format: fake@1\n", encoding="utf-8")
    return {
        "format": "fake@1",
        "program_path": str(program),
        "work_dir": str(tmp_path / "work"),
        "params": {"behavior": "resumable"},
    }


def _await_driver_snapshot(project: Path, run_id: str, timeout: float = 10.0) -> None:
    """等驱动快照入库（run_driver_state 有该 run 的行）：只读打开 daemon 的 sqlite 库。"""
    uri = f"file:{project / '.workflow-controller' / 'events.db'}?mode=ro"
    deadline = time.monotonic() + timeout
    while True:
        with sqlite3.connect(uri, uri=True) as conn:
            row = conn.execute("SELECT 1 FROM run_driver_state WHERE run_id = ?", (run_id,))
            if row.fetchone() is not None:
                return
        if time.monotonic() >= deadline:
            raise AssertionError(f"{run_id} 驱动快照未落盘")
        time.sleep(0.05)


def _assert_recovered_after_restart(
    tmp_path: Path,
    port: int,
    hook_port_factory: Callable[[], int],
    base_url: str,
    run: str,
    recovering_run: str,
    bookmark: dict,
) -> None:
    """用同一存储重启：原 Run 保持停止，恢复中的 Run 续跑到完成且只重放续跑事件。"""
    with (
        _serve(tmp_path, port, hook_port_factory()),
        httpx.Client(base_url=base_url, trust_env=False, timeout=10) as client,
    ):
        assert client.get(f"{run}/state").raise_for_status().json()["status"] == "stopped"
        deadline = time.monotonic() + 10
        while True:
            state = client.get(f"{recovering_run}/state").raise_for_status().json()
            if state["status"] == "completed" or time.monotonic() >= deadline:
                break
            time.sleep(0.05)
        assert state["status"] == "completed", state
        replayed = (
            client.get(f"{recovering_run}/events", params={"cursor": bookmark["next_cursor"]})
            .raise_for_status()
            .json()["events"]
        )
        assert [event["event_type"] for event in replayed] == ["fake_resumed"]


def _pause_and_read_missed_events(
    second: httpx.Client, run: str, container_path: str, cursor: str
) -> None:
    """暂停 Run 并向容器 Run 转向；离线期间的事件可按游标补读。"""
    paused = second.post(f"{run}/pause")
    assert paused.status_code == 202, paused.text
    assert second.get(f"{run}/state").raise_for_status().json()["status"] == "paused"
    assert (
        second.post(f"{container_path}/steer", json={"message": "离线期间的事件"}).status_code
        == 202
    )
    with second.stream("GET", "/api/v1/events/stream") as stream:
        _wait_sse(stream.iter_lines(), "session_update")
        missed = (
            second.get(f"{container_path}/events", params={"cursor": cursor})
            .raise_for_status()
            .json()["events"]
        )
        assert [event["event_type"] for event in missed] == ["run_steered"]


def test_standalone_backend_accepts_independent_clients(
    tmp_path: Path, unused_tcp_port_factory: Callable[[], int]
) -> None:
    """两个独立客户端经 HTTP/SSE 接管同一 Run，并使用同一存储重启恢复。"""
    spec = _prepare_project(tmp_path)
    port = unused_tcp_port_factory()
    base_url = f"http://127.0.0.1:{port}"

    with (
        _serve(tmp_path, port, unused_tcp_port_factory()) as backend,
        httpx.Client(base_url=base_url, trust_env=False, timeout=10) as first,
        httpx.Client(base_url=base_url, trust_env=False, timeout=10) as second,
    ):
        assert first.get("/openapi.json").status_code == 200
        assert first.post("/api/v1/runs", json={"format": "fake@1"}).status_code == 422
        assert first.post("/api/v1/runs/unknown/pause").status_code == 404
        container = first.post("/api/v1/runs", json={}).raise_for_status().json()
        container_path = f"/api/v1/runs/{container['run_id']}"
        cursor = first.get(f"{container_path}/events").raise_for_status().json()["next_cursor"]

        with first.stream("GET", "/api/v1/events/stream") as stream:
            assert stream.headers["content-type"].startswith("text/event-stream")
            events = stream.iter_lines()
            _wait_sse(events, "session_update")
            created = second.post("/api/v1/runs", json=spec)
            assert created.status_code == 201, created.text
            run_id = created.json()["run_id"]
            _wait_sse(events, "claude_event", run_id)
        run = f"/api/v1/runs/{run_id}"

        _pause_and_read_missed_events(second, run, container_path, cursor)

        resumed = second.post(f"{run}/resume")
        assert resumed.status_code == 202, resumed.text
        assert second.get(f"{run}/state").raise_for_status().json()["status"] == "running"
        assert second.post(f"{run}/restart").status_code == 409
        stopped = second.post(f"{run}/stop")
        assert stopped.status_code == 202, stopped.text
        assert second.get(f"{run}/state").raise_for_status().json()["status"] == "stopped"

        recovering = second.post("/api/v1/runs", json=spec).raise_for_status().json()
        recovering_run = f"/api/v1/runs/{recovering['run_id']}"
        # 投影应答经 Run 队列；事件先于驱动快照落盘，等快照入库后再模拟异常退出，
        # 否则重启恢复会因无快照判失败
        state = second.get(f"{recovering_run}/state").raise_for_status().json()
        assert state["driver"]["behavior"] == "resumable", state
        bookmark = second.get(f"{recovering_run}/events").raise_for_status().json()
        assert "fake_progress" in {event["event_type"] for event in bookmark["events"]}
        _await_driver_snapshot(tmp_path, recovering["run_id"])
        backend.kill()
        backend.wait(timeout=10)

    _assert_recovered_after_restart(
        tmp_path, port, unused_tcp_port_factory, base_url, run, recovering_run, bookmark
    )
