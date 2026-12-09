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

"""通过真实监听端口验证独立 Axcor 后端。"""

from __future__ import annotations

import json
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
            with httpx.Client(trust_env=False, timeout=1) as probe:
                deadline = time.monotonic() + 20
                while process.poll() is None and time.monotonic() < deadline:
                    try:
                        if probe.get(f"http://127.0.0.1:{port}/api/v1/health").json()["ok"]:
                            break
                    except (httpx.TransportError, ValueError, KeyError):
                        pass
                    time.sleep(0.05)
                else:
                    raise AssertionError((project / "serve.log").read_text())
            yield process
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    # 只强杀不重新抛出，避免掩盖 yield 体内最初的测试失败。
                    process.kill()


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


def test_standalone_backend_accepts_independent_clients(
    tmp_path: Path, unused_tcp_port_factory: Callable[[], int]
) -> None:
    """两个独立客户端经 HTTP/SSE 接管同一 Run，并使用同一存储重启恢复。"""
    (tmp_path / "workflow-controller-config.yaml").write_text(
        "project_dir: .\nhook_server:\n  enabled: true\nreviewer:\n  enabled: false\n",
        encoding="utf-8",
    )
    program = tmp_path / "fake.yaml"
    program.write_text("format: fake@1\n", encoding="utf-8")
    port = unused_tcp_port_factory()
    base_url = f"http://127.0.0.1:{port}"
    spec = {
        "format": "fake@1",
        "program_path": str(program),
        "work_dir": str(tmp_path / "work"),
        "params": {"behavior": "resumable"},
    }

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

        resumed = second.post(f"{run}/resume")
        assert resumed.status_code == 202, resumed.text
        assert second.get(f"{run}/state").raise_for_status().json()["status"] == "running"
        assert second.post(f"{run}/restart").status_code == 409
        stopped = second.post(f"{run}/stop")
        assert stopped.status_code == 202, stopped.text
        assert second.get(f"{run}/state").raise_for_status().json()["status"] == "stopped"

        recovering = second.post("/api/v1/runs", json=spec).raise_for_status().json()
        recovering_run = f"/api/v1/runs/{recovering['run_id']}"
        # 投影应答经 Run 队列，等待初始决策与快照落盘后再模拟异常退出。
        state = second.get(f"{recovering_run}/state").raise_for_status().json()
        assert state["driver"]["behavior"] == "resumable", state
        bookmark = second.get(f"{recovering_run}/events").raise_for_status().json()
        assert "fake_progress" in {event["event_type"] for event in bookmark["events"]}
        backend.kill()
        backend.wait(timeout=10)

    with (
        _serve(tmp_path, port, unused_tcp_port_factory()),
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
