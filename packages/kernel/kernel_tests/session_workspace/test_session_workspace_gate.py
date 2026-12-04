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

"""编排器侧的单会话工作区门控与生命周期接线测试。"""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import TYPE_CHECKING

import pytest

from workflow_controller.config.settings import SessionConfig, SessionTracebackConfig
from workflow_controller.core.orchestrator import Orchestrator
from workflow_controller.core.runs import RunKind, RunStatus

if TYPE_CHECKING:
    from workflow_controller.config.settings import AppConfig
    from workflow_controller.session.session import Session

pytestmark = pytest.mark.asyncio


class _BlockingLoop:
    """会话运行时替身：只在收到停止请求后退出。"""

    def __init__(self) -> None:
        """停止位初始未置。"""
        self._stopped = asyncio.Event()

    def configure_for_session(self, session: Session, evaluator: object) -> None:
        """激活即视为运行中。"""
        session.loop_status = "yes"

    async def take_over(self, session: Session) -> None:
        """接管会话：无动作。"""

    async def run(self) -> None:
        """阻塞到收到停止请求。"""
        await self._stopped.wait()

    def request_stop(self) -> None:
        """置停止位。"""
        self._stopped.set()


@pytest.fixture
def base_config(tmp_path: Path) -> AppConfig:
    """测试用最小应用配置。"""
    from workflow_controller.config.settings import (
        AppConfig,
        HookServerConfig,
        ReviewerConfig,
    )

    return AppConfig(
        project_dir=str(tmp_path),
        harmony_output_path=str(tmp_path),
        hook_server=HookServerConfig(enabled=False),
        reviewer=ReviewerConfig(enabled=False),
    )


async def _make_session(orch: Orchestrator, *, traceback: SessionTracebackConfig | None) -> Session:
    """池内建一个会话并返回（隐式归属随创建生成）。"""
    config = SessionConfig(name="s1", cwd=".", traceback=traceback)
    return await orch.pool.create(config)


async def test_untraced_session_gate_off(tmp_path, base_config):
    """未开启 traceback：门控关闭，会话不接入托管工作区。"""
    orch = Orchestrator(base_config, default_project_dir=tmp_path / "gate.db")
    try:
        session = await _make_session(orch, traceback=None)

        assert await orch._session_workspace_enabled(session) is False
        assert not orch.session_workspaces.owns(session.id)
    finally:
        await orch.shutdown()


async def test_traceback_standalone_session_gate_on(tmp_path, base_config):
    """开启 traceback 的独立会话（隐式归属）：门控放行。"""
    orch = Orchestrator(base_config, default_project_dir=tmp_path / "gate.db")
    try:
        session = await _make_session(orch, traceback=SessionTracebackConfig())

        assert await orch._session_workspace_enabled(session) is True
    finally:
        await orch.shutdown()


async def test_traceback_run_member_gate_off(tmp_path, base_config):
    """开启 traceback 但归属显式 run（如容器成员）：run 平面管辖，门控关闭。"""
    orch = Orchestrator(base_config, default_project_dir=tmp_path / "gate.db")
    try:
        run = await orch.run_store.create(
            "",
            "",
            labels={"name": "container"},
            status=RunStatus.RUNNING,
            kind=RunKind.CONTAINER,
        )
        config = SessionConfig(
            name="s1",
            cwd=".",
            traceback=SessionTracebackConfig(),
            run_id=run.run_id,
        )
        session = await orch.pool.create(config)
        await orch.affiliation.attach(session.id, run.run_id, role="worker")

        assert await orch._session_workspace_enabled(session) is False
    finally:
        await orch.shutdown()


async def _start_project_session(
    orch: Orchestrator, project: Path, *, traceback: SessionTracebackConfig | None
) -> Session:
    """在原目录上激活一个会话，返回会话对象。"""
    return await orch.start_session_with_config(
        SessionConfig(name="s1", cwd=str(project), initial_prompt="go", traceback=traceback)
    )


async def test_traced_session_runs_in_managed_workspace_and_syncs_on_stop(
    tmp_path, base_config, monkeypatch
):
    """开启 traceback 的会话：激活即把 cwd 指向托管工作区，停止后终态同步回原目录并回收树。"""
    project = tmp_path / "proj"
    project.mkdir()
    (project / "a.txt").write_text("base\n", encoding="utf-8")
    orch = Orchestrator(base_config, default_project_dir=tmp_path / "gate.db")
    monkeypatch.setattr(orch, "_new_loop", lambda _session_id: _BlockingLoop())
    try:
        session = await _start_project_session(orch, project, traceback=SessionTracebackConfig())

        managed = Path(session.config.cwd)
        assert managed.is_dir() and managed.is_relative_to(project / ".workflow-controller")
        assert (project / "a.txt").read_text(encoding="utf-8") == "base\n"  # 原目录保持基线
        (managed / "a.txt").write_text("terminal\n", encoding="utf-8")

        await orch.stop_session(session.id)

        assert (project / "a.txt").read_text(encoding="utf-8") == "terminal\n"
        assert not (project / ".workflow-controller" / "scopes" / session.id).exists()
        assert (await orch.get_session_live_view(session.id))["state"] == "synced"
        # 收尾后 cwd 还原原目录：关闭 traceback 再激活不会落在已回收的托管路径
        assert Path(session.config.cwd) == project
    finally:
        await orch.shutdown()


async def test_untraced_session_keeps_original_cwd(tmp_path, base_config, monkeypatch):
    """未开启 traceback 的会话：cwd 不变，不建树。"""
    project = tmp_path / "proj"
    project.mkdir()
    orch = Orchestrator(base_config, default_project_dir=tmp_path / "gate.db")
    monkeypatch.setattr(orch, "_new_loop", lambda _session_id: _BlockingLoop())
    try:
        session = await _start_project_session(orch, project, traceback=None)

        assert Path(session.config.cwd) == project
        assert not (project / ".workflow-controller").exists()
    finally:
        await orch.shutdown()


async def _start_traced_terminal_session(orch: Orchestrator, project: Path) -> Session:
    """在原目录上激活一个开启 traceback 的会话并在托管工作区落终态内容。"""
    session = await _start_project_session(orch, project, traceback=SessionTracebackConfig())
    (Path(session.config.cwd) / "a.txt").write_text("terminal\n", encoding="utf-8")
    return session


async def test_restart_failure_stranded_terminal_finalizes_workspace(
    tmp_path, base_config, monkeypatch
):
    """重启窗内停止跳过收尾；重激活失败滞留终态后窗口关闭处补收尾。"""
    project = tmp_path / "proj"
    project.mkdir()
    (project / "a.txt").write_text("base\n", encoding="utf-8")
    orch = Orchestrator(base_config, default_project_dir=tmp_path / "gate.db")
    monkeypatch.setattr(orch, "_new_loop", lambda _session_id: _BlockingLoop())
    try:
        session = await _start_traced_terminal_session(orch, project)

        async def failing_reactivate(_session, *, fresh: bool = False) -> None:
            raise RuntimeError("重激活失败注入")

        monkeypatch.setattr(orch, "_activate_session", failing_reactivate)
        with pytest.raises(RuntimeError, match="重激活失败注入"):
            await orch.restart_session(session.id)

        assert (project / "a.txt").read_text(encoding="utf-8") == "terminal\n"
        assert not (project / ".workflow-controller" / "scopes" / session.id).exists()
        assert (await orch.get_session_live_view(session.id))["state"] == "synced"
    finally:
        await orch.shutdown()


async def test_continue_failure_stranded_terminal_finalizes_workspace(
    tmp_path, base_config, monkeypatch
):
    """续跑窗内停止跳过收尾；续跑挂起失败滞留终态后窗口关闭处补收尾。"""
    project = tmp_path / "proj"
    project.mkdir()
    (project / "a.txt").write_text("base\n", encoding="utf-8")
    orch = Orchestrator(base_config, default_project_dir=tmp_path / "gate.db")
    monkeypatch.setattr(orch, "_new_loop", lambda _session_id: _BlockingLoop())
    try:
        session = await _start_traced_terminal_session(orch, project)

        async def failing_resume(_session_id: str) -> None:
            raise RuntimeError("续跑失败注入")

        monkeypatch.setattr(orch.pool, "resume", failing_resume)
        with pytest.raises(RuntimeError, match="续跑失败注入"):
            await orch.continue_session(session.id)

        assert (project / "a.txt").read_text(encoding="utf-8") == "terminal\n"
        assert not (project / ".workflow-controller" / "scopes" / session.id).exists()
        assert (await orch.get_session_live_view(session.id))["state"] == "synced"
    finally:
        await orch.shutdown()
