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

from __future__ import annotations

import asyncio
from unittest.mock import AsyncMock, MagicMock

import pytest

from workflow_controller.config.settings import (
    AppConfig,
    LoopConfig,
    ReviewerConfig,
    SessionConfig,
    SessionReviewerConfig,
)
from workflow_controller.core.auth_rotator import WorkerQuotaExhaustedError
from workflow_controller.core.loop import SingleLoopEngine
from workflow_controller.core.orchestrator import Orchestrator
from workflow_controller.core.subagent_tracker import SubagentTracker
from workflow_controller.driver.protocol import SubscriptionBinding
from workflow_controller.session.events import Event, EventType
from workflow_controller.session.session import Session, SessionState

from ._runtime_helpers import BlockingLoop


def _blocking_loop_orchestrator(tmp_path, monkeypatch, *, auth_rotator=None) -> Orchestrator:
    """建 BlockingLoop 化的 orchestrator（reviewer 关闭，loop 永不自行结束）。"""
    config = AppConfig(project_dir=str(tmp_path), reviewer=ReviewerConfig(enabled=False))
    orchestrator = Orchestrator(config, default_project_dir=tmp_path, auth_rotator=auth_rotator)
    monkeypatch.setattr(orchestrator, "_new_loop", lambda _sid: BlockingLoop())
    return orchestrator


async def _start_blocking_loop_sessions(orchestrator: Orchestrator, tmp_path, dir_names: list):
    """按目录名批量建 cwd 并发启动 BlockingLoop worker 会话。"""
    project_dirs = [tmp_path / name for name in dir_names]
    for project_dir in project_dirs:
        project_dir.mkdir()
    return await asyncio.gather(
        *(
            orchestrator.start_session_with_config(
                SessionConfig(
                    name=f"worker-{index}",
                    role="worker",
                    cwd=str(project_dirs[index]),
                    initial_prompt="test",
                )
            )
            for index in range(len(dir_names))
        )
    )


@pytest.mark.asyncio
async def test_five_sessions_run_independently_and_targeted_stop_isolated(
    tmp_path,
    monkeypatch,
) -> None:
    orchestrator = _blocking_loop_orchestrator(tmp_path, monkeypatch)
    loops: list[BlockingLoop] = []

    def new_loop(_session_id: str) -> BlockingLoop:
        loop = BlockingLoop()
        loops.append(loop)
        return loop

    monkeypatch.setattr(orchestrator, "_new_loop", new_loop)

    sessions = await _start_blocking_loop_sessions(
        orchestrator, tmp_path, [f"project-{index}" for index in range(5)]
    )
    await asyncio.sleep(0)

    assert len(getattr(orchestrator, "_loops")) == 5
    assert len(getattr(orchestrator, "_loop_tasks")) == 5
    assert all(session.loop_status == "yes" for session in sessions)

    targeted = sessions[0]
    await orchestrator.pause_session(targeted.id)

    assert targeted.id not in getattr(orchestrator, "_loops")
    assert all(session.id in getattr(orchestrator, "_loops") for session in sessions[1:])
    assert all(
        not getattr(orchestrator, "_loop_tasks")[session.id].done() for session in sessions[1:]
    )

    await orchestrator.resume_session(targeted.id)
    assert targeted.id in getattr(orchestrator, "_loops")
    assert len(getattr(orchestrator, "_loops")) == 5

    await targeted.inject_prompt("only session zero")
    assert await targeted.poll_manual_prompt() == "only session zero"
    other_prompts = await asyncio.gather(
        *(session.poll_manual_prompt() for session in sessions[1:])
    )
    assert all(prompt is None for prompt in other_prompts)

    await orchestrator.stop_session(targeted.id)
    assert targeted.id not in getattr(orchestrator, "_loops")

    await asyncio.gather(*(orchestrator.stop_session(session.id) for session in sessions[1:]))
    assert not getattr(orchestrator, "_loops")
    assert not getattr(orchestrator, "_loop_tasks")


@pytest.mark.asyncio
async def test_running_loop_sessions_reports_watched_sessions_only(
    tmp_path,
    monkeypatch,
) -> None:
    orchestrator = _blocking_loop_orchestrator(tmp_path, monkeypatch)

    def new_loop(_session_id: str) -> BlockingLoop:
        return BlockingLoop()

    monkeypatch.setattr(orchestrator, "_new_loop", new_loop)

    sessions = await _start_blocking_loop_sessions(
        orchestrator, tmp_path, ["project-a", "project-b"]
    )
    await asyncio.sleep(0)

    briefs = orchestrator.running_loop_sessions()
    assert briefs == [
        {"id": sessions[0].id, "name": "worker-0"},
        {"id": sessions[1].id, "name": "worker-1"},
    ] or briefs == [
        {"id": sessions[1].id, "name": "worker-1"},
        {"id": sessions[0].id, "name": "worker-0"},
    ]

    await orchestrator.pause_session(sessions[0].id)
    assert orchestrator.running_loop_sessions() == [
        {"id": sessions[1].id, "name": "worker-1"},
    ]

    await asyncio.gather(*(orchestrator.stop_session(s.id) for s in sessions))
    assert orchestrator.running_loop_sessions() == []


@pytest.mark.asyncio
async def test_same_project_sessions_run_concurrently(
    tmp_path,
    monkeypatch,
) -> None:
    """同目录互斥已取消：第二个 session 在第一个运行中即可恢复，两者并存。"""
    config = AppConfig(project_dir=str(tmp_path), reviewer=ReviewerConfig(enabled=False))
    orchestrator = Orchestrator(config, default_project_dir=tmp_path)
    monkeypatch.setattr(orchestrator, "_new_loop", lambda _sid: BlockingLoop())

    first = await orchestrator.start_session_with_config(
        SessionConfig(
            name="first",
            role="worker",
            cwd=str(tmp_path),
            initial_prompt="first",
        )
    )
    second = await orchestrator.pool.create(
        SessionConfig(
            name="second",
            role="worker",
            cwd=f"{tmp_path}/",
            initial_prompt="second",
        )
    )

    await orchestrator.resume_session(second.id)

    assert first.id in getattr(orchestrator, "_loops")
    assert second.id in getattr(orchestrator, "_loops")

    await orchestrator.stop_session(first.id)
    assert first.id not in getattr(orchestrator, "_loops")
    assert second.id in getattr(orchestrator, "_loops")
    await orchestrator.stop_session(second.id)


@pytest.mark.asyncio
async def test_concurrent_same_project_start_keeps_both(
    tmp_path,
    monkeypatch,
) -> None:
    """同目录并发启动不再择一淘汰：两个 session 都激活成功。"""
    config = AppConfig(project_dir=str(tmp_path), reviewer=ReviewerConfig(enabled=False))
    orchestrator = Orchestrator(config, default_project_dir=tmp_path)
    monkeypatch.setattr(orchestrator, "_new_loop", lambda _sid: BlockingLoop())

    results = await asyncio.gather(
        *(
            orchestrator.start_session_with_config(
                SessionConfig(
                    name=f"worker-{index}",
                    role="worker",
                    cwd=str(tmp_path),
                    initial_prompt="test",
                )
            )
            for index in range(2)
        ),
        return_exceptions=True,
    )

    sessions = [result for result in results if not isinstance(result, BaseException)]
    assert len(sessions) == 2
    assert all(not isinstance(result, BaseException) for result in results)
    assert len(getattr(orchestrator, "_loops")) == 2
    assert set(s.id for s in orchestrator.pool.list_sessions()) == set(s.id for s in sessions)

    await asyncio.gather(*(orchestrator.stop_session(s.id) for s in sessions))


@pytest.mark.asyncio
async def test_activation_failure_rolls_back_session_metadata(
    tmp_path,
    monkeypatch,
) -> None:
    config = AppConfig(project_dir=str(tmp_path), reviewer=ReviewerConfig(enabled=False))
    orchestrator = Orchestrator(config, default_project_dir=tmp_path)
    partial_reviewer = MagicMock(stop=AsyncMock())

    async def fail_activation(session) -> None:
        getattr(orchestrator, "_session_reviewers")[session.id] = partial_reviewer
        raise RuntimeError("reviewer init failed")

    monkeypatch.setattr(orchestrator, "_activate_session", fail_activation)

    with pytest.raises(RuntimeError, match="reviewer init failed"):
        await orchestrator.start_session_with_config(
            SessionConfig(
                name="failed",
                role="worker",
                cwd=str(tmp_path),
                initial_prompt="test",
            )
        )

    assert orchestrator.pool.list_sessions() == []
    partial_reviewer.stop.assert_awaited_once()
    assert getattr(orchestrator, "_session_reviewers") == {}
    orchestrator.pool.load_sessions()
    assert orchestrator.pool.list_sessions() == []


def _single_loop_test_doubles() -> tuple[MagicMock, MagicMock]:
    router = MagicMock()
    router.update_loop_status = AsyncMock()
    router.store_loop_result = AsyncMock()
    router.get_events = AsyncMock(return_value=[])
    router.store_evaluation = AsyncMock()
    bus = MagicMock()
    bus.emit = AsyncMock()
    return router, bus


@pytest.mark.asyncio
async def test_query_start_discards_stale_subagents_from_previous_iteration() -> None:
    router, bus = _single_loop_test_doubles()
    tracker = SubagentTracker(bus, MagicMock(), lambda _sid: None)
    engine = SingleLoopEngine(router, bus, on_query_start=tracker.clear_session)
    session = Session(
        config=SessionConfig(
            name="worker",
            role="worker",
            initial_prompt="test",
            loop=LoopConfig(max_iterations=2, question_detect=False),
        )
    )
    seen_at_next_query: list[dict] = []

    async def query(_prompt: str, iteration: int = 1):
        if iteration == 1:
            await tracker.on_start(session.id, {"agent_id": "old", "agent_type": "researcher"})
            await tracker.on_start(session.id, {"agent_id": "other", "agent_type": "writer"})
            assert set(tracker.in_flight(session.id)) == {"old", "other"}
        else:
            seen_at_next_query.append(tracker.in_flight(session.id).copy())
        if False:
            yield

    session.query = query  # type: ignore[method-assign]
    await getattr(engine, "_run_iteration")(session)
    # 第一轮 query 结束后在途记录仍在（清理点已移到下一轮 query 开始）
    assert set(tracker.in_flight(session.id)) == {"old", "other"}
    await getattr(engine, "_run_iteration")(session)
    # 第二轮 query 开始时已清空上轮残留，reviewer 读不到
    assert seen_at_next_query == [{}]


@pytest.mark.asyncio
async def test_cancelled_query_keeps_subagents_until_next_query_start() -> None:
    router, bus = _single_loop_test_doubles()
    tracker = SubagentTracker(bus, MagicMock(), lambda _sid: None)
    engine = SingleLoopEngine(router, bus, on_query_start=tracker.clear_session)
    session = Session(config=SessionConfig(name="worker", role="worker", initial_prompt="test"))
    started = asyncio.Event()

    async def query(_prompt: str, iteration: int = 1):
        await tracker.on_start(session.id, {"agent_id": "old", "agent_type": "researcher"})
        started.set()
        await asyncio.Event().wait()
        if False:
            yield

    session.query = query  # type: ignore[method-assign]
    task = asyncio.create_task(getattr(engine, "_run_iteration")(session))
    await asyncio.wait_for(started.wait(), timeout=1)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    # 取消不在 query 结束清理——在途记录保留到下一轮 query 开始
    assert set(tracker.in_flight(session.id)) == {"old"}


@pytest.mark.asyncio
async def test_failed_query_keeps_subagents_until_next_query_start() -> None:
    router, bus = _single_loop_test_doubles()
    tracker = SubagentTracker(bus, MagicMock(), lambda _sid: None)
    engine = SingleLoopEngine(router, bus, on_query_start=tracker.clear_session)
    session = Session(config=SessionConfig(name="worker", role="worker", initial_prompt="test"))

    async def query(_prompt: str, iteration: int = 1):
        await tracker.on_start(session.id, {"agent_id": "old", "agent_type": "researcher"})
        if False:
            yield
        raise RuntimeError("query failed")

    session.query = query  # type: ignore[method-assign]
    with pytest.raises(RuntimeError, match="query failed"):
        await getattr(engine, "_run_iteration")(session)
    # 异常不在 query 结束清理——在途记录保留到下一轮 query 开始
    assert set(tracker.in_flight(session.id)) == {"old"}


@pytest.mark.asyncio
async def test_auth_switch_interrupt_captures_old_driver_without_stopping_session(
    monkeypatch,
) -> None:
    session = Session(config=SessionConfig(name="worker", role="worker"))
    session.state = SessionState.RUNNING
    session.loop_status = "yes"
    old_driver = MagicMock(interrupt=AsyncMock())
    new_driver = MagicMock(interrupt=AsyncMock())
    monkeypatch.setattr(session, "_driver", old_driver)

    interrupt = session.interrupt_for_auth_switch()
    monkeypatch.setattr(session, "_driver", new_driver)
    await interrupt

    old_driver.interrupt.assert_awaited_once_with("auth_switch")
    new_driver.interrupt.assert_not_awaited()
    assert session.state is SessionState.RUNNING
    assert session.loop_status == "yes"


@pytest.mark.asyncio
async def test_auth_switch_interrupts_query_and_continues_next_iteration() -> None:
    router, bus = _single_loop_test_doubles()
    engine = SingleLoopEngine(router, bus)
    session = Session(
        config=SessionConfig(
            name="worker",
            role="worker",
            initial_prompt="test",
            loop=LoopConfig(max_iterations=2),
        )
    )
    query_iterations: list[int] = []
    state_seen_by_next_query: list[tuple[SessionState, str, str | None]] = []

    async def query(_prompt: str, iteration: int = 1):
        query_iterations.append(iteration)
        if iteration == 1:
            engine.request_auth_switch_now()
            yield Event.create(
                session_id=session.id,
                iteration=iteration,
                event_type=EventType.ASSISTANT_MESSAGE,
                data={"content": []},
            )
        else:
            state_seen_by_next_query.append(
                (session.state, session.loop_status, session.stop_reason),
            )
            if False:
                yield

    session.query = query  # type: ignore[method-assign]
    await engine.take_over(session)
    engine.configure_for_session(session, None)
    await asyncio.wait_for(engine.run(), timeout=1)

    assert query_iterations == [1, 2]
    assert state_seen_by_next_query == [(SessionState.RUNNING, "yes", None)]
    assert session.last_stop_reason == "user_stop"


@pytest.mark.asyncio
async def test_auth_switch_wakes_manual_wait_and_continues() -> None:
    router, bus = _single_loop_test_doubles()
    query_iterations: list[int] = []
    first_query_done = asyncio.Event()
    engine = SingleLoopEngine(
        router,
        bus,
        mode_getter=lambda: "manual" if len(query_iterations) == 1 else "auto",
    )
    session = Session(
        config=SessionConfig(
            name="worker",
            role="worker",
            initial_prompt="test",
            loop=LoopConfig(max_iterations=2),
        )
    )

    async def query(_prompt: str, iteration: int = 1):
        query_iterations.append(iteration)
        if iteration == 1:
            first_query_done.set()
        if False:
            yield

    session.query = query  # type: ignore[method-assign]
    await engine.take_over(session)
    engine.configure_for_session(session, None)
    run_task = asyncio.create_task(engine.run())
    await first_query_done.wait()
    await asyncio.sleep(0)
    engine.request_auth_switch_now()
    await asyncio.wait_for(run_task, timeout=1)

    assert query_iterations == [1, 2]
    assert session.last_stop_reason == "user_stop"


@pytest.mark.asyncio
async def test_auth_switch_does_not_resurrect_concurrently_stopped_session() -> None:
    router, bus = _single_loop_test_doubles()
    engine = SingleLoopEngine(router, bus)
    session = Session(config=SessionConfig(name="worker", role="worker"))
    session.state = SessionState.RUNNING
    session.loop_status = "yes"

    getattr(engine, "_auth_switch_requested").set()
    await session.stop(reason="user_stop")
    await getattr(engine, "_resume_after_auth_switch")(session)

    assert not getattr(engine, "_auth_switch_requested").is_set()
    assert getattr(session, "_stop_requested") is True
    assert session.state is SessionState.STOPPED
    assert session.loop_status == "no"
    assert session.stop_reason == "user_pause"
    router.update_loop_status.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("binding_changed", [False, True])
async def test_provider_exhaustion_drains_runtime_and_persists_failed(
    tmp_path,
    monkeypatch,
    binding_changed,
) -> None:
    rotator = MagicMock()
    rotator.get_active_provider_index.return_value = 0
    rotator.get_default_provider_index.return_value = None
    rotator.ensure_provider_capability = AsyncMock()
    rotator.rotate_bound_provider.return_value = None
    rotator.resolve_provider_binding.return_value = None
    orchestrator = _blocking_loop_orchestrator(tmp_path, monkeypatch, auth_rotator=rotator)
    session = await orchestrator.start_session_with_config(
        SessionConfig(
            name="worker",
            role="worker",
            cwd=str(tmp_path),
            provider_index=0,
            reviewer=SessionReviewerConfig(enabled=False),
            initial_prompt="test",
        )
    )

    if binding_changed:
        rotator.resolve_provider_binding.return_value = SubscriptionBinding(
            tmp_path / "subscription"
        )
    handled = await getattr(orchestrator, "_handle_session_limit")(
        Event.create(
            session_id=session.id,
            iteration=1,
            event_type=EventType.RATE_LIMIT,
            data={"limit_signal": {"kind": "rejected", "scope": "5h"}},
        )
    )

    assert handled is True
    assert session.state is SessionState.FAILED
    assert session.loop_status == "no"
    assert session.stop_reason == "error"
    if binding_changed:
        rotator.rotate_bound_provider.assert_not_called()
        assert (
            session.last_error
            == "Codex session belongs to a different authentication configuration"
        )
    else:
        rotator.rotate_bound_provider.assert_called_once()
        assert session.last_error == "No available provider after rate limit"
    assert session.id not in getattr(orchestrator, "_loops")
    assert session.id not in getattr(orchestrator, "_loop_tasks")


async def test_unknown_driver_fails_before_default_provider_selection(
    tmp_path, monkeypatch
) -> None:
    """未知驱动应在读取会话规则时失败，避免按默认规则选择供应商。"""
    rotator = MagicMock()
    rotator.get_default_provider_index.return_value = None
    rotator.get_provider_count.return_value = 0
    orchestrator = _blocking_loop_orchestrator(tmp_path, monkeypatch, auth_rotator=rotator)

    with pytest.raises(ValueError, match="Unknown runtime: 'unknown'"):
        await orchestrator.start_session_with_config(
            SessionConfig(name="worker", cwd=str(tmp_path), runtime="unknown")
        )

    rotator.get_default_provider_index.assert_not_called()
    assert orchestrator.pool.list_sessions() == []


@pytest.mark.asyncio
async def test_session_start_fails_when_no_provider_matches_runtime(
    tmp_path,
    monkeypatch,
) -> None:
    config = AppConfig(project_dir=str(tmp_path), reviewer=ReviewerConfig(enabled=False))
    rotator = MagicMock()
    rotator.get_default_provider_index.return_value = None
    rotator.get_provider_count.return_value = 1
    rotator.ensure_provider_capability = AsyncMock()
    orchestrator = Orchestrator(config, default_project_dir=tmp_path, auth_rotator=rotator)
    monkeypatch.setattr(orchestrator, "_new_loop", lambda _sid: BlockingLoop())

    with pytest.raises(ValueError, match="no provider matches worker runtime opencode"):
        await orchestrator.start_session_with_config(
            SessionConfig(
                name="worker",
                role="worker",
                cwd=str(tmp_path),
                runtime="opencode",
                reviewer=SessionReviewerConfig(enabled=False),
                initial_prompt="test",
            )
        )

    assert orchestrator.pool.list_sessions() == []
    rotator.ensure_provider_capability.assert_not_awaited()


@pytest.mark.asyncio
async def test_session_start_allows_env_only_runtime_without_providers(
    tmp_path,
    monkeypatch,
) -> None:
    config = AppConfig(project_dir=str(tmp_path), reviewer=ReviewerConfig(enabled=False))
    rotator = MagicMock()
    rotator.get_default_provider_index.return_value = None
    rotator.get_provider_count.return_value = 0
    rotator.ensure_provider_capability = AsyncMock()
    orchestrator = Orchestrator(config, default_project_dir=tmp_path, auth_rotator=rotator)
    monkeypatch.setattr(orchestrator, "_new_loop", lambda _sid: BlockingLoop())

    session = await orchestrator.start_session_with_config(
        SessionConfig(
            name="worker",
            role="worker",
            cwd=str(tmp_path),
            runtime="opencode",
            reviewer=SessionReviewerConfig(enabled=False),
            initial_prompt="test",
        )
    )

    assert session.config.provider_index is None
    rotator.ensure_provider_capability.assert_not_awaited()
    await orchestrator.stop_session(session.id)


@pytest.mark.asyncio
async def test_codex_session_requires_explicit_provider_even_when_default_available(
    tmp_path,
    monkeypatch,
) -> None:
    config = AppConfig(project_dir=str(tmp_path), reviewer=ReviewerConfig(enabled=False))
    rotator = MagicMock()
    rotator.get_default_provider_index.return_value = 0
    rotator.get_provider_count.return_value = 1
    rotator.get_provider.return_value = MagicMock(model="codex-model")
    rotator.ensure_provider_capability = AsyncMock()
    orchestrator = Orchestrator(config, default_project_dir=tmp_path, auth_rotator=rotator)
    monkeypatch.setattr(orchestrator, "_new_loop", lambda _sid: BlockingLoop())

    with pytest.raises(ValueError, match="worker runtime codex_cli requires a provider"):
        await orchestrator.start_session_with_config(
            SessionConfig(
                name="worker",
                role="worker",
                cwd=str(tmp_path),
                runtime="codex_cli",
                reviewer=SessionReviewerConfig(enabled=False),
                initial_prompt="test",
            )
        )

    assert orchestrator.pool.list_sessions() == []
    rotator.ensure_provider_capability.assert_not_awaited()


async def _start_codex_subscription_session(
    tmp_path,
    monkeypatch,
    *,
    home,
    provider_count: int = 1,
    provider_index: int = 0,
    binding_resolver=None,
    prepare_execution=None,
    runtime_lock=None,
):
    """装配并启动 codex_cli 订阅 worker 会话，返回编排器、轮换器、驱动与会话。"""
    rotator = MagicMock()
    rotator.get_provider_count.return_value = provider_count
    rotator.get_default_provider_index.return_value = None
    if binding_resolver is None:
        rotator.resolve_provider_binding.return_value = SubscriptionBinding(home)
    else:
        rotator.resolve_provider_binding.side_effect = binding_resolver
    rotator.ensure_provider_capability = AsyncMock()
    orchestrator = _blocking_loop_orchestrator(tmp_path, monkeypatch, auth_rotator=rotator)
    if runtime_lock is not None:
        monkeypatch.setattr(orchestrator, "_runtime_lock", runtime_lock)
    driver = MagicMock(
        prepare_execution=prepare_execution or AsyncMock(),
        prepare_model_and_env=MagicMock(return_value=("", {})),
    )
    monkeypatch.setattr(orchestrator, "_refresh_runtime_hooks", MagicMock(return_value=driver))
    session = await orchestrator.start_session_with_config(
        SessionConfig(
            name="worker",
            cwd=str(tmp_path),
            runtime="codex_cli",
            provider_index=provider_index,
            reviewer=SessionReviewerConfig(enabled=False),
        )
    )
    return orchestrator, rotator, driver, session


async def _assert_resume_failure_keeps_session_stopped(
    orchestrator: Orchestrator, session: Session, rotator: MagicMock, driver: MagicMock
) -> None:
    """验证准备失败与取消时恢复不会离开停止态或写入提示队列。"""
    driver.prepare_execution.side_effect = ValueError("hook trust required")
    with pytest.raises(ValueError, match="hook trust required"):
        await orchestrator.resume_session(session.id)
    assert session.state is SessionState.STOPPED
    assert session.id not in getattr(orchestrator, "_loops")
    with pytest.raises(ValueError, match="hook trust required"):
        await orchestrator.continue_session(session.id, "continue after timeout")
    assert session.state is SessionState.STOPPED
    assert await session.poll_manual_prompt() is None
    assert await session.poll_feedback_prompt() is None

    rotator.get_default_provider_index.return_value = 3
    driver.prepare_execution.side_effect = asyncio.CancelledError
    with pytest.raises(asyncio.CancelledError):
        await orchestrator.resume_session(session.id)
    assert session.state is SessionState.STOPPED
    assert session.config.reviewer.provider_index is None


@pytest.mark.parametrize(
    "kind,raw,expected",
    [
        ("auth_error", "login expired", "login expired"),
        ("auth_error", "", "Run codex login for the configured ChatGPT subscription"),
        ("rejected", "", "ChatGPT subscription usage limit reached"),
    ],
)
async def test_subscription_limit_uses_bound_driver(
    tmp_path, monkeypatch, kind, raw, expected
) -> None:
    """切换全局默认驱动后，限额提示仍由会话绑定的驱动生成。"""
    orchestrator, rotator, _, session = await _start_codex_subscription_session(
        tmp_path, monkeypatch, home=tmp_path / "subscription"
    )
    rotator.rotate_bound_provider.return_value = None
    monkeypatch.setenv("WORKFLOW_CONTROLLER_DRIVER", "claude_sdk")
    event = Event.create(
        session.id, 1, EventType.RATE_LIMIT, {"limit_signal": {"kind": kind}, "raw": raw}
    )
    assert await getattr(orchestrator, "_handle_session_limit")(event)
    assert session.state is SessionState.FAILED
    assert session.last_error == expected


async def test_codex_subscription_activation_pins_home_for_resume(tmp_path, monkeypatch) -> None:
    """A restarted worker must still use its original subscription directory."""
    home = tmp_path / "codex-subscription"
    orchestrator, rotator, driver, session = await _start_codex_subscription_session(
        tmp_path, monkeypatch, home=home
    )

    assert session.config.codex_subscription_home == str(home)
    driver.prepare_execution.assert_awaited_once()
    assert driver.prepare_execution.await_args.kwargs["provider_binding"] == (
        SubscriptionBinding(home)
    )
    await orchestrator.stop_session(session.id)

    def resolve_recorded_binding(_index, *, recorded_home=None):
        """优先沿用已记录目录，未记录时指向共享目录。"""
        return SubscriptionBinding(home if recorded_home else tmp_path / "shared-codex")

    rotator.resolve_provider_binding.side_effect = resolve_recorded_binding
    await orchestrator.resume_session(session.id)
    assert driver.prepare_execution.await_count == 2
    assert driver.prepare_execution.await_args.kwargs["provider_binding"] == (
        SubscriptionBinding(home)
    )
    rotator.resolve_provider_binding.assert_called_with(0, recorded_home=str(home))
    assert rotator.ensure_provider_capability.await_args.kwargs["provider_binding"] == (
        SubscriptionBinding(home)
    )
    await orchestrator.stop_session(session.id)
    await _assert_resume_failure_keeps_session_stopped(orchestrator, session, rotator, driver)

    rotator.get_default_provider_index.return_value = 4
    driver.prepare_execution.side_effect = None
    await orchestrator.resume_session(session.id)
    assert session.config.reviewer.provider_index == 4
    await orchestrator.stop_session(session.id)
    rotator.resolve_provider_binding.side_effect = None
    rotator.resolve_provider_binding.return_value = None
    with pytest.raises(ValueError, match="different authentication configuration"):
        await orchestrator.resume_session(session.id)


@pytest.mark.asyncio
async def test_subscription_hook_validation_runs_outside_global_runtime_lock(
    tmp_path, monkeypatch
) -> None:
    """Hook 信任探测在全局运行时锁外执行：codex app-server 卡死只阻塞本会话。

    回归：执行准备不得位于 _runtime_lock 临界区内，探测挂死
    时最长 5 秒阻塞其他所有会话激活。校验必须在取锁前完成。
    """
    events: list[str] = []

    class _RecordingLock:
        """记录进入顺序的 asyncio.Lock 替身。"""

        def __init__(self) -> None:
            self._lock = asyncio.Lock()

        async def __aenter__(self):
            events.append("lock")
            await self._lock.acquire()
            return self

        async def __aexit__(self, *_exc):
            self._lock.release()

    async def record_validate(*_args, **_kwargs):
        events.append("validate")

    home = tmp_path / "codex-subscription"
    orchestrator, _rotator, _driver, session = await _start_codex_subscription_session(
        tmp_path,
        monkeypatch,
        home=home,
        prepare_execution=record_validate,
        runtime_lock=_RecordingLock(),
    )

    assert events[:2] == ["validate", "lock"]
    await orchestrator.stop_session(session.id)


@pytest.mark.parametrize("starts_with_subscription", [False, True])
async def test_codex_fresh_restart_rebinds_subscription_home(
    tmp_path, monkeypatch, starts_with_subscription
) -> None:
    """A fresh run may change authentication after validation clears the old thread."""
    home = tmp_path / "codex-subscription"

    def resolve_indexed_binding(index, *, recorded_home=None):
        """按 provider 下标决定是否返回订阅绑定。"""
        return SubscriptionBinding(home) if index == 1 else None

    original_index = int(starts_with_subscription)
    orchestrator, rotator, _driver, session = await _start_codex_subscription_session(
        tmp_path,
        monkeypatch,
        home=home,
        provider_count=2,
        provider_index=original_index,
        binding_resolver=resolve_indexed_binding,
    )
    session.native_session_id = "old-codex-thread"
    await orchestrator.apply_session_overrides(session.id, {"provider_index": 1 - original_index})

    rotator.ensure_provider_capability.side_effect = ValueError("new provider failed validation")
    with pytest.raises(ValueError, match="new provider failed validation"):
        await orchestrator.restart_session(session.id)
    assert session.native_session_id == "old-codex-thread"
    assert session.config.codex_subscription_home == (
        str(home) if starts_with_subscription else None
    )

    rotator.ensure_provider_capability.side_effect = None
    await orchestrator.restart_session(session.id)

    assert session.native_session_id is None
    assert session.config.codex_subscription_home == (
        None if starts_with_subscription else str(home)
    )
    await orchestrator.stop_session(session.id)


@pytest.mark.asyncio
async def test_auth_error_switch_clears_native_session_before_next_driver(
    tmp_path,
    monkeypatch,
) -> None:
    config = AppConfig(project_dir=str(tmp_path), reviewer=ReviewerConfig(enabled=False))
    loop = BlockingLoop()
    monkeypatch.setattr(
        loop,
        "request_auth_switch_now",
        MagicMock(),  # type: ignore[attr-defined]
        raising=False,
    )
    replacement_provider = MagicMock(model="replacement-model")
    rotator = MagicMock()
    rotator.get_default_provider_index.return_value = None
    rotator.ensure_provider_capability = AsyncMock()
    rotator.rotate_bound_provider.return_value = 1
    rotator.resolve_provider_binding.return_value = None
    rotator.get_provider.return_value = replacement_provider
    orchestrator = Orchestrator(config, default_project_dir=tmp_path, auth_rotator=rotator)
    monkeypatch.setattr(orchestrator, "_new_loop", lambda _sid: loop)
    session = await orchestrator.start_session_with_config(
        SessionConfig(
            name="worker",
            role="worker",
            cwd=str(tmp_path),
            runtime="opencode",
            provider_index=0,
            reviewer=SessionReviewerConfig(enabled=False),
            initial_prompt="test",
        )
    )
    session.native_session_id = "old-opencode-session"

    handled = await getattr(orchestrator, "_handle_session_limit")(
        Event.create(
            session_id=session.id,
            iteration=1,
            event_type=EventType.RATE_LIMIT,
            data={"limit_signal": {"kind": "auth_error", "scope": "auth_error"}},
        )
    )

    assert handled is True
    assert session.config.provider_index == 1
    assert session.native_session_id is None
    loop.request_auth_switch_now.assert_called_once()


@pytest.mark.asyncio
async def test_wait_session_done_accepts_directly_stopped_session(tmp_path) -> None:
    orchestrator = Orchestrator(
        AppConfig(project_dir=str(tmp_path), reviewer=ReviewerConfig(enabled=False)),
        default_project_dir=tmp_path,
    )
    session = await orchestrator.pool.create(
        SessionConfig(
            name="stopped",
            role="worker",
            cwd=str(tmp_path),
        )
    )
    await session.stop()

    assert session.state is SessionState.STOPPED
    assert await orchestrator.wait_session_done(session.id, timeout=0.01)


@pytest.mark.asyncio
async def test_reviewer_for_never_falls_back_to_global_instance(monkeypatch, tmp_path) -> None:
    orchestrator = Orchestrator(
        AppConfig(project_dir=str(tmp_path)),
        default_project_dir=tmp_path,
    )
    session = await orchestrator.pool.create(
        SessionConfig(
            name="worker",
            role="worker",
            cwd=str(tmp_path),
            reviewer=SessionReviewerConfig(enabled=True),
        )
    )
    global_reviewer = MagicMock()
    monkeypatch.setattr(orchestrator, "_reviewer", global_reviewer)

    assert orchestrator.reviewer_for(session.id) is None

    session_reviewer = MagicMock()
    getattr(orchestrator, "_session_reviewers")[session.id] = session_reviewer
    assert orchestrator.reviewer_for(session.id) is session_reviewer


@pytest.mark.asyncio
async def test_worker_quota_preflight_changes_only_the_staged_binding(
    tmp_path, monkeypatch
) -> None:
    """工作会话在探测额度耗尽时仅从已配置备用项切换一次。"""
    rotator = MagicMock()
    rotator.get_default_provider_index.return_value = 0
    rotator.get_provider_count.return_value = 2
    rotator.resolve_provider_binding.return_value = None
    rotator.ensure_provider_capability = AsyncMock(
        side_effect=[WorkerQuotaExhaustedError("quota"), None]
    )
    rotator.rotate_bound_provider.return_value = 1
    rotator.get_provider.return_value.model = "spare-model"
    orch = _blocking_loop_orchestrator(tmp_path, monkeypatch, auth_rotator=rotator)
    config = SessionConfig(
        name="test",
        role="worker",
        cwd=str(tmp_path),
        runtime="opencode",
        provider_index=0,
        reviewer=SessionReviewerConfig(enabled=False),
        initial_prompt="test",
    )
    config.model = "primary-model"
    session = await orch.start_session_with_config(config)
    try:
        assert [c.args[0] for c in rotator.ensure_provider_capability.await_args_list] == [0, 1]
        assert (session.config.provider_index, session.config.model) == (1, "spare-model")
        rotator.rotate_bound_provider.assert_called_once_with(
            0, scope="rate_limit", runtime="opencode"
        )
    finally:
        await orch.stop_session(session.id)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "resume,reason",
    [
        ("old", WorkerQuotaExhaustedError("limit")),
        (None, ValueError("HTTP 429")),
        (None, ValueError("database is locked")),
    ],
)
async def test_provider_preflight_keeps_resumed_and_unconfirmed_bindings(
    tmp_path, monkeypatch, resume, reason
) -> None:
    """恢复原生会话或没有明确配额证据时保留原绑定。"""
    rotator = MagicMock()
    rotator.ensure_provider_capability = AsyncMock(side_effect=reason)
    rotator.resolve_provider_binding.return_value = None
    orch = _blocking_loop_orchestrator(tmp_path, monkeypatch, auth_rotator=rotator)
    cfg = SessionConfig(
        name="test",
        role="worker",
        provider_index=0,
        cwd=str(tmp_path),
        runtime="opencode",
        reviewer=SessionReviewerConfig(enabled=False),
    )
    with pytest.raises(type(reason)):
        await orch._bind_worker_for_activation(cfg, resume, driver_id="opencode")
    rotator.rotate_bound_provider.assert_not_called()
    assert cfg.provider_index == 0


@pytest.mark.asyncio
async def test_provider_preflight_exhaustion_stops_after_all_configured_workers(
    tmp_path, monkeypatch
) -> None:
    """全部被拒绝时停止，不能回到已经尝试过的第一项。"""
    rotator = MagicMock()
    rotator.ensure_provider_capability = AsyncMock(side_effect=WorkerQuotaExhaustedError("quota"))
    rotator.rotate_bound_provider.side_effect = [1, None]
    rotator.get_provider_count.return_value = 2
    rotator.get_provider.return_value.model = "spare"
    rotator.resolve_provider_binding.return_value = None
    orch = _blocking_loop_orchestrator(tmp_path, monkeypatch, auth_rotator=rotator)
    cfg = SessionConfig(
        name="test",
        role="worker",
        provider_index=0,
        cwd=str(tmp_path),
        runtime="opencode",
        reviewer=SessionReviewerConfig(enabled=False),
    )
    with pytest.raises(WorkerQuotaExhaustedError):
        await orch._bind_worker_for_activation(cfg, None, driver_id="opencode")
    assert rotator.ensure_provider_capability.await_count == 2
    assert cfg.provider_index == 0
