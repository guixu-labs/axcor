from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock

from workflow_controller.core.orchestrator import Orchestrator


async def test_continue_session_prompt_uses_feedback_queue_without_manual_event() -> None:
    """超时续跑提示走程序化反馈通道，不记录人工输入事件。"""
    orchestrator = Orchestrator.__new__(Orchestrator)
    session = MagicMock()
    orchestrator.pool = MagicMock()
    orchestrator.pool.get.return_value = session
    orchestrator.pool.inject_feedback = AsyncMock()
    orchestrator.stop_session = AsyncMock()
    orchestrator.pool.resume = AsyncMock()
    orchestrator.bus = MagicMock()
    orchestrator.bus.emit = AsyncMock()

    async def activate_session(target, *, prepare) -> None:
        """Run the continuation callback after checking pre-activation state."""
        assert target is session
        orchestrator.pool.resume.assert_not_awaited()
        orchestrator.pool.inject_feedback.assert_not_awaited()
        await prepare()

    orchestrator._activate_session = AsyncMock(side_effect=activate_session)
    await orchestrator.continue_session("session-1", "继续执行剩余工作")

    orchestrator._activate_session.assert_awaited_once()
    orchestrator.pool.resume.assert_awaited_once_with("session-1")
    orchestrator.pool.inject_feedback.assert_awaited_once_with("session-1", "继续执行剩余工作")
    orchestrator.bus.emit.assert_not_awaited()
