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
from unittest.mock import AsyncMock, Mock

import pytest

from workflow_controller.config.settings import SessionConfig
from workflow_controller.driver import factory
from workflow_controller.driver.codex import CodexCLIDriver
from workflow_controller.driver.protocol import Driver
from workflow_controller.driver.provider_env_builder import ProviderSettings
from workflow_controller.session.manager import SessionPool
from workflow_controller.session.session import Session, SessionState


class _QueryDriver(Driver):
    """Run the real model preparation while stubbing driver queries."""

    is_running = False

    async def stop(self):
        """Stop the fake driver."""


class _NonFatalProcExitDriver(_QueryDriver):
    """产出一次非致命错误并以 proc_exit 结束的假驱动。"""

    def __init__(self, session_id: str) -> None:
        super().__init__()
        self._session_id = session_id

    async def kill(self):
        """No-op kill for the fake driver."""

    async def query(self, *args, **kwargs):
        from workflow_controller.session.events import Event, EventType

        yield Event.create(
            session_id=self._session_id,
            iteration=1,
            event_type=EventType.ERROR,
            data={"error": "non-fatal stream error"},
        )
        yield Event.create(
            session_id=self._session_id,
            iteration=1,
            event_type=EventType.ITERATION_END,
            data={"reason": "proc_exit"},
        )


async def test_codex_query_refuses_authentication_change_on_resume(monkeypatch, tmp_path):
    """A stored subscription session cannot continue under an API provider."""
    from workflow_controller.session.events import EventType

    session = Session(
        name="test",
        config=SessionConfig(
            name="test",
            runtime="codex_cli",
            codex_subscription_home=str(tmp_path / "codex-subscription"),
        ),
    )
    session.native_session_id = "thread-1"

    def unexpected_driver(*args, **kwargs):
        pytest.fail("authentication mismatch must stop before creating the driver")

    monkeypatch.setattr("workflow_controller.driver.factory.create_driver", unexpected_driver)

    events = [event async for event in session.query("resume", iteration=2)]

    assert [event.event_type for event in events] == [EventType.ERROR, EventType.ITERATION_END]
    assert "different authentication configuration" in events[0].data["error"]


class TestSession:
    @staticmethod
    def test_initial_state():
        session = Session(name="worker-1", role="worker")
        assert session.state == SessionState.IDLE
        assert session.name == "worker-1"
        assert session.role == "worker"
        assert session.native_session_id is None

    @staticmethod
    def test_reset():
        session = Session(name="test", role="worker")
        session.state = SessionState.FAILED
        session.native_session_id = "old-id"
        session.reset()
        assert session.state == SessionState.IDLE
        assert session.native_session_id is None

    @staticmethod
    def test_retry_fields_default_to_clean_state():
        s = Session(name="w", role="worker")
        assert s.retry_scheduled_at is None
        assert s.retry_count == 0

    @staticmethod
    def test_retry_count_increments():
        s = Session(name="w", role="worker")
        s.retry_count += 1
        assert s.retry_count == 1
        s.retry_count += 1
        assert s.retry_count == 2

    @staticmethod
    def test_reset_clears_retry_fields():
        """reset() must clear retry_scheduled_at and retry_count so a restarted
        session does not inherit stale wait-and-retry state from the previous
        cycle (would show negative countdown or wrong retry_count in TUI).
        """
        s = Session(name="w", role="worker")
        s.retry_scheduled_at = 99999.0
        s.retry_count = 5
        s.reset()
        assert s.retry_scheduled_at is None
        assert s.retry_count == 0

    @staticmethod
    async def test_session_records_gate_failed_without_runtime_coupling(monkeypatch):
        from workflow_controller.driver.hooks import DriverHooks
        from workflow_controller.session.events import Event, EventType

        outcomes = []

        async def emit_outcome(_session, kind):
            outcomes.append(kind)

        class FakeDriver(_QueryDriver):
            async def query(self, *args, **kwargs):
                assert "gate_url" not in kwargs
                assert kwargs["hooks"] is driver_hooks
                yield Event.create(
                    session_id=session.id,
                    iteration=1,
                    event_type=EventType.ERROR,
                    data={"error": "no port"},
                )
                yield Event.create(
                    session_id=session.id,
                    iteration=1,
                    event_type=EventType.ITERATION_END,
                    data={"reason": "gate_failed"},
                )

        session = Session(config=SessionConfig(name="worker", runtime="codex_cli"))
        driver_hooks = DriverHooks(session_id=session.id)
        session.set_driver_hooks(driver_hooks)
        session.set_outcome_emitter(emit_outcome)
        monkeypatch.setattr(
            "workflow_controller.driver.factory.create_driver",
            lambda *args, **kwargs: FakeDriver(),
        )

        async for _event in session.query("work"):
            pass

        assert session.state is SessionState.IDLE
        assert session.loop_status == "no"
        assert session.stop_reason == "gate_failed"
        assert session.last_error == "no port"
        assert outcomes == ["failed"]

    @staticmethod
    def _model_rotation_session(runtime: str, pinned: bool) -> Session:
        """构造带旧 model 与 provider_index 的会话（模型轮换测试用）。"""
        return Session(
            name="test",
            role="worker",
            config=SessionConfig(
                name="test",
                runtime=runtime,
                model="old-model",
                provider_index=0,
                model_pinned=pinned,
            ),
        )

    @staticmethod
    async def _model_capturing_query(monkeypatch, session) -> str:
        """跑一次 query，返回 driver 实际收到的 model 参数（产一条 STEP_FINISH）。"""
        from workflow_controller.session.events import Event, EventType

        captured: dict = {}

        selected_driver = factory.create_driver(session.config.runtime)

        class _FakeDriver(_QueryDriver):
            provider_env_builder = selected_driver.provider_env_builder

            async def query(self, *a, **kw):
                captured["model"] = kw.get("model")
                yield Event.create(
                    session_id=session.id, iteration=1, event_type=EventType.STEP_FINISH, data={}
                )

        monkeypatch.setattr(
            "workflow_controller.driver.factory.create_driver", lambda *args, **kw: _FakeDriver()
        )
        async for _ in session.query("prompt"):
            pass
        return captured["model"]

    @pytest.mark.parametrize("user_action", ["pause", "stop"])
    async def test_codex_subscription_proc_exit_keeps_user_pause_or_stop(
        self, monkeypatch, user_action
    ):
        """用户主动暂停/停止后，订阅会话尾部 proc_exit 不得改写成 failed。

        回归：_process_query_event 在 proc_exit 且本轮出现过 ERROR 时把
        reason 改写为 error；若用户在尾部已请求暂停/停止，改写会覆盖
        idle/user_pause，暂停会话将无法按暂停恢复。
        """
        from workflow_controller.session.events import EventType

        outcomes: list[str] = []

        async def emit_outcome(_session, kind):
            outcomes.append(kind)

        session = Session(
            config=SessionConfig(
                name="worker",
                runtime="codex_cli",
                codex_subscription_home="/subscription",
            )
        )
        session.set_outcome_emitter(emit_outcome)
        monkeypatch.setattr(session, "resolve_query_binding", lambda: None)
        monkeypatch.setattr(
            "workflow_controller.driver.factory.create_driver",
            lambda *args, **kwargs: _NonFatalProcExitDriver(session.id),
        )

        async for event in session.query("work"):
            if event.event_type == EventType.ERROR:
                if user_action == "pause":
                    await session.pause()
                else:
                    await session.stop()

        assert "failed" not in outcomes
        assert session.loop_status == "no"
        assert session.stop_reason == "user_pause"
        if user_action == "pause":
            assert session.state is SessionState.IDLE
        else:
            assert session.state is SessionState.STOPPED

    async def test_pause_and_play(self):
        session = Session(name="test", role="worker")
        assert not session.pause_requested

        await session.pause()
        assert session.pause_requested

        await session.play()
        assert not session.pause_requested

    @pytest.mark.parametrize(
        ("runtime", "native_session_id"),
        [
            ("claude_cli", "native-xyz"),
            ("claude_cli", None),
            ("codex_cli", None),
            ("opencode", None),
        ],
    )
    async def test_resume_uses_only_the_recorded_native_session_id(
        self, monkeypatch, runtime, native_session_id
    ):
        """验证缺少 ID 时直接新建运行时会话。"""
        from workflow_controller.session.events import Event, EventType

        session = Session(config=SessionConfig(name="test", runtime=runtime))
        session.native_session_id = native_session_id
        await session.pause()

        captured: dict = {}

        class _FakeDriver(_QueryDriver):
            async def query(self, *a, **kw):
                yield Event.create(
                    session_id=session.id, iteration=1, event_type=EventType.STEP_FINISH, data={}
                )

        def fake_create_driver(runtime=None, **kwargs):
            captured.update(kwargs)
            return _FakeDriver()

        monkeypatch.setattr("workflow_controller.driver.factory.create_driver", fake_create_driver)

        def fail_db_probe():
            """检测恢复流程是否探测 OpenCode 数据库。"""
            pytest.fail("resume must not look up a native session ID in the OpenCode database")

        monkeypatch.setattr(
            "workflow_controller.driver.opencode.cli._resolve_opencode_db_path", fail_db_probe
        )
        await session.resume()
        assert session.resume_next
        async for _ in session.query("prompt"):
            pass
        assert captured["resume"] == native_session_id

    async def test_query_passes_cli_wrapper_to_driver(self, monkeypatch):
        """验证 Session 向驱动传递 wrapper。"""
        from workflow_controller.session.events import Event, EventType

        session = Session(
            config=SessionConfig(
                name="worker",
                runtime="claude_cli",
                cli_wrapper="cpx",
            )
        )
        captured: dict = {}

        class _FakeDriver(_QueryDriver):
            async def query(self, *a, **kw):
                yield Event.create(
                    session_id=session.id, iteration=1, event_type=EventType.STEP_FINISH, data={}
                )

        def fake_create_driver(runtime=None, **kwargs):
            captured["runtime"] = runtime
            captured.update(kwargs)
            return _FakeDriver()

        monkeypatch.setattr("workflow_controller.driver.factory.create_driver", fake_create_driver)
        async for _ in session.query("prompt"):
            pass
        assert captured["runtime"] == "claude_cli"
        assert captured["cli_wrapper"] == "cpx"

    async def test_driver_exception_emits_iteration_end(self, monkeypatch):
        """driver 异常（如 CLI 非零退出）由 session 层接住：ERROR 后补
        ITERATION_END（issue #69 核心场景，对齐上游 862cebc）。
        """
        from workflow_controller.session.events import EventType

        session = Session(config=SessionConfig(name="worker", runtime="claude_cli"))

        class _RaisingQuery:
            def __aiter__(self):
                return self

            async def __anext__(self):
                raise RuntimeError("CLI exited with code 1")

        class _RaisingDriver(_QueryDriver):
            @staticmethod
            def query(*a, **kw):
                return _RaisingQuery()

        def fake_create_driver(runtime=None, **kwargs):
            return _RaisingDriver()

        monkeypatch.setattr("workflow_controller.driver.factory.create_driver", fake_create_driver)
        events = [event async for event in session.query("prompt")]

        assert [e.event_type for e in events] == [EventType.ERROR, EventType.ITERATION_END]
        assert session.stop_reason == "error"
        assert events[-1].data["reason"] == "internal_error"

    async def test_inject_and_poll_prompt(self):
        session = Session(name="test", role="worker")
        assert await session.poll_manual_prompt() is None
        assert await session.poll_feedback_prompt() is None

        await session.inject_prompt("hello")
        result = await session.poll_manual_prompt()
        assert result == "hello"

        assert await session.poll_manual_prompt() is None

    async def test_manual_prompt_is_separate_from_feedback(self):
        session = Session(name="test", role="worker")

        await session.inject_feedback("reviewer feedback")
        await session.inject_prompt("human reply")

        assert await session.poll_feedback_prompt() is None
        assert await session.poll_manual_prompt() == "human reply"

    async def test_framework_feedback_queue_preserves_fifo(self):
        session = Session(name="test", role="worker")

        await session.inject_feedback("reviewer feedback")
        await session.inject_feedback("breather instruction")

        assert await session.poll_feedback_prompt() == "reviewer feedback"
        assert await session.poll_feedback_prompt() == "breather instruction"

    async def test_stop(self):
        session = Session(name="test", role="worker")
        await session.stop()
        assert session.state == SessionState.STOPPED

    async def test_stop_reaps_driver_even_when_stop_clears_driver_ref(self, monkeypatch):
        """session.stop() 必须先把 driver 捕获到局部变量再调 stop/kill。

        真实 driver.stop() 会 cancel query 任务，query 的 finally（session.query 末尾）
        把 ``self._driver = None``。若 stop() 里先 ``await self._driver.stop()`` 再重读
        ``self._driver.kill()``，第二次读到的已是 None → AttributeError，killpg 没发 →
        worker 子进程成孤儿（web 上实测：stop-all 500 + delete 后 worker 仍在跑）。
        """
        session = Session(name="test", role="worker")
        killed: list[bool] = []

        class _FakeDriver:
            async def stop(self):
                # 复刻真实 query 的 finally：driver.stop() cancel query → finally 清 _driver
                monkeypatch.setattr(session, "_driver", None)

            async def kill(self):
                killed.append(True)

        monkeypatch.setattr(session, "_driver", _FakeDriver())  # type: ignore[assignment]
        await session.stop()  # 不应抛 AttributeError
        assert session.state == SessionState.STOPPED
        assert killed == [True]  # kill 被调 → worker 进程组被 reap

    async def test_query_passes_session_runtime_to_driver(self, monkeypatch):
        """session.query 把 config.runtime 传给 create_driver，让 per-session runtime
        生效（web 选目录后用该目录 workflow-controller.yaml 的 runtime，例如 multi-iteration 的
        claude_cli AUQ gate）。
        """
        from workflow_controller.session.events import Event, EventType

        session = Session(
            name="test", role="worker", config=SessionConfig(name="test", runtime="claude_cli")
        )
        captured: dict = {}

        class _FakeDriver(_QueryDriver):
            async def query(self, *a, **kw):
                yield Event.create(
                    session_id=session.id, iteration=1, event_type=EventType.STEP_FINISH, data={}
                )

        def fake_create_driver(runtime=None, **kwargs):
            captured["runtime"] = runtime
            return _FakeDriver()

        monkeypatch.setattr("workflow_controller.driver.factory.create_driver", fake_create_driver)
        async for _ in session.query("prompt"):
            pass
        assert captured["runtime"] == "claude_cli"

    @pytest.mark.parametrize(
        "pinned,expected",
        [
            (False, "new-model"),
            (True, "old-model"),
        ],
    )
    async def test_query_rebinds_only_unpinned_model_at_same_provider_index(
        self,
        monkeypatch,
        pinned,
        expected,
    ):
        from types import SimpleNamespace

        from workflow_controller.session.events import Event, EventType

        session = self._model_rotation_session("claude_sdk", pinned)

        class _Rotator:
            @staticmethod
            def resolve_available_provider(
                index, runtime=None, capability="worker", *, recorded_home=None
            ):
                return index

            @staticmethod
            def get_provider(index=None):
                return SimpleNamespace(model="new-model")

            @staticmethod
            def provider_settings(provider_index=None):
                return ProviderSettings(model="new-model")

            @staticmethod
            def resolve_provider_binding(index, *, recorded_home=None):
                return None

        session.set_auth_rotator(_Rotator())  # type: ignore[arg-type]
        captured = {}

        class _Driver(_QueryDriver):
            async def query(self, *args, **kwargs):
                captured["model"] = kwargs.get("model")
                yield Event.create(
                    session_id=session.id, iteration=1, event_type=EventType.STEP_FINISH, data={}
                )

        monkeypatch.setattr(
            "workflow_controller.driver.factory.create_driver", lambda *args, **kw: _Driver()
        )
        async for _ in session.query("prompt"):
            pass
        assert captured["model"] == expected
        assert session.config.model == expected
        assert session.config.model_pinned is pinned

    @pytest.mark.parametrize(
        ("pinned", "expected"),
        [
            (False, ""),
            (True, "old-model"),
        ],
    )
    async def test_codex_rotation_to_modelless_provider_clears_inherited_model(
        self,
        monkeypatch,
        pinned,
        expected,
    ):
        from types import SimpleNamespace

        from workflow_controller.session.events import Event, EventType

        session = self._model_rotation_session("codex_cli", pinned)

        class _Rotator:
            @staticmethod
            def resolve_available_provider(
                index, runtime=None, capability="worker", *, recorded_home=None
            ):
                return 1

            @staticmethod
            def get_provider(index=None):
                return SimpleNamespace(model=None)

            @staticmethod
            def provider_settings(provider_index=None):
                return ProviderSettings(key="test-key")

            @staticmethod
            def resolve_provider_binding(index, *, recorded_home=None):
                return None

        session.set_auth_rotator(_Rotator())  # type: ignore[arg-type]
        captured = {}

        class _Driver(_QueryDriver):
            provider_env_builder = CodexCLIDriver.provider_env_builder

            async def query(self, *args, **kwargs):
                captured["model"] = kwargs.get("model")
                yield Event.create(
                    session_id=session.id, iteration=1, event_type=EventType.STEP_FINISH, data={}
                )

        monkeypatch.setattr(
            "workflow_controller.driver.factory.create_driver",
            lambda *args, **kw: _Driver(),
        )
        async for _ in session.query("prompt"):
            pass

        assert captured["model"] == expected
        assert session.config.provider_index == 1
        assert session.config.model == expected
        assert session.config.model_pinned is pinned

    async def test_query_uses_selected_opencode_driver_for_provider_route(
        self, monkeypatch, tmp_path
    ):
        """全局 OpenCode 使用自身路由规则，即使绑定项记录了另一 runtime。"""
        from workflow_controller.core.auth_rotator import (
            AuthProvider,
            AuthProviderType,
            AuthRotator,
            KeyStatus,
        )

        monkeypatch.setattr("workflow_controller.driver.factory._config_runtime", "opencode")
        monkeypatch.delenv("WORKFLOW_CONTROLLER_DRIVER", raising=False)

        session = Session(
            name="test",
            role="worker",
            config=SessionConfig(name="test", runtime=None, model="glm-5.2"),
        )

        rotator = AuthRotator(tmp_path / "auth_state.json", tmp_path / ".env", runtime="claude_sdk")
        monkeypatch.setattr(
            rotator,
            "_providers",
            [
                AuthProvider(
                    provider_type=AuthProviderType.API_KEY,
                    status=KeyStatus.ACTIVE,
                    key="test-key",
                    model="glm-5.2",
                    base_url="https://example.test",
                    runtime="claude_sdk",
                    provider_kind="@ai-sdk/anthropic",
                )
            ],
        )
        monkeypatch.setattr(rotator, "_active_index", 0)
        session.set_auth_rotator(rotator)

        assert (
            await self._model_capturing_query(monkeypatch, session)
            == "workflow-controller-pool/glm-5.2"
        )

    async def test_codex_session_uses_provider_model_without_base_url(self, monkeypatch):
        from workflow_controller.session.events import Event, EventType

        monkeypatch.setenv("ANTHROPIC_MODEL", "claude-sonnet-not-a-codex-model")
        session = Session(
            name="test",
            role="worker",
            config=SessionConfig(
                name="test",
                runtime="codex_cli",
                model="",
                provider_index=0,
            ),
        )
        captured: dict = {}

        class _Rotator:
            @staticmethod
            def resolve_available_provider(
                index, runtime=None, capability="worker", *, recorded_home=None
            ):
                return index

            @staticmethod
            def get_provider(index=None):
                from types import SimpleNamespace

                return SimpleNamespace(model="gpt-test")

            @staticmethod
            def provider_settings(provider_index=None):
                return ProviderSettings(key="test-key", model="gpt-test")

            @staticmethod
            def resolve_provider_binding(index, *, recorded_home=None):
                return None

        session.set_auth_rotator(_Rotator())  # type: ignore[arg-type]

        class _FakeDriver(_QueryDriver):
            provider_env_builder = CodexCLIDriver.provider_env_builder

            async def query(self, *a, **kw):
                captured["query_kwargs"] = kw
                yield Event.create(
                    session_id=session.id,
                    iteration=1,
                    event_type=EventType.STEP_FINISH,
                    data={},
                )

        monkeypatch.setattr(
            "workflow_controller.driver.factory.create_driver",
            lambda runtime=None, **kwargs: _FakeDriver(),
        )
        async for _ in session.query("prompt"):
            pass

        assert captured["query_kwargs"]["model"] == "gpt-test"

    async def test_query_passes_permission_mode_only_to_constructor(self, monkeypatch):
        from workflow_controller.session.events import Event, EventType

        session = Session(
            name="test",
            role="worker",
            config=SessionConfig(
                name="test",
                permission_mode="read-only",
            ),
        )
        captured: dict = {}

        class _FakeDriver(_QueryDriver):
            def __init__(self, **kwargs):
                super().__init__()
                captured["constructor"] = kwargs

            async def query(self, *a, **kw):
                captured["query"] = kw
                yield Event.create(
                    session_id=session.id,
                    iteration=1,
                    event_type=EventType.STEP_FINISH,
                    data={},
                )

        monkeypatch.setattr(
            "workflow_controller.driver.factory.create_driver",
            lambda runtime=None, **kwargs: _FakeDriver(**kwargs),
        )
        async for _ in session.query("prompt"):
            pass

        assert captured["constructor"]["permission_mode"] == "read-only"
        assert "permission_mode" not in captured["query"]

    async def test_query_rewrites_bare_model_under_workflow_controller_driver_override(
        self, monkeypatch
    ):
        """WORKFLOW_CONTROLLER_DRIVER=opencode 覆盖全局 claude_sdk（workflow-controller.yaml=claude_sdk、
        session runtime=None）时，改写判定按 effective runtime 生效：与
        _build_api_env 的注入（同 resolve_runtime 规则）联动后，-m 才命中
        注入的 workflow-controller-pool provider 而非回落默认。
        """
        monkeypatch.setenv("WORKFLOW_CONTROLLER_DRIVER", "opencode")
        monkeypatch.setattr("workflow_controller.driver.factory._config_runtime", "claude_sdk")

        session = Session(
            name="test",
            role="worker",
            config=SessionConfig(name="test", runtime=None, model="glm-5.2"),
        )

        class _StubRotator:
            @staticmethod
            def provider_settings(provider_index=None):
                return ProviderSettings(
                    key="test-key",
                    model="glm-5.2",
                    base_url="https://example.test",
                    provider_kind="@ai-sdk/anthropic",
                )

        session.set_auth_rotator(_StubRotator())  # type: ignore[arg-type]

        assert (
            await self._model_capturing_query(monkeypatch, session)
            == "workflow-controller-pool/glm-5.2"
        )

    async def test_query_keeps_bare_model_under_global_claude_runtime(self, monkeypatch):
        """对照：全局非 opencode（默认 claude_sdk）时裸 model 原样传给 driver。"""
        monkeypatch.delenv("WORKFLOW_CONTROLLER_DRIVER", raising=False)

        session = Session(
            name="test",
            role="worker",
            config=SessionConfig(name="test", runtime=None, model="glm-5.2"),
        )
        assert await self._model_capturing_query(monkeypatch, session) == "glm-5.2"

    async def test_query_resumes_same_session_on_iteration_2(self, monkeypatch):
        """iteration 2+ 默认续同一 claude session（保留上下文），无需 _resume_next。
        让 loop 多轮无缝衔接 + handoff 有上下文累积前提。
        """
        from workflow_controller.session.events import Event, EventType

        session = Session(name="test", role="worker")
        session.native_session_id = "sdk-abc"  # iteration 1 跑完写入
        captured: dict = {}

        class _FakeDriver(_QueryDriver):
            async def query(self, *a, **kw):
                yield Event.create(
                    session_id=session.id, iteration=2, event_type=EventType.STEP_FINISH, data={}
                )

        def fake_create_driver(runtime=None, **kwargs):
            captured["resume"] = kwargs.get("resume")
            return _FakeDriver()

        monkeypatch.setattr("workflow_controller.driver.factory.create_driver", fake_create_driver)
        async for _ in session.query("prompt", iteration=2):
            pass
        assert captured["resume"] == "sdk-abc"

    async def test_query_cold_starts_on_iteration_1(self, monkeypatch):
        """iteration 1 冷启动（resume=None），不被 iteration 2+ 默认 resume 影响。"""
        from workflow_controller.session.events import Event, EventType

        session = Session(name="test", role="worker")
        captured: dict = {}

        class _FakeDriver(_QueryDriver):
            async def query(self, *a, **kw):
                yield Event.create(
                    session_id=session.id, iteration=1, event_type=EventType.STEP_FINISH, data={}
                )

        def fake_create_driver(runtime=None, **kwargs):
            captured["resume"] = kwargs.get("resume")
            return _FakeDriver()

        monkeypatch.setattr("workflow_controller.driver.factory.create_driver", fake_create_driver)
        async for _ in session.query("prompt", iteration=1):
            pass
        assert captured["resume"] is None

    async def test_wait_if_paused_does_not_block_when_not_paused(self):
        session = Session(name="test", role="worker")
        await asyncio.wait_for(session.wait_if_paused(), timeout=0.1)

    async def test_wait_if_paused_blocks_and_resumes(self):
        session = Session(name="test", role="worker")
        await session.pause()

        async def resume():
            await asyncio.sleep(0.05)
            await session.play()

        async with asyncio.TaskGroup() as tg:
            tg.create_task(resume())
            await asyncio.wait_for(session.wait_if_paused(), timeout=1.0)

        assert session.state == SessionState.RUNNING


class TestSessionState:
    @staticmethod
    def test_all_states_exist():
        expected = {
            SessionState.CREATING,
            SessionState.IDLE,
            SessionState.RUNNING,
            SessionState.PAUSED,
            SessionState.COMPLETED,
            SessionState.STOPPED,
            SessionState.FAILED,
            SessionState.WAITING_RETRY,
        }
        assert set(SessionState) == expected

    @staticmethod
    def test_waiting_retry_state_exists():
        """SessionState.WAITING_RETRY is the new state used during the 10 minute
        wait window between detecting a reviewer dead-loop and respawning the
        worker via --resume. See docs/design.md §11.6.
        """
        assert SessionState.WAITING_RETRY.value == "waiting_retry"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "reason,expected_reason",
    [
        (None, "user_stop"),
        ("auth_switch", "auth_switch"),
    ],
)
async def test_session_stop_records_reason(reason: str | None, expected_reason: str) -> None:
    session = Session(name="t", role="worker")
    if reason is None:
        await session.stop()
    else:
        await session.stop(reason=reason)
    assert session.state.value == "stopped"
    assert session.last_stop_reason == expected_reason


def test_event_type_has_rate_limit_event() -> None:
    """EventType.RATE_LIMIT exists and maps to 'rate_limit_event'."""
    from workflow_controller.session.events import EventType

    assert EventType.RATE_LIMIT.value == "rate_limit_event"


def test_from_cli_message_parses_rate_limit_event() -> None:
    """_cli_line_to_events returns a RATE_LIMIT with a normalized
    limit_signal (kind derived from status) + raw preserving rate_limit_info.
    """
    from workflow_controller.driver.claude.cli import _cli_line_to_events
    from workflow_controller.session.events import EventType

    line = (
        '{"type":"rate_limit_event","rate_limit_info":{"status":"allowed",'
        '"rateLimitType":"five_hour","resetsAt":1779301200,"utilization":0.76},'
        '"uuid":"evt-abc","session_id":"sdk-sid"}'
    )
    ev = _cli_line_to_events(line, session_id="ouro-sid", iteration=3)[0]
    assert ev is not None
    assert ev.event_type == EventType.RATE_LIMIT
    assert ev.session_id == "ouro-sid"
    assert ev.iteration == 3
    # normalized signal — the only field LimitDetector reads
    assert ev.data["limit_signal"]["kind"] == "allowed"
    assert ev.data["limit_signal"]["scope"] == "five_hour"
    # native payload preserved verbatim for observability
    assert ev.data["raw"]["status"] == "allowed"
    assert ev.data["raw"]["rateLimitType"] == "five_hour"
    assert ev.data["raw"]["resetsAt"] == 1779301200


def test_from_cli_message_rate_limit_event_missing_info_returns_empty_dict() -> None:
    """Defensive: rate_limit_event without rate_limit_info still parses, with
    an `unknown` kind (no status to derive from) and an empty raw payload.
    """
    from workflow_controller.driver.claude.cli import _cli_line_to_events
    from workflow_controller.session.events import EventType

    line = '{"type":"rate_limit_event","uuid":"x","session_id":"y"}'
    ev = _cli_line_to_events(line, session_id="ouro-sid", iteration=1)[0]
    assert ev is not None
    assert ev.event_type == EventType.RATE_LIMIT
    assert ev.data["limit_signal"]["kind"] == "unknown"
    assert ev.data["raw"] == {}


@pytest.mark.parametrize(
    ("requested", "stored", "native_id", "expected"),
    [
        ("claude_cli", "opencode", "ses-native", "opencode"),
        (None, "claude_cli", "cc-native", "claude_cli"),
        ("claude_code", None, "sdk-native", "claude_sdk"),
        ("claude_cli", None, None, "dsh"),
        (None, "opencode", None, "opencode"),
    ],
)
async def test_restored_driver_selection(monkeypatch, requested, stored, native_id, expected):
    """恢复已绑定、旧格式及无原生 ID 记录，核对创建驱动实际收到的 ID。"""
    from workflow_controller.driver.cli_base import CLIDriverBase
    from workflow_controller.session.events import Event, EventType

    session = Session(config=SessionConfig(name="worker", runtime=requested))
    session.native_session_id = native_id
    session.driver_id = stored
    row = SessionPool._roster_fields(session)
    if stored is None:
        row["config_json"] = session.config.model_dump_json()
    monkeypatch.setenv("WORKFLOW_CONTROLLER_DRIVER", "dsh")
    pool = SessionPool()
    assert pool._restore_session_from_entry(row)
    restored = pool.get(session.id)
    assert restored is not None
    assert restored.config.runtime == requested
    assert restored.driver_id == (expected if native_id or stored else None)
    await restored.resume()
    queries = []

    async def capture(driver, prompt, **kwargs):
        """记录实际驱动与它接收的原生 ID，跳过外部调用。"""
        queries.append((type(driver), driver._resume))
        yield Event.create(restored.id, 1, EventType.STEP_FINISH)

    monkeypatch.setattr(CLIDriverBase, "query", capture)
    async for _ in restored.query("offline"):
        pass
    assert restored.driver_id == expected
    assert queries == [(type(factory.create_driver(driver_id=expected)), native_id)]


@pytest.mark.parametrize(
    "fresh, native_id", [(False, "other"), (True, "other"), (True, "original")]
)
async def test_save_binding_rejects_direct_native_id_replacement(fresh, native_id):
    """禁止跳过旧路由释放，也不能在重新开始时静默丢弃传入的 ID。"""
    session = Session()
    session.native_session_id = "original"
    with pytest.raises(ValueError, match="native session ID"):
        await SessionPool().save_binding(session, "claude_sdk", native_id, fresh=fresh)
    assert session.native_session_id == "original"


async def test_rollback_failure_surfaces_after_cancellation():
    """取消后恢复旧记录失败时，应报告持久化错误。"""
    pool, session, router = SessionPool(), Session(), AsyncMock()
    session.driver_id = "opencode"
    session.native_session_id = "ses-old"
    router.store_session.side_effect = [None, OSError("restore failed")]
    pool.set_event_router(router)
    pool.set_affiliation_hook(
        None, release_native_route=AsyncMock(side_effect=asyncio.CancelledError)
    )
    with pytest.raises(RuntimeError, match="Failed to restore driver binding"):
        await pool.save_binding(session, "claude_sdk", None, fresh=True)
    assert (session.driver_id, session.native_session_id) == ("opencode", "ses-old")


async def test_cancelled_roster_write_finishes_before_rebinding():
    """普通写入收到连续取消仍须等已发出的旧快照写完，才能提交新绑定。"""
    started, proceed = asyncio.Event(), asyncio.Event()
    writes = []

    async def store(sid, **fields):
        """保留调用时的快照，控制首次写入的完成时间。"""
        if not started.is_set():
            started.set()
            await proceed.wait()
        writes.append(fields["native_session_id"])

    pool, session = SessionPool(), Session()
    pool.set_event_router(Mock(store_session=store))
    session.native_session_id = "old"
    write = asyncio.create_task(pool.persist(session))
    await asyncio.wait_for(started.wait(), 5)
    write.cancel()
    await asyncio.sleep(0)
    write.cancel()
    reset = asyncio.create_task(pool.save_binding(session, "claude_sdk", None, fresh=True))
    await asyncio.sleep(0)
    proceed.set()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(write, 5)
    await asyncio.wait_for(reset, 5)
    assert writes == ["old", None]
