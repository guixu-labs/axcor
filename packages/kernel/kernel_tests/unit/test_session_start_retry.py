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
from unittest.mock import AsyncMock

import pytest

from workflow_controller.session.session import Session


async def test_stop_all_waits_for_direct_session_stop_and_rejects_workflow_member(monkeypatch):
    """会话预检期间可重试的故障。"""


import sqlite3
from unittest.mock import Mock


@pytest.mark.parametrize(
    "failure", [sqlite3.OperationalError("database is locked"), ConnectionRefusedError()]
)
async def test_retry_before_activation_only(
    monkeypatch: pytest.MonkeyPatch, failure: Exception
) -> None:
    """数据库锁与连接瞬断仅重试准备动作。"""
    session = Mock()
    session.prepare_model_and_env.return_value = ("same", {})
    driver = Mock(prepare_execution=AsyncMock(side_effect=[failure, None]))
    sleep = AsyncMock()
    monkeypatch.setattr(asyncio, "sleep", sleep)
    await Session.prepare_execution(session, driver, None, Mock(cwd=None))
    assert driver.prepare_execution.await_count == 2
    sleep.assert_awaited_once()


@pytest.mark.parametrize(
    ("failure", "tries"),
    [
        (ValueError("configuration"), 1),
        (sqlite3.OperationalError("missing table"), 1),
        (ConnectionResetError(), 3),
        (asyncio.CancelledError(), 1),
    ],
)
async def test_preparation_propagates_permanent_errors_and_cancellation(
    monkeypatch: pytest.MonkeyPatch, failure: BaseException, tries: int
) -> None:
    """永久错误和取消直接退出，持续断网不无限等待。"""
    session = Mock()
    session.prepare_model_and_env.return_value = ("same", {})
    driver = Mock(prepare_execution=AsyncMock(side_effect=failure))
    monkeypatch.setattr(asyncio, "sleep", AsyncMock())
    with pytest.raises(type(failure)):
        await Session.prepare_execution(session, driver, None, Mock(cwd=None))
    assert driver.prepare_execution.await_count == tries
