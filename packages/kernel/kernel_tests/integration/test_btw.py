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

"""Side Chat 的独立历史和 HTTP 接口。"""

import asyncio
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import httpx
import pytest
from fastapi import FastAPI

from workflow_controller.api.btw_api import BtwAPI, BtwError
from workflow_controller.api.http.routes.sessions_routes import router
from workflow_controller.driver import btw


@pytest.fixture
def source(tmp_path, monkeypatch):
    """准备一个完整边界和一条尚未完成的消息。"""
    config = dict(
        runtime="claude_cli",
        cwd=str(tmp_path),
        model="m",
        native_session_id="native",
        run_id="r",
        system_prompt="task",
        allowed_tools=None,
    )
    path = tmp_path / ".source"

    def reply(uid, text):
        """构造同一问题的两个分支。"""
        message = dict(content=text, stop_reason="end_turn")
        return dict(type="assistant", uuid=uid, parentUuid="q", message=message)

    rows = [
        dict(type="user", uuid="q", parentUuid=None, message=dict(content="original")),
        reply("old", "dropped"),
        reply("new", "answer"),
        dict(type="user", uuid="next", parentUuid="new", message=dict(content="pending")),
    ]
    path.write_text("".join(json.dumps(row) + "\n" for row in rows) + "{")
    session = Mock()
    session.btw_context.return_value = config
    session.locate_transcript_source.return_value = dict(
        ok=True, filePath=str(path), sessionId="native"
    )
    monkeypatch.setattr("workflow_controller.api.btw_api.shutil.which", lambda name: name)
    return session, path


async def test_side_chat_rest(source, monkeypatch):
    """创建、重放、追问、失败和取消均不向来源发送。"""
    session, path = source
    service = BtwAPI(session)
    app = FastAPI()
    app.state.api = SimpleNamespace(btw=service)
    app.include_router(router)
    invoke = AsyncMock(side_effect=["first", ValueError(), "second"])
    monkeypatch.setattr(btw, "invoke", invoke)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://test",
        headers={"X-Btw-Owner": "a" * 32},
    ) as client:
        url = "/sessions/s/btw"
        body = {"request_id": "req", "run_id": "r"}
        assert (await client.post(url, json={**body, "text": "no"})).status_code == 422
        assert (await client.post(url, json={**body, "run_id": "other"})).status_code == 404
        response, duplicate = await asyncio.gather(
            client.post(url, json=body), client.post(url, json=body)
        )
        assert response.status_code == 201
        bid = response.json()["btw_id"]
        assert duplicate.json()["btw_id"] == bid
        invoke.assert_not_called()
        base = "/btw/" + bid
        assert (await client.get(base, headers={"X-Btw-Owner": "b" * 32})).status_code == 404
        assert (await client.post(base + "/heartbeat")).is_success
        path.write_text("later")
        chat = service.chats[bid]
        for tid, status in (("one", "completed"), ("bad", "failed"), ("next", "completed")):
            payload = dict(turn_id=tid, text=tid + "-question")
            assert (await client.post(base + "/turns", json=payload)).status_code == 202
            if chat.task:
                await asyncio.wait([chat.task])
            replay = await client.post(base + "/turns", json=payload)
            assert replay.json()["events"][-1]["type"] == status
        assert (
            await client.post(base + "/turns", json={"turn_id": "one", "text": "changed"})
        ).status_code == 409
        assert invoke.await_count == 3
        prompt = invoke.await_args.args[1]
        assert all(x in prompt for x in ("original", "first", "next-question"))
        assert all(x not in prompt for x in ("dropped", "pending", "later", "bad-question"))
        assert len((await client.get(base + "?after=4")).json()["events"]) == 2
        monkeypatch.setattr(btw, "invoke", lambda *_: asyncio.Event().wait())
        await client.post(base + "/turns", json={"turn_id": "stop", "text": "wait"})
        assert (
            await client.post(base + "/turns", json={"turn_id": "busy", "text": "busy"})
        ).status_code == 409
        cancelled = await client.post(base + "/turns/stop/cancel")
        assert cancelled.json()["events"][-1]["type"] == "cancelled"
        assert len(chat.history()) == 2
        service.ask(chat.owner, bid, "last", "wait")
        await asyncio.gather(service.cancel(chat, "last"), service.close(chat.owner, bid))
        assert [e["type"] for e in chat.events if e["turn_id"] == "last"] == ["user", "cancelled"]
        assert (await client.delete(base)).status_code == 204
        assert (await client.post(url, json=body)).status_code == 410
        session.send_message.assert_not_called()
        await service.shutdown()


async def test_btw_revalidates_access(source, monkeypatch):
    """最小权限、来源切换和过期标签都不能回落到默认权限。"""
    session, _ = source
    config = session.btw_context.return_value
    config["allowed_tools"] = ["Read", "Bash"]
    service = BtwAPI(session)
    invoke = AsyncMock(return_value="ok")
    monkeypatch.setattr(btw, "invoke", invoke)
    try:
        created = await service.create("owner", "s", "one", "r")
        bid = created["btw_id"]
        chat = service.get("owner", bid)
        assert chat.source.access.tools == ("Read",)
        config["allowed_tools"].clear()
        service.ask("owner", bid, "t", "question")
        await asyncio.wait([chat.task])
        assert chat.events[-1]["type"] == "failed"
        invoke.assert_not_called()
        chat.expires = 0
        with pytest.raises(BtwError) as exc:
            service.heartbeat("owner", bid)
        assert exc.value.status == 410
    finally:
        await service.shutdown()
    assert not service.chats
