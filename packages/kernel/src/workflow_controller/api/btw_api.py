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

"""独立侧会话生命周期。"""

from __future__ import annotations

import asyncio
import shutil
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any

from workflow_controller.driver.btw import Access, Source, answer, capture

if TYPE_CHECKING:
    from workflow_controller.api.session_api import SessionAPI


class BtwError(Exception):
    """可安全返回给客户端的操作错误。"""

    def __init__(self, status: int, message: str):
        super().__init__(message)
        self.status = status


@dataclass
class Chat:
    """一个标签页的已提交历史和当前任务。"""

    owner: str
    sid: str
    request_id: str
    source: Source
    id: str = field(default_factory=lambda: uuid.uuid4().hex)
    events: list[dict[str, Any]] = field(default_factory=list)
    task: asyncio.Task[str] | None = None
    expires: float = field(default_factory=lambda: time.time() + 600)

    @property
    def active(self) -> str | None:
        """任务排空前，最后一条事件就是活动轮次的问题。"""
        return self.events[-1]["turn_id"] if self.task else None

    def history(self) -> list[dict[str, str]]:
        """只重放已有成功回答的问题。"""
        return [
            dict(question=self.events[i - 1]["text"], answer=event["text"])
            for i, event in enumerate(self.events)
            if event["type"] == "completed"
        ]

    def emit(self, turn_id: str, kind: str, text: str) -> None:
        """追加一条有序事件。"""
        self.events.append(dict(seq=len(self.events) + 1, turn_id=turn_id, type=kind, text=text))

    def finish(self, task: asyncio.Task[str]) -> None:
        """任务排空后统一写入终态，包括协程启动前就被取消的情况。"""
        turn_id = self.active
        assert turn_id and task is self.task
        self.task = None
        try:
            result = task.result()
            if task.cancelling():
                raise asyncio.CancelledError
        except asyncio.CancelledError:
            self.emit(turn_id, "cancelled", "已取消")
        except TimeoutError:
            self.emit(turn_id, "failed", "回答超时")
        except Exception:
            self.emit(turn_id, "failed", "回答失败，请检查 CLI 版本、模型和登录状态")
        else:
            self.emit(turn_id, "completed", result)

    def view(self, after: int = 0) -> dict[str, Any]:
        """只公开截止点和侧会话事件。"""
        return dict(
            btw_id=self.id,
            source_id=self.sid,
            model=self.source.model,
            cutoff=self.source.cutoff,
            state="running" if self.active else "ready",
            active=self.active,
            expires_at=self.expires,
            events=self.events[after:],
            cursor=len(self.events),
        )


class BtwAPI:
    """仅在同一事件循环发布或移除侧会话。"""

    def __init__(self, session: SessionAPI):
        self.session = session
        self.chats: dict[str, Chat] = {}
        self.closed: dict[tuple[str, str, str], float] = {}
        self.lock = asyncio.Lock()
        self.reaper: asyncio.Task[None] | None = None
        self.stopping = False

    def snapshot(self, sid: str, run_id: str | None) -> Source:
        """在工作线程中固定来源，避免阻塞事件循环。"""
        context = self.session.btw_context(sid)
        if not context or (run_id and context["run_id"] != run_id):
            raise BtwError(404, "来源会话不存在或归属已变化")
        runtime = context["runtime"]
        if (
            runtime not in ("claude_cli", "codex_cli")
            or context.get("cli_wrapper")
            or not shutil.which(runtime.removesuffix("_cli"))
        ):
            raise BtwError(422, "此运行时暂不支持 Side Chat")
        location = self.session.locate_transcript_source(sid)
        if not location.get("ok") or location["sessionId"] != context["native_session_id"]:
            raise BtwError(409, "暂无可恢复的转录，请等待完整回复")
        source = capture(context, Path(location["filePath"]))
        if self.session.btw_context(sid) != context:
            raise BtwError(409, "来源已变化，请重试")
        return source

    async def create(
        self, owner: str, sid: str, request_id: str, run_id: str | None
    ) -> dict[str, Any]:
        """同一创建请求只固定一次历史。"""
        async with self.lock:
            if self.stopping:
                raise BtwError(503, "服务正在关闭")
            key = (owner, sid, request_id)
            if key in self.closed:
                raise BtwError(410, "侧会话已释放")
            for chat in self.chats.values():
                if (chat.owner, chat.sid, chat.request_id) == key:
                    if run_id and chat.source.access.run_id != run_id:
                        raise BtwError(404, "来源归属不匹配")
                    return self.get(owner, chat.id).view()
            if len(self.chats) >= 16 or sum(c.owner == owner for c in self.chats.values()) >= 3:
                raise BtwError(429, "请先关闭其他侧会话")
            try:
                source = await asyncio.to_thread(self.snapshot, sid, run_id)
            except (ValueError, KeyError, TypeError, OSError, AttributeError) as exc:
                raise BtwError(409, "暂无完整回复，或来源配置、转录不可用") from exc
            if self.stopping:
                raise BtwError(503, "服务正在关闭")
            chat = Chat(owner, sid, request_id, source)
            self.chats[chat.id] = chat
            if self.reaper is None or self.reaper.done():
                self.reaper = asyncio.create_task(self.reap())
            return chat.view()

    def get(self, owner: str, bid: str) -> Chat:
        """隔离调用方并检查租期。"""
        chat = self.chats.get(bid)
        if not chat or chat.owner != owner:
            raise BtwError(404, "侧会话不存在")
        if chat.expires <= time.time():
            raise BtwError(410, "侧会话已过期")
        return chat

    def heartbeat(self, owner: str, bid: str) -> dict[str, float]:
        """续期活动标签。"""
        chat = self.get(owner, bid)
        chat.expires = time.time() + 600
        return {"expires_at": chat.expires}

    def ask(self, owner: str, bid: str, turn_id: str, text: str) -> dict[str, Any]:
        """先登记轮次，再调度查询。"""
        chat = self.get(owner, bid)
        for question in chat.events[::2]:
            if question["turn_id"] == turn_id:
                if question["text"] != text:
                    raise BtwError(409, "轮次 ID 已使用")
                return chat.view()
        if chat.active:
            raise BtwError(409, "已有问题正在回答")
        if not text.strip():
            raise BtwError(422, "问题不能为空")
        if len(chat.events) // 2 >= 100:
            raise BtwError(429, "已达到侧会话轮次上限")
        chat.emit(turn_id, "user", text)
        chat.task = asyncio.create_task(self.execute(chat, text))
        chat.task.add_done_callback(chat.finish)
        return chat.view()

    async def execute(self, chat: Chat, text: str) -> str:
        """执行前复核身份和权限。"""
        async with asyncio.timeout(300):
            current = await asyncio.to_thread(self.session.btw_context, chat.sid)
            if not current or Access.resolve(current) != chat.source.access:
                raise ValueError("来源已失效")
            return await answer(chat.source, chat.history(), text)

    async def cancel(self, chat: Chat, turn_id: str | None) -> None:
        """只取消指定轮次，等待进程退出和终态回调。"""
        task = chat.task
        if task and chat.active == turn_id:
            if not task.cancelling():
                task.cancel()
            await asyncio.wait([task])

    async def close(self, owner: str, bid: str) -> None:
        """回收进程和私有历史。"""
        chat = self.chats.get(bid)
        if chat and chat.owner == owner:
            chat.expires = 0
            await self.cancel(chat, chat.active)
            self.chats.pop(bid, None)
            self.closed[owner, chat.sid, chat.request_id] = time.time() + 600

    async def reap(self) -> None:
        """回收断线和来源已删除的标签。"""
        while self.chats or self.closed:
            await asyncio.sleep(30)
            self.closed = {k: v for k, v in self.closed.items() if v > time.time()}
            for chat in list(self.chats.values()):
                try:
                    expired = chat.expires <= time.time() or not await asyncio.to_thread(
                        self.session.transcript_context, chat.sid
                    )
                except (ValueError, OSError, TypeError):
                    expired = True
                if expired:
                    await self.close(chat.owner, chat.id)

    async def shutdown(self) -> None:
        """服务停止时排空所有侧会话。"""
        self.stopping = True
        if self.reaper:
            self.reaper.cancel()
            await asyncio.gather(self.reaper, return_exceptions=True)
        for chat in list(self.chats.values()):
            await self.close(chat.owner, chat.id)
