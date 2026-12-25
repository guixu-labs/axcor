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

"""Side Chat REST 接口。"""

from typing import Annotated

from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request
from pydantic import BaseModel, ConfigDict, Field

from workflow_controller.api.btw_api import BtwError
from workflow_controller.api.http.routes.common import get_core_api


async def errors():
    """转换可预期的领域错误。"""
    try:
        yield
    except BtwError as exc:
        raise HTTPException(exc.status, str(exc)) from exc


router = APIRouter(dependencies=[Depends(errors)])
Owner = Annotated[str, Header(alias="X-Btw-Owner", min_length=32, max_length=128)]
Id = Annotated[str, Field(min_length=1, max_length=128)]


class Create(BaseModel):
    """创建不接受消息文本。"""

    model_config = ConfigDict(extra="forbid")
    request_id: Id
    run_id: Id | None = None


class Question(BaseModel):
    """每个问题带有独立的重放标识。"""

    model_config = ConfigDict(extra="forbid")
    turn_id: Id
    text: str = Field(min_length=1, max_length=16000)


@router.post("/sessions/{sid}/btw", status_code=201)
async def create(request: Request, sid: str, body: Create, owner: Owner):
    """固定当前可恢复的上下文。"""
    return await get_core_api(request).btw.create(owner, sid, body.request_id, body.run_id)


@router.get("/btw/{bid}")
async def view(request: Request, bid: str, owner: Owner, after: int = Query(0, ge=0)):
    """从指定游标读取侧会话。"""
    return get_core_api(request).btw.get(owner, bid).view(after)


@router.post("/btw/{bid}/turns", status_code=202)
async def ask(request: Request, bid: str, owner: Owner, body: Question):
    """提交一轮问答。"""
    return get_core_api(request).btw.ask(owner, bid, body.turn_id, body.text)


@router.post("/btw/{bid}/turns/{tid}/cancel")
async def cancel(request: Request, bid: str, tid: str, owner: Owner):
    """取消指定轮次。"""
    api = get_core_api(request).btw
    chat = api.get(owner, bid)
    await api.cancel(chat, tid)
    return chat.view()


@router.post("/btw/{bid}/heartbeat")
async def heartbeat(request: Request, bid: str, owner: Owner):
    """续租已打开的侧会话。"""
    return get_core_api(request).btw.heartbeat(owner, bid)


@router.delete("/btw/{bid}", status_code=204)
async def close(request: Request, bid: str, owner: Owner):
    """关闭标签并释放资源。"""
    await get_core_api(request).btw.close(owner, bid)
