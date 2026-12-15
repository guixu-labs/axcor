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

"""场景套件的收尾：记录世界报告、打扫闸门进程、断言没有残留。"""

import logging

import pytest

from .harness import TracebackWorld

_LOGGER = logging.getLogger(__name__)


@pytest.fixture(autouse=True)
async def worlds_cleanup(caplog: pytest.LogCaptureFixture):
    """世界收尾：先记录世界报告（用例失败时显示），再结束全部闸门进程并断言没有残留。

    闸门进程独立成会话、不随 pytest 退出，所以必须按登记表逐个结束；残留用
    pytest.fail 报出而不是 assert，免得被缺口用例的 xfail(raises=...) 吞掉。
    """
    caplog.set_level(logging.INFO, logger=_LOGGER.name)
    TracebackWorld.open_case()
    yield
    for world in TracebackWorld.live():
        _LOGGER.info("%s", await world.report())
    leftovers = [proc for world in TracebackWorld.live() for proc in await world.close()]
    if leftovers:
        pytest.fail(f"用例结束后仍有闸门进程活着：{[proc.describe() for proc in leftovers]}")
