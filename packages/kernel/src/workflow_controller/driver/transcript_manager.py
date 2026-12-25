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

"""根据一次会话绑定分发读取，执行驱动只在读取原生记录时加载。"""

from __future__ import annotations

from typing import TYPE_CHECKING

from workflow_controller.driver.factory import get_driver_class
from workflow_controller.driver.transcript import resolve_transcript_source

if TYPE_CHECKING:
    from workflow_controller.driver.transcript_types import RawInteraction, TranscriptContext


class TranscriptManager:
    """按读取时的会话绑定分发，不创建驱动实例。"""

    @staticmethod
    def read_session(ctx: TranscriptContext) -> list[RawInteraction]:
        """cpx 捕获沿用 Claude JSONL 格式，原生记录交给绑定的驱动。"""
        if ctx.cli_wrapper != "cpx":
            return get_driver_class(ctx.driver_id).read_session(ctx)

        from workflow_controller.driver.claude.jsonl import read_session

        path = ctx.source_path
        if path is None:
            source = resolve_transcript_source(
                ctx.native_session_id,
                runtime=ctx.driver_id,
                cwd=ctx.cwd,
                env=ctx.env,
                cli_wrapper="cpx",
            )
            assert source is not None  # 非空会话 ID 的 cpx 定位失败时直接抛出 ValueError。
            path = source.path
        if not path.is_file():
            raise FileNotFoundError(path)
        if path.suffix in {".gz", ".7z"}:
            raise NotImplementedError("Reading compressed cpx captures is not supported")
        return read_session(str(path), ctx.native_session_id)
