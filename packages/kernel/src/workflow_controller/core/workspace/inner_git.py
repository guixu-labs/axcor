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

"""内层 git 的数据形态与引用命名。

内层 git 是工作区自己的仓。开启 ``traceback.workspace.inner_git: checkpointed``
后，它的状态随检查点进入外层私有仓：HEAD、全部引用与暂存区落成一个内层快照
提交，内层线（当前集成线头对应的内层快照）随集成前进、随回退回退。
本模块只承载快照 manifest 的编解码、状态比较与内层引用命名——纯数据，
不起 git 子进程；git 操作全部住 ``repository.py`` 与 ``integration.py``。
"""

from __future__ import annotations

__all__ = [
    "CONFLICT_FILES",
    "CONFLICT_INNER_GIT",
    "INNER_BASELINE_REF",
    "INNER_GIT_MANIFEST_VERSION",
    "INNER_LINE_REF",
    "INNER_PUBLISHED_REF",
    "INNER_SCOPE_PREFIX",
    "PUBLISH_FAILED",
    "PUBLISH_PENDING",
    "PUBLISH_PUBLISHED",
    "PUBLISH_SKIPPED",
    "InnerGitMode",
    "InnerGitState",
    "InnerHead",
    "InnerRef",
    "decode_manifest",
    "encode_manifest",
    "inner_scope_ref",
    "parse_for_each_ref",
]

import json
from dataclasses import dataclass
from enum import StrEnum
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Iterable

# 内层快照 manifest 的格式版本
INNER_GIT_MANIFEST_VERSION = 1

# 外层私有仓里内层 git 的引用命名空间
INNER_BASELINE_REF = "refs/inner-git/baseline"
INNER_LINE_REF = "refs/inner-git/line/head"
INNER_PUBLISHED_REF = "refs/inner-git/published"
INNER_SCOPE_PREFIX = "refs/inner-git/scopes/"

# 冲突种类：文件冲突，或并行写者都改了内层 git
CONFLICT_FILES = "files"
CONFLICT_INNER_GIT = "inner_git"

# 运行结束发布的状态
PUBLISH_PUBLISHED = "published"
PUBLISH_PENDING = "pending"
PUBLISH_FAILED = "failed"
PUBLISH_SKIPPED = "skipped"

# 比较内层状态、向用户仓发布时只看这几类引用
_STATE_REF_PREFIXES = ("refs/heads/", "refs/tags/")


class InnerGitMode(StrEnum):
    """内层 git 托管档位：关闭时节点是外层 worktree，开启后节点用工作区自己的仓。"""

    OFF = "off"
    CHECKPOINTED = "checkpointed"


@dataclass(frozen=True)
class InnerRef:
    """内层仓的一个引用：指向的对象，注释标签另带 peeled 对象。"""

    name: str
    object: str
    peeled: str | None = None

    @property
    def commit(self) -> str:
        """引用解析到的提交（或被直接引用的非提交对象）。"""
        return self.peeled or self.object


@dataclass(frozen=True)
class InnerHead:
    """内层仓的 HEAD：符号目标为空即分离，提交为空即未生。"""

    symref: str | None
    commit: str | None


@dataclass(frozen=True)
class InnerGitState:
    """内层仓在某一时刻的逻辑状态（manifest 的内存形态）。"""

    head: InnerHead
    refs: tuple[InnerRef, ...]

    @property
    def absent(self) -> bool:
        """工作区没有 git 仓：HEAD 未生、无符号目标、没有引用。"""
        return self.head.symref is None and self.head.commit is None and not self.refs

    @property
    def commits(self) -> tuple[str, ...]:
        """HEAD 与全部引用解析到的提交（去重）。"""
        return _unique((self.head.commit, *(ref.commit for ref in self.refs)))

    @property
    def objects(self) -> tuple[str, ...]:
        """HEAD 与全部引用指向的对象（含注释标签对象，去重）。"""
        return _unique((self.head.commit, *(ref.object for ref in self.refs)))

    @property
    def key(self) -> tuple[object, ...]:
        """HEAD 与分支、标签的指向：单写者规则比较的状态。"""
        return (
            self.head.symref,
            self.head.commit,
            tuple(
                (ref.name, ref.object)
                for ref in self.refs
                if ref.name.startswith(_STATE_REF_PREFIXES)
            ),
        )

    @property
    def publication_key(self) -> tuple[object, ...]:
        """HEAD 与全部引用的指向：发布前的用户仓漂移判定。"""
        return (self.head, tuple((ref.name, ref.object) for ref in self.refs))


def _unique(ids: Iterable[str | None]) -> tuple[str, ...]:
    """去掉空值并去重，保持首次出现的顺序。"""
    return tuple(dict.fromkeys(item for item in ids if item))


def inner_scope_ref(scope_key: str, epoch: int, tail: str) -> str:
    """作用域的内层快照引用：base（建区时据以恢复的快照）或 head（该代次最新的快照）；scope_key 须为已转义的作用域键。"""
    return f"{INNER_SCOPE_PREFIX}{scope_key}/{epoch}/{tail}"


def parse_for_each_ref(output: str) -> tuple[InnerRef, ...]:
    """解析 for-each-ref 的 NUL 分隔输出：引用名、对象、peeled 对象。"""
    refs: list[InnerRef] = []
    for record in output.split("\n"):
        if not record:
            continue
        name, obj, peeled = record.split("\x00")[:3]
        refs.append(InnerRef(name=name, object=obj, peeled=peeled or None))
    return tuple(refs)


def encode_manifest(state: InnerGitState) -> str:
    """内层状态 → manifest.json 文本。"""
    return json.dumps(
        {
            "version": INNER_GIT_MANIFEST_VERSION,
            "head": {"symref": state.head.symref, "commit": state.head.commit},
            "refs": [
                {"name": ref.name, "object": ref.object, "peeled": ref.peeled} for ref in state.refs
            ],
        },
        ensure_ascii=False,
        sort_keys=True,
        indent=1,
    )


def decode_manifest(text: str) -> InnerGitState:
    """manifest.json 文本 → 内层状态；版本不支持即拒绝。"""
    payload = json.loads(text)
    if payload.get("version") != INNER_GIT_MANIFEST_VERSION:
        raise ValueError(f"不支持的内层快照 manifest 版本：{payload.get('version')!r}")
    head = payload["head"]
    return InnerGitState(
        head=InnerHead(symref=head["symref"], commit=head["commit"]),
        refs=tuple(
            InnerRef(name=item["name"], object=item["object"], peeled=item.get("peeled"))
            for item in payload["refs"]
        ),
    )
