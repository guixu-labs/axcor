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

"""通用动作 / 通知协议类型：编排层与工作区核心之间的数据约定。

动作是编排层经宿主发给核心的请求，通知是核心回投编排层的结果；多步
动作一律携带操作号供幂等与崩溃恢复核对。本模块只定义数据形态，不接
运行时；恢复与检查点类动作的类型先于此能力落地，宿主接线随相应能
力开放。
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pathlib import Path

    from workflow_controller.core.workspace.integration import IntegrationConflict
    from workflow_controller.core.workspace.manifest import InheritBinding
    from workflow_controller.core.workspace.scope_tree import ScopeKind

__all__ = [
    "AbandonScope",
    "CheckpointRecorded",
    "IntegrateScope",
    "IntegrationLineRetracted",
    "PrepareScopeWorkspace",
    "RestoreCommitted",
    "RestoreScope",
    "ScopeAbandoned",
    "ScopeIntegrated",
    "ScopeIntegrationRejected",
    "ScopeRestored",
    "ScopeWorkspacePrepared",
    "ScopeWorkspaceSpec",
]


@dataclass(frozen=True)
class ScopeWorkspaceSpec:
    """建区请求的作用域规格：种类、属主、声明写路径与可选继承绑定。"""

    scope_kind: ScopeKind  # 作用域种类：主写者或子代理（根经初始化建立）
    owner_ref: str | None = None  # 属主引用：节点标识或会话标识
    inherit_from: InheritBinding | None = None  # 可选的继承绑定：自上游检查点继承产物
    claims: tuple[str, ...] = ()  # 声明的写路径 glob 清单，供出生期软预检


@dataclass(frozen=True)
class PrepareScopeWorkspace:
    """建区动作请求：在父作用域当前头建子工作区并登记入记录。

    workspace_dir 显式指定工作区落点（默认按作用域键转义落 workspaces/ 下）：
    单会话主写者用固定 ``root/`` 落点承载终态检出。
    """

    parent_scope_id: str  # 父作用域标识，在其闸门内自当前头建区
    scope_key: str  # 新作用域标识，转义后决定工作区分支名与目录名
    spec: ScopeWorkspaceSpec  # 作用域规格
    client_op_id: str  # 操作号：幂等与崩溃恢复核对
    workspace_dir: Path | None = None  # 显式工作区落点；缺省按作用域键转义落 workspaces/ 下


@dataclass(frozen=True)
class IntegrateScope:
    """集成动作请求：父闸门内串行集成，预检不过即拒绝。"""

    scope_id: str  # 待集成的作用域标识
    receipt: str | None  # 编排层出具的验收回执，核心不解读只随账留存
    client_op_id: str  # 操作号：幂等与崩溃恢复核对


@dataclass(frozen=True)
class RestoreScope:
    """恢复动作请求：把作用域文件态恢复到检查点，代次不符拒绝。"""

    scope_id: str  # 待恢复的作用域标识
    checkpoint_id: str  # 恢复到的检查点标识
    client_op_id: str  # 操作号：幂等与崩溃恢复核对
    expected_epoch: int  # 作用域预期代次，不符即拒绝


@dataclass(frozen=True)
class AbandonScope:
    """废弃动作请求：废弃作用域及后代工作区并各自换代。"""

    scope_id: str  # 待废弃的作用域标识
    expected_scope_epoch: int  # 作用域预期代次，不符即拒绝
    client_op_id: str  # 操作号：幂等与崩溃恢复核对


@dataclass(frozen=True)
class RestoreCommitted:
    """恢复落账确认：编排层失效计划已持久化，核心方可继续重建。"""

    scope_id: str  # 已恢复的作用域标识
    client_op_id: str  # 对应恢复操作的操作号


@dataclass(frozen=True)
class ScopeWorkspacePrepared:
    """建区完成通知：新作用域身份、代次、两个基线提交与工作区路径。"""

    scope_id: str  # 新作用域标识
    scope_epoch: int  # 作用域代次
    base_commit: str  # 工作区基线提交（含物化产物），文件恢复起点
    integration_base_commit: str  # 建区时的父集成头
    workspace_path: str  # 工作区目录路径


@dataclass(frozen=True)
class ScopeIntegrated:
    """集成成功通知：父线新头与写者进入父树的路径清单。"""

    scope_id: str  # 已集成的作用域标识
    parent_scope_id: str  # 集成进入的父作用域标识
    new_parent_head: str  # 集成后父线新头
    integrated_paths: tuple[str, ...]  # 写者进入父树的路径清单


@dataclass(frozen=True)
class ScopeIntegrationRejected:
    """集成拒绝通知：冲突 payload 含冲突路径与双方身份。"""

    scope_id: str  # 被拒的作用域标识
    parent_scope_id: str  # 目标父作用域标识
    conflict: IntegrationConflict  # 冲突详情：冲突路径与双方身份


@dataclass(frozen=True)
class ScopeRestored:
    """恢复完成通知：作用域新代次与当前根代次。"""

    scope_id: str  # 已恢复的作用域标识
    new_scope_epoch: int  # 恢复后的作用域代次
    root_epoch: int  # 恢复后作用域所属的根代次
    checkpoint_id: str = ""  # 恢复所用的检查点标识，可缺省
    abandoned_descendants: tuple[tuple[str, int], ...] = ()  # 随恢复废弃的后代及其新代次


@dataclass(frozen=True)
class ScopeAbandoned:
    """废弃完成通知：目标与一并废弃的后代各自新代次。"""

    scope_id: str  # 已废弃的目标作用域标识
    new_scope_epoch: int  # 目标作用域的新代次
    abandoned_descendants: tuple[tuple[str, int], ...]  # 一并废弃的后代及其新代次


@dataclass(frozen=True)
class IntegrationLineRetracted:
    """集成线回退完成通知：新线头、新根代次与失效/保留划分。

    target_commit 为回退点（线上有集成提交的各目标建区基线在首父链
    上的最早者，目标集全为空集成时即当前头）；invalidated 为失效作
    域及其新代次（全部撤回目标在列）；preserved 只列被重放的保留者
    （空集成与回退点之前已集成的保留者不在其中，也不在 invalidated
    内）；线不动时 new_root_head 即旧头、new_root_epoch 不变。
    """

    new_root_head: str  # 回退后的集成线头
    new_root_epoch: int  # 回退后的根代次
    target_commit: str  # 回退点提交
    invalidated: tuple[tuple[str, int], ...] = ()  # 失效作用域及其新代次
    preserved: tuple[str, ...] = ()  # 按原集成序换序重放的保留者


@dataclass(frozen=True)
class CheckpointRecorded:
    """检查点落账通知：生命周期点自动打点的回执。"""

    scope_id: str  # 打点的作用域标识
    checkpoint_id: str  # 新落的检查点标识
