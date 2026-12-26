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

"""回滚操作状态机：未合并链、已合并链与批量链的受理、推进、回执落账与收尾。

回滚 op 只登记操作账并立即返回 operation_id，每一步由 decide 驱动、回执
接力。控制器经 RollbackHost 协议访问驱动的公有面（状态、拓扑、活动收尾、
事件与图状态），不触碰驱动的私有成员；失效计划与切片的数学在 scheduler。
"""

from __future__ import annotations

import logging
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Protocol

from workflow_controller.plugin.run_driver import AwaitSessions
from workflow_controller.plugin.workspace import (
    AbandonScope,
    RestoreCommitted,
    RetractIntegrationLine,
    RetractTarget,
)
from workflow_controller.plugins.graph.driver import scheduler

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping

    from workflow_controller.plugin.run_driver import RunAction
    from workflow_controller.plugin.workspace import (
        IntegrationLineRetracted,
        ScopeAbandoned,
        WorkspaceActionFailed,
        WorkspaceTreeConfig,
    )
    from workflow_controller.plugins.graph.driver.dag import DAG
    from workflow_controller.plugins.graph.driver.state import GraphState

logger = logging.getLogger(__name__)

# 回滚操作阶段：登记 → 废弃中（等 ScopeAbandoned）→ 重建中（等新工作区）→ 终态；
# 已合并链：登记 → 回退中（等 IntegrationLineRetracted）→ 重建中（等新工作区）；
# 批量链：登记 → 回退中 → 废弃中（逐目标回执落切片）→ 重建中
_OP_PENDING = "pending"
_OP_ABANDONING = "abandoning"
_OP_RETRACTING = "retracting"
_OP_REBUILDING = "rebuilding"
_OP_SUCCEEDED = "succeeded"
_OP_FAILED = "failed"

# 操作类型：未合并单目标链 / 已合并单目标链 / 批量多目标链
_KIND_UNMERGED = "rollback_node"
_KIND_INTEGRATED = "rollback_integrated"
_KIND_BATCH = "rollback_nodes"
_SINGLE_CHAIN_KINDS = (_KIND_UNMERGED, _KIND_INTEGRATED)
_CHAIN_KINDS = (*_SINGLE_CHAIN_KINDS, _KIND_BATCH)
# 会发集成线回退动作的两类链（恢复时回退中相位退回登记态）
_RETRACTING_KINDS = (_KIND_INTEGRATED, _KIND_BATCH)

# 链结束态：终态操作不再发新动作、不再改写相位
_TERMINAL_PHASES = (_OP_FAILED, _OP_SUCCEEDED)

# 批量链动作的 context 前缀（与单目标链 node= 前缀互斥，回执互不误路由）
_BATCH_CTX_PREFIX = "batch="

# 显式检查点与当前代次 scope_start 行不符时的拒绝文案（已合并单目标链 / 批量链）
_INTEGRATED_CHECKPOINT_REJECT = "已合并回滚目标须为当前代次的 scope_start 检查点"
_BATCH_CHECKPOINT_REJECT = "批量目标检查点须为节点当前代次的 scope_start 行"


class RollbackHost(Protocol):
    """回滚控制器所需的驱动公有面（由 GraphDriver 实现，控制器不触碰驱动私有成员）。"""

    @property
    def state(self) -> GraphState:
        """节点状态机与回滚操作账。"""
        ...

    @property
    def dag(self) -> DAG:
        """当前工作流拓扑。"""
        ...

    @property
    def workspace_config(self) -> WorkspaceTreeConfig | None:
        """工作区隔离配置；未开启为 None。"""
        ...

    @property
    def maintenance_paused(self) -> bool:
        """处于暂停维护期（已暂停且无待处理的恢复）：不调度、不建工作区。"""
        ...

    def has_node(self, node_id: str) -> bool:
        """节点是否在当前拓扑。"""
        ...

    def next_workspace_seq(self) -> int:
        """取下一个建区序号（驱动生命周期内单调递增，动作号与作用域键不重号）。"""
        ...

    def reset_node_activity(
        self, node_id: str, actions: list[RunAction], *, process_exited: bool = False
    ) -> None:
        """回滚重置节点的旧活动收尾：出表、撤定时器、作废未回执建区、结束在跑进程。"""
        ...

    def workspace_pending_nodes(self) -> frozenset[str]:
        """建区回执未到的节点。"""
        ...

    def emit_graph_event(self, actions: list[RunAction], event_name: str, **extra: Any) -> None:
        """图事件动作 + 投影变更信号。"""
        ...

    def set_graph_status(self, actions: list[RunAction], status: str) -> None:
        """graph 状态有变才写 + graph_{status} 事件。"""
        ...


# ── 操作账记录与对外视图 ──────────────────────────────────────


def _now() -> str:
    """操作记录时间戳（ISO-8601，带时区）。"""
    return datetime.now(tz=UTC).isoformat()


def _receipt_view(record: Mapping[str, Any]) -> dict[str, Any]:
    """回执可核对字段（三类节点回滚链共用）：实际重置集、被丢弃的旧子图、逐目标还原方式。"""
    discarded = {gen: list(ids) for gen, ids in sorted((record.get("discarded") or {}).items())}
    return {
        "reset": sorted(record.get("reset") or record.get("covered") or []),
        "discarded": discarded,
        "restored": {
            node: dict(entry) for node, entry in sorted((record.get("restored") or {}).items())
        },
        "line_retracted_to": record.get("line_retracted_to") or None,
        "preserved": list(record.get("preserved") or []),
        "rebuild": record.get("rebuild") or None,
    }


def _operation_common(record: Mapping[str, Any]) -> dict[str, Any]:
    """操作记录的公共对外字段（三类链共用的相位、回执与时间面）。"""
    return {
        "phase": record.get("phase", ""),
        "error": record.get("error") or None,
        "new_gen": int(record.get("new_gen", 0) or 0),
        "new_root_epoch": int(record.get("new_root_epoch", 0) or 0),
        "terminal_finalized": dict(record.get("terminal_finalized") or {}),
        "reason": record.get("reason", ""),
        "created_at": record.get("created_at"),
        "updated_at": record.get("updated_at"),
        **_receipt_view(record),
    }


def _batch_operation_view(record: Mapping[str, Any]) -> dict[str, Any]:
    """批量回滚操作记录的对外形状（targets 为归并后目标集，附回执可核对字段）。"""
    targets = record.get("targets") or []
    first_target = targets[0] if targets else {}
    identity = {
        "operation_id": record["operation_id"],
        "client_op_id": record["client_op_id"],
        "kind": _KIND_BATCH,
        "node_id": str(first_target.get("node_id", "")),
        "scope_id": str(first_target.get("scope_id", "")),
        "checkpoint_id": first_target.get("checkpoint_id") or None,
        "targets": [str(t.get("node_id")) for t in targets],
        "merged_from": dict(record.get("merged_from") or {}),
    }
    return {**identity, **_operation_common(record)}


def _operation_view(record: Mapping[str, Any]) -> dict[str, Any]:
    """操作记录的对外形状（受理应答与状态查询共用），附回执可核对字段。"""
    if record.get("kind") == _KIND_BATCH:
        return _batch_operation_view(record)
    identity = {
        "operation_id": record["operation_id"],
        "client_op_id": record["client_op_id"],
        "kind": record.get("kind", ""),
        "node_id": record.get("node_id", ""),
        "scope_id": record.get("scope_id", ""),
        "checkpoint_id": record.get("checkpoint_id") or None,
    }
    return {**identity, **_operation_common(record)}


# ── 在册性核验与记录构造 ──────────────────────────────────────


def _require_mapping(state: GraphState, node_id: str) -> tuple[str, int, str]:
    """目标须有在册作用域映射（有效检查点）。"""
    mapping = state.node_workspace(node_id)
    if mapping is None:
        raise ValueError(f"目标无有效检查点（节点无在册作用域）：{node_id}")
    return mapping


def _require_scope(mapping: tuple[str, int, str], scope_id: str, expected_epoch: Any) -> None:
    """在册性核验：显式 scope_id 须与当前作用域一致，expected_epoch 须为当前代次（整数）。"""
    if scope_id and scope_id != mapping[0]:
        raise ValueError(f"scope_id 与当前作用域不符：{mapping[0]}")
    if not isinstance(expected_epoch, int) or isinstance(expected_epoch, bool):
        raise ValueError("expected_epoch 需为整数")
    if expected_epoch != mapping[1]:
        raise ValueError(f"expected_epoch 不匹配：当前作用域代次 {mapping[1]}")


def _require_scope_start(mapping: tuple[str, int, str], checkpoint_id: str, reject: str) -> str:
    """检查点形态核验：显式给出的须为当前代次的 scope_start 行；返回生效的检查点 id。"""
    current_checkpoint = f"{mapping[0]}:scope_start:e{mapping[1]}"
    if checkpoint_id and checkpoint_id != current_checkpoint:
        raise ValueError(f"{reject}（{current_checkpoint}）：{checkpoint_id}")
    return current_checkpoint


def _new_operation(
    *,
    client_op_id: str,
    kind: str,
    node_id: str,
    mapping: tuple[str, int, str],
    checkpoint_id: str,
    expected_gen: int,
    reason: str,
    expected_root_epoch: int | None = None,
) -> dict[str, Any]:
    """新建登记态的单目标链操作记录（已合并链另记旧根代次）。"""
    now = _now()
    record: dict[str, Any] = {
        "operation_id": client_op_id,
        "client_op_id": client_op_id,
        "kind": kind,
        "node_id": node_id,
        "scope_id": mapping[0],
        "scope_epoch": mapping[1],
        "checkpoint_id": checkpoint_id,
        "expected_gen": expected_gen,
        "reason": reason,
        "phase": _OP_PENDING,
        "error": "",
        "new_gen": 0,
        "terminal_finalized": {},
        "created_at": now,
        "updated_at": now,
    }
    if expected_root_epoch is not None:
        record["expected_root_epoch"] = expected_root_epoch
        record["new_root_epoch"] = 0
    return record


def _request_root_epoch(raw: Any) -> int:
    """请求携带的旧根代次：缺省记 0（无已合并目标时生效），给出则须为整数。"""
    if raw is None:
        return 0
    if not isinstance(raw, int) or isinstance(raw, bool):
        raise ValueError("expected_root_epoch 需为整数")
    return raw


def _batch_root_epoch(validated: list[dict[str, Any]], requested: int) -> int:
    """生效的旧根代次：含已合并目标时须携带合法值（≥ 1），否则记 0（无集成线回退）。"""
    if not any(t["merged"] for t in validated):
        return 0
    if requested < 1:
        raise ValueError("含已合并目标须携带合法 expected_root_epoch（整数 ≥ 1）")
    return requested


def _containing_target(
    target: Mapping[str, Any], unmerged: list[dict[str, Any]], dag: DAG
) -> str | None:
    """目标所属的未合并祖先目标 id（目标落在其 DAG 后代闭包内）；无则 None。"""
    for candidate in unmerged:
        candidate_id = candidate["node_id"]
        if candidate_id != target["node_id"] and str(target["node_id"]) in dag.descendants(
            candidate_id
        ):
            return candidate_id
    return None


def _merge_batch_targets(
    validated: list[dict[str, Any]], dag: DAG
) -> tuple[list[dict[str, Any]], dict[str, str]]:
    """DAG 包含归并：后代目标并入祖先，已合并后代并入未合并祖先改判未合并。

    被归并目标退出显式目标集（其重置由定位点切片覆盖、物理清理由重排
    起步欠账清理收敛）；归并只认包含关系，reset 集相交但互不包含的
    兄弟目标合法共存，失效集由切片并集承担。跨桶归并改判未合并编排
    语义：集成成果保留、随定位点新 attempt 重跑。
    """
    unmerged = [t for t in validated if not t["merged"]]
    merged_from: dict[str, str] = {}
    kept: list[dict[str, Any]] = []
    for target in validated:
        anchor = _containing_target(target, unmerged, dag)
        if anchor:
            merged_from[str(target["node_id"])] = anchor
        else:
            kept.append(target)
    # 保持原始请求顺序（视图呈现与链内动作号下标稳定）
    order = {t["node_id"]: idx for idx, t in enumerate(validated)}
    kept.sort(key=lambda t: order[t["node_id"]])
    return kept, merged_from


def _merged_restores(
    validated: list[dict[str, Any]], merged_from: Mapping[str, str]
) -> dict[str, dict[str, Any]]:
    """被归并目标的还原方式初值：归并前已合并的保留在集成线，未合并的在集成头上重建。"""
    passed = {t["node_id"] for t in validated if t["merged"]}
    return {
        node_id: {"mode": "kept_on_line" if node_id in passed else "rebuild_on_head", "to": None}
        for node_id in merged_from
    }


def _batch_ledger(now: str, restored: dict[str, dict[str, Any]]) -> dict[str, Any]:
    """批量操作的回执字段初值与执行簿记（随驱动快照持久化，恢复后不重复落账）。"""
    return {
        "reset": [],
        "discarded": {},
        "restored": restored,
        "line_retracted_to": None,
        "preserved": [],
        "retract_op_id": "",
        "lineage_done": False,
        "preallocated_gen": 0,
        "abandon_op_ids": {},
        "absorbed": [],
        "slices": {},
        "covered": [],
        "terminal_finalized": {},
        "created_at": now,
        "updated_at": now,
    }


def _batch_record(
    client_op_id: str,
    kept_targets: list[dict[str, Any]],
    merged_from: dict[str, str],
    request: dict[str, Any],
    root_epoch: int,
    reason: str,
    restored: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    """新建登记态的批量链操作记录：含幂等比较用的原始请求与执行簿记。"""
    head = {
        "operation_id": client_op_id,
        "client_op_id": client_op_id,
        "kind": _KIND_BATCH,
        "targets": kept_targets,
        "request": request,
        "merged_from": merged_from,
        "expected_root_epoch": root_epoch,
        "reason": reason,
        "phase": _OP_PENDING,
        "error": "",
        "new_gen": 0,
        "new_root_epoch": 0,
    }
    return {**head, **_batch_ledger(_now(), restored)}


# ── 回执核对与失败认领 ────────────────────────────────────────


def _batch_target(record: Mapping[str, Any], node_id: str) -> dict[str, Any] | None:
    """批量链记录里指定节点的显式目标项。"""
    for target in record.get("targets") or []:
        if str(target.get("node_id")) == node_id:
            return target
    return None


def _batch_target_accounted(record: Mapping[str, Any], target: Mapping[str, Any]) -> bool:
    """目标账已落：已合并目标看谱系失效，未合并目标看切片或回退吸收。"""
    if target.get("merged"):
        return bool(record.get("lineage_done"))
    node_id = str(target.get("node_id"))
    return node_id in (record.get("slices") or {}) or node_id in (record.get("absorbed") or [])


def _unaccounted_targets(record: Mapping[str, Any]) -> set[str]:
    """批量链里尚未落账的显式未合并目标。"""
    targets = record.get("targets") or []
    return {
        str(t.get("node_id"))
        for t in targets
        if not t.get("merged") and not _batch_target_accounted(record, t)
    }


def _batch_request_conflicts(
    stored: Mapping[str, Any],
    request_targets: list[dict[str, Any]],
    request_root_epoch: int,
) -> bool:
    """幂等重放的参数比较：按原始请求逐字段比对，不做归并后比较。"""
    stored_targets = stored.get("targets") or []
    if len(stored_targets) != len(request_targets):
        return True
    for stored_entry, entry in zip(stored_targets, request_targets, strict=False):
        if any(
            stored_entry.get(key) != entry.get(key)
            for key in ("node_id", "scope_id", "checkpoint_id", "expected_epoch")
        ):
            return True
    return int(stored.get("expected_root_epoch") or 0) != request_root_epoch


def _batch_retract_targets(record: Mapping[str, Any]) -> tuple[RetractTarget, ...]:
    """批量链回退动作的目标集：已合并目标各自的当前作用域 scope_start 检查点。"""
    targets: list[RetractTarget] = []
    for target in record.get("targets") or []:
        if target.get("merged"):
            targets.append(
                RetractTarget(
                    scope_id=str(target["scope_id"]),
                    checkpoint_id=str(target.get("checkpoint_id") or ""),
                )
            )
    return tuple(targets)


def _ledger_targets(record: Mapping[str, Any]) -> list[tuple[str, int]]:
    """谱系失效的记账目标：已合并目标与被吸收的显式未合并目标（回滚边与预算按各显式目标分别记）。"""
    return [
        (str(t["node_id"]), int(t.get("expected_gen") or 0))
        for t in record.get("targets") or []
        if t.get("merged") or str(t.get("node_id")) in (record.get("absorbed") or [])
    ]


def _target_drift(target: Mapping[str, Any], state: GraphState) -> str | None:
    """目标已不在登记时的作用域映射/代次（重试或其他回滚先行）时返回失败原因。"""
    node_id = str(target["node_id"])
    mapping = state.node_workspace(node_id)
    if (
        mapping is None
        or mapping[0] != target.get("scope_id")
        or mapping[1] != target.get("scope_epoch")
    ):
        return "目标作用域映射已变化（重试或其他回滚先行）"
    if state.gen(node_id) != target.get("expected_gen"):
        return "目标节点代次已变化（其他回滚先行）"
    return None


def _root_epoch_accepted(record: Mapping[str, Any], note: IntegrationLineRetracted) -> bool:
    """回执根代次核验：线未动的回退（目标集全为空集成）不推进根代次，回执为旧值或旧值 +1。"""
    expected = int(record.get("expected_root_epoch") or 0)
    return note.new_root_epoch in (expected, expected + 1)


def _invalidated_scopes(note: IntegrationLineRetracted) -> set[str]:
    """回退回执失效清单里的作用域标识。"""
    return {scope_id for scope_id, _epoch in note.invalidated}


def _retract_failure(
    record: Mapping[str, Any], note: WorkspaceActionFailed, phase: str | None
) -> str | None:
    """回退动作失败认领：记录处于回退中且失败回执的动作号与链内回退动作号一致。"""
    retracting = phase == _OP_RETRACTING and note.action == "RetractIntegrationLine"
    if retracting and note.client_op_id == record.get("retract_op_id"):
        return f"集成线回退失败: {note.error}"
    return None


def _replayed_operation(
    existing: dict[str, Any],
    client_op_id: str,
    node_id: str,
    checkpoint_id: str,
) -> dict[str, Any]:
    """幂等重放：同键须绑定同一目标与检查点，否则按冲突拒绝。"""
    stored_checkpoint = existing.get("checkpoint_id") or ""
    if existing.get("node_id") != node_id or (checkpoint_id and checkpoint_id != stored_checkpoint):
        raise ValueError(
            f"client_op_id 冲突：{client_op_id} 已绑定 {existing.get('node_id')} 的回滚请求"
        )
    return _operation_view(existing)


def _replayed_batch_operation(
    existing: dict[str, Any],
    client_op_id: str,
    request_targets: list[dict[str, Any]],
    request_root_epoch: int,
) -> dict[str, Any]:
    """批量幂等重放：同键须同为批量请求且原始参数一致，否则按冲突拒绝。"""
    if existing.get("kind") != _KIND_BATCH:
        raise ValueError(f"client_op_id 冲突：{client_op_id} 已绑定其他回滚请求")
    stored = existing.get("request") or {}
    if _batch_request_conflicts(stored, request_targets, request_root_epoch):
        raise ValueError(f"client_op_id 冲突：{client_op_id} 已绑定不同参数的批量回滚请求")
    return _operation_view(existing)


def _abandon_target_node(record: Mapping[str, Any], client_op_id: str) -> str:
    """链内废弃动作号对应的节点。"""
    for node_id, op_id in (record.get("abandon_op_ids") or {}).items():
        if op_id == client_op_id:
            return str(node_id)
    return ""


def _batch_action_failure(
    record: dict[str, Any], note: WorkspaceActionFailed, node_id: str
) -> str | None:
    """批量链的动作失败认领：废弃按链内动作号、回退按动作号、重建建区按目标节点核对。"""
    phase = record.get("phase")
    abandon_ids = (record.get("abandon_op_ids") or {}).values()
    if (
        note.action == "AbandonScope"
        and phase not in _TERMINAL_PHASES
        and note.client_op_id in abandon_ids
    ):
        target_node = _abandon_target_node(record, note.client_op_id)
        return f"废弃动作失败（{target_node}）: {note.error}"
    failure = _retract_failure(record, note, phase)
    if failure is not None:
        return failure
    targets = {str(t.get("node_id")) for t in record.get("targets") or []}
    rebuilding_prepare = phase == _OP_REBUILDING and note.action == "PrepareScopeWorkspace"
    if rebuilding_prepare and node_id and node_id in targets:
        return f"重建工作区失败: {note.error}"
    return None


def _single_action_failure(
    record: dict[str, Any], note: WorkspaceActionFailed, node_id: str
) -> str | None:
    """单目标链的动作失败认领：废弃按链内动作号、回退按动作号、重建建区按目标节点核对。"""
    phase = record.get("phase")
    if phase == _OP_RETRACTING and record.get("kind") == _KIND_INTEGRATED:
        return _retract_failure(record, note, phase)
    unmerged_abandoning = phase == _OP_ABANDONING and record.get("kind") == _KIND_UNMERGED
    if (
        unmerged_abandoning
        and note.action == "AbandonScope"
        and note.client_op_id == record.get("abandon_op_id")
    ):
        return f"废弃动作失败: {note.error}"
    rebuilding_prepare = phase == _OP_REBUILDING and note.action == "PrepareScopeWorkspace"
    if rebuilding_prepare and record.get("node_id") == node_id:
        return f"重建工作区失败: {note.error}"
    return None


def _record_restore(
    record: dict[str, Any],
    plan: scheduler.RollbackPlan,
    restored: dict[str, Any],
    **extra: Any,
) -> None:
    """回执字段回写操作记录：新代、实际重置集、被丢弃子图与还原方式。"""
    record["new_gen"] = plan.new_gen
    record["reset"] = sorted(plan.reset_nodes)
    record["discarded"] = {**plan.discard_subgraphs}
    record["restored"] = restored
    record.update(extra)


def _pending_reset(row: Mapping[str, Any]) -> bool:
    """恢复只接受尚未开始执行、没有新会话的节点。"""
    return row.get("status") == "pending" and not any(
        row.get(key)
        for key in ("attempts", "started_at", "workflow_controller_session_id", "verify_session_id")
    )


def _archived_workspace_mismatch(
    nodes: Mapping[str, Any],
    previous: Mapping[str, Any],
    reset: set[str],
    note: IntegrationLineRetracted | None,
) -> str | None:
    """逐项核对归档工作区、当前映射与回执失效清单，允许中断前已清空部分映射。"""
    expected = set()
    for node_id in reset:
        archived = previous.get(node_id, {})
        scope, epoch = archived.get("workspace_scope_id"), archived.get("workspace_scope_epoch")
        if not scope or not isinstance(epoch, int) or epoch < 1:
            return f"归档工作区记录不完整：{node_id}"
        current = nodes.get(node_id, {})
        mapping = current.get("workspace_scope_id"), current.get("workspace_scope_epoch", 0)
        if mapping not in ((None, 0), (scope, epoch)):
            return f"当前映射与归档工作区不一致：{node_id}"
        expected.add((scope, epoch + 1))
    if len(expected) != len(reset):
        return "归档工作区标识重复"
    if note is not None and (
        len(note.invalidated) != len(reset) or set(note.invalidated) != expected
    ):
        return "回执失效清单与归档工作区不一致"
    return None


class GraphRollbackController:
    """回滚操作状态机：受理登记、推进发动作、回执落账、恢复降相与重建收尾。"""

    def __init__(self, host: RollbackHost) -> None:
        self._host = host

    # ── 受理与查询 ──────────────────────────────────────────────

    def rollback_node(self, args: Mapping[str, Any]) -> dict[str, Any]:
        """回滚 op 受理：只登记操作账并立即返回 operation_id，不做任何 I/O。

        幂等键为 client_op_id：重复请求返回原 operation_id 与当前状态；
        同键不同目标/检查点返回冲突错误。traceback 未开启、目标无在册
        作用域（无有效检查点）、expected_epoch 或 scope_id 不符均明确
        拒绝；目标已集成（passed）走已合并回滚链（集成线回退，须另携
        带旧根代次 expected_root_epoch）。
        """
        if self._host.workspace_config is None:
            raise ValueError("traceback workspace 未开启，拒绝文件回滚")
        client_op_id = str(args.get("client_op_id") or "")
        node_id = str(args.get("node_id") or "")
        checkpoint_id = str(args.get("checkpoint_id") or "")
        if not client_op_id:
            raise ValueError("client_op_id 不能为空")
        if not self._host.has_node(node_id):
            raise ValueError(f"节点不存在：{node_id}")
        # 幂等重放先于一切在册性校验：链完成后目标已换映射/代次，仍须返回原记录
        existing = self._host.state.operation_by_client(client_op_id)
        if existing is not None:
            return _replayed_operation(existing, client_op_id, node_id, checkpoint_id)
        if self._host.state.status(node_id) == "passed":
            return self._register_integrated(client_op_id, node_id, checkpoint_id, args)
        return self._register_unmerged(client_op_id, node_id, checkpoint_id, args)

    def rollback_nodes(self, args: Mapping[str, Any]) -> dict[str, Any]:
        """批量回滚 op 受理：全量校验 + DAG 包含归并后登记操作账，零 I/O。

        幂等键为 client_op_id：同键重放返回原操作记录与当前状态（重放
        检查先于一切在册性校验），同键携带不同目标集或参数按原始请求比
        较返回冲突。任一目标不合格（存在性/映射/代次/检查点形态/缺根代
        次）整体拒绝零改动；归并只处理 DAG 包含（谱系吸收由回退回执的
        实际失效清单补记）。
        """
        if self._host.workspace_config is None:
            raise ValueError("traceback workspace 未开启，拒绝文件回滚")
        client_op_id = str(args.get("client_op_id") or "")
        if not client_op_id:
            raise ValueError("client_op_id 不能为空")
        request_targets = self._parse_batch_targets(args.get("targets"))
        request_root_epoch = _request_root_epoch(args.get("expected_root_epoch"))
        # 幂等重放先于一切在册性校验：链完成后目标已换映射/代次，仍须返回原记录
        existing = self._host.state.operation_by_client(client_op_id)
        if existing is not None:
            return _replayed_batch_operation(
                existing, client_op_id, request_targets, request_root_epoch
            )
        record = self._new_batch_record(client_op_id, request_targets, request_root_epoch, args)
        self._host.state.upsert_operation(record)
        logger.info(
            "rollback_nodes op %s registered for %s targets (%s merged into others)",
            client_op_id,
            len(record["targets"]),
            len(record["merged_from"]),
        )
        return _operation_view(record)

    def operation_status(self, operation_id: str) -> dict[str, Any]:
        """操作状态查询（经 get_operation op）；不存在显式报错。"""
        record = self._host.state.operation(operation_id)
        if record is None:
            raise LookupError(f"操作不存在：{operation_id}")
        return _operation_view(record)

    def reload_receipt(self, operation_id: str) -> dict[str, Any]:
        """换装使用本 Run 的回滚回执，等待其他回滚落账后再受理。

        不要求回执是「当前代」：顺序回滚（分多次请求回滚不同节点）是正常操作，
        旧回执仍可作为其 reset 节点的删点凭据；只要求该回滚成功、且所有回滚操作
        均已终态。
        """
        try:
            receipt = self.operation_status(operation_id)
        except LookupError as e:
            raise ValueError(f"回滚操作不存在：{operation_id}") from e
        if receipt["phase"] != _OP_SUCCEEDED:
            raise ValueError(f"回滚操作尚无成功回执：{operation_id}")
        if not receipt["new_gen"]:
            raise ValueError(f"该回滚未重置任何节点，不能作为删点凭据：{operation_id}")
        state = self._host.state
        if any(op["phase"] not in _TERMINAL_PHASES for op in state.operations().values()):
            raise ValueError("还有回滚操作未完成，请等待后再重载定义")
        return receipt

    def claimed_nodes(self) -> set[str]:
        """进行中的回滚链尚未落账的显式未合并目标：其作用域由链废弃，调度不得抢跑。

        链的回退/废弃动作进行中时目标若被调度，重试路径的欠账清理会抢先废
        弃同一作用域，链自己的废弃按代次失败；目标须等切片落账（映射已
        清、状态 pending）后再由常规调度起步。
        """
        claimed: set[str] = set()
        for record in self._host.state.operations().values():
            phase = record.get("phase")
            if record.get("kind") == _KIND_UNMERGED and phase == _OP_ABANDONING:
                claimed.add(str(record.get("node_id")))
            elif record.get("kind") == _KIND_BATCH and phase in (_OP_RETRACTING, _OP_ABANDONING):
                claimed.update(_unaccounted_targets(record))
        return claimed

    # ── 推进、恢复降相与轮末收尾 ────────────────────────────────

    def advance(self, actions: list[RunAction]) -> None:
        """推进回滚操作链：登记态请求经在册性核验后发出废弃/回退动作。

        映射或代次已被他者改变（重试清欠账、并发回滚）时操作置失败，
        不静默吞。已合并链在登记态发集成线回退动作。重建相收尾统一
        走轮末的 `complete_rebuilding`。
        """
        for record in self._host.state.operations().values():
            if record.get("phase") != _OP_PENDING:
                continue
            kind = record.get("kind")
            if kind == _KIND_BATCH:
                self._advance_batch(record, actions)
            elif kind == _KIND_UNMERGED:
                self._advance_unmerged(record, actions)
            elif kind == _KIND_INTEGRATED:
                self._advance_integrated(record, actions)

    def demote_for_recovery(self) -> None:
        """恢复时把进行中相位退回登记态，按稳定操作号重发（命中核心侧的幂等面）。

        回退中（已合并链与批量链）：核心侧已收尾则返回原结果，未生效则
        照常执行；废弃中：崩溃窗内废弃是否已执行未知，已换代则显式失败
        收尾，未执行则照常完成。
        """
        for record in self._host.state.operations().values():
            demotable = record.get("phase") == _OP_ABANDONING or (
                record.get("phase") == _OP_RETRACTING and record.get("kind") in _RETRACTING_KINDS
            )
            if demotable:
                self._switch_phase(record, _OP_PENDING)

    def complete_paused(self) -> None:
        """暂停期把已落账、仍在等新工作区的节点回滚链按落账完成结束。"""
        for record in self._host.state.operations().values():
            rebuilding = (
                record.get("phase") == _OP_REBUILDING and record.get("kind") in _CHAIN_KINDS
            )
            if rebuilding:
                record["rebuild"] = "deferred"
                self._settle(record)

    def complete_rebuilding(self) -> None:
        """轮末重建收尾：各回滚链按「新工作区就绪 ∨ 编排终态化」边界完成。"""
        for record in self._host.state.operations().values():
            if record.get("phase") != _OP_REBUILDING:
                continue
            if record.get("kind") == _KIND_BATCH:
                self._check_batch_rebuilding(record)
            elif record.get("kind") in _SINGLE_CHAIN_KINDS:
                self._check_rebuilding(record)

    # ── 回执入口 ────────────────────────────────────────────────

    def on_abandoned(self, note: ScopeAbandoned, actions: list[RunAction]) -> bool:
        """废弃回执路由：批量链按 context 落切片，未合并单目标链按作用域落失效计划。

        返回 True 表示回执已被回滚链消费（重试路径的欠账清理不再处理）。
        """
        return self._apply_batch_abandoned(note, actions) or self._apply_unmerged_abandon(
            note, actions
        )

    def on_retracted(self, note: IntegrationLineRetracted, actions: list[RunAction]) -> bool:
        """集成线回退回执：批量链先路由（context 前缀区分），已合并单目标链落失效计划。

        失效节点按核心谱系划分解析（作用域 → 节点映射），reset 集即失效节点
        集合而非 DAG 后代闭包——谱系不含目标的写者保持 passed 不重跑。
        返回是否被链消费。
        """
        if self._apply_batch_retract(note, actions):
            return True
        record = self._retracting_record(note)
        if record is None:
            return False
        if not _root_epoch_accepted(record, note):
            self._fail(record, f"集成线回退回执根代次异常：{note.new_root_epoch}")
            return True
        invalidated_nodes = self._invalidated_nodes(_invalidated_scopes(note))
        target = record["node_id"]
        if (
            target not in invalidated_nodes
            or self._host.state.gen(target) != record["expected_gen"]
        ):
            recovered = self._interrupted_reset(record, note)
            if isinstance(recovered, scheduler.RollbackPlan):
                self._finish_integrated_restore(record, recovered, note, actions)
            elif recovered is not None:
                self._fail(record, recovered)
            elif target not in invalidated_nodes:
                self._fail(record, "回退回执的失效集不含目标作用域（谱系对不上账）")
            else:
                self._fail(record, "回滚计划陈旧：目标代次已变化")
            return True
        plan = self._restore_plan(record, "已合并回滚", invalidated_nodes)
        if plan is None:
            self._fail(record, "回滚计划陈旧：目标代次已变化")
            return True
        self._apply_integrated_restore_plan(record, plan, note, actions)
        return True

    def on_action_failed(self, note: WorkspaceActionFailed) -> bool:
        """回滚链上的动作失败置操作失败：按链内动作号/节点精确核对。

        返回是否有链认领该失败（暂停期据此决定消费还是滞留回执）。
        """
        node_id = ""
        if note.context and note.context.startswith("node="):
            node_id = note.context.removeprefix("node=").split("/", 1)[0]
        matched = False
        for record in self._host.state.operations().values():
            if record.get("kind") == _KIND_BATCH:
                error = _batch_action_failure(record, note, node_id)
            else:
                error = _single_action_failure(record, note, node_id)
            if error is not None:
                self._fail(record, error)
                matched = True
        return matched

    def on_workspace_ready(self, node_id: str, base_commit: str) -> None:
        """目标新工作区就绪：等待它的重建相操作收尾，并回写重建基线与延迟重建的完成形态。"""
        for record in self._host.state.operations().values():
            if record.get("phase") == _OP_REBUILDING and record.get("node_id") == node_id:
                self._complete_rebuilding(record)
            self._record_rebuild_ready(record, node_id, base_commit)

    def apply_acceptance_rollback(
        self,
        target: str,
        failed_node: str,
        failed_gen: int,
        actions: list[RunAction],
    ) -> None:
        """验收失败自动回滚：reset 集落账并停掉仍在运行的并行成员（决策在 scheduler）。"""
        state = self._host.state
        plan = scheduler.plan_rollback(state, self._host.dag, target, failed_node, failed_gen)
        if plan is None:
            return
        self._stop_plan_sessions(plan, actions)
        scheduler.apply_rollback(state, self._host.dag, plan)
        # 被 reset 的活动作废（节点回到 pending，等待重排）；失败节点进程已退出
        for nid in plan.reset_nodes:
            self._host.reset_node_activity(nid, actions, process_exited=(nid == failed_node))
        self._host.emit_graph_event(
            actions, "node_rollback", node_id=failed_node, rollback_to=target
        )
        self._host.set_graph_status(
            actions, scheduler.derive_status_after_rollback(state.snapshot())
        )

    # ── 受理内部 ────────────────────────────────────────────────

    def _register_unmerged(
        self, client_op_id: str, node_id: str, checkpoint_id: str, args: Mapping[str, Any]
    ) -> dict[str, Any]:
        """未合并回滚 op 登记：核验在册作用域映射与期望代次后入账。"""
        state = self._host.state
        mapping = _require_mapping(state, node_id)
        _require_scope(mapping, str(args.get("scope_id") or ""), args.get("expected_epoch"))
        record = _new_operation(
            client_op_id=client_op_id,
            kind=_KIND_UNMERGED,
            node_id=node_id,
            mapping=mapping,
            checkpoint_id=checkpoint_id,
            expected_gen=state.gen(node_id),
            reason=str(args.get("reason") or "") or "手动回滚",
        )
        state.upsert_operation(record)
        logger.info(
            "rollback op %s registered for node %s (scope %s e%s)",
            client_op_id,
            node_id,
            mapping[0],
            mapping[1],
        )
        return _operation_view(record)

    def _register_integrated(
        self, client_op_id: str, node_id: str, checkpoint_id: str, args: Mapping[str, Any]
    ) -> dict[str, Any]:
        """已合并回滚 op 受理：集成线回退链登记（目标须 passed）。

        回退目标取节点当前作用域的 scope_start 检查点（建区时的集成
        头）；显式给出的 checkpoint_id 须为同一作用域当前代次的
        scope_start 行（id 内嵌代次，旧代次行拒绝）。
        """
        state = self._host.state
        mapping = _require_mapping(state, node_id)
        _require_scope(mapping, "", args.get("expected_epoch"))
        checkpoint_id = _require_scope_start(mapping, checkpoint_id, _INTEGRATED_CHECKPOINT_REJECT)
        expected_root_epoch = args.get("expected_root_epoch")
        if not isinstance(expected_root_epoch, int) or isinstance(expected_root_epoch, bool):
            raise ValueError("已合并回滚须携带旧根代次 expected_root_epoch（整数）")
        if expected_root_epoch < 1:
            raise ValueError("expected_root_epoch 不得小于 1")
        record = _new_operation(
            client_op_id=client_op_id,
            kind=_KIND_INTEGRATED,
            node_id=node_id,
            mapping=mapping,
            checkpoint_id=checkpoint_id,
            expected_gen=state.gen(node_id),
            reason=str(args.get("reason") or "") or "已合并回滚",
            expected_root_epoch=expected_root_epoch,
        )
        state.upsert_operation(record)
        logger.info(
            "integrated rollback op %s registered for node %s (scope %s e%s, root e%s)",
            client_op_id,
            node_id,
            mapping[0],
            mapping[1],
            expected_root_epoch,
        )
        return _operation_view(record)

    def _parse_batch_targets(self, raw_targets: Any) -> list[dict[str, Any]]:
        """原始目标解析：逐项校验形状、存在性与重复，保留请求原貌供幂等比较。"""
        if not isinstance(raw_targets, list) or not raw_targets:
            raise ValueError("targets 须为非空列表")
        request_targets: list[dict[str, Any]] = []
        node_ids: list[str] = []
        for entry in raw_targets:
            node_id = self._batch_entry_node(entry)
            if node_id in node_ids:
                raise ValueError(f"重复目标：{node_id}")
            node_ids.append(node_id)
            request_targets.append(
                {
                    "node_id": node_id,
                    "scope_id": str(entry.get("scope_id") or ""),
                    "checkpoint_id": str(entry.get("checkpoint_id") or ""),
                    "expected_epoch": entry.get("expected_epoch"),
                }
            )
        return request_targets

    def _batch_entry_node(self, entry: Any) -> str:
        """单个目标项的形状与存在性校验，返回节点 id。"""
        if not isinstance(entry, dict):
            raise ValueError("targets 项须为对象")
        node_id = str(entry.get("node_id") or "")
        if not node_id:
            raise ValueError("targets 项缺少 node_id")
        if not self._host.has_node(node_id):
            raise ValueError(f"节点不存在：{node_id}")
        return node_id

    def _new_batch_record(
        self,
        client_op_id: str,
        request_targets: list[dict[str, Any]],
        request_root_epoch: int,
        args: Mapping[str, Any],
    ) -> dict[str, Any]:
        """逐目标在册性校验（任一不合格整体拒绝、零改动）后组装批量操作记录。"""
        validated = [self._validated_target(entry) for entry in request_targets]
        root_epoch = _batch_root_epoch(validated, request_root_epoch)
        kept_targets, merged_from = _merge_batch_targets(validated, self._host.dag)
        request = {"targets": request_targets, "expected_root_epoch": request_root_epoch}
        return _batch_record(
            client_op_id,
            kept_targets,
            merged_from,
            request,
            root_epoch,
            str(args.get("reason") or "") or "批量回滚",
            _merged_restores(validated, merged_from),
        )

    def _validated_target(self, entry: Mapping[str, Any]) -> dict[str, Any]:
        """单个批量目标的在册性校验：映射、scope_id、代次、检查点形态逐项核对。"""
        state = self._host.state
        node_id = str(entry["node_id"])
        mapping = _require_mapping(state, node_id)
        _require_scope(mapping, str(entry["scope_id"]), entry["expected_epoch"])
        checkpoint_id = str(entry["checkpoint_id"])
        _require_scope_start(mapping, checkpoint_id, _BATCH_CHECKPOINT_REJECT)
        passed = state.status(node_id) == "passed"
        if passed:
            # 已合并目标的回退检查点取当前代次的 scope_start 行
            checkpoint_id = checkpoint_id or f"{mapping[0]}:scope_start:e{mapping[1]}"
        return {
            "node_id": node_id,
            "scope_id": mapping[0],
            "scope_epoch": mapping[1],
            "checkpoint_id": checkpoint_id,
            "expected_gen": state.gen(node_id),
            "merged": passed,
        }

    # ── 登记态推进 ──────────────────────────────────────────────

    def _advance_unmerged(self, record: dict[str, Any], actions: list[RunAction]) -> None:
        """未合并链的登记态推进：核验映射与代次后发废弃动作。"""
        drift = _target_drift(record, self._host.state)
        if drift is not None:
            self._fail(record, drift)
            return
        record["abandon_op_id"] = f"rb-abandon-{self._host.next_workspace_seq()}"
        self._switch_phase(record, _OP_ABANDONING)
        actions.append(
            AbandonScope(
                scope_id=record["scope_id"],
                expected_scope_epoch=record["scope_epoch"],
                client_op_id=record["abandon_op_id"],
                context=f"node={record['node_id']}",
            )
        )

    def _interrupted_reset(
        self, record: Mapping[str, Any], note: IntegrationLineRetracted | None = None
    ) -> scheduler.RollbackPlan | str | None:
        """识别暂停恢复时已完成换代、却在清理旧子图时中断的单目标回滚。

        返回可补完的回滚计划；已确认是中断换代、但证据核对不通过时
        返回接续失败的具体原因；未确认是中断换代的情形返回 None，调
        用方沿用既有的失败文案。
        """
        if (
            not self._host.maintenance_paused
            or not record.get("retract_op_id")
            or record.get("new_gen")
        ):
            return None
        state = self._host.state
        target, old = record["node_id"], record["expected_gen"]
        new = state.max_gen()
        snap = state.snapshot()
        edges = snap.get("rollback_edges") or []
        expected_edge = {"from": target, "from_gen": old, "to": target, "to_gen": new}
        if not edges or new <= old or edges[-1] != expected_edge:
            return None

        nodes = snap["nodes"]
        active = {nid for nid, row in nodes.items() if row.get("gen") == new}
        if target not in active or not all(_pending_reset(nodes[nid]) for nid in active):
            return None
        previous: dict[str, Any] = {}
        for row in snap.get("retired_instances", {}).values():
            nid = row.get("id")
            if nid and row.get("gen", -1) > previous.get(nid, {}).get("gen", -1):
                previous[nid] = row
        prior = previous.get(target, {})
        if (
            prior.get("gen") != old
            or prior.get("status") != "passed"
            or prior.get("workspace_scope_id") != record["scope_id"]
            or prior.get("workspace_scope_epoch") != record["scope_epoch"]
        ):
            return None

        discarded = {
            nid: list(previous[nid]["subgraph_node_ids"])
            for nid in active
            if previous.get(nid, {}).get("subgraph_node_ids")
        }
        children = {child for ids in discarded.values() for child in ids}
        reset = active | children
        if not children:
            return None
        overlap = children.intersection(nodes)
        if overlap:
            return f"中断的回滚无法接续：被丢弃的子节点仍在活动图中（{', '.join(sorted(overlap))}）"
        mismatch = _archived_workspace_mismatch(nodes, previous, reset, note)
        if mismatch is not None:
            return f"中断的回滚无法接续：{mismatch}"
        return scheduler.RollbackPlan(
            target=target,
            trigger_node=target,
            trigger_gen=old,
            reason=record.get("reason") or "",
            new_gen=new,
            reset_nodes=reset,
            stop_nodes=set(),
            parent_gen_node=None,
            old_parent_gen=0,
            discard_subgraphs=discarded,
        )

    def _advance_integrated(self, record: dict[str, Any], actions: list[RunAction]) -> None:
        """已合并链的登记态推进：核验映射与代次后发集成线回退动作。"""
        drift = _target_drift(record, self._host.state)
        if drift is not None:
            recovered = self._interrupted_reset(record)
            if not isinstance(recovered, scheduler.RollbackPlan):
                self._fail(record, recovered if isinstance(recovered, str) else drift)
                return
        targets = (
            RetractTarget(scope_id=record["scope_id"], checkpoint_id=record["checkpoint_id"]),
        )
        self._retract(record, actions, targets, f"node={record['node_id']}")

    def _retract(
        self,
        record: dict[str, Any],
        actions: list[RunAction],
        targets: tuple[RetractTarget, ...],
        context: str,
    ) -> None:
        """发集成线回退动作：操作号在记录内保持稳定，重发时命中核心侧同操作号的幂等缓存。"""
        if not record.get("retract_op_id"):
            record["retract_op_id"] = f"rb-retract-{self._host.next_workspace_seq()}"
        self._switch_phase(record, _OP_RETRACTING)
        actions.append(
            RetractIntegrationLine(
                targets=targets,
                expected_root_epoch=int(record.get("expected_root_epoch") or 0),
                client_op_id=record["retract_op_id"],
                context=context,
            )
        )

    def _advance_batch(self, record: dict[str, Any], actions: list[RunAction]) -> None:
        """批量链推进：登记态全量复核后转相位并同轮发动作。

        废弃相位不在此推进——切片随回执增量落账；崩溃恢复经登记态重发
        （已落账目标在复核中跳过，动作号稳定命中宿主幂等面）；重建相
        收尾走轮末统一判定。
        """
        drift = self._batch_drift(record)
        if drift is not None:
            self._fail(record, drift)
            return
        if self._retracting_merged(record, actions):
            return
        self._switch_phase(record, _OP_ABANDONING)
        # 同轮直落废弃相位：无已合并桶时废弃动作即刻逐目标发出
        self._advance_batch_abandoning(record, actions)

    def _batch_drift(self, record: Mapping[str, Any]) -> str | None:
        """批量链未落账目标的在册性复核：任一已偏离登记时的作用域/代次即返回失败原因。"""
        for target in record.get("targets") or []:
            if not _batch_target_accounted(record, target):
                drift = _target_drift(target, self._host.state)
                if drift is not None:
                    return drift
        return None

    def _retracting_merged(self, record: dict[str, Any], actions: list[RunAction]) -> bool:
        """已合并桶尚未落谱系失效：发集成线回退动作并转回退中（返回 True）。"""
        merged = [t for t in record.get("targets") or [] if t.get("merged")]
        if not merged or record.get("lineage_done"):
            return False
        context = f"batch={record['operation_id']}"
        self._retract(record, actions, _batch_retract_targets(record), context)
        return True

    def _advance_batch_abandoning(self, record: dict[str, Any], actions: list[RunAction]) -> None:
        """废弃相位：未落账目标逐个发废弃动作（同轮发出、动作号稳定可核对）。"""
        targets = record.get("targets") or []
        pending_targets = [
            t for t in targets if not t.get("merged") and not _batch_target_accounted(record, t)
        ]
        self._assign_abandon_op_ids(record, targets)
        op_ids = record.get("abandon_op_ids") or {}
        for target in pending_targets:
            node_id = str(target.get("node_id"))
            actions.append(
                AbandonScope(
                    scope_id=str(target["scope_id"]),
                    expected_scope_epoch=int(target["scope_epoch"]),
                    client_op_id=op_ids[node_id],
                    context=f"batch={record['operation_id']}/{node_id}",
                )
            )
        if not pending_targets:
            self._finish_batch_accounting(record, actions)

    def _assign_abandon_op_ids(self, record: dict[str, Any], targets: list[dict[str, Any]]) -> None:
        """首次进废弃相位时按目标下标一次性定死未合并目标的废弃动作号（重发可核对）。"""
        op_ids: dict[str, str] = dict(record.get("abandon_op_ids") or {})
        if op_ids or not _unaccounted_targets(record):
            return
        seq = self._host.next_workspace_seq()
        for idx, target in enumerate(targets):
            if not target.get("merged"):
                op_ids[str(target.get("node_id"))] = f"rb-abandon-{seq}-{idx}"
        record["abandon_op_ids"] = op_ids
        self._touch(record)

    def _finish_batch_accounting(self, record: dict[str, Any], actions: list[RunAction]) -> None:
        """全部显式目标账已落：发纯确认并进重建相（操作终态不再发新动作）。"""
        if record.get("phase") in (*_TERMINAL_PHASES, _OP_REBUILDING):
            return
        targets = record.get("targets") or []
        if not all(_batch_target_accounted(record, t) for t in targets):
            return
        first_scope = str((targets[0] or {}).get("scope_id") or "") if targets else ""
        actions.append(
            RestoreCommitted(
                scope_id=first_scope,
                client_op_id=str(record["operation_id"]),
                context=f"batch={record['operation_id']}",
            )
        )
        self._settle(record)

    # ── 废弃回执落账 ────────────────────────────────────────────

    def _apply_unmerged_abandon(self, note: ScopeAbandoned, actions: list[RunAction]) -> bool:
        """未合并链的废弃回执处理：校验代次、落失效计划并发恢复确认。"""
        record = self._abandoning_record(note)
        if record is None:
            return False
        if note.new_scope_epoch != int(record.get("scope_epoch", 0)) + 1:
            self._fail(record, f"废弃回执代次异常：{note.new_scope_epoch}")
            return True
        plan = self._restore_plan(record, "手动回滚")
        if plan is None:
            self._fail(record, "回滚计划陈旧：目标代次已变化")
            return True
        self._apply_restore_plan(record, plan, actions)
        return True

    def _abandoning_record(self, note: ScopeAbandoned) -> dict[str, Any] | None:
        """按作用域与 context 定位等这张废弃回执的单目标链记录。"""
        for record in self._host.state.operations().values():
            if record.get("phase") != _OP_ABANDONING or record.get("scope_id") != note.scope_id:
                continue
            if note.context == f"node={record['node_id']}":
                return record
        return None

    def _restore_plan(
        self,
        record: Mapping[str, Any],
        fallback_reason: str,
        invalidated_nodes: set[str] | None = None,
    ) -> scheduler.RollbackPlan | None:
        """单目标链的失效计划：未合并链取 DAG 后代闭包，已合并链取回执给出的谱系失效集。"""
        state = self._host.state
        node_id = record["node_id"]
        reason = scheduler.RollbackReason(
            trigger_node=node_id,
            text=record.get("reason") or fallback_reason,
        )
        expected_gen = int(record["expected_gen"])
        if invalidated_nodes is None:
            return scheduler.plan_restore(state, self._host.dag, node_id, reason, expected_gen)
        return scheduler.plan_integrated_restore(
            state, self._host.dag, node_id, reason, expected_gen, invalidated_nodes
        )

    def _apply_restore_plan(
        self,
        record: dict[str, Any],
        plan: scheduler.RollbackPlan,
        actions: list[RunAction],
    ) -> None:
        """失效计划落账：停并行成员、重置节点、清目标映射、发恢复确认。

        目标新工作区不在此建：失效节点重排进新 attempt 走常规调度，建区
        自然取当前集成头为基线（redo on latest integration head），新工作
        区就绪回执即操作完成；暂停态以落账完成结束（工作区待 resume）。
        """
        self._stop_plan_sessions(plan, actions)
        scheduler.apply_rollback(self._host.state, self._host.dag, plan)
        self._retire_reset_activities(plan, actions)
        # 目标旧作用域已废弃：档案映射清除；失效集内其他节点的残留映射由
        # 重排起步时的欠账清理（先废弃再建新）收敛
        self._host.state.clear_node_workspace(plan.target)
        self._emit_restore_committed(record, plan, actions)
        restored = {plan.target: {"mode": "rebuild_on_head", "to": None}}
        _record_restore(record, plan, restored)
        self._settle(record)
        self._host.set_graph_status(actions, self._status_after_rollback())

    def _apply_integrated_restore_plan(
        self,
        record: dict[str, Any],
        plan: scheduler.RollbackPlan,
        note: IntegrationLineRetracted,
        actions: list[RunAction],
    ) -> None:
        """已合并回滚失效计划落账：失效节点重排新代、保留者零变化。

        失效作用域已由核心废弃（scope epoch+1、工作区移除），档案映射
        全清防重排起步的欠账清理再次废弃；保留节点不动（passed 保持、
        映射与检查点原样）。
        """
        self._stop_plan_sessions(plan, actions)
        scheduler.apply_rollback(self._host.state, self._host.dag, plan)
        self._finish_integrated_restore(record, plan, note, actions)

    def _finish_integrated_restore(
        self,
        record: dict[str, Any],
        plan: scheduler.RollbackPlan,
        note: IntegrationLineRetracted,
        actions: list[RunAction],
    ) -> None:
        """完成换代后的清理和确认，恢复时不再执行换代。"""
        self._retire_reset_activities(plan, actions)
        self._clear_reset_workspaces(plan.reset_nodes, plan.discard_subgraphs)
        self._emit_restore_committed(
            record,
            plan,
            actions,
            invalidated=[scope for scope, _epoch in note.invalidated],
            preserved=list(note.preserved),
            new_root_epoch=note.new_root_epoch,
        )
        restored = {plan.target: {"mode": "retract_line", "to": note.target_commit}}
        _record_restore(
            record,
            plan,
            restored,
            new_root_epoch=note.new_root_epoch,
            line_retracted_to=note.target_commit,
            preserved=self._nodes_of_scopes(note.preserved),
        )
        self._settle(record)
        self._host.set_graph_status(actions, self._status_after_rollback())

    def _retracting_record(self, note: IntegrationLineRetracted) -> dict[str, Any] | None:
        """按 context 定位等这张回退回执的已合并单目标链记录。"""
        for record in self._host.state.operations().values():
            kind_ok = record.get("kind") == _KIND_INTEGRATED
            phase_ok = record.get("phase") == _OP_RETRACTING
            if kind_ok and phase_ok and note.context == f"node={record['node_id']}":
                return record
        return None

    def _apply_batch_retract(
        self, note: IntegrationLineRetracted, actions: list[RunAction]
    ) -> bool:
        """批量链回退回执：当场落谱系失效计划（先于本轮调度），随后进废弃相位。

        失效节点取回执 invalidated 作用域映射的节点；被连带失效的显式未
        合并目标补记归并不再发废弃动作；计划过期（目标代次被他者推进）
        时仍按实际失效清单以新鲜代落一次最终失效后置败——物理后果必须
        反映到编排。
        """
        routed = self._batch_context(note.context)
        if routed is None:
            return False
        record, _node_id = routed
        if record.get("lineage_done"):
            return True  # 已落账（崩溃恢复幂等重放回执）：不重复落
        invalidated_nodes = self._invalidated_nodes(_invalidated_scopes(note))
        if not self._lineage_receipt_valid(record, note, invalidated_nodes):
            return True
        self._absorb_retraction(record, note, invalidated_nodes)
        # 记账目标 = 已合并目标 + 被连带失效的显式未合并目标
        if self._fall_lineage_plan(record, _ledger_targets(record), invalidated_nodes, actions):
            self._emit_lineage_rolled_back(record, note, actions)
            record["lineage_done"] = True
            record["new_root_epoch"] = note.new_root_epoch
            if record.get("phase") not in _TERMINAL_PHASES:
                record["phase"] = _OP_ABANDONING
            self._touch(record)
        if record.get("phase") == _OP_ABANDONING:
            # 同轮进废弃相位：未被回退吸收的未合并目标立即发废弃动作；
            # 全部被吸收或无未合并目标时由该入口收尾进重建相
            self._advance_batch_abandoning(record, actions)
        return True

    def _lineage_receipt_valid(
        self,
        record: dict[str, Any],
        note: IntegrationLineRetracted,
        invalidated_nodes: set[str],
    ) -> bool:
        """批量回退回执核验：根代次为旧值或旧值 +1，且失效集覆盖全部已合并目标；不符即置败。"""
        if not _root_epoch_accepted(record, note):
            self._fail(record, f"集成线回退回执根代次异常：{note.new_root_epoch}")
            return False
        merged_ids = {str(t.get("node_id")) for t in record.get("targets") or [] if t.get("merged")}
        if not merged_ids <= invalidated_nodes:
            self._fail(record, "回退回执的失效集不含全部已合并目标（谱系对不上账）")
            return False
        return True

    def _absorb_retraction(
        self,
        record: dict[str, Any],
        note: IntegrationLineRetracted,
        invalidated_nodes: set[str],
    ) -> None:
        """按回执的实际失效清单补记：连带失效的未合并目标并入吸收集，逐目标还原方式改写。"""
        absorbed = list(record.get("absorbed") or [])
        merged_from = dict(record.get("merged_from") or {})
        restored = dict(record.get("restored") or {})
        for node_id, entry in restored.items():
            # 归并时保留集成成果的已合并后代若被谱系连带失效，其集成同样被撤下
            if entry.get("mode") == "kept_on_line" and node_id in invalidated_nodes:
                restored[node_id] = {"mode": "retract_line", "to": note.target_commit}
        for target in record.get("targets") or []:
            node_id = str(target.get("node_id"))
            if target.get("merged"):
                restored[node_id] = {"mode": "retract_line", "to": note.target_commit}
            elif node_id in invalidated_nodes and node_id not in absorbed:
                absorbed.append(node_id)
                merged_from[node_id] = "集成线回退"
            if not target.get("merged") and node_id in absorbed and node_id not in restored:
                restored[node_id] = {"mode": "rebuild_on_head", "to": None}
        record["absorbed"] = absorbed
        record["merged_from"] = merged_from
        record["restored"] = restored
        record["line_retracted_to"] = note.target_commit
        record["preserved"] = self._nodes_of_scopes(note.preserved)

    def _fall_lineage_plan(
        self,
        record: dict[str, Any],
        ledger_targets: list[tuple[str, int]],
        invalidated_nodes: set[str],
        actions: list[RunAction],
    ) -> bool:
        """落谱系失效计划：预分配共享新回滚代供后续切片复用；计划过期时落最终失效后置败。"""
        state = self._host.state
        preallocated = state.max_gen() + 1
        record["preallocated_gen"] = preallocated
        record["new_gen"] = preallocated
        plan = scheduler.plan_batch_lineage(state, ledger_targets, invalidated_nodes, preallocated)
        if plan is not None:
            self._fall_batch_slice(record, plan, actions, clear_mapping_nodes=set(plan.reset_nodes))
            return True
        self._fall_stale_lineage(record, ledger_targets, invalidated_nodes, actions)
        return False

    def _fall_stale_lineage(
        self,
        record: dict[str, Any],
        ledger_targets: list[tuple[str, int]],
        invalidated_nodes: set[str],
        actions: list[RunAction],
    ) -> None:
        """计划过期（目标代次被他者推进）：按实际失效清单以新鲜代落一次最终失效，再置操作失败。"""
        state = self._host.state
        explicit_targets = [node_id for node_id, _gen in ledger_targets]
        fresh = state.max_gen() + 1
        cleanup = scheduler.plan_batch_lineage_cleanup(
            state, explicit_targets, invalidated_nodes, fresh
        )
        self._fall_batch_slice(
            record, cleanup, actions, clear_mapping_nodes=set(cleanup.reset_nodes)
        )
        self._fail(record, "回滚计划陈旧：目标代次已变化")

    def _emit_lineage_rolled_back(
        self,
        record: dict[str, Any],
        note: IntegrationLineRetracted,
        actions: list[RunAction],
    ) -> None:
        """谱系失效落账的事件留痕：逐记账目标的 node_rollback 与整链的 nodes_rollback。"""
        invalidated = [scope for scope, _epoch in note.invalidated]
        preallocated = int(record["preallocated_gen"])
        reason = record.get("reason") or "批量回滚"
        for node_id, _expected_gen in _ledger_targets(record):
            self._host.emit_graph_event(
                actions,
                "node_rollback",
                node_id=node_id,
                rollback_to=node_id,
                reason=reason,
                invalidated=invalidated,
                preserved=list(note.preserved),
                new_root_epoch=note.new_root_epoch,
                new_gen=preallocated,
            )
        self._host.emit_graph_event(
            actions,
            "nodes_rollback",
            targets=[str(t.get("node_id")) for t in record.get("targets") or []],
            merged_from=record["merged_from"],
            reset=sorted(record.get("covered") or []),
            discarded={gen: list(ids) for gen, ids in (record.get("discarded") or {}).items()},
            restored=record["restored"],
            line_retracted_to=note.target_commit,
            invalidated=invalidated,
            preserved=list(note.preserved),
            new_root_epoch=note.new_root_epoch,
            new_gen=preallocated,
            reason=reason,
        )

    def _apply_batch_abandoned(self, note: ScopeAbandoned, actions: list[RunAction]) -> bool:
        """批量链废弃回执：回执即落账——每张回执当场落该目标的计划切片。

        切片 reset 集为该目标通则 reset 集扣除已落账节点，共用预分配代
        （无已合并桶时首张切片新鲜分配并记档）；落账前做代次单调性核
        验：目标已被他者推进的切片跳过记档，其余情形以新鲜代落账并标
        注。回执不按操作相位过滤——操作终态只门控新动作与重建判定。
        """
        routed = self._batch_context(note.context)
        if routed is None:
            return False
        record, node_id = routed
        target = _batch_target(record, node_id)
        if target is None or target.get("merged"):
            return True  # 与链内目标对不上账：消费掉防误伤其他链
        slices = record.setdefault("slices", {})
        if node_id in slices or _batch_target_accounted(record, target):
            return True  # 已落账或已被回退覆盖（幂等重放回执）
        if note.new_scope_epoch != int(target.get("scope_epoch") or 0) + 1:
            self._fail(record, f"废弃回执代次异常：{note.new_scope_epoch}")
            return True
        plan = self._plan_slice(record, node_id, int(target.get("expected_gen") or 0))
        if plan is None:
            self._skip_stale_slice(record, node_id, actions)
        else:
            self._close_slice(record, node_id, plan, actions)
        return True

    def _batch_context(self, context: str | None) -> tuple[dict[str, Any], str] | None:
        """批量链回执路由：返回 (操作记录, context 前缀之后的节点段)；非批量链回执返回 None。"""
        if not context or not context.startswith(_BATCH_CTX_PREFIX):
            return None
        operation_id, _, node_id = context.removeprefix(_BATCH_CTX_PREFIX).partition("/")
        record = self._host.state.operation(operation_id)
        if record is None or record.get("kind") != _KIND_BATCH:
            return None
        return record, node_id

    def _plan_slice(
        self, record: dict[str, Any], node_id: str, expected_gen: int
    ) -> scheduler.BatchSlicePlan | None:
        """按预分配代规划切片并记档；切片集内代次不低于预分配代时改用新鲜代（代次单调优先于共用同代）。"""
        state = self._host.state
        candidate = int(record.get("preallocated_gen") or 0)
        if candidate <= 0:
            candidate = state.max_gen() + 1
            record["preallocated_gen"] = candidate
            record["new_gen"] = candidate
        covered = set(record.get("covered") or [])
        plan = self._slice_plan(node_id, expected_gen, covered, candidate)
        if plan is None:
            return None
        if all(state.gen(nid) < candidate for nid in plan.reset_nodes):
            record["slices"][node_id] = {"status": "shared", "gen": candidate}
            return plan
        fresh = state.max_gen() + 1
        record["slices"][node_id] = {"status": "fresh", "gen": fresh}
        fresh_plan = self._slice_plan(node_id, expected_gen, covered, fresh)
        return fresh_plan if fresh_plan is not None else plan

    def _slice_plan(
        self, node_id: str, expected_gen: int, covered: set[str], new_gen: int
    ) -> scheduler.BatchSlicePlan | None:
        """通则切片计划：目标代次已偏离或节点已被移除时返回 None。"""
        return scheduler.plan_batch_slice(
            self._host.state, self._host.dag, node_id, expected_gen, covered, new_gen
        )

    def _skip_stale_slice(
        self, record: dict[str, Any], node_id: str, actions: list[RunAction]
    ) -> None:
        """目标代次已被他者推进：切片跳过记档，映射同步清除（回执已确认作用域物理移除）。"""
        # 否则目标重排起步的欠账清理会携旧代次再废弃一次而失败
        self._host.state.clear_node_workspace(node_id)
        record["slices"][node_id] = {
            "status": "skipped",
            "gen": 0,
            "detail": "目标代次已偏离（他者回滚先行）",
        }
        self._touch(record)
        self._finish_batch_accounting(record, actions)

    def _close_slice(
        self,
        record: dict[str, Any],
        node_id: str,
        plan: scheduler.BatchSlicePlan,
        actions: list[RunAction],
    ) -> None:
        """切片落账后的收尾：落账、回写还原方式与事件，按全部目标账况收尾进重建相。"""
        self._fall_batch_slice(record, plan, actions, clear_mapping_nodes={node_id})
        record["slices"][node_id]["gen"] = plan.new_gen
        record["restored"] = {
            **(record.get("restored") or {}),
            node_id: {"mode": "rebuild_on_head", "to": None},
        }
        self._host.emit_graph_event(
            actions,
            "node_rollback",
            node_id=node_id,
            rollback_to=node_id,
            reason=record.get("reason") or "批量回滚",
            reset=sorted(plan.reset_nodes),
            new_gen=plan.new_gen,
        )
        self._touch(record)
        self._finish_batch_accounting(record, actions)

    # ── 落账公共步骤 ────────────────────────────────────────────

    def _stop_plan_sessions(
        self, plan: scheduler.RollbackPlan | scheduler.BatchSlicePlan, actions: list[RunAction]
    ) -> None:
        """失效集里仍在跑的成员立即停掉（超时 0 = 立即停止语义）。"""
        snapshot = self._host.state.snapshot()
        stop_sids = [
            sid
            for nid in plan.stop_nodes
            if (sid := snapshot["nodes"].get(nid, {}).get("workflow_controller_session_id"))
        ]
        if stop_sids:
            actions.append(AwaitSessions(ids=tuple(stop_sids), timeout_s=0))

    def _retire_reset_activities(
        self, plan: scheduler.RollbackPlan | scheduler.BatchSlicePlan, actions: list[RunAction]
    ) -> None:
        """被重置节点的旧活动收尾（出表、撤定时器、作废未回执建区、结束在跑进程）。"""
        for nid in plan.reset_nodes:
            self._host.reset_node_activity(nid, actions)

    def _emit_restore_committed(
        self,
        record: dict[str, Any],
        plan: scheduler.RollbackPlan,
        actions: list[RunAction],
        **extra: Any,
    ) -> None:
        """单目标链的回滚事件留痕与恢复确认。"""
        self._host.emit_graph_event(
            actions,
            "node_rollback",
            node_id=plan.target,
            rollback_to=plan.target,
            reason=plan.reason,
            reset=sorted(plan.reset_nodes),
            **extra,
        )
        actions.append(
            RestoreCommitted(
                scope_id=record["scope_id"],
                client_op_id=record["operation_id"],
                context=f"node={plan.target}",
            )
        )

    def _clear_reset_workspaces(self, ids: set[str], discarded: dict[str, list[str]]) -> None:
        """跳过调度器已移除的子节点，其他节点缺失仍按异常处理。"""
        removed = {child for children in discarded.values() for child in children}
        for node_id in ids - removed:
            self._host.state.clear_node_workspace(node_id)

    def _fall_batch_slice(
        self,
        record: dict[str, Any],
        plan: scheduler.BatchSlicePlan,
        actions: list[RunAction],
        *,
        clear_mapping_nodes: set[str],
    ) -> None:
        """落一张批量切片：停活动会话、归档重置、清工作区映射、同步图状态。"""
        self._stop_plan_sessions(plan, actions)
        scheduler.apply_batch_slice(self._host.state, self._host.dag, plan)
        self._retire_reset_activities(plan, actions)
        self._clear_reset_workspaces(clear_mapping_nodes, plan.discard_subgraphs)
        record["covered"] = sorted(set(record.get("covered") or []) | plan.reset_nodes)
        record["discarded"] = {
            **(record.get("discarded") or {}),
            **{gen: list(ids) for gen, ids in plan.discard_subgraphs.items()},
        }
        self._host.set_graph_status(actions, self._status_after_rollback())

    # ── 重建收尾 ────────────────────────────────────────────────

    def _settle(self, record: dict[str, Any]) -> None:
        """编排落账后的相位：运行中进重建相等新工作区；暂停态以落账完成结束。

        暂停期不调度、不建工作区，等新工作区会与 resume 互相等待；落账
        完成即满足「回滚完成」的定义，工作区在 resume 后节点起步时建立。
        """
        if not self._host.maintenance_paused:
            self._switch_phase(record, _OP_REBUILDING)
            return
        self._switch_phase(record, _OP_SUCCEEDED, rebuild="deferred")
        logger.info(
            "rollback op %s accounted while paused at gen %s (workspace deferred to resume)",
            record["operation_id"],
            record.get("new_gen"),
        )

    def _check_rebuilding(self, record: dict[str, Any]) -> None:
        """单目标链重建收尾：目标新工作区就绪或编排终态化（skipped/failed）。

        终态化分支记入操作记录（terminal_finalized），与工作区就绪路径
        可区分；目标随子图废弃移除时按已承接收尾。
        """
        node_id = str(record.get("node_id"))
        info = self._host.state.snapshot()["nodes"].get(node_id)
        if info is None:
            # 已随子图废弃，编排归属另有承接
            self._switch_phase(record, _OP_SUCCEEDED, rebuild="terminalized")
            return
        if self._host.state.node_workspace(node_id) is not None:
            self._complete_rebuilding(record)
            return
        status = str(info.get("status"))
        if status not in ("skipped", "failed"):
            return
        record["terminal_finalized"] = {node_id: status}
        self._switch_phase(record, _OP_SUCCEEDED, rebuild="terminalized")
        logger.info(
            "rollback op %s finalized by terminal state %s",
            record["operation_id"],
            status,
        )

    def _check_batch_rebuilding(self, record: dict[str, Any]) -> None:
        """重建收尾：全部显式目标新工作区就绪或编排终态化（skipped/failed）。"""
        nodes = self._host.state.snapshot()["nodes"]
        finalized: dict[str, str] = {}
        for target in record.get("targets") or []:
            node_id = str(target.get("node_id"))
            info = nodes.get(node_id)
            if info is None:
                continue  # 已随子图废弃（generator 重新生成），编排归属另有承接
            if self._host.state.node_workspace(node_id) is None:
                status = str(info.get("status"))
                if status not in ("skipped", "failed"):
                    return
                finalized[node_id] = status
        record["terminal_finalized"] = finalized
        self._switch_phase(record, _OP_SUCCEEDED, rebuild="terminalized" if finalized else "ready")
        logger.info(
            "rollback_nodes op %s completed at gen %s",
            record["operation_id"],
            record.get("new_gen"),
        )

    def _complete_rebuilding(self, record: dict[str, Any]) -> None:
        """重建等待中的操作在目标新工作区就绪时收尾。"""
        self._switch_phase(record, _OP_SUCCEEDED, rebuild="ready")
        logger.info(
            "rollback op %s completed at new gen %s",
            record["operation_id"],
            record.get("new_gen"),
        )

    def _record_rebuild_ready(self, record: dict[str, Any], node_id: str, base_commit: str) -> None:
        """就绪节点在记录里的回写：还原方式补重建基线；延迟重建的批量记录在全目标就绪时置 ready。"""
        restored = (record.get("restored") or {}).get(node_id)
        changed = False
        if restored is not None and not restored.get("to"):
            restored["to"] = base_commit
            changed = True
        if record.get("rebuild") == "deferred" and self._deferred_targets_ready(record):
            record["rebuild"] = "ready"
            changed = True
        if changed:
            self._host.state.upsert_operation(record)

    def _deferred_targets_ready(self, record: Mapping[str, Any]) -> bool:
        """延迟重建的批量记录：全部在册显式目标的新工作区均已就绪。"""
        state = self._host.state
        nodes = state.snapshot()["nodes"]
        targets = [str(t["node_id"]) for t in record.get("targets") or []]
        live = [nid for nid in (targets or [str(record.get("node_id"))]) if nid in nodes]
        return bool(live) and all(state.node_workspace(nid) is not None for nid in live)

    # ── 图状态与失效集查询 ──────────────────────────────────────

    def _status_after_rollback(self) -> str:
        """回滚落账后的图状态：暂停期保持暂停（有失败节点保持失败）。"""
        if self._host.maintenance_paused:
            return "failed" if self._host.state.has_failed() else "paused"
        return scheduler.derive_status_after_rollback(self._host.state.snapshot())

    def _nodes_mapped_to(self, scope_ids: Iterable[str]) -> set[str]:
        """在册作用域映射落在给定作用域集合内的节点。"""
        state = self._host.state
        wanted = set(scope_ids)
        nodes: set[str] = set()
        for node_id in state.snapshot()["nodes"]:
            mapping = state.node_workspace(node_id)
            if mapping is not None and mapping[0] in wanted:
                nodes.add(node_id)
        return nodes

    def _nodes_of_scopes(self, scope_ids: Iterable[str]) -> list[str]:
        """作用域标识对应的节点（回执面向外部控制方，按节点呈现）。"""
        return sorted(self._nodes_mapped_to(scope_ids))

    def _invalidated_nodes(self, invalidated_scopes: set[str]) -> set[str]:
        """回退失效清单对应的节点：在册映射命中的，加上建区回执未到、所建作用域被废弃的节点。"""
        owners = {
            owner for scope_id in invalidated_scopes if (owner := scope_id.rpartition("-w")[0])
        }
        return self._nodes_mapped_to(invalidated_scopes) | (
            self._host.workspace_pending_nodes() & owners
        )

    # ── 记录写入 ────────────────────────────────────────────────

    def _switch_phase(self, record: dict[str, Any], phase: str, **fields: Any) -> None:
        """操作记录换相并落账（更新时间随之刷新，附加字段一并写入）。"""
        record["phase"] = phase
        record.update(fields)
        self._touch(record)

    def _touch(self, record: dict[str, Any]) -> None:
        """刷新记录更新时间并写回操作账。"""
        record["updated_at"] = _now()
        self._host.state.upsert_operation(record)

    def _fail(self, record: dict[str, Any], error: str) -> None:
        """操作置失败并留原因。"""
        self._switch_phase(record, _OP_FAILED, error=error)
        logger.warning("rollback op %s failed: %s", record["operation_id"], error)
