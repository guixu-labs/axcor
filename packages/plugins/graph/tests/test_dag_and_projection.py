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

"""DAG 动态子图合并与投影去重/归档键解析单元测试。"""

from __future__ import annotations

import copy
from types import SimpleNamespace
from typing import Any

import pytest

from workflow_controller.plugins.graph.driver.dag import DAG
from workflow_controller.plugins.graph.projection import _sub_parent_index, build_projection


def _snapshot_dag_state(dag: DAG) -> tuple[dict[str, dict], set[tuple[str, str]]]:
    """抓取 DAG 节点深拷贝与边集，断言异常路径原子回滚。"""
    return {n["id"]: copy.deepcopy(n) for n in dag.nodes}, set(dag.edges)


def _base_dag() -> DAG:
    return DAG(
        [
            {"id": "prep", "depends_on": []},
            {"id": "gen", "depends_on": ["prep"], "task_type": "generator"},
            {"id": "after", "depends_on": ["gen", "prep"]},
            {"id": "tail", "depends_on": ["after"]},
        ]
    )


def _gen_state(gen: int, deps_map: dict[str, list[str]], *, node_id: str | None = None) -> dict:
    row: dict[str, Any] = {
        "gen": gen,
        "status": "passed",
        "attempts": 1,
        "subgraph_generated": True,
        "subgraph_node_ids": list(deps_map),
        "subgraph_nodes": [
            {"id": sid, "depends_on": ds, "task_type": "bash"} for sid, ds in deps_map.items()
        ],
    }
    if node_id is not None:
        row["id"] = node_id
    return row


def _project(state: dict[str, Any], dag: Any) -> dict[str, Any]:
    return build_projection(
        state,
        dag,
        workflow="demo",
        description="desc",
        work_dir="/tmp/demo",
        model=None,
        provider_index=None,
    )


class TestDagAddNodesInvariants:
    @staticmethod
    def test_empty_unknown_parent_and_duplicates_rejected_atomically():
        dag = _base_dag()
        before = _snapshot_dag_state(dag)

        with pytest.raises(ValueError, match="no nodes"):
            dag.add_nodes([], parent_node_id="gen")
        assert _snapshot_dag_state(dag) == before

        incoming = [{"id": "ghost:s1", "depends_on": []}]
        with pytest.raises(ValueError, match="unknown parent node id"):
            dag.add_nodes(incoming, parent_node_id="ghost")
        assert _snapshot_dag_state(dag) == before
        assert incoming == [{"id": "ghost:s1", "depends_on": []}]

        for bad_batch in (
            [{"id": "gen:a", "depends_on": []}, {"id": "gen:a", "depends_on": []}],
            [{"id": "gen:a", "depends_on": []}, {"id": "prep", "depends_on": []}],
        ):
            with pytest.raises(ValueError, match="duplicate node id"):
                dag.add_nodes(bad_batch, parent_node_id="gen")
            assert _snapshot_dag_state(dag) == before

    @staticmethod
    def test_caller_input_depends_on_not_mutated_on_success_or_error():
        dag = _base_dag()
        before = _snapshot_dag_state(dag)
        bad = [{"id": "gen:a", "depends_on": []}, {"id": "gen:b", "depends_on": ["gen:missing"]}]
        bad_orig = copy.deepcopy(bad)
        with pytest.raises(ValueError, match="unknown 'gen:missing'"):
            dag.add_nodes(bad, parent_node_id="gen")
        assert bad == bad_orig
        assert _snapshot_dag_state(dag) == before

        good = [{"id": "gen:b", "depends_on": ["gen:a"]}, {"id": "gen:a", "depends_on": []}]
        good_orig = copy.deepcopy(good)
        dag.add_nodes(good, parent_node_id="gen")
        assert good == good_orig
        assert dag.get_node("gen:a")["depends_on"] == ["gen"]
        assert dag.get_node("gen:b")["depends_on"] == ["gen:a"]
        assert dag.get_node("after")["depends_on"] == ["prep", "gen:b"]

    @staticmethod
    @pytest.mark.parametrize(
        "cyclic_batch",
        [
            [{"id": "gen:a", "depends_on": ["gen:a"]}],
            [{"id": "gen:a", "depends_on": ["gen:b"]}, {"id": "gen:b", "depends_on": ["gen:a"]}],
            [{"id": "gen:a", "depends_on": ["after"]}],
            [{"id": "gen:a", "depends_on": ["tail"]}],
        ],
    )
    def test_cycle_rejected_atomically(cyclic_batch):
        dag = _base_dag()
        before = _snapshot_dag_state(dag)
        orig = copy.deepcopy(cyclic_batch)
        with pytest.raises(ValueError, match="cycle"):
            dag.add_nodes(cyclic_batch, parent_node_id="gen")
        assert cyclic_batch == orig
        assert _snapshot_dag_state(dag) == before

    @staticmethod
    def test_multi_exit_merge_and_remove_restore_downstream():
        dag = _base_dag()
        dag.add_nodes(
            [{"id": "gen:e1", "depends_on": []}, {"id": "gen:e2", "depends_on": []}],
            parent_node_id="gen",
        )
        assert dag.get_node("after")["depends_on"] == ["prep", "gen:e1", "gen:e2"]
        assert ("gen:e1", "after") in dag.edges and ("gen:e2", "after") in dag.edges
        assert ("gen", "after") not in dag.edges

        dag.remove_nodes(["gen:e1", "gen:e2"], parent_node_id="gen")
        assert set(dag.get_node("after")["depends_on"]) == {"prep", "gen"}
        assert ("gen", "after") in dag.edges


class TestProjectionDedupAndRetiredKeys:
    @staticmethod
    def test_multi_exit_generator_dedups_main_depends_on_and_edges():
        dag = DAG(
            [
                {"id": "prep", "depends_on": []},
                {"id": "gen", "depends_on": ["prep"], "task_type": "generator"},
                {"id": "after", "depends_on": ["gen", "prep"]},
            ]
        )
        dag.add_nodes(
            [{"id": "gen:exit_a", "depends_on": []}, {"id": "gen:exit_b", "depends_on": []}],
            parent_node_id="gen",
        )
        state = {
            "graph_id": "g1",
            "status": "running",
            "nodes": {
                "prep": {"gen": 0, "status": "passed", "attempts": 1},
                "gen": _gen_state(0, {"gen:exit_a": [], "gen:exit_b": []}),
                "gen:exit_a": {"gen": 0, "status": "passed", "attempts": 1},
                "gen:exit_b": {"gen": 0, "status": "passed", "attempts": 1},
                "after": {"gen": 1, "status": "pending", "attempts": 0},
            },
            "retired_instances": {
                "after#0": {"id": "after", "gen": 0, "status": "failed", "attempts": 1},
            },
            "rollback_edges": [],
        }

        proj = _project(state, dag)
        after_row = next(n for n in proj["nodes"] if n["id"] == "after")
        assert after_row["depends_on"] == ["prep", "gen"]
        assert proj["retired_instances"][0]["depends_on"] == ["prep", "gen"]
        assert len(proj["edges"]) == 3
        assert {(e["from"], e["to"]) for e in proj["edges"]} == {
            ("prep", "gen"),
            ("prep", "after"),
            ("gen", "after"),
        }

        # 显式验证主图 edges 按首次出现顺序保序去重（gen 在 prep 之前保持不变）
        ordered_dag = SimpleNamespace(
            nodes=dag.nodes,
            edges=[("gen:exit_a", "after"), ("prep", "after"), ("gen:exit_b", "after")],
        )
        assert _project(state, ordered_dag)["edges"] == [
            {"from": "gen", "to": "after"},
            {"from": "prep", "to": "after"},
        ]

    @staticmethod
    def test_subgraph_edges_dedup_across_current_and_archived_generations():
        dag = DAG(
            [
                {"id": "gen", "depends_on": [], "task_type": "generator"},
                {"id": "after", "depends_on": ["gen"]},
            ]
        )
        dag.add_nodes(
            [
                {"id": "gen:s1", "depends_on": []},
                {"id": "gen:s2", "depends_on": ["gen:s1"]},
                {"id": "gen:s3", "depends_on": ["gen:s2"]},
            ],
            parent_node_id="gen",
        )
        state = {
            "graph_id": "g2",
            "status": "running",
            "nodes": {
                "gen": _gen_state(1, {"gen:s1": [], "gen:s2": ["gen:s1"], "gen:s3": ["gen:s2"]}),
                "gen:s1": {"gen": 1, "status": "passed", "attempts": 1},
                "gen:s2": {"gen": 1, "status": "passed", "attempts": 1},
                "gen:s3": {"gen": 1, "status": "running", "attempts": 1},
                "after": {"gen": 1, "status": "pending", "attempts": 0},
            },
            "retired_instances": {
                "gen#0": _gen_state(
                    0, {"gen:s0": [], "gen:s1": ["gen:s0"], "gen:s2": ["gen:s1"]}, node_id="gen"
                ),
                "gen:s0#0": {"id": "gen:s0", "gen": 0, "status": "passed", "attempts": 1},
                "gen:s1#0": {"id": "gen:s1", "gen": 0, "status": "passed", "attempts": 1},
                "gen:s2#0": {"id": "gen:s2", "gen": 0, "status": "failed", "attempts": 1},
            },
            "rollback_edges": [],
        }

        proj = _project(state, dag)
        assert proj["subgraphs"][0]["edges"] == [
            {"from": "s1", "to": "s2"},
            {"from": "s2", "to": "s3"},
            {"from": "s0", "to": "s1"},
        ]

    @staticmethod
    def test_retired_keys_with_hash_in_node_id_use_rsplit():
        dag = DAG(
            [
                {"id": "op#v1", "depends_on": []},
                {"id": "gen#1", "depends_on": ["op#v1"], "task_type": "generator"},
            ]
        )
        dag.add_nodes([{"id": "gen#1:sub#2", "depends_on": []}], parent_node_id="gen#1")
        state = {
            "graph_id": "g3",
            "status": "running",
            "nodes": {
                "op#v1": {"gen": 1, "status": "passed", "attempts": 1},
                "gen#1": _gen_state(1, {"gen#1:sub#2": []}),
                "gen#1:sub#2": {"gen": 1, "status": "passed", "attempts": 1},
            },
            "retired_instances": {
                # 缺失 id 字段，依赖 rsplit("#", 1)[0] 保留节点名中的 '#'（含归档 generator 本身）
                "op#v1#0": {"gen": 0, "status": "failed", "attempts": 1},
                "gen#1#0": _gen_state(0, {"gen#1:sub#2": []}),
                "gen#1:sub#2#0": {"gen": 0, "status": "failed", "attempts": 1},
            },
            "rollback_edges": [],
        }

        proj = _project(state, dag)
        assert [r["id"] for r in proj["retired_instances"]] == ["op#v1", "gen#1"]
        assert [(n["id"], n["gen"], n["status"]) for n in proj["subgraphs"][0]["nodes"]] == [
            ("sub#2", 1, "passed"),
            ("sub#2", 0, "failed"),
        ]

    @staticmethod
    def test_sub_parent_index_resolves_legacy_keys_and_skips_empty_parent_id():
        state = {
            "nodes": {"gen": {"subgraph_node_ids": ["gen:s1"]}, "": {"subgraph_node_ids": ["x"]}},
            "retired_instances": {
                "orphan#0": {"subgraph_node_ids": ["orphan:s1"]},
                "empty#0": {"id": "", "subgraph_node_ids": ["empty:s1"]},
                "#0": {"subgraph_node_ids": ["malformed:s1"]},
                "": {"subgraph_node_ids": ["blank:s1"]},
                "valid#0": {"id": "valid", "subgraph_node_ids": ["valid:s1"]},
            },
        }
        assert _sub_parent_index(state) == {
            "gen:s1": "gen",
            "orphan:s1": "orphan",
            "empty:s1": "empty",
            "valid:s1": "valid",
        }
