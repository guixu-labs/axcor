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

import json
import tempfile
import unittest
from pathlib import Path

import yaml

from workflow_controller.core.runs import RunRecord
from workflow_controller.plugin.run_driver import (
    EmitEvent,
    RestartPolicy,
    RestartSession,
    RunWorld,
    SessionActivated,
    SessionOutcomeNotification,
    StartSession,
)
from workflow_controller.plugins.graph import translator
from workflow_controller.plugins.graph.driver import verdicts
from workflow_controller.plugins.graph.driver.engine import (
    GraphDriver,
    IntegrateScope,
    NodeActivity,
)
from workflow_controller.plugins.graph.driver.state import GraphState
from workflow_controller.session.events import SessionOutcome


class StructuredVerdictTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="verdict-test-")
        self.root = Path(self.tmp.name)
        self.expected = verdicts.binding("g1", 0, "a", 1)

    def tearDown(self):
        self.tmp.cleanup()

    def receipt(self, **updates):
        return json.dumps(
            {
                "schema": verdicts.SCHEMA,
                **self.expected,
                "verdict": "pass",
                "reason": "PASS:1, FAIL:0; all required checks passed",
                **updates,
            }
        )

    def driver(self, workspace=False, initial=None):
        path = self.root / "wf.yaml"
        cfg = {
            "workflow": "wf",
            "nodes": [
                {
                    "id": "a",
                    "task_type": "agent",
                    "acceptance": {
                        "enabled": True,
                        "type": "agent",
                        "max_retries": 0,
                        "verdict_format": "json",
                        "verifier_prompt": "Verify every artifact and every acceptance requirement.",
                    },
                }
            ],
        }
        if workspace:
            cfg["traceback"] = {"enabled": True, "mode": "workspace"}
        path.write_text(yaml.safe_dump(cfg))
        program = translator.translate_program(path, {}, None)
        state = GraphState("g1", program.workflow, program.dag.all_ids(), initial_data=initial)
        return GraphDriver(
            graph_id="g1",
            program=program,
            state=state,
            work_dir=self.root,
            yaml_path=path,
            options={},
        )

    def act(self, driver):
        a = NodeActivity(
            node_id="a",
            phase="verify_running",
            attempt=1,
            session_id="v1",
            verify_sid="v1",
            verify={"verify_type": "agent"},
        )
        driver._nodes["a"] = a
        driver._state.set_node_status("a", "running")
        return a

    def test_json_counts_do_not_change_the_explicit_verdict(self):
        got, errors = verdicts.parse(self.receipt(), self.expected)
        self.assertEqual(errors, [])
        self.assertEqual(got["verdict"], "pass")
        got, errors = verdicts.parse(
            self.receipt(verdict="fail", reason="FAIL:0 but a required artifact is missing"),
            self.expected,
        )
        self.assertEqual(got["verdict"], "fail")

    def test_wrong_identity_types_and_all_format_errors_are_rejected_together(self):
        bad = json.loads(self.receipt())
        bad.update(
            graph_id="other", generation=1, node_id="other", attempt=True, verdict="PASS", reason=""
        )
        got, errors = verdicts.parse(json.dumps(bad), self.expected)
        self.assertIsNone(got)
        self.assertEqual(len(errors), 6)
        self.assertIsNone(verdicts.parse("PASS", self.expected)[0])
        self.assertIsNone(verdicts.parse(self.receipt() + "\nPASS", self.expected)[0])

    def test_duplicate_json_fields_and_ambiguous_objects_are_rejected(self):
        self.assertIsNone(
            verdicts.parse(self.receipt()[:-1] + ',"verdict":"fail"}', self.expected)[0]
        )
        self.assertIsNone(verdicts.parse("[]", self.expected)[0])
        self.assertEqual(
            verdicts.parse("```json\n" + self.receipt() + "\n```", self.expected)[1], []
        )

    def test_same_session_corrects_format_without_reexecuting_the_node(self):
        d = self.driver()
        a = self.act(d)
        actions = []
        d._judge_verify(a, "Report: all passed; FAIL:0", actions)
        restarts = [x for x in actions if isinstance(x, RestartSession)]
        self.assertEqual(len(restarts), 1)
        self.assertEqual(restarts[0].session_id, "v1")
        self.assertEqual(restarts[0].policy, RestartPolicy.CONTINUE)
        self.assertFalse(any(isinstance(x, StartSession) for x in actions))
        self.assertEqual(d._state.retries("a"), 0)
        self.assertIn("不要重新编译", restarts[0].spec_override.prompt)
        actions = []
        d._judge_verify(a, self.receipt(), actions)
        self.assertEqual(d._state.status("a"), "passed")
        history = [
            x for x in actions if isinstance(x, EmitEvent) and x.event_type == "node_history"
        ]
        self.assertTrue(
            any(x.data.get("verify_receipt", {}).get("verdict") == "pass" for x in history)
        )

    def test_invalid_format_never_becomes_success_and_budget_survives_recovery(self):
        d = self.driver()
        a = self.act(d)
        for _ in range(verdicts.MAX_CORRECTIONS):
            d._judge_verify(a, "PASS", [])
        state = d._state.snapshot()
        restored = self.driver(initial=state)
        a = self.act(restored)
        actions = []
        restored._judge_verify(a, "PASS", actions)
        self.assertFalse(any(isinstance(x, RestartSession) for x in actions))
        self.assertEqual(restored._state.status("a"), "failed")
        self.assertEqual(restored._state.verdict_protocol("a")["corrections"], 3)

    def test_structured_pass_still_requires_scope_integration(self):
        d = self.driver(workspace=True)
        a = self.act(d)
        a.workspace_scope_id = "scope-a"
        actions = []
        d._judge_verify(a, self.receipt(), actions)
        self.assertTrue(any(isinstance(x, IntegrateScope) for x in actions))
        self.assertEqual(d._state.status("a"), "running")
        self.assertEqual(a.pass_verify["verify_receipt"]["verdict"], "pass")

    def test_dispatch_composes_business_criteria_and_bound_receipt_protocol(self):
        d = self.driver()
        a = self.act(d)
        actions = []
        d._enter_verify(a, actions)
        prompts = [x.spec.prompt for x in actions if isinstance(x, StartSession)]
        self.assertEqual(len(prompts), 1)
        self.assertIn("Verify every artifact", prompts[0])
        self.assertIn(verdicts.SCHEMA, prompts[0])
        self.assertIn('"attempt": 1', prompts[0])
        self.assertIn('"node_id": "a"', prompts[0])

    def test_real_driver_notifications_complete_one_same_verifier_session(self):
        d = self.driver()
        world = RunWorld(
            run=RunRecord(
                run_id="r1", program_ref=str(self.root / "wf.yaml"), format="graph-yaml@1"
            ),
            sessions=(),
        )
        d.decide(world, [])
        d.decide(world, [SessionActivated(session_id="e1", context="node=a", ok=True)])

        def finished(sid, text):
            return SessionOutcomeNotification(
                SessionOutcome(
                    session_id=sid,
                    kind="completed",
                    stop_reason=None,
                    last_error=None,
                    result_digest=text,
                    iteration=1,
                    context=None,
                )
            )

        actions = d.decide(world, [finished("e1", "DONE")])
        self.assertTrue(
            any(isinstance(x, StartSession) and verdicts.SCHEMA in x.spec.prompt for x in actions)
        )
        d.decide(world, [SessionActivated(session_id="v1", context="node=a/verify", ok=True)])
        actions = d.decide(world, [finished("v1", "PASS")])
        self.assertTrue(
            any(isinstance(x, RestartSession) and x.session_id == "v1" for x in actions)
        )
        d.decide(world, [SessionActivated(session_id="v1", context="node=a/verify", ok=True)])
        d.decide(world, [finished("v1", self.receipt())])
        self.assertEqual(d._state.status("a"), "passed")

    def test_timeout_continuation_keeps_the_receipt_binding(self):
        d = self.driver()
        a = self.act(d)
        a.timer_delay_s = 60
        actions = []
        d._on_member_timeout(a, actions)
        restarts = [x for x in actions if isinstance(x, RestartSession)]
        self.assertEqual(len(restarts), 1)
        self.assertEqual(restarts[0].session_id, "v1")
        self.assertIn(verdicts.SCHEMA, restarts[0].spec_override.prompt)
        self.assertIn('"attempt": 1', restarts[0].spec_override.prompt)

    def test_valid_fail_keeps_the_actual_failure_reason(self):
        d = self.driver()
        a = self.act(d)
        actions = []
        d._judge_verify(a, self.receipt(verdict="fail", reason="required result missing"), actions)
        self.assertEqual(d._state.status("a"), "failed")
        self.assertFalse(any(isinstance(x, RestartSession) for x in actions))
        rows = [
            x.data for x in actions if isinstance(x, EmitEvent) and x.event_type == "node_history"
        ]
        self.assertTrue(
            any(
                x.get("verify_receipt", {}).get("reason") == "required result missing" for x in rows
            )
        )

    def test_text_mode_retains_previous_protocol(self):
        """旧版验收无需新增配置，保留 PASS 结论。"""
        d = self.driver()
        a = self.act(d)
        del d._dag_node("a")["acceptance"]["verdict_format"]
        actions = []
        d._judge_verify(a, "PASS", actions)
        self.assertEqual(d._state.status("a"), "passed")
        self.assertFalse(any(isinstance(x, RestartSession) for x in actions))
