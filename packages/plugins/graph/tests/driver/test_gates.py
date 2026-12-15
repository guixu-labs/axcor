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

"""验收判定协议单测：三级判定、进程结局分类与重试/回滚去向（无 asyncio）。"""

from __future__ import annotations

import pytest

from workflow_controller.plugins.graph.driver.gates import (
    classify_process_exit,
    has_explicit_verdict,
    judge_verdict_last_line,
    judge_verify_output,
    parse_verifier_verdict,
    retry_or_exhaust,
    script_verify_reason,
)


class TestTier1LastLineKeyword:
    @staticmethod
    def test_last_line_pass():
        assert judge_verdict_last_line("验收过程……\n各项检查完成\nPASS") is True

    @staticmethod
    def test_last_line_failed():
        assert judge_verdict_last_line("……\nFAILED") is False

    @staticmethod
    def test_last_line_chinese_neg_first():
        # 「不通过」含「通过」——负面词必须优先
        assert judge_verdict_last_line("检查完成\n验收不通过") is False

    @staticmethod
    def test_last_line_chinese_pos():
        assert judge_verdict_last_line("检查完成\n验收通过") is True

    @staticmethod
    def test_last_line_chinese_neg():
        assert judge_verdict_last_line("……\n未通过") is False

    @staticmethod
    def test_last_line_mixed_desc():
        # 描述行不算（13 failed 在中间），最后一行 PASS 命中
        assert judge_verdict_last_line("13 tests / 0 passed / 13 failed\n分析……\nPASS") is True

    @staticmethod
    def test_empty():
        assert judge_verdict_last_line("") is None
        assert judge_verdict_last_line("\n \n") is None

    @staticmethod
    def test_no_keyword():
        assert judge_verdict_last_line("详见报告 docs/x.md") is None

    @staticmethod
    def test_zero_failure_phrases_fall_through_to_next_tier():
        # 「0 failed」是对失败的否定：一级不判失败；stats 行非整行 verdict → 三级后备 agent
        assert judge_verdict_last_line("All 13 tests passed, 0 failed") is None
        assert judge_verdict_last_line("No failures detected") is None
        assert judge_verify_output("All 13 tests passed, 0 failed") is None
        # 复数/冒号/前置零的变体（failures: 0 / 0 fails）同样放行
        assert judge_verdict_last_line("tests: 42, failures: 0") is None
        assert judge_verdict_last_line("tests: 42, 0 fails") is None

    @staticmethod
    def test_english_keywords_match_on_word_boundary():
        # password 不是 pass；failures / fails 与 failed 同为负面
        assert judge_verdict_last_line("password reset done") is None
        assert judge_verdict_last_line("no password found") is None
        assert judge_verdict_last_line("cannot password reset") is None
        assert judge_verdict_last_line("13 tests / 0 passed / 13 failed") is False
        assert judge_verdict_last_line("1 failed, 2 passed") is False
        assert judge_verdict_last_line("verification PASSED") is True
        # 零失败放行不放过真实失败数
        assert judge_verdict_last_line("failures: 2") is False
        assert judge_verdict_last_line("0 failures, 1 failed") is False

    @staticmethod
    def test_negated_pass_phrases_return_false():
        negated = (
            "cannot PASS",
            "can't pass",
            "NOT PASS",
            "not passed",
            "did not pass",
            "tests did not pass",
            "didn't pass",
            "doesn't pass",
            "don't pass",
            "no pass",
            "0 passed",
            "0 tests passed",
            "0/5 passed",
            "passed: 0",
            "0 passed, 0 failed",
            "无法通过",
            "尚未通过",
            "未通过",
            "不能通过",
            "尚未 PASS",
            "0个通过",
            "验收结论：无法通过",
            "检查完毕\n尚未通过",
        )
        for sample in negated:
            assert judge_verdict_last_line(sample) is False, sample

    @staticmethod
    def test_non_negated_positive_lines_still_pass():
        positives = (
            "10 passed",
            "10 tests passed",
            "10/10 passed",
            "step-0 passed",
            "step 0 passed",
            "gen 0 passed",
            "device 0 passed",
            "#0 passed",
            "rc=0 passed",
            "exit 0 passed",
            "node0 passed",
            "节点0通过",
            "阶段 0 通过",
            "该项无需通过此检查，验收通过",
            "10个通过",
            "no issue, PASS",
            "not bad, PASS",
        )
        for sample in positives:
            assert judge_verdict_last_line(sample) is True, sample

    @staticmethod
    def test_multiple_zero_failure_phrases_strip_completely():
        for sample in (
            "10 passed, 0 failed, 0 failures",
            "0 failed, 0 failures",
            "0 failed, no failures",
            "failed: 0, failures=0, zero failures, 0 个失败",
        ):
            assert judge_verdict_last_line(sample) is None, sample
        for sample in (
            "0 failed, 1 failed",
            "0 failed, 1 failure",
            "0 failures, 10个失败",
            "3 failures: 0 warnings",
            "3 failures 0 skipped",
            "1.0 失败",
        ):
            assert judge_verdict_last_line(sample) is False, sample


class TestTier2FullLineVerdict:
    @staticmethod
    def test_stats_line_not_verdict():
        # 「10 passed, 0 failed」非独立整行 verdict，不参与
        assert parse_verifier_verdict("10 passed, 0 failed") is False

    @pytest.mark.parametrize(
        "text",
        [
            "PASS",
            "PASSED",
            "  PASS  ",
            "通过",
            "PASS\n补充说明",
            "说明\nPASS",
            "10 passed, 0 failed\nPASS",
            "Previously failed check is now fixed.\nPASS",
        ],
    )
    def test_verdict_pass(self, text):
        assert parse_verifier_verdict(text) is True

    @pytest.mark.parametrize(
        "text",
        [
            "cannot PASS",
            "NOT PASS",
            "did not pass",
            "0 passed",
            "尚未 PASS",
            "尚未通过",
            "无法通过",
            "未通过",
            "no pass",
            "FAILED",
            "FAIL",
            "PASSED\nFAILED",
            "",
            "验收结果：失败",
            "maybe pass, not sure",
        ],
    )
    def test_verdict_fail(self, text):
        assert parse_verifier_verdict(text) is False


class TestJudgeVerifyOutput:
    @staticmethod
    def test_tier1_hit():
        assert judge_verify_output("检查完成\nPASS") is True

    @staticmethod
    def test_explicit_fail_is_false():
        # tier1 不命中、tier2 有明确 FAIL 行 → 直接失败（不触发兜底）
        assert judge_verify_output("检查过程……\nFAIL\n结论见上") is False

    @staticmethod
    def test_no_verdict_needs_fallback():
        # 无任何 verdict 行 → None（宿主起兜底 agent）
        assert judge_verify_output("检查完成，判定见上") is None

    @staticmethod
    def test_empty_needs_fallback():
        assert judge_verify_output("") is None

    @staticmethod
    def test_negated_pass_tier1_and_tier2_reject_false_positive():
        assert judge_verify_output("checks done\ncannot PASS") is False
        assert judge_verify_output("checks done\n0 passed, 0 failed") is False
        assert judge_verify_output("checks done\n无法通过") is False
        assert judge_verify_output("checks done\n尚未通过\n详见报告") is False
        assert has_explicit_verdict("cannot PASS") is True
        assert has_explicit_verdict("尚未通过") is True
        # 统计行（0 passed）与非独立否定句（did not pass）不改变二级整行 verdict 约定
        assert has_explicit_verdict("0 passed") is False
        assert has_explicit_verdict("did not pass") is False
        assert judge_verify_output("0 passed\n10 passed, 0 failed") is None
        assert judge_verify_output("PASS\n3 failures: 0 warnings") is False

    @staticmethod
    def test_multiple_zero_failures_fall_through_to_tier2_pass():
        assert judge_verify_output("PASS\n10 passed, 0 failed, 0 failures") is True


class TestClassifyProcessExit:
    @staticmethod
    def test_ok():
        assert classify_process_exit(0, False, None) == "ok"

    @staticmethod
    def test_timeout():
        assert classify_process_exit(-15, True, "plane_killed") == "timeout"

    @staticmethod
    def test_spawn_failed():
        assert classify_process_exit(-1, False, "spawn_failed") == "spawn_failed"

    @staticmethod
    def test_plane_killed_is_stopped():
        assert classify_process_exit(-15, False, "plane_killed") == "stopped"

    @staticmethod
    def test_external_signal_is_signaled():
        # SIGHUP 死亡的 -1 与起动失败区分开
        assert classify_process_exit(-1, False, None) == "signaled"

    @staticmethod
    def test_nonzero_exit_is_failed():
        assert classify_process_exit(2, False, None) == "failed"


class TestRetryOrExhaust:
    @staticmethod
    def test_within_retries():
        assert retry_or_exhaust(1, 2, "stop", "", 0) == "retry"

    @staticmethod
    def test_exhaust_continue():
        assert retry_or_exhaust(3, 2, "continue", "", 0) == "continue"

    @staticmethod
    def test_exhaust_rollback_with_budget():
        assert retry_or_exhaust(3, 2, "rollback", "A", 1) == "rollback"

    @staticmethod
    def test_rollback_budget_exhausted_fails():
        assert retry_or_exhaust(3, 2, "rollback", "A", 0) == "fail"

    @staticmethod
    def test_rollback_without_target_fails():
        assert retry_or_exhaust(3, 2, "rollback", "", 5) == "fail"

    @staticmethod
    def test_stop_fails():
        assert retry_or_exhaust(3, 2, "stop", "", 5) == "fail"


class TestScriptVerifyReason:
    @staticmethod
    def test_pass_reason():
        assert script_verify_reason("ls foo", 0) == "验收通过: `ls foo`"

    @staticmethod
    def test_fail_reason_with_output_tail():
        reason = script_verify_reason("grep -q x f", 1, "no match")
        assert reason == "验收脚本失败 (exit 1): `grep -q x f`（输出: no match）"

    @staticmethod
    def test_fail_reason_without_tail():
        assert "（输出" not in script_verify_reason("false", 1, "")
