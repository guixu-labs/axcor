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

"""claims 相交判定测试：精确两类与探测盲区的保守相交。"""

from __future__ import annotations

from workflow_controller.core.workspace import claims_overlap


def test_overlap_hits_bucket_literal_and_same_bucket_shapes() -> None:
    """「目录桶与桶内字面」「同桶前后缀」两类精确命中。"""
    assert claims_overlap("a/**", "a/y")
    assert claims_overlap("a/y", "a/**")
    assert claims_overlap("a/*", "a/y")
    assert claims_overlap("a/*", "a/x/**")


def test_overlap_stays_precise_for_disjoint_specs() -> None:
    """不相交规格不误拒：通配仅在末位时前缀探测已可判定。"""
    assert not claims_overlap("a/*", "b/**")
    assert not claims_overlap("a/**", "b/**")
    assert not claims_overlap("a/x", "b/y")


def test_overlap_conservative_for_mid_wildcard_shapes() -> None:
    """中段通配与空前缀形态不再漏拒：a/x、src/a/x 双方皆命中。"""
    assert claims_overlap("*/x", "a/**")
    assert claims_overlap("src/*/x", "src/a/**")
    assert claims_overlap("**/x", "a/**")


def test_overlap_prefers_false_positive_when_probe_is_blind() -> None:
    """探测盲区宁可误拒：b/y 不真被 */x 覆盖，交由集成期判定作后备。"""
    assert claims_overlap("*/x", "b/y")
