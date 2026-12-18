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

"""会话绑定的持久化、限额与退出语义。"""

import pytest

from workflow_controller.config.settings import SessionConfig
from workflow_controller.driver.protocol import SubscriptionBinding
from workflow_controller.driver.providers import limit_policy, query_status
from workflow_controller.session.events import Event, EventType


def test_subscription_home_round_trip_keeps_original_key(tmp_path):
    """运行期属性与既有落盘字段只保存一份值。"""
    config = SessionConfig(name="worker", codex_subscription_home=str(tmp_path))
    assert config.subscription_home == str(tmp_path)
    config.subscription_home = str(tmp_path / "other")
    saved = config.model_dump()
    assert "subscription_home" not in saved
    assert saved["codex_subscription_home"] == str(tmp_path / "other")
    assert SessionConfig.model_validate(saved).subscription_home == config.subscription_home


def test_retained_login_is_not_rotated_against_another_home(tmp_path):
    """旧订阅登录已离开默认目录时，限额不得污染默认登录。"""
    original = tmp_path / "old"
    current = tmp_path / "default"

    class Providers:
        """模拟默认登录目录已变更的供应商列表。"""

        @staticmethod
        def resolve_provider_binding(index, *, recorded_home=None):
            """优先使用记录的目录，否则返回当前默认目录。"""
            assert index == 0
            return SubscriptionBinding(original if recorded_home == str(original) else current)

    config = SessionConfig(name="worker", provider_index=0, codex_subscription_home=str(original))
    event = Event.create("s", 1, EventType.RATE_LIMIT, {"raw": "quota reached"})
    assert limit_policy(Providers(), config, event, "5h") == (False, "quota reached")


@pytest.mark.parametrize(
    "subscription, recovered, failure",
    [(True, False, "error"), (True, True, None), (False, False, None)],
)
def test_process_exit_only_fails_for_unrecovered_subscription_errors(
    subscription, recovered, failure
):
    """成功步骤清除订阅错误，API 驱动的正常退出仍由自身事件决定。"""
    home = "/subscription" if subscription else None
    events = [Event.create("s", 1, EventType.ERROR, {"error": "temporary failure"})]
    if recovered:
        events.append(Event.create("s", 1, EventType.STEP_FINISH, {"is_error": False}))
    events.append(Event.create("s", 1, EventType.ITERATION_END, {"reason": "proc_exit"}))
    error = ""
    for event in events:
        error, reason = query_status(event, error, subscription_home=home, interrupted=False)
    assert reason == failure
    assert error == ("" if recovered else "temporary failure")
