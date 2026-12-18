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

"""初始化配置与首次执行时采用的默认值。"""

DEFAULT_WORKER = "claude_sdk"
DEFAULT_REVIEW_MODEL = "claude-opus-4-6"


def provider_environment(deepseek_key: str, anthropic_key: str) -> dict[str, str]:
    """由安装配置生成各供应商识别的环境变量。"""
    return {"DEEPSEEK_API_KEY": deepseek_key, "ANTHROPIC_API_KEY": anthropic_key}
