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

"""内核自有的 JSON Schema 权威——导出侧自校验与随包分发读同一份文本。

workflow-bundle v1：随导出包分发（``workflow.schema.json``），insight 同源校验，不在任何地方
镜像或从服务拉取。run-state-manifest v1：``state.tar.gz`` 里 ``manifest.json`` 的结构约定，
只有清单有 Schema；导出侧不校验（产出即约定），恢复侧（B3）校验。
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

_SCHEMA_DIR = Path(__file__).parent

WORKFLOW_BUNDLE_SCHEMA_TEXT = (_SCHEMA_DIR / "workflow-bundle.v1.schema.json").read_text(
    encoding="utf-8"
)
WORKFLOW_BUNDLE_SCHEMA: dict[str, Any] = json.loads(WORKFLOW_BUNDLE_SCHEMA_TEXT)

RUN_STATE_MANIFEST_SCHEMA_TEXT = (_SCHEMA_DIR / "run-state-manifest.v1.schema.json").read_text(
    encoding="utf-8"
)
RUN_STATE_MANIFEST_SCHEMA: dict[str, Any] = json.loads(RUN_STATE_MANIFEST_SCHEMA_TEXT)
