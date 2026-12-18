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

"""Offline OpenCode transcript and file-provenance audit export."""

from __future__ import annotations

__all__ = [
    "OpenCodeAuditSource",
    "export_audit_evidence",
    "export_opencode_audit_evidence",
    "read_opencode_audit_source",
    "write_audit_bundle",
]

import json
import os
import shutil
import sqlite3
import tempfile
from pathlib import Path
from typing import Any

from workflow_controller.plugins.file_provenance.audit_export import build_audit_evidence
from workflow_controller.plugins.file_provenance.store import ProvenanceStore
from workflow_controller.session.audit import AuditSource, read_audit_source

OpenCodeAuditSource = AuditSource
read_opencode_audit_source = read_audit_source

_CAPTURE_CONFIG_WARNING = (
    "Standalone capture ignore and max-file-size settings were not persisted; "
    "coverage values are unknown."
)
_PUBLISHED_FILE_MODE = 0o644


def export_opencode_audit_evidence(
    project: Path,
    root_session_id: str,
    opencode_db: Path,
) -> dict[str, Any]:
    """Build one sift-records v2 package without a running Workflow Controller service."""
    source = read_opencode_audit_source(opencode_db, root_session_id, project)
    return export_audit_evidence(project, source)


def export_audit_evidence(project: Path, source: AuditSource) -> dict[str, Any]:
    """Join the supplied native events to file snapshots owned by this project."""
    project = project.expanduser().resolve()
    try:
        store = ProvenanceStore(project, readonly=True)
        captures = store.list_captures_for_native_sessions(source.session_ids)
        for capture in captures:
            native_session_id = str(capture.get("native_session_id") or "")
            capture["parent_native_session_id"] = source.parent_by_session.get(native_session_id)
            parent_tool_id = source.parent_tool_by_session.get(native_session_id)
            if parent_tool_id:
                capture["attributes"] = {
                    **(capture.get("attributes") or {}),
                    "parent_tool_use_id": parent_tool_id,
                }

        warnings = [*source.warnings, _CAPTURE_CONFIG_WARNING]
        if not captures:
            warnings.append("No file-provenance captures matched the exported sessions.")
        bundle = build_audit_evidence(
            source.session,
            source.events,
            captures,
            store.read_snapshot,
            coverage_warnings=tuple(warnings),
        )
    except sqlite3.Error as exc:
        raise ValueError(f"failed to read provenance database: {exc}") from exc
    if source.producer:
        bundle["producer"] = source.producer
    bundle["coverage"].update(source.coverage)
    return bundle


def write_audit_bundle(bundle: dict[str, Any], target: Path, *, force: bool = False) -> Path:
    """Publish a complete JSON bundle atomically, refusing overwrite by default."""
    target = target.expanduser().resolve()
    target.parent.mkdir(parents=True, exist_ok=True)
    temporary: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=target.parent,
            prefix=f".{target.name}.",
            suffix=".tmp",
            delete=False,
        ) as handle:
            temporary = Path(handle.name)
            json.dump(bundle, handle, ensure_ascii=False, sort_keys=True, indent=2)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        # NamedTemporaryFile creates 0600 by default; normalize so the hardlink,
        # O_EXCL fallback and --force replace paths all publish 0o644.
        os.chmod(temporary, _PUBLISHED_FILE_MODE)
        if force:
            os.replace(temporary, target)
            temporary = None
        else:
            _publish_exclusive(temporary, target)
        directory_fd = os.open(target.parent, os.O_RDONLY)
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)
        return target
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def _publish_exclusive(temporary: Path, target: Path) -> None:
    try:
        os.link(temporary, target)
    except FileExistsError as exc:
        raise FileExistsError(f"output already exists: {target}") from exc
    except OSError:
        # Some filesystems do not support hard links. Preserve the
        # no-overwrite contract with an exclusive create fallback.
        target_fd: int | None = None
        created_target = False
        try:
            target_fd = os.open(
                target,
                os.O_WRONLY | os.O_CREAT | os.O_EXCL,
                _PUBLISHED_FILE_MODE,
            )
            created_target = True
            destination = os.fdopen(target_fd, "wb")
            target_fd = None
            with destination, open(temporary, "rb") as source:
                shutil.copyfileobj(source, destination)
                destination.flush()
                os.fsync(destination.fileno())
            # os.open mode is masked by umask; reset to the canonical
            # published mode so the fallback path matches hardlink/force.
            os.chmod(target, _PUBLISHED_FILE_MODE)
        except FileExistsError as exc:
            raise FileExistsError(f"output already exists: {target}") from exc
        except Exception:
            if target_fd is not None:
                os.close(target_fd)
            if created_target:
                target.unlink(missing_ok=True)
            raise
