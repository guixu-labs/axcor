"""Check that the workspace and kernel declare the same release version."""

import tomllib
from pathlib import Path


def main() -> None:
    """Exit with an actionable error if the release versions differ."""
    root = Path(__file__).resolve().parents[1]
    workspace = tomllib.loads((root / "pyproject.toml").read_text(encoding="utf-8"))
    kernel = tomllib.loads((root / "packages/kernel/pyproject.toml").read_text(encoding="utf-8"))
    workspace_version = workspace["project"]["version"]
    kernel_version = kernel["project"]["version"]
    if workspace_version != kernel_version:
        raise SystemExit(
            f"Release version mismatch: pyproject.toml={workspace_version}, "
            f"packages/kernel/pyproject.toml={kernel_version}. Update both versions and uv.lock."
        )


if __name__ == "__main__":
    main()
