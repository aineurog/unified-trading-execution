"""Package boundary tests for the CCXT adapter.

The core distribution must import with CCXT absent, so nothing at module level
may import the vendor SDK. These tests enforce that boundary and the packaging
that ships the adapter.
"""

from __future__ import annotations

import ast
import subprocess
import sys
import tomllib
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[4]
CORE_PKG = REPO_ROOT / "packages" / "core" / "src" / "unified_trading_execution"
CCXT_SRC = CORE_PKG / "ccxt"


def test_package_import_does_not_load_vendor_sdk() -> None:
    code = (
        "import sys\n"
        "import unified_trading_execution.ccxt\n"
        "assert 'ccxt' not in sys.modules, 'adapter package loaded the vendor SDK eagerly'\n"
    )
    result = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
    assert result.returncode == 0, result.stderr


def test_no_module_level_vendor_import() -> None:
    for path in sorted(CCXT_SRC.rglob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for node in tree.body:
            if isinstance(node, ast.Import):
                names = [alias.name for alias in node.names]
            elif isinstance(node, ast.ImportFrom):
                names = [node.module or ""]
            else:
                continue
            for name in names:
                assert not (name == "ccxt" or name.startswith("ccxt.")), (
                    f"{path.relative_to(REPO_ROOT)} imports the vendor SDK at module level"
                )


def test_core_extra_pins_ccxt() -> None:
    data = tomllib.loads((REPO_ROOT / "packages" / "core" / "pyproject.toml").read_text())
    extras = data["project"]["optional-dependencies"]
    assert extras["ccxt"] == ["ccxt==4.5.95"]
    assert "ccxt==4.5.95" in extras["all"]


def test_harness_ships_no_python_packages() -> None:
    data = tomllib.loads((REPO_ROOT / "packages" / "adapter-ccxt" / "pyproject.toml").read_text())
    assert data["tool"]["setuptools"]["packages"] == []


def test_harness_pins_the_same_ccxt_release_as_the_extra() -> None:
    core = tomllib.loads((REPO_ROOT / "packages" / "core" / "pyproject.toml").read_text())
    harness = tomllib.loads(
        (REPO_ROOT / "packages" / "adapter-ccxt" / "pyproject.toml").read_text()
    )
    pin = core["project"]["optional-dependencies"]["ccxt"][0]
    assert pin in harness["project"]["dependencies"]


def test_release_docs_describe_the_pinned_extra() -> None:
    core = tomllib.loads((REPO_ROOT / "packages" / "core" / "pyproject.toml").read_text())
    pin = core["project"]["optional-dependencies"]["ccxt"][0]

    guide = (REPO_ROOT / "docs" / "platforms" / "ccxt.md").read_text(encoding="utf-8")
    installation = (REPO_ROOT / "docs" / "installation.md").read_text(encoding="utf-8")
    platform_index = (REPO_ROOT / "docs" / "platforms" / "index.md").read_text(encoding="utf-8")
    nav = (REPO_ROOT / "mkdocs.yml").read_text(encoding="utf-8")
    readme = (REPO_ROOT / "README.md").read_text(encoding="utf-8")

    assert pin in guide
    assert "unified-trading-execution[ccxt]" in installation
    assert "unified-trading-execution[ccxt]" in readme
    assert "platforms/ccxt.md" in nav
    assert "ccxt.md" in platform_index
