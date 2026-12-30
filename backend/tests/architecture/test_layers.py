"""Layer boundary tests: import rules are enforced by a test, not by convention.

Rules (master plan §4, ADR-0001):
- `domain` must not import FastAPI, SQLAlchemy, httpx or infrastructure;
- `api` (presentation) must not import `infrastructure` or `services`-level
  storage directly (it talks to application services via DI);
- `services` must not import FastAPI or infrastructure adapters.
"""

import ast
import pathlib

import pytest

SRC_ROOT = pathlib.Path(__file__).resolve().parents[2] / "src"

# What each layer is forbidden to import (module name prefixes).
FORBIDDEN: dict[str, tuple[str, ...]] = {
    "domain": ("fastapi", "sqlalchemy", "httpx", "src.infrastructure", "src.api"),
    "api": ("src.infrastructure", "src.db", "sqlalchemy"),
    "services": ("fastapi", "src.infrastructure", "src.api"),
}


def find_violations(
    root: pathlib.Path, layer: str, forbidden: tuple[str, ...]
) -> list[str]:
    """Collect `relative path → module` pairs violating the layer rule."""
    violations = []
    for path in sorted(root.rglob("*.py")):
        for module in sorted(_imported_modules(path)):
            if module.startswith(forbidden):
                try:
                    display = path.relative_to(SRC_ROOT)
                except ValueError:
                    display = path.relative_to(root.parent)
                violations.append(f"{display} → {module}")
    return violations


def _imported_modules(path: pathlib.Path) -> set[str]:
    """Collect module names imported by a single source file (AST-based)."""
    tree = ast.parse(path.read_text(encoding="utf-8"))
    modules: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            modules.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            modules.add(node.module)
    return modules


@pytest.mark.parametrize("layer, forbidden", FORBIDDEN.items())
def test_layer_does_not_import_forbidden_modules(
    layer: str, forbidden: tuple[str, ...]
) -> None:
    violations = find_violations(SRC_ROOT / layer, layer, forbidden)

    assert not violations, "Нарушение границ слоёв:\n" + "\n".join(violations)


def test_checker_detects_an_intentional_violation(tmp_path: pathlib.Path) -> None:
    """Guard for the checker itself: a file with a forbidden import is caught."""
    bad_layer = tmp_path / "domain"
    bad_layer.mkdir()
    (bad_layer / "bad.py").write_text(
        "import fastapi\nfrom sqlalchemy import select\n", encoding="utf-8"
    )

    violations = find_violations(bad_layer, "domain", FORBIDDEN["domain"])

    expected = str(pathlib.Path("domain") / "bad.py")
    assert violations == [f"{expected} → fastapi", f"{expected} → sqlalchemy"]


def test_checker_passes_a_clean_domain_layer(tmp_path: pathlib.Path) -> None:
    good_layer = tmp_path / "domain"
    good_layer.mkdir()
    (good_layer / "good.py").write_text(
        "from decimal import Decimal\n"
        "from collections.abc import Callable\n"
        "from src.core.clock import UtcNow\n",
        encoding="utf-8",
    )

    assert find_violations(good_layer, "domain", FORBIDDEN["domain"]) == []
