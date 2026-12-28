"""Static AST tests enforce service/interface/provider boundaries, including nested imports."""

import ast
import importlib.util
import sys
from pathlib import Path

COMPOSITION: str = "market_momentum.cli"


def _imports(source: str, module: str) -> set[str]:
    names = set()
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Import):
            names.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            if node.level:
                parent = module.rpartition(".")[0]
                base = importlib.util.resolve_name("." * node.level + (node.module or ""), parent)
            else:
                base = node.module or ""
            names.add(base)
            names.update(f"{base}.{alias.name}" for alias in node.names)
        elif (isinstance(node, ast.Name) and node.id == "__import__") or (
            isinstance(node, ast.Attribute) and node.attr in {"import_module", "__import__"}
        ):
            names.add("<dynamic-import>")
    return names


def _violations(module: str, source: str) -> set[str]:
    names = _imports(source, module)
    if module == COMPOSITION:
        return {"<dynamic-import>"} & names
    if module == "market_momentum.__main__":
        allowed = (COMPOSITION,)
    elif module.startswith("market_momentum."):
        allowed = ("market_momentum", "market_data.interface", "service.interface")
    elif module.startswith("market_data.interface."):
        allowed = ("market_data.interface", "service.interface")
    elif module.startswith("market_data.provider."):
        allowed = ("market_data.interface", "market_data.lib")
    else:
        allowed = ()
    forbidden = {"<dynamic-import>", "builtins.__import__", "importlib.import_module"}
    if module != "market_momentum.__main__":
        forbidden |= {COMPOSITION, "market_momentum.__main__"}
    return {name for name in names if (
        any(name == item or name.startswith(item + ".") for item in forbidden)
        or (name.split(".")[0] not in sys.stdlib_module_names
            and not any(name == base or name.startswith(base + ".") for base in allowed))
    )}


def test_violations__real_source_dependency_direction(repository_root: Path) -> None:
    """Scenario: enforce static dependency graph.
    Given: all production Python modules under market_momentum and market_data.
    When: recursively parse AST imports.
    Then: zero dependency violations.
    Test Condition: only exact CLI composition root can import concrete providers.
    """
    findings = {}
    for package in ("market_momentum", "market_data"):
        for path in (repository_root / package).rglob("*.py"):
            module = ".".join(path.relative_to(repository_root).with_suffix("").parts)
            findings[module] = _violations(module, path.read_text())
    assert not {module: names for module, names in findings.items() if names}


def test_violations__nested_relative_and_dynamic_imports() -> None:
    """Scenario: reject bypasses but allow sanctioned adjacent boundaries.
    Given: absolute/relative, nested, aliased dynamic and root imports.
    When: check source specimens against the dependency graph.
    Then: forbidden cases have violations; allowed cases are empty.
    Test Condition: rejection protects upstream ports and prevents composition re-exports.
    """
    cases = (
        ("market_momentum.workflow", "def work():\n from market_data.provider import yahoo"),
        ("market_momentum.workflow", "import opentelemetry.sdk"),
        ("market_data.interface.history", "from ..provider import yahoo"),
        ("market_data.provider.yahoo", "import market_momentum.scanner"),
        ("market_data.provider.yahoo", "from . import csv_history"),
        ("market_momentum.other", "__import__('market_data.provider.yahoo')"),
        ("market_momentum.other", "from service.provider.telemetry import stdlib_json"),
        ("market_momentum.workflow", "from market_momentum import cli"),
        ("market_momentum.workflow", "import market_momentum.__main__"),
        ("market_momentum.workflow", "from importlib import import_module as load"),
        ("market_momentum.workflow", "from builtins import __import__ as load"),
    )
    for module, source in cases:
        assert _violations(module, source)
    assert not _violations("market_momentum.workflow", "from market_data.interface import history")
    assert not _violations(COMPOSITION, "from market_data.provider import yahoo")
    assert not _violations("market_momentum.scanner", "from .policy import Policy")
    assert not _violations("market_data.provider.yahoo", "from market_data.lib import snapshot")
    assert not _violations("market_momentum.__main__", "from market_momentum.cli import main")
