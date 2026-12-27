"""Prevent new consumers from importing concrete storage technology."""

import ast
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
COMPOSITION_ROOTS = frozenset(
    {
        "screening.cli",
        "src.service.query_cli",
        "src.service.database",
        "screening.quality.cli",
        "screening.quality.download",
        "screening.quality.market_download",
        "screening.quality.foreign_inventory",
    }
)
SDK = frozenset({"duckdb", "boto3", "botocore"})


def module_name(path: Path) -> str:
    """Compute the absolute module name, including package initializer context."""
    return ".".join(path.relative_to(ROOT).with_suffix("").parts)


def dependencies(path: Path) -> set[str]:
    """Extract absolute imports, including relative and local function imports."""
    result = set()
    package = module_name(path).split(".")[:-1]
    for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
        if isinstance(node, ast.Import):
            result.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            prefix = package[: len(package) - node.level + 1] if node.level else []
            base = ".".join([*prefix, *([node.module] if node.module else [])])
            result.add(base)
            result.update(f"{base}.{alias.name}" for alias in node.names)
    return result


def violations(module: str, imports: set[str]) -> list[str]:
    """Check the exact sanctioned composition roots and layer dependencies."""
    errors = []
    for dep in imports:
        root = dep.split(".")[0]
        if module.startswith("src.service.interface."):
            if not dep.startswith("src.service.interface") and root not in sys.stdlib_module_names:
                errors.append(dep)
        elif module.startswith("src.service.provider."):
            if root == "screening" or dep.startswith("src.service.database"):
                errors.append(dep)
        elif module not in COMPOSITION_ROOTS and (
            root in SDK or dep.startswith(("src.service.provider", "src.service.database"))
        ):
            errors.append(dep)
    return errors


class BoundaryTest(unittest.TestCase):
    """Architecture checks run without either database SDK."""

    def test_imports__all_layers_and_exact_composition_roots(self) -> None:
        """The sanctioned roots are immutable, not inferred from entrypoint names."""
        modules = [
            *ROOT.joinpath("screening").rglob("*.py"),
            *ROOT.joinpath("src/service").rglob("*.py"),
        ]
        for path in modules:
            name = module_name(path)
            with self.subTest(module=name):
                self.assertEqual(violations(name, dependencies(path)), [])

    def test_violations__reject_provider_leaks(self) -> None:
        """Verify the test itself rejects direct, factory and SDK imports."""
        for dep in ("src.service.provider.database.duckdb", "src.service.database", "duckdb"):
            self.assertEqual(violations("screening.workflow", {dep}), [dep])
        self.assertEqual(
            violations("src.service.interface.database.store", {"screening.model"}),
            ["screening.model"],
        )
