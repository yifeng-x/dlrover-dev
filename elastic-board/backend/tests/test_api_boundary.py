"""Keep persistence access out of FastAPI handlers and dependencies."""

import ast
from pathlib import Path

from elastic_board import api


def test_api_delegates_storage_access():
    violations = []
    for path in Path(api.__file__).parent.rglob("*.py"):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.Attribute) and node.attr == "store":
                violations.append(f"{path.name}:{node.lineno} direct store access")
            if isinstance(node, (ast.Import, ast.ImportFrom)):
                module = getattr(node, "module", None) or ""
                for alias in node.names:
                    parts = f"{module}.{alias.name}".split(".")
                    if "storage" in parts or "sqlalchemy" in parts:
                        violations.append(f"{path.name}:{node.lineno} persistence import")
    assert not violations, violations
