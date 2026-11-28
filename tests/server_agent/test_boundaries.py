"""The event agent imports no other service."""

import ast
from pathlib import Path

import mcp_harness.server_agent

ALLOWED = ("mcp_harness.contract", "mcp_harness.telemetry", "mcp_harness.server_agent")


def _first_party_imports(source: Path) -> set[str]:
    modules: set[str] = set()
    for node in ast.walk(ast.parse(source.read_text(encoding="utf-8"))):
        if isinstance(node, ast.Import):
            modules.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module is not None:
            prefix = f"{node.module}." if node.module == "mcp_harness" else ""
            modules.update(f"{prefix}{alias.name}" for alias in node.names)
            modules.add(node.module)
    return {name for name in modules if name.startswith("mcp_harness.")}


def test_server_agent_imports_only_contract_and_telemetry() -> None:
    package = Path(mcp_harness.server_agent.__file__).parent
    sources = sorted(package.glob("*.py"))
    assert len(sources) >= 5
    imported = set[str]().union(*(_first_party_imports(path) for path in sources))
    assert imported
    assert all(name.startswith(ALLOWED) for name in imported), imported
