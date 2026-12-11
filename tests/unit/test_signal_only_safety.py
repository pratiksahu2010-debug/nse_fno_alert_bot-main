"""Static regression guard for the signal-only broker boundary."""
import ast
from pathlib import Path
import re

APP_ROOT = Path(__file__).resolve().parents[2] / "app"
FORBIDDEN_ORDER_NAMES = {
    "place_order", "placeorder", "modify_order", "modifyorder",
    "cancel_order", "cancelorder", "submit_order", "submitorder",
    "create_order", "createorder", "execute_order", "executeorder",
    "exit_order", "exitorder", "order_place", "orderplace",
}
ORDER_ENDPOINT = re.compile(
    r"/(?:v[0-9]+/)?(?:orders?(?:/|$)|place[-_]order|modify[-_]order|cancel[-_]order)",
    re.IGNORECASE,
)


def test_application_has_no_order_execution_methods_calls_or_endpoints():
    violations = []
    for path in sorted(APP_ROOT.rglob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                if node.name.lower() in FORBIDDEN_ORDER_NAMES:
                    violations.append(f"{path}: defines {node.name}")
            elif isinstance(node, ast.Call):
                function = node.func
                name = (
                    function.attr if isinstance(function, ast.Attribute)
                    else function.id if isinstance(function, ast.Name)
                    else ""
                )
                if name.lower() in FORBIDDEN_ORDER_NAMES:
                    violations.append(f"{path}: calls {name}")
            elif isinstance(node, ast.Constant) and isinstance(node.value, str):
                if ORDER_ENDPOINT.search(node.value):
                    violations.append(f"{path}: contains order endpoint {node.value!r}")
    assert not violations, "Signal-only safety boundary violated:\n" + "\n".join(violations)
