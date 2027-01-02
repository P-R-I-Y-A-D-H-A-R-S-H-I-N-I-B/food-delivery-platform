"""Plan gate: refuse to apply a saved Terraform plan that changes anything outside an allowed set.

    terraform show -json plan.tfplan | python scripts/tf_gate.py '<address regex>'

Prints every change; exits 1 if any resource address does not match the regex (drift elsewhere, or an
accidental destroy, is never applied "along the way" by an on-demand script).
"""

import json
import re
import sys


def gate(plan: dict, allowed: str) -> list[tuple[str, list[str]]]:
    rx = re.compile(allowed)
    changes = [(r["address"], r["change"]["actions"]) for r in plan.get("resource_changes", [])
               if r["change"]["actions"] not in (["no-op"], ["read"])]
    for addr, act in changes:
        print(f"    {'/'.join(act):>15}  {addr}")
    return [c for c in changes if not rx.match(c[0])]


if __name__ == "__main__":
    bad = gate(json.load(sys.stdin), sys.argv[1])
    if bad:
        sys.exit(f"ABORT: plan touches resources outside the allowed set: {bad}. Fix the drift first (terraform plan).")
