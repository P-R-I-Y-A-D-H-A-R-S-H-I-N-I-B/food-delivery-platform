"""The plan gate used by the on-demand scripts (cdc_up/down, dataform_connect_github)."""

import json
import re
import subprocess
import sys
from pathlib import Path

from tf_gate import gate

ROOT = Path(__file__).resolve().parent.parent
# The regex the CDC scripts really use (read from the script, so this test cannot drift from it).
CDC = re.search(r"^CDC_ADDR_RE='([^']+)'", (ROOT / "scripts" / "cdc_lib.sh").read_text(), re.M).group(1)


def plan(*changes):
    return {"resource_changes": [{"address": a, "change": {"actions": act}} for a, act in changes]}


def test_only_allowed_changes_pass_and_noops_are_ignored():
    p = plan(("google_sql_database_instance.app[0]", ["create"]), ("random_id.cdc_instance[0]", ["create"]),
             ("google_bigquery_dataset.layers[\"gold\"]", ["no-op"]), ("data.google_project.this", ["read"]))
    assert gate(p, CDC) == []


def test_drift_elsewhere_or_a_destroy_is_refused():
    p = plan(("google_sql_database_instance.app[0]", ["delete"]),
             ("google_cloud_run_v2_service.payments_webhook", ["update"]),
             ("google_bigquery_dataset.layers[\"bronze\"]", ["delete", "create"]))
    assert [a for a, _ in gate(p, CDC)] == ["google_cloud_run_v2_service.payments_webhook",
                                              "google_bigquery_dataset.layers[\"bronze\"]"]


def test_lookalike_addresses_do_not_slip_through():
    assert gate(plan(("google_sql_database_instance.app_other[0]", ["create"])), CDC)


def test_cli_exit_code():
    script = ROOT / "scripts" / "tf_gate.py"
    bad = subprocess.run([sys.executable, str(script), CDC], input=json.dumps(plan(("google_x.y", ["create"]))),
                         capture_output=True, text=True)
    good = subprocess.run([sys.executable, str(script), CDC], input=json.dumps(plan()), capture_output=True, text=True)
    assert bad.returncode == 1 and "ABORT" in bad.stderr
    assert good.returncode == 0
