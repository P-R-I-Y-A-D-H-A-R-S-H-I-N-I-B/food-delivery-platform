"""Print a Looker Studio Linking API URL that creates the platform report with every gold table already
attached as a data source (Phase 7 dashboard, docs/dashboard.md). Opening it in the browser creates a new report
in YOUR Looker Studio account, in edit mode: only the charts are left to place.

    source env.sh && python scripts/looker_link.py

The project ID comes from GCP_PROJECT_ID at run time, so it is never written into the repo.
Docs: https://developers.google.com/looker-studio/integrate/linking-api (c.reportId omitted = blank report).
"""

import os
import sys
from urllib.parse import urlencode

TABLES = [  # (alias name shown in Looker Studio, dataset, table)
    ("Pipeline health", "fd_gold", "pipeline_health_daily"),
    ("Payments daily", "fd_gold", "payments_daily"),
    ("Weather daily city", "fd_gold", "weather_daily_city"),
    ("Restaurant menu summary", "fd_gold", "restaurant_menu_summary"),
    ("BigQuery cost daily", "fd_gold", "bq_cost_daily"),
]


def link(project: str) -> str:
    params = {"c.mode": "edit", "r.reportName": "Food delivery platform (GCP portfolio)"}
    for i, (name, dataset, table) in enumerate(TABLES):
        p = f"ds.ds{i}."
        params |= {p + "connector": "bigQuery", p + "datasourceName": name, p + "type": "TABLE",
                   p + "projectId": project, p + "datasetId": dataset, p + "tableId": table,
                   p + "billingProjectId": project}
    return "https://lookerstudio.google.com/reporting/create?" + urlencode(params)


if __name__ == "__main__":
    project = os.environ.get("GCP_PROJECT_ID")
    if not project:
        sys.exit("GCP_PROJECT_ID not set: run `source env.sh` first")
    print(link(project))
