"""Print a Data Studio (formerly Looker Studio) Linking API URL that creates the platform report in edit mode
with the first gold table (pipeline_health_daily) already attached. The other gold tables are added in the report
(Resource -> Manage added data sources -> Add a data source), see docs/dashboard.md.

    source env.sh && python scripts/looker_link.py

Why only one: without a template report (c.reportId) the Linking API uses Data Studio's default report, which has
a single embedded data source, so parameters carry no alias (ds.connector, not ds.ds0.connector). Aliased
parameters fail with "ds0 is not a valid data source alias for this report" (seen 2027-01-02).
The project ID comes from GCP_PROJECT_ID at run time, so it is never written into the repo.
Docs: https://developers.google.com/looker-studio/integrate/linking-api ("Use a blank or default report").
"""

import os
import sys
from urllib.parse import urlencode

FIRST_TABLE = ("Pipeline health", "fd_gold", "pipeline_health_daily")   # (data source name, dataset, table)
OTHER_TABLES = ["payments_daily", "weather_daily_city", "restaurant_menu_summary", "bq_cost_daily"]


def link(project: str) -> str:
    name, dataset, table = FIRST_TABLE
    params = {"c.mode": "edit", "r.reportName": "Food delivery platform (GCP portfolio)",
              "ds.connector": "bigQuery", "ds.datasourceName": name, "ds.type": "TABLE",
              "ds.projectId": project, "ds.datasetId": dataset, "ds.tableId": table, "ds.billingProjectId": project}
    return "https://datastudio.google.com/reporting/create?" + urlencode(params)


if __name__ == "__main__":
    project = os.environ.get("GCP_PROJECT_ID")
    if not project:
        sys.exit("GCP_PROJECT_ID not set: run `source env.sh` first")
    print(link(project))
    print("Then add in the report: Resource -> Manage added data sources -> Add a data source -> BigQuery -> "
          f"fd_gold -> {', '.join(OTHER_TABLES)}", file=sys.stderr)
