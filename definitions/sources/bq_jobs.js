// BigQuery's own job history (Phase 7 cost report). Declared so the cost model can be unit-tested with fake
// rows. Reading it needs bigquery.jobs.listAll: fd-dataform has roles/bigquery.resourceViewer (phase7_governance.tf).
declare({
  schema: "region-us-central1.INFORMATION_SCHEMA",
  name: "JOBS_BY_PROJECT",
});
