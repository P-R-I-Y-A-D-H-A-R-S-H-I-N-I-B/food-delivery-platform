// Raw customer change log written by Datastream (Phase 5). Created only during a CDC test run; its PII columns
// carry the "contact" policy tag (Phase 7), so only fd-dataform can read them raw. Used by the "orders" tag only.
declare({
  schema: "fd_bronze",
  name: dataform.projectConfig.vars.cdc_customers_table,
});
