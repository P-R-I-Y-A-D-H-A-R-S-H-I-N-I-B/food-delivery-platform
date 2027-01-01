-- Current state of app.orders: the latest change per key; keys whose latest change is a DELETE are gone.
-- Reconciled row-for-row against Postgres by `python -m appdb.cli verify`.
CREATE OR REPLACE VIEW `{project}.fd_silver.orders_current` AS
SELECT * EXCEPT (change_type)
FROM (
  SELECT
    * EXCEPT (datastream_metadata),
    datastream_metadata.change_type AS change_type
  FROM `{project}.fd_bronze.{orders_table}`
  WHERE datastream_metadata.change_type != 'UPDATE-DELETE'
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY order_id
    ORDER BY datastream_metadata.source_timestamp DESC, datastream_metadata.change_sequence_number DESC) = 1
)
WHERE change_type != 'DELETE'
