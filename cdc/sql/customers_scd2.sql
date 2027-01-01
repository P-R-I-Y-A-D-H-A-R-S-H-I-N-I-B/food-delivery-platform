-- SCD Type 2 customer history from the Datastream append-only change log.
-- One row per version: valid_from .. valid_to (NULL = still valid). PII is hashed: silver never holds raw email/phone.
-- UPDATE-DELETE rows are the "before" image of an update: the UPDATE-INSERT row that follows carries the new
-- values, so the before image is dropped. Redelivered changes (same datastream uuid) are counted once.
CREATE OR REPLACE VIEW `{project}.fd_silver.customers_scd2` AS
WITH changes AS (
  SELECT
    customer_id,
    full_name,
    city,
    address_line,
    TO_HEX(SHA256(LOWER(TRIM(email)))) AS email_sha256,
    TO_HEX(SHA256(phone)) AS phone_sha256,
    updated_at AS source_updated_at,
    datastream_metadata.change_type AS change_type,
    TIMESTAMP_MILLIS(datastream_metadata.source_timestamp) AS changed_at,
    datastream_metadata.change_sequence_number AS change_sequence_number
  FROM `{project}.fd_bronze.{customers_table}`
  WHERE datastream_metadata.change_type != 'UPDATE-DELETE'
  QUALIFY ROW_NUMBER() OVER (PARTITION BY datastream_metadata.uuid ORDER BY datastream_metadata.source_timestamp) = 1
)
SELECT
  * EXCEPT (change_sequence_number),
  change_type = 'DELETE' AS is_deleted,
  changed_at AS valid_from,
  LEAD(changed_at) OVER w AS valid_to,
  (LEAD(changed_at) OVER w IS NULL AND change_type != 'DELETE') AS is_current,
  ROW_NUMBER() OVER w AS version
FROM changes
WINDOW w AS (PARTITION BY customer_id ORDER BY changed_at, change_sequence_number)
