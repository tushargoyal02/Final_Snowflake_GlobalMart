-- ================================================================
--  GLOBALMART RETAIL DATA PLATFORM
--  FILE 02 of 06 — BRONZE LAYER  (schema: raw)
--  Run AFTER 01_schema_design.sql
--
--  BRONZE = THE FILE EXACTLY AS IT LANDED
--    Every bronze table has the same 4 columns:
--        raw_data         VARIANT   one source record: a CSV row, a Parquet
--                                   row or a JSON document, nothing dropped,
--                                   nothing renamed, nothing re-typed
--        source_file      VARCHAR   S3 path the record came from
--        file_row_number  INTEGER   position of the record inside that file
--        loaded_time      TIMESTAMP when Snowflake loaded it
--    Typed columns are extracted from raw_data in the SILVER layer (file 03).
--    Result: a column added, renamed or reordered in a source file can never
--    make a load fail — the data is simply there in the VARIANT.
--
--  EVERY file in S3 is ingested by Snowpipe — no hard-coded file names.
--
--      s3://<bucket>/pos_csv/       *.csv      → pos_csv_raw_pipe       → raw.pos_csv_raw
--      s3://<bucket>/iot_json/      *.json     → iot_json_pipe          → raw.iot_json_raw
--      s3://<bucket>/erp_parquet/   erp_orders*.parquet
--                                              → erp_parquet_pipe       → raw.erp_parquet_raw
--      s3://<bucket>/erp_parquet/   erp_inventory*.parquet
--                                              → erp_inventory_pipe     → raw.erp_inventory_raw
--
--  HOW EACH FORMAT BECOMES A VARIANT
--    JSON     $1                → the document itself
--    Parquet  $1                → the row as an object  {"order_id": …, …}
--    CSV      OBJECT_CONSTRUCT('col', $n, …)  → a CSV row has no field names,
--             so the pipe attaches the header names to the raw text values.
--             Values stay TEXT (no casting) — casting happens in silver.
--
--  Sections
--    A  Bronze tables (4)
--    B  Snowpipes (4)
--    C  Connect S3 → pipes, then REFRESH to load files already in S3
--    D  LATERAL FLATTEN views on the IoT VARIANT
--    E  Streams (3)
--    F  Verify
--
--  FILES: upload whatever you want loaded now. Keep back the batches you
--  want for the file-06 demos (pos_batch_may_aug / sep_dec, iot batch 03-05).
--
--  ORDER MATTERS
--    Tables → pipes → S3 notification + REFRESH → WAIT until every pipe
--    shows pendingFileCount = 0 → views → streams.
--    Streams only see rows that arrive AFTER they are created, so the
--    history is moved to silver by the one-off full load in file 03 and
--    everything after that flows stream → task. Do not upload new files
--    between the end of this file and the end of file 03 section B, or
--    those rows would reach silver twice.
-- ================================================================

USE DATABASE  global_mart_db;
USE WAREHOUSE gm_ingest_wh;


-- ================================================================
-- SECTION A — BRONZE TABLES  (raw schema)
-- Permanent tables, 14-day Time Travel + Fail-Safe
-- One VARIANT column + load metadata. Never reshaped after load.
-- ================================================================

USE SCHEMA global_mart_db.raw;

CREATE OR REPLACE TABLE global_mart_db.raw.pos_csv_raw (
    raw_data         VARIANT,                -- one CSV row as {"transaction_id": "…", …} (all text)
    source_file      VARCHAR(300),
    file_row_number  INTEGER,
    loaded_time      TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
)
DATA_RETENTION_TIME_IN_DAYS = 14
COMMENT = 'Bronze POS — one VARIANT per CSV row. Typed columns are extracted in silver.';

CREATE OR REPLACE TABLE global_mart_db.raw.iot_json_raw (
    raw_data         VARIANT,                -- full JSON document: readings[], alerts[], metadata{}
    source_file      VARCHAR(300),
    file_row_number  INTEGER,
    loaded_time      TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
)
DATA_RETENTION_TIME_IN_DAYS = 14
COMMENT = 'Bronze IoT — one VARIANT per JSON event. LATERAL FLATTEN applied downstream.';

CREATE OR REPLACE TABLE global_mart_db.raw.erp_parquet_raw (
    raw_data         VARIANT,                -- one Parquet row as an object
    source_file      VARCHAR(300),
    file_row_number  INTEGER,
    loaded_time      TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
)
DATA_RETENTION_TIME_IN_DAYS = 14
COMMENT = 'Bronze ERP orders — one VARIANT per Parquet row. order_status is updated later for the CDC demo.';

CREATE OR REPLACE TABLE global_mart_db.raw.erp_inventory_raw (
    raw_data         VARIANT,
    source_file      VARCHAR(300),
    file_row_number  INTEGER,
    loaded_time      TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
)
DATA_RETENTION_TIME_IN_DAYS = 14
COMMENT = 'Bronze ERP inventory — one VARIANT per Parquet row, used for the UNDROP demo';

-- Verify all 4 bronze tables exist (retention_time column = 14)
SHOW TABLES IN SCHEMA global_mart_db.raw;


-- ================================================================
-- SECTION B — SNOWPIPES  (S3 → bronze, AUTO_INGEST = TRUE)
-- Each pipe wraps a COPY INTO and fires when S3 sends an SQS event.
-- Pipes live in storage_integrations schema alongside the stage.
-- No FILES = (...) anywhere: a pipe loads EVERY new file under its folder.
-- ================================================================

USE SCHEMA global_mart_db.storage_integrations;


-- ----------------------------------------------------------------
-- B1: POS CSV Pipe  →  pos_csv_raw_pipe
-- Folder: s3://<bucket>/pos_csv/
-- CSV is positional ($1 … $19). OBJECT_CONSTRUCT labels each raw text
-- value with its header name so the row can live in a VARIANT.
-- NULL values (format_csv: '', 'NULL', 'N/A') are omitted from the object.
-- ----------------------------------------------------------------
CREATE OR REPLACE PIPE global_mart_db.storage_integrations.pos_csv_raw_pipe
    AUTO_INGEST = TRUE
    COMMENT     = 'Auto-ingest every POS CSV in /pos_csv/ into pos_csv_raw (VARIANT)'
AS
COPY INTO global_mart_db.raw.pos_csv_raw (raw_data, source_file, file_row_number)
FROM (
    SELECT
        OBJECT_CONSTRUCT(
            'transaction_id',   $1,
            'store_id',         $2,
            'store_name',       $3,
            'store_city',       $4,
            'store_region',     $5,
            'cashier_id',       $6,
            'customer_id',      $7,
            'transaction_date', $8,
            'transaction_time', $9,
            'product_sku',      $10,
            'product_name',     $11,
            'category',         $12,
            'subcategory',      $13,
            'quantity',         $14,
            'unit_price',       $15,
            'discount_pct',     $16,
            'total_amount',     $17,
            'payment_method',   $18,
            'loyalty_points',   $19
        ),
        METADATA$FILENAME,
        METADATA$FILE_ROW_NUMBER
    FROM @global_mart_db.storage_integrations.s3_stage/pos_csv/
)
FILE_FORMAT = (FORMAT_NAME = 'global_mart_db.storage_integrations.format_csv')
ON_ERROR    = 'CONTINUE';


-- ----------------------------------------------------------------
-- B2: IoT JSON Pipe  →  iot_json_pipe
-- Folder: s3://<bucket>/iot_json/
-- $1 = the whole event document. format_json has STRIP_OUTER_ARRAY = TRUE,
-- so each object in the [ {…}, {…} ] file becomes one row.
-- ----------------------------------------------------------------
CREATE OR REPLACE PIPE global_mart_db.storage_integrations.iot_json_pipe
    AUTO_INGEST = TRUE
    COMMENT     = 'Auto-ingest every IoT JSON file in /iot_json/ into iot_json_raw (VARIANT)'
AS
COPY INTO global_mart_db.raw.iot_json_raw (raw_data, source_file, file_row_number)
FROM (
    SELECT
        $1,
        METADATA$FILENAME,
        METADATA$FILE_ROW_NUMBER
    FROM @global_mart_db.storage_integrations.s3_stage/iot_json/
)
FILE_FORMAT = (FORMAT_NAME = 'global_mart_db.storage_integrations.format_json')
ON_ERROR    = 'CONTINUE';


-- ----------------------------------------------------------------
-- B3: ERP Orders Pipe  →  erp_parquet_pipe
-- Folder: s3://<bucket>/erp_parquet/
-- $1 = the Parquet row as an object (field names come from the file).
-- PATTERN loads erp_orders.parquet, erp_orders_2024_02.parquet, … — any
-- orders file. Inventory files share the folder and have their own pipe (B4).
-- ----------------------------------------------------------------
CREATE OR REPLACE PIPE global_mart_db.storage_integrations.erp_parquet_pipe
    AUTO_INGEST = TRUE
    COMMENT     = 'Auto-ingest every ERP orders Parquet in /erp_parquet/ into erp_parquet_raw (VARIANT)'
AS
COPY INTO global_mart_db.raw.erp_parquet_raw (raw_data, source_file, file_row_number)
FROM (
    SELECT
        $1,
        METADATA$FILENAME,
        METADATA$FILE_ROW_NUMBER
    FROM @global_mart_db.storage_integrations.s3_stage/erp_parquet/
)
PATTERN     = '.*erp_orders.*[.]parquet'
FILE_FORMAT = (FORMAT_NAME = 'global_mart_db.storage_integrations.format_parquet')
ON_ERROR    = 'CONTINUE';


-- ----------------------------------------------------------------
-- B4: ERP Inventory Pipe  →  erp_inventory_pipe
-- Folder: s3://<bucket>/erp_parquet/   (same folder as the orders files)
-- PATTERN keeps inventory files out of the orders table and vice versa.
-- ----------------------------------------------------------------
CREATE OR REPLACE PIPE global_mart_db.storage_integrations.erp_inventory_pipe
    AUTO_INGEST = TRUE
    COMMENT     = 'Auto-ingest every ERP inventory Parquet in /erp_parquet/ into erp_inventory_raw (VARIANT)'
AS
COPY INTO global_mart_db.raw.erp_inventory_raw (raw_data, source_file, file_row_number)
FROM (
    SELECT
        $1,
        METADATA$FILENAME,
        METADATA$FILE_ROW_NUMBER
    FROM @global_mart_db.storage_integrations.s3_stage/erp_parquet/
)
PATTERN     = '.*erp_inventory.*[.]parquet'
FILE_FORMAT = (FORMAT_NAME = 'global_mart_db.storage_integrations.format_parquet')
ON_ERROR    = 'CONTINUE';


-- ================================================================
-- SECTION C — CONNECT S3 TO THE PIPES, THEN LOAD EVERYTHING
-- ================================================================

-- ----------------------------------------------------------------
-- C1: S3 event notification  (AWS, ONCE)
-- ----------------------------------------------------------------
SHOW PIPES IN SCHEMA global_mart_db.storage_integrations;
--   Look at the notification_channel column. All four pipes normally show
--   the SAME ARN (one Snowflake-managed queue serves every auto-ingest pipe
--   in the account), so you need only ONE notification in AWS.
--
--   AWS Console → S3 bucket → Properties → Event notifications → Create
--     Event types : All object create events (PUT, POST, COPY, multipart)
--     Destination : SQS queue → Enter SQS queue ARN → paste notification_channel
--     Choose ONE of these (S3 rejects notifications whose prefixes overlap):
--       a) one notification, no prefix filter                (simplest)
--       b) three notifications, prefix = pos_csv/ , iot_json/ , erp_parquet/
--          (one per folder, all pointing at the same ARN)
--
--   From now on every file that lands in a folder is loaded automatically
--   (~1 minute). A pipe ignores anything outside its own folder / PATTERN.

-- ----------------------------------------------------------------
-- C2: Load the files that were ALREADY in S3
-- A pipe is only told about files that arrive after the notification
-- exists. REFRESH queues every file currently under the pipe's folder
-- (staged within the last 7 days) — no file names needed. Files a pipe
-- has already loaded are skipped, so running it twice is safe.
-- ----------------------------------------------------------------
ALTER PIPE global_mart_db.storage_integrations.pos_csv_raw_pipe   REFRESH;
ALTER PIPE global_mart_db.storage_integrations.iot_json_pipe      REFRESH;
ALTER PIPE global_mart_db.storage_integrations.erp_parquet_pipe   REFRESH;
ALTER PIPE global_mart_db.storage_integrations.erp_inventory_pipe REFRESH;
-- Each statement returns the list of files it queued.
-- Files older than 7 days are not picked up: copy them onto themselves in S3
-- (e.g. aws s3 cp s3://<bucket>/pos_csv/ s3://<bucket>/pos_csv/ --recursive
--  --metadata-directive REPLACE) to re-announce them, or re-upload them.

-- ----------------------------------------------------------------
-- C3: Wait until every pipe has finished
-- executionState = RUNNING and pendingFileCount = 0 on all four
-- ----------------------------------------------------------------
SELECT SYSTEM$PIPE_STATUS('global_mart_db.storage_integrations.pos_csv_raw_pipe')   AS pos_pipe;
SELECT SYSTEM$PIPE_STATUS('global_mart_db.storage_integrations.iot_json_pipe')      AS iot_pipe;
SELECT SYSTEM$PIPE_STATUS('global_mart_db.storage_integrations.erp_parquet_pipe')   AS erp_pipe;
SELECT SYSTEM$PIPE_STATUS('global_mart_db.storage_integrations.erp_inventory_pipe') AS inventory_pipe;

-- Every file that was loaded, per table (last 24 h)
SELECT table_name, file_name, status, row_count, error_count, first_error_message, last_load_time
FROM (
    SELECT * FROM TABLE(global_mart_db.INFORMATION_SCHEMA.COPY_HISTORY(TABLE_NAME => 'POS_CSV_RAW',       START_TIME => DATEADD('hour', -24, CURRENT_TIMESTAMP())))
    UNION ALL
    SELECT * FROM TABLE(global_mart_db.INFORMATION_SCHEMA.COPY_HISTORY(TABLE_NAME => 'IOT_JSON_RAW',      START_TIME => DATEADD('hour', -24, CURRENT_TIMESTAMP())))
    UNION ALL
    SELECT * FROM TABLE(global_mart_db.INFORMATION_SCHEMA.COPY_HISTORY(TABLE_NAME => 'ERP_PARQUET_RAW',   START_TIME => DATEADD('hour', -24, CURRENT_TIMESTAMP())))
    UNION ALL
    SELECT * FROM TABLE(global_mart_db.INFORMATION_SCHEMA.COPY_HISTORY(TABLE_NAME => 'ERP_INVENTORY_RAW', START_TIME => DATEADD('hour', -24, CURRENT_TIMESTAMP())))
)
ORDER BY table_name, last_load_time;

-- Peek at the raw VARIANT as it landed
SELECT raw_data FROM global_mart_db.raw.pos_csv_raw     LIMIT 3;
SELECT raw_data FROM global_mart_db.raw.erp_parquet_raw LIMIT 3;
SELECT raw_data FROM global_mart_db.raw.iot_json_raw    LIMIT 3;

-- Row counts (all files loaded so far)
SELECT 'pos_csv_raw'        AS table_name, COUNT(*) AS rows, COUNT(DISTINCT source_file) AS files FROM global_mart_db.raw.pos_csv_raw
UNION ALL SELECT 'erp_parquet_raw',   COUNT(*), COUNT(DISTINCT source_file) FROM global_mart_db.raw.erp_parquet_raw
UNION ALL SELECT 'erp_inventory_raw', COUNT(*), COUNT(DISTINCT source_file)  FROM global_mart_db.raw.erp_inventory_raw
UNION ALL SELECT 'iot_json_raw',      COUNT(*), COUNT(DISTINCT source_file)  FROM global_mart_db.raw.iot_json_raw;


-- ================================================================
-- SECTION D — LATERAL FLATTEN VIEWS  (explode the IoT nested arrays)
-- Everything is read out of the raw_data VARIANT.
-- LATERAL FLATTEN turns 1 row holding an array into N rows.
--   Level 1  readings[]  → 2 sensor rows per event
--   Level 2  alerts[]    → only events that carry alerts (~5 %)
--   Level 3  both arrays in one query (correlated sensor + alert)
-- Regular views, not Materialized Views — MVs cannot use FLATTEN.
-- ================================================================

USE SCHEMA global_mart_db.raw;

-- Level 1 — readings[]
CREATE OR REPLACE VIEW global_mart_db.raw.v_iot_sensor_readings AS
SELECT
    e.raw_data:event_id::VARCHAR               AS event_id,
    e.raw_data:event_type::VARCHAR             AS event_type,
    e.raw_data:store_id::VARCHAR               AS store_id,
    e.raw_data:store_name::VARCHAR             AS store_name,
    e.raw_data:timestamp::TIMESTAMP_NTZ        AS event_ts,
    e.raw_data:device_id::VARCHAR              AS device_id,
    e.raw_data:metadata:firmware::VARCHAR      AS firmware,
    e.raw_data:metadata:battery_pct::INTEGER   AS battery_pct,
    e.raw_data:metadata:store_floor::INTEGER   AS store_floor,
    r.value:sensor::VARCHAR                    AS sensor_name,
    r.value:value::FLOAT                       AS sensor_value,
    r.value:unit::VARCHAR                      AS sensor_unit,
    r.index                                    AS reading_seq
FROM  global_mart_db.raw.iot_json_raw e,
      LATERAL FLATTEN(input => e.raw_data:readings) r;

-- Level 2 — alerts[]  (ARRAY_SIZE filter drops events without alerts)
CREATE OR REPLACE VIEW global_mart_db.raw.v_iot_alerts AS
SELECT
    e.raw_data:event_id::VARCHAR         AS event_id,
    e.raw_data:store_id::VARCHAR         AS store_id,
    e.raw_data:store_name::VARCHAR       AS store_name,
    e.raw_data:timestamp::TIMESTAMP_NTZ  AS event_ts,
    e.raw_data:event_type::VARCHAR       AS event_type,
    e.raw_data:device_id::VARCHAR        AS device_id,
    a.value:alert_type::VARCHAR          AS alert_type,
    a.value:severity::VARCHAR            AS severity,
    a.value:triggered_at::TIMESTAMP_NTZ  AS triggered_at
FROM  global_mart_db.raw.iot_json_raw e,
      LATERAL FLATTEN(input => e.raw_data:alerts) a
WHERE ARRAY_SIZE(e.raw_data:alerts) > 0;

-- Level 3 — multi-level flatten: which sensor values accompany each alert?
CREATE OR REPLACE VIEW global_mart_db.raw.v_iot_alert_sensor_context AS
SELECT
    e.raw_data:event_id::VARCHAR         AS event_id,
    e.raw_data:store_id::VARCHAR         AS store_id,
    e.raw_data:timestamp::TIMESTAMP_NTZ  AS event_ts,
    a.value:alert_type::VARCHAR          AS alert_type,
    a.value:severity::VARCHAR            AS severity,
    r.value:sensor::VARCHAR              AS sensor_name,
    r.value:value::FLOAT                 AS sensor_value
FROM  global_mart_db.raw.iot_json_raw e,
      LATERAL FLATTEN(input => e.raw_data:alerts)   a,
      LATERAL FLATTEN(input => e.raw_data:readings) r
WHERE ARRAY_SIZE(e.raw_data:alerts) > 0;

-- Key verification: sensor rows must be EXACTLY 2 × event rows
SELECT
    (SELECT COUNT(*) FROM global_mart_db.raw.iot_json_raw)           AS events,
    (SELECT COUNT(*) FROM global_mart_db.raw.v_iot_sensor_readings)  AS sensor_rows,   -- 2 × events
    (SELECT COUNT(*) FROM global_mart_db.raw.v_iot_alerts)           AS alert_rows;    -- ≈ 1,112 for 24,000 events
-- equal counts → the LATERAL keyword is missing; fewer than 2× → some events have 1 reading

SELECT alert_type, severity, COUNT(*) AS alerts
FROM   global_mart_db.raw.v_iot_alerts
GROUP  BY alert_type, severity
ORDER  BY alerts DESC;


-- ================================================================
-- SECTION E — STREAMS  (capture changes on bronze tables)
-- Create streams only AFTER section C3 shows every pipe at pendingFileCount = 0
-- Streams track changes FROM the point of creation forward
-- ================================================================

USE SCHEMA global_mart_db.raw;


-- ----------------------------------------------------------------
-- E1: POS CSV Stream  →  pos_csv_stream
-- APPEND_ONLY = TRUE because POS transactions are never updated
-- Only INSERT rows captured — more efficient than standard stream
-- ----------------------------------------------------------------
CREATE OR REPLACE STREAM global_mart_db.raw.pos_csv_stream
    ON TABLE    global_mart_db.raw.pos_csv_raw
    APPEND_ONLY = TRUE
    COMMENT     = 'Captures new POS rows arriving via Snowpipe — append only';


-- ----------------------------------------------------------------
-- E2: IoT JSON Stream  →  iot_json_stream
-- APPEND_ONLY = TRUE because IoT events are never updated
-- ----------------------------------------------------------------
CREATE OR REPLACE STREAM global_mart_db.raw.iot_json_stream
    ON TABLE    global_mart_db.raw.iot_json_raw
    APPEND_ONLY = TRUE
    COMMENT     = 'Captures new IoT events arriving via Snowpipe — append only';


-- ----------------------------------------------------------------
-- E3: ERP Parquet Stream  →  erp_parquet_stream
-- Standard stream (no APPEND_ONLY) because order_status gets UPDATED
-- UPDATE appears as DELETE (old values) + INSERT (new values)
-- Task uses WHERE METADATA$ACTION = 'INSERT' to get the new values
-- ----------------------------------------------------------------
CREATE OR REPLACE STREAM global_mart_db.raw.erp_parquet_stream
    ON TABLE  global_mart_db.raw.erp_parquet_raw
    COMMENT   = 'Captures INSERT and UPDATE on ERP orders — standard CDC stream';


-- ----------------------------------------------------------------
-- VERIFY STREAMS
-- ----------------------------------------------------------------
SHOW STREAMS IN SCHEMA global_mart_db.raw;

-- Check which streams have data ready to consume
-- FALSE = no new data since stream was created (expected right after creation)
-- TRUE  = new rows arrived via Snowpipe and are waiting for the Task to consume
SELECT
    SYSTEM$STREAM_HAS_DATA('global_mart_db.raw.pos_csv_stream')     AS pos_ready,
    SYSTEM$STREAM_HAS_DATA('global_mart_db.raw.iot_json_stream')    AS iot_ready,
    SYSTEM$STREAM_HAS_DATA('global_mart_db.raw.erp_parquet_stream') AS erp_ready;

-- Safe preview — SELECT from stream does NOT consume it
-- Stream offset only advances when a DML (INSERT/MERGE) commits against it
SELECT METADATA$ACTION, METADATA$ISUPDATE,
       raw_data:transaction_id::VARCHAR  AS transaction_id,
       raw_data:store_id::VARCHAR        AS store_id,
       raw_data:total_amount::FLOAT      AS total_amount,
       source_file
FROM   global_mart_db.raw.pos_csv_stream
LIMIT  10;

-- Verify bronze row counts
SELECT 'pos_csv_raw'     AS table_name, COUNT(*) AS rows FROM global_mart_db.raw.pos_csv_raw
UNION ALL
SELECT 'iot_json_raw',                  COUNT(*) FROM global_mart_db.raw.iot_json_raw
UNION ALL
SELECT 'erp_parquet_raw',               COUNT(*) FROM global_mart_db.raw.erp_parquet_raw;


-- ================================================================
-- SECTION F — BRONZE SUMMARY
-- ================================================================
SELECT 'pos_csv_raw'      AS table_name, COUNT(*) AS rows FROM global_mart_db.raw.pos_csv_raw
UNION ALL SELECT 'iot_json_raw',      COUNT(*) FROM global_mart_db.raw.iot_json_raw
UNION ALL SELECT 'erp_parquet_raw',   COUNT(*) FROM global_mart_db.raw.erp_parquet_raw
UNION ALL SELECT 'erp_inventory_raw', COUNT(*) FROM global_mart_db.raw.erp_inventory_raw;

-- NEXT → 03_silver_layer.sql