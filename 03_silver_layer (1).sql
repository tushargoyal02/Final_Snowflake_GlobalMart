-- ================================================================
--  GLOBALMART RETAIL DATA PLATFORM
--  FILE 03 of 06 — SILVER LAYER  (schema: staging)
--  Run AFTER 02_bronze_layer.sql
--
--  Sections
--    A  Silver tables (3)              stg_pos_transactions,
--                                      stg_iot_sensor_readings, stg_erp_orders
--    B  Initial full load from bronze  one-off extract from VARIANT [POC Phase 4]
--    C  Streams → Tasks                every new bronze row is cleaned
--                                      and moved to silver automatically
--    D  Verify
--
--  What changes bronze → silver
--    ALL  typed columns are extracted from the bronze VARIANT:
--         raw_data:field::TYPE  (CSV values arrive as text, so they are cast here)
--    POS  transaction_date + time → transaction_ts (TIMESTAMP_NTZ)
--         line_total derived = qty × price × (1 − discount/100)
--         category INITCAP · payment_method UPPER+TRIM
--         quantity / unit_price GREATEST(x,0) · NULLs COALESCE(x,0)
--    IoT  LATERAL FLATTEN readings[] → 2 rows per event
--         firmware / battery_pct / store_floor pulled from metadata{}
--    ERP  MERGE on order_id — new orders INSERT, status changes UPDATE
--         supplier_city now carried through to silver
--
--  TASK RULES
--    • SCHEDULE '1 MINUTE' + WHEN SYSTEM$STREAM_HAS_DATA(...) → the task
--      wakes every minute but only spends warehouse credits when the
--      stream actually holds rows.
--    • Every CREATE OR REPLACE TASK resets it to SUSPENDED → always
--      follow with ALTER TASK … RESUME.
--    • In a DAG, RESUME the CHILD first, the ROOT last.
--    • One stream = one consumer. Each bronze stream below is read by
--      exactly one task, so no task can starve another.
-- ================================================================

USE DATABASE  global_mart_db;
USE WAREHOUSE compute_wh;


-- ================================================================
-- SECTION A — SILVER TABLES  (staging schema, 7-day Time Travel)
-- ================================================================

USE SCHEMA global_mart_db.staging;

-- ----------------------------------------------------------------
-- A1: POS Silver  →  stg_pos_transactions
--
-- New columns vs bronze:
--   transaction_ts  → transaction_date + transaction_time combined
--   line_total      → derived: quantity × unit_price × (1 - discount_pct/100)
--
-- Cleaned columns vs bronze:
--   category        → INITCAP  ("CLOTHING" → "Clothing")
--   payment_method  → UPPER + TRIM  ("credit card" → "CREDIT CARD")
--   quantity        → GREATEST(x, 0)  (prevent negatives)
--   unit_price      → GREATEST(x, 0)
--   discount_pct    → COALESCE(x, 0)  (NULL → 0)
--   loyalty_points  → COALESCE(x, 0)
-- ----------------------------------------------------------------
CREATE OR REPLACE TABLE global_mart_db.staging.stg_pos_transactions (
    transaction_id   VARCHAR(30)   NOT NULL,
    store_id         VARCHAR(10),
    store_name       VARCHAR(100),
    store_city       VARCHAR(50),
    store_region     VARCHAR(50),
    cashier_id       VARCHAR(15),
    customer_id      VARCHAR(15),
    transaction_ts   TIMESTAMP_NTZ NOT NULL,  -- NEW: date+time combined into one column
    product_sku      VARCHAR(30),
    product_name     VARCHAR(200),
    category         VARCHAR(50),              -- INITCAP applied
    subcategory      VARCHAR(30),
    quantity         INTEGER,                  -- GREATEST(x,0) applied
    unit_price       FLOAT,
    discount_pct     FLOAT,                    -- COALESCE(x,0) applied
    line_total       FLOAT,                    -- NEW: derived column
    payment_method   VARCHAR(20),              -- UPPER + TRIM applied
    loyalty_points   INTEGER,                  -- COALESCE(x,0) applied
    _processed_at    TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
)
DATA_RETENTION_TIME_IN_DAYS = 7
COMMENT = 'Silver POS — cleaned from pos_csv_raw via stream + task';


-- ----------------------------------------------------------------
-- A2: IoT Silver  →  stg_iot_sensor_readings
--
-- New columns vs bronze (extracted from VARIANT raw_data):
--   firmware      → raw_data:metadata:firmware
--   battery_pct   → raw_data:metadata:battery_pct
--   store_floor   → raw_data:metadata:store_floor
--   sensor_name   → raw_data:readings[n].sensor  (after LATERAL FLATTEN)
--   sensor_value  → raw_data:readings[n].value
--   sensor_unit   → raw_data:readings[n].unit
--
-- Row count: 1 bronze row → 2 silver rows (2 sensors per IoT event)
-- ----------------------------------------------------------------
CREATE OR REPLACE TABLE global_mart_db.staging.stg_iot_sensor_readings (
    event_id      VARCHAR(50)  NOT NULL,
    event_type    VARCHAR(30),
    store_id      VARCHAR(10),
    store_name    VARCHAR(100),
    event_ts      TIMESTAMP_NTZ,
    device_id     VARCHAR(50),
    firmware      VARCHAR(20),  -- extracted from raw_data:metadata:firmware
    battery_pct   INTEGER,      -- extracted from raw_data:metadata:battery_pct
    store_floor   INTEGER,      -- extracted from raw_data:metadata:store_floor
    sensor_name   VARCHAR(50),  -- from readings[] after LATERAL FLATTEN
    sensor_value  FLOAT,        -- from readings[] after LATERAL FLATTEN
    sensor_unit   VARCHAR(20),  -- from readings[] after LATERAL FLATTEN
    _processed_at TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
)
DATA_RETENTION_TIME_IN_DAYS = 7
COMMENT = 'Silver IoT — flattened sensor readings. 1 bronze event = 2 silver rows.';


-- ----------------------------------------------------------------
-- A3: ERP Silver  →  stg_erp_orders
-- Uses MERGE (not INSERT) because order_status can be updated
-- Standard stream on bronze captures status changes as CDC events
-- MERGE ON order_id: UPDATE if exists, INSERT if new
-- ----------------------------------------------------------------
CREATE OR REPLACE TABLE global_mart_db.staging.stg_erp_orders (
    order_id           VARCHAR(15)  NOT NULL,
    order_date         TIMESTAMP_NTZ,
    store_id           VARCHAR(10),
    store_city         VARCHAR(50),
    supplier_id        VARCHAR(10),
    supplier_name      VARCHAR(100),
    supplier_city      VARCHAR(50),
    product_sku        VARCHAR(30),
    category           VARCHAR(50),
    quantity_ordered   INTEGER,
    quantity_received  INTEGER,
    unit_cost          FLOAT,
    total_cost         FLOAT,
    order_status       VARCHAR(20),  -- updated by CDC MERGE when status changes
    expected_delivery  DATE,
    actual_delivery    DATE,
    warehouse_id       VARCHAR(15),
    lead_time_days     INTEGER,
    is_late            BOOLEAN,
    _processed_at      TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
)
DATA_RETENTION_TIME_IN_DAYS = 7
COMMENT = 'Silver ERP — MERGE keeps order_status current as CDC events arrive';

-- Verify all 3 silver tables
SHOW TABLES IN SCHEMA global_mart_db.staging;


-- ================================================================
-- SECTION B — INITIAL FULL LOAD  (bronze → silver, one time)
-- Bronze holds ONE VARIANT column (raw_data). This is where the typed
-- columns are extracted: raw_data:field::TYPE, then cleaned.
-- Same extraction + cleaning the tasks apply later, but reading the whole
-- bronze table instead of a stream.
-- Run once. Re-running would insert duplicates for POS and IoT, so
-- TRUNCATE the silver tables first if you ever need to repeat it.
-- Do not upload new files to S3 between the end of file 02 and the end of
-- this section: rows the pipes load now are in bronze AND in the bronze
-- streams, so they would reach silver twice.
-- ================================================================

USE SCHEMA global_mart_db.staging;

-- B1: POS  (CSV values are TEXT in the VARIANT → cast here)
INSERT INTO global_mart_db.staging.stg_pos_transactions (
    transaction_id, store_id, store_name, store_city, store_region,
    cashier_id, customer_id, transaction_ts,
    product_sku, product_name, category, subcategory,
    quantity, unit_price, discount_pct, line_total,
    payment_method, loyalty_points
)
WITH src AS (
    SELECT
        raw_data:transaction_id::VARCHAR     AS transaction_id,
        raw_data:store_id::VARCHAR           AS store_id,
        raw_data:store_name::VARCHAR         AS store_name,
        raw_data:store_city::VARCHAR         AS store_city,
        raw_data:store_region::VARCHAR       AS store_region,
        raw_data:cashier_id::VARCHAR         AS cashier_id,
        raw_data:customer_id::VARCHAR        AS customer_id,
        raw_data:transaction_date::DATE      AS transaction_date,
        raw_data:transaction_time::VARCHAR   AS transaction_time,
        raw_data:product_sku::VARCHAR        AS product_sku,
        raw_data:product_name::VARCHAR       AS product_name,
        raw_data:category::VARCHAR           AS category,
        raw_data:subcategory::VARCHAR        AS subcategory,
        raw_data:quantity::INTEGER           AS quantity,
        raw_data:unit_price::FLOAT           AS unit_price,
        raw_data:discount_pct::FLOAT         AS discount_pct,
        raw_data:total_amount::FLOAT         AS total_amount,
        raw_data:payment_method::VARCHAR     AS payment_method,
        raw_data:loyalty_points::INTEGER     AS loyalty_points
    FROM global_mart_db.raw.pos_csv_raw
)
SELECT
    transaction_id, store_id, store_name, store_city, store_region,
    cashier_id, customer_id,
    (transaction_date::VARCHAR || ' ' || transaction_time)::TIMESTAMP_NTZ,
    product_sku, product_name,
    INITCAP(category), subcategory,
    GREATEST(quantity, 0), GREATEST(unit_price, 0), COALESCE(discount_pct, 0),
    ROUND(GREATEST(quantity, 0) * GREATEST(unit_price, 0)
          * (1 - COALESCE(discount_pct, 0) / 100), 2),
    UPPER(TRIM(payment_method)), COALESCE(loyalty_points, 0)
FROM  src
WHERE transaction_id IS NOT NULL
  AND total_amount   > 0;

-- B2: IoT  (LATERAL FLATTEN — 1 event → 2 rows)
INSERT INTO global_mart_db.staging.stg_iot_sensor_readings (
    event_id, event_type, store_id, store_name, event_ts, device_id,
    firmware, battery_pct, store_floor,
    sensor_name, sensor_value, sensor_unit
)
SELECT
    e.raw_data:event_id::VARCHAR,
    e.raw_data:event_type::VARCHAR,
    e.raw_data:store_id::VARCHAR,
    e.raw_data:store_name::VARCHAR,
    e.raw_data:timestamp::TIMESTAMP_NTZ,
    e.raw_data:device_id::VARCHAR,
    e.raw_data:metadata:firmware::VARCHAR,
    e.raw_data:metadata:battery_pct::INTEGER,
    e.raw_data:metadata:store_floor::INTEGER,
    r.value:sensor::VARCHAR,
    r.value:value::FLOAT,
    r.value:unit::VARCHAR
FROM  global_mart_db.raw.iot_json_raw e,
      LATERAL FLATTEN(input => e.raw_data:readings) r
WHERE r.value:value IS NOT NULL;

-- B3: ERP  (MERGE keeps the load re-runnable; latest version of each order wins)
MERGE INTO global_mart_db.staging.stg_erp_orders AS tgt
USING (
    SELECT * FROM (
        SELECT
            raw_data:order_id::VARCHAR             AS order_id,
            raw_data:order_date::TIMESTAMP_NTZ     AS order_date,
            raw_data:store_id::VARCHAR             AS store_id,
            raw_data:store_city::VARCHAR           AS store_city,
            raw_data:supplier_id::VARCHAR          AS supplier_id,
            raw_data:supplier_name::VARCHAR        AS supplier_name,
            raw_data:supplier_city::VARCHAR        AS supplier_city,
            raw_data:product_sku::VARCHAR          AS product_sku,
            raw_data:category::VARCHAR             AS category,
            raw_data:quantity_ordered::INTEGER     AS quantity_ordered,
            raw_data:quantity_received::INTEGER    AS quantity_received,
            raw_data:unit_cost::FLOAT              AS unit_cost,
            raw_data:total_cost::FLOAT             AS total_cost,
            raw_data:order_status::VARCHAR         AS order_status,
            raw_data:expected_delivery::DATE       AS expected_delivery,
            raw_data:actual_delivery::DATE         AS actual_delivery,
            raw_data:warehouse_id::VARCHAR         AS warehouse_id,
            raw_data:lead_time_days::INTEGER       AS lead_time_days,
            raw_data:is_late::BOOLEAN              AS is_late,
            ROW_NUMBER() OVER (PARTITION BY raw_data:order_id::VARCHAR
                               ORDER BY loaded_time DESC, file_row_number DESC) AS rn
        FROM global_mart_db.raw.erp_parquet_raw
    )
    WHERE rn = 1 AND order_id IS NOT NULL
) AS src
ON tgt.order_id = src.order_id
WHEN MATCHED THEN UPDATE SET
    tgt.order_status      = src.order_status,
    tgt.quantity_received = src.quantity_received,
    tgt.actual_delivery   = src.actual_delivery,
    tgt.is_late           = src.is_late,
    tgt._processed_at     = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN INSERT (
    order_id, order_date, store_id, store_city,
    supplier_id, supplier_name, supplier_city, product_sku, category,
    quantity_ordered, quantity_received, unit_cost, total_cost, order_status,
    expected_delivery, actual_delivery, warehouse_id, lead_time_days, is_late,
    _processed_at
) VALUES (
    src.order_id, src.order_date, src.store_id, src.store_city,
    src.supplier_id, src.supplier_name, src.supplier_city, src.product_sku, src.category,
    src.quantity_ordered, src.quantity_received, src.unit_cost, src.total_cost, src.order_status,
    src.expected_delivery, src.actual_delivery, src.warehouse_id, src.lead_time_days, src.is_late,
    CURRENT_TIMESTAMP()
);

-- Quick check
SELECT 'stg_pos_transactions'    AS table_name, COUNT(*) AS rows FROM global_mart_db.staging.stg_pos_transactions
UNION ALL SELECT 'stg_iot_sensor_readings', COUNT(*) FROM global_mart_db.staging.stg_iot_sensor_readings   -- = 2 × iot_json_raw
UNION ALL SELECT 'stg_erp_orders',          COUNT(*) FROM global_mart_db.staging.stg_erp_orders;           -- = erp_parquet_raw rows


-- ================================================================
-- SECTION C — STREAMS → TASKS   (everything after the initial load)
-- Tasks live in the utilities schema.
-- ================================================================

USE SCHEMA global_mart_db.utilities;

-- Suspend first so this section can be re-run safely
-- (IF EXISTS → no error on the very first run)
ALTER TASK IF EXISTS global_mart_db.utilities.task_refresh_daily_sales_buffer SUSPEND;
ALTER TASK IF EXISTS global_mart_db.utilities.task_pos_to_silver              SUSPEND;
ALTER TASK IF EXISTS global_mart_db.utilities.task_iot_to_silver              SUSPEND;
ALTER TASK IF EXISTS global_mart_db.utilities.task_erp_to_silver              SUSPEND;


-- ----------------------------------------------------------------
-- C0: TRANSIENT buffer table  →  utilities.daily_sales_buffer
-- Rebuilt on every POS load by the child task. TRANSIENT = no
-- Fail-Safe storage cost (POC 6.5) and max 1 day Time Travel.
-- ----------------------------------------------------------------
CREATE OR REPLACE TRANSIENT TABLE global_mart_db.utilities.daily_sales_buffer (
    report_date   DATE,
    store_id      VARCHAR(10),
    category      VARCHAR(50),
    revenue       FLOAT,
    units         INTEGER,
    txns          INTEGER,
    refreshed_at  TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
)
DATA_RETENTION_TIME_IN_DAYS = 0
COMMENT = 'TRANSIENT — rebuilt after every POS load, no Fail-Safe';


-- ----------------------------------------------------------------
-- C1: POS  — ROOT task of a 2-task DAG
-- Reads : raw.pos_csv_stream (APPEND_ONLY)
-- Writes: staging.stg_pos_transactions
-- Child : task_refresh_daily_sales_buffer runs AFTER this task
-- ----------------------------------------------------------------
CREATE OR REPLACE TASK global_mart_db.utilities.task_pos_to_silver
    WAREHOUSE = compute_wh
    SCHEDULE  = '1 MINUTE'
    WHEN      SYSTEM$STREAM_HAS_DATA('global_mart_db.raw.pos_csv_stream')
    COMMENT   = 'ROOT: pos_csv_stream → stg_pos_transactions with cleaning'
AS
INSERT INTO global_mart_db.staging.stg_pos_transactions (
    transaction_id, store_id, store_name, store_city, store_region,
    cashier_id, customer_id, transaction_ts,
    product_sku, product_name, category, subcategory,
    quantity, unit_price, discount_pct, line_total,
    payment_method, loyalty_points
)
WITH src AS (
    SELECT
        raw_data:transaction_id::VARCHAR     AS transaction_id,
        raw_data:store_id::VARCHAR           AS store_id,
        raw_data:store_name::VARCHAR         AS store_name,
        raw_data:store_city::VARCHAR         AS store_city,
        raw_data:store_region::VARCHAR       AS store_region,
        raw_data:cashier_id::VARCHAR         AS cashier_id,
        raw_data:customer_id::VARCHAR        AS customer_id,
        raw_data:transaction_date::DATE      AS transaction_date,
        raw_data:transaction_time::VARCHAR   AS transaction_time,
        raw_data:product_sku::VARCHAR        AS product_sku,
        raw_data:product_name::VARCHAR       AS product_name,
        raw_data:category::VARCHAR           AS category,
        raw_data:subcategory::VARCHAR        AS subcategory,
        raw_data:quantity::INTEGER           AS quantity,
        raw_data:unit_price::FLOAT           AS unit_price,
        raw_data:discount_pct::FLOAT         AS discount_pct,
        raw_data:total_amount::FLOAT         AS total_amount,
        raw_data:payment_method::VARCHAR     AS payment_method,
        raw_data:loyalty_points::INTEGER     AS loyalty_points
    FROM global_mart_db.raw.pos_csv_stream
    WHERE METADATA$ACTION = 'INSERT'
)
SELECT
    transaction_id, store_id, store_name, store_city, store_region,
    cashier_id, customer_id,
    (transaction_date::VARCHAR || ' ' || transaction_time)::TIMESTAMP_NTZ,
    product_sku, product_name,
    INITCAP(category), subcategory,
    GREATEST(quantity, 0), GREATEST(unit_price, 0), COALESCE(discount_pct, 0),
    ROUND(GREATEST(quantity, 0) * GREATEST(unit_price, 0)
          * (1 - COALESCE(discount_pct, 0) / 100), 2),
    UPPER(TRIM(payment_method)), COALESCE(loyalty_points, 0)
FROM  src
WHERE transaction_id IS NOT NULL
  AND total_amount   > 0;


-- CHILD task — no schedule of its own, runs AFTER the root succeeds
CREATE OR REPLACE TASK global_mart_db.utilities.task_refresh_daily_sales_buffer
    WAREHOUSE = compute_wh
    AFTER     global_mart_db.utilities.task_pos_to_silver
    COMMENT   = 'CHILD: INSERT OVERWRITE transient daily_sales_buffer from silver POS'
AS
INSERT OVERWRITE INTO global_mart_db.utilities.daily_sales_buffer
    (report_date, store_id, category, revenue, units, txns)
SELECT
    DATE(transaction_ts), store_id, category,
    ROUND(SUM(line_total), 2), SUM(quantity), COUNT(DISTINCT transaction_id)
FROM  global_mart_db.staging.stg_pos_transactions
WHERE line_total > 0
GROUP BY DATE(transaction_ts), store_id, category;

-- RESUME the child FIRST, the root LAST
ALTER TASK global_mart_db.utilities.task_refresh_daily_sales_buffer RESUME;
ALTER TASK global_mart_db.utilities.task_pos_to_silver              RESUME;


-- ----------------------------------------------------------------
-- C2: IoT  →  task_iot_to_silver
-- Reads : raw.iot_json_stream (APPEND_ONLY)
-- LATERAL FLATTEN inside the task: 1 stream row → 2 silver rows
-- ----------------------------------------------------------------
CREATE OR REPLACE TASK global_mart_db.utilities.task_iot_to_silver
    WAREHOUSE = compute_wh
    SCHEDULE  = '1 MINUTE'
    WHEN      SYSTEM$STREAM_HAS_DATA('global_mart_db.raw.iot_json_stream')
    COMMENT   = 'iot_json_stream → stg_iot_sensor_readings with LATERAL FLATTEN'
AS
INSERT INTO global_mart_db.staging.stg_iot_sensor_readings (
    event_id, event_type, store_id, store_name, event_ts, device_id,
    firmware, battery_pct, store_floor,
    sensor_name, sensor_value, sensor_unit
)
SELECT
    s.raw_data:event_id::VARCHAR,
    s.raw_data:event_type::VARCHAR,
    s.raw_data:store_id::VARCHAR,
    s.raw_data:store_name::VARCHAR,
    s.raw_data:timestamp::TIMESTAMP_NTZ,
    s.raw_data:device_id::VARCHAR,
    s.raw_data:metadata:firmware::VARCHAR,
    s.raw_data:metadata:battery_pct::INTEGER,
    s.raw_data:metadata:store_floor::INTEGER,
    r.value:sensor::VARCHAR,
    r.value:value::FLOAT,
    r.value:unit::VARCHAR
FROM  global_mart_db.raw.iot_json_stream s,
      LATERAL FLATTEN(input => s.raw_data:readings) r
WHERE s.METADATA$ACTION = 'INSERT'
  AND r.value:value     IS NOT NULL;

ALTER TASK global_mart_db.utilities.task_iot_to_silver RESUME;


-- ----------------------------------------------------------------
-- C3: ERP  →  task_erp_to_silver   (INDEPENDENT task, MERGE / CDC)
-- Reads : raw.erp_parquet_stream (STANDARD stream)
--   An UPDATE in bronze shows up as a DELETE + INSERT pair, both with
--   METADATA$ISUPDATE = TRUE. We keep the INSERT half (new values).
--   MERGE ON order_id:  MATCHED → UPDATE status · NOT MATCHED → INSERT
-- Schedule: every minute when the stream has data (as requested).
-- POC alternative — nightly at 02:00 UTC:
--     SCHEDULE = 'USING CRON 0 2 * * * UTC'
-- ----------------------------------------------------------------
CREATE OR REPLACE TASK global_mart_db.utilities.task_erp_to_silver
    WAREHOUSE = compute_wh
    SCHEDULE  = '1 MINUTE'
    WHEN      SYSTEM$STREAM_HAS_DATA('global_mart_db.raw.erp_parquet_stream')
    COMMENT   = 'erp_parquet_stream → stg_erp_orders via MERGE (CDC)'
AS
MERGE INTO global_mart_db.staging.stg_erp_orders AS tgt
USING (
    SELECT * FROM (
        SELECT
            raw_data:order_id::VARCHAR             AS order_id,
            raw_data:order_date::TIMESTAMP_NTZ     AS order_date,
            raw_data:store_id::VARCHAR             AS store_id,
            raw_data:store_city::VARCHAR           AS store_city,
            raw_data:supplier_id::VARCHAR          AS supplier_id,
            raw_data:supplier_name::VARCHAR        AS supplier_name,
            raw_data:supplier_city::VARCHAR        AS supplier_city,
            raw_data:product_sku::VARCHAR          AS product_sku,
            raw_data:category::VARCHAR             AS category,
            raw_data:quantity_ordered::INTEGER     AS quantity_ordered,
            raw_data:quantity_received::INTEGER    AS quantity_received,
            raw_data:unit_cost::FLOAT              AS unit_cost,
            raw_data:total_cost::FLOAT             AS total_cost,
            raw_data:order_status::VARCHAR         AS order_status,
            raw_data:expected_delivery::DATE       AS expected_delivery,
            raw_data:actual_delivery::DATE         AS actual_delivery,
            raw_data:warehouse_id::VARCHAR         AS warehouse_id,
            raw_data:lead_time_days::INTEGER       AS lead_time_days,
            raw_data:is_late::BOOLEAN              AS is_late,
            ROW_NUMBER() OVER (PARTITION BY raw_data:order_id::VARCHAR
                               ORDER BY loaded_time DESC, file_row_number DESC) AS rn
        FROM global_mart_db.raw.erp_parquet_stream
        WHERE METADATA$ACTION = 'INSERT'
    )
    WHERE rn = 1 AND order_id IS NOT NULL
) AS src
ON tgt.order_id = src.order_id

WHEN MATCHED THEN UPDATE SET
    tgt.order_status      = src.order_status,
    tgt.quantity_received = src.quantity_received,
    tgt.actual_delivery   = src.actual_delivery,
    tgt.is_late           = src.is_late,
    tgt._processed_at     = CURRENT_TIMESTAMP()

WHEN NOT MATCHED THEN INSERT (
    order_id, order_date, store_id, store_city,
    supplier_id, supplier_name, supplier_city, product_sku, category,
    quantity_ordered, quantity_received,
    unit_cost, total_cost, order_status,
    expected_delivery, actual_delivery,
    warehouse_id, lead_time_days, is_late, _processed_at
) VALUES (
    src.order_id, src.order_date, src.store_id, src.store_city,
    src.supplier_id, src.supplier_name, src.supplier_city, src.product_sku, src.category,
    src.quantity_ordered, src.quantity_received,
    src.unit_cost, src.total_cost, src.order_status,
    src.expected_delivery, src.actual_delivery,
    src.warehouse_id, src.lead_time_days, src.is_late,
    CURRENT_TIMESTAMP()
);

ALTER TASK global_mart_db.utilities.task_erp_to_silver RESUME;


-- ================================================================
-- SECTION D — VERIFY
-- ================================================================

-- All 4 tasks must show state = started
SHOW TASKS IN SCHEMA global_mart_db.utilities;

-- Force an immediate run for testing (ignores schedule and WHEN)
-- EXECUTE TASK global_mart_db.utilities.task_pos_to_silver;   -- also fires the child
-- EXECUTE TASK global_mart_db.utilities.task_iot_to_silver;
-- EXECUTE TASK global_mart_db.utilities.task_erp_to_silver;

-- Task run history: SUCCEEDED = stream consumed · SKIPPED = stream empty · FAILED = see error
SELECT name, state, scheduled_time, completed_time, error_message
FROM   TABLE(INFORMATION_SCHEMA.TASK_HISTORY(
           SCHEDULED_TIME_RANGE_START => DATEADD('hour', -2, CURRENT_TIMESTAMP())))
ORDER  BY scheduled_time DESC;

-- Layer comparison
SELECT 'bronze pos_csv_raw'            AS layer_table, COUNT(*) AS rows FROM global_mart_db.raw.pos_csv_raw
UNION ALL SELECT 'silver stg_pos_transactions',  COUNT(*) FROM global_mart_db.staging.stg_pos_transactions     -- ≤ bronze (rows with total_amount ≤ 0 are dropped)
UNION ALL SELECT 'bronze iot_json_raw',          COUNT(*) FROM global_mart_db.raw.iot_json_raw
UNION ALL SELECT 'silver stg_iot_sensor_readings',COUNT(*) FROM global_mart_db.staging.stg_iot_sensor_readings   -- = 2 × bronze
UNION ALL SELECT 'bronze erp_parquet_raw',       COUNT(*) FROM global_mart_db.raw.erp_parquet_raw
UNION ALL SELECT 'silver stg_erp_orders',        COUNT(*) FROM global_mart_db.staging.stg_erp_orders           -- = bronze
UNION ALL SELECT 'transient daily_sales_buffer', COUNT(*) FROM global_mart_db.utilities.daily_sales_buffer;

-- Bronze streams — FALSE = consumed by the tasks
SELECT
    SYSTEM$STREAM_HAS_DATA('global_mart_db.raw.pos_csv_stream')     AS pos_pending,
    SYSTEM$STREAM_HAS_DATA('global_mart_db.raw.iot_json_stream')    AS iot_pending,
    SYSTEM$STREAM_HAS_DATA('global_mart_db.raw.erp_parquet_stream') AS erp_pending;

-- NEXT → 04_gold_layer.sql
