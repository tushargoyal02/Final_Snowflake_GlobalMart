-- ================================================================
--  GLOBALMART RETAIL DATA PLATFORM
--  FILE 04 of 06 — GOLD LAYER  (schema: marts)
--  Run AFTER 03_silver_layer.sql
--
--  PART 1  Streams on the silver tables (change detection)
--  PART 2  Dimension tables  (4)  CREATE + initial INSERT
--  PART 3  Fact tables       (4)  CREATE + initial INSERT
--  PART 4  Incremental refresh — ONE task, ONE transaction
--  PART 5  Materialized views + regular views
--  PART 6  Zero-copy clones (dev env, backup, audit snapshot, A/B test)
--  PART 7  Verify
--
--  STAR SCHEMA
--    dim_store (store_id) · dim_date (date_key) · dim_product (category/SKU)
--    · dim_supplier (supplier_id)  →  fct_daily_sales · fct_gross_margin
--    · fct_store_iot_daily · fct_sales_vs_iot
--
--  RUN ORDER INSIDE THIS FILE (top to bottom is correct)
--    streams → dims → fct_daily_sales, fct_store_iot_daily,
--    fct_gross_margin → fct_sales_vs_iot (last) → refresh task → MVs
--
--  Every block starts with USE statements, so any dimension or fact block
--  can be copy-pasted and run on its own (CREATE OR REPLACE = re-runnable).
-- ================================================================

USE DATABASE  global_mart_db;
USE WAREHOUSE compute_wh;


-- ================================================================
-- PART 1 — STREAMS ON SILVER
-- Created BEFORE the initial load so nothing that lands in silver can
-- be missed. The first task run simply re-processes everything once
-- (every refresh statement is idempotent).
--
-- WHY A SINGLE REFRESH TASK (important design rule)
--   A stream is consumed by whichever statement commits first. If
--   several tasks read the same stream, the first one empties it and the
--   others silently miss the change. All gold refreshes therefore run
--   inside ONE task and ONE transaction: every statement sees the same
--   snapshot of each stream, and the offsets advance once, at COMMIT.
-- ================================================================

USE SCHEMA global_mart_db.staging;

CREATE OR REPLACE STREAM global_mart_db.staging.stg_pos_stream
    ON TABLE    global_mart_db.staging.stg_pos_transactions
    APPEND_ONLY = TRUE
    COMMENT     = 'New silver POS rows → gold refresh';

CREATE OR REPLACE STREAM global_mart_db.staging.stg_iot_stream
    ON TABLE    global_mart_db.staging.stg_iot_sensor_readings
    APPEND_ONLY = TRUE
    COMMENT     = 'New silver IoT rows → gold refresh';

-- Standard stream: silver ERP rows are UPDATED by the MERGE task
CREATE OR REPLACE STREAM global_mart_db.staging.stg_erp_stream
    ON TABLE global_mart_db.staging.stg_erp_orders
    COMMENT  = 'New / changed silver ERP rows → gold refresh';

SHOW STREAMS IN SCHEMA global_mart_db.staging;



-- ================================================================
-- PART 2 — DIMENSION TABLES
-- ================================================================


-- ──────────────────────────────────────────────────────────────
-- DIM 1: dim_store
-- Source : stg_pos_transactions
-- Grain  : one row per store_id
-- ──────────────────────────────────────────────────────────────
USE DATABASE global_mart_db; USE SCHEMA global_mart_db.marts; USE WAREHOUSE compute_wh;

CREATE OR REPLACE TABLE global_mart_db.marts.dim_store (
    store_id     VARCHAR(10)   NOT NULL,
    store_name   VARCHAR(100),
    store_city   VARCHAR(50),
    store_region VARCHAR(50),
    country      VARCHAR(50)   DEFAULT 'Turkey',
    updated_at   TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
)
DATA_RETENTION_TIME_IN_DAYS = 30
COMMENT = 'Dim: one row per store — join key = store_id';

INSERT INTO global_mart_db.marts.dim_store
    (store_id, store_name, store_city, store_region)
SELECT DISTINCT
    store_id, store_name, store_city, store_region
FROM   global_mart_db.staging.stg_pos_transactions
WHERE  store_id IS NOT NULL;

-- Verify — expect 10 rows
SELECT * FROM global_mart_db.marts.dim_store ORDER BY store_id;


-- ──────────────────────────────────────────────────────────────
-- DIM 2: dim_product
-- Source : stg_pos_transactions
-- Grain  : one row per product_sku
-- ──────────────────────────────────────────────────────────────
USE DATABASE global_mart_db; USE SCHEMA global_mart_db.marts; USE WAREHOUSE compute_wh;

CREATE OR REPLACE TABLE global_mart_db.marts.dim_product (
    product_sku  VARCHAR(30)   NOT NULL,
    product_name VARCHAR(200),
    category     VARCHAR(50),
    subcategory  VARCHAR(30),
    updated_at   TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
)
DATA_RETENTION_TIME_IN_DAYS = 30
COMMENT = 'Dim: one row per product_sku — category hierarchy';

-- If one SKU appears with different names/categories, keep one row per SKU
INSERT INTO global_mart_db.marts.dim_product
    (product_sku, product_name, category, subcategory)
SELECT
    product_sku,
    MAX(product_name),
    MAX(category),
    MAX(subcategory)
FROM   global_mart_db.staging.stg_pos_transactions
WHERE  product_sku IS NOT NULL
GROUP BY product_sku;

-- Verify
SELECT COUNT(*) AS total_products, COUNT(DISTINCT category) AS categories
FROM   global_mart_db.marts.dim_product;


-- ──────────────────────────────────────────────────────────────
-- DIM 3: dim_date
-- Source : generated from MIN/MAX transaction date in silver POS
-- Grain  : one row per calendar day
-- ──────────────────────────────────────────────────────────────
USE DATABASE global_mart_db; USE SCHEMA global_mart_db.marts; USE WAREHOUSE compute_wh;

CREATE OR REPLACE TABLE global_mart_db.marts.dim_date (
    date_key     DATE          NOT NULL,
    day_of_week  INTEGER,
    day_name     VARCHAR(10),
    day_of_month INTEGER,
    day_of_year  INTEGER,
    week_of_year INTEGER,
    month_number INTEGER,
    month_name   VARCHAR(10),
    quarter      INTEGER,
    quarter_name VARCHAR(6),
    year         INTEGER,
    is_weekend   BOOLEAN,
    month_year   VARCHAR(8),
    quarter_year VARCHAR(7),
    updated_at   TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
)
DATA_RETENTION_TIME_IN_DAYS = 30
COMMENT = 'Dim: calendar date spine — join key = date_key';

INSERT INTO global_mart_db.marts.dim_date (
    date_key, day_of_week, day_name, day_of_month, day_of_year,
    week_of_year, month_number, month_name, quarter, quarter_name,
    year, is_weekend, month_year, quarter_year
)
WITH
date_range AS (
    SELECT
        MIN(DATE(transaction_ts)) AS start_date,
        MAX(DATE(transaction_ts)) AS end_date
    FROM global_mart_db.staging.stg_pos_transactions
),
row_nums AS (
    -- ROW_NUMBER must sit inside a SELECT (Snowflake rule)
    SELECT ROW_NUMBER() OVER (ORDER BY SEQ4()) - 1 AS n
    FROM   TABLE(GENERATOR(ROWCOUNT => 400))
),
date_spine AS (
    SELECT DATEADD('day', r.n, dr.start_date) AS d
    FROM   row_nums r
    CROSS JOIN date_range dr
    WHERE  DATEADD('day', r.n, dr.start_date) <= dr.end_date
)
SELECT
    d,
    DAYOFWEEKISO(d),
    DAYNAME(d),
    DAY(d),
    DAYOFYEAR(d),
    WEEKOFYEAR(d),
    MONTH(d),
    MONTHNAME(d),
    QUARTER(d),
    'Q' || QUARTER(d),
    YEAR(d),
    DAYOFWEEKISO(d) IN (6, 7),
    TO_CHAR(d, 'Mon-YYYY'),
    'Q' || QUARTER(d) || '-' || YEAR(d)
FROM date_spine
ORDER BY d;

-- Verify — one row per day
SELECT MIN(date_key) AS first_date, MAX(date_key) AS last_date, COUNT(*) AS total_days
FROM   global_mart_db.marts.dim_date;


-- ──────────────────────────────────────────────────────────────
-- DIM 4: dim_supplier
-- Source : stg_erp_orders
-- Grain  : one row per supplier_id
-- ──────────────────────────────────────────────────────────────
USE DATABASE global_mart_db; USE SCHEMA global_mart_db.marts; USE WAREHOUSE compute_wh;

CREATE OR REPLACE TABLE global_mart_db.marts.dim_supplier (
    supplier_id   VARCHAR(10)   NOT NULL,
    supplier_name VARCHAR(100),
    supplier_city VARCHAR(50),
    updated_at    TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
)
DATA_RETENTION_TIME_IN_DAYS = 30
COMMENT = 'Dim: one row per supplier — from ERP, join key = supplier_id';

-- supplier_city comes from silver (stg_erp_orders.supplier_city)
INSERT INTO global_mart_db.marts.dim_supplier
    (supplier_id, supplier_name, supplier_city)
SELECT
    supplier_id,
    MAX(supplier_name),
    MAX(supplier_city)
FROM   global_mart_db.staging.stg_erp_orders
WHERE  supplier_id IS NOT NULL
GROUP BY supplier_id;

-- Verify
SELECT * FROM global_mart_db.marts.dim_supplier ORDER BY supplier_id;


-- ================================================================
-- PART 3 — FACT TABLES
-- ================================================================


-- ──────────────────────────────────────────────────────────────
-- FACT 1: fct_daily_sales
-- Source : stg_pos_transactions
-- Grain  : report_date + store_id + category
-- ──────────────────────────────────────────────────────────────
USE DATABASE global_mart_db; USE SCHEMA global_mart_db.marts; USE WAREHOUSE compute_wh;

CREATE OR REPLACE TABLE global_mart_db.marts.fct_daily_sales (
    report_date      DATE          NOT NULL,
    store_id         VARCHAR(10),
    store_name       VARCHAR(100),
    store_city       VARCHAR(50),
    store_region     VARCHAR(50),
    category         VARCHAR(50),
    total_revenue    FLOAT,
    total_units      INTEGER,
    total_txns       INTEGER,
    avg_basket       FLOAT,
    unique_customers INTEGER,
    updated_at       TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
)
DATA_RETENTION_TIME_IN_DAYS = 30
COMMENT = 'Fact: POS daily aggregates — grain = date+store+category';

INSERT INTO global_mart_db.marts.fct_daily_sales (
    report_date, store_id, store_name, store_city, store_region, category,
    total_revenue, total_units, total_txns, avg_basket, unique_customers, updated_at
)
SELECT
    DATE(transaction_ts),
    store_id, store_name, store_city, store_region, category,
    ROUND(SUM(line_total), 2),
    SUM(quantity),
    COUNT(DISTINCT transaction_id),
    ROUND(AVG(line_total), 2),
    COUNT(DISTINCT customer_id),
    CURRENT_TIMESTAMP()
FROM   global_mart_db.staging.stg_pos_transactions
WHERE  line_total > 0
GROUP BY
    DATE(transaction_ts),
    store_id, store_name, store_city, store_region, category;

-- Verify
SELECT
    COUNT(*)                    AS total_rows,
    COUNT(DISTINCT store_id)    AS stores,
    COUNT(DISTINCT category)    AS categories,
    MIN(report_date)            AS first_date,
    MAX(report_date)            AS last_date,
    ROUND(SUM(total_revenue),2) AS grand_total_revenue
FROM global_mart_db.marts.fct_daily_sales;


-- ──────────────────────────────────────────────────────────────
-- FACT 2: fct_gross_margin
-- Source : stg_pos_transactions + stg_erp_orders
-- Grain  : store_id + category
-- Formula: COGS = AVG(ERP unit_cost) x SUM(POS quantity)
--          Each side is aggregated in a CTE BEFORE the join (no fan-out)
-- ──────────────────────────────────────────────────────────────
USE DATABASE global_mart_db; USE SCHEMA global_mart_db.marts; USE WAREHOUSE compute_wh;

CREATE OR REPLACE TABLE global_mart_db.marts.fct_gross_margin (
    store_id         VARCHAR(10),
    store_name       VARCHAR(100),
    store_city       VARCHAR(50),
    category         VARCHAR(50),
    total_revenue    FLOAT,
    total_cost       FLOAT,
    gross_profit     FLOAT,
    gross_margin_pct FLOAT,
    total_units_sold INTEGER,
    total_orders     INTEGER,
    updated_at       TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
)
DATA_RETENTION_TIME_IN_DAYS = 30
COMMENT = 'Fact: gross margin — POS revenue vs ERP unit_cost x units_sold. Grain=store+category';

INSERT INTO global_mart_db.marts.fct_gross_margin
WITH
-- Step 1: POS aggregated per store + category
pos_agg AS (
    SELECT
        store_id,
        store_name,
        store_city,
        category,
        ROUND(SUM(line_total), 2)   AS total_revenue,
        SUM(quantity)               AS total_units_sold,
        ROUND(AVG(unit_price), 2)   AS avg_selling_price
    FROM  global_mart_db.staging.stg_pos_transactions
    WHERE line_total > 0
    GROUP BY store_id, store_name, store_city, category
),
-- Step 2: ERP avg unit_cost per store + category
-- AVG(unit_cost) = average wholesale cost per unit for this store+category
-- Multiplied by POS quantity_sold to get cost of goods sold only
erp_unit AS (
    SELECT
        store_id,
        category,
        ROUND(AVG(unit_cost), 4)        AS avg_unit_cost,
        COUNT(DISTINCT order_id)         AS total_orders
    FROM  global_mart_db.staging.stg_erp_orders
    WHERE unit_cost > 0
    GROUP BY store_id, category
)
-- Step 3: join and compute margin
SELECT
    p.store_id,
    p.store_name,
    p.store_city,
    p.category,
    p.total_revenue,
    ROUND(COALESCE(e.avg_unit_cost, 0)
          * p.total_units_sold, 2)                  AS total_cost,
    ROUND(p.total_revenue
          - COALESCE(e.avg_unit_cost, 0)
          * p.total_units_sold, 2)                  AS gross_profit,
    ROUND(
        (p.total_revenue
            - COALESCE(e.avg_unit_cost, 0) * p.total_units_sold)
        / NULLIF(p.total_revenue, 0) * 100
    , 1)                                            AS gross_margin_pct,
    p.total_units_sold,
    COALESCE(e.total_orders, 0)                     AS total_orders,
    CURRENT_TIMESTAMP()
FROM       pos_agg   p
LEFT JOIN  erp_unit  e
        ON  p.store_id = e.store_id
       AND  p.category = e.category;

-- Verify
SELECT
    category,
    ROUND(SUM(total_revenue), 2)    AS total_revenue,
    ROUND(SUM(total_cost), 2)       AS total_cost,
    ROUND(SUM(gross_profit), 2)     AS gross_profit,
    ROUND(AVG(gross_margin_pct), 1) AS avg_margin_pct
FROM   global_mart_db.marts.fct_gross_margin
GROUP BY category
ORDER BY avg_margin_pct DESC;


-- ──────────────────────────────────────────────────────────────
-- FACT 3: fct_store_iot_daily
-- Source : stg_iot_sensor_readings
-- Grain  : event_date + store_id
-- Method : CASE WHEN pivot — each sensor becomes its own column
-- ──────────────────────────────────────────────────────────────
USE DATABASE global_mart_db; USE SCHEMA global_mart_db.marts; USE WAREHOUSE compute_wh;

CREATE OR REPLACE TABLE global_mart_db.marts.fct_store_iot_daily (
    event_date        DATE,
    store_id          VARCHAR(10),
    store_name        VARCHAR(100),
    avg_temp_c        FLOAT,
    max_temp_c        FLOAT,
    avg_weight_kg     FLOAT,
    avg_footfall      FLOAT,
    total_footfall    INTEGER,
    avg_occupancy_pct FLOAT,
    avg_humidity_pct  FLOAT,
    avg_power_kw      FLOAT,
    avg_queue_length  FLOAT,
    avg_voltage       FLOAT,
    device_count      INTEGER,
    low_battery_cnt   INTEGER,
    event_count       INTEGER,
    updated_at        TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
)
DATA_RETENTION_TIME_IN_DAYS = 30
COMMENT = 'Fact: IoT sensors pivoted — grain = event_date+store_id';

INSERT INTO global_mart_db.marts.fct_store_iot_daily (
    event_date, store_id, store_name,
    avg_temp_c, max_temp_c, avg_weight_kg,
    avg_footfall, total_footfall, avg_occupancy_pct,
    avg_humidity_pct, avg_power_kw, avg_queue_length, avg_voltage,
    device_count, low_battery_cnt, event_count, updated_at
)
SELECT
    DATE(event_ts),
    store_id, store_name,
    ROUND(AVG(CASE WHEN sensor_name = 'temp_c'        THEN sensor_value END), 2),
    ROUND(MAX(CASE WHEN sensor_name = 'temp_c'        THEN sensor_value END), 2),
    ROUND(AVG(CASE WHEN sensor_name = 'weight_kg'     THEN sensor_value END), 2),
    ROUND(AVG(CASE WHEN sensor_name = 'footfall'      THEN sensor_value END), 2),
    SUM(CASE  WHEN sensor_name = 'footfall'           THEN sensor_value END)::INTEGER,
    ROUND(AVG(CASE WHEN sensor_name = 'occupancy_pct' THEN sensor_value END), 2),
    ROUND(AVG(CASE WHEN sensor_name = 'humidity_pct'  THEN sensor_value END), 2),
    ROUND(AVG(CASE WHEN sensor_name = 'power_kw'      THEN sensor_value END), 2),
    ROUND(AVG(CASE WHEN sensor_name = 'queue_length'  THEN sensor_value END), 2),
    ROUND(AVG(CASE WHEN sensor_name = 'voltage'       THEN sensor_value END), 2),
    COUNT(DISTINCT device_id),
    COUNT(DISTINCT CASE WHEN battery_pct < 20 THEN device_id END),
    COUNT(DISTINCT event_id),
    CURRENT_TIMESTAMP()
FROM   global_mart_db.staging.stg_iot_sensor_readings
GROUP BY DATE(event_ts), store_id, store_name;

-- Verify — days where average cold-storage temperature breached 25C
SELECT event_date, store_name, avg_temp_c, max_temp_c, low_battery_cnt
FROM   global_mart_db.marts.fct_store_iot_daily
WHERE  avg_temp_c > 25
ORDER BY max_temp_c DESC;


-- ──────────────────────────────────────────────────────────────
-- FACT 4: fct_sales_vs_iot   (RUN LAST)
-- Source : fct_daily_sales LEFT JOIN fct_store_iot_daily
-- Grain  : report_date + store_id + category
-- ──────────────────────────────────────────────────────────────
USE DATABASE global_mart_db; USE SCHEMA global_mart_db.marts; USE WAREHOUSE compute_wh;

CREATE OR REPLACE TABLE global_mart_db.marts.fct_sales_vs_iot (
    report_date        DATE,
    store_id           VARCHAR(10),
    store_name         VARCHAR(100),
    category           VARCHAR(50),
    total_revenue      FLOAT,
    total_txns         INTEGER,
    avg_basket         FLOAT,
    unique_customers   INTEGER,
    avg_temp_c         FLOAT,
    max_temp_c         FLOAT,
    avg_footfall       FLOAT,
    total_footfall     INTEGER,
    avg_shelf_weight   FLOAT,
    avg_power_kw       FLOAT,
    avg_queue_length   FLOAT,
    avg_occupancy_pct  FLOAT,
    device_count       INTEGER,
    low_battery_cnt    INTEGER,
    is_temp_breach     BOOLEAN,
    is_low_stock       BOOLEAN,
    is_overcrowded     BOOLEAN,
    operational_status VARCHAR(20),
    updated_at         TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
)
DATA_RETENTION_TIME_IN_DAYS = 30
COMMENT = 'Fact: POS + IoT joined on store_id+date. Grain = date+store+category';

INSERT INTO global_mart_db.marts.fct_sales_vs_iot (
    report_date, store_id, store_name, category,
    total_revenue, total_txns, avg_basket, unique_customers,
    avg_temp_c, max_temp_c, avg_footfall, total_footfall,
    avg_shelf_weight, avg_power_kw, avg_queue_length, avg_occupancy_pct,
    device_count, low_battery_cnt,
    is_temp_breach, is_low_stock, is_overcrowded, operational_status, updated_at
)
SELECT
    s.report_date,
    s.store_id, s.store_name, s.category,
    s.total_revenue, s.total_txns, s.avg_basket, s.unique_customers,
    i.avg_temp_c, i.max_temp_c, i.avg_footfall, i.total_footfall,
    i.avg_weight_kg,
    i.avg_power_kw, i.avg_queue_length, i.avg_occupancy_pct,
    i.device_count, i.low_battery_cnt,
    COALESCE(i.avg_temp_c        > 25, FALSE),
    COALESCE(i.avg_weight_kg     < 5,  FALSE),
    COALESCE(i.avg_occupancy_pct > 80, FALSE),
    CASE
        WHEN i.avg_temp_c        > 25 THEN 'TEMP_BREACH'
        WHEN i.avg_occupancy_pct > 80 THEN 'OVERCROWD'
        WHEN i.avg_weight_kg     < 5  THEN 'LOW_STOCK'
        ELSE                               'NORMAL'
    END,
    CURRENT_TIMESTAMP()
FROM      global_mart_db.marts.fct_daily_sales      s
LEFT JOIN global_mart_db.marts.fct_store_iot_daily  i
       ON  s.store_id    = i.store_id
      AND  s.report_date = i.event_date;

-- Verify
SELECT
    operational_status,
    COUNT(*)                     AS store_day_count,
    ROUND(AVG(total_revenue), 2) AS avg_revenue,
    ROUND(AVG(avg_temp_c), 2)    AS avg_temp
FROM   global_mart_db.marts.fct_sales_vs_iot
GROUP BY operational_status
ORDER BY avg_revenue DESC;




-- ================================================================
-- PART 4 — INCREMENTAL REFRESH  (task_refresh_gold)
--
-- Wakes every minute, runs only when any silver stream holds rows.
-- Inside ONE transaction it:
--   1. MERGEs dim_store / dim_product (from POS stream) and
--      dim_supplier (from ERP stream)          → new rows inserted, changed rows updated
--   2. fct_daily_sales      : DELETE affected dates + re-INSERT from full silver
--   3. fct_store_iot_daily  : DELETE affected dates + re-INSERT from full silver
--   4. fct_gross_margin     : full rebuild (cost = AVG ERP unit_cost × POS units)
--   5. fct_sales_vs_iot     : full rebuild from the two refreshed facts
--   COMMIT → all three stream offsets advance together.
-- Any error → ROLLBACK, the streams keep their rows, next run retries.
-- dim_date is a fixed calendar spine (400 days from first sale) and is
-- not refreshed here — rebuild it from PART 2 if the data range grows.
-- ================================================================

USE SCHEMA global_mart_db.utilities;

ALTER TASK IF EXISTS global_mart_db.utilities.task_refresh_gold SUSPEND;

CREATE OR REPLACE TASK global_mart_db.utilities.task_refresh_gold
    WAREHOUSE = compute_wh
    SCHEDULE  = '1 MINUTE'
    WHEN      SYSTEM$STREAM_HAS_DATA('global_mart_db.staging.stg_pos_stream')
           OR SYSTEM$STREAM_HAS_DATA('global_mart_db.staging.stg_iot_stream')
           OR SYSTEM$STREAM_HAS_DATA('global_mart_db.staging.stg_erp_stream')
    COMMENT   = 'Gold refresh: dims MERGE, facts incremental / rebuild — one transaction'
AS
BEGIN
    START TRANSACTION;

    -- 1a. dim_store ------------------------------------------------
    MERGE INTO global_mart_db.marts.dim_store AS tgt
    USING (
        SELECT store_id, MAX(store_name) AS store_name,
               MAX(store_city) AS store_city, MAX(store_region) AS store_region
        FROM   global_mart_db.staging.stg_pos_stream
        WHERE  METADATA$ACTION = 'INSERT' AND store_id IS NOT NULL
        GROUP BY store_id
    ) AS src
    ON tgt.store_id = src.store_id
    WHEN MATCHED THEN UPDATE SET
        tgt.store_name = src.store_name, tgt.store_city = src.store_city,
        tgt.store_region = src.store_region, tgt.updated_at = CURRENT_TIMESTAMP()
    WHEN NOT MATCHED THEN INSERT (store_id, store_name, store_city, store_region)
        VALUES (src.store_id, src.store_name, src.store_city, src.store_region);

    -- 1b. dim_product ----------------------------------------------
    MERGE INTO global_mart_db.marts.dim_product AS tgt
    USING (
        SELECT product_sku, MAX(product_name) AS product_name,
               MAX(category) AS category, MAX(subcategory) AS subcategory
        FROM   global_mart_db.staging.stg_pos_stream
        WHERE  METADATA$ACTION = 'INSERT' AND product_sku IS NOT NULL
        GROUP BY product_sku
    ) AS src
    ON tgt.product_sku = src.product_sku
    WHEN MATCHED THEN UPDATE SET
        tgt.product_name = src.product_name, tgt.category = src.category,
        tgt.subcategory = src.subcategory, tgt.updated_at = CURRENT_TIMESTAMP()
    WHEN NOT MATCHED THEN INSERT (product_sku, product_name, category, subcategory)
        VALUES (src.product_sku, src.product_name, src.category, src.subcategory);

    -- 1c. dim_supplier ---------------------------------------------
    MERGE INTO global_mart_db.marts.dim_supplier AS tgt
    USING (
        SELECT supplier_id, MAX(supplier_name) AS supplier_name,
               MAX(supplier_city) AS supplier_city
        FROM   global_mart_db.staging.stg_erp_stream
        WHERE  METADATA$ACTION = 'INSERT' AND supplier_id IS NOT NULL
        GROUP BY supplier_id
    ) AS src
    ON tgt.supplier_id = src.supplier_id
    WHEN MATCHED THEN UPDATE SET
        tgt.supplier_name = src.supplier_name, tgt.supplier_city = src.supplier_city,
        tgt.updated_at = CURRENT_TIMESTAMP()
    WHEN NOT MATCHED THEN INSERT (supplier_id, supplier_name, supplier_city)
        VALUES (src.supplier_id, src.supplier_name, src.supplier_city);

    -- 2. fct_daily_sales : replace the dates touched by new POS rows ---
    DELETE FROM global_mart_db.marts.fct_daily_sales
    WHERE report_date IN (
        SELECT DISTINCT DATE(transaction_ts)
        FROM   global_mart_db.staging.stg_pos_stream
        WHERE  METADATA$ACTION = 'INSERT'
    );

    INSERT INTO global_mart_db.marts.fct_daily_sales (
        report_date, store_id, store_name, store_city, store_region, category,
        total_revenue, total_units, total_txns, avg_basket, unique_customers, updated_at
    )
    SELECT
        DATE(transaction_ts),
        store_id, store_name, store_city, store_region, category,
        ROUND(SUM(line_total), 2), SUM(quantity),
        COUNT(DISTINCT transaction_id), ROUND(AVG(line_total), 2),
        COUNT(DISTINCT customer_id), CURRENT_TIMESTAMP()
    FROM   global_mart_db.staging.stg_pos_transactions
    WHERE  line_total > 0
      AND  DATE(transaction_ts) IN (
               SELECT DISTINCT DATE(transaction_ts)
               FROM   global_mart_db.staging.stg_pos_stream
               WHERE  METADATA$ACTION = 'INSERT')
    GROUP BY DATE(transaction_ts), store_id, store_name, store_city, store_region, category;

    -- 3. fct_store_iot_daily : replace the dates touched by new IoT rows --
    DELETE FROM global_mart_db.marts.fct_store_iot_daily
    WHERE event_date IN (
        SELECT DISTINCT DATE(event_ts)
        FROM   global_mart_db.staging.stg_iot_stream
        WHERE  METADATA$ACTION = 'INSERT'
    );

    INSERT INTO global_mart_db.marts.fct_store_iot_daily (
        event_date, store_id, store_name,
        avg_temp_c, max_temp_c, avg_weight_kg,
        avg_footfall, total_footfall, avg_occupancy_pct,
        avg_humidity_pct, avg_power_kw, avg_queue_length, avg_voltage,
        device_count, low_battery_cnt, event_count, updated_at
    )
    SELECT
        DATE(event_ts), store_id, store_name,
        ROUND(AVG(CASE WHEN sensor_name = 'temp_c'        THEN sensor_value END), 2),
        ROUND(MAX(CASE WHEN sensor_name = 'temp_c'        THEN sensor_value END), 2),
        ROUND(AVG(CASE WHEN sensor_name = 'weight_kg'     THEN sensor_value END), 2),
        ROUND(AVG(CASE WHEN sensor_name = 'footfall'      THEN sensor_value END), 2),
        SUM(CASE  WHEN sensor_name = 'footfall'           THEN sensor_value END)::INTEGER,
        ROUND(AVG(CASE WHEN sensor_name = 'occupancy_pct' THEN sensor_value END), 2),
        ROUND(AVG(CASE WHEN sensor_name = 'humidity_pct'  THEN sensor_value END), 2),
        ROUND(AVG(CASE WHEN sensor_name = 'power_kw'      THEN sensor_value END), 2),
        ROUND(AVG(CASE WHEN sensor_name = 'queue_length'  THEN sensor_value END), 2),
        ROUND(AVG(CASE WHEN sensor_name = 'voltage'       THEN sensor_value END), 2),
        COUNT(DISTINCT device_id),
        COUNT(DISTINCT CASE WHEN battery_pct < 20 THEN device_id END),
        COUNT(DISTINCT event_id),
        CURRENT_TIMESTAMP()
    FROM   global_mart_db.staging.stg_iot_sensor_readings
    WHERE  DATE(event_ts) IN (
               SELECT DISTINCT DATE(event_ts)
               FROM   global_mart_db.staging.stg_iot_stream
               WHERE  METADATA$ACTION = 'INSERT')
    GROUP BY DATE(event_ts), store_id, store_name;

    -- 4. fct_gross_margin : full rebuild (DELETE, not TRUNCATE, so it stays in the transaction)
    DELETE FROM global_mart_db.marts.fct_gross_margin;

    INSERT INTO global_mart_db.marts.fct_gross_margin
    WITH pos_agg AS (
        SELECT store_id, store_name, store_city, category,
               ROUND(SUM(line_total), 2) AS total_revenue,
               SUM(quantity)             AS total_units_sold,
               ROUND(AVG(unit_price), 2) AS avg_selling_price
        FROM   global_mart_db.staging.stg_pos_transactions
        WHERE  line_total > 0
        GROUP BY store_id, store_name, store_city, category
    ),
    erp_unit AS (
        SELECT store_id, category,
               ROUND(AVG(unit_cost), 4)  AS avg_unit_cost,
               COUNT(DISTINCT order_id)  AS total_orders
        FROM   global_mart_db.staging.stg_erp_orders
        WHERE  unit_cost > 0
        GROUP BY store_id, category
    )
    SELECT
        p.store_id, p.store_name, p.store_city, p.category,
        p.total_revenue,
        ROUND(COALESCE(e.avg_unit_cost, 0) * p.total_units_sold, 2),
        ROUND(p.total_revenue - COALESCE(e.avg_unit_cost, 0) * p.total_units_sold, 2),
        ROUND((p.total_revenue - COALESCE(e.avg_unit_cost, 0) * p.total_units_sold)
              / NULLIF(p.total_revenue, 0) * 100, 1),
        p.total_units_sold,
        COALESCE(e.total_orders, 0),
        CURRENT_TIMESTAMP()
    FROM      pos_agg  p
    LEFT JOIN erp_unit e ON p.store_id = e.store_id AND p.category = e.category;

    -- 5. fct_sales_vs_iot : full rebuild from the two refreshed facts
    DELETE FROM global_mart_db.marts.fct_sales_vs_iot;

    INSERT INTO global_mart_db.marts.fct_sales_vs_iot (
        report_date, store_id, store_name, category,
        total_revenue, total_txns, avg_basket, unique_customers,
        avg_temp_c, max_temp_c, avg_footfall, total_footfall,
        avg_shelf_weight, avg_power_kw, avg_queue_length, avg_occupancy_pct,
        device_count, low_battery_cnt,
        is_temp_breach, is_low_stock, is_overcrowded, operational_status, updated_at
    )
    SELECT
        s.report_date, s.store_id, s.store_name, s.category,
        s.total_revenue, s.total_txns, s.avg_basket, s.unique_customers,
        i.avg_temp_c, i.max_temp_c, i.avg_footfall, i.total_footfall,
        i.avg_weight_kg, i.avg_power_kw, i.avg_queue_length, i.avg_occupancy_pct,
        i.device_count, i.low_battery_cnt,
        COALESCE(i.avg_temp_c        > 25, FALSE),
        COALESCE(i.avg_weight_kg     < 5,  FALSE),
        COALESCE(i.avg_occupancy_pct > 80, FALSE),
        CASE WHEN i.avg_temp_c        > 25 THEN 'TEMP_BREACH'
             WHEN i.avg_occupancy_pct > 80 THEN 'OVERCROWD'
             WHEN i.avg_weight_kg     < 5  THEN 'LOW_STOCK'
             ELSE 'NORMAL' END,
        CURRENT_TIMESTAMP()
    FROM      global_mart_db.marts.fct_daily_sales     s
    LEFT JOIN global_mart_db.marts.fct_store_iot_daily i
           ON s.store_id = i.store_id AND s.report_date = i.event_date;

    COMMIT;

EXCEPTION
    WHEN OTHER THEN
        ROLLBACK;
        RAISE;
END;

ALTER TASK global_mart_db.utilities.task_refresh_gold RESUME;


-- ================================================================
-- PART 5 — MATERIALIZED VIEWS + REGULAR VIEWS
-- Snowflake MV limits that shaped these definitions:
--   no COUNT(DISTINCT) · no CURRENT_DATE() in WHERE · no LATERAL FLATTEN
--   → date windows are applied when querying, COUNT(DISTINCT) lives in
--     a regular view, FLATTEN views live in the raw schema (file 02).
-- ================================================================

USE DATABASE global_mart_db; USE SCHEMA global_mart_db.marts; USE WAREHOUSE compute_wh;

-- MV 1: mv_store_revenue
-- No WHERE clause — filter at query time (Snowflake MV rule)
-- report_date included in GROUP BY so date filters work after the fact
CREATE OR REPLACE MATERIALIZED VIEW global_mart_db.marts.mv_store_revenue AS
SELECT
    store_id, store_name, store_city, store_region, report_date,
    ROUND(SUM(total_revenue), 2) AS revenue,
    SUM(total_txns)              AS txns,
    ROUND(AVG(avg_basket), 2)    AS avg_basket,
    SUM(unique_customers)        AS customers
FROM  global_mart_db.marts.fct_daily_sales
GROUP BY store_id, store_name, store_city, store_region, report_date;

-- Query example — most recent 30 days relative to your data
SELECT store_name, store_city,
    SUM(revenue)   AS revenue_last_30d,
    SUM(txns)      AS txns_last_30d
FROM  global_mart_db.marts.mv_store_revenue
WHERE report_date >= (
    SELECT DATEADD('day', -30, MAX(report_date))
    FROM   global_mart_db.marts.fct_daily_sales
)
GROUP BY store_name, store_city
ORDER BY revenue_last_30d DESC;


-- MV 2: mv_category_revenue
-- COUNT(*) not COUNT(DISTINCT store_id) — Snowflake MV rule
CREATE OR REPLACE MATERIALIZED VIEW global_mart_db.marts.mv_category_revenue AS
SELECT
    category, store_region,
    ROUND(SUM(total_revenue), 2) AS revenue,
    SUM(total_units)             AS units_sold,
    SUM(total_txns)              AS transactions,
    COUNT(*)                     AS row_count
FROM  global_mart_db.marts.fct_daily_sales
GROUP BY category, store_region;

SELECT * FROM global_mart_db.marts.mv_category_revenue
ORDER BY revenue DESC;


-- MV 3: mv_margin_summary
CREATE OR REPLACE MATERIALIZED VIEW global_mart_db.marts.mv_margin_summary AS
SELECT
    store_id, store_name, store_city,
    ROUND(SUM(total_revenue), 2)    AS total_revenue,
    ROUND(SUM(total_cost), 2)       AS total_cost,
    ROUND(SUM(gross_profit), 2)     AS total_profit,
    ROUND(AVG(gross_margin_pct), 1) AS avg_margin_pct,
    SUM(total_units_sold)           AS total_units
FROM  global_mart_db.marts.fct_gross_margin
GROUP BY store_id, store_name, store_city;

SELECT store_name, store_city, total_revenue, total_cost,
       total_profit, avg_margin_pct
FROM  global_mart_db.marts.mv_margin_summary
ORDER BY avg_margin_pct DESC;


-- Regular view: v_category_revenue
-- COUNT(DISTINCT store_id) allowed in regular views, not in MVs
CREATE OR REPLACE VIEW global_mart_db.marts.v_category_revenue AS
SELECT
    category, store_region,
    ROUND(SUM(total_revenue), 2) AS revenue,
    SUM(total_units)             AS units_sold,
    COUNT(DISTINCT store_id)     AS stores_selling
FROM  global_mart_db.marts.fct_daily_sales
GROUP BY category, store_region;


-- ================================================================
-- PART 6 — ZERO-COPY CLONES
-- A clone is a metadata copy: instant, and costs nothing until the
-- clone or the source is modified.
-- ================================================================

USE DATABASE global_mart_db; USE SCHEMA global_mart_db.marts; USE WAREHOUSE compute_wh;

-- 6.1  DEV ENVIRONMENT — production-scale copy of the whole database
CREATE OR REPLACE DATABASE globalmart_dev_db CLONE global_mart_db;

-- Cloned tasks arrive SUSPENDED. Pause any cloned pipe so the dev copy
-- does not ingest the same S3 files a second time.
ALTER PIPE IF EXISTS globalmart_dev_db.storage_integrations.pos_csv_raw_pipe SET PIPE_EXECUTION_PAUSED = TRUE;
ALTER PIPE IF EXISTS globalmart_dev_db.storage_integrations.iot_json_pipe    SET PIPE_EXECUTION_PAUSED = TRUE;
ALTER PIPE IF EXISTS globalmart_dev_db.storage_integrations.erp_parquet_pipe SET PIPE_EXECUTION_PAUSED = TRUE;
ALTER PIPE IF EXISTS globalmart_dev_db.storage_integrations.erp_inventory_pipe SET PIPE_EXECUTION_PAUSED = TRUE;

SELECT COUNT(*) AS dev_fct_daily_sales_rows FROM globalmart_dev_db.marts.fct_daily_sales;
-- DROP DATABASE globalmart_dev_db;     -- when you are finished with it

-- 6.2  PRE-MIGRATION BACKUP — safe rollback point
CREATE OR REPLACE TABLE global_mart_db.marts.fct_daily_sales_backup
    CLONE global_mart_db.marts.fct_daily_sales;

-- Rollback (zero downtime) if a migration goes wrong:
-- ALTER TABLE global_mart_db.marts.fct_daily_sales        RENAME TO fct_daily_sales_bad;
-- ALTER TABLE global_mart_db.marts.fct_daily_sales_backup RENAME TO fct_daily_sales;
-- or atomically:
-- ALTER TABLE global_mart_db.marts.fct_daily_sales SWAP WITH global_mart_db.marts.fct_daily_sales_backup;

-- 6.3  AUDIT SNAPSHOT — state frozen for auditors (clone + Time Travel)
-- AT(OFFSET => -N) needs the source table to be at least N seconds old.
CREATE OR REPLACE TABLE global_mart_db.marts.fct_daily_sales_audit_snapshot
    CLONE global_mart_db.marts.fct_daily_sales AT (OFFSET => -120);

-- Or freeze an exact moment (replace the timestamp):
-- CREATE OR REPLACE TABLE global_mart_db.marts.fct_daily_sales_audit_snapshot
--     CLONE global_mart_db.marts.fct_daily_sales
--     AT (TIMESTAMP => '2026-11-30 10:00:00'::TIMESTAMP_LTZ);

-- 6.4  A/B TEST — try new logic on a clone, production untouched
CREATE OR REPLACE TABLE global_mart_db.marts.fct_daily_sales_test_logic
    CLONE global_mart_db.marts.fct_daily_sales;

ALTER TABLE global_mart_db.marts.fct_daily_sales_test_logic
    ADD COLUMN revenue_per_unit FLOAT;

UPDATE global_mart_db.marts.fct_daily_sales_test_logic
SET    revenue_per_unit = ROUND(total_revenue / NULLIF(total_units, 0), 2);

-- Compare: production has no new column, the clone does
SELECT 'production' AS tbl, COUNT(*) AS cols
FROM   global_mart_db.INFORMATION_SCHEMA.COLUMNS
WHERE  table_schema = 'MARTS' AND table_name = 'FCT_DAILY_SALES'
UNION ALL
SELECT 'clone_test', COUNT(*)
FROM   global_mart_db.INFORMATION_SCHEMA.COLUMNS
WHERE  table_schema = 'MARTS' AND table_name = 'FCT_DAILY_SALES_TEST_LOGIC';

-- Storage proof: clones share micro-partitions with the source
SELECT table_name, active_bytes, clone_group_id
FROM   global_mart_db.INFORMATION_SCHEMA.TABLE_STORAGE_METRICS
WHERE  table_schema = 'MARTS' AND table_name LIKE 'FCT_DAILY_SALES%'
ORDER  BY table_name;


-- ================================================================
-- PART 7 — VERIFY
-- ================================================================

USE DATABASE global_mart_db; USE WAREHOUSE compute_wh;

-- Every task must show state = started
SHOW TASKS IN SCHEMA global_mart_db.utilities;

-- Force one refresh now (optional)
-- EXECUTE TASK global_mart_db.utilities.task_refresh_gold;

SELECT name, state, scheduled_time, error_message
FROM   TABLE(INFORMATION_SCHEMA.TASK_HISTORY(
           SCHEDULED_TIME_RANGE_START => DATEADD('hour', -1, CURRENT_TIMESTAMP()),
           TASK_NAME => 'TASK_REFRESH_GOLD'))
ORDER  BY scheduled_time DESC;

-- Gold streams — FALSE = refresh task has consumed them
SELECT
    SYSTEM$STREAM_HAS_DATA('global_mart_db.staging.stg_pos_stream') AS pos_pending,
    SYSTEM$STREAM_HAS_DATA('global_mart_db.staging.stg_iot_stream') AS iot_pending,
    SYSTEM$STREAM_HAS_DATA('global_mart_db.staging.stg_erp_stream') AS erp_pending;

-- Master row count — every gold object
SELECT 'DIM  : dim_store'       AS layer_table, COUNT(*) AS rows FROM global_mart_db.marts.dim_store
UNION ALL SELECT 'DIM  : dim_product',           COUNT(*) FROM global_mart_db.marts.dim_product
UNION ALL SELECT 'DIM  : dim_date',              COUNT(*) FROM global_mart_db.marts.dim_date
UNION ALL SELECT 'DIM  : dim_supplier',          COUNT(*) FROM global_mart_db.marts.dim_supplier
UNION ALL SELECT 'FACT : fct_daily_sales',       COUNT(*) FROM global_mart_db.marts.fct_daily_sales
UNION ALL SELECT 'FACT : fct_gross_margin',      COUNT(*) FROM global_mart_db.marts.fct_gross_margin
UNION ALL SELECT 'FACT : fct_store_iot_daily',   COUNT(*) FROM global_mart_db.marts.fct_store_iot_daily
UNION ALL SELECT 'FACT : fct_sales_vs_iot',      COUNT(*) FROM global_mart_db.marts.fct_sales_vs_iot
UNION ALL SELECT 'MV   : mv_store_revenue',      COUNT(*) FROM global_mart_db.marts.mv_store_revenue
UNION ALL SELECT 'MV   : mv_category_revenue',   COUNT(*) FROM global_mart_db.marts.mv_category_revenue
UNION ALL SELECT 'MV   : mv_margin_summary',     COUNT(*) FROM global_mart_db.marts.mv_margin_summary
ORDER BY 1;

-- NEXT → 05_gold_analytics.sql
