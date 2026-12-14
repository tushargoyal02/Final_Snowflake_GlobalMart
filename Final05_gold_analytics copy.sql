-- ================================================================
--  GLOBALMART RETAIL DATA PLATFORM
--  FILE 05 of 06 — GOLD ANALYTICS LAYER  (business questions + SQL)
--  Run AFTER 04_gold_layer.sql.  Every query is independent —
--  copy / paste / run one at a time.
--
--  SECTIONS
--    A  Sales performance          fct_daily_sales, dim_date
--    B  Profitability              fct_gross_margin
--    C  Store operations (IoT)     fct_store_iot_daily, fct_sales_vs_iot
--    D  Sales x IoT                cross-source insight
--    E  Supplier & procurement     stg_erp_orders + dim_supplier
--    F  Executive KPI scorecard    one-row summary
--    G  POC business questions     (G0 re-creates the IoT views if missing)
--                                  3-way cross-file JOIN, cold-storage
--                                  breach vs Food & Bev, alert analysis
--    H  Platform health            freshness, loads, tasks, streams
--
--  No CURRENT_DATE() anywhere — the data is from 2023.
--
--  GRAIN REMINDER (avoids double counting)
--    fct_daily_sales     : date + store + category
--    fct_gross_margin    : store + category
--    fct_store_iot_daily : date + store
--    fct_sales_vs_iot    : date + store + category → IoT columns repeat
--                          per category, so NEVER SUM() IoT columns from it;
--                          use fct_store_iot_daily for IoT totals.
-- ================================================================

USE DATABASE global_mart_db;
USE SCHEMA   global_mart_db.marts;
USE WAREHOUSE compute_wh;


-- ################################################################
-- SECTION A — SALES PERFORMANCE
-- ################################################################

-- ──────────────────────────────────────────────────────────────
-- A1. Which categories drive the most revenue, and how concentrated
--     is our business?
-- Chart: bar (revenue) + 100% stacked / donut (share)
-- ──────────────────────────────────────────────────────────────
SELECT
    category,
    ROUND(SUM(total_revenue), 2)                                   AS revenue,
    SUM(total_units)                                               AS units_sold,
    SUM(total_txns)                                                AS transactions,
    ROUND(SUM(total_revenue) / SUM(SUM(total_revenue)) OVER () * 100, 1) AS pct_of_total,
    RANK() OVER (ORDER BY SUM(total_revenue) DESC)                 AS revenue_rank
FROM   fct_daily_sales
GROUP  BY category
ORDER  BY revenue DESC;


-- ──────────────────────────────────────────────────────────────
-- A2. How is revenue trending month over month?
-- Chart: column + line (MoM %)
-- ──────────────────────────────────────────────────────────────
WITH monthly AS (
    SELECT
        DATE_TRUNC('month', report_date)  AS month_start,
        ROUND(SUM(total_revenue), 2)      AS revenue,
        SUM(total_txns)                   AS transactions
    FROM   fct_daily_sales
    GROUP  BY 1
)
SELECT
    month_start,
    revenue,
    transactions,
    LAG(revenue) OVER (ORDER BY month_start)                         AS prev_month_revenue,
    ROUND( (revenue - LAG(revenue) OVER (ORDER BY month_start))
           / NULLIF(LAG(revenue) OVER (ORDER BY month_start), 0) * 100, 1) AS mom_growth_pct
FROM   monthly
ORDER  BY month_start;


-- ──────────────────────────────────────────────────────────────
-- A3. What does the daily revenue trend look like once noise is
--     smoothed out? (7-day moving average)
-- Chart: line (daily) + line (7-day MA)
-- ──────────────────────────────────────────────────────────────
WITH daily AS (
    SELECT report_date, ROUND(SUM(total_revenue), 2) AS revenue
    FROM   fct_daily_sales
    GROUP  BY report_date
)
SELECT
    report_date,
    revenue,
    ROUND(AVG(revenue) OVER (ORDER BY report_date
                             ROWS BETWEEN 6 PRECEDING AND CURRENT ROW), 2) AS revenue_7d_ma
FROM   daily
ORDER  BY report_date;


-- ──────────────────────────────────────────────────────────────
-- A4. Which stores are top / bottom performers, and what share of
--     total revenue does each contribute?
-- Chart: ranked horizontal bar, colour by performance quartile
-- ──────────────────────────────────────────────────────────────
SELECT
    store_id,
    store_name,
    store_city,
    ROUND(SUM(total_revenue), 2)                                         AS revenue,
    ROUND(SUM(total_revenue) / SUM(SUM(total_revenue)) OVER () * 100, 1) AS pct_of_total,
    RANK()  OVER (ORDER BY SUM(total_revenue) DESC)                      AS revenue_rank,
    NTILE(4) OVER (ORDER BY SUM(total_revenue) DESC)                     AS quartile   -- 1 = top
FROM   fct_daily_sales
GROUP  BY store_id, store_name, store_city
ORDER  BY revenue_rank;


-- ──────────────────────────────────────────────────────────────
-- A5. Do weekends sell differently from weekdays?  (uses dim_date)
-- Chart: clustered bar by day_name, or weekend vs weekday KPI cards
-- ──────────────────────────────────────────────────────────────
SELECT
    d.day_of_week,
    d.day_name,
    d.is_weekend,
    COUNT(DISTINCT f.report_date)                                   AS days_in_data,
    ROUND(SUM(f.total_revenue), 2)                                  AS revenue,
    ROUND(SUM(f.total_revenue) / COUNT(DISTINCT f.report_date), 2)  AS avg_revenue_per_day,
    ROUND(SUM(f.total_revenue) / NULLIF(SUM(f.total_txns), 0), 2)   AS avg_revenue_per_txn
FROM   fct_daily_sales f
JOIN   dim_date        d ON d.date_key = f.report_date
GROUP  BY d.day_of_week, d.day_name, d.is_weekend
ORDER  BY d.day_of_week;


-- ──────────────────────────────────────────────────────────────
-- A6. What is the best-selling category in EACH store?
--     (store x category winners)
-- Chart: table / matrix with data bars
-- ──────────────────────────────────────────────────────────────
SELECT
    store_id,
    store_name,
    category,
    ROUND(SUM(total_revenue), 2) AS revenue
FROM   fct_daily_sales
GROUP  BY store_id, store_name, category
QUALIFY RANK() OVER (PARTITION BY store_id ORDER BY SUM(total_revenue) DESC) = 1
ORDER  BY store_id;


-- ──────────────────────────────────────────────────────────────
-- A7. Which stores have the best basket size and customer reach?
-- Chart: scatter (x = unique customers, y = avg basket, size = revenue)
-- NOTE: unique_customers is per day+store+category, so summing it
--       counts a returning customer more than once -> label it
--       "customer-days", not distinct customers.
-- ──────────────────────────────────────────────────────────────
SELECT
    store_id,
    store_name,
    ROUND(SUM(total_revenue), 2)                                  AS revenue,
    SUM(total_txns)                                               AS transactions,
    ROUND(SUM(total_revenue) / NULLIF(SUM(total_txns), 0), 2)     AS revenue_per_txn,
    SUM(unique_customers)                                         AS customer_days,
    ROUND(SUM(total_revenue) / NULLIF(SUM(unique_customers), 0), 2) AS revenue_per_customer_day
FROM   fct_daily_sales
GROUP  BY store_id, store_name
ORDER  BY revenue_per_txn DESC;


-- ################################################################
-- SECTION B — PROFITABILITY
-- ################################################################

-- ──────────────────────────────────────────────────────────────
-- B1. Which categories are the most / least profitable?
-- Chart: bar (gross margin %) with revenue as a secondary measure
-- Margin % is recomputed from sums — never AVG() the stored pct.
-- ──────────────────────────────────────────────────────────────
SELECT
    category,
    ROUND(SUM(total_revenue), 2)                                       AS revenue,
    ROUND(SUM(total_cost), 2)                                          AS cogs,
    ROUND(SUM(gross_profit), 2)                                        AS gross_profit,
    ROUND(SUM(gross_profit) / NULLIF(SUM(total_revenue), 0) * 100, 1)  AS gross_margin_pct,
    SUM(total_units_sold)                                              AS units_sold
FROM   fct_gross_margin
GROUP  BY category
ORDER  BY gross_margin_pct DESC;


-- ──────────────────────────────────────────────────────────────
-- B2. Which stores earn the most gross profit, and who is below
--     the company-wide margin?
-- Chart: bar (profit) with a reference line at company margin
-- ──────────────────────────────────────────────────────────────
WITH store_margin AS (
    SELECT
        store_id, store_name, store_city,
        SUM(total_revenue) AS revenue,
        SUM(gross_profit)  AS gross_profit
    FROM   fct_gross_margin
    GROUP  BY store_id, store_name, store_city
),
company AS (
    SELECT SUM(gross_profit) / NULLIF(SUM(total_revenue), 0) * 100 AS company_margin_pct
    FROM   fct_gross_margin
)
SELECT
    s.store_id, s.store_name, s.store_city,
    ROUND(s.revenue, 2)                                         AS revenue,
    ROUND(s.gross_profit, 2)                                    AS gross_profit,
    ROUND(s.gross_profit / NULLIF(s.revenue, 0) * 100, 1)       AS gross_margin_pct,
    ROUND(c.company_margin_pct, 1)                              AS company_margin_pct,
    CASE WHEN s.gross_profit / NULLIF(s.revenue, 0) * 100 < c.company_margin_pct
         THEN 'BELOW AVERAGE' ELSE 'ABOVE AVERAGE' END          AS vs_company
FROM   store_margin s
CROSS  JOIN company c
ORDER  BY gross_margin_pct DESC;


-- ──────────────────────────────────────────────────────────────
-- B3. Which store + category combinations are loss-making or thin?
--     (action list for pricing / procurement)
-- Threshold 15% is an example — change to suit the business.
-- ──────────────────────────────────────────────────────────────
SELECT
    store_id, store_name, category,
    total_revenue, total_cost, gross_profit, gross_margin_pct,
    total_units_sold,
    CASE WHEN gross_profit < 0          THEN 'LOSS'
         WHEN gross_margin_pct < 15     THEN 'THIN MARGIN'
         ELSE 'OK' END                  AS margin_flag
FROM   fct_gross_margin
WHERE  gross_profit < 0 OR gross_margin_pct < 15
ORDER  BY gross_margin_pct;


-- ──────────────────────────────────────────────────────────────
-- B4. Margin heat-map data: store x category
-- Chart: matrix / heat-map (rows = store, columns = category,
--        colour = gross_margin_pct)
-- ──────────────────────────────────────────────────────────────
SELECT
    store_id,
    category,
    gross_margin_pct,
    gross_profit,
    total_revenue
FROM   fct_gross_margin
ORDER  BY store_id, category;


-- ################################################################
-- SECTION C — STORE OPERATIONS (IoT)
-- ################################################################

-- ──────────────────────────────────────────────────────────────
-- C1. What does each store's environment look like on average?
--     (temperature, humidity, occupancy, power, queue)
-- Chart: small-multiple bars / table with conditional formatting
-- ──────────────────────────────────────────────────────────────
SELECT
    store_id,
    store_name,
    COUNT(*)                          AS days_with_data,
    ROUND(AVG(avg_temp_c), 1)         AS avg_temp_c,
    ROUND(MAX(max_temp_c), 1)         AS peak_temp_c,
    ROUND(AVG(avg_humidity_pct), 1)   AS avg_humidity_pct,
    ROUND(AVG(avg_occupancy_pct), 1)  AS avg_occupancy_pct,
    ROUND(AVG(avg_power_kw), 2)       AS avg_power_kw,
    ROUND(AVG(avg_queue_length), 1)   AS avg_queue_length
FROM   fct_store_iot_daily
GROUP  BY store_id, store_name
ORDER  BY store_id;


-- ──────────────────────────────────────────────────────────────
-- C2. How many days did each store breach temperature / overcrowd /
--     run low on shelf stock?  (rule thresholds from file 07:
--     temp > 25, occupancy > 80, shelf weight < 5)
-- Chart: stacked bar by store, one segment per alert type
-- Uses store-day grain from fct_store_iot_daily — not the
-- category-grain fct_sales_vs_iot — so days are not multiplied.
-- ──────────────────────────────────────────────────────────────
SELECT
    store_id,
    store_name,
    COUNT(*)                                                         AS total_days,
    SUM(IFF(avg_temp_c        > 25, 1, 0))                           AS temp_breach_days,
    SUM(IFF(avg_occupancy_pct > 80, 1, 0))                           AS overcrowd_days,
    SUM(IFF(avg_weight_kg     <  5, 1, 0))                           AS low_stock_days,
    ROUND(SUM(IFF(avg_temp_c > 25 OR avg_occupancy_pct > 80 OR avg_weight_kg < 5, 1, 0))
          / COUNT(*) * 100, 1)                                       AS pct_days_with_any_alert
FROM   fct_store_iot_daily
GROUP  BY store_id, store_name
ORDER  BY pct_days_with_any_alert DESC;


-- ──────────────────────────────────────────────────────────────
-- C3. Which stores have device-health problems (low batteries)?
-- Chart: ranked bar + table
-- ──────────────────────────────────────────────────────────────
SELECT
    store_id,
    store_name,
    MAX(device_count)                                              AS max_devices_seen,
    SUM(low_battery_cnt)                                           AS low_battery_events,
    SUM(event_count)                                               AS total_events,
    ROUND(SUM(low_battery_cnt) / NULLIF(SUM(event_count), 0) * 100, 2) AS low_battery_pct
FROM   fct_store_iot_daily
GROUP  BY store_id, store_name
ORDER  BY low_battery_pct DESC;


-- ──────────────────────────────────────────────────────────────
-- C4. What is the daily operational status mix across the chain?
--     (NORMAL / TEMP_BREACH / OVERCROWD / LOW_STOCK)
-- Chart: 100% stacked column over time
-- fct_sales_vs_iot is category grain, so count distinct store-days.
-- ──────────────────────────────────────────────────────────────
SELECT
    report_date,
    operational_status,
    COUNT(DISTINCT store_id) AS stores
FROM   fct_sales_vs_iot
GROUP  BY report_date, operational_status
ORDER  BY report_date, operational_status;


-- ################################################################
-- SECTION D — SALES x IoT  (the cross-source insights)
-- Join at STORE-DAY grain: pre-aggregate sales first, then join
-- to fct_store_iot_daily so nothing fans out.
-- ################################################################

-- ──────────────────────────────────────────────────────────────
-- D1. Footfall-to-sale conversion: of the people entering each
--     store, how many transactions result?
-- Chart: bar (conversion) + line (footfall)
-- ──────────────────────────────────────────────────────────────
WITH sales_day AS (
    SELECT report_date, store_id,
           SUM(total_revenue) AS revenue,
           SUM(total_txns)    AS txns
    FROM   fct_daily_sales
    GROUP  BY report_date, store_id
)
SELECT
    s.store_id,
    i.store_name,
    SUM(i.total_footfall)                                         AS total_footfall,
    SUM(s.txns)                                                   AS transactions,
    ROUND(SUM(s.txns) / NULLIF(SUM(i.total_footfall), 0) * 100, 2) AS conversion_pct,
    ROUND(SUM(s.revenue) / NULLIF(SUM(i.total_footfall), 0), 2)   AS revenue_per_visitor
FROM   sales_day s
JOIN   fct_store_iot_daily i
       ON i.store_id = s.store_id AND i.event_date = s.report_date
GROUP  BY s.store_id, i.store_name
ORDER  BY conversion_pct DESC;


-- ──────────────────────────────────────────────────────────────
-- D2. Does an alert day cost us sales?
--     Revenue per store-day on NORMAL vs alert days.
-- Chart: clustered bar (status vs avg revenue/day)
-- ──────────────────────────────────────────────────────────────
WITH sales_day AS (
    SELECT report_date, store_id, SUM(total_revenue) AS revenue
    FROM   fct_daily_sales
    GROUP  BY report_date, store_id
),
iot_status AS (
    SELECT event_date, store_id,
           CASE WHEN avg_temp_c        > 25 THEN 'TEMP_BREACH'
                WHEN avg_occupancy_pct > 80 THEN 'OVERCROWD'
                WHEN avg_weight_kg     <  5 THEN 'LOW_STOCK'
                ELSE 'NORMAL' END AS operational_status
    FROM   fct_store_iot_daily
)
SELECT
    t.operational_status,
    COUNT(*)                         AS store_days,
    ROUND(AVG(s.revenue), 2)         AS avg_revenue_per_store_day,
    ROUND(MIN(s.revenue), 2)         AS min_revenue,
    ROUND(MAX(s.revenue), 2)         AS max_revenue
FROM   sales_day s
JOIN   iot_status t ON t.store_id = s.store_id AND t.event_date = s.report_date
GROUP  BY t.operational_status
ORDER  BY avg_revenue_per_store_day DESC;


-- ──────────────────────────────────────────────────────────────
-- D3. Is revenue correlated with temperature, footfall, queue
--     length or occupancy?  (+1 strong positive, -1 strong negative)
-- Chart: correlation table, then scatter for the strongest pair
-- ──────────────────────────────────────────────────────────────
WITH sales_day AS (
    SELECT report_date, store_id, SUM(total_revenue) AS revenue
    FROM   fct_daily_sales
    GROUP  BY report_date, store_id
)
SELECT
    COUNT(*)                                              AS store_days,
    ROUND(CORR(s.revenue, i.avg_temp_c),        3)        AS corr_revenue_temp,
    ROUND(CORR(s.revenue, i.total_footfall),    3)        AS corr_revenue_footfall,
    ROUND(CORR(s.revenue, i.avg_queue_length),  3)        AS corr_revenue_queue,
    ROUND(CORR(s.revenue, i.avg_occupancy_pct), 3)        AS corr_revenue_occupancy,
    ROUND(CORR(s.revenue, i.avg_power_kw),      3)        AS corr_revenue_power
FROM   sales_day s
JOIN   fct_store_iot_daily i
       ON i.store_id = s.store_id AND i.event_date = s.report_date;


-- ──────────────────────────────────────────────────────────────
-- D4. Energy efficiency: how much revenue do we earn per kW of
--     average power draw, store by store?
-- Chart: bar (revenue per kW)
-- ──────────────────────────────────────────────────────────────
WITH sales_store AS (
    SELECT store_id, SUM(total_revenue) AS revenue
    FROM   fct_daily_sales
    GROUP  BY store_id
),
iot_store AS (
    SELECT store_id, store_name, AVG(avg_power_kw) AS avg_power_kw
    FROM   fct_store_iot_daily
    GROUP  BY store_id, store_name
)
SELECT
    i.store_id,
    i.store_name,
    ROUND(s.revenue, 2)                                 AS revenue,
    ROUND(i.avg_power_kw, 2)                            AS avg_power_kw,
    ROUND(s.revenue / NULLIF(i.avg_power_kw, 0), 2)     AS revenue_per_avg_kw
FROM   sales_store s
JOIN   iot_store   i ON i.store_id = s.store_id
ORDER  BY revenue_per_avg_kw DESC;


-- ################################################################
-- SECTION E — SUPPLIER & PROCUREMENT
-- dim_supplier holds no measures, so supplier performance is read
-- from silver stg_erp_orders and labelled with the gold dimension.
-- ################################################################

-- ──────────────────────────────────────────────────────────────
-- E1. Which suppliers deliver late, and how long is their lead time?
-- Chart: bar (late %) + table
-- ──────────────────────────────────────────────────────────────
SELECT
    ds.supplier_id,
    ds.supplier_name,
    COUNT(DISTINCT e.order_id)                                          AS orders,
    ROUND(AVG(e.lead_time_days), 1)                                     AS avg_lead_time_days,
    SUM(IFF(e.is_late, 1, 0))                                           AS late_orders,
    ROUND(SUM(IFF(e.is_late, 1, 0)) / NULLIF(COUNT(*), 0) * 100, 1)     AS late_pct,
    ROUND(SUM(e.quantity_received) / NULLIF(SUM(e.quantity_ordered), 0) * 100, 1) AS fill_rate_pct
FROM   global_mart_db.staging.stg_erp_orders e
JOIN   dim_supplier ds ON ds.supplier_id = e.supplier_id
GROUP  BY ds.supplier_id, ds.supplier_name
ORDER  BY late_pct DESC;


-- ──────────────────────────────────────────────────────────────
-- E2. What is the order-status pipeline right now?
--     (Pending / Confirmed / Shipped / Delivered / Delayed)
-- Chart: funnel or donut
-- ──────────────────────────────────────────────────────────────
SELECT
    order_status,
    COUNT(*)                         AS orders,
    ROUND(SUM(total_cost), 2)        AS order_value
FROM   global_mart_db.staging.stg_erp_orders
GROUP  BY order_status
ORDER  BY orders DESC;


-- ──────────────────────────────────────────────────────────────
-- E3. Where is unit cost highest / most volatile by category?
--     (feeds the COGS used in fct_gross_margin)
-- Chart: box-plot or bar with min/avg/max
-- ──────────────────────────────────────────────────────────────
SELECT
    category,
    ROUND(MIN(unit_cost), 2)   AS min_unit_cost,
    ROUND(AVG(unit_cost), 2)   AS avg_unit_cost,
    ROUND(MAX(unit_cost), 2)   AS max_unit_cost,
    ROUND(STDDEV(unit_cost), 2) AS stddev_unit_cost
FROM   global_mart_db.staging.stg_erp_orders
WHERE  unit_cost > 0
GROUP  BY category
ORDER  BY stddev_unit_cost DESC;


-- ################################################################
-- SECTION F — EXECUTIVE KPI SCORECARD (one row)
-- Chart: KPI cards on page 1 of the Power BI report
-- ################################################################
WITH s AS (
    SELECT SUM(total_revenue) AS revenue,
           SUM(total_txns)    AS txns,
           SUM(total_units)   AS units,
           COUNT(DISTINCT store_id) AS stores,
           MIN(report_date)   AS first_day,
           MAX(report_date)   AS last_day
    FROM   fct_daily_sales
),
m AS (
    SELECT SUM(gross_profit) / NULLIF(SUM(total_revenue), 0) * 100 AS margin_pct
    FROM   fct_gross_margin
),
i AS (
    SELECT COUNT(*) AS store_days,
           SUM(IFF(avg_temp_c > 25 OR avg_occupancy_pct > 80 OR avg_weight_kg < 5, 1, 0)) AS alert_store_days
    FROM   fct_store_iot_daily
)
SELECT
    s.first_day,
    s.last_day,
    s.stores,
    ROUND(s.revenue, 2)                            AS total_revenue,
    s.txns                                         AS total_transactions,
    s.units                                        AS total_units,
    ROUND(s.revenue / NULLIF(s.txns, 0), 2)        AS revenue_per_txn,
    ROUND(m.margin_pct, 1)                         AS gross_margin_pct,
    ROUND(i.alert_store_days / NULLIF(i.store_days, 0) * 100, 1) AS pct_store_days_with_alert
FROM   s CROSS JOIN m CROSS JOIN i;


-- ################################################################
-- SECTION G0 — PREREQUISITE: IoT FLATTEN VIEWS (safe to re-run)
-- G1, G3 and G4 read these three views. They are normally created in
-- file 02, section D. If you got
--   "Object 'GLOBAL_MART_DB.RAW.V_IOT_ALERTS' does not exist"
-- section D of file 02 was not run (or failed), so they are re-created
-- here with the SAME definitions. CREATE OR REPLACE is harmless if the
-- views already exist. Requires global_mart_db.raw.iot_json_raw (file 02).
-- ################################################################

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

-- Check: all three views must be listed
SHOW VIEWS LIKE 'V_IOT%' IN SCHEMA global_mart_db.raw;


-- ################################################################
-- SECTION G — POC BUSINESS QUESTIONS  (the reason the platform exists)
-- ################################################################

-- ──────────────────────────────────────────────────────────────
-- G1. THE 3-WAY CROSS-FILE JOIN
--     POS revenue  +  ERP procurement  +  IoT alerts  — per store.
--     Joined on store_id; each source is pre-aggregated first so
--     nothing fans out.
-- Chart: table / bubble (x = alerts, y = margin %, size = revenue)
-- ──────────────────────────────────────────────────────────────
WITH pos AS (                               -- source 1: POS
    SELECT store_id, store_name, SUM(total_revenue) AS revenue, SUM(total_txns) AS txns
    FROM   global_mart_db.marts.fct_daily_sales
    GROUP  BY store_id, store_name
),
erp AS (                                    -- source 2: ERP
    SELECT store_id,
           COUNT(DISTINCT order_id)                         AS purchase_orders,
           ROUND(SUM(IFF(is_late, 1, 0)) / COUNT(*) * 100, 1) AS late_delivery_pct
    FROM   global_mart_db.staging.stg_erp_orders
    GROUP  BY store_id
),
margin AS (                                 -- POS x ERP cost, already in gold
    SELECT store_id,
           ROUND(SUM(gross_profit) / NULLIF(SUM(total_revenue), 0) * 100, 1) AS gross_margin_pct
    FROM   global_mart_db.marts.fct_gross_margin
    GROUP  BY store_id
),
iot AS (                                    -- source 3: IoT alerts
    SELECT store_id, COUNT(*) AS alerts,
           COUNT_IF(alert_type = 'TEMP_BREACH') AS temp_breaches
    FROM   global_mart_db.raw.v_iot_alerts
    GROUP  BY store_id
)
SELECT
    p.store_id,
    p.store_name,
    ROUND(p.revenue, 2)                    AS pos_revenue,
    p.txns                                 AS pos_transactions,
    m.gross_margin_pct,
    e.purchase_orders                      AS erp_orders,
    e.late_delivery_pct                    AS erp_late_pct,
    COALESCE(i.alerts, 0)                  AS iot_alerts,
    COALESCE(i.temp_breaches, 0)           AS iot_temp_breaches
FROM       pos    p
LEFT JOIN  margin m ON m.store_id = p.store_id
LEFT JOIN  erp    e ON e.store_id = p.store_id
LEFT JOIN  iot    i ON i.store_id = p.store_id
ORDER  BY p.revenue DESC;


-- ──────────────────────────────────────────────────────────────
-- G2. "Did the IoT temperature breach cause lower Food & Beverage
--     sales?"  (the store manager's question from the POC)
--     Compare F&B revenue per store-day on breach vs normal days.
-- Chart: clustered bar (breach / normal) by store
-- Category in the data is 'Food & Bev' (INITCAP of the source value).
-- ──────────────────────────────────────────────────────────────
SELECT
    store_id,
    store_name,
    COUNT_IF(is_temp_breach)                                        AS breach_days,
    COUNT_IF(NOT is_temp_breach)                                    AS normal_days,
    ROUND(AVG(IFF(is_temp_breach,     total_revenue, NULL)), 2)     AS avg_fb_revenue_breach_day,
    ROUND(AVG(IFF(NOT is_temp_breach, total_revenue, NULL)), 2)     AS avg_fb_revenue_normal_day,
    ROUND( (AVG(IFF(is_temp_breach, total_revenue, NULL))
          - AVG(IFF(NOT is_temp_breach, total_revenue, NULL)))
          / NULLIF(AVG(IFF(NOT is_temp_breach, total_revenue, NULL)), 0) * 100, 1) AS pct_change_on_breach_day
FROM   global_mart_db.marts.fct_sales_vs_iot
WHERE  category ILIKE 'food%'
GROUP  BY store_id, store_name
HAVING COUNT_IF(is_temp_breach) > 0
ORDER  BY pct_change_on_breach_day;


-- ──────────────────────────────────────────────────────────────
-- G3. Alert mix — which alert type hits which store, and how severe?
-- Chart: stacked bar by store, segment = alert_type; severity as colour
-- ──────────────────────────────────────────────────────────────
SELECT
    store_id, store_name, alert_type, severity,
    COUNT(*) AS alerts
FROM   global_mart_db.raw.v_iot_alerts
GROUP  BY store_id, store_name, alert_type, severity
ORDER  BY alerts DESC;


-- ──────────────────────────────────────────────────────────────
-- G4. Multi-level flatten: what do the sensors read when an alert fires?
--     (v_iot_alert_sensor_context flattens alerts[] and readings[] together)
-- Chart: table / box plot per alert_type + sensor
-- ──────────────────────────────────────────────────────────────
SELECT
    alert_type,
    sensor_name,
    COUNT(*)                     AS readings,
    ROUND(AVG(sensor_value), 2)  AS avg_value,
    ROUND(MIN(sensor_value), 2)  AS min_value,
    ROUND(MAX(sensor_value), 2)  AS max_value
FROM   global_mart_db.raw.v_iot_alert_sensor_context
GROUP  BY alert_type, sensor_name
ORDER  BY alert_type, sensor_name;


-- ──────────────────────────────────────────────────────────────
-- G5. Inventory risk: SKUs at or below reorder level, by store.
--     (erp_inventory_raw — values are read out of the raw_data VARIANT)
-- Chart: ranked bar / table with conditional formatting
-- ──────────────────────────────────────────────────────────────
SELECT *, reorder_level - quantity_on_hand AS shortfall
FROM (
    SELECT
        raw_data:store_id::VARCHAR           AS store_id,
        raw_data:warehouse_id::VARCHAR       AS warehouse_id,
        raw_data:category::VARCHAR           AS category,
        raw_data:product_sku::VARCHAR        AS product_sku,
        raw_data:quantity_on_hand::INTEGER   AS quantity_on_hand,
        raw_data:reorder_level::INTEGER      AS reorder_level
    FROM global_mart_db.raw.erp_inventory_raw
)
WHERE  quantity_on_hand <= reorder_level
ORDER  BY shortfall DESC;


-- ################################################################
-- SECTION H — PLATFORM HEALTH  (is the pipeline keeping up?)
-- ################################################################
describe table global_mart_db.staging.stg_iot_sensor_readings;


-- H1. Row counts and freshness, layer by layer
SELECT 'bronze pos_csv_raw'    AS object, COUNT(*) AS `rows`, MAX(loaded_at)  AS last_loaded FROM global_mart_db.raw.pos_csv_raw
UNION ALL SELECT 'bronze iot_json_raw',    COUNT(*), MAX(loaded_time)  FROM global_mart_db.raw.iot_json_raw
UNION ALL SELECT 'bronze erp_parquet_raw', COUNT(*), MAX(loaded_time)  FROM global_mart_db.raw.erp_parquet_raw
UNION ALL SELECT 'silver stg_pos_transactions',     COUNT(*), MAX(processed_at) FROM global_mart_db.staging.stg_pos_transactions
UNION ALL SELECT 'silver stg_iot_sensor_readings',  COUNT(*), MAX(_processed_at) FROM global_mart_db.staging.stg_iot_sensor_readings
UNION ALL SELECT 'silver stg_erp_orders',           COUNT(*), MAX(_processed_at) FROM global_mart_db.staging.stg_erp_orders
UNION ALL SELECT 'gold fct_daily_sales',            COUNT(*), MAX(updated_at)    FROM global_mart_db.marts.fct_daily_sales
UNION ALL SELECT 'gold fct_store_iot_daily',        COUNT(*), MAX(updated_at)    FROM global_mart_db.marts.fct_store_iot_daily
UNION ALL SELECT 'gold fct_gross_margin',           COUNT(*), MAX(updated_at)    FROM global_mart_db.marts.fct_gross_margin
UNION ALL SELECT 'gold fct_sales_vs_iot',           COUNT(*), MAX(updated_at)    FROM global_mart_db.marts.fct_sales_vs_iot;

-- H2. Streams waiting to be consumed (all should be FALSE when caught up)
SELECT
    SYSTEM$STREAM_HAS_DATA('global_mart_db.raw.pos_csv_stream')       AS bronze_pos,
    SYSTEM$STREAM_HAS_DATA('global_mart_db.raw.iot_json_stream')      AS bronze_iot,
    SYSTEM$STREAM_HAS_DATA('global_mart_db.raw.erp_parquet_stream')   AS bronze_erp,
    SYSTEM$STREAM_HAS_DATA('global_mart_db.staging.stg_pos_stream')   AS silver_pos,
    SYSTEM$STREAM_HAS_DATA('global_mart_db.staging.stg_iot_stream')   AS silver_iot,
    SYSTEM$STREAM_HAS_DATA('global_mart_db.staging.stg_erp_stream')   AS silver_erp;

-- H3. Task runs in the last 24 hours — any FAILED?
SELECT name, state, COUNT(*) AS runs, MAX(scheduled_time) AS last_run
FROM   TABLE(global_mart_db.INFORMATION_SCHEMA.TASK_HISTORY(
           SCHEDULED_TIME_RANGE_START => DATEADD('hour', -24, CURRENT_TIMESTAMP())))
GROUP  BY name, state
ORDER  BY name, state;

-- H4. Snowpipe status (executionState = RUNNING, pendingFileCount = 0)
SELECT SYSTEM$PIPE_STATUS('global_mart_db.storage_integrations.pos_csv_raw_pipe')  AS pos_pipe;
SELECT SYSTEM$PIPE_STATUS('global_mart_db.storage_integrations.iot_json_pipe')     AS iot_pipe;
SELECT SYSTEM$PIPE_STATUS('global_mart_db.storage_integrations.erp_parquet_pipe')  AS erp_pipe;