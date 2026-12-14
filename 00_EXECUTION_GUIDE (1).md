# GlobalMart Snowflake POC — Execution Guide

Six SQL files, one per layer. Run them in order. Every file is self-contained, starts with its own `USE` statements, and ends with verification queries.

| # | File | Layer / schema | What it does |
|---|------|----------------|--------------|
| 01 | `01_schema_design.sql` | Infrastructure | Role, database, 5 schemas, 2 warehouses, 3 file formats, storage integration, external stage |
| 02 | `02_bronze_layer.sql` | **Bronze** — `raw` | 4 raw tables that each hold the source record as one `VARIANT`, 4 Snowpipes that load **every** CSV / Parquet / JSON file in their folder, `REFRESH` backfill, `LATERAL FLATTEN` views, 3 streams |
| 03 | `03_silver_layer.sql` | **Silver** — `staging` | 3 typed tables extracted from the bronze `VARIANT`, one-off full load, stream → task pipelines (INSERT / FLATTEN / MERGE), 2-task DAG, transient buffer |
| 04 | `04_gold_layer.sql` | **Gold** — `marts` | 4 dimensions, 4 facts, incremental refresh task, 3 materialized views, regular views, 4 zero-copy clones |
| 05 | `05_gold_analytics.sql` | **Gold analytics** | 30+ business queries: sales, margin, IoT, cross-source, suppliers, KPI scorecard, 3-way join, platform health |
| 06 | `06_protection_and_cdc_demos.sql` | Demos | Transient / temporary tables, Fail-Safe, Time Travel ×3, UNDROP, stream demos, Snowpipe idempotency |

## Before you start

1. **Generate the data** (laptop): `pip install pandas pyarrow`, then `python3 generate_data.py` and `python3 validate_all_files.py` (expect 31 PASS, 1 WARN, 0 FAIL).
2. **S3 layout** — one bucket, three folders:
   - `pos_csv/` — any number of `.csv` batches; upload **only** `pos_batch_jan_apr.csv` for now if you want the later batches for the file-06 demos
   - `erp_parquet/` — `erp_orders*.parquet` and `erp_inventory*.parquet` (two pipes share this folder, split by file name)
   - `iot_json/` — any number of `.json` batches; start with `iot_events_batch_01.json` and `_02.json`
   - Keep `pos_batch_may_aug.csv`, `pos_batch_sep_dec.csv` and `iot_events_batch_03..05.json` on your laptop for file 06.
3. **AWS**: create IAM role `snowflake-s3-role` with read access to the bucket.
4. In `01_schema_design.sql` replace `<your_account_id>` and `<your-bucket-name>` (both in the integration, and the bucket in the stage URL).

## Run order and what to check

### 01 — Schema design
Run top to bottom. After the `DESC INTEGRATION` statement, copy `STORAGE_AWS_IAM_USER_ARN` and `STORAGE_AWS_EXTERNAL_ID` into the IAM role's trust policy, then continue. The three `LIST @s3_stage/...` statements must show your files.

### 02 — Bronze
Run sections A → F in order. There are **no hard-coded file names** — each pipe loads every file under its folder.

**Bronze keeps the file as it landed.** Every bronze table has the same four columns: `raw_data VARIANT` (the CSV row, Parquet row or JSON document), `source_file`, `file_row_number`, `loaded_time`. The typed columns are extracted from `raw_data` in silver (file 03). CSV rows have no field names, so the pipe labels the raw text values with the header names (`OBJECT_CONSTRUCT`) and nothing is cast until silver.

1. **A, B** — create the 4 tables and the 4 pipes.
2. **C1** — run `SHOW PIPES`. All four pipes normally show the same `notification_channel` ARN. Create ONE S3 event notification (all object-create events → that ARN), or three with prefix filters `pos_csv/`, `iot_json/`, `erp_parquet/` — never overlapping ones.
3. **C2** — `ALTER PIPE … REFRESH` on each pipe loads the files already sitting in S3 (staged within the last 7 days). Anything uploaded later loads by itself.
4. **C3** — wait until all four `SYSTEM$PIPE_STATUS` calls show `pendingFileCount = 0`, then check the row counts. With only the first batches uploaded you should see:

| Table | Rows |
|---|---|
| pos_csv_raw | ≈ 39,521 (Jan-Apr only) |
| erp_parquet_raw | 45,000 |
| erp_inventory_raw | 160 |
| iot_json_raw | 24,000 |

5. **D** — `v_iot_sensor_readings` must be **exactly 2×** `iot_json_raw`.
6. **E** — create the streams only after step 4 is finished. Don't upload new files between the end of file 02 and the end of file 03 section B.

### 03 — Silver
Run A → D. Row counts afterwards: `stg_iot_sensor_readings` = 2 × bronze IoT, `stg_erp_orders` = 45,000, `stg_pos_transactions` ≤ bronze (rows with `total_amount ≤ 0` are dropped). `SHOW TASKS` must show **all 4 tasks `started`**.

### 04 — Gold
Run top to bottom. Expected: `dim_store` 10, `dim_date` = one row per day between the first and last sale, and `fct_gross_margin` should no longer show negative `gross_profit` across the board — spot-check it against `B1` / `B3` in file 05. Then check `SHOW TASKS` → `task_refresh_gold` = `started`.

### 05 — Gold analytics
Run any query on its own. Section F gives the one-row KPI scorecard for Power BI page 1; section G holds the POC business questions.

### 06 — Demos
Each part is independent. Upload the held-back files when a part asks for them.

## Pipeline flow

```
S3 /pos_csv  /erp_parquet  /iot_json
      │ Snowpipe (AUTO_INGEST)             ← storage_integrations
      ▼
raw.pos_csv_raw   raw.erp_parquet_raw   raw.iot_json_raw     BRONZE
      │ stream          │ stream (std)        │ stream
      ▼ task            ▼ task MERGE          ▼ task + LATERAL FLATTEN
staging.stg_pos_transactions  stg_erp_orders  stg_iot_sensor_readings   SILVER
      │ stream           │ stream (std)        │ stream
      └──────────────────┴─────────┬───────────┘
                                   ▼ task_refresh_gold (1 transaction)
marts: dim_store · dim_date · dim_product · dim_supplier
       fct_daily_sales · fct_gross_margin · fct_store_iot_daily · fct_sales_vs_iot
       mv_store_revenue · mv_category_revenue · mv_margin_summary
                                   ▼
                    Power BI (Snowflake connector, Import mode)
```

## POC topic coverage

| POC topic | Where |
|---|---|
| 5 schemas, 2 warehouses, storage integration, 3 file formats, external stage | 01 |
| COPY INTO — CSV (positional), Parquet (`$1:field`), JSON → VARIANT (inside each pipe's definition) | 02 §B |
| LATERAL FLATTEN — readings[], alerts[], multi-level | 02 §D, 03 (IoT task) |
| Snowpipe AUTO_INGEST, SQS wiring, REFRESH backfill, status | 02 §B–C, 06 Part 7 |
| Streams — APPEND_ONLY (POS, IoT) and Standard CDC (ERP) | 02 §E, 06 Part 6 |
| Silver cleaning, derived columns, initial full load | 03 §A–B |
| Tasks — stream-triggered INSERT, MERGE, DAG (child `AFTER` root), RESUME order | 03 §C |
| TRANSIENT table (`daily_sales_buffer`) and TEMPORARY table (`temp_iot_dedup`) | 03 §C0, 06 Part 1 |
| Time Travel — OFFSET, TIMESTAMP, STATEMENT; UNDROP | 06 Parts 2–5 |
| Fail-Safe analysis (`TABLE_STORAGE_METRICS`) | 06 Part 1 |
| Fact tables, dimensions, incremental gold refresh | 04 Parts 2–4 |
| Materialized views (and the MV restrictions) | 04 Part 5 |
| Zero-copy clones — dev DB, backup + swap, audit snapshot, A/B test | 04 Part 6 |
| Gross margin (POS × ERP), IoT alert impact, 3-way cross-file JOIN | 04 (`fct_gross_margin`, `fct_sales_vs_iot`), 05 §B, D, G |

## Design decisions worth knowing

- **Join POS ↔ ERP on `store_id` + `category`, never `product_sku`.** The SKUs differ by design.
- **COGS = average ERP `unit_cost` × POS units sold.** ERP `total_cost` is bulk procurement spend and cannot be compared with POS revenue.
- **Bronze is schema-on-read.** A column added, renamed or reordered in a source file cannot break a load; the field is simply in the VARIANT (or missing, which silver reads as NULL). Only an unreadable file (wrong format) fails.
- **One stream, one consumer.** Whichever statement commits first empties a stream, so a second reader silently misses the changes. Each bronze stream feeds one silver task. All gold refreshes run in a single task and a single transaction so the three silver streams are read consistently and advance together at `COMMIT`.
- **Every `CREATE OR REPLACE TASK` leaves the task suspended.** Always follow it with `ALTER TASK … RESUME`. In a DAG, resume the child first and the root last.
- **Materialized views** cannot use `COUNT(DISTINCT)`, `CURRENT_DATE()` in a `WHERE`, `LATERAL FLATTEN` or window functions. The data is from 2023, so date windows are applied at query time against `MAX(report_date)`.
- **Streams only see rows that arrive after they are created.** That is why the pipes load the history first, the streams are created afterwards, a one-off insert moves the history to silver, and everything after it flows stream → task.
- **Do not load the same file twice.** A pipe remembers the file names it loaded, but a manual `COPY INTO` keeps a separate load history, so loading a file by hand and also through a pipe duplicates it. File 06 Option B is the only manual `COPY INTO` — use it only when no pipe is live for that folder.
- **Clones:** `CREATE DATABASE … CLONE` copies tasks as suspended; cloned auto-ingest pipes arrive in the `STOPPED_CLONED` state and do not load anything until explicitly resumed, so the dev copy does not ingest from S3 and nothing needs pausing.

## Re-running from scratch

`DROP DATABASE global_mart_db;` (and `globalmart_dev_db` if you made the clone), then run 01 → 06 again. If you only need to redo one layer, suspend its tasks first (`ALTER TASK … SUSPEND`) — files 03 and 04 already do this for the tasks they recreate.
