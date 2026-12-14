-- ================================================================
--  GLOBALMART RETAIL DATA PLATFORM
--  FILE 01 of 06 — SCHEMA DESIGN  (infrastructure layer)
--  Run this file FIRST.
--
--  Creates:
--    • Role              : gm_engineer  (owner of every project object)
--    • Database          : global_mart_db
--    • Schemas (5)       : storage_integrations, raw, staging, marts, utilities
--    • Warehouses (2)    : gm_ingest_wh, compute_wh
--    • File formats (3)  : format_csv, format_json, format_parquet
--    • Storage integration: s3_globalmart_int  (ACCOUNTADMIN only)
--    • External stage    : s3_stage  (one stage, three folder prefixes)
--
--  Schema → layer map (POC outline, section 3.1)
--    storage_integrations  Infrastructure  stages, formats, pipes
--    raw                   BRONZE          exact copy of source, 14-day Time Travel
--    staging               SILVER          cleaned / typed,       7-day Time Travel
--    marts                 GOLD            dims, facts, MVs,     30-day Time Travel
--    utilities             UTILITIES       tasks, TRANSIENT + TEMPORARY tables
--
--  BEFORE RUNNING replace:
--    <your_account_id>   → your AWS account id
--    <your-bucket-name>  → your S3 bucket


-- s3_globalmart_int -- Storage integration
-- ================================================================


-- ----------------------------------------------------------------
-- STEP 0 — ROLE  (ACCOUNTADMIN, once)
-- A dedicated engineering role so tasks / pipes / streams are owned
-- by one role and the storage integration stays under ACCOUNTADMIN.
-- ----------------------------------------------------------------


CREATE DATABASE IF NOT EXISTS global_mart_db;
USE DATABASE global_mart_db;

-- ----------------------------------------------------------------
-- STEP 2 — SCHEMAS
-- ----------------------------------------------------------------

-- Storage integration objects — formats, stages, pipes live here
-- Never drop this schema — pipes and integrations reference it
CREATE SCHEMA IF NOT EXISTS global_mart_db.storage_integrations
    COMMENT = 'Storage integration, file formats, external stage, Snowpipes';

-- Bronze layer — exact copy of S3 source files
-- Never modified. Source of truth for Time Travel recovery.
CREATE SCHEMA IF NOT EXISTS global_mart_db.raw
    COMMENT = 'Bronze layer — raw source data, 14-day Time Travel + Fail-Safe';

-- Silver layer — cleaned, typed, deduplicated
-- Fed by Streams and Tasks from the raw schema
CREATE SCHEMA IF NOT EXISTS global_mart_db.staging
    COMMENT = 'Silver layer — cleaned and validated data, 7-day Time Travel';

-- Gold layer — aggregated business tables and materialized views
-- What dashboards and Power BI query
CREATE SCHEMA IF NOT EXISTS global_mart_db.marts
    COMMENT = 'Gold layer — fact tables, materialized views, 30-day retention';

-- Utilities — tasks and transient buffers
CREATE SCHEMA IF NOT EXISTS global_mart_db.utilities
    COMMENT = 'Utilities — scheduled tasks, transient staging buffers';

-- Verify all 5 schemas created
SHOW SCHEMAS IN DATABASE global_mart_db;


-- ----------------------------------------------------------------
-- STEP 3 — WAREHOUSES
-- ----------------------------------------------------------------





-- ----------------------------------------------------------------
-- STEP 4 — FILE FORMATS
-- ----------------------------------------------------------------

USE SCHEMA global_mart_db.storage_integrations;

-- CSV: for POS batch files — has a header row, comma-delimited
CREATE OR REPLACE FILE FORMAT global_mart_db.storage_integrations.format_csv
    TYPE             = 'CSV'
    FIELD_DELIMITER  = ','
    SKIP_HEADER      = 1          -- skip the column header row
    TRIM_SPACE       = TRUE
    NULL_IF          = ('NULL', 'null', '', 'N/A')
    DATE_FORMAT      = 'YYYY-MM-DD'
    TIMESTAMP_FORMAT = 'YYYY-MM-DD HH24:MI:SS'
    COMMENT          = 'CSV format for POS batch files';

-- JSON: for IoT event batch files
-- STRIP_OUTER_ARRAY = TRUE because file is [{...},{...}]
-- Without this: entire file = 1 row. With this: each object = 1 row
CREATE OR REPLACE FILE FORMAT global_mart_db.storage_integrations.format_json
    TYPE              = 'JSON'
    STRIP_OUTER_ARRAY = TRUE
    COMMENT           = 'JSON format for IoT event batch files';

-- Parquet: for ERP order files
-- No extra options needed — Parquet carries its own schema metadata
CREATE OR REPLACE FILE FORMAT global_mart_db.storage_integrations.format_parquet
    TYPE    = 'PARQUET'
    COMMENT = 'Parquet format for ERP order files';

-- Verify all 3 file formats
SHOW FILE FORMATS IN SCHEMA global_mart_db.storage_integrations;


-- ----------------------------------------------------------------
-- STEP 5 — STORAGE INTEGRATION  (run as ACCOUNTADMIN, once only)
-- ----------------------------------------------------------------

-- Single stage pointing at the root bucket
-- Each source type has its own folder prefix:
--   s3://<bucket>/pos_csv/      ← POS CSV batch files
--   s3://<bucket>/iot_json/     ← IoT JSON event batches
--   s3://<bucket>/erp_parquet/  ← ERP Parquet order files
CREATE OR REPLACE STAGE global_mart_db.storage_integrations.s3_stage
    URL                 = 's3://tusharsir-pro/'
    CREDENTIALS = (
    AWS_KEY_ID = 'AKIA3MXGSMYZ3Y33E447'
    AWS_SECRET_KEY = 'WH9Q1cFFwr8Y4AMhpFHDjuEAprvibH+sWq5XiD8o');


list @global_mart_db.storage_integrations.s3_stage;

-- Verify stage can read from S3
-- These will return file listings if IAM trust policy is correctly configured
LIST @global_mart_db.storage_integrations.s3_stage/pos_csv/;
LIST @global_mart_db.storage_integrations.s3_stage/iot_json/;
LIST @global_mart_db.storage_integrations.s3_stage/erp_parquet/;

-- Final verification — all objects in integrations schema
SHOW STAGES IN SCHEMA global_mart_db.storage_integrations;
