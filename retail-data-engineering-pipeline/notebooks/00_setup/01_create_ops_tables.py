# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Create ops tables
# MAGIC **Phase 1 (Foundations).** Creates the operational tables every later notebook writes to.
# MAGIC
# MAGIC | Table | Purpose |
# MAGIC |---|---|
# MAGIC | `pipeline_runs` | One row per pipeline run: status, duration, trigger |
# MAGIC | `table_audit` | Rows read, written, rejected and deduplicated per table per run |
# MAGIC | `dq_results` | Pass and fail counts per data quality rule per run |
# MAGIC | `reconciliation` | Bronze = Silver + Quarantine + Duplicates check per entity |
# MAGIC | `freshness` | Latest data timestamp versus expected arrival |
# MAGIC | `privacy_requests` | Right-to-erasure requests and completion |
# MAGIC
# MAGIC Run notebook `00_create_catalog_schemas_volumes` first. Safe to rerun (`IF NOT EXISTS`).
# MAGIC If you created ops tables earlier from the quick snippet in chat, drop them first so these fuller definitions apply.

# COMMAND ----------

dbutils.widgets.dropdown("ENV", "dev", ["dev", "test", "prod"], "Environment")
ENV = dbutils.widgets.get("ENV")

# COMMAND ----------

import os, sys

_p = os.getcwd()
while _p != "/" and not os.path.exists(os.path.join(_p, "config", "pipeline_config.yaml")):
    _p = os.path.dirname(_p)
if _p == "/":
    raise FileNotFoundError("config/pipeline_config.yaml not found. Open this notebook from inside the Git folder.")
REPO_ROOT = _p
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

# COMMAND ----------

from utils.common import load_config, ops_table, full_schema

cfg = load_config(ENV, REPO_ROOT)
spark.sql(f"USE CATALOG `{cfg['catalog']}`")

TABLES = {
    "pipeline_runs": (
        "One row per pipeline run",
        """
        run_id STRING, job_name STRING, env STRING,
        start_ts TIMESTAMP, end_ts TIMESTAMP,
        status STRING, triggered_by STRING, message STRING
        """,
    ),
    "table_audit": (
        "Row counts per table per run",
        """
        run_id STRING, layer STRING, table_name STRING,
        rows_read BIGINT, rows_written BIGINT, rows_rejected BIGINT,
        duplicates_removed BIGINT, logged_ts TIMESTAMP
        """,
    ),
    "dq_results": (
        "Data quality rule results per run",
        """
        run_id STRING, table_name STRING, rule_id STRING,
        rows_checked BIGINT, rows_failed BIGINT, failure_pct DOUBLE,
        severity STRING, logged_ts TIMESTAMP
        """,
    ),
    "reconciliation": (
        "Cross-layer row count reconciliation per entity per run",
        """
        run_id STRING, entity STRING,
        bronze_rows BIGINT, silver_rows BIGINT, quarantine_rows BIGINT,
        duplicates_removed BIGINT, difference BIGINT,
        status STRING, checked_ts TIMESTAMP
        """,
    ),
    "freshness": (
        "Latest data timestamp versus expected arrival",
        """
        table_name STRING, latest_data_ts TIMESTAMP, expected_by TIMESTAMP,
        delay_hours DOUBLE, status STRING, checked_ts TIMESTAMP
        """,
    ),
    "privacy_requests": (
        "Right-to-erasure requests",
        """
        request_id STRING, customer_key BIGINT,
        requested_ts TIMESTAMP, completed_ts TIMESTAMP,
        status STRING, notes STRING
        """,
    ),
}

for name, (comment, columns) in TABLES.items():
    fq = ops_table(cfg, name)
    spark.sql(f"CREATE TABLE IF NOT EXISTS {fq} ({columns}) COMMENT '{comment}'")
    print("Table ready:", fq)

# COMMAND ----------

# Verify
tables = spark.sql(f"SHOW TABLES IN {full_schema(cfg, 'ops')}")
display(tables)
