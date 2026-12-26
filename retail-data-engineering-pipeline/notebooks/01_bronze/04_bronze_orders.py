# Databricks notebook source
# MAGIC %md
# MAGIC # 04 - Bronze: orders
# MAGIC **Phase 2 (Bronze).** Auto Loader ingests new order files (JSON lines) from the landing volume into `bronze_<env>.pos_orders`.
# MAGIC
# MAGIC - Incremental: only files not seen before are loaded (checkpoint in the `meta` volume)
# MAGIC - Raw: every column is stored as a string; casting happens in Silver
# MAGIC - Safe: malformed lines go to `_corrupt_record`, unexpected columns go to `_rescued_data`
# MAGIC - Lineage columns: `_ingest_ts`, `_source_file`, `_file_modified_ts`, `_batch_id`
# MAGIC - Audit: one row in `ops.pipeline_runs` and one in `ops.table_audit`
# MAGIC
# MAGIC Run it again after new files arrive: only the new files are loaded.
# MAGIC `RUN_ID` is left blank when you run it by hand; a Workflow passes its own run id.

# COMMAND ----------

dbutils.widgets.dropdown("ENV", "dev", ["dev", "test", "prod"], "Environment")
dbutils.widgets.text("RUN_ID", "", "Run id (blank = create new)")
ENV = dbutils.widgets.get("ENV")
PARENT_RUN_ID = dbutils.widgets.get("RUN_ID").strip()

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

from utils.common import load_config
from utils.audit_logging import new_run_id, log_run_start, log_run_end, log_table_audit
from utils.bronze_ingest import ingest_to_bronze

ENTITY = "orders"
cfg = load_config(ENV, REPO_ROOT)
spark.sql(f"USE CATALOG `{cfg['catalog']}`")

owns_run = PARENT_RUN_ID == ""
RUN_ID = PARENT_RUN_ID or new_run_id("bronze_orders")
if owns_run:
    log_run_start(spark, cfg, RUN_ID, f"bronze_{ENTITY}")
print("Run id:", RUN_ID)

# COMMAND ----------

try:
    result = ingest_to_bronze(spark, cfg, ENTITY, RUN_ID)
    log_table_audit(spark, cfg, RUN_ID, "bronze", result["table"],
                    rows_read=result["rows_written"], rows_written=result["rows_written"],
                    rows_rejected=result["rows_corrupt"])
    if owns_run:
        log_run_end(spark, cfg, RUN_ID, "SUCCESS", str(result))
    print(result)
except Exception as exc:
    if owns_run:
        log_run_end(spark, cfg, RUN_ID, "FAILED", str(exc))
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verify

# COMMAND ----------

from pyspark.sql import functions as F
from utils.common import entity_table

bronze = spark.table(entity_table(cfg, "bronze", ENTITY))

print("Total rows in Bronze:", bronze.count())
display(bronze.groupBy("_source_file").count().orderBy("_source_file"))

# COMMAND ----------

# Problem rows that Bronze kept instead of losing (corrupt JSON line, unexpected columns)
problem_filter = F.col("_rescued_data").isNotNull()
if "_corrupt_record" in bronze.columns:
    problem_filter = problem_filter | F.col("_corrupt_record").isNotNull()
display(bronze.filter(problem_filter).select("_source_file", "order_id", "_corrupt_record", "_rescued_data"))

# COMMAND ----------

# Data problems that Silver will have to handle (counted, not fixed, in Bronze)
display(spark.sql(f"""
SELECT
  COUNT(*)                                        AS total_rows,
  COUNT(DISTINCT order_id)                        AS distinct_order_ids,
  SUM(CASE WHEN order_id IS NULL THEN 1 ELSE 0 END)    AS null_order_id,
  SUM(CASE WHEN customer_id IS NULL THEN 1 ELSE 0 END) AS null_customer_id,
  SUM(CASE WHEN order_status = 'UNKNOWN' THEN 1 ELSE 0 END) AS invalid_status
FROM {entity_table(cfg, "bronze", ENTITY)}
"""))

# COMMAND ----------

# Audit trail
from utils.common import ops_table
display(spark.sql(f"SELECT * FROM {ops_table(cfg, 'table_audit')} ORDER BY logged_ts DESC LIMIT 5"))
display(spark.sql(f"SELECT * FROM {ops_table(cfg, 'pipeline_runs')} ORDER BY start_ts DESC LIMIT 5"))
