# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Generate synthetic source data
# MAGIC **Phase 1 (Foundations).** Writes daily CSV / JSON source files into the landing volume for Auto Loader.
# MAGIC
# MAGIC - First run (nothing generated yet): creates the number of days set in `data_generation/config.yaml` (7 days by default).
# MAGIC - Later runs: continue from the next day and create 1 day (or the number in `DAYS`).
# MAGIC - `RESET = yes` deletes generated files and generator state, then starts again.
# MAGIC
# MAGIC Data is fully synthetic. Each day also writes a manifest listing the problems injected on purpose (duplicates, nulls, bad values, orphans, late orders, schema and type drift).
# MAGIC Cost: runs on free serverless compute; the data is a few MB.

# COMMAND ----------

# MAGIC %pip install faker

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

dbutils.widgets.dropdown("ENV", "dev", ["dev", "test", "prod"], "Environment")
dbutils.widgets.text("DAYS", "", "Days to generate (blank = default)")
dbutils.widgets.dropdown("RESET", "no", ["no", "yes"], "Reset generated data first?")

ENV = dbutils.widgets.get("ENV")
DAYS = int(dbutils.widgets.get("DAYS")) if dbutils.widgets.get("DAYS").strip() else None
RESET = dbutils.widgets.get("RESET") == "yes"
print("ENV:", ENV, "| DAYS:", DAYS, "| RESET:", RESET)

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
print("Repo root:", REPO_ROOT)

# COMMAND ----------

from utils.common import load_config, landing_path, meta_root
from data_generation.generate_retail_data import run_generation

cfg = load_config(ENV, REPO_ROOT)

manifests = run_generation(
    gen_config_path=os.path.join(REPO_ROOT, "data_generation", "config.yaml"),
    pipeline_config_path=os.path.join(REPO_ROOT, "config", "pipeline_config.yaml"),
    env=ENV,
    days=DAYS,
    reset=RESET,
)

# COMMAND ----------

# Verify: files per entity in the landing volume
rows = []
for entity in ["customers", "products", "stores", "orders", "order_items", "payments"]:
    base = landing_path(cfg, entity)
    n_files = 0
    if os.path.exists(base):
        for _, _, files in os.walk(base):
            n_files += len(files)
    rows.append((entity, base, n_files))
display(spark.createDataFrame(rows, "entity STRING, path STRING, files INT"))

# COMMAND ----------

# Verify: what was injected on each generated day (this is your reconciliation target later)
import json

summary = []
for m in manifests:
    summary.append((
        m["batch_date"],
        m["day_index"],
        json.dumps(m["clean_rows_before_injection"]),
        ", ".join(m["scenarios_triggered"]) or "-",
    ))
display(spark.createDataFrame(summary, "batch_date STRING, day_index INT, clean_rows STRING, scenarios STRING"))
