# Databricks notebook source
# MAGIC %md
# MAGIC # 00 - Create schemas and volumes
# MAGIC **Phase 1 (Foundations).** Creates the schemas for the chosen environment and the two volumes used by the pipeline.
# MAGIC
# MAGIC - Schemas: `landing_<env>`, `bronze_<env>`, `silver_<env>`, `gold_<env>`, `quarantine_<env>`, `restricted_<env>`, `ops_<env>`
# MAGIC - Volumes in `landing_<env>`: `raw` (source files) and `meta` (checkpoints, schemas, generator state, manifests)
# MAGIC
# MAGIC Safe to rerun: every statement uses `IF NOT EXISTS`. Nothing here costs money on Free Edition.

# COMMAND ----------

dbutils.widgets.dropdown("ENV", "dev", ["dev", "test", "prod"], "Environment")
ENV = dbutils.widgets.get("ENV")
print("Environment:", ENV)

# COMMAND ----------

# Bootstrap: put the repo root on sys.path so `utils` can be imported.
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

from utils.common import load_config, schema_name, full_schema, landing_path, meta_root

cfg = load_config(ENV, REPO_ROOT)
catalog = cfg["catalog"]

existing_catalogs = [row[0] for row in spark.sql("SHOW CATALOGS").collect()]
if catalog not in existing_catalogs:
    raise ValueError(
        f"Catalog '{catalog}' does not exist. Catalogs you can see: {existing_catalogs}. "
        "Set `catalog:` in config/pipeline_config.yaml to one of them and rerun."
    )
spark.sql(f"USE CATALOG `{catalog}`")
print(f"Using catalog: {catalog}")

# COMMAND ----------

LAYER_COMMENTS = {
    "landing": "Raw source files (volumes)",
    "bronze": "Raw, append-only copies of source data with ingestion metadata",
    "silver": "Cleaned, validated, deduplicated, conformed data",
    "gold": "Business-ready star schema and aggregates",
    "quarantine": "Rejected records with rejection reasons",
    "restricted": "PII-bearing tables with tight access",
    "ops": "Audit, data quality, freshness and run metrics",
}

for layer in cfg["schemas"]["layers"]:
    comment = LAYER_COMMENTS.get(layer, layer)
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{schema_name(cfg, layer)}` COMMENT '{comment}'")
    print("Schema ready:", full_schema(cfg, layer))

# COMMAND ----------

landing_schema = full_schema(cfg, "landing")
for volume in ["raw", "meta"]:
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {landing_schema}.{volume}")
    print("Volume ready:", f"{landing_schema}.{volume}")

# COMMAND ----------

# Verify that the volume paths used by the pipeline are reachable
for path in [landing_path(cfg), meta_root(cfg)]:
    dbutils.fs.ls(path)
    print("Reachable:", path)

# COMMAND ----------

schemas = sorted(r[0] for r in spark.sql(f"SHOW SCHEMAS IN `{catalog}`").collect() if r[0].endswith(f"_{ENV}"))
display(spark.createDataFrame([(s,) for s in schemas], "schema_name STRING"))
