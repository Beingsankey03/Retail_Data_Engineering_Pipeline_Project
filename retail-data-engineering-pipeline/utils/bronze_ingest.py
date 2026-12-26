"""
bronze_ingest.py
----------------
One reusable Auto Loader function used by all six Bronze notebooks.

Bronze principles
    * raw and append-only: values are stored exactly as received, as STRINGS
      (no type casting here; casting and validation happen in Silver)
    * incremental: Auto Loader remembers processed files in a checkpoint
    * nothing is lost: unexpected new columns land in `_rescued_data`,
      malformed JSON lines land in `_corrupt_record`
    * every row carries lineage: _ingest_ts, _source_file, _file_modified_ts, _batch_id

Serverless compute only supports the availableNow trigger, which is what a
daily batch pipeline needs: process everything new, then stop.
"""
from __future__ import annotations

from utils.common import (checkpoint_path, entity_table, landing_path,
                          schema_location)

TABLE_COMMENTS = {
    "customers": "Raw customer records from CRM (CSV), append-only",
    "products": "Raw product records from ERP (CSV), append-only",
    "stores": "Raw store records from ERP (CSV), append-only",
    "orders": "Raw order headers from POS (JSON lines), append-only",
    "order_items": "Raw order line items from POS (JSON lines), append-only",
    "payments": "Raw payment records from the payment gateway (CSV), append-only",
}


def ingest_to_bronze(spark, cfg: dict, entity: str, run_id: str) -> dict:
    """Incrementally load new files of `entity` from the landing volume into its Bronze table."""
    from pyspark.sql import functions as F

    ent = cfg["entities"][entity]
    fmt = ent["format"]
    source = landing_path(cfg, entity)
    target = entity_table(cfg, "bronze", entity)

    reader = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", fmt)
        .option("cloudFiles.schemaLocation", schema_location(cfg, entity))
        .option("cloudFiles.inferColumnTypes", "false")          # keep everything as string
        .option("cloudFiles.schemaEvolutionMode", "rescue")      # new columns -> _rescued_data
        .option("cloudFiles.partitionColumns", "")               # ingest_date comes from the file path instead
    )
    if fmt == "csv":
        reader = reader.option("header", "true")
    elif fmt == "json":
        reader = (reader
                  .option("cloudFiles.schemaHints", "_corrupt_record STRING")
                  .option("columnNameOfCorruptRecord", "_corrupt_record"))

    df = (
        reader.load(source)
        .withColumn("_ingest_ts", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_file_modified_ts", F.col("_metadata.file_modification_time"))
        .withColumn("_batch_id", F.lit(run_id))
    )

    query = (
        df.writeStream.format("delta")
        .option("checkpointLocation", checkpoint_path(cfg, entity))
        .trigger(availableNow=True)
        .toTable(target)
    )
    query.awaitTermination()

    _apply_table_settings(spark, cfg, target, entity)

    loaded = spark.table(target).filter(F.col("_batch_id") == run_id)
    columns = loaded.columns
    rows_written = loaded.count()
    rows_corrupt = loaded.filter(F.col("_corrupt_record").isNotNull()).count() if "_corrupt_record" in columns else 0
    rows_rescued = loaded.filter(F.col("_rescued_data").isNotNull()).count() if "_rescued_data" in columns else 0
    files = loaded.select("_source_file").distinct().count()

    return {"table": target, "source": source, "files": files, "rows_written": rows_written,
            "rows_corrupt": rows_corrupt, "rows_rescued": rows_rescued}


def _apply_table_settings(spark, cfg: dict, table: str, entity: str) -> None:
    props = cfg.get("table_properties", {}).get("bronze", {})
    if props:
        body = ", ".join(f"'{k}' = '{v}'" for k, v in props.items())
        spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ({body})")
    comment = TABLE_COMMENTS.get(entity, f"Raw {entity}").replace("'", "''")
    spark.sql(f"COMMENT ON TABLE {table} IS '{comment}'")
