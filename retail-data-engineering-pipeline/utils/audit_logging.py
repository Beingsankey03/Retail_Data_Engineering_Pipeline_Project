# Write run, table and DQ results to ops tables
# Status: TODO (Phase 3)
"""
audit_logging.py
----------------
Writes run, table and data quality results to the ops tables created by
notebook 01_create_ops_tables.

    run_id = new_run_id()
    log_run_start(spark, cfg, run_id, "bronze_orders")
    ...
    log_table_audit(spark, cfg, run_id, "bronze", table, rows_read=n, rows_written=n)
    log_run_end(spark, cfg, run_id, "SUCCESS")

Every function takes `spark` and `cfg` explicitly so the module also works
inside Workflows and unit tests.
"""
from __future__ import annotations

import uuid
from datetime import datetime, timezone

from utils.common import ops_table


def new_run_id(prefix: str = "run") -> str:
    return f"{prefix}_{datetime.now(timezone.utc):%Y%m%d_%H%M%S}_{uuid.uuid4().hex[:6]}"


def _now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def log_run_start(spark, cfg: dict, run_id: str, job_name: str,
                  triggered_by: str = "manual", message: str | None = None) -> None:
    schema = ("run_id STRING, job_name STRING, env STRING, start_ts TIMESTAMP, "
              "end_ts TIMESTAMP, status STRING, triggered_by STRING, message STRING")
    row = [(run_id, job_name, cfg["env"], _now(), None, "RUNNING", triggered_by, message)]
    spark.createDataFrame(row, schema).write.mode("append").insertInto(ops_table(cfg, "pipeline_runs"))


def log_run_end(spark, cfg: dict, run_id: str, status: str, message: str = "") -> None:
    spark.sql(
        f"UPDATE {ops_table(cfg, 'pipeline_runs')} "
        "SET end_ts = current_timestamp(), status = :status, message = :message "
        "WHERE run_id = :run_id",
        args={"status": status, "message": (message or "")[:2000], "run_id": run_id},
    )


def log_table_audit(spark, cfg: dict, run_id: str, layer: str, table_name: str,
                    rows_read: int, rows_written: int,
                    rows_rejected: int = 0, duplicates_removed: int = 0) -> None:
    schema = ("run_id STRING, layer STRING, table_name STRING, rows_read BIGINT, "
              "rows_written BIGINT, rows_rejected BIGINT, duplicates_removed BIGINT, logged_ts TIMESTAMP")
    row = [(run_id, layer, table_name, int(rows_read), int(rows_written),
            int(rows_rejected), int(duplicates_removed), _now())]
    spark.createDataFrame(row, schema).write.mode("append").insertInto(ops_table(cfg, "table_audit"))


def log_dq_result(spark, cfg: dict, run_id: str, table_name: str, rule_id: str,
                  rows_checked: int, rows_failed: int, severity: str = "error") -> None:
    schema = ("run_id STRING, table_name STRING, rule_id STRING, rows_checked BIGINT, "
              "rows_failed BIGINT, failure_pct DOUBLE, severity STRING, logged_ts TIMESTAMP")
    pct = (100.0 * rows_failed / rows_checked) if rows_checked else 0.0
    row = [(run_id, table_name, rule_id, int(rows_checked), int(rows_failed), pct, severity, _now())]
    spark.createDataFrame(row, schema).write.mode("append").insertInto(ops_table(cfg, "dq_results"))
