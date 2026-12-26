"""
inject_data_issues.py
---------------------
Injects realistic production problems into a batch of clean synthetic data.

Every injection is counted and returned in a log dictionary that the generator
writes to the batch manifest, so the pipeline can later prove that it caught
what was injected (Bronze = Silver + Quarantine + Duplicates removed).

Problems injected (rates and days come from data_generation/config.yaml):
    - volume drop                (fewer orders delivered than normal)
    - late-arriving orders       (order_ts 1-3 days older than the file date)
    - invalid values             (bad email/phone/dob, price <= 0, quantity <= 0, ...)
    - orphan references          (customer/product/order that does not exist)
    - null business keys
    - exact and conflicting duplicates
    - schema drift               (new column appears)
    - type drift                 (numeric column arrives as text)
"""
from __future__ import annotations

import numpy as np
import pandas as pd

TS_FMT = "%Y-%m-%d %H:%M:%S"
FUTURE_TS = "2099-01-01 10:00:00"
FUTURE_DATE = "2099-01-01"
ORDER_STATUSES = ["Completed", "Cancelled", "Pending", "Returned"]


def _sample_positions(df: pd.DataFrame, rate: float, rng: np.random.Generator) -> np.ndarray:
    """Return positions of a random sample of rows (indexes are 0..n-1)."""
    n = int(round(len(df) * rate))
    if n <= 0 or len(df) == 0:
        return np.array([], dtype=int)
    return rng.choice(len(df), size=min(n, len(df)), replace=False)


# ---------------------------------------------------------------------------
# Individual injections
# ---------------------------------------------------------------------------
def _volume_drop(f: dict, keep_pct: float, rng, log: dict) -> None:
    orders = f["orders"]
    keep_n = max(1, int(len(orders) * keep_pct))
    keep_ids = set(orders["order_id"].iloc[rng.choice(len(orders), size=keep_n, replace=False)])
    before = len(orders)
    f["orders"] = orders[orders["order_id"].isin(keep_ids)].reset_index(drop=True)
    f["order_items"] = f["order_items"][f["order_items"]["order_id"].isin(keep_ids)].reset_index(drop=True)
    f["payments"] = f["payments"][f["payments"]["order_id"].isin(keep_ids)].reset_index(drop=True)
    log["volume_drop"] = {"orders_before": before, "orders_delivered": len(f["orders"])}


def _late_arriving(f: dict, rate: float, rng, log: dict) -> None:
    orders = f["orders"]
    pos = _sample_positions(orders, rate, rng)
    if len(pos) == 0:
        log["late_arriving_orders"] = 0
        return
    days_back = rng.integers(1, 4, size=len(pos))
    shift = pd.to_timedelta(days_back, unit="D")
    ids = orders.loc[pos, "order_id"].tolist()

    new_ts = pd.to_datetime(orders.loc[pos, "order_ts"]) - shift
    orders.loc[pos, "order_ts"] = new_ts.dt.strftime(TS_FMT).to_numpy()
    # updated_at keeps the arrival time, so "late" = order_ts older than updated_at

    pay = f["payments"]
    shift_by_order = dict(zip(ids, shift))
    mask = pay["order_id"].isin(shift_by_order)
    if mask.any():
        old = pd.to_datetime(pay.loc[mask, "payment_ts"])
        deltas = pay.loc[mask, "order_id"].map(shift_by_order)
        pay.loc[mask, "payment_ts"] = (old - pd.to_timedelta(deltas)).dt.strftime(TS_FMT).to_numpy()

    log["late_arriving_orders"] = len(ids)
    log["late_arriving_order_ids_sample"] = ids[:20]


def _invalid_values(f: dict, rate: float, rng, log: dict) -> None:
    counts = {}

    def hit(entity: str, column: str, fn) -> None:
        df = f.get(entity)
        if df is None or len(df) == 0:
            return
        pos = _sample_positions(df, rate, rng)
        if len(pos):
            df[column] = df[column].astype(object)
            df.loc[pos, column] = fn(df.loc[pos, column], len(pos))
        counts[f"{entity}.{column}"] = int(len(pos))

    hit("customers", "email", lambda s, n: s.str.replace("@", "", regex=False))
    hit("customers", "phone", lambda s, n: s.astype(str).str[:8])
    hit("customers", "date_of_birth", lambda s, n: FUTURE_DATE)
    hit("products", "price", lambda s, n: rng.choice([0.0, -10.0, -99.5], size=n))
    hit("order_items", "quantity", lambda s, n: rng.choice([0, -1, -3], size=n))
    hit("order_items", "unit_price", lambda s, n: 0.0)
    hit("orders", "order_ts", lambda s, n: FUTURE_TS)
    hit("orders", "order_status", lambda s, n: "UNKNOWN")
    hit("payments", "amount", lambda s, n: -abs(pd.to_numeric(s, errors="coerce")))
    hit("payments", "payment_method", lambda s, n: "Barter")
    log["invalid_values"] = counts


def _orphans(f: dict, rate: float, rng, log: dict) -> None:
    counts = {}

    def hit(entity: str, column: str, value_fn) -> None:
        df = f.get(entity)
        if df is None or len(df) == 0:
            return
        pos = _sample_positions(df, rate, rng)
        if len(pos):
            df.loc[pos, column] = [value_fn(int(i)) for i in rng.integers(10000, 99999, size=len(pos))]
        counts[f"{entity}.{column}"] = int(len(pos))

    hit("orders", "customer_id", lambda i: f"C9{i}")
    hit("order_items", "product_id", lambda i: f"P9{i}")
    hit("order_items", "order_id", lambda i: f"ORD_NOT_FOUND_{i}")
    hit("payments", "order_id", lambda i: f"ORD_NOT_FOUND_{i}")
    log["orphans"] = counts


def _null_keys(f: dict, rate: float, rng, log: dict) -> None:
    counts = {}
    for entity, column in [("customers", "customer_id"), ("orders", "order_id"),
                           ("orders", "customer_id"), ("payments", "payment_id")]:
        df = f.get(entity)
        if df is None or len(df) == 0:
            continue
        pos = _sample_positions(df, rate, rng)
        if len(pos):
            df[column] = df[column].astype(object)
            df.loc[pos, column] = None
        counts[f"{entity}.{column}"] = int(len(pos))
    log["null_keys"] = counts


def _duplicates(f: dict, exact_rate: float, conflict_rate: float, rng, log: dict) -> None:
    counts = {}
    for entity in ["customers", "orders", "order_items", "payments"]:
        df = f.get(entity)
        if df is None or len(df) == 0:
            continue
        pos = _sample_positions(df, exact_rate, rng)
        if len(pos):
            f[entity] = pd.concat([df, df.iloc[pos]], ignore_index=True)
        counts[f"{entity}_exact"] = int(len(pos))

    orders = f["orders"]
    pos = _sample_positions(orders, conflict_rate, rng)
    if len(pos):
        copies = orders.iloc[pos].copy()
        copies["order_status"] = [
            rng.choice([s for s in ORDER_STATUSES if s != cur]) for cur in copies["order_status"]
        ]
        copies["updated_at"] = (pd.to_datetime(copies["updated_at"], errors="coerce")
                                + pd.Timedelta(minutes=5)).dt.strftime(TS_FMT)
        f["orders"] = pd.concat([orders, copies], ignore_index=True)
    counts["orders_conflicting"] = int(len(pos))

    # shuffle so duplicates are not neatly at the end of the file
    for entity in ["customers", "orders", "order_items", "payments"]:
        df = f.get(entity)
        if df is not None and len(df):
            f[entity] = df.iloc[rng.permutation(len(df))].reset_index(drop=True)
    log["duplicates"] = counts


def _schema_drift(f: dict, rng, log: dict) -> None:
    customers = f["customers"]
    customers["loyalty_tier"] = rng.choice(["Bronze", "Silver", "Gold"], size=len(customers))
    log["schema_drift"] = {"entity": "customers", "new_columns": ["loyalty_tier"]}


def _type_drift(f: dict, bad_rate: float, rng, log: dict) -> None:
    items = f["order_items"]
    items["quantity"] = items["quantity"].astype(str)
    pos = _sample_positions(items, bad_rate, rng)
    if len(pos):
        items.loc[pos, "quantity"] = "N/A"
    log["type_drift"] = {"entity": "order_items", "column": "quantity",
                         "now_text": True, "non_numeric_values": int(len(pos))}


# ---------------------------------------------------------------------------
# Public entry point
# ---------------------------------------------------------------------------
def inject_issues(frames: dict, day_index: int, cfg: dict, rng: np.random.Generator):
    """Return (frames_with_issues, log). The input frames are not modified."""
    rates = cfg["issue_rates"]
    sc = cfg["scenarios"]
    f = {k: v.copy().reset_index(drop=True) for k, v in frames.items()}
    log: dict = {}

    if sc.get("volume_drop_day") == day_index:
        _volume_drop(f, float(sc.get("volume_drop_keep_pct", 0.2)), rng, log)

    _late_arriving(f, rates["late_arriving_orders"], rng, log)
    _invalid_values(f, rates["invalid_values"], rng, log)
    _orphans(f, rates["orphans"], rng, log)
    _null_keys(f, rates["null_keys"], rng, log)
    _duplicates(f, rates["duplicate_rows"], rates["conflicting_duplicates_orders"], rng, log)

    if sc.get("schema_drift_day") == day_index:
        _schema_drift(f, rng, log)
    if sc.get("type_drift_day") == day_index:
        _type_drift(f, rates["type_drift_bad_values"], rng, log)

    return f, log
