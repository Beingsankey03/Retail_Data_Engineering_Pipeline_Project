#!/usr/bin/env python3
"""
generate_retail_data.py
-----------------------
Generates synthetic retail source files (CSV / JSON lines) in daily batches and
writes them to the landing volume, ready for Auto Loader.

Layout written:
    <landing_raw>/<entity>/ingest_date=YYYY-MM-DD/<entity>_YYYYMMDD.<csv|json>

Side files (outside the landing folder, so Auto Loader never reads them):
    <meta>/generator_state/        master snapshots + counters (for continuing runs)
    <meta>/manifests/batch_date=.../manifest.json   what was injected, row counts

Usage in a Databricks notebook (repo root on sys.path):
    from data_generation.generate_retail_data import run_generation
    run_generation("data_generation/config.yaml", "config/pipeline_config.yaml", env="dev")

Usage from a terminal (local test):
    python data_generation/generate_retail_data.py --env dev \
        --output-dir ./local/raw --meta-dir ./local/meta

First run creates `num_days` days (initial masters + daily transactions).
Later runs continue from the next day and create 1 day unless --days is given.
Use --reset to wipe generated files and state and start again.

All data is synthetic. No real personal data is used.
"""
from __future__ import annotations

import argparse
import json
import re
import shutil
from datetime import date, timedelta
from pathlib import Path

import numpy as np
import pandas as pd
import yaml
from faker import Faker

try:  # imported as a package (repo root on sys.path)
    from data_generation.inject_data_issues import inject_issues
except ImportError:  # run from inside data_generation/
    from inject_data_issues import inject_issues

TS_FMT = "%Y-%m-%d %H:%M:%S"

ENTITIES = ["customers", "products", "stores", "orders", "order_items", "payments"]
ENTITY_FORMAT = {"customers": "csv", "products": "csv", "stores": "csv",
                 "orders": "json", "order_items": "json", "payments": "csv"}

REGIONS = {
    "North": ["Delhi", "Chandigarh", "Jaipur", "Lucknow"],
    "South": ["Bengaluru", "Chennai", "Hyderabad", "Kochi"],
    "East": ["Kolkata", "Bhubaneswar", "Patna"],
    "West": ["Mumbai", "Pune", "Ahmedabad", "Nashik"],
    "Central": ["Nagpur", "Indore", "Bhopal"],
}
CITY_STATE = {
    "Delhi": "Delhi", "Chandigarh": "Chandigarh", "Jaipur": "Rajasthan", "Lucknow": "Uttar Pradesh",
    "Bengaluru": "Karnataka", "Chennai": "Tamil Nadu", "Hyderabad": "Telangana", "Kochi": "Kerala",
    "Kolkata": "West Bengal", "Bhubaneswar": "Odisha", "Patna": "Bihar",
    "Mumbai": "Maharashtra", "Pune": "Maharashtra", "Ahmedabad": "Gujarat", "Nashik": "Maharashtra",
    "Nagpur": "Maharashtra", "Indore": "Madhya Pradesh", "Bhopal": "Madhya Pradesh",
}
ALL_CITIES = [c for cities in REGIONS.values() for c in cities]
CITY_REGION = {c: r for r, cities in REGIONS.items() for c in cities}

CATEGORY_PRICE = {
    "Grocery": (20, 800), "Electronics": (500, 90000), "Apparel": (300, 6000),
    "Home & Kitchen": (150, 15000), "Beauty": (100, 3000), "Sports": (300, 20000),
}
BRANDS = {
    "Grocery": ["FreshFarm", "DailyBite", "PureHarvest"],
    "Electronics": ["VoltEdge", "NovaTech", "ZenWave"],
    "Apparel": ["UrbanThread", "StyleNest", "LoomCraft"],
    "Home & Kitchen": ["HomeNest", "CookMate", "CozyLiving"],
    "Beauty": ["GlowLab", "PureSkin", "AuraCare"],
    "Sports": ["ActiveEdge", "FitPeak", "TrailPro"],
}
EMAIL_DOMAINS = ["example.com", "example.org", "example.net"]   # reserved, never real
STORE_TYPES = ["Mall", "High Street", "Hypermarket", "Express"]

ORDER_STATUS = ["Completed", "Cancelled", "Pending", "Returned"]
ORDER_STATUS_P = [0.85, 0.07, 0.05, 0.03]
PAYMENT_METHODS = ["UPI", "Card", "Cash", "NetBanking", "Wallet"]
PAYMENT_METHOD_P = [0.45, 0.30, 0.15, 0.05, 0.05]


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def load_yaml(path) -> dict:
    with open(path, "r", encoding="utf-8") as fh:
        return yaml.safe_load(fh)


def _pick(rng: np.random.Generator, options):
    return options[int(rng.integers(len(options)))]


def _slug(text: str) -> str:
    return re.sub(r"[^a-z0-9]", "", text.lower())


def resolve_dirs(pipeline_cfg: dict, env: str, output_dir=None, meta_dir=None):
    fmt = {"catalog": pipeline_cfg["catalog"], "env": env}
    landing = Path(output_dir) if output_dir else Path(pipeline_cfg["paths"]["landing_raw"].format(**fmt))
    meta = Path(meta_dir) if meta_dir else Path(pipeline_cfg["paths"]["meta"].format(**fmt))
    return landing, meta


class State:
    """Counters and master snapshots, so later days continue consistently."""

    def __init__(self, meta_root: Path):
        self.dir = meta_root / "generator_state"
        self.file = self.dir / "state.json"

    def exists(self) -> bool:
        return self.file.exists()

    def load(self) -> dict:
        return json.loads(self.file.read_text(encoding="utf-8"))

    def save(self, data: dict) -> None:
        self.dir.mkdir(parents=True, exist_ok=True)
        self.file.write_text(json.dumps(data, indent=2), encoding="utf-8")

    def load_master(self, name: str) -> pd.DataFrame:
        df = pd.read_csv(self.dir / f"{name}_master.csv", dtype=str, keep_default_na=False)
        if name == "products":
            df["price"] = df["price"].astype(float)
        return df

    def save_master(self, name: str, df: pd.DataFrame) -> None:
        self.dir.mkdir(parents=True, exist_ok=True)
        df.to_csv(self.dir / f"{name}_master.csv", index=False)


# ---------------------------------------------------------------------------
# Master data
# ---------------------------------------------------------------------------
def make_customers(n: int, start_seq: int, as_of: date, rng, fake: Faker, initial: bool) -> pd.DataFrame:
    rows = []
    for i in range(n):
        seq = start_seq + i
        first, last = fake.first_name(), fake.last_name()
        city = _pick(rng, ALL_CITIES)
        reg_days = int(rng.integers(30, 1100)) if initial else 0
        dob = as_of - timedelta(days=int(rng.integers(18 * 365, 75 * 365)))
        rows.append({
            "customer_id": f"C{seq:06d}",
            "first_name": first,
            "last_name": last,
            "email": f"{_slug(first)}.{_slug(last)}.{seq}@{_pick(rng, EMAIL_DOMAINS)}",
            "phone": f"{int(rng.integers(6, 10))}{int(rng.integers(0, 10**9)):09d}",
            "address": fake.street_address().replace("\n", ", "),
            "city": city,
            "state": CITY_STATE[city],
            "pincode": f"{int(rng.integers(110000, 855000))}",
            "date_of_birth": dob.isoformat(),
            "segment": str(rng.choice(["Regular", "Premium", "VIP"], p=[0.70, 0.22, 0.08])),
            "registration_date": (as_of - timedelta(days=reg_days)).isoformat(),
            "updated_at": f"{as_of.isoformat()} 06:00:00",
        })
    return pd.DataFrame(rows)


def change_customers(master: pd.DataFrame, rng, fake: Faker, pct: float, as_of: date) -> pd.DataFrame:
    """Customers who move or change phone. Updates `master` in place; returns changed rows."""
    n = max(1, int(len(master) * pct / 100))
    idx = rng.choice(len(master), size=n, replace=False)
    for i in idx:
        city = _pick(rng, ALL_CITIES)
        master.loc[i, ["address", "city", "state", "pincode"]] = [
            fake.street_address().replace("\n", ", "), city, CITY_STATE[city], f"{int(rng.integers(110000, 855000))}"]
        if rng.random() < 0.3:
            master.loc[i, "phone"] = f"{int(rng.integers(6, 10))}{int(rng.integers(0, 10**9)):09d}"
        master.loc[i, "updated_at"] = f"{as_of.isoformat()} 06:00:00"
    return master.iloc[idx].copy()


def make_products(n: int, start_seq: int, as_of: date, rng, fake: Faker) -> pd.DataFrame:
    rows = []
    for i in range(n):
        seq = start_seq + i
        category = _pick(rng, list(CATEGORY_PRICE))
        lo, hi = CATEGORY_PRICE[category]
        brand = _pick(rng, BRANDS[category])
        rows.append({
            "product_id": f"P{seq:05d}",
            "product_name": f"{brand} {fake.word().title()} {int(rng.integers(100, 999))}",
            "category": category,
            "brand": brand,
            "price": round(float(rng.uniform(lo, hi)), 2),
            "updated_at": f"{as_of.isoformat()} 06:00:00",
        })
    return pd.DataFrame(rows)


def change_product_prices(master: pd.DataFrame, rng, n: int, as_of: date) -> pd.DataFrame:
    n = min(n, len(master))
    idx = rng.choice(len(master), size=n, replace=False)
    master.loc[idx, "price"] = (master.loc[idx, "price"] * rng.uniform(0.90, 1.15, size=n)).round(2)
    master.loc[idx, "updated_at"] = f"{as_of.isoformat()} 06:00:00"
    return master.iloc[idx].copy()


def make_stores(n: int, as_of: date, rng) -> pd.DataFrame:
    rows = [{"store_id": "S000", "store_name": "BrightMart Online", "city": "Mumbai", "region": "West",
             "store_type": "Online", "updated_at": f"{as_of.isoformat()} 06:00:00"}]
    for i in range(1, n + 1):
        city = _pick(rng, ALL_CITIES)
        rows.append({
            "store_id": f"S{i:03d}",
            "store_name": f"BrightMart {city} {i}",
            "city": city,
            "region": CITY_REGION[city],
            "store_type": _pick(rng, STORE_TYPES),
            "updated_at": f"{as_of.isoformat()} 06:00:00",
        })
    return pd.DataFrame(rows)


def change_one_store(master: pd.DataFrame, rng, as_of: date) -> pd.DataFrame:
    physical = master.index[master["store_id"] != "S000"]
    i = int(physical[int(rng.integers(len(physical)))])
    master.loc[i, "store_type"] = _pick(rng, [t for t in STORE_TYPES if t != master.loc[i, "store_type"]])
    master.loc[i, "updated_at"] = f"{as_of.isoformat()} 06:00:00"
    return master.iloc[[i]].copy()


# ---------------------------------------------------------------------------
# Transactions
# ---------------------------------------------------------------------------
def make_transactions(batch_date: date, vol: dict, rng, customers, products, stores):
    var = float(vol["orders_per_day_variance_pct"]) / 100
    n = max(1, int(vol["orders_per_day"] * (1 + rng.uniform(-var, var))))
    ids = np.array([f"ORD{batch_date:%Y%m%d}{i + 1:06d}" for i in range(n)])

    secs = rng.integers(8 * 3600, 22 * 3600, size=n)
    order_ts = pd.Timestamp(batch_date) + pd.to_timedelta(secs, unit="s")
    channel = rng.choice(["Store", "Online"], size=n, p=[0.70, 0.30])
    physical_stores = stores.loc[stores["store_id"] != "S000", "store_id"].to_numpy()
    store_id = np.where(channel == "Online", "S000", rng.choice(physical_stores, size=n))
    status = rng.choice(ORDER_STATUS, size=n, p=ORDER_STATUS_P)

    orders = pd.DataFrame({
        "order_id": ids,
        "customer_id": rng.choice(customers["customer_id"].to_numpy(), size=n),
        "store_id": store_id,
        "order_ts": order_ts.strftime(TS_FMT),
        "order_status": status,
        "channel": channel,
        "updated_at": order_ts.strftime(TS_FMT),
    })

    k = rng.integers(1, int(vol["max_items_per_order"]) + 1, size=n)
    order_idx = np.repeat(np.arange(n), k)
    line_no = np.concatenate([np.arange(1, x + 1) for x in k])
    m = len(order_idx)
    prod_idx = rng.integers(0, len(products), size=m)
    items = pd.DataFrame({
        "order_id": ids[order_idx],
        "line_no": line_no,
        "product_id": products["product_id"].to_numpy()[prod_idx],
        "quantity": rng.choice([1, 1, 1, 2, 2, 3, 4, 5], size=m),
        "unit_price": products["price"].to_numpy()[prod_idx],
        "discount_pct": rng.choice([0, 0, 0, 0, 5, 10, 15, 20], size=m),
    })

    net = items["quantity"] * items["unit_price"] * (1 - items["discount_pct"] / 100)
    totals = net.groupby(items["order_id"]).sum().round(2).reindex(ids).to_numpy()
    method = rng.choice(PAYMENT_METHODS, size=n, p=PAYMENT_METHOD_P)
    pay_status = np.select(
        [status == "Completed", status == "Pending", status == "Returned"],
        ["Success", "Pending", "Refunded"],
        default=None,
    ).astype(object)
    cancelled = status == "Cancelled"
    pay_status[cancelled] = rng.choice(["Failed", "Refunded"], size=int(cancelled.sum()))
    card_digits = np.array([f"{int(x):04d}" for x in rng.integers(0, 10000, size=n)], dtype=object)
    payments = pd.DataFrame({
        "payment_id": ["PAY" + i[3:] for i in ids],
        "order_id": ids,
        "payment_method": method,
        "amount": totals,
        "payment_status": pay_status,
        "card_last4": np.where(method == "Card", card_digits, None),
        "payment_ts": (order_ts + pd.to_timedelta(rng.integers(10, 600, size=n), unit="s")).strftime(TS_FMT),
    })
    return orders, items, payments


# ---------------------------------------------------------------------------
# Writing files
# ---------------------------------------------------------------------------
def write_frame(df: pd.DataFrame, entity: str, batch_date: date, landing_root: Path, suffix: str = "") -> Path:
    fmt = ENTITY_FORMAT[entity]
    folder = landing_root / entity / f"ingest_date={batch_date.isoformat()}"
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"{entity}_{batch_date:%Y%m%d}{suffix}.{fmt}"
    if fmt == "csv":
        df.to_csv(path, index=False)
    else:
        df.to_json(path, orient="records", lines=True, force_ascii=False)
    return path


def write_corrupt_orders_file(orders: pd.DataFrame, batch_date: date, landing_root: Path) -> Path:
    """Two valid JSON lines followed by a truncated one (simulates a cut-off transfer)."""
    folder = landing_root / "orders" / f"ingest_date={batch_date.isoformat()}"
    path = folder / f"orders_{batch_date:%Y%m%d}_part2.json"
    good = orders.head(2).to_json(orient="records", lines=True, force_ascii=False)
    path.write_text(good.rstrip("\n") + '\n{"order_id": "ORD_TRUNCATED", "customer_id": "C00', encoding="utf-8")
    return path


# ---------------------------------------------------------------------------
# One batch
# ---------------------------------------------------------------------------
def generate_batch(batch_date: date, gen_cfg: dict, state: State, landing_root: Path,
                   meta_root: Path, initial: bool) -> dict:
    seed = int(gen_cfg["seed"])
    rng = np.random.default_rng([seed, int(batch_date.strftime("%Y%m%d"))])
    fake = Faker("en_IN")
    fake.seed_instance(seed + batch_date.toordinal())
    vol = gen_cfg["volumes"]
    sc = gen_cfg["scenarios"]
    day_index = (batch_date - date.fromisoformat(gen_cfg["start_date"])).days

    if initial:
        st = {"next_customer_seq": 1, "next_product_seq": 1, "batches_generated": 0}
        customers = make_customers(vol["customers"], 1, batch_date, rng, fake, initial=True)
        products = make_products(vol["products"], 1, batch_date, rng, fake)
        stores = make_stores(vol["stores"], batch_date, rng)
        st["next_customer_seq"] = vol["customers"] + 1
        st["next_product_seq"] = vol["products"] + 1
        out = {"customers": customers.copy(), "products": products.copy(), "stores": stores.copy()}
    else:
        st = state.load()
        customers = state.load_master("customers")
        products = state.load_master("products")
        stores = state.load_master("stores")

        changed_c = change_customers(customers, rng, fake, vol["customer_changes_per_day_pct"], batch_date)
        new_c = make_customers(vol["new_customers_per_day"], st["next_customer_seq"], batch_date, rng, fake, False)
        customers = pd.concat([customers, new_c], ignore_index=True)
        st["next_customer_seq"] += len(new_c)

        changed_p = change_product_prices(products, rng, vol["product_price_changes_per_day"], batch_date)
        new_p = make_products(vol["new_products_per_day"], st["next_product_seq"], batch_date, rng, fake)
        products = pd.concat([products, new_p], ignore_index=True)
        st["next_product_seq"] += len(new_p)

        out = {"customers": pd.concat([changed_c, new_c], ignore_index=True),
               "products": pd.concat([changed_p, new_p], ignore_index=True)}
        every = int(vol.get("store_change_every_n_days") or 0)
        if every and day_index % every == 0:
            out["stores"] = change_one_store(stores, rng, batch_date)

    orders, items, payments = make_transactions(batch_date, vol, rng, customers, products, stores)
    out.update({"orders": orders, "order_items": items, "payments": payments})

    clean_counts = {k: int(len(v)) for k, v in out.items()}
    frames, issues = inject_issues(out, day_index, gen_cfg, rng)

    written, scenarios = {}, []
    for entity in ENTITIES:
        if entity not in frames:
            continue
        if entity == "payments" and sc.get("missing_payments_day") == day_index:
            scenarios.append("missing_payments_file")
            continue
        path = write_frame(frames[entity], entity, batch_date, landing_root)
        written[entity] = {"file": str(path), "rows": int(len(frames[entity]))}

        if sc.get("duplicate_file_day") == day_index and entity in ("orders", "payments"):
            resend = path.with_name(path.stem + "_resend" + path.suffix)
            shutil.copyfile(path, resend)
            written[entity + "_resend"] = {"file": str(resend), "rows": int(len(frames[entity]))}
            scenarios.append(f"{entity}_file_redelivered")

    if sc.get("corrupt_file_day") == day_index:
        path = write_corrupt_orders_file(frames["orders"], batch_date, landing_root)
        written["orders_corrupt"] = {"file": str(path), "rows": "2 valid + 1 truncated"}
        scenarios.append("corrupt_orders_file")
    if "schema_drift" in issues:
        scenarios.append("schema_drift_customers")
    if "type_drift" in issues:
        scenarios.append("type_drift_order_items")
    if "volume_drop" in issues:
        scenarios.append("volume_drop")

    # persist state AFTER writing (masters are the clean, pre-injection versions)
    st["last_batch_date"] = batch_date.isoformat()
    st["batches_generated"] = st.get("batches_generated", 0) + 1
    state.save(st)
    state.save_master("customers", customers)
    state.save_master("products", products)
    state.save_master("stores", stores)

    manifest = {
        "batch_date": batch_date.isoformat(),
        "day_index": day_index,
        "initial_load": initial,
        "clean_rows_before_injection": clean_counts,
        "files_written": written,
        "scenarios_triggered": scenarios,
        "injected_issues": issues,
    }
    mdir = meta_root / "manifests" / f"batch_date={batch_date.isoformat()}"
    mdir.mkdir(parents=True, exist_ok=True)
    (mdir / "manifest.json").write_text(json.dumps(manifest, indent=2, default=str), encoding="utf-8")
    return manifest


# ---------------------------------------------------------------------------
# Orchestration
# ---------------------------------------------------------------------------
def reset_generated(landing_root: Path, meta_root: Path) -> None:
    for entity in ENTITIES:
        shutil.rmtree(landing_root / entity, ignore_errors=True)
    shutil.rmtree(meta_root / "generator_state", ignore_errors=True)
    shutil.rmtree(meta_root / "manifests", ignore_errors=True)


def run_generation(gen_config_path, pipeline_config_path, env: str = "dev",
                   output_dir=None, meta_dir=None, start_date: str | None = None,
                   days: int | None = None, reset: bool = False) -> list[dict]:
    gen_cfg = load_yaml(gen_config_path)
    pipe_cfg = load_yaml(pipeline_config_path)
    landing_root, meta_root = resolve_dirs(pipe_cfg, env, output_dir, meta_dir)
    landing_root.mkdir(parents=True, exist_ok=True)
    meta_root.mkdir(parents=True, exist_ok=True)
    state = State(meta_root)

    if reset:
        reset_generated(landing_root, meta_root)
        print(f"Reset: removed generated files under {landing_root} and generator state under {meta_root}")

    requested = date.fromisoformat(start_date) if start_date else None
    if state.exists():
        next_date = date.fromisoformat(state.load()["last_batch_date"]) + timedelta(days=1)
        if requested and requested != next_date:
            raise ValueError(f"Next date to generate is {next_date}. Use --reset to start over, "
                             f"or omit --start-date to continue.")
        n_days = days or 1
        initial = False
    else:
        next_date = requested or date.fromisoformat(gen_cfg["start_date"])
        n_days = days or int(gen_cfg["num_days"])
        initial = True

    manifests = []
    for offset in range(n_days):
        batch_date = next_date + timedelta(days=offset)
        manifest = generate_batch(batch_date, gen_cfg, state, landing_root, meta_root,
                                  initial=(initial and offset == 0))
        manifests.append(manifest)
        rows = {k: v["rows"] for k, v in manifest["files_written"].items()}
        print(f"[{batch_date}] day {manifest['day_index']}: {rows}")
        if manifest["scenarios_triggered"]:
            print(f"           scenarios: {', '.join(manifest['scenarios_triggered'])}")
    print(f"Done. Landing: {landing_root}   Manifests: {meta_root / 'manifests'}")
    return manifests


def main() -> None:
    here = Path(__file__).resolve().parent
    parser = argparse.ArgumentParser(description="Generate synthetic retail source files.")
    parser.add_argument("--config", default=str(here / "config.yaml"))
    parser.add_argument("--pipeline-config", default=str(here.parent / "config" / "pipeline_config.yaml"))
    parser.add_argument("--env", default="dev")
    parser.add_argument("--output-dir", default=None, help="override landing folder (local testing)")
    parser.add_argument("--meta-dir", default=None, help="override meta folder (local testing)")
    parser.add_argument("--start-date", default=None, help="YYYY-MM-DD (fresh runs only)")
    parser.add_argument("--days", type=int, default=None)
    parser.add_argument("--reset", action="store_true")
    args = parser.parse_args()
    run_generation(args.config, args.pipeline_config, args.env, args.output_dir, args.meta_dir,
                   args.start_date, args.days, args.reset)


if __name__ == "__main__":
    main()
