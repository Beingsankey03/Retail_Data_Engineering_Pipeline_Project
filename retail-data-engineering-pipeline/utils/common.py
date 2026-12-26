"""
common.py
---------
Shared helpers used by every notebook: load the configuration, build schema /
table names and storage paths for the active environment.

Rule: no notebook hard-codes a catalog, schema, table name or path. They all
come from config/pipeline_config.yaml through the functions below.

Typical notebook usage (after the bootstrap cell has put the repo root on sys.path):

    from utils.common import load_config, entity_table, landing_path
    cfg = load_config("dev")
    bronze_orders = entity_table(cfg, "bronze", "orders")   # workspace.bronze_dev.pos_orders
    src = landing_path(cfg, "orders")                       # /Volumes/workspace/landing_dev/raw/orders
"""
from __future__ import annotations

import copy
import os
from pathlib import Path

import yaml

CONFIG_RELATIVE_PATH = Path("config") / "pipeline_config.yaml"


# ---------------------------------------------------------------------------
# Repo and configuration
# ---------------------------------------------------------------------------
def find_repo_root(start: str | os.PathLike | None = None) -> Path:
    """Walk up from `start` (default: current folder) until config/pipeline_config.yaml is found."""
    current = Path(start or os.getcwd()).resolve()
    for candidate in [current, *current.parents]:
        if (candidate / CONFIG_RELATIVE_PATH).exists():
            return candidate
    raise FileNotFoundError(
        f"Could not find {CONFIG_RELATIVE_PATH} above {current}. "
        "Open the notebook from inside the repo (Git folder)."
    )


def _deep_merge(base: dict, override: dict) -> dict:
    merged = copy.deepcopy(base)
    for key, value in (override or {}).items():
        if isinstance(value, dict) and isinstance(merged.get(key), dict):
            merged[key] = _deep_merge(merged[key], value)
        else:
            merged[key] = copy.deepcopy(value)
    return merged


def load_config(env: str | None = None, repo_root: str | os.PathLike | None = None) -> dict:
    """Load pipeline_config.yaml, apply the overrides for `env`, and add env + repo_root."""
    root = Path(repo_root) if repo_root else find_repo_root()
    with open(root / CONFIG_RELATIVE_PATH, "r", encoding="utf-8") as fh:
        cfg = yaml.safe_load(fh)

    env = env or cfg.get("default_env", "dev")
    environments = cfg.get("environments", {})
    if env not in environments:
        raise ValueError(f"Unknown environment '{env}'. Choose one of {sorted(environments)}")

    cfg = _deep_merge(cfg, environments[env])
    cfg["env"] = env
    cfg["repo_root"] = str(root)
    return cfg


def load_named_config(cfg: dict, name: str) -> dict:
    """Load another YAML from config/ (e.g. 'dq_rules', 'pii_classification')."""
    with open(Path(cfg["repo_root"]) / "config" / f"{name}.yaml", "r", encoding="utf-8") as fh:
        return yaml.safe_load(fh)


# ---------------------------------------------------------------------------
# Names
# ---------------------------------------------------------------------------
def schema_name(cfg: dict, layer: str) -> str:
    """bronze -> bronze_dev"""
    layers = cfg["schemas"]["layers"]
    if layer not in layers:
        raise ValueError(f"Unknown layer '{layer}'. Choose one of {layers}")
    return cfg["schemas"]["pattern"].format(layer=layer, env=cfg["env"])


def full_schema(cfg: dict, layer: str) -> str:
    """bronze -> workspace.bronze_dev"""
    return f"{cfg['catalog']}.{schema_name(cfg, layer)}"


def table_name(cfg: dict, layer: str, table: str) -> str:
    """Fully qualified table: catalog.schema.table"""
    return f"{full_schema(cfg, layer)}.{table}"


def entity_table(cfg: dict, layer: str, entity: str) -> str:
    """Fully qualified bronze or silver table for a configured entity."""
    entities = cfg["entities"]
    if entity not in entities:
        raise ValueError(f"Unknown entity '{entity}'. Choose one of {sorted(entities)}")
    if layer == "bronze":
        return table_name(cfg, "bronze", entities[entity]["bronze_table"])
    if layer == "silver":
        return table_name(cfg, "silver", entities[entity]["silver_table"])
    raise ValueError("entity_table supports only 'bronze' and 'silver'; use table_name() for other layers")


def quarantine_table(cfg: dict, entity: str) -> str:
    return table_name(cfg, "quarantine", f"{entity}_rejected")


def ops_table(cfg: dict, name: str) -> str:
    return table_name(cfg, "ops", name)


# ---------------------------------------------------------------------------
# Paths (Unity Catalog volumes)
# ---------------------------------------------------------------------------
def _fmt(cfg: dict, template: str) -> str:
    return template.format(catalog=cfg["catalog"], env=cfg["env"])


def landing_root(cfg: dict) -> str:
    return _fmt(cfg, cfg["paths"]["landing_raw"])


def landing_path(cfg: dict, entity: str | None = None) -> str:
    root = landing_root(cfg)
    return f"{root}/{entity}" if entity else root


def meta_root(cfg: dict) -> str:
    return _fmt(cfg, cfg["paths"]["meta"])


def checkpoint_path(cfg: dict, entity: str) -> str:
    return f"{meta_root(cfg)}/{cfg['paths']['checkpoints_subdir']}/{entity}"


def schema_location(cfg: dict, entity: str) -> str:
    """Where Auto Loader stores the inferred schema for an entity."""
    return f"{meta_root(cfg)}/{cfg['paths']['schemas_subdir']}/{entity}"


# ---------------------------------------------------------------------------
# Table properties
# ---------------------------------------------------------------------------
def tblproperties_sql(cfg: dict, layer: str) -> str:
    """Return a TBLPROPERTIES (...) clause for the layer, or '' if none configured."""
    props = cfg.get("table_properties", {}).get(layer, {})
    if not props:
        return ""
    body = ", ".join(f"'{k}' = '{v}'" for k, v in props.items())
    return f"TBLPROPERTIES ({body})"
