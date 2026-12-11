"""Metadata-driven pipeline runner.

Usage:
    python runner.py configs/customer_orders.yaml
    python runner.py configs/            # run every config in a folder
"""
import json
import re
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pandas as pd
import yaml

DATA_DIR = Path("data")
LINEAGE_LOG = Path("lineage/lineage_log.jsonl")
REQUIRED_KEYS = {"dataset", "source", "schema"}


# ---------- config ----------
def load_config(path: Path) -> dict:
    cfg = yaml.safe_load(path.read_text())
    missing = REQUIRED_KEYS - cfg.keys()
    if missing:
        raise ValueError(f"{path.name}: missing required keys {sorted(missing)}")
    defaults_path = path.parent / "_defaults.yaml"
    if defaults_path.exists():
        defaults = yaml.safe_load(defaults_path.read_text()) or {}
        cfg["quality"] = defaults.get("quality", []) + cfg.get("quality", [])
        for key in ("storage", "retention"):
            cfg[key] = {**defaults.get(key, {}), **cfg.get(key, {})}
    return cfg


# ---------- ingest ----------
def _mock_column(spec: dict, n: int, rng) -> list:
    kind = spec.get("kind", "sequence")
    if kind == "sequence":
        width, prefix = spec.get("width", 6), spec.get("prefix", "")
        mod = spec.get("modulo")
        return [f"{prefix}{(i % mod if mod else i) + 1:0{width}d}" for i in range(n)]
    if kind == "uniform":
        return rng.uniform(spec["min"], spec["max"], n).round(2).tolist()
    if kind == "choice":
        return rng.choice(spec["values"], n).tolist()
    if kind == "recent_timestamp":
        now = datetime.now(timezone.utc)
        secs = rng.integers(0, spec.get("days", 30) * 86400, n)
        return [(now - timedelta(seconds=int(s))).isoformat() for s in secs]
    raise ValueError(f"unknown mock generator: {kind}")


def ingest(source: dict, schema: dict) -> pd.DataFrame:
    if source["type"] == "mock":
        rng = np.random.default_rng(source.get("seed", 42))
        n = source.get("rows", 100)
        gens = source.get("generators", {})
        df = pd.DataFrame({c: _mock_column(gens.get(c, {}), n, rng) for c in schema})
        bad = source.get("bad_rows", 0)
        if bad:  # inject defects so the quality checks have something to catch
            idx = rng.choice(n, bad, replace=False)
            first_col = next(iter(schema))
            df[first_col] = df[first_col].astype(object)
            df.loc[idx[: bad // 2], first_col] = None
            for col, typ in schema.items():
                if typ.startswith(("decimal", "float", "int")):
                    df.loc[idx[bad // 2:], col] = -df.loc[idx[bad // 2:], col]
        return df
    if source["type"] == "api":
        import requests
        resp = requests.get(source["url"], timeout=30)
        resp.raise_for_status()
        records = resp.json()
        if source.get("record_path"):
            records = records[source["record_path"]]
        return pd.json_normalize(records)
    raise ValueError(f"unknown source type: {source['type']}")


# ---------- schema ----------
def enforce_schema(df: pd.DataFrame, schema: dict) -> pd.DataFrame:
    out = pd.DataFrame(index=df.index)
    for col, typ in schema.items():
        s = df[col] if col in df else pd.Series([None] * len(df), index=df.index)
        if typ == "string":
            out[col] = s.astype("string")
        elif typ == "int":
            out[col] = pd.to_numeric(s, errors="coerce").astype("Int64")
        elif typ == "float":
            out[col] = pd.to_numeric(s, errors="coerce")
        elif typ.startswith("decimal"):
            scale = int(re.search(r",\s*(\d+)\)", typ).group(1))
            out[col] = pd.to_numeric(s, errors="coerce").round(scale)
        elif typ == "timestamp":
            out[col] = pd.to_datetime(s, errors="coerce", utc=True)
        else:
            raise ValueError(f"unsupported type {typ} for {col}")
    return out


# ---------- quality ----------
def run_quality_checks(df: pd.DataFrame, rules: list) -> list:
    results = []
    for r in rules:
        col, rule = r["column"], r["rule"]
        s = df[col]
        if rule == "not_null":
            failed = s.isna()
        elif rule == "unique":
            failed = s.duplicated(keep=False) & s.notna()
        elif rule == "range":
            failed = (s < r.get("min", -np.inf)) | (s > r.get("max", np.inf))
        elif rule == "regex":
            failed = s.notna() & ~s.astype(str).str.fullmatch(r["pattern"])
        elif rule == "allowed_values":
            failed = s.notna() & ~s.isin(r["values"])
        else:
            raise ValueError(f"unknown rule {rule}")
        n_failed = int(failed.fillna(False).sum())
        results.append({"column": col, "rule": rule, "failed_rows": n_failed,
                        "passed": n_failed == 0})
    return results


# ---------- storage, lineage, retention ----------
def write(df: pd.DataFrame, zone: str, dataset: str, run_ts: str) -> str:
    path = DATA_DIR / zone / dataset / f"{run_ts}.parquet"
    path.parent.mkdir(parents=True, exist_ok=True)
    df.astype({c: "string" for c in df.columns if df[c].dtype == object}).to_parquet(path, index=False)
    return str(path)


def log_lineage(entry: dict) -> None:
    LINEAGE_LOG.parent.mkdir(parents=True, exist_ok=True)
    with LINEAGE_LOG.open("a") as f:
        f.write(json.dumps(entry) + "\n")


def apply_retention(dataset: str, retention: dict) -> list:
    removed = []
    for zone, spec in retention.items():
        days = int(str(spec).rstrip("d"))
        cutoff = time.time() - days * 86400
        for f in (DATA_DIR / zone / dataset).glob("*.parquet"):
            if f.stat().st_mtime < cutoff:
                f.unlink()
                removed.append(str(f))
    return removed


# ---------- orchestration ----------
def run(config_path: Path) -> dict:
    cfg = load_config(config_path)
    name, run_id = cfg["dataset"], uuid.uuid4().hex[:8]
    run_ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
    outputs = {}

    raw = ingest(cfg["source"], cfg["schema"])
    outputs["raw"] = write(raw, "raw", name, run_ts)

    clean = enforce_schema(raw, cfg["schema"])
    outputs["clean"] = write(clean, "clean", name, run_ts)

    checks = run_quality_checks(clean, cfg.get("quality", []))
    passed = all(c["passed"] for c in checks)
    if passed:
        outputs["curated"] = write(clean, "curated", name, run_ts)

    removed = apply_retention(name, cfg.get("retention", {}))
    entry = {"run_id": run_id, "dataset": name, "run_ts": run_ts,
             "source": cfg["source"]["type"], "rows": len(clean),
             "status": "SUCCESS" if passed else "QUALITY_FAILED",
             "outputs": outputs, "quality": checks,
             "governance": cfg.get("governance", {}), "retention_removed": removed}
    log_lineage(entry)

    print(f"[{entry['status']}] {name}  run={run_id}  rows={len(clean)}")
    for c in checks:
        mark = "PASS" if c["passed"] else f"FAIL ({c['failed_rows']} rows)"
        print(f"   {c['rule']:<15} {c['column']:<14} {mark}")
    print("   wrote:", ", ".join(outputs))
    return entry


if __name__ == "__main__":
    target = Path(sys.argv[1] if len(sys.argv) > 1 else "configs")
    paths = sorted(p for p in target.glob("*.yaml") if not p.name.startswith("_")) \
        if target.is_dir() else [target]
    for p in paths:
        run(p)
