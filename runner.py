"""Metadata-driven pipeline runner.

Usage:
    python runner.py configs/customer_orders.yaml
    python runner.py configs/              # run every config in a folder
    python runner.py --validate configs/   # check configs only (used in CI)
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
from pydantic import ValidationError

from config_model import DatasetConfig, format_errors

DATA_DIR = Path("data")
LINEAGE_LOG = Path("lineage/lineage_log.jsonl")


# ---------- config ----------
class ConfigError(Exception):
    pass


def load_config(path: Path) -> dict:
    """Load a dataset config, merge _defaults.yaml, and validate it strictly."""
    cfg = yaml.safe_load(path.read_text()) or {}
    defaults_path = path.parent / "_defaults.yaml"
    if defaults_path.exists():
        defaults = yaml.safe_load(defaults_path.read_text()) or {}
        cfg["quality"] = defaults.get("quality", []) + cfg.get("quality", [])
        for key in ("storage", "retention"):
            cfg[key] = {**defaults.get(key, {}), **cfg.get(key, {})}
    try:
        model = DatasetConfig.model_validate(cfg)
    except ValidationError as exc:
        raise ConfigError("\n".join(f"{path.name}: {line}" for line in format_errors(exc))) from None
    return model.model_dump(by_alias=True, exclude_none=True)


def validate_all(paths: list) -> int:
    """Check every config without running anything. Returns a process exit code."""
    failures = 0
    for p in paths:
        try:
            load_config(p)
            print(f"[OK]      {p.name}")
        except ConfigError as exc:
            failures += 1
            print(f"[INVALID] {p.name}")
            for line in str(exc).splitlines():
                print(f"   {line.split(': ', 1)[1]}")
    print(f"\n{len(paths) - failures}/{len(paths)} configs valid")
    return 1 if failures else 0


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
def enforce_schema(df: pd.DataFrame, schema: dict) -> tuple[pd.DataFrame, dict]:
    """Cast every column to its declared type.

    Returns the typed frame plus a report the quality gate uses:
    columns missing from the source, and values that could not be cast
    (non-null before casting, null after), so bad data is never silently nulled.
    """
    out = pd.DataFrame(index=df.index)
    report = {"missing_columns": [], "cast_failures": {}}
    for col, typ in schema.items():
        if col not in df:
            report["missing_columns"].append(col)
            s = pd.Series([None] * len(df), index=df.index, dtype=object)
        else:
            s = df[col]
        if typ == "string":
            out[col] = s.astype("string")
        elif typ == "int":
            num = pd.to_numeric(s, errors="coerce")
            num = num.where(num.isna() | (num == num.round()))  # 3.7 is not an int
            out[col] = num.astype("Int64")
        elif typ == "float":
            out[col] = pd.to_numeric(s, errors="coerce")
        elif typ.startswith("decimal"):
            scale = int(re.search(r",\s*(\d+)\)", typ).group(1))
            out[col] = pd.to_numeric(s, errors="coerce").round(scale)
        elif typ == "timestamp":
            out[col] = pd.to_datetime(s, errors="coerce", utc=True, format="mixed")
        else:
            raise ValueError(f"unsupported type {typ} for {col}")
        lost = int((s.notna() & out[col].isna()).sum())
        if lost:
            report["cast_failures"][col] = lost
    return out, report


# ---------- quality ----------
def _result(column, rule, failed_rows, passed=None):
    failed_rows = int(failed_rows)
    return {"column": column, "rule": rule, "failed_rows": failed_rows,
            "passed": bool(failed_rows == 0 if passed is None else passed)}


def run_quality_checks(df: pd.DataFrame, rules: list, schema_report: dict | None = None) -> list:
    """Built-in checks first (row count, schema columns, type casts), then the configured rules."""
    schema_report = schema_report or {"missing_columns": [], "cast_failures": {}}
    results = [_result("(table)", "row_count", 0, passed=len(df) > 0)]
    for col in schema_report["missing_columns"]:
        results.append(_result(col, "column_present", len(df), passed=False))
    results.append(_result("(all)", "type_cast", sum(schema_report["cast_failures"].values())))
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
        results.append(_result(col, rule, failed.fillna(False).sum()))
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
    """Delete files older than each zone's limit, but never a zone's newest file,
    so the last trusted curated copy survives even if no run has passed in a while."""
    removed = []
    for zone, spec in retention.items():
        cutoff = time.time() - int(str(spec).rstrip("d")) * 86400
        files = sorted((DATA_DIR / zone / dataset).glob("*.parquet"), key=lambda f: f.stat().st_mtime)
        for f in files[:-1]:
            if f.stat().st_mtime < cutoff:
                f.unlink()
                removed.append(str(f))
    return removed


# ---------- orchestration ----------
def run(config_path: Path) -> dict:
    cfg = load_config(config_path)
    name, run_id = cfg["dataset"], uuid.uuid4().hex[:8]
    run_ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
    outputs, checks, rows = {}, [], 0

    try:
        raw = ingest(cfg["source"], cfg["schema"])
    except Exception as exc:  # source down, bad URL, bad JSON: record it, don't crash the batch
        status, error = "INGEST_FAILED", f"{type(exc).__name__}: {exc}"
    else:
        error = None
        outputs["raw"] = write(raw, "raw", name, run_ts)

        clean, schema_report = enforce_schema(raw, cfg["schema"])
        outputs["clean"] = write(clean, "clean", name, run_ts)
        rows = len(clean)

        checks = run_quality_checks(clean, cfg.get("quality", []), schema_report)
        passed = all(c["passed"] for c in checks)
        if passed:  # only trusted data is published
            outputs["curated"] = write(clean, "curated", name, run_ts)
        status = "SUCCESS" if passed else "QUALITY_FAILED"

    removed = apply_retention(name, cfg.get("retention", {}))
    entry = {"run_id": run_id, "dataset": name, "run_ts": run_ts,
             "source": cfg["source"]["type"], "rows": rows, "status": status,
             "outputs": outputs, "quality": checks,
             "governance": cfg.get("governance", {}), "retention_removed": removed}
    if error:
        entry["error"] = error
    log_lineage(entry)

    print(f"[{status}] {name}  run={run_id}  rows={rows}")
    if error:
        print(f"   error: {error}")
    for c in checks:
        mark = "PASS" if c["passed"] else ("FAIL (no rows)" if c["rule"] == "row_count"
                                           else f"FAIL ({c['failed_rows']} rows)")
        print(f"   {c['rule']:<15} {c['column']:<14} {mark}")
    print("   wrote:", ", ".join(outputs) or "nothing")
    if removed:
        print("   retention removed:", len(removed), "file(s)")
    return entry


def main(argv: list) -> int:
    validate_only = "--validate" in argv
    args = [a for a in argv if a != "--validate"]
    target = Path(args[0] if args else "configs")
    paths = sorted(p for p in target.glob("*.yaml") if not p.name.startswith("_")) \
        if target.is_dir() else [target]
    if validate_only:
        return validate_all(paths)
    # Validate everything before touching any data: one bad file stops the whole run.
    if validate_all(paths):
        print("Fix the invalid configs above before running.")
        return 1
    print()
    results = [run(p) for p in paths]
    # Non-zero exit lets a scheduler or CI job flag failed datasets.
    return 0 if all(r["status"] == "SUCCESS" for r in results) else 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
