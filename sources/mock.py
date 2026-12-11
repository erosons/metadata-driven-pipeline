"""Seeded mock data, so the pipeline runs anywhere with no credentials."""
from datetime import datetime, timedelta, timezone

import numpy as np
import pandas as pd


def _column(spec: dict, n: int, rng) -> list:
    kind = spec.get("kind", "sequence")
    if kind == "sequence":
        width, prefix, mod = spec.get("width", 6), spec.get("prefix", ""), spec.get("modulo")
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


def read(source: dict, schema: dict) -> pd.DataFrame:
    rng = np.random.default_rng(source.get("seed", 42))
    n = source.get("rows", 100)
    gens = source.get("generators", {})
    df = pd.DataFrame({c: _column(gens.get(c, {}), n, rng) for c in schema})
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


def describe(source: dict) -> dict:
    return {"rows": source.get("rows"), "seed": source.get("seed")}
