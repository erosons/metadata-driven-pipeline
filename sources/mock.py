"""`mock`: seeded fake data, so the pipeline runs anywhere with no credentials."""
from datetime import datetime, timedelta, timezone
from typing import Literal, Optional

import numpy as np
import pandas as pd
from pydantic import Field, model_validator

from .base import Connector, Strict, register


class Generator(Strict):
    kind: Literal["sequence", "uniform", "choice", "recent_timestamp"] = "sequence"
    prefix: str = ""
    width: int = Field(6, ge=1)
    modulo: Optional[int] = Field(None, ge=1)
    min: Optional[float] = None
    max: Optional[float] = None
    values: Optional[list] = None
    days: int = Field(30, ge=1)

    @model_validator(mode="after")
    def check_kind_args(self):
        if self.kind == "uniform" and (self.min is None or self.max is None):
            raise ValueError("uniform generator needs min and max")
        if self.kind == "choice" and not self.values:
            raise ValueError("choice generator needs values")
        return self


class MockConfig(Strict):
    type: Literal["mock"]
    rows: int = Field(100, ge=1)
    seed: int = 42
    bad_rows: int = Field(0, ge=0)
    generators: dict[str, Generator] = {}

    @model_validator(mode="after")
    def bad_rows_fit(self):
        if self.bad_rows > self.rows:
            raise ValueError("bad_rows cannot exceed rows")
        return self

    def check_columns(self, columns: set) -> list[str]:
        """Optional hook: the dataset validator calls it with the schema's columns."""
        extra = sorted(set(self.generators) - columns)
        return [f"generators reference columns not in schema: {extra}"] if extra else []


def _column(spec: Generator, n: int, rng) -> list:
    if spec.kind == "sequence":
        return [f"{spec.prefix}{(i % spec.modulo if spec.modulo else i) + 1:0{spec.width}d}" for i in range(n)]
    if spec.kind == "uniform":
        return rng.uniform(spec.min, spec.max, n).round(2).tolist()
    if spec.kind == "choice":
        return rng.choice(spec.values, n).tolist()
    now = datetime.now(timezone.utc)  # recent_timestamp
    return [(now - timedelta(seconds=int(s))).isoformat() for s in rng.integers(0, spec.days * 86400, n)]


@register
class MockConnector(Connector):
    type = "mock"
    name = "Mock generator"
    Config = MockConfig

    def read(self, schema: dict) -> pd.DataFrame:
        c = self.config
        rng = np.random.default_rng(c.seed)
        df = pd.DataFrame({col: _column(c.generators.get(col, Generator()), c.rows, rng) for col in schema})
        if c.bad_rows:  # inject defects so the quality checks have something to catch
            idx = rng.choice(c.rows, c.bad_rows, replace=False)
            half = c.bad_rows // 2
            first_col = next(iter(schema))
            df[first_col] = df[first_col].astype(object)
            df.loc[idx[:half], first_col] = None
            for col, typ in schema.items():
                if typ.startswith(("decimal", "float", "int")):
                    df.loc[idx[half:], col] = -df.loc[idx[half:], col]
        return df

    def describe(self) -> dict:
        return {"rows": self.config.rows, "seed": self.config.seed}
