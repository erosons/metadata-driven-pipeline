"""Strict model of a dataset config. Unknown keys, bad types and broken rules fail fast."""
import re
from typing import Annotated, Any, Literal, Optional, Union

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

Zone = Literal["raw", "clean", "curated"]
TYPE_PATTERN = re.compile(r"^(string|int|float|timestamp|decimal\(\d+,\s*\d+\))$")


class Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", populate_by_name=True)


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


class MockSource(Strict):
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


class ApiSource(Strict):
    type: Literal["api"]
    url: str = Field(pattern=r"^https?://")
    record_path: Optional[str] = None


Source = Annotated[Union[MockSource, ApiSource], Field(discriminator="type")]


class QualityRule(Strict):
    column: str
    rule: Literal["not_null", "unique", "range", "regex", "allowed_values"]
    min: Optional[float] = None
    max: Optional[float] = None
    pattern: Optional[str] = None
    values: Optional[list] = None

    @model_validator(mode="after")
    def check_rule_args(self):
        if self.rule == "range" and self.min is None and self.max is None:
            raise ValueError("range rule needs min and/or max")
        if self.rule == "regex":
            if not self.pattern:
                raise ValueError("regex rule needs pattern")
            re.compile(self.pattern)
        if self.rule == "allowed_values" and not self.values:
            raise ValueError("allowed_values rule needs values")
        return self


class Storage(Strict):
    format: Literal["parquet"] = "parquet"
    zones: list[Zone] = ["raw", "clean", "curated"]


class DatasetConfig(Strict):
    dataset: str = Field(pattern=r"^[a-z][a-z0-9_]*$")
    owner: Optional[str] = None
    source: Source
    schema_: dict[str, str] = Field(alias="schema", min_length=1)
    quality: list[QualityRule] = []
    storage: Storage = Storage()
    governance: dict[str, Any] = {}
    retention: dict[Zone, Annotated[str, Field(pattern=r"^\d+d$")]] = {}

    @field_validator("schema_")
    @classmethod
    def check_types(cls, schema):
        bad = {c: t for c, t in schema.items() if not TYPE_PATTERN.match(str(t))}
        if bad:
            raise ValueError(f"unsupported types {bad}; use string, int, float, timestamp or decimal(p,s)")
        return schema

    @model_validator(mode="after")
    def columns_exist(self):
        cols = set(self.schema_)
        missing = sorted({r.column for r in self.quality} - cols)
        if missing:
            raise ValueError(f"quality rules reference columns not in schema: {missing}")
        if isinstance(self.source, MockSource):
            extra = sorted(set(self.source.generators) - cols)
            if extra:
                raise ValueError(f"generators reference columns not in schema: {extra}")
        return self


def format_errors(exc) -> list[str]:
    """Turn a pydantic ValidationError into short 'path: message' lines."""
    lines = []
    for e in exc.errors():
        loc = ".".join(str(p) for p in e["loc"] if p not in ("mock", "api")) or "(config)"
        lines.append(f"{loc}: {e['msg'].removeprefix('Value error, ')}")
    return lines
