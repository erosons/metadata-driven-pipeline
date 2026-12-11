"""Strict model of a dataset config. Unknown keys, bad types and broken rules fail fast."""
import re
from typing import Annotated, Any, Literal, Optional

from pydantic import Field, SerializeAsAny, ValidationError, field_validator, model_validator

from sources import REGISTRY
from sources.base import Strict

Zone = Literal["raw", "clean", "curated"]
TYPE_PATTERN = re.compile(r"^(string|int|float|timestamp|decimal\(\d+,\s*\d+\))$")


# Source types are not listed here. The `source` block is validated by whichever
# connector is registered under its `type` (see sources/), looked up at validation
# time, so a newly added or plugged-in connector is accepted with no change here.
def validate_source(raw: Any) -> Strict:
    if isinstance(raw, Strict):
        return raw
    if not isinstance(raw, dict) or "type" not in raw:
        raise ValueError(f"source needs a type; available: {', '.join(sorted(REGISTRY))}")
    connector = REGISTRY.get(raw["type"])
    if connector is None:
        raise ValueError(f"unknown source type '{raw['type']}'; available: {', '.join(sorted(REGISTRY))}")
    try:
        return connector.Config.model_validate(raw)
    except ValidationError as exc:
        raise ValueError("; ".join(format_errors(exc))) from None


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
    source: SerializeAsAny[Strict]
    schema_: dict[str, str] = Field(alias="schema", min_length=1)
    quality: list[QualityRule] = []
    storage: Storage = Storage()
    governance: dict[str, Any] = {}
    retention: dict[Zone, Annotated[str, Field(pattern=r"^\d+d$")]] = {}

    @field_validator("source", mode="before")
    @classmethod
    def check_source(cls, raw):
        return validate_source(raw)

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
        check = getattr(self.source, "check_columns", None)  # optional connector hook
        problems = check(cols) if check else []
        if problems:
            raise ValueError("; ".join(problems))
        return self


def format_errors(exc) -> list[str]:
    """Turn a pydantic ValidationError into short 'path: message' lines."""
    lines = []
    for e in exc.errors():
        loc = ".".join(str(p) for p in e["loc"]) or "(config)"
        lines.append(f"{loc}: {e['msg'].removeprefix('Value error, ')}")
    return lines
