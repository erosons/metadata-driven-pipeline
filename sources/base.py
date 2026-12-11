"""The connector contract, the registry, and helpers shared by every connector.

A connector is a class that declares:
    type    - the identifier the runner looks for in a config's `source.type`
    name    - a human-readable label shown in run output and lineage
    Config  - a strict pydantic model of the connector's own settings
and implements:
    read(schema) -> pandas.DataFrame
    describe()   -> dict of non-secret details (host, table, URL, path...)

Decorate the class with @register and it is available everywhere: the config
validator, the runner and the lineage log. The runner never imports a
connector directly and never branches on the source type.
"""
import importlib
import os
from abc import ABC, abstractmethod
from pathlib import Path
from typing import Annotated, ClassVar, get_args

import pandas as pd
from pydantic import BaseModel, ConfigDict, Field

# ---------------------------------------------------------------- config building blocks


class Strict(BaseModel):
    """Every config model forbids unknown keys, so `password: hunter2` is a validation error."""
    model_config = ConfigDict(extra="forbid", populate_by_name=True)


EnvName = Annotated[str, Field(pattern=r"^[A-Z_][A-Z0-9_]*$")]  # the *name* of an env var
TABLE_PATTERN = r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*){0,2}$"

# ---------------------------------------------------------------- errors and helpers


class SourceError(Exception):
    """A source could not be read. The message never contains a secret."""


def secret(env_name: str | None) -> str | None:
    """Read a credential from the environment. Configs only ever hold the variable's name."""
    if env_name is None:
        return None
    value = os.environ.get(env_name)
    if not value:
        raise SourceError(f"environment variable {env_name} is not set")
    return value


def require(module: str, install_hint: str):
    """Import an optional driver lazily, with a clear message if it is missing."""
    try:
        return importlib.import_module(module)
    except ImportError:
        raise SourceError(f"{module} is not installed; run: pip install {install_hint}") from None


def dig(data, dot_path: str | None):
    """Follow a dot path such as 'data.items' into parsed JSON."""
    if not dot_path:
        return data
    for key in dot_path.split("."):
        if not isinstance(data, dict) or key not in data:
            raise SourceError(f"key '{dot_path}' not found in response")
        data = data[key]
    return data


def read_file(path: Path, fmt: str, encoding: str = "utf-8") -> pd.DataFrame:
    """Read one local file in any supported format."""
    if fmt == "csv":
        return pd.read_csv(path, dtype=str, encoding=encoding)  # strings: the schema step casts
    if fmt == "parquet":
        return pd.read_parquet(path)
    if fmt == "json":
        return pd.read_json(path, dtype=False)
    if fmt in ("sas7bdat", "xport"):
        return pd.read_sas(path, format=fmt, encoding=encoding)
    raise SourceError(f"unsupported file format {fmt}")


def sas_format(path: str) -> str:
    suffix = Path(path).suffix.lower()
    if suffix == ".sas7bdat":
        return "sas7bdat"
    if suffix in (".xpt", ".xport"):
        return "xport"
    raise SourceError(f"cannot infer SAS format from '{path}'; set format: sas7bdat or xport")

# ---------------------------------------------------------------- the contract


class Connector(ABC):
    type: ClassVar[str]
    name: ClassVar[str]
    Config: ClassVar[type[Strict]]

    def __init__(self, config: Strict):
        self.config = config

    @classmethod
    def from_source(cls, source) -> "Connector":
        """Build from a raw dict (validated here) or an already-validated Config."""
        config = source if isinstance(source, cls.Config) else cls.Config.model_validate(source)
        return cls(config)

    @abstractmethod
    def read(self, schema: dict) -> pd.DataFrame:
        """Return the batch as a DataFrame. Raise SourceError for expected failures."""

    def describe(self) -> dict:
        """Non-secret details of where the data came from. Override per connector."""
        return {}

    def identity(self) -> dict:
        """What the runner prints and the lineage log records about this source."""
        return {"type": self.type, "connector": self.name, **self.describe()}

    def summary(self) -> str:
        return ", ".join(f"{k}={v}" for k, v in self.describe().items())

# ---------------------------------------------------------------- the registry


REGISTRY: dict[str, type[Connector]] = {}


def register(cls: type[Connector]) -> type[Connector]:
    """Class decorator: make a connector available under its `type` identifier."""
    for attr in ("type", "name", "Config"):
        if not hasattr(cls, attr):
            raise TypeError(f"{cls.__name__} must define `{attr}`")
    declared = get_args(cls.Config.model_fields["type"].annotation)
    if declared != (cls.type,):
        raise TypeError(f"{cls.__name__}.Config.type must be Literal['{cls.type}']")
    if cls.type in REGISTRY and REGISTRY[cls.type] is not cls:
        raise TypeError(f"source type '{cls.type}' is already registered by {REGISTRY[cls.type].__name__}")
    REGISTRY[cls.type] = cls
    return cls


def get_connector(source) -> Connector:
    """The one call the runner makes: look up the connector by the config's `type` identifier."""
    source_type = source.get("type") if isinstance(source, dict) else getattr(source, "type", None)
    if source_type not in REGISTRY:
        raise SourceError(f"unknown source type '{source_type}'; available: {', '.join(sorted(REGISTRY))}")
    return REGISTRY[source_type].from_source(source)
