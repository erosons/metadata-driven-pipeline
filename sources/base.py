"""Helpers shared by every connector."""
import importlib
import os
from pathlib import Path

import pandas as pd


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
