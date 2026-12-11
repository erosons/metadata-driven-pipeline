"""Source connectors, discovered automatically.

Every module in this package is imported at start-up, and every class it
decorates with @register becomes available under its `type` identifier.
Connectors published as separate pip packages can plug in too, through the
`metadata_pipeline.sources` entry-point group:

    [project.entry-points."metadata_pipeline.sources"]
    snowflake = "my_package.snowflake_connector"

To add a source: create sources/<name>.py with a Connector subclass and a
Config model, decorate it with @register. Nothing else changes.
"""
import importlib
import pkgutil
from importlib.metadata import entry_points

from .base import REGISTRY, Connector, SourceError, get_connector, register

for _module in pkgutil.iter_modules(__path__):
    if _module.name != "base" and not _module.name.startswith("_"):
        importlib.import_module(f"{__name__}.{_module.name}")

for _ep in entry_points(group="metadata_pipeline.sources"):
    _ep.load()


def read_source(source, schema: dict):
    """Convenience: resolve the connector and read in one call."""
    return get_connector(source).read(schema)


def describe_source(source) -> dict:
    """Convenience: the non-secret identity of a source, as recorded in lineage."""
    return get_connector(source).identity()


__all__ = ["REGISTRY", "Connector", "SourceError", "describe_source", "get_connector",
           "read_source", "register"]
