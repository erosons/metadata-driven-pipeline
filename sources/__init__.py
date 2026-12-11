"""Source connectors. Add a new source type by writing a reader and registering it here
(plus its config model in config_model.py) - the runner never changes."""
from . import databases, files, mock, rest
from .base import SourceError

READERS = {
    "mock": (mock.read, mock.describe),
    "api": (rest.read_api, rest.describe),
    "oauth": (rest.read_oauth, rest.describe),
    "sas": (files.read_sas, files.describe),
    "sftp": (files.read_sftp, files.describe),
    "sqlserver": (databases.read_sqlserver, databases.describe),
    "jdbc": (databases.read_jdbc, databases.describe),
}


def read_source(source: dict, schema: dict):
    reader, _ = READERS[source["type"]]
    return reader(source, schema)


def describe_source(source: dict) -> dict:
    """Non-secret details of where the data came from, for the lineage log."""
    _, describe = READERS[source["type"]]
    return {"type": source["type"], **describe(source)}


__all__ = ["READERS", "SourceError", "describe_source", "read_source"]
