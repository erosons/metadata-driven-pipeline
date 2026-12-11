"""The runner is source-agnostic: it finds a connector by the config's `source.type`
identifier, and a new connector plugs in by registering itself - no runner changes."""
import json
from typing import Literal

import pandas as pd
import pytest

import runner
from sources import REGISTRY, Connector, SourceError, get_connector, register
from sources.base import Strict


@pytest.fixture
def temp_connector():
    """Register a throwaway `inline` connector for one test, then remove it."""
    class InlineConfig(Strict):
        type: Literal["inline"]
        rows: list[dict]

    @register
    class InlineConnector(Connector):
        type = "inline"
        name = "Inline rows"
        Config = InlineConfig

        def read(self, schema):
            return pd.DataFrame(self.config.rows)

        def describe(self):
            return {"rows": len(self.config.rows)}

    yield InlineConnector
    REGISTRY.pop("inline", None)


def test_runner_resolves_connector_by_identifier():
    connector = get_connector({"type": "sas", "path": "samples/clinical_visits.xpt"})
    assert connector.type == "sas" and connector.name == "SAS dataset"
    assert connector.identity() == {"type": "sas", "connector": "SAS dataset",
                                    "path": "samples/clinical_visits.xpt"}


def test_unknown_identifier_lists_available_types():
    with pytest.raises(SourceError, match="unknown source type 'ftp'; available: api, jdbc"):
        get_connector({"type": "ftp"})


def test_runner_has_no_source_specific_code():
    source = open(runner.__file__).read()
    for source_type in REGISTRY:
        assert f'"{source_type}"' not in source, f"runner.py mentions source type {source_type}"


def test_new_connector_plugs_in_without_touching_runner(temp_connector, workdir, write_config, capsys):
    write_config({"dataset": "inline_demo",
                  "source": {"type": "inline", "rows": [{"id": "a"}, {"id": "b"}]},
                  "schema": {"id": "string"},
                  "quality": [{"column": "id", "rule": "unique"}]})
    assert runner.main(["configs"]) == 0
    out = capsys.readouterr().out
    assert "source: inline (Inline rows)" in out          # validation output names it
    assert "source          inline         rows=2" in out  # run output names it
    entry = json.loads((workdir / "lineage" / "lineage_log.jsonl").read_text())
    assert entry["source"] == {"type": "inline", "connector": "Inline rows", "rows": 2}


def test_plugged_in_connector_settings_are_validated_strictly(temp_connector, write_config):
    path = write_config({"dataset": "inline_demo", "source": {"type": "inline", "rowz": []},
                         "schema": {"id": "string"}})
    with pytest.raises(runner.ConfigError, match="rowz: Extra inputs are not permitted"):
        runner.load_config(path)


def test_register_rejects_broken_connectors():
    class BadConfig(Strict):
        type: Literal["other"]

    with pytest.raises(TypeError, match="Config.type must be Literal\\['bad'\\]"):
        @register
        class Bad(Connector):
            type, name, Config = "bad", "Bad", BadConfig

            def read(self, schema):
                return pd.DataFrame()

    class MockClashConfig(Strict):
        type: Literal["mock"]

    with pytest.raises(TypeError, match="already registered"):
        @register
        class Clash(Connector):
            type, name, Config = "mock", "Clash", MockClashConfig

            def read(self, schema):
                return pd.DataFrame()
