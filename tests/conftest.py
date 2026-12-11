import copy

import pytest
import yaml

BASE_CONFIG = {
    "dataset": "orders",
    "source": {
        "type": "mock", "rows": 50, "seed": 7, "bad_rows": 0,
        "generators": {
            "order_id": {"kind": "sequence", "prefix": "O"},
            "amount": {"kind": "uniform", "min": 1, "max": 100},
        },
    },
    "schema": {"order_id": "string", "amount": "decimal(10,2)"},
    "quality": [
        {"column": "order_id", "rule": "not_null"},
        {"column": "order_id", "rule": "unique"},
        {"column": "amount", "rule": "range", "min": 0},
    ],
    "retention": {"raw": "7d", "clean": "90d", "curated": "365d"},
}


@pytest.fixture
def config():
    """A fresh, valid config dict each test can mutate."""
    return copy.deepcopy(BASE_CONFIG)


@pytest.fixture
def workdir(tmp_path, monkeypatch):
    """Run each test in an empty folder so data/ and lineage/ never leak between tests."""
    monkeypatch.chdir(tmp_path)
    (tmp_path / "configs").mkdir()
    return tmp_path


@pytest.fixture
def write_config(workdir):
    def _write(cfg, name="orders.yaml"):
        path = workdir / "configs" / name
        path.write_text(yaml.safe_dump(cfg, sort_keys=False))
        return path
    return _write
