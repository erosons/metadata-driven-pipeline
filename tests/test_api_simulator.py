"""End-to-end tests against the local API simulator over real HTTP (no fakes)."""
import json
import threading
from pathlib import Path

import pytest
import yaml

from runner import main
from simulators.mock_api import create_server
from sources import SourceError, read_source

REPO = Path(__file__).resolve().parent.parent
EXAMPLE = REPO / "examples" / "configs" / "local_api_orders.yaml"


@pytest.fixture
def api(monkeypatch):
    """Start the simulator on a free port; yield a function that builds its URL."""
    monkeypatch.setenv("NO_PROXY", "127.0.0.1,localhost")   # never send localhost via a proxy
    monkeypatch.setenv("no_proxy", "127.0.0.1,localhost")
    servers = []

    def start(bad_rows: int = 0) -> str:
        server = create_server(port=0, bad_rows=bad_rows, api_key="test-key")
        threading.Thread(target=server.serve_forever, daemon=True).start()
        servers.append(server)
        return f"http://127.0.0.1:{server.server_address[1]}/v2/orders"
    yield start
    for server in servers:
        server.shutdown()
        server.server_close()


def source(url: str, **overrides) -> dict:
    return {"type": "api", "url": url, "params": {"page": 1, "page_size": 100},
            "api_key_env": "SIM_KEY", "record_path": "data",
            "pagination": {"next_url_field": "links.next", "max_pages": 50}, **overrides}


def test_all_pages_are_fetched(api, monkeypatch):
    monkeypatch.setenv("SIM_KEY", "test-key")
    df = read_source(source(api()), {})
    assert len(df) == 250 and df["order_id"].is_unique
    assert {"customer.id", "customer.region"} <= set(df.columns)   # nested JSON flattened


def test_max_pages_caps_the_pull(api, monkeypatch):
    monkeypatch.setenv("SIM_KEY", "test-key")
    df = read_source(source(api(), pagination={"next_url_field": "links.next", "max_pages": 2}), {})
    assert len(df) == 200


def test_wrong_key_is_rejected(api, monkeypatch):
    monkeypatch.setenv("SIM_KEY", "wrong")
    with pytest.raises(SourceError, match="HTTP 401"):
        read_source(source(api()), {})


def _example_config(url: str) -> dict:
    cfg = yaml.safe_load(EXAMPLE.read_text())
    cfg["source"]["url"] = url
    cfg["source"]["api_key_env"] = "SIM_KEY"
    return cfg


def test_example_config_runs_end_to_end(api, monkeypatch, workdir, write_config):
    monkeypatch.setenv("SIM_KEY", "test-key")
    write_config(_example_config(api()))
    assert main(["configs"]) == 0
    entry = json.loads((workdir / "lineage" / "lineage_log.jsonl").read_text())
    assert entry["status"] == "SUCCESS" and entry["rows"] == 250
    assert entry["source"]["type"] == "api" and entry["source"]["auth"] == "api_key"


def test_bad_api_data_is_kept_out_of_curated(api, monkeypatch, workdir, write_config):
    monkeypatch.setenv("SIM_KEY", "test-key")
    write_config(_example_config(api(bad_rows=4)))
    assert main(["configs"]) == 2
    entry = json.loads((workdir / "lineage" / "lineage_log.jsonl").read_text())
    failures = {c["rule"]: c["failed_rows"] for c in entry["quality"] if not c["passed"]}
    assert failures == {"type_cast": 2, "range": 2}   # "not-a-date" and negative amounts
    assert "curated" not in entry["outputs"]
