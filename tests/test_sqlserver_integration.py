"""Runs the sqlserver connector against a real SQL Server.

Skipped unless SQLSERVER_INTEGRATION=1. CI starts SQL Server 2022 as a service
container; locally use simulators/docker-compose.yml. Needs pyodbc and
Microsoft ODBC Driver 18 for SQL Server.
"""
import json
import os
from pathlib import Path

import pytest
import yaml

pytestmark = pytest.mark.skipif(not os.environ.get("SQLSERVER_INTEGRATION"),
                                reason="set SQLSERVER_INTEGRATION=1 with a SQL Server running")

REPO = Path(__file__).resolve().parent.parent
EXAMPLE = REPO / "examples" / "configs" / "local_sqlserver_invoices.yaml"


@pytest.fixture
def seeded():
    from simulators.seed_sqlserver import seed
    return seed


def _config(**source_overrides) -> dict:
    cfg = yaml.safe_load(EXAMPLE.read_text())
    cfg["source"]["host"] = os.environ.get("SQLSERVER_HOST", "localhost")
    cfg["source"].update(source_overrides)
    return cfg


def _last_entry(workdir: Path) -> dict:
    return json.loads((workdir / "lineage" / "lineage_log.jsonl").read_text().splitlines()[-1])


def test_table_load_end_to_end(seeded, workdir, write_config):
    from runner import main
    rows = seeded(bad_rows=0)
    write_config(_config())
    assert main(["configs"]) == 0
    entry = _last_entry(workdir)
    assert entry["status"] == "SUCCESS" and entry["rows"] == len(rows) == 300
    assert entry["source"] == {"type": "sqlserver", "connector": "SQL Server via ODBC",
                               "host": os.environ.get("SQLSERVER_HOST", "localhost"),
                               "database": "DemoERP", "table": "dbo.invoices"}


def test_query_mode_pushes_the_filter_to_sql_server(seeded, workdir, write_config):
    from runner import main
    rows = seeded(bad_rows=0)
    expected = sum(1 for r in rows if r["amount"] > 4000)
    write_config(_config(table=None, query="SELECT * FROM dbo.invoices WHERE amount > 4000"))
    assert main(["configs"]) == 0
    assert _last_entry(workdir)["rows"] == expected


def test_bad_rows_in_sql_server_fail_the_quality_gate(seeded, workdir, write_config):
    from runner import main
    seeded(bad_rows=4)
    write_config(_config())
    assert main(["configs"]) == 2
    entry = _last_entry(workdir)
    failures = {c["rule"]: c["failed_rows"] for c in entry["quality"] if not c["passed"]}
    assert failures == {"range": 4} and "curated" not in entry["outputs"]


def test_wrong_password_is_reported_without_leaking_it(seeded, workdir, write_config, monkeypatch):
    from runner import main
    seeded(bad_rows=0)
    from uuid import uuid4
    wrong_pw = uuid4().hex
    monkeypatch.setenv("WRONG_PW", wrong_pw)
    write_config(_config(password_env="WRONG_PW"))
    assert main(["configs"]) == 2
    entry = _last_entry(workdir)
    assert entry["status"] == "INGEST_FAILED"
    assert wrong_pw not in json.dumps(entry)
