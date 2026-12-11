"""Connector tests. Network services are replaced by small fakes so CI needs no servers,
drivers or credentials; SQL runs for real against SQLite through the same SQLAlchemy path."""
import json
import shutil
import sqlite3
import sys
import types
from pathlib import Path

import pandas as pd
import pytest

from runner import ConfigError, load_config, main
from sources import SourceError, databases, describe_source, read_source

REPO = Path(__file__).resolve().parent.parent
SAS_SAMPLE = REPO / "samples" / "clinical_visits.xpt"


# ---------------------------------------------------------------- fakes
class FakeResponse:
    def __init__(self, body, status=200):
        self.body, self.status_code = body, status

    def json(self):
        return self.body


def fake_requests(routes: dict, calls: list):
    """A stand-in `requests` module. routes: {(method, url): FakeResponse}."""
    class Session:
        def __init__(self):
            self.headers = {}

        def get(self, url, params=None, timeout=None):
            calls.append(("GET", url, dict(self.headers), params))
            return routes[("GET", url)]

        def post(self, url, data=None, timeout=None):
            calls.append(("POST", url, dict(self.headers), data))
            return routes[("POST", url)]
    return types.SimpleNamespace(Session=Session)


# ---------------------------------------------------------------- SAS
def test_sas_reads_transport_file():
    df = read_source({"type": "sas", "path": str(SAS_SAMPLE)}, {})
    assert len(df) == 240 and list(df.columns)[:2] == ["VISITID", "SUBJID"]


def test_sas_glob_concatenates_files(tmp_path):
    for i in (1, 2):
        shutil.copy(SAS_SAMPLE, tmp_path / f"visits_{i}.xpt")
    df = read_source({"type": "sas", "path": str(tmp_path / "visits_*.xpt")}, {})
    assert len(df) == 480


def test_sas_missing_files_raise_clear_error(tmp_path):
    with pytest.raises(SourceError, match="no SAS files match"):
        read_source({"type": "sas", "path": str(tmp_path / "*.sas7bdat")}, {})


# ---------------------------------------------------------------- REST API
def test_api_key_comes_from_env_and_pages_are_followed(monkeypatch):
    calls = []
    routes = {
        ("GET", "https://x.test/orders"): FakeResponse({"data": [{"id": 1}], "links": {"next": "https://x.test/orders?p=2"}}),
        ("GET", "https://x.test/orders?p=2"): FakeResponse({"data": [{"id": 2}], "links": {"next": None}}),
    }
    monkeypatch.setitem(sys.modules, "requests", fake_requests(routes, calls))
    monkeypatch.setenv("ORDERS_KEY", "k-123")
    df = read_source({"type": "api", "url": "https://x.test/orders", "params": {"since": "2026"},
                      "api_key_env": "ORDERS_KEY", "api_key_header": "X-API-Key",
                      "record_path": "data", "pagination": {"next_url_field": "links.next", "max_pages": 10}}, {})
    assert df["id"].tolist() == [1, 2]
    assert calls[0][2]["X-API-Key"] == "k-123" and calls[0][3] == {"since": "2026"}
    assert calls[1][3] == {}  # next-page URL carries its own query string


def test_api_http_error_and_missing_env(monkeypatch):
    routes = {("GET", "https://x.test/a"): FakeResponse({}, status=503)}
    monkeypatch.setitem(sys.modules, "requests", fake_requests(routes, []))
    with pytest.raises(SourceError, match="HTTP 503"):
        read_source({"type": "api", "url": "https://x.test/a"}, {})
    monkeypatch.delenv("NOPE", raising=False)
    with pytest.raises(SourceError, match="NOPE is not set"):
        read_source({"type": "api", "url": "https://x.test/a", "bearer_token_env": "NOPE"}, {})


# ---------------------------------------------------------------- OAuth
def test_oauth_client_credentials_flow(monkeypatch):
    calls = []
    routes = {
        ("POST", "https://idp.test/token"): FakeResponse({"access_token": "tok-9", "expires_in": 3600}),
        ("GET", "https://api.test/accounts"): FakeResponse({"records": [{"account_id": "A1"}, {"account_id": "A2"}]}),
    }
    monkeypatch.setitem(sys.modules, "requests", fake_requests(routes, calls))
    monkeypatch.setenv("CID", "client-1")
    monkeypatch.setenv("CSECRET", "s3cret")
    df = read_source({"type": "oauth", "token_url": "https://idp.test/token", "client_id_env": "CID",
                      "client_secret_env": "CSECRET", "scope": "accounts.read",
                      "url": "https://api.test/accounts", "record_path": "records"}, {})
    assert df["account_id"].tolist() == ["A1", "A2"]
    token_call, api_call = calls
    assert token_call[3] == {"grant_type": "client_credentials", "client_id": "client-1",
                             "client_secret": "s3cret", "scope": "accounts.read"}
    assert api_call[2]["Authorization"] == "Bearer tok-9"


def test_oauth_without_token_fails(monkeypatch):
    routes = {("POST", "https://idp.test/token"): FakeResponse({"error": "invalid_client"})}
    monkeypatch.setitem(sys.modules, "requests", fake_requests(routes, []))
    monkeypatch.setenv("CID", "x")
    monkeypatch.setenv("CSECRET", "y")
    with pytest.raises(SourceError, match="no access_token"):
        read_source({"type": "oauth", "token_url": "https://idp.test/token", "client_id_env": "CID",
                     "client_secret_env": "CSECRET", "url": "https://api.test/a"}, {})


# ---------------------------------------------------------------- SQL Server
SQLSERVER = {"type": "sqlserver", "host": "db.test", "database": "ERP", "username": "svc",
             "password_env": "ERP_PW", "table": "invoices"}


def test_sqlserver_url_is_encrypted_and_hides_password(monkeypatch):
    monkeypatch.setenv("ERP_PW", "p@ss")
    url = databases.SqlServerConnector.from_source(SQLSERVER).url()
    assert url.drivername == "mssql+pyodbc" and url.port == 1433
    assert url.query["Encrypt"] == "yes" and url.query["TrustServerCertificate"] == "no"
    assert "p@ss" not in str(url)  # SQLAlchemy masks the password when printed


def test_sqlserver_query_runs_through_sqlalchemy(monkeypatch, tmp_path):
    import sqlalchemy
    db = tmp_path / "erp.db"
    with sqlite3.connect(db) as conn:
        conn.execute("CREATE TABLE invoices (invoice_id TEXT, amount REAL)")
        conn.executemany("INSERT INTO invoices VALUES (?, ?)", [("I1", 10.5), ("I2", 20.0)])
    monkeypatch.setenv("ERP_PW", "p@ss")
    monkeypatch.setattr(databases, "create_engine", lambda url: sqlalchemy.create_engine(f"sqlite:///{db}"))
    df = read_source(SQLSERVER, {})
    assert df["invoice_id"].tolist() == ["I1", "I2"]
    df = read_source({**SQLSERVER, "table": None, "query": "SELECT * FROM invoices WHERE amount > 15"}, {})
    assert df["invoice_id"].tolist() == ["I2"]


# ---------------------------------------------------------------- JDBC
def test_jdbc_reads_through_dbapi(monkeypatch, tmp_path):
    db = tmp_path / "wms.db"
    with sqlite3.connect(db) as conn:
        conn.execute("CREATE TABLE shipments (SHIPMENT_ID TEXT, WEIGHT_KG REAL)")
        conn.execute("INSERT INTO shipments VALUES ('SH1', 12.5)")
    seen = {}

    def connect(driver_class, url, creds, jars):
        seen.update(driver_class=driver_class, url=url, creds=creds, jars=jars)
        return sqlite3.connect(db)
    monkeypatch.setitem(sys.modules, "jaydebeapi", types.SimpleNamespace(connect=connect))
    monkeypatch.setenv("WMS_PW", "pw")
    df = read_source({"type": "jdbc", "url": "jdbc:oracle:thin:@//h:1521/S", "driver_class": "oracle.jdbc.OracleDriver",
                      "jar_paths": ["drivers/ojdbc11.jar"], "username": "svc", "password_env": "WMS_PW",
                      "table": "shipments"}, {})
    assert df.to_dict("records") == [{"SHIPMENT_ID": "SH1", "WEIGHT_KG": 12.5}]
    assert seen["creds"] == ["svc", "pw"] and seen["jars"] == ["drivers/ojdbc11.jar"]


def test_missing_driver_gives_install_hint(monkeypatch):
    monkeypatch.setitem(sys.modules, "jaydebeapi", None)  # makes the import fail
    with pytest.raises(SourceError, match="pip install jaydebeapi JPype1"):
        read_source({"type": "jdbc", "url": "jdbc:x", "driver_class": "X", "jar_paths": ["x.jar"],
                     "table": "t"}, {})


# ---------------------------------------------------------------- SFTP
def fake_paramiko(remote_dir: Path, record: dict):
    class Policy:
        pass

    class RejectPolicy(Policy):
        pass

    class WarningPolicy(Policy):
        pass

    class SFTP:
        def listdir(self, path):
            record["listdir"] = path
            return [p.name for p in remote_dir.iterdir()]

        def get(self, remote, local):
            shutil.copy(remote_dir / Path(remote).name, local)

    class SSHClient:
        def load_host_keys(self, path):
            record["known_hosts"] = path

        def set_missing_host_key_policy(self, policy):
            record["policy"] = type(policy).__name__

        def connect(self, **kwargs):
            record["connect"] = kwargs

        def open_sftp(self):
            return SFTP()

        def close(self):
            record["closed"] = True
    return types.SimpleNamespace(SSHClient=SSHClient, RejectPolicy=RejectPolicy, WarningPolicy=WarningPolicy)


def test_sftp_downloads_matching_files_with_strict_host_keys(monkeypatch, tmp_path):
    remote = tmp_path / "outbound"
    remote.mkdir()
    pd.DataFrame({"statement_id": ["A", "B"]}).to_csv(remote / "statements_1.csv", index=False)
    pd.DataFrame({"statement_id": ["C"]}).to_csv(remote / "statements_2.csv", index=False)
    (remote / "readme.txt").write_text("ignore me")
    record = {}
    monkeypatch.setitem(sys.modules, "paramiko", fake_paramiko(remote, record))
    monkeypatch.setenv("SFTP_PW", "pw")
    df = read_source({"type": "sftp", "host": "sftp.test", "username": "u", "password_env": "SFTP_PW",
                      "remote_path": "/outbound/statements_*.csv", "format": "csv"}, {})
    assert df["statement_id"].tolist() == ["A", "B", "C"]
    assert record["policy"] == "RejectPolicy"          # unknown hosts are refused by default
    assert record["connect"]["password"] == "pw" and record["connect"]["look_for_keys"] is False
    assert record["closed"] is True


def test_sftp_no_matching_files(monkeypatch, tmp_path):
    record = {}
    monkeypatch.setitem(sys.modules, "paramiko", fake_paramiko(tmp_path, record))
    monkeypatch.setenv("SFTP_PW", "pw")
    with pytest.raises(SourceError, match="no files match"):
        read_source({"type": "sftp", "host": "h", "username": "u", "password_env": "SFTP_PW",
                     "remote_path": "/in/*.parquet", "format": "parquet"}, {})
    assert record["closed"] is True                    # connection closed even on failure


# ---------------------------------------------------------------- config rules for sources
BASE = {"dataset": "d", "schema": {"id": "string"}}


@pytest.mark.parametrize("source, message", [
    ({"type": "sqlserver", "host": "h", "database": "d", "username": "u", "password": "plain", "table": "t"},
     "password: Extra inputs are not permitted"),
    ({"type": "sqlserver", "host": "h", "database": "d", "username": "u", "password_env": "P",
      "table": "t", "query": "SELECT 1"}, "exactly one of query or table"),
    ({"type": "sqlserver", "host": "h", "database": "d", "table": "t"}, "username and password_env"),
    ({"type": "sqlserver", "host": "h", "database": "d", "username": "u", "password_env": "P",
      "table": "orders; DROP TABLE x"}, "table"),
    ({"type": "jdbc", "url": "postgresql://h/db", "driver_class": "X", "jar_paths": ["a.jar"], "table": "t"}, "url"),
    ({"type": "sftp", "host": "h", "username": "u", "password_env": "P", "private_key_path": "k",
      "remote_path": "/a", "format": "csv"}, "exactly one of password_env or private_key_path"),
    ({"type": "oauth", "token_url": "http://idp/token", "client_id_env": "A", "client_secret_env": "B",
      "url": "https://x"}, "token_url"),
    ({"type": "api", "url": "https://x", "api_key_env": "lowercase_name"}, "api_key_env"),
])
def test_unsafe_or_ambiguous_source_configs_are_rejected(write_config, source, message):
    with pytest.raises(ConfigError, match=message.replace("(", r"\(")):
        load_config(write_config({**BASE, "source": source}))


def test_every_example_config_is_valid():
    from sources import REGISTRY
    paths = sorted((REPO / "examples" / "configs").glob("*.yaml"))
    covered = {load_config(path)["source"]["type"] for path in paths}
    assert covered >= set(REGISTRY) - {"mock"}   # every real connector has an example


def test_seven_connectors_are_discovered():
    from sources import REGISTRY
    assert set(REGISTRY) == {"mock", "api", "oauth", "sas", "sqlserver", "jdbc", "sftp"}


# ---------------------------------------------------------------- end to end
def test_sas_dataset_runs_end_to_end(workdir, write_config):
    write_config({"dataset": "visits", "source": {"type": "sas", "path": str(SAS_SAMPLE)},
                  "schema": {"VISITID": "string", "VISITDT": "timestamp", "SYSBP": "int"},
                  "quality": [{"column": "VISITID", "rule": "unique"}]})
    assert main(["configs"]) == 0
    entry = json.loads((workdir / "lineage" / "lineage_log.jsonl").read_text())
    assert entry["status"] == "SUCCESS" and entry["rows"] == 240
    assert entry["source"] == {"type": "sas", "connector": "SAS dataset", "path": str(SAS_SAMPLE)}


def test_missing_secret_is_logged_without_leaking_anything(workdir, write_config, monkeypatch):
    monkeypatch.delenv("ERP_PW", raising=False)
    write_config({"dataset": "inv", "source": SQLSERVER, "schema": {"invoice_id": "string"}})
    assert main(["configs"]) == 2
    entry = json.loads((workdir / "lineage" / "lineage_log.jsonl").read_text())
    assert entry["status"] == "INGEST_FAILED"
    assert entry["error"] == "SourceError: environment variable ERP_PW is not set"
    assert entry["source"] == {"type": "sqlserver", "connector": "SQL Server via ODBC",
                               "host": "db.test", "database": "ERP", "table": "invoices"}


def test_lineage_never_contains_secret_values(workdir, write_config, monkeypatch, tmp_path):
    import sqlalchemy
    db = tmp_path / "erp.db"
    with sqlite3.connect(db) as conn:
        conn.execute("CREATE TABLE invoices (invoice_id TEXT)")
        conn.execute("INSERT INTO invoices VALUES ('I1')")
    monkeypatch.setenv("ERP_PW", "super-secret-value")
    monkeypatch.setattr(databases, "create_engine", lambda url: sqlalchemy.create_engine(f"sqlite:///{db}"))
    write_config({"dataset": "inv", "source": SQLSERVER, "schema": {"invoice_id": "string"}})
    assert main(["configs"]) == 0
    assert "super-secret-value" not in (workdir / "lineage" / "lineage_log.jsonl").read_text()
    assert describe_source(SQLSERVER)["type"] == "sqlserver"
