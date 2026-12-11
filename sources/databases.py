"""Database sources: SQL Server via ODBC (`sqlserver`) and any JDBC database (`jdbc`)."""
import pandas as pd

from .base import require, secret


def _sql(source: dict) -> str:
    # table names are validated against a strict pattern in config_model.py
    return source["query"] if source.get("query") else f"SELECT * FROM {source['table']}"


def sqlserver_url(source: dict):
    sqlalchemy = require("sqlalchemy", "sqlalchemy pyodbc")
    query = {"driver": source.get("driver", "ODBC Driver 18 for SQL Server"),
             "Encrypt": "yes" if source.get("encrypt", True) else "no",
             "TrustServerCertificate": "yes" if source.get("trust_server_certificate") else "no"}
    if source.get("trusted_connection"):
        query["Trusted_Connection"] = "yes"
    return sqlalchemy.engine.URL.create(
        "mssql+pyodbc", username=source.get("username"),
        password=secret(source.get("password_env")),
        host=source["host"], port=source.get("port", 1433),
        database=source["database"], query=query)


def create_engine(url):
    sqlalchemy = require("sqlalchemy", "sqlalchemy pyodbc")
    return sqlalchemy.create_engine(url)


def read_sqlserver(source: dict, schema: dict) -> pd.DataFrame:
    sqlalchemy = require("sqlalchemy", "sqlalchemy pyodbc")
    engine = create_engine(sqlserver_url(source))
    try:
        with engine.connect() as conn:
            return pd.read_sql(sqlalchemy.text(_sql(source)), conn)
    finally:
        engine.dispose()


def read_jdbc(source: dict, schema: dict) -> pd.DataFrame:
    jaydebeapi = require("jaydebeapi", "jaydebeapi JPype1")
    creds = None
    if source.get("username"):
        creds = [source["username"], secret(source.get("password_env")) or ""]
    conn = jaydebeapi.connect(source["driver_class"], source["url"], creds, source["jar_paths"])
    try:
        cur = conn.cursor()
        cur.execute(_sql(source))
        columns = [d[0] for d in cur.description]
        return pd.DataFrame(cur.fetchall(), columns=columns)
    finally:
        conn.close()


def describe(source: dict) -> dict:
    target = {"table": source["table"]} if source.get("table") else {"query": source["query"]}
    if source["type"] == "sqlserver":
        return {"host": source["host"], "database": source["database"], **target}
    return {"url": source["url"].split("?")[0], **target}  # drop URL options, which may hold tokens
