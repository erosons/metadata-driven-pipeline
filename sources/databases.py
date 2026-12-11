"""`sqlserver` (SQL Server over ODBC) and `jdbc` (any database with a JDBC driver)."""
from typing import Literal, Optional

import pandas as pd
from pydantic import Field, model_validator

from .base import TABLE_PATTERN, Connector, EnvName, Strict, register, require, secret


class _QueryOrTable(Strict):
    query: Optional[str] = None
    table: Optional[str] = Field(None, pattern=TABLE_PATTERN)  # strict pattern: no injection

    @model_validator(mode="after")
    def exactly_one(self):
        if bool(self.query) == bool(self.table):
            raise ValueError("set exactly one of query or table")
        return self

    def sql(self) -> str:
        return self.query if self.query else f"SELECT * FROM {self.table}"

    def target(self) -> dict:
        return {"table": self.table} if self.table else {"query": self.query}


class SqlServerConfig(_QueryOrTable):
    type: Literal["sqlserver"]
    host: str
    port: int = Field(1433, ge=1, le=65535)
    database: str
    username: Optional[str] = None
    password_env: Optional[EnvName] = None
    trusted_connection: bool = False             # Windows / integrated auth
    driver: str = "ODBC Driver 18 for SQL Server"
    encrypt: bool = True
    trust_server_certificate: bool = False

    @model_validator(mode="after")
    def auth_mode(self):
        if self.trusted_connection and (self.username or self.password_env):
            raise ValueError("trusted_connection cannot be combined with username/password_env")
        if not self.trusted_connection and not (self.username and self.password_env):
            raise ValueError("set username and password_env, or trusted_connection: true")
        return self


def create_engine(url):
    """Module-level so tests can point it at SQLite."""
    sqlalchemy = require("sqlalchemy", "sqlalchemy pyodbc")
    return sqlalchemy.create_engine(url)


@register
class SqlServerConnector(Connector):
    type = "sqlserver"
    name = "SQL Server via ODBC"
    Config = SqlServerConfig

    def url(self):
        c = self.config
        sqlalchemy = require("sqlalchemy", "sqlalchemy pyodbc")
        query = {"driver": c.driver,
                 "Encrypt": "yes" if c.encrypt else "no",
                 "TrustServerCertificate": "yes" if c.trust_server_certificate else "no"}
        if c.trusted_connection:
            query["Trusted_Connection"] = "yes"
        return sqlalchemy.engine.URL.create(
            "mssql+pyodbc", username=c.username, password=secret(c.password_env),
            host=c.host, port=c.port, database=c.database, query=query)

    def read(self, schema: dict) -> pd.DataFrame:
        sqlalchemy = require("sqlalchemy", "sqlalchemy pyodbc")
        engine = create_engine(self.url())
        try:
            with engine.connect() as conn:
                return pd.read_sql(sqlalchemy.text(self.config.sql()), conn)
        finally:
            engine.dispose()

    def describe(self) -> dict:
        c = self.config
        return {"host": c.host, "database": c.database, **c.target()}


class JdbcConfig(_QueryOrTable):
    type: Literal["jdbc"]
    url: str = Field(pattern=r"^jdbc:")
    driver_class: str
    jar_paths: list[str] = Field(min_length=1)
    username: Optional[str] = None
    password_env: Optional[EnvName] = None


@register
class JdbcConnector(Connector):
    type = "jdbc"
    name = "JDBC database"
    Config = JdbcConfig

    def read(self, schema: dict) -> pd.DataFrame:
        c = self.config
        jaydebeapi = require("jaydebeapi", "jaydebeapi JPype1")
        creds = [c.username, secret(c.password_env) or ""] if c.username else None
        conn = jaydebeapi.connect(c.driver_class, c.url, creds, c.jar_paths)
        try:
            cur = conn.cursor()
            cur.execute(c.sql())
            columns = [d[0] for d in cur.description]
            return pd.DataFrame(cur.fetchall(), columns=columns)
        finally:
            conn.close()

    def describe(self) -> dict:
        # drop URL options after '?' or ';', which can carry tokens for some drivers
        url = self.config.url.split("?")[0].split(";")[0]
        return {"url": url, **self.config.target()}
