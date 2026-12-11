"""Strict model of a dataset config. Unknown keys, bad types and broken rules fail fast."""
import re
from typing import Annotated, Any, Literal, Optional, Union

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

Zone = Literal["raw", "clean", "curated"]
TYPE_PATTERN = re.compile(r"^(string|int|float|timestamp|decimal\(\d+,\s*\d+\))$")


class Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", populate_by_name=True)


class Generator(Strict):
    kind: Literal["sequence", "uniform", "choice", "recent_timestamp"] = "sequence"
    prefix: str = ""
    width: int = Field(6, ge=1)
    modulo: Optional[int] = Field(None, ge=1)
    min: Optional[float] = None
    max: Optional[float] = None
    values: Optional[list] = None
    days: int = Field(30, ge=1)

    @model_validator(mode="after")
    def check_kind_args(self):
        if self.kind == "uniform" and (self.min is None or self.max is None):
            raise ValueError("uniform generator needs min and max")
        if self.kind == "choice" and not self.values:
            raise ValueError("choice generator needs values")
        return self


class MockSource(Strict):
    type: Literal["mock"]
    rows: int = Field(100, ge=1)
    seed: int = 42
    bad_rows: int = Field(0, ge=0)
    generators: dict[str, Generator] = {}

    @model_validator(mode="after")
    def bad_rows_fit(self):
        if self.bad_rows > self.rows:
            raise ValueError("bad_rows cannot exceed rows")
        return self


# ---- sources --------------------------------------------------------------
# Credentials are NEVER written in a config. Fields ending in _env name the
# environment variable that holds the secret; unknown keys such as `password:`
# are rejected because every model forbids extra keys.

EnvName = Annotated[str, Field(pattern=r"^[A-Z_][A-Z0-9_]*$")]
TABLE_PATTERN = r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*){0,2}$"


class Pagination(Strict):
    next_url_field: str          # dot path to the next-page URL in each response, e.g. "links.next"
    max_pages: int = Field(100, ge=1)


class ApiSource(Strict):
    """REST API with optional API-key or bearer-token auth and pagination."""
    type: Literal["api"]
    url: str = Field(pattern=r"^https?://")
    record_path: Optional[str] = None          # dot path to the records list in the JSON
    params: dict[str, Any] = {}
    headers: dict[str, str] = {}
    api_key_env: Optional[EnvName] = None
    api_key_header: str = "X-API-Key"
    bearer_token_env: Optional[EnvName] = None
    pagination: Optional[Pagination] = None
    timeout_seconds: int = Field(30, ge=1)

    @model_validator(mode="after")
    def one_auth(self):
        if self.api_key_env and self.bearer_token_env:
            raise ValueError("use api_key_env or bearer_token_env, not both")
        return self


class OAuthSource(Strict):
    """REST API behind OAuth 2.0 client-credentials (machine-to-machine) auth."""
    type: Literal["oauth"]
    token_url: str = Field(pattern=r"^https://")
    client_id_env: EnvName
    client_secret_env: EnvName
    scope: Optional[str] = None
    audience: Optional[str] = None
    url: str = Field(pattern=r"^https?://")
    record_path: Optional[str] = None
    params: dict[str, Any] = {}
    pagination: Optional[Pagination] = None
    timeout_seconds: int = Field(30, ge=1)


class SasSource(Strict):
    """SAS dataset file (.sas7bdat or .xpt), local path or glob."""
    type: Literal["sas"]
    path: str
    format: Optional[Literal["sas7bdat", "xport"]] = None   # inferred from the extension
    encoding: str = "utf-8"


class _QueryOrTable(Strict):
    query: Optional[str] = None
    table: Optional[str] = Field(None, pattern=TABLE_PATTERN)

    @model_validator(mode="after")
    def exactly_one(self):
        if bool(self.query) == bool(self.table):
            raise ValueError("set exactly one of query or table")
        return self


class SqlServerSource(_QueryOrTable):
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


class JdbcSource(_QueryOrTable):
    """Any database with a JDBC driver (Oracle, Db2, Teradata, Snowflake, ...)."""
    type: Literal["jdbc"]
    url: str = Field(pattern=r"^jdbc:")
    driver_class: str
    jar_paths: list[str] = Field(min_length=1)
    username: Optional[str] = None
    password_env: Optional[EnvName] = None


class SftpSource(Strict):
    """Files on an SFTP server: CSV, Parquet, JSON or SAS."""
    type: Literal["sftp"]
    host: str
    port: int = Field(22, ge=1, le=65535)
    username: str
    password_env: Optional[EnvName] = None
    private_key_path: Optional[str] = None
    private_key_passphrase_env: Optional[EnvName] = None
    remote_path: str                              # file or glob, e.g. /outbound/orders_*.csv
    format: Literal["csv", "parquet", "json", "sas7bdat", "xport"]
    known_hosts_path: Optional[str] = None        # defaults to ~/.ssh/known_hosts
    strict_host_key_checking: bool = True

    @model_validator(mode="after")
    def one_auth(self):
        if bool(self.password_env) == bool(self.private_key_path):
            raise ValueError("set exactly one of password_env or private_key_path")
        return self


Source = Annotated[
    Union[MockSource, ApiSource, OAuthSource, SasSource, SqlServerSource, JdbcSource, SftpSource],
    Field(discriminator="type"),
]


class QualityRule(Strict):
    column: str
    rule: Literal["not_null", "unique", "range", "regex", "allowed_values"]
    min: Optional[float] = None
    max: Optional[float] = None
    pattern: Optional[str] = None
    values: Optional[list] = None

    @model_validator(mode="after")
    def check_rule_args(self):
        if self.rule == "range" and self.min is None and self.max is None:
            raise ValueError("range rule needs min and/or max")
        if self.rule == "regex":
            if not self.pattern:
                raise ValueError("regex rule needs pattern")
            re.compile(self.pattern)
        if self.rule == "allowed_values" and not self.values:
            raise ValueError("allowed_values rule needs values")
        return self


class Storage(Strict):
    format: Literal["parquet"] = "parquet"
    zones: list[Zone] = ["raw", "clean", "curated"]


class DatasetConfig(Strict):
    dataset: str = Field(pattern=r"^[a-z][a-z0-9_]*$")
    owner: Optional[str] = None
    source: Source
    schema_: dict[str, str] = Field(alias="schema", min_length=1)
    quality: list[QualityRule] = []
    storage: Storage = Storage()
    governance: dict[str, Any] = {}
    retention: dict[Zone, Annotated[str, Field(pattern=r"^\d+d$")]] = {}

    @field_validator("schema_")
    @classmethod
    def check_types(cls, schema):
        bad = {c: t for c, t in schema.items() if not TYPE_PATTERN.match(str(t))}
        if bad:
            raise ValueError(f"unsupported types {bad}; use string, int, float, timestamp or decimal(p,s)")
        return schema

    @model_validator(mode="after")
    def columns_exist(self):
        cols = set(self.schema_)
        missing = sorted({r.column for r in self.quality} - cols)
        if missing:
            raise ValueError(f"quality rules reference columns not in schema: {missing}")
        if isinstance(self.source, MockSource):
            extra = sorted(set(self.source.generators) - cols)
            if extra:
                raise ValueError(f"generators reference columns not in schema: {extra}")
        return self


SOURCE_TYPES = ("mock", "api", "oauth", "sas", "sqlserver", "jdbc", "sftp")


def format_errors(exc) -> list[str]:
    """Turn a pydantic ValidationError into short 'path: message' lines."""
    lines = []
    for e in exc.errors():
        loc = ".".join(str(p) for p in e["loc"] if p not in SOURCE_TYPES) or "(config)"
        lines.append(f"{loc}: {e['msg'].removeprefix('Value error, ')}")
    return lines
