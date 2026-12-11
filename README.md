# Metadata-Driven Data Pipeline

![CI](https://github.com/erosons/metadata-driven-pipeline/actions/workflows/ci.yml/badge.svg)

One generic runner. One YAML file per dataset. Schema, data quality, governance, lineage and retention are declared in config instead of hard-coded.

![High-level design](docs/hld.png)

Companion code for the article *Metadata-Driven Data Pipelines: A Portable, YAML-Powered Pattern*.

## What is implemented

| Capability | Where |
| --- | --- |
| Local simulators: a REST API and a SQL Server (Docker) with seed data | `simulators/` |
| Strict config validation (unknown keys, bad types, broken rules, rules on missing columns) | `config_model.py`, `python runner.py --validate configs/` |
| Source-agnostic runner: connectors are found by the config's `source.type` and discovered automatically | `sources/base.py`, `sources/__init__.py` |
| Seven source connectors: mock, REST `api`, `oauth` (client credentials), `sas`, `sqlserver`, `jdbc`, `sftp` | `sources/` |
| Credentials only from environment variables; plaintext secrets in a config are rejected | `config_model.py`, `sources/base.py` |
| Raw → clean → curated zones (Parquet) | `runner.py` → `write` |
| Schema enforcement and type casting; uncastable values and missing columns are reported, never silently nulled | `runner.py` → `enforce_schema` |
| Quality gate: built-in `row_count`, `column_present`, `type_cast` checks plus configured `not_null`, `unique`, `range`, `regex`, `allowed_values` rules | `runner.py` → `run_quality_checks` |
| Curated written only when every check passes | `runner.py` → `run` |
| Lineage record per run with a non-secret description of the source, including failures (`SUCCESS`, `QUALITY_FAILED`, `INGEST_FAILED`) | `lineage/lineage_log.jsonl` |
| Retention per zone; the newest file in a zone is never deleted | `runner.py` → `apply_retention` |
| Tests (66, plus 4 against a real SQL Server in CI) and CI: validate configs, run tests, smoke-run the pipeline | `tests/`, `.github/workflows/ci.yml` |

**Planned, not in this repo yet:** a Spark/Databricks runner (Delta Lake, Lakeflow Declarative Pipelines expectations, Unity Catalog tags and lineage, Asset Bundles deployment).

## Project layout

```text
metadata-driven-pipeline/
├── configs/
│   ├── _defaults.yaml         # storage + retention every dataset inherits
│   └── customer_orders.yaml   # one file per dataset
├── config_model.py            # strict pydantic model of a config
├── runner.py                  # the generic runner
├── sources/                   # connectors, discovered automatically
│   ├── base.py                #   Connector contract + registry
│   ├── mock.py                #   mock
│   ├── rest.py                #   api, oauth
│   ├── files.py               #   sas, sftp
│   └── databases.py           #   sqlserver, jdbc
├── examples/configs/          # one example config per source type
├── samples/clinical_visits.xpt  # SAS sample used by the sas example
├── simulators/                # local REST API + SQL Server (Docker) for trying connectors
├── tests/                     # pytest suite
├── docs/hld.png               # high-level design
├── .github/workflows/ci.yml   # validate + test + smoke run
├── requirements.txt
├── requirements-connectors.txt  # optional drivers (pyodbc, paramiko, jaydebeapi)
└── requirements-dev.txt
```

`data/` and `lineage/` are created on the first run.

## Quick start

```bash
git clone https://github.com/erosons/metadata-driven-pipeline.git
cd metadata-driven-pipeline
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

python runner.py configs/customer_orders.yaml   # one dataset
python runner.py configs/                       # every dataset in the folder
python runner.py --validate configs/            # check configs only
```

Expected output (run IDs differ):

```text
[OK]      customer_orders.yaml         source: mock (Mock generator)

1/1 configs valid

[SUCCESS] customer_orders  run=dd0c2bc9  rows=500
   source          mock           rows=500, seed=42
   row_count       (table)        PASS
   type_cast       (all)          PASS
   not_null        order_id       PASS
   unique          order_id       PASS
   range           amount         PASS
   regex           customer_id    PASS
   allowed_values  status         PASS
   wrote: raw, clean, curated
```

Exit codes: `0` all datasets succeeded, `1` a config is invalid (nothing runs), `2` at least one dataset failed quality or ingestion.

## Supported sources

| `type` | Reads from | Auth (always via env vars) | Extra install | Example |
| --- | --- | --- | --- | --- |
| `mock` | Seeded generator | none | none | `configs/customer_orders.yaml` |
| `api` | REST/JSON, optional pagination | none, `api_key_env`, or `bearer_token_env` | none | `examples/configs/api_weather_alerts.yaml`, `api_keyed_orders.yaml` |
| `oauth` | REST/JSON behind OAuth 2.0 client credentials | `client_id_env`, `client_secret_env` | none | `examples/configs/oauth_crm_accounts.yaml` |
| `sas` | `.sas7bdat` or `.xpt` files (path or glob) | none | none | `examples/configs/sas_clinical_visits.yaml` |
| `sqlserver` | SQL Server table or query via ODBC | `username` + `password_env`, or `trusted_connection` | `sqlalchemy pyodbc` + ODBC Driver 18 | `examples/configs/sqlserver_invoices.yaml` |
| `jdbc` | Any JDBC database (Oracle, Db2, Teradata, ...) | `username` + `password_env` | `jaydebeapi JPype1` + Java + driver jar | `examples/configs/jdbc_oracle_shipments.yaml` |
| `sftp` | CSV, Parquet, JSON or SAS files on SFTP (glob) | `password_env` or `private_key_path` | `paramiko` | `examples/configs/sftp_bank_statements.yaml` |

Try a real connector with no setup:

```bash
python runner.py examples/configs/sas_clinical_visits.yaml
```

Security defaults:

- A config holds only the *name* of an environment variable (`password_env: ERP_DB_PASSWORD`). Writing `password:` in a config fails validation.
- SQL Server connections are encrypted and verify the server certificate unless you opt out.
- SFTP refuses hosts that are not in `known_hosts` unless `strict_host_key_checking: false`.
- `table:` names are checked against a strict pattern; use `query:` for anything more complex.
- The lineage log records where data came from (host, database, table, URL, path), never credentials.

## Worked examples: REST API and SQL Server

Both examples run against local simulators in `simulators/`, so you can see the real connectors work without access to a partner API or a company database. The output below is from actual runs: the API example locally, the SQL Server example in this repo's CI against a SQL Server 2022 container.

### REST API (API key + pagination)

`simulators/mock_api.py` is a small local API built on the Python standard library. It serves 250 orders over three pages and rejects requests without the right `X-API-Key` header.

**1. Start the simulator** (in its own terminal):

```bash
python simulators/mock_api.py
# Mock orders API on http://127.0.0.1:8765/v2/orders  (X-API-Key: demo-key-123, 250 orders, 0 bad rows)
```

**2. Look at the config** — `examples/configs/local_api_orders.yaml`:

```yaml
source:
  type: api
  url: http://127.0.0.1:8765/v2/orders
  params: {page: 1, page_size: 100}
  api_key_env: LOCAL_API_KEY          # name of the env var, never the key itself
  api_key_header: X-API-Key
  record_path: data                   # records live under "data" in each response
  pagination:
    next_url_field: links.next        # follow this URL until it is null
    max_pages: 50

schema:
  order_id: string
  customer.id: string                 # nested JSON is flattened with dots
  customer.region: string
  amount: decimal(12,2)
  status: string
  created_at: timestamp
```

**3. Run it:**

```bash
export LOCAL_API_KEY=demo-key-123
python runner.py examples/configs/local_api_orders.yaml
```

```text
[OK]      local_api_orders.yaml        source: api (REST API)

1/1 configs valid

[SUCCESS] local_api_orders  run=925cc3e4  rows=250
   source          api              url=http://127.0.0.1:8765/v2/orders, auth=api_key
   row_count       (table)          PASS
   type_cast       (all)            PASS
   not_null        order_id         PASS
   unique          order_id         PASS
   range           amount           PASS
   allowed_values  customer.region  PASS
   allowed_values  status           PASS
   wrote: raw, clean, curated
```

All three pages were fetched and merged into 250 rows.

**4. Try the failure cases:**

| What you do | What happens |
| --- | --- |
| Don't set `LOCAL_API_KEY` | `INGEST_FAILED` — `environment variable LOCAL_API_KEY is not set` |
| `export LOCAL_API_KEY=wrong` | `INGEST_FAILED` — `GET http://127.0.0.1:8765/v2/orders returned HTTP 401` |
| Restart with `python simulators/mock_api.py --bad-rows 4` | `QUALITY_FAILED` — `range amount FAIL (2 rows)` and `type_cast (all) FAIL (2 rows)` for a `"not-a-date"` timestamp; nothing reaches curated |

`tests/test_api_simulator.py` runs all of this automatically over real HTTP.

### SQL Server

`simulators/docker-compose.yml` starts SQL Server 2022 in Docker, and `simulators/seed_sqlserver.py` creates a `DemoERP` database with 300 invoices.

**1. Install the driver** (once): `pip install sqlalchemy pyodbc`, plus [Microsoft ODBC Driver 18 for SQL Server](https://learn.microsoft.com/sql/connect/odbc/download-odbc-driver-for-sql-server) for your OS.

**2. Start and seed SQL Server:**

```bash
export MSSQL_SA_PASSWORD="$(openssl rand -hex 24)Aa1!"
docker compose -f simulators/docker-compose.yml up -d
python simulators/seed_sqlserver.py
# Seeded DemoERP.dbo.invoices with 300 rows (0 with negative amounts).
```

**3. Look at the config** — `examples/configs/local_sqlserver_invoices.yaml`:

```yaml
source:
  type: sqlserver
  host: localhost
  database: DemoERP
  username: sa                      # demo only; use a least-privilege login in real systems
  password_env: MSSQL_SA_PASSWORD
  table: dbo.invoices               # or: query: SELECT ... WHERE ...
  trust_server_certificate: true    # the local container has a self-signed certificate

schema:
  invoice_id: string
  customer_id: string
  amount: decimal(14,2)
  status: string
  issued_at: timestamp
```

**4. Run it:**

```bash
python runner.py examples/configs/local_sqlserver_invoices.yaml
```

```text
[OK]      local_sqlserver_invoices.yaml source: sqlserver (SQL Server via ODBC)

1/1 configs valid

[SUCCESS] local_sqlserver_invoices  run=10531079  rows=300
   source          sqlserver      host=localhost, database=DemoERP, table=dbo.invoices
   row_count       (table)        PASS
   type_cast       (all)          PASS
   not_null        invoice_id     PASS
   unique          invoice_id     PASS
   range           amount         PASS
   allowed_values  status         PASS
   regex           customer_id    PASS
   wrote: raw, clean, curated
```

**5. Try the variations:**

- **Push the filter to SQL Server:** replace `table:` with `query: SELECT * FROM dbo.invoices WHERE amount > 4000`. Only matching rows leave the database.
- **Bad data:** `python simulators/seed_sqlserver.py --bad-rows 4`, then run again. The `range` rule fails on 4 rows and nothing reaches curated.
- **Wrong password:** the run is logged as `INGEST_FAILED`, and the password never appears in the output or the lineage log.

`tests/test_sqlserver_integration.py` covers all four cases. It is skipped by default; run it with `SQLSERVER_INTEGRATION=1 pytest tests/test_sqlserver_integration.py` while the container is up. CI runs it on every push against a SQL Server service container.

Stop and delete the container with `docker compose -f simulators/docker-compose.yml down`.

## How the runner stays source-agnostic

`runner.py` never imports a connector and never branches on the source type (a test enforces this). It makes one call:

```python
connector = get_connector(cfg["source"])   # looks up the class registered under source.type
raw = connector.read(schema)               # every connector returns a pandas DataFrame
```

Every connector follows the same contract, defined in `sources/base.py`:

| Member | Purpose |
| --- | --- |
| `type` | The identifier the runner looks for in `source.type` |
| `name` | Human-readable label shown in run output and lineage |
| `Config` | Strict pydantic model of the connector's own settings |
| `read(schema)` | Returns the batch as a DataFrame |
| `describe()` | Non-secret details (host, table, URL, path) for output and lineage |

The runner reports which connector it used, both on screen and in the lineage record:

```text
[OK]      sas_clinical_visits.yaml     source: sas (SAS dataset)
...
[SUCCESS] clinical_visits  run=70f89f31  rows=240
   source          sas            path=samples/clinical_visits.xpt
```

```json
"source": {"type": "sas", "connector": "SAS dataset", "path": "samples/clinical_visits.xpt"}
```

### Adding a source type

Create one file in `sources/`. It is discovered automatically; the runner and `config_model.py` do not change.

```python
# sources/snowflake.py  (illustrative example, not included in the repo)
from typing import Literal
import pandas as pd
from .base import Connector, EnvName, Strict, register, require, secret

class SnowflakeConfig(Strict):
    type: Literal["snowflake"]
    account: str
    user: str
    password_env: EnvName
    query: str

@register
class SnowflakeConnector(Connector):
    type = "snowflake"
    name = "Snowflake"
    Config = SnowflakeConfig

    def read(self, schema: dict) -> pd.DataFrame:
        sf = require("snowflake.connector", "snowflake-connector-python")
        c = self.config
        with sf.connect(account=c.account, user=c.user, password=secret(c.password_env)) as conn:
            return pd.read_sql(c.query, conn)

    def describe(self) -> dict:
        return {"account": self.config.account}
```

Connectors shipped as separate pip packages can register through the `metadata_pipeline.sources` entry-point group instead.

## End-to-end walkthrough

### 1. Simulate a bad batch

In `configs/customer_orders.yaml`, set `bad_rows: 6` and run again. The mock source blanks three order IDs and makes three amounts negative:

```text
[QUALITY_FAILED] customer_orders  run=e17393a1  rows=500
   source          mock           rows=500, seed=42
   row_count       (table)        PASS
   type_cast       (all)          PASS
   not_null        order_id       FAIL (3 rows)
   unique          order_id       PASS
   range           amount         FAIL (3 rows)
   regex           customer_id    PASS
   allowed_values  status         PASS
   wrote: raw, clean
```

The batch lands in raw and clean for debugging but never reaches curated. Set `bad_rows` back to `0` when done.

### 2. Onboard a second dataset with zero code

Create `configs/products.yaml`:

```yaml
dataset: products
owner: merchandising-team

source:
  type: mock
  rows: 50
  generators:
    sku:      {kind: sequence, prefix: "SKU-", width: 4}
    category: {kind: choice, values: [electronics, home, apparel]}
    price:    {kind: uniform, min: 2, max: 900}

schema:
  sku: string
  category: string
  price: decimal(10,2)

quality:
  - {column: sku, rule: not_null}
  - {column: sku, rule: unique}
  - {column: price, rule: range, min: 0, max: 1000}

governance:
  classification: Internal
  domain: merchandising

retention:
  raw: 3d
```

Then run `python runner.py configs/`. Both datasets are processed; the runner was never touched.

### 3. Watch retention work

```bash
# Linux
touch -d "10 days ago" data/raw/customer_orders/<oldest-file>.parquet
# macOS
touch -t 202611300000 data/raw/customer_orders/<oldest-file>.parquet

python runner.py configs/
tail -n 2 lineage/lineage_log.jsonl
```

The expired file is deleted and listed under `retention_removed`.

### 4. Catch a broken config before it runs

Change `rule: not_null` to `rule: notnull` and `decimal(10,2)` to `decimal(10)` in `products.yaml`:

```text
[OK]      customer_orders.yaml         source: mock (Mock generator)
[INVALID] products.yaml
   schema: unsupported types {'price': 'decimal(10)'}; use string, int, float, timestamp or decimal(p,s)
   quality.0.rule: Input should be 'not_null', 'unique', 'range', 'regex' or 'allowed_values'

1/2 configs valid
Fix the invalid configs above before running.
```

Nothing runs for any dataset until every config is valid. The same check runs in CI on every pull request.

### 5. Point it at a real API

Save as `configs/users.yaml`:

```yaml
dataset: users
source:
  type: api
  url: https://jsonplaceholder.typicode.com/users
schema:
  id: int
  name: string
  email: string
quality:
  - {column: id, rule: unique}
  - {column: email, rule: regex, pattern: "^[^@\\s]+@[^@\\s]+\\.[a-z]+$"}
```

Use `record_path` in the source block if the records sit under a key in the JSON response. If the API is down, the run is logged as `INGEST_FAILED` and the other datasets still run. See *Supported sources* above for API keys, OAuth, pagination and the database and file connectors.

## Tests

```bash
pip install -r requirements-dev.txt
pytest -q
```

Connector tests use small fakes for the network services and SQLite for the SQL path, so they need no servers, drivers or credentials.

## Config reference

| Key | Purpose |
| --- | --- |
| `dataset` | Lowercase name used for folders and lineage (required) |
| `owner` | Optional owning team |
| `source` | One of the seven source types above; see `examples/configs/` for every option (required) |
| `schema` | Column → type: `string`, `int`, `float`, `decimal(p,s)`, `timestamp` (required) |
| `quality` | Rules: `not_null`, `unique`, `range` (`min`/`max`), `regex` (`pattern`), `allowed_values` (`values`) |
| `storage` | `format: parquet`, `zones` (defaults to raw, clean, curated) |
| `governance` | Free-form tags recorded in every lineage entry |
| `retention` | Days to keep files per zone, e.g. `raw: 7d` |

Mock generators: `sequence` (`prefix`, `width`, `modulo`), `uniform` (`min`, `max`), `choice` (`values`), `recent_timestamp` (`days`).
