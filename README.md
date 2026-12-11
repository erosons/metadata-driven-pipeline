# Metadata-Driven Data Pipeline

One generic runner. One YAML file per dataset. Schema, data quality, governance, lineage and retention are all declared in config instead of hard-coded.

![High-level design](docs/hld.png)

Companion code for the article *Metadata-Driven Data Pipelines: A Portable, YAML-Powered Pattern*.

## What the runner does

For every config in `configs/`, `runner.py`:

1. Loads the YAML and merges in `configs/_defaults.yaml`
2. Ingests data from an API or a built-in mock generator
3. Writes the untouched data to the **raw** zone
4. Enforces the schema and casts types, then writes the **clean** zone
5. Runs the quality checks (`not_null`, `unique`, `range`, `regex`, `allowed_values`)
6. Publishes to the **curated** zone only if every check passes
7. Applies retention policies per zone
8. Appends a lineage record to `lineage/lineage_log.jsonl`

## Project layout

```text
metadata-driven-pipeline/
├── configs/
│   ├── _defaults.yaml         # storage + retention every dataset inherits
│   └── customer_orders.yaml   # one file per dataset
├── runner.py                  # the generic runner
├── requirements.txt
├── data/                      # created on first run (raw / clean / curated)
└── lineage/                   # created on first run
```

## Quick start

```bash
git clone https://github.com/erosons/metadata-driven-pipeline.git
cd metadata-driven-pipeline
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

python runner.py configs/customer_orders.yaml   # one dataset
python runner.py configs/                       # every dataset in the folder
```

Expected output:

```text
[SUCCESS] customer_orders  run=e02a2935  rows=500
   not_null        order_id       PASS
   unique          order_id       PASS
   range           amount         PASS
   regex           customer_id    PASS
   allowed_values  status         PASS
   wrote: raw, clean, curated
```

## End-to-end walkthrough

### 1. Simulate a bad batch

In `configs/customer_orders.yaml`, set `bad_rows: 6` and run again. The mock source blanks three order IDs and makes three amounts negative:

```text
[QUALITY_FAILED] customer_orders  run=b2fc1199  rows=500
   not_null        order_id       FAIL (3 rows)
   range           amount         FAIL (3 rows)
   ...
   wrote: raw, clean
```

The batch lands in raw and clean for debugging but never reaches curated. Check `lineage/lineage_log.jsonl` for the full record. Set `bad_rows` back to `0` when done.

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

The expired file is deleted and listed under `retention_removed` in the lineage record.

### 4. Point it at a real API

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

Use `record_path` in the source block if the records sit under a key in the JSON response.

## Config reference

| Key | Purpose |
| --- | --- |
| `dataset` | Name used for folders and lineage (required) |
| `source` | `type: mock` (with `rows`, `seed`, `bad_rows`, `generators`) or `type: api` (with `url`, optional `record_path`) (required) |
| `schema` | Column → type: `string`, `int`, `float`, `decimal(p,s)`, `timestamp` (required) |
| `quality` | List of rules: `not_null`, `unique`, `range` (`min`/`max`), `regex` (`pattern`), `allowed_values` (`values`) |
| `governance` | Free-form tags recorded in every lineage entry |
| `retention` | Days to keep files per zone, e.g. `raw: 7d` |

Mock generators: `sequence` (`prefix`, `width`, `modulo`), `uniform` (`min`, `max`), `choice` (`values`), `recent_timestamp` (`days`).

## Scaling up

The configs stay the same on Databricks; only the helpers change. Schema maps to Delta Lake enforcement, quality rules to Lakeflow Declarative Pipelines expectations, governance to Unity Catalog tags, lineage to Unity Catalog lineage, and deployment to Databricks Asset Bundles.
