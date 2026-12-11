"""Create and fill a demo ERP database in a local SQL Server.

    export MSSQL_SA_PASSWORD="$(openssl rand -hex 24)Aa1!"
    python simulators/seed_sqlserver.py                 # 300 clean invoices
    python simulators/seed_sqlserver.py --bad-rows 4    # add defects for the quality gate

Needs: pip install sqlalchemy pyodbc, plus Microsoft ODBC Driver 18 for SQL Server.
Waits up to two minutes for the server to accept connections, so it can run
straight after `docker compose up`.
"""
import argparse
import os
import random
import sys
import time
from datetime import datetime, timedelta

import sqlalchemy as sa

DATABASE = "DemoERP"


def server_url(database: str = "master", host: str | None = None) -> sa.engine.URL:
    password = os.environ.get("MSSQL_SA_PASSWORD")
    if not password:
        sys.exit("Set MSSQL_SA_PASSWORD (the same value used for docker compose).")
    return sa.engine.URL.create(
        "mssql+pyodbc", username="sa", password=password,
        host=host or os.environ.get("SQLSERVER_HOST", "localhost"), port=1433, database=database,
        query={"driver": "ODBC Driver 18 for SQL Server", "Encrypt": "yes",
               "TrustServerCertificate": "yes"})  # local container uses a self-signed certificate


def make_invoices(count: int = 300, bad_rows: int = 0, seed: int = 3) -> list[dict]:
    rng = random.Random(seed)
    start = datetime(2026, 10, 1, 8, 0, 0)
    rows = [{
        "invoice_id": f"INV-{i:06d}",
        "customer_id": f"C{rng.randint(1, 75):06d}",
        "amount": round(rng.uniform(25, 4800), 2),
        "status": rng.choice(["open", "paid", "overdue"]),
        "issued_at": start + timedelta(hours=5 * i),
    } for i in range(1, count + 1)]
    for idx in rng.sample(range(count), bad_rows):
        rows[idx]["amount"] = -rows[idx]["amount"]
    return rows


def wait_for_server(engine, timeout: int = 120) -> None:
    deadline = time.time() + timeout
    while True:
        try:
            with engine.connect() as conn:
                conn.execute(sa.text("SELECT 1"))
            return
        except sa.exc.DBAPIError:
            if time.time() > deadline:
                raise
            print("waiting for SQL Server...")
            time.sleep(5)


def seed(bad_rows: int = 0, host: str | None = None) -> list[dict]:
    master = sa.create_engine(server_url(host=host), isolation_level="AUTOCOMMIT")
    wait_for_server(master)
    with master.connect() as conn:
        conn.execute(sa.text(f"IF DB_ID('{DATABASE}') IS NULL CREATE DATABASE {DATABASE}"))
    master.dispose()

    rows = make_invoices(bad_rows=bad_rows)
    engine = sa.create_engine(server_url(DATABASE, host=host))
    with engine.begin() as conn:
        conn.execute(sa.text("""
            IF OBJECT_ID('dbo.invoices') IS NOT NULL DROP TABLE dbo.invoices;
            CREATE TABLE dbo.invoices (
                invoice_id  NVARCHAR(20)   NOT NULL PRIMARY KEY,
                customer_id NVARCHAR(20)   NOT NULL,
                amount      DECIMAL(14, 2) NOT NULL,
                status      NVARCHAR(20)   NOT NULL,
                issued_at   DATETIME2      NOT NULL
            );"""))
        conn.execute(sa.text(
            "INSERT INTO dbo.invoices (invoice_id, customer_id, amount, status, issued_at) "
            "VALUES (:invoice_id, :customer_id, :amount, :status, :issued_at)"), rows)
        total = conn.execute(sa.text("SELECT COUNT(*) FROM dbo.invoices")).scalar()
    engine.dispose()
    print(f"Seeded {DATABASE}.dbo.invoices with {total} rows ({bad_rows} with negative amounts).")
    return rows


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--bad-rows", type=int, default=0)
    seed(parser.parse_args().bad_rows)
