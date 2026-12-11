import json
import os
import time

import pandas as pd

import runner
from runner import main


def lineage(workdir):
    return [json.loads(l) for l in (workdir / "lineage" / "lineage_log.jsonl").read_text().splitlines()]


def files(workdir, zone, dataset="orders"):
    return sorted((workdir / "data" / zone / dataset).glob("*.parquet"))


def age(path, days):
    t = time.time() - days * 86400
    os.utime(path, (t, t))


def test_good_batch_reaches_curated(workdir, write_config, config):
    write_config(config)
    assert main(["configs"]) == 0
    assert len(files(workdir, "curated")) == 1
    entry = lineage(workdir)[-1]
    assert entry["status"] == "SUCCESS" and entry["rows"] == 50
    assert set(entry["outputs"]) == {"raw", "clean", "curated"}
    df = pd.read_parquet(files(workdir, "curated")[0])
    assert list(df.columns) == ["order_id", "amount"]


def test_bad_batch_is_kept_out_of_curated(workdir, write_config, config):
    config["source"]["bad_rows"] = 6
    write_config(config)
    assert main(["configs"]) == 2                     # non-zero for schedulers and CI
    assert files(workdir, "curated") == []
    assert len(files(workdir, "raw")) == 1 and len(files(workdir, "clean")) == 1
    entry = lineage(workdir)[-1]
    assert entry["status"] == "QUALITY_FAILED"
    failures = {c["rule"]: c["failed_rows"] for c in entry["quality"] if not c["passed"]}
    assert failures == {"not_null": 3, "range": 3}


def test_ingest_failure_is_logged_not_raised(workdir, write_config, config, monkeypatch):
    def boom(*_):
        raise ConnectionError("source unreachable")
    monkeypatch.setattr(runner, "ingest", boom)
    write_config(config)
    assert main(["configs"]) == 2
    entry = lineage(workdir)[-1]
    assert entry["status"] == "INGEST_FAILED" and "source unreachable" in entry["error"]
    assert not (workdir / "data").exists()


def test_retention_removes_expired_files(workdir, write_config, config):
    write_config(config)
    main(["configs"])
    time.sleep(1.1)                                   # file names are per-second timestamps
    main(["configs"])
    old, new = files(workdir, "raw")
    age(old, 10)                                      # past the 7-day raw limit
    time.sleep(1.1)
    main(["configs"])
    remaining = files(workdir, "raw")
    assert old not in remaining and new in remaining
    assert old.name in " ".join(lineage(workdir)[-1]["retention_removed"])


def test_retention_never_deletes_the_newest_file(workdir, write_config, config):
    write_config(config)
    main(["configs"])                                 # one trusted curated file
    age(files(workdir, "curated")[0], 400)            # older than the 365-day limit
    config["source"]["bad_rows"] = 6                  # later runs all fail quality
    write_config(config)
    time.sleep(1.1)
    main(["configs"])
    assert len(files(workdir, "curated")) == 1        # last trusted copy survives


def test_new_dataset_needs_only_a_config(workdir, write_config, config):
    write_config(config)
    config.update(dataset="products",
                  schema={"sku": "string", "price": "decimal(10,2)"},
                  quality=[{"column": "sku", "rule": "unique"}])
    config["source"]["generators"] = {"sku": {"kind": "sequence", "prefix": "SKU-", "width": 4},
                                      "price": {"kind": "uniform", "min": 1, "max": 50}}
    write_config(config, "products.yaml")
    assert main(["configs"]) == 0
    assert {e["dataset"] for e in lineage(workdir)} == {"orders", "products"}
