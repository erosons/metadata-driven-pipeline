from pathlib import Path

import pytest
import yaml

from runner import ConfigError, load_config, main

REPO_CONFIGS = Path(__file__).resolve().parent.parent / "configs"


def test_valid_config_loads(write_config, config):
    cfg = load_config(write_config(config))
    assert cfg["dataset"] == "orders"
    assert cfg["storage"]["zones"] == ["raw", "clean", "curated"]  # model default


@pytest.mark.parametrize("mutate, message", [
    (lambda c: c.update(qualty=[]), "qualty: Extra inputs are not permitted"),
    (lambda c: c["quality"].append({"column": "order_id", "rule": "notnull"}), "quality.3.rule"),
    (lambda c: c["quality"].append({"column": "amount_usd", "rule": "not_null"}), "not in schema"),
    (lambda c: c["quality"].append({"column": "order_id", "rule": "regex"}), "regex rule needs pattern"),
    (lambda c: c["quality"].append({"column": "amount", "rule": "range"}), "range rule needs min"),
    (lambda c: c["schema"].update(amount="decimal(12)"), "unsupported types"),
    (lambda c: c["retention"].update(raw="seven"), "retention.raw"),
    (lambda c: c["retention"].update(archive="30d"), "retention.archive"),
    (lambda c: c["source"].update(type="ftp"), "source"),
    (lambda c: c["source"].update(bad_rows=500), "bad_rows cannot exceed rows"),
    (lambda c: c.pop("schema"), "schema"),
    (lambda c: c.update(dataset="Orders-2024"), "dataset"),
])
def test_invalid_configs_are_rejected(write_config, config, mutate, message):
    mutate(config)
    with pytest.raises(ConfigError, match=message.replace("(", r"\(").replace(".", r"\.")):
        load_config(write_config(config))


def test_defaults_are_merged(workdir, write_config, config):
    (workdir / "configs" / "_defaults.yaml").write_text(yaml.safe_dump({
        "quality": [{"column": "order_id", "rule": "not_null"}],
        "retention": {"raw": "3d", "curated": "30d"},
    }))
    config["retention"] = {"raw": "1d"}
    cfg = load_config(write_config(config))
    assert cfg["retention"] == {"raw": "1d", "curated": "30d"}  # dataset file wins
    assert len(cfg["quality"]) == 4                              # baseline rule prepended


def test_validate_cli_fails_on_any_bad_config(write_config, config, capsys):
    write_config(config, "good.yaml")
    config["qualty"] = []
    write_config(config, "bad.yaml")
    assert main(["--validate", "configs"]) == 1
    out = capsys.readouterr().out
    assert "[INVALID] bad.yaml" in out and "1/2 configs valid" in out


def test_run_refuses_to_start_with_an_invalid_config(workdir, write_config, config):
    write_config(config, "good.yaml")
    config["schema"]["amount"] = "money"
    write_config(config, "bad.yaml")
    assert main(["configs"]) == 1
    assert not (workdir / "data").exists()  # nothing was written for any dataset


def test_shipped_configs_are_valid():
    for path in REPO_CONFIGS.glob("*.yaml"):
        if not path.name.startswith("_"):
            load_config(path)
