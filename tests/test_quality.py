import pandas as pd

from runner import enforce_schema, run_quality_checks


def failed(results, rule, column=None):
    """failed_rows for one check, or None if that check passed."""
    for r in results:
        if r["rule"] == rule and (column is None or r["column"] == column):
            return None if r["passed"] else r["failed_rows"]
    raise AssertionError(f"no {rule} check in results")


def test_configured_rules_catch_bad_rows():
    df = pd.DataFrame({
        "id": ["A1", "A2", "A2", None],
        "amount": [10.0, -5.0, 20.0, 999.0],
        "status": ["new", "new", "lost", "new"],
        "code": ["C123456", "C1", "C654321", "C111111"],
    })
    rules = [
        {"column": "id", "rule": "not_null"},
        {"column": "id", "rule": "unique"},
        {"column": "amount", "rule": "range", "min": 0, "max": 500},
        {"column": "status", "rule": "allowed_values", "values": ["new", "done"]},
        {"column": "code", "rule": "regex", "pattern": "^C[0-9]{6}$"},
    ]
    results = run_quality_checks(df, rules)
    assert failed(results, "not_null") == 1
    assert failed(results, "unique") == 2          # both duplicates are flagged
    assert failed(results, "range") == 2           # -5 and 999
    assert failed(results, "allowed_values") == 1
    assert failed(results, "regex") == 1


def test_nulls_do_not_fail_value_rules():
    df = pd.DataFrame({"amount": [1.0, None], "code": ["C123456", None]})
    rules = [{"column": "amount", "rule": "range", "min": 0},
             {"column": "code", "rule": "regex", "pattern": "^C[0-9]{6}$"}]
    results = run_quality_checks(df, rules)
    assert failed(results, "range") is None
    assert failed(results, "regex") is None


def test_uncastable_values_fail_the_gate_instead_of_becoming_silent_nulls():
    raw = pd.DataFrame({"qty": ["3", "three", "4.5"], "ts": ["2026-01-01", "not a date", None]})
    clean, report = enforce_schema(raw, {"qty": "int", "ts": "timestamp"})
    assert report["cast_failures"] == {"qty": 2, "ts": 1}  # "three", 4.5 and "not a date"
    results = run_quality_checks(clean, [], report)
    assert failed(results, "type_cast") == 3


def test_missing_source_column_fails_the_gate():
    raw = pd.DataFrame({"id": ["A1", "A2"]})
    clean, report = enforce_schema(raw, {"id": "string", "email": "string"})
    assert report["missing_columns"] == ["email"]
    assert failed(run_quality_checks(clean, [], report), "column_present", "email") == 2


def test_empty_batch_fails_the_gate():
    clean, report = enforce_schema(pd.DataFrame({"id": []}), {"id": "string"})
    results = run_quality_checks(clean, [{"column": "id", "rule": "not_null"}], report)
    assert failed(results, "row_count") == 0 and not results[0]["passed"]


def test_decimal_scale_is_applied():
    clean, _ = enforce_schema(pd.DataFrame({"p": ["1.236", "2"]}), {"p": "decimal(10,2)"})
    assert clean["p"].tolist() == [1.24, 2.0]
