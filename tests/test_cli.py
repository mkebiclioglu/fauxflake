"""What the commands say around dbt's own output."""

import json

from fauxflake.cli import _why_skipped


def _results(tmp_path, rows, ephemeral=()):
    (tmp_path / "run_results.json").write_text(json.dumps({"results": [{"unique_id": u, "status": s} for u, s in rows]}))
    (tmp_path / "manifest.json").write_text(json.dumps({"nodes": {u: {"config": {"materialized": "ephemeral"}} for u in ephemeral}}))
    return tmp_path / "run_results.json"


def test_a_build_that_failed_only_on_tests_says_so(tmp_path, capsys):
    path = _results(tmp_path, [("model.p.a", "success"), ("test.p.no_small_totals.1a", "fail"), ("model.p.b", "skipped"),
                               ("model.p.eph", "skipped")], ephemeral=["model.p.eph"])
    _why_skipped(path, "fauxflake.yml")
    said = capsys.readouterr().err
    assert "1 test(s) failed, and dbt skipped the 1 node(s) after them" in said  # (not the ephemeral model)
    assert "dbt.expected_failures in fauxflake.yml" in said and "no_small_totals" in said


def test_a_model_that_failed_is_left_to_dbt_s_own_words(tmp_path, capsys):
    path = _results(tmp_path, [("model.p.a", "error"), ("test.p.t.1", "fail"), ("model.p.b", "skipped")])
    _why_skipped(path, "fauxflake.yml")
    assert capsys.readouterr().err == ""


def test_a_test_that_errors_is_not_taken_for_a_fact_about_the_data(tmp_path, capsys):
    path = _results(tmp_path, [("model.p.a", "success"), ("test.p.relationships_a_b.1", "error"), ("test.p.t.2", "fail")])
    _why_skipped(path, "fauxflake.yml")
    assert capsys.readouterr().err == ""
