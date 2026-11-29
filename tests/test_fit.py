"""`init` on a project that tells static analysis almost nothing: the spec is learned by running it."""

import yaml
from click.testing import CliRunner

from fauxflake.cli import main

from conftest import fixture_project  # noqa: E402

PROJECT = fixture_project("fit_me")


def test_init_learns_the_spec_by_running_the_project(tmp_path, monkeypatch):
    monkeypatch.setenv("FAUXFLAKE_FIT_TESTS", "1")  # (what the tests say of the data is learned too, on request)
    spec_path = tmp_path / "fauxflake.yml"
    runner = CliRunner()
    out = runner.invoke(main, ["init", "--project-dir", str(PROJECT), "--spec", str(spec_path)])
    assert out.exit_code == 0, out.output
    spec = yaml.safe_load(spec_path.read_text())
    columns = spec["tables"]["RAW.APP.EVENTS"]["columns"]
    # the source is only read with `select *`: its columns come from the models downstream
    assert {"EVENT_ID", "ACCOUNT_ID", "AMOUNT", "CREATED", "PAYLOAD", "PATH", "KIND", "REGION_CODE"} <= set(columns)
    assert columns["KIND"]["gen"] == "categorical" and "purchase" in columns["KIND"]["values"]  # `where kind = 'purchase'`
    assert columns["REGION_CODE"]["v"] == [40, 60, 70]  # `between 40 and 60` keeps rows (and some lie beyond: two thresholds look the same)
    assert columns["PATH"]["template"].startswith("{n}/")  # split(path, '/')[0]::number
    assert columns["CREATED"]["gen"] in ("time_offset", "event_time")  # to_timestamp_ntz(created)
    assert columns["PAYLOAD"]["gen"] == "object"
    # a model that reads its own previous output by name starts from an empty table of the right shape
    existing = spec["existing"]["ANALYTICS.CI.ACCOUNT_WATERMARK"]
    assert existing["as"] == "table" and set(existing["columns"]) == {"ACCOUNT_ID", "LAST_SEEN"}
    # the function is created by the project's own hook, so it needs no placeholder
    assert "udfs" not in spec
    # a test about production data is listed, not hidden
    assert spec["dbt"]["expected_failures"] == ["no_small_totals"]
    assert "generated data: 7/7 models" in out.output and "expected_failures" in out.output
    # a model that built with no rows said what the data lacked: the names the project's own list of quarters holds
    assert set(columns["FISCAL_QUARTER"]["values"]) == {"FY24-Q1", "FY24-Q2", "FY24-Q3"}
    assert "came out empty" in out.output

    built = runner.invoke(main, ["build", "--project-dir", str(PROJECT), "--spec", str(spec_path), "--keep"])
    assert built.exit_code == 0, built.output
    rows = runner.invoke(main, ["query", "--project-dir", str(PROJECT), "--spec", str(spec_path),
                                "select count(*) as n, count(distinct size) as sizes from fct_events"])
    assert rows.exit_code == 0 and int(rows.output.strip().splitlines()[-2].split()[0]) > 0, rows.output
    rows = runner.invoke(main, ["query", "--project-dir", str(PROJECT), "--spec", str(spec_path),
                                "select count(*) as n from events_by_quarter"])
    assert rows.exit_code == 0 and int(rows.output.strip().splitlines()[-2].split()[0]) > 0, rows.output


def test_fit_updates_a_spec_without_losing_edits(tmp_path):
    spec_path = tmp_path / "fauxflake.yml"
    runner = CliRunner()
    assert runner.invoke(main, ["init", "--project-dir", str(PROJECT), "--spec", str(spec_path)]).exit_code == 0
    spec = yaml.safe_load(spec_path.read_text())
    table = spec["tables"]["RAW.APP.EVENTS"]
    del table["columns"]["REGION_CODE"]  # as if a model started reading this column after the spec was written
    table["volume"]["rows_per_day"] = 123  # an edit the user made
    spec_path.write_text(yaml.safe_dump(spec, sort_keys=False))
    out = runner.invoke(main, ["fit", "--project-dir", str(PROJECT), "--spec", str(spec_path)])
    assert out.exit_code == 0, out.output
    after = yaml.safe_load(spec_path.read_text())["tables"]["RAW.APP.EVENTS"]
    assert after["columns"]["REGION_CODE"]["v"] == [40, 60, 70] and after["volume"]["rows_per_day"] == 123
    assert "RAW.APP.EVENTS.REGION_CODE" in out.output


def test_init_fixes_what_keeps_models_from_building_and_reports_failing_tests(tmp_path):
    spec_path = tmp_path / "fauxflake.yml"
    out = CliRunner().invoke(main, ["init", "--project-dir", str(PROJECT), "--spec", str(spec_path)])
    assert out.exit_code == 0, out.output
    spec = yaml.safe_load(spec_path.read_text())
    assert "generated data: 7/7 models" in out.output  # every model builds (an ephemeral one is built into the others)
    assert "expected_failures" not in (spec.get("dbt") or {})  # a test that fails on the data is the user's to look at
    assert "no_small_totals" in out.output


def test_a_view_that_fails_only_when_a_test_reads_it_is_fixed_like_a_model(tmp_path, monkeypatch):
    # GitLab's prep_recurring_charge_api_sandbox: a view unions an id generated as a number with text, which fails
    # when it is read, by its tests, not when it is created. The passes do not run it here (as in a refit of others)
    (tmp_path / "models").mkdir()
    (tmp_path / "dbt_project.yml").write_text("name: unioned\nversion: '1.0.0'\nprofile: unioned\n"
                                              "models:\n  unioned:\n    +materialized: view\n")
    (tmp_path / "models" / "schema.yml").write_text("""
sources:
  - name: zuora
    database: RAW
    tables: [{name: rate_plan_charge}, {name: manual_allocation}]
models:
  - name: charges
    columns:
      - name: product_details_id
        data_tests: [not_null]
""")
    (tmp_path / "models" / "charges.sql").write_text("""
select product_rate_plan_charge_id as product_details_id, mrr::number as mrr from {{ source('zuora', 'rate_plan_charge') }}
union
select dim_product_detail_id::varchar as product_details_id, mrr::number as mrr from {{ source('zuora', 'manual_allocation') }}
""")
    (tmp_path / "only.txt").write_text("none_of_them")
    monkeypatch.setenv("FAUXFLAKE_FIT_ONLY", str(tmp_path / "only.txt"))
    spec_path = tmp_path / "fauxflake.yml"
    runner = CliRunner()
    assert runner.invoke(main, ["init", "--project-dir", str(tmp_path), "--spec", str(spec_path)]).exit_code == 0
    spec = yaml.safe_load(spec_path.read_text())
    spec["tables"]["RAW.ZUORA.RATE_PLAN_CHARGE"]["columns"]["PRODUCT_RATE_PLAN_CHARGE_ID"] = {"gen": "sequence"}
    spec_path.write_text(yaml.safe_dump(spec, sort_keys=False))
    out = runner.invoke(main, ["fit", "--project-dir", str(tmp_path), "--spec", str(spec_path)])
    assert out.exit_code == 0, out.output
    assert "generated data: 1/1 models, seeds and snapshots build; 1/1 tests pass" in out.output
    assert "retyped" in out.output  # (one side of the union or the other, as the error names it)


def test_fit_select_fits_only_the_chosen_models_and_what_they_read(tmp_path):
    spec_path = tmp_path / "fauxflake.yml"
    runner = CliRunner()
    assert runner.invoke(main, ["init", "--project-dir", str(PROJECT), "--spec", str(spec_path)]).exit_code == 0
    spec = yaml.safe_load(spec_path.read_text())
    del spec["tables"]["RAW.APP.EVENTS"]["columns"]["REGION_CODE"]
    spec_path.write_text(yaml.safe_dump(spec, sort_keys=False))
    out = runner.invoke(main, ["fit", "--project-dir", str(PROJECT), "--spec", str(spec_path), "--select", "fct_events"])
    assert out.exit_code == 0, out.output
    # fct_events and stg_events, which it reads; none of the five other models
    assert "trying the spec out on 2 models" in out.output
    assert "generated data: 2/2 models" in out.output, out.output
    after = yaml.safe_load(spec_path.read_text())["tables"]["RAW.APP.EVENTS"]
    assert after["columns"]["REGION_CODE"]["v"] == [40, 60, 70]
    nothing = runner.invoke(main, ["fit", "--project-dir", str(PROJECT), "--spec", str(spec_path), "-s", "no_such_model"])
    assert nothing.exit_code != 0 and "selects no model" in nothing.output


def test_simulate_compares_the_models_of_a_project_whose_tests_fail_on_generated_data(tmp_path):
    spec_path = tmp_path / "fauxflake.yml"
    runner = CliRunner()
    assert runner.invoke(main, ["init", "--project-dir", str(PROJECT), "--spec", str(spec_path)]).exit_code == 0
    # no_small_totals fails on the generated data; the incremental models are compared all the same
    out = runner.invoke(main, ["simulate", "--project-dir", str(PROJECT), "--spec", str(spec_path), "--days", "2"])
    assert "tests are left out of the steps" in out.output and "failed on the initial load" not in str(out.exception or "")
    assert "account_totals" in out.output, out.output
