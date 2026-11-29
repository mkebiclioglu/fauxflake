"""End to end: the real dbt-snowflake adapter, the example project, simulated weeks."""

from datetime import datetime

from fauxflake.dbt import DbtProject, emulator_output
from fauxflake.generate import Warehouse
from fauxflake.simulate import simulate

from conftest import EXAMPLE


def run(emu, spec, dbt_args):
    wh = Warehouse(emu, spec, scale=0.0005)
    project = DbtProject(EXAMPLE, emulator_output(emu.port, "ANALYTICS"))
    drifts = simulate(wh, project, datetime(2025, 1, 21), days=4, dbt_args=dbt_args, log=lambda *_: None)
    return {d.model: d for d in drifts}


def test_correct_incremental_models_do_not_drift(emu, spec):
    drifts = run(emu, spec, [])
    assert set(drifts) == {"fct_orders", "fct_daily_events"}
    assert all(d.ok for d in drifts.values()), drifts
    assert drifts["fct_orders"].incremental_rows > 1000


def test_ignoring_late_data_is_caught(emu, spec):
    drifts = run(emu, spec, ["--vars", "{late_window_days: 0}"])
    assert drifts["fct_orders"].ok
    assert not drifts["fct_daily_events"].ok


def test_a_project_whose_models_go_to_a_schema_of_their_own_is_compared_and_a_selection_is_kept(tmp_path):
    import shutil

    from click.testing import CliRunner

    from fauxflake.cli import main

    # a generate_schema_name that ignores the target's schema: the full refresh builds every model where the
    # incremental runs built it, so the incremental result has to be kept aside before it runs
    project = tmp_path / "p"
    shutil.copytree(EXAMPLE, project, ignore=shutil.ignore_patterns("target", "logs", ".fauxflake"))
    (project / "macros").mkdir(exist_ok=True)
    (project / "macros" / "schemas.sql").write_text(
        "{% macro generate_schema_name(custom_schema_name, node) %}MARTS{% endmacro %}\n")
    out = CliRunner().invoke(main, ["simulate", "--project-dir", str(project), "--spec", str(project / "fauxflake.yml"),
                                    "--scale", "0.0005", "--days", "2", "-s", "+fct_orders"])
    assert "fct_orders" in out.output, out.output
    assert "fct_daily_events" not in out.output.split("rebuilding from scratch")[-1]  # (not selected: not compared)
    assert "ok    fct_orders" in out.output and out.exit_code == 0, out.output
