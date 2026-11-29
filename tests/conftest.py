from datetime import datetime
from pathlib import Path

import pytest

from fauxflake.emulator import serve
from fauxflake.generate import Warehouse
from fauxflake.spec import Spec

_HERE = Path(__file__).resolve().parent


def _own_copy(source: Path) -> Path:
    """A dbt project kept in the repository, as this test process uses it. Building one writes into it (target/,
    .fauxflake/), so with pytest-xdist (`-n 4`) each worker builds its own copy, made once, without what earlier runs
    left there; run alone, the tests use the project where it is."""
    import atexit
    import os
    import shutil
    import tempfile

    worker = os.environ.get("PYTEST_XDIST_WORKER")
    if not worker:
        return source
    root = Path(tempfile.gettempdir()) / f"fauxflake-tests-{os.getpid()}"
    if not root.exists():
        atexit.register(shutil.rmtree, root, True)
    copy = root / source.name
    if not copy.exists():
        shutil.copytree(source, copy, ignore=shutil.ignore_patterns(
            "target", "logs", ".fauxflake", "repro", "*.db", "*.db.wal", "__pycache__"))
    return copy


def fixture_project(name: str) -> Path:
    """tests/projects/<name>, as this test process uses it (see _own_copy)."""
    return _own_copy(_HERE / "projects" / name)


EXAMPLE = _own_copy(_HERE.parent / "examples" / "minimal")


@pytest.fixture(scope="session")
def spec():
    return Spec.load(EXAMPLE / "fauxflake.yml")


@pytest.fixture()
def emu():
    with serve() as e:
        yield e


@pytest.fixture()
def warehouse(emu, spec):
    wh = Warehouse(emu, spec, scale=0.001)
    wh.advance_to(datetime(2025, 5, 1))
    return wh


# The tests that take seconds each (a whole dbt build or several): `pytest -m "not slow"` leaves them out.
SLOW = {
    "test_profile_recovers_the_shape", "test_rare_values_are_never_recorded", "test_init_learns_the_spec_by_running_the_project",
    "test_dbt_utils_seeds_snapshots_and_ephemerals", "test_a_view_that_fails_only_when_a_test_reads_it_is_fixed_like_a_model",
    "test_fit_updates_a_spec_without_losing_edits", "test_fit_select_fits_only_the_chosen_models_and_what_they_read",
    "test_a_statement_is_stopped_while_there_is_still_room_on_the_disk", "test_save_rebuilds_and_reports",
    "test_correct_incremental_models_do_not_drift", "test_ignoring_late_data_is_caught", "test_query_reads_a_kept_warehouse",
    "test_check_passes_a_spec_for_a_source_read_only_with_star_beside_a_model_that_needs_data_to_compile",
    "test_init_fixes_what_keeps_models_from_building_and_reports_failing_tests", "test_scenarios_bend_the_data",
    "test_diff_pinpoints_a_logic_change",
    "test_simulate_compares_the_models_of_a_project_whose_tests_fail_on_generated_data",
}


def pytest_configure(config):
    config.addinivalue_line("markers", "slow: takes seconds (a whole dbt build or several)")


def pytest_itemcollected(item):
    if getattr(item, "originalname", item.name) in SLOW:
        item.add_marker(pytest.mark.slow)
