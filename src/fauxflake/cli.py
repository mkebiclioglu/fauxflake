from __future__ import annotations

import json
import re
import sys
import time
from datetime import datetime, timedelta

from pathlib import Path

import click

from . import __version__
from .spec import Spec


def _start(spec: Spec, history: int | None) -> datetime:
    """The simulated present: `history` days after the spec's start (the option, else the spec's own, else 60)."""
    return datetime.combine(spec.start, datetime.min.time()) + timedelta(days=history or spec.history or 60)


common = [
    click.option("--spec", "spec_path", default="fauxflake.yml", show_default=True, help="Source data spec."),
    click.option("--project-dir", default=".", show_default=True, help="dbt project directory."),
    click.option("--scale", default=0.001, show_default=True, help="Fraction of production volume to generate."),
    click.option("--history", default=None, type=int, help="Days of history present at the start. [default: the spec's `history`, else 60]"),
    click.option("--db-path", default=None, help="Keep data in DuckDB files here instead of memory (for large scales)."),
    click.option("--keep", is_flag=True, help="Keep the warehouse in the project's .fauxflake/warehouse, for `fauxflake query`."),
]


def _warehouse_dir(project_dir, db_path, keep):  # noqa: ANN001, ANN202
    from pathlib import Path

    return db_path or (str(Path(project_dir) / ".fauxflake" / "warehouse") if keep else None)


def with_common(f):
    for opt in reversed(common):
        f = opt(f)
    return f


def emulator_temp(path: str) -> None:
    """A scratch warehouse to remove even when the run is cut short."""
    from . import emulator

    emulator.TEMP_DIRS.append(path)


@click.group()
@click.version_option(__version__)
def main() -> None:
    """Run dbt-snowflake CI on synthetic data, locally, on DuckDB."""
    import signal
    import sys

    def stop(*_: object) -> None:  # a cancelled CI job: leave through the normal exit, so temporary files go
        import os
        import shutil
        import threading
        import time

        def give_up() -> None:  # a statement that will not return must not keep the process alive
            from . import emulator

            time.sleep(20)
            for path in emulator.TEMP_DIRS:
                shutil.rmtree(path, ignore_errors=True)
            os._exit(143)

        threading.Thread(target=give_up, daemon=True).start()
        if hasattr(signal, "SIGALRM"):  # and should the interpreter itself hang while shutting down, the kernel ends it
            signal.signal(signal.SIGALRM, signal.SIG_DFL)
            signal.alarm(45)
        sys.exit(143)

    try:
        signal.signal(signal.SIGTERM, stop)
    except ValueError:  # not the main thread (the test runner)
        pass


@main.command(context_settings={"ignore_unknown_options": True})
@with_common
@click.argument("dbt_args", nargs=-1, type=click.UNPROCESSED)
def build(spec_path, project_dir, scale, history, db_path, keep, dbt_args):
    """Generate sources and run `dbt build` once. Extra args go to dbt."""
    db_path = _warehouse_dir(project_dir, db_path, keep)
    from .dbt import DbtProject, emulator_output
    from .emulator import serve
    from .generate import Warehouse

    import contextlib
    import tempfile

    spec = Spec.load(spec_path)
    with contextlib.ExitStack() as stack:
        if db_path is None:
            # on disk, as `init` fitted it: a model too large for memory spills instead of failing. Removed afterwards.
            db_path = stack.enter_context(tempfile.TemporaryDirectory(prefix="fauxflake-"))
            emulator_temp(db_path)
        emu = stack.enter_context(serve(db_path=db_path))
        t0 = time.time()
        wh = Warehouse(emu, spec, scale)
        project = DbtProject(project_dir, emulator_output(emu.port, spec.dbt.get("database", "ANALYTICS")))
        wh.only = _selected_tables(project, spec, dbt_args)
        counts = wh.advance_to(_start(spec, history))
        click.echo(f"generated {sum(counts.values()):,} rows in {time.time() - t0:.1f}s")
        expected = spec.dbt.get("expected_failures") or []
        if expected:
            click.echo(f"leaving out {len(expected)} test(s) listed under dbt.expected_failures in {spec_path}")
        prior = project.build_prior(spec.existing)
        if prior:
            click.echo(f"built {prior} relation(s) the project reads by name before building them, as a warehouse that has run before holds them")
        ok = project.invoke(["build", *dbt_args])
    if not ok:
        _why_skipped(Path(project_dir) / "target" / "emulator" / "run_results.json", spec_path)
        click.echo("\nto look at the data behind a failure: " + ("fauxflake query \"select ...\"" if keep else
                   "run again with --keep, then fauxflake query \"select ...\" (or --model <name>)"), err=True)
    sys.exit(0 if ok else 1)


def _selected_tables(project, spec: Spec, dbt_args) -> set[str] | None:  # noqa: ANN001
    """The source tables a dbt selection in `dbt_args` reads (`-s fct_orders+`), so that only those are generated: on a
    project of hundreds of sources, generating the rest is most of each `simulate` step. None: every table (no selection,
    a named selector, or one dbt could not resolve)."""
    from .dbt import selectors_in

    chosen = selectors_in(dbt_args)
    if not chosen:
        return None
    from .fit import tables_read
    from .init import SelectsNothing, _scope

    try:
        picked = _scope(project, chosen)
        manifest = json.loads((project.target_path / "manifest.json").read_text())
    except (SelectsNothing, OSError, ValueError):
        return None  # (dbt says what is wrong with the selection when it runs)
    needed = tables_read(manifest, picked, {name: t.raw for name, t in spec.tables.items()})
    if len(needed) < len(spec.tables):
        click.echo(f"generating the {len(needed)} of {len(spec.tables)} source tables the selection reads", err=True)
    return needed


def _hours(text: str | None) -> tuple[int, int] | None:
    """`--hours 6-22`: the first and last hour of the day dbt runs in (22-5 runs through the night)."""
    if not text:
        return None
    m = re.fullmatch(r"\s*(\d{1,2})\s*-\s*(\d{1,2})\s*", text)
    if not m or not all(0 <= int(h) <= 23 for h in m.groups()):
        raise click.BadParameter(f"{text!r}: give the first and last hour, as 6-22")
    return int(m.group(1)), int(m.group(2))


def _placeholder_lateness(spec: Spec) -> None:
    """`simulate` and `scenarios` find what late data does only as late as the spec makes it: say when the lateness is
    still the placeholder `init` wrote, which no measurement backs."""
    from .init import PLACEHOLDER_LATENESS

    left = sorted(name for name, t in spec.tables.items() if (t.raw.get("lateness") or None) in (None, PLACEHOLDER_LATENESS))
    if left:
        click.echo(f"note: {len(left)} of {len(spec.tables)} source table(s) still have the lateness `init` guessed (half of the "
                   "rows within 30 seconds, the last within a day), not a measured one: late data is only as late as the "
                   f"spec says. `fauxflake profile` measures it, or write each table's `lateness:` ({', '.join(left[:4])}"
                   f"{' ...' if len(left) > 4 else ''})", err=True)


def _why_skipped(results_path: Path, spec_path: str) -> None:
    """After a build that failed only because tests did: say so, since dbt skips everything after a failing test and the
    count of skipped nodes reads like a broken project. A test about production data fails on generated data."""
    try:
        results = json.loads(results_path.read_text())["results"]
    except (OSError, ValueError, KeyError):
        return
    def kind(r: dict) -> str:
        return str(r.get("unique_id", "")).split(".", 1)[0]
    status = lambda r: str(r.get("status", "")).lower().rsplit(".", 1)[-1]  # noqa: E731 - ("RunStatus.Error" in dbt-core)
    broken = [r for r in results if kind(r) in ("model", "seed", "snapshot") and status(r) == "error"]
    failed = [r["unique_id"].split(".")[2] for r in results if kind(r) in ("test", "unit_test") and status(r) == "fail"]
    # (a test that errors, rather than returning rows, says nothing about the data: dbt's own message is the one to read)
    broken += [r for r in results if kind(r) in ("test", "unit_test") and status(r) == "error"]
    try:  # (dbt 2.0 lists an ephemeral model, built into the others, as skipped)
        nodes = json.loads((results_path.parent / "manifest.json").read_text())["nodes"]
    except (OSError, ValueError, KeyError):
        nodes = {}
    ephemeral = {uid for uid, n in nodes.items() if (n.get("config") or {}).get("materialized") == "ephemeral"}
    skipped = sum(1 for r in results if status(r) == "skipped" and r.get("unique_id") not in ephemeral)
    if broken or not failed:
        return
    click.echo(f"\nevery model that ran built; {len(failed)} test(s) failed, and dbt skipped the {skipped} node(s) after them."
               if skipped else f"\nevery model built; {len(failed)} test(s) failed.", err=True)
    click.echo("A test that states a fact about production data (a row count, a value that must appear) fails on generated data. "
               f"Teach the spec the rule, or list the test under dbt.expected_failures in {spec_path} to leave it out of the build: "
               + ", ".join(failed[:5]) + (" ..." if len(failed) > 5 else ""), err=True)


@main.command(name="dbt", context_settings={"ignore_unknown_options": True})
@with_common
@click.argument("dbt_args", nargs=-1, type=click.UNPROCESSED)
def dbt_command(spec_path, project_dir, scale, history, db_path, keep, dbt_args):
    """Run any dbt command against the kept warehouse: `fauxflake dbt test -s my_model`.

    The warehouse of the last `build --keep` is reused as it is, so one model or one test runs in
    the time it takes itself. Without a kept warehouse, sources are generated first."""
    from pathlib import Path

    from . import emulator
    from .dbt import DbtProject, emulator_output
    from .emulator import define_udfs, serve
    from .generate import Warehouse

    if not dbt_args:
        raise click.ClickException("which dbt command? For example: fauxflake dbt test -s my_model")
    spec = Spec.load(spec_path)
    db_path = _warehouse_dir(project_dir, db_path, True)
    kept = bool(list(Path(db_path).glob("*.db")))
    with serve(db_path=db_path, keep=kept) as emu:
        if kept:
            define_udfs(emu, spec.udfs)
            for file in Path(db_path).glob("*.db"):
                emu.ensure_database(file.stem, "CI")
            state = Path(db_path) / "fauxflake.json"
            if state.exists():
                emulator.FROZEN_NOW = datetime.fromisoformat(json.loads(state.read_text())["now"])
        else:
            counts = Warehouse(emu, spec, scale).advance_to(_start(spec, history))
            click.echo(f"generated {sum(counts.values()):,} rows")
        project = DbtProject(project_dir, emulator_output(emu.port, spec.dbt.get("database", "ANALYTICS")))
        ok = project.invoke(list(dbt_args))
    sys.exit(0 if ok else 1)


@main.command(context_settings={"ignore_unknown_options": True})
@with_common
@click.option("--days", default=7, show_default=True, help="Simulated days to advance.")
@click.option("--step-hours", default=24.0, show_default=True, help="Hours between dbt runs.")
@click.option("--hours", default=None, help="Run dbt only in these hours of the day (UTC), as production's schedule does: 6-22.")
@click.argument("dbt_args", nargs=-1, type=click.UNPROCESSED)
def simulate(spec_path, project_dir, scale, history, db_path, keep, days, step_hours, hours, dbt_args):
    """Advance the clock run by run, then compare incremental models to a full refresh."""
    db_path = _warehouse_dir(project_dir, db_path, keep)
    from .dbt import DbtProject, emulator_output
    from .emulator import serve
    from .generate import Warehouse
    from .simulate import simulate as run

    spec = Spec.load(spec_path)
    _placeholder_lateness(spec)
    with serve(db_path=db_path) as emu:
        wh = Warehouse(emu, spec, scale)
        project = DbtProject(project_dir, emulator_output(emu.port, spec.dbt.get("database", "ANALYTICS")))
        wh.only = _selected_tables(project, spec, dbt_args)
        drifts = run(wh, project, _start(spec, history), days, step_hours, list(dbt_args), log=click.echo,
                     hours=_hours(hours))
    click.echo("")
    for d in drifts:
        mark = "ok   " if d.ok else "DRIFT"
        if d.model.endswith("(snapshot)"):
            click.echo(f"{mark} {d.model:<32} versions={d.incremental_rows:,} "
                       f"keys_with_several_current_rows={d.only_incremental:,} overlapping_versions={d.only_rebuilt:,}")
            continue
        click.echo(f"{mark} {d.model:<32} incremental={d.incremental_rows:,} rebuilt={d.rebuilt_rows:,} "
                   f"only_incremental={d.only_incremental:,} only_rebuilt={d.only_rebuilt:,}")
    if not all(d.ok for d in drifts):
        click.echo("\nIncremental models differ from a full refresh after simulated time passed.", err=True)
        sys.exit(1)


@main.command()
@with_common
@click.option("--port", default=8765, show_default=True)
def serve(spec_path, project_dir, scale, history, db_path, keep, port):
    """Keep the emulator running with generated sources, for interactive dbt use."""
    db_path = _warehouse_dir(project_dir, db_path, keep)
    from .dbt import DbtProject, emulator_output
    from .emulator import serve as start
    from .generate import Warehouse

    spec = Spec.load(spec_path)
    with start(port=port, db_path=db_path) as emu:
        wh = Warehouse(emu, spec, scale)
        counts = wh.advance_to(_start(spec, history))
        project = DbtProject(project_dir, emulator_output(emu.port, spec.dbt.get("database", "ANALYTICS")))
        click.echo(f"generated {sum(counts.values()):,} rows; simulated now = {wh.now}")
        click.echo(f"dbt build --project-dir {project.dir} --profiles-dir {project.profiles_dir} --target fauxflake")
        click.echo("Ctrl-C to stop.")
        try:
            while True:
                time.sleep(3600)
        except KeyboardInterrupt:
            pass


@main.command()
@click.option("--spec", "spec_path", default="fauxflake.yml", show_default=True)
@click.option("--connection", default=None, help="Name in ~/.snowflake/connections.toml (default connection if omitted).")
@click.option("--days", default=90, show_default=True, help="Trailing window of event days to measure.")
@click.option("--sample-pct", default=None, type=float, help="Block-sample this percentage of each table.")
@click.option("--k-anonymity", default=50, show_default=True, help="Smallest group whose value may be recorded.")
@click.option("--max-categories", default=50, show_default=True)
def profile(spec_path, connection, days, sample_pct, k_anonymity, max_categories):
    """Measure aggregate statistics from Snowflake and write them into the spec."""
    import snowflake.connector

    from .profile import profile_spec

    conn = snowflake.connector.connect(connection_name=connection) if connection else snowflake.connector.connect()
    changed = profile_spec(spec_path, conn, days=days, sample_pct=sample_pct,
                           k_anonymity=k_anonymity, max_categories=max_categories, log=click.echo)
    click.echo(f"updated {spec_path}: {', '.join(changed) or 'nothing'}")


@main.command()
@with_common
@click.option("--connection", required=True, help="Name in ~/.snowflake/connections.toml.")
@click.option("--days", default=2, show_default=True, help="Simulated days of incremental runs on both engines.")
@click.option("--schema", default="FAUXFLAKE_PARITY", show_default=True,
              help="Schema dbt builds into on both engines (some projects name theirs in SQL, for UDFs say).")
@click.option("--report", default=None, help="Write every difference to this JSON file.")
@click.option("--select", "-s", "select", multiple=True, help="Build and compare only these (dbt selector syntax).")
@click.option("--exclude", "exclude", multiple=True, help="Leave these out of both builds (dbt selector syntax).")
@click.option("--snowflake-database", "renames", multiple=True, metavar="FROM=TO",
              help="Load the sources of database FROM into TO on Snowflake (for SNOWFLAKE's own, which cannot be written).")
@click.option("--snowflake-vars", default=None, help="dbt --vars for the Snowflake build only (to point it at a renamed database).")
@click.option("--snowflake-env", "envs", multiple=True, metavar="KEY=VALUE",
              help="An environment variable for the Snowflake build only (for a project that names a source database by one).")
def parity(spec_path, project_dir, scale, history, db_path, keep, connection, days, schema, report, select, exclude, renames,
           snowflake_vars, envs):
    """Build on the emulator and on real Snowflake from identical synthetic data, and compare."""
    db_path = _warehouse_dir(project_dir, db_path, keep)
    import snowflake.connector

    import contextlib

    from .dbt import DbtProject, emulator_output, engine, snowflake_output
    from .emulator import serve
    from .generate import Warehouse
    from .parity import run

    spec = Spec.load(spec_path)
    database = spec.dbt.get("database", "ANALYTICS")
    conn = snowflake.connector.connect(connection_name=connection)
    with serve(db_path=db_path) as emu:
        # (Snowflake's CURRENT_DATE is today, in its session's time zone: so is the emulator's here, or every date
        # spine would end on another day)
        from . import emulator as _emulator

        conn.cursor().execute("alter session set timezone = 'UTC'")  # (the emulator's zone; dbt's sessions too)
        _emulator.FROZEN_NOW = conn.cursor().execute("select sysdate()").fetchone()[0]
        wh = Warehouse(emu, spec, scale, freeze_clock=False)
        local = DbtProject(project_dir, emulator_output(emu.port, database))
        renamed = {a.upper(): b.upper() for a, _, b in (r.partition("=") for r in renames) if b}
        with contextlib.ExitStack() as stack:
            if engine() == 2:
                # (dbt 2.0 reaches the account through a relay that keeps the run as the emulator's: see relay.py)
                from .relay import Relay, relay_output, upstream_of

                upstream, warehouse = upstream_of(connection)
                relay = stack.enter_context(Relay(upstream, warehouse, renamed))
                remote = DbtProject(project_dir, relay_output(connection, database, relay.port), name="snowflake")
            else:
                remote = DbtProject(project_dir, snowflake_output(connection, database), name="snowflake")
            rows, found = run(conn, wh, local, remote, _start(spec, history), days, remote_schema=schema, log=click.echo,
                              select=list(select) or None, exclude=list(exclude) or None, renamed=renamed,
                              remote_vars=snowflake_vars, remote_env=dict(e.partition("=")[::2] for e in envs))
    click.echo("")
    for d in found:
        click.echo(f"DIFF {d.kind:<20} {d.node}\n     {d.detail[:400]}")
    same = sum(1 for r in rows if r.ok)
    loose = [d for d in found if d.kind == "undetermined"]
    found_real = [d for d in found if d.kind != "undetermined"]
    click.echo(f"\n{same}/{len(rows)} models built on both engines hold the same rows; {len(found_real)} difference(s)"
               + (f"; {len(loose)} model(s) whose rows the data does not determine (ties in an ordered window: "
                  "no engine gives the same rows twice)" if loose else "")
               + ("; NOT FINISHED: Snowflake stopped answering (see snowflake_unavailable above)"
                  if any(d.kind == "snowflake_unavailable" for d in found) else ""))
    if report:
        import json as _json
        Path(report).write_text(_json.dumps({"rows": [r.__dict__ for r in rows], "differences": [d.__dict__ for d in found]}, indent=1))
    sys.exit(0 if not found_real else 1)


@main.command()
@click.option("--connection", default=None, help="Record answers from this Snowflake connection into golden.json.")
def conformance(connection):
    """Score the emulator against answers recorded from real Snowflake."""
    import snowflake.connector

    from . import conformance as c
    from .emulator import serve

    if connection:
        # in UTC, the emulator's (and parity's) zone: what a TIMESTAMP_LTZ prints depends on the session's
        recorded = c.record(snowflake.connector.connect(connection_name=connection, session_parameters={"TIMEZONE": "UTC"}))
        click.echo(f"recorded {len(recorded)} cases from Snowflake")
    expected, passed, failed = c.golden(), 0, []
    with serve() as emu:
        conn = snowflake.connector.connect(**emu.connect_kwargs(database="CONFORMANCE", schema="PUBLIC"))
        for case in c.cases():
            actual = c.run(conn, case["sql"])
            if c.matches(expected[case["id"]], actual):
                passed += 1
            else:
                failed.append((case, actual))
        conn.close()
    for case, actual in failed:
        click.echo(f"DIFF {case['id']}\n  snowflake: {json.dumps(expected[case['id']])[:300]}\n  emulator:  {json.dumps(actual)[:300]}")
    click.echo(f"\n{passed}/{passed + len(failed)} cases match Snowflake")


@main.command()
@click.option("--spec", "spec_path", default="fauxflake.yml", show_default=True)
@click.option("--project-dir", default=".", show_default=True)
@click.option("--db-path", default=None, help="Where the run kept its data. Default: the project's .fauxflake/warehouse (see --keep).")
@click.option("--schema", default="CI", show_default=True)
@click.option("--limit", default=50, show_default=True, help="Rows to print.")
@click.option("-f", "--file", "sql_file", default=None, help="Read the SQL from a file ('-' for standard input).")
@click.option("-m", "--model", default=None, help="Run the compiled SQL of this model, as the last build wrote it.")
@click.argument("sql", required=False)
def query(spec_path, project_dir, db_path, schema, limit, sql_file, model, sql):
    """Run Snowflake SQL against the warehouse a previous run kept (`build --keep` or --db-path).

    The clock stands where that run left it, so CURRENT_DATE means what it meant to the models."""
    import os
    from pathlib import Path

    import snowflake.connector

    from . import emulator
    from .emulator import define_udfs
    from .emulator import serve as serve_emulator

    db_path = db_path or str(Path(project_dir) / ".fauxflake" / "warehouse")
    if not list(Path(db_path).glob("*.db")):
        raise click.ClickException(f"no warehouse in {db_path}: run `fauxflake build --keep` first")
    if model:
        found = [p for p in (Path(project_dir) / "target" / "emulator" / "compiled").rglob(f"{model}.sql")]
        if not found:
            raise click.ClickException(f"no compiled SQL for model {model!r}: build the project first")
        sql = found[0].read_text()
    elif sql_file:
        sql = sys.stdin.read() if sql_file == "-" else Path(sql_file).read_text()
    if not sql or not sql.strip():
        raise click.ClickException("nothing to run: pass SQL, --file or --model")
    spec = Spec.load(spec_path) if os.path.exists(spec_path) else None
    database = (spec.dbt.get("database") if spec else None) or "ANALYTICS"
    with serve_emulator(db_path=db_path, keep=True) as emu:
        if spec:
            define_udfs(emu, spec.udfs)
        for file in Path(db_path).glob("*.db"):
            emu.ensure_database(file.stem, schema)
        state = Path(db_path) / "fauxflake.json"
        if state.exists():  # the simulated time of the run that built this warehouse
            emulator.FROZEN_NOW = datetime.fromisoformat(json.loads(state.read_text())["now"])
        from io import StringIO

        from snowflake.connector.util_text import split_statements

        # a file may hold several statements: each is run in turn, and each result is printed
        statements = [text.strip().rstrip(";") for text, _ in split_statements(StringIO(sql), remove_comments=True)]
        statements = [text for text in statements if text.strip()] or [sql.strip().rstrip(";")]
        conn = snowflake.connector.connect(**emu.connect_kwargs(database=database, schema=schema.upper()))
        cur = conn.cursor()
        results = []
        for statement in statements:
            try:
                cur.execute(statement)
            except snowflake.connector.errors.ProgrammingError as e:
                conn.close()
                raise click.ClickException(str(e)) from e
            names = [d[0] for d in cur.description or []]
            rows = [["" if v is None else str(v) for v in row] for row in cur.fetchmany(limit)]
            results.append((names, rows, cur.fetchone() is not None))
        conn.close()
    for names, rows, more in results:
        _print_table(names, rows)
        click.echo(f"({len(rows)} row{'s' if len(rows) != 1 else ''}{', more not shown' if more else ''})")


@main.command()
@click.option("--spec", "spec_path", default="fauxflake.yml", show_default=True)
@click.option("-n", "--rows", default=5, show_default=True, help="Rows to show of each table.")
@click.argument("tables", nargs=-1)
def sample(spec_path, rows, tables):
    """Show a few generated rows of source tables, to see what their spec makes: `fauxflake sample ORDERS`.

    A table is named in full (RAW.SHOP.ORDERS) or by its last part; with none named, every table is shown.
    Nothing runs but the generator: no dbt, no Snowflake."""
    import re

    from .emulator import engine
    from .generate import Warehouse

    spec = Spec.load(spec_path)
    wanted = []
    for name in tables:
        hits = [t for t in spec.tables if t == name.upper() or t.endswith("." + name.upper())]
        if not hits:
            raise click.ClickException(f"no table {name} in {spec_path}")
        wanted += [t for t in hits if t not in wanted]
    wanted = wanted or list(spec.tables)
    needed, stack = set(wanted), list(wanted)  # (and the tables they draw values from: keys, totals)
    while stack:
        text = json.dumps(spec.tables[stack.pop()].raw, default=str).upper()
        for other in spec.tables:
            if other not in needed and re.search(rf'"{re.escape(other)}(\.\w+)?"', text):
                needed.add(other)
                stack.append(other)
    busiest = max(float((spec.tables[t].raw.get("volume") or {}).get("rows_per_day", 1000)) for t in needed)
    with engine() as emu:
        wh = Warehouse(emu, spec, min(1.0, 200.0 / max(busiest, 1.0)))
        wh.advance_to(_start(spec, 3), only=needed)
        for name in wanted:
            cur = emu.duck.execute(f"select * from {spec.tables[name].sql} limit {int(rows)}")
            names = [d[0] for d in cur.description]
            values = [["NULL" if v is None else str(v) for v in row] for row in cur.fetchall()]
            click.echo(click.style(name, bold=True))
            if len(names) > 6:  # (a wide table: one row after another, a column to a line)
                width = max(len(n) for n in names)
                for i, row in enumerate(values):
                    click.echo(f"  row {i + 1}")
                    for n, v in zip(names, row):
                        click.echo(f"    {n.ljust(width)}  {v[:100]}")
            else:
                _print_table(names, values)
            click.echo()


@main.command()
@click.option("--project-dir", default=".", show_default=True)
@click.option("--db-path", default=None, help="Where the run kept its data. Default: the project's .fauxflake/warehouse (see --keep).")
@click.option("--out", default=None, help="Where to write it. Default: repro/<model> in the project.")
@click.option("--rows", default=None, type=int, help="Keep at most so many rows of each table it reads.")
@click.argument("model")
def repro(project_dir, db_path, out, rows, model):
    """Cut one model out of a kept warehouse: its SQL and only the tables it reads.

    After `fauxflake build --keep`, `fauxflake repro my_model` writes repro/my_model/model.sql and a warehouse of a few
    tables beside it. `fauxflake query --db-path repro/my_model/warehouse -f repro/my_model/model.sql` runs the model
    again in a second, with no dbt and no project: small enough to share, or to keep as a test."""
    import shutil
    from pathlib import Path

    from . import emulator, objects

    db_path = Path(db_path or Path(project_dir) / ".fauxflake" / "warehouse")
    if not list(db_path.glob("*.db")):
        raise click.ClickException(f"no warehouse in {db_path}: run `fauxflake build --keep` first")
    manifest_path = Path(project_dir) / "target" / "emulator" / "manifest.json"
    if not manifest_path.exists():
        raise click.ClickException("no manifest: build the project first")
    manifest = json.loads(manifest_path.read_text())
    nodes, sources = manifest["nodes"], manifest.get("sources") or {}
    node = next((n for n in nodes.values() if n.get("name") == model and n["resource_type"] in ("model", "snapshot")), None)
    compiled = next(iter((Path(project_dir) / "target" / "emulator" / "compiled").rglob(f"{model}.sql")), None)
    if node is None or compiled is None:
        raise click.ClickException(f"no compiled SQL for model {model!r}: build the project first")

    def name(n: dict) -> str:
        if n.get("relation_name"):
            return ".".join(part.strip('"') for part in n["relation_name"].split(".")).upper()
        return f'{n["database"]}.{n["schema"]}.{n.get("identifier") or n["name"]}'.upper()

    reads, stack = set(), list(node["depends_on"]["nodes"])
    while stack:  # (an ephemeral model is written into the SQL: what it reads is read)
        uid = stack.pop()
        parent = nodes.get(uid) or sources.get(uid)
        if parent is None:
            continue
        if (parent.get("config") or {}).get("materialized") == "ephemeral":
            stack += parent["depends_on"]["nodes"]
        else:
            reads.add(name(parent))
    # and the tables the SQL names itself: its own (an incremental model reads what it built before), and those a
    # model reads by a written-out name, which dbt does not list
    named = set()
    try:
        import sqlglot
        from sqlglot import exp

        for table in sqlglot.parse_one(compiled.read_text(), dialect="snowflake").find_all(exp.Table):
            if table.catalog and table.db:
                named.add(f"{table.catalog}.{table.db}.{table.name}".upper())
    except Exception:  # noqa: BLE001, S110 - SQL sqlglot cannot read: what dbt lists is still copied
        pass
    target = Path(out or Path(project_dir) / "repro" / model)
    shutil.rmtree(target / "warehouse", ignore_errors=True)
    (target / "warehouse").mkdir(parents=True)
    (target / "model.sql").write_text(compiled.read_text().strip() + "\n")
    for side in ("fauxflake.json", objects.FUNCTIONS_FILE):
        if (db_path / side).exists():
            shutil.copy(db_path / side, target / "warehouse" / side)
    copied = {}
    with emulator.serve(db_path=str(db_path), keep=True) as emu:
        for file in db_path.glob("*.db"):
            emu.ensure_database(file.stem, "PUBLIC")
        there = {".".join(r).upper() for r in emu.duck.execute(
            "select table_catalog, table_schema, table_name from information_schema.tables").fetchall()}
        for fq in sorted(reads | (named & there)):
            db, schema, table = fq.split(".")
            alias = f"repro_{db}".lower()
            if alias not in {r[0] for r in emu.duck.execute("select database_name from duckdb_databases()").fetchall()}:
                emu.duck.execute(f"attach '{target / 'warehouse' / (db.upper() + '.db')}' as {alias}")
            emu.duck.execute(f'create schema if not exists {alias}."{schema.upper()}"')
            limit = f" limit {int(rows)}" if rows else ""
            try:
                emu.duck.execute(f'create or replace table {alias}."{schema.upper()}"."{table.upper()}" as '
                                 f'select * from "{db.upper()}"."{schema.upper()}"."{table.upper()}"{limit}')
            except Exception as e:  # noqa: BLE001 - named, and the rest still copied
                click.echo(f"  could not copy {fq}: {str(e).splitlines()[0]}", err=True)
                continue
            (copied[fq],) = emu.duck.execute(f'select count(*) from {alias}."{schema.upper()}"."{table.upper()}"').fetchone()
        for alias in {f"repro_{fq.split('.')[0]}".lower() for fq in copied}:
            emu.duck.execute(f"detach {alias}")
    for fq, n in copied.items():
        click.echo(f"  {fq}: {n:,} rows")
    click.echo(f"wrote {target}: model.sql and {len(copied)} table(s). Run it again with:\n"
               f"  fauxflake query --db-path {target / 'warehouse'} -f {target / 'model.sql'}")


def _print_table(names: list[str], rows: list[list[str]]) -> None:
    widths = [min(60, max(len(n), *(len(r[i]) for r in rows))) if rows else len(n) for i, n in enumerate(names)]
    click.echo("  ".join(n.ljust(w) for n, w in zip(names, widths)))
    click.echo("  ".join("-" * w for w in widths))
    for row in rows:
        click.echo("  ".join(v[:60].ljust(w) for v, w in zip(row, widths)))


@main.command()
@click.option("--spec", "spec_path", default="fauxflake.yml", show_default=True)
@click.option("--project-dir", default=".", show_default=True)
@click.option("--db-path", default=None, help="Where the run kept its data. Default: the project's .fauxflake/warehouse (see --keep).")
@click.option("--all", "every", is_flag=True, help="Every model that came out empty although what it reads has rows.")
@click.option("--unique", "unique", default=None, help="A column that should be unique in the model (or several, comma-separated, unique together): say where it comes to repeat.")
@click.argument("models", nargs=-1)
def why(spec_path, project_dir, db_path, every, unique, models):
    """Say where a model's rows stop: `fauxflake why my_model` after `fauxflake build --keep`.

    A model that builds with no rows passes its tests and proves little. This names the CTE and, in it,
    the join, WHERE condition, FLATTEN or QUALIFY that keeps nothing, with what the columns involved hold.
    With --unique COLUMN it says instead where that column's values come to repeat: the join that pairs a
    row with several, or the relation that already holds a value twice."""
    import os
    from pathlib import Path

    from . import emulator
    from . import why as explain
    from .emulator import define_udfs
    from .emulator import serve as serve_emulator

    db_path = db_path or str(Path(project_dir) / ".fauxflake" / "warehouse")
    if not list(Path(db_path).glob("*.db")):
        raise click.ClickException(f"no warehouse in {db_path}: run `fauxflake build --keep` first")
    manifest_path = Path(project_dir) / "target" / "emulator" / "manifest.json"
    if not manifest_path.exists():
        raise click.ClickException("no build to look at: run `fauxflake build --keep` first")
    nodes = json.loads(manifest_path.read_text())["nodes"]
    built = {n["name"]: n for n in nodes.values() if n.get("resource_type") in ("model", "snapshot") and n.get("relation_name")}
    unknown = [m for m in models if m not in built]
    if unknown:
        raise click.ClickException(f"no model named {', '.join(unknown)} in the last build")
    if not models and not every:
        raise click.ClickException("which model? Name one or more, or pass --all")
    spec = Spec.load(spec_path) if os.path.exists(spec_path) else None
    empty = 0
    with serve_emulator(db_path=db_path, keep=True) as emu:
        if spec:
            define_udfs(emu, spec.udfs)
        for file in Path(db_path).glob("*.db"):
            emu.ensure_database(file.stem, "CI")
        state = Path(db_path) / "fauxflake.json"
        if state.exists():
            emulator.FROZEN_NOW = datetime.fromisoformat(json.loads(state.read_text())["now"])

        def rows(node) -> int | None:  # noqa: ANN001
            try:
                return emu.duck.execute(f"select count(*) from {node['relation_name']}").fetchone()[0]
            except Exception:  # noqa: BLE001 - not built
                return None

        counts = {name: rows(node) for name, node in built.items()} if every else {m: rows(built[m]) for m in models}
        by_id = {n["unique_id"]: n["name"] for n in built.values()}
        reads_data: dict[str, bool] = {}

        def from_sources(uid: str) -> bool:
            """Whether a source is anywhere behind the model. One that reads none (a check of the project's own
            graph, a list written into the SQL) holds what it holds whatever the data is."""
            if uid not in reads_data:
                reads_data[uid] = False  # guards against a cycle
                parents = (nodes.get(uid) or {}).get("depends_on", {}).get("nodes", [])
                reads_data[uid] = any(p.startswith("source.") or from_sources(p) for p in parents)
            return reads_data[uid]

        apart = 0
        for name in (models or sorted(n for n, c in counts.items() if c == 0)):
            node = built[name]
            if counts.get(name) is None:
                click.echo(f"{name}: not in the warehouse (it failed, or was not built)")
                continue
            if unique:
                compiled = manifest_path.parent / "compiled" / node["package_name"] / node["original_file_path"]
                sql = (node.get("compiled_code") or (compiled.read_text() if compiled.exists() else "")).strip().rstrip(";")
                conn = emu._fs.connect(database=node["database"], schema=node["schema"])
                try:
                    click.echo(f"{name}: " + explain.explain_duplicates(conn.cursor(), sql, unique).text())
                finally:
                    conn.close()
                continue
            if counts[name]:
                click.echo(f"{name}: {counts[name]:,} row(s)")
                continue
            parents = [by_id[p] for p in node["depends_on"]["nodes"] if p in by_id]
            if every and any(counts.get(p) == 0 for p in parents):
                continue  # empty because a model before it is: that one is reported
            if every and not from_sources(node["unique_id"]):
                apart += 1
                click.echo(f"{name}: no rows, and it reads no source: it is empty for what the project is, not for the data")
                continue
            compiled = manifest_path.parent / "compiled" / node["package_name"] / node["original_file_path"]
            sql = (node.get("compiled_code") or (compiled.read_text() if compiled.exists() else "")).strip().rstrip(";")
            if not sql:
                click.echo(f"{name}: no compiled SQL")
                continue
            empty += 1
            conn = emu._fs.connect(database=node["database"], schema=node["schema"])
            try:
                click.echo(f"{name}: no rows; " + explain.explain(conn.cursor(), sql).text())
            finally:
                conn.close()
    if every:
        without = sum(1 for name, c in counts.items() if c == 0 and not from_sources(built[name]["unique_id"]))
        click.echo(f"{empty} model(s) are where rows stop; {sum(1 for c in counts.values() if c == 0)} of {len(counts)} are empty"
                   + (f" ({without} of them read no source data)" if without else ""))


def _selectors(select: tuple[str, ...]) -> list[str] | None:
    """`-s a -s "b c"` as dbt's `--select a b c`."""
    return [part for s in select for part in s.split()] or None


@main.command()
@click.option("--spec", "spec_path", default="fauxflake.yml", show_default=True)
@click.option("--project-dir", default=".", show_default=True)
@click.option("--database", default="ANALYTICS", show_default=True, help="Database dbt builds into.")
@click.option("--force", is_flag=True, help="Overwrite an existing spec.")
@click.option("--fit/--no-fit", default=True, show_default=True,
              help="Try the spec out (run the models, build the project) and learn from what fails.")
@click.option("--fit-tests", is_flag=True,
              help="Also fit the data to the tests that fail on it (unique keys, accepted values, singular tests); by default they are reported.")
@click.option("--select", "-s", "select", multiple=True,
              help="Fit only these models (dbt's selector syntax, repeatable) and what they read: quicker on a large project.")
@click.option("--split", is_flag=True,
              help="Keep the source tables in a fauxflake/ folder beside the spec, a file to each dbt source.")
def init(spec_path, project_dir, database, force, fit, fit_tests, select, split):
    """Write a spec from the dbt project itself, then fit it until the project builds.
    Needs no Snowflake access."""
    from pathlib import Path

    import os

    if fit_tests:
        os.environ["FAUXFLAKE_FIT_TESTS"] = "1"

    from .dbt import DbtProject, emulator_output
    from .emulator import serve
    from .init import SelectsNothing, production_target, write_spec

    path = Path(spec_path)
    if path.exists() and not force:
        raise click.ClickException(f"{path} already exists (use --force to overwrite)")
    import tempfile

    if not os.environ.get("FAUXFLAKE_TARGET") and production_target(project_dir):
        os.environ["FAUXFLAKE_TARGET"] = production_target(project_dir)

    # on disk, so that a project with thousands of models is bounded by DuckDB's buffer pool, not by RAM
    with tempfile.TemporaryDirectory(prefix="fauxflake-") as scratch, serve(db_path=scratch if fit else None) as emu:
        emulator_temp(scratch)
        try:
            notes = write_spec(DbtProject(project_dir, emulator_output(emu.port, database)), path, database, emu,
                               fit=fit, log=click.echo, select=_selectors(select), split=split)
        except SelectsNothing as e:
            raise click.ClickException(str(e)) from None
    spec = Spec.load(path)
    click.echo(f"wrote {path}: {len(spec.tables)} source tables, "
               f"{sum(len(t.columns) for t in spec.tables.values())} columns")
    for note in notes:
        click.echo(f"  note: {note}")
    if len(spec.tables) > 100 and not split:
        click.echo(f"  note: {len(spec.tables)} source tables in one file: `fauxflake fit --split` keeps them in a fauxflake/ "
                   "folder, a file to each dbt source, and `fit --select` fits a part of the project at a time")
    click.echo("next: fauxflake build")


@main.command()
@click.option("--spec", "spec_path", default="fauxflake.yml", show_default=True)
@click.option("--project-dir", default=".", show_default=True)
@click.option("--fit-tests", is_flag=True,
              help="Also fit the data to the tests that fail on it (unique keys, accepted values, singular tests); by default they are reported.")
@click.option("--select", "-s", "select", multiple=True,
              help="Fit only these models (dbt's selector syntax, repeatable) and what they read: quicker on a large project.")
@click.option("--split", is_flag=True,
              help="Keep the source tables in a fauxflake/ folder beside the spec, a file to each dbt source.")
def fit(spec_path, project_dir, fit_tests, select, split):
    """Bring the spec up to date with the project. Keeps what you edited.

    New sources and columns the models read are added, then the project is run on generated
    data and the spec learns from what fails, as `init` does the first time."""
    from pathlib import Path

    from .dbt import DbtProject, emulator_output
    from .emulator import serve
    from .init import SelectsNothing, update_spec

    path = Path(spec_path)
    if not path.exists():
        raise click.ClickException(f"{path} does not exist: run `fauxflake init` first")
    import tempfile

    import os

    from .init import production_target

    if fit_tests:
        os.environ["FAUXFLAKE_FIT_TESTS"] = "1"
    database = Spec.load(path).dbt.get("database", "ANALYTICS")  # also takes the target the spec records
    if not os.environ.get("FAUXFLAKE_TARGET") and production_target(project_dir):
        os.environ["FAUXFLAKE_TARGET"] = production_target(project_dir)  # the same target `init` fitted
    with tempfile.TemporaryDirectory(prefix="fauxflake-") as scratch, serve(db_path=scratch) as emu:
        emulator_temp(scratch)
        try:
            notes = update_spec(DbtProject(project_dir, emulator_output(emu.port, database)), path, database, emu, log=click.echo,
                                select=_selectors(select), split=split)
        except SelectsNothing as e:
            raise click.ClickException(str(e)) from None
    spec = Spec.load(path)
    click.echo(f"updated {path}: {len(spec.tables)} source tables, {sum(len(t.columns) for t in spec.tables.values())} columns")
    for note in notes:
        click.echo(f"  note: {note}")


@main.command(context_settings={"ignore_unknown_options": True})
@with_common
@click.option("--base", default="origin/main", show_default=True, help="Git ref to compare the working tree against.")
@click.option("--output", default=None, help="Also write the Markdown report to this file.")
@click.option("--fail-on-change", is_flag=True, help="Exit 1 when any model output changed.")
@click.argument("dbt_args", nargs=-1, type=click.UNPROCESSED)
def diff(spec_path, project_dir, scale, history, db_path, keep, base, output, fail_on_change, dbt_args):
    """Build a base ref and the working tree on identical data and report what changed."""
    db_path = _warehouse_dir(project_dir, db_path, keep)
    from pathlib import Path

    from .diff import markdown, run
    from .emulator import serve
    from .generate import Warehouse

    spec = Spec.load(spec_path)
    with serve() as emu:
        wh = Warehouse(emu, spec, scale)
        rows = sum(wh.advance_to(_start(spec, history)).values())
        diffs = run(emu, Path(project_dir).resolve(), base, spec.dbt.get("database", "ANALYTICS"),
                    list(dbt_args), log=lambda m: click.echo(m, err=True))
    report = markdown(diffs, base, rows)
    click.echo(report)
    if output:
        Path(output).write_text(report + "\n")
    if fail_on_change and any(d.status != "same" for d in diffs):
        sys.exit(1)


@main.command(context_settings={"ignore_unknown_options": True})
@with_common
@click.option("--days", default=7, show_default=True, help="Simulated days per scenario.")
@click.option("--only", multiple=True, help="Scenario name; repeat to run several. Default: all.")
@click.argument("dbt_args", nargs=-1, type=click.UNPROCESSED)
def scenarios(spec_path, project_dir, scale, history, db_path, keep, days, only, dbt_args):
    """Replay bad days (late data, duplicates, nulls, spikes, outages) and report what happens."""
    db_path = _warehouse_dir(project_dir, db_path, keep)
    import contextlib
    import io

    from .dbt import DbtProject, emulator_output
    from .emulator import serve
    from .generate import SCENARIOS, Warehouse, scenario
    from .simulate import simulate as run

    spec = Spec.load(spec_path)
    _placeholder_lateness(spec)
    start = _start(spec, history)
    needed: set[str] | None = None  # (resolved once, by the first scenario's project)
    silent = False
    click.echo(f"{'scenario':<17} {'verdict':<16} detail")
    for name in only or SCENARIOS:
        failures: list = []
        sc = scenario(name, (start + timedelta(days=1)).date())
        with serve() as emu:
            wh = Warehouse(emu, spec, scale, sc)
            project = DbtProject(project_dir, emulator_output(emu.port, spec.dbt.get("database", "ANALYTICS")))
            if needed is None and dbt_args:
                needed = _selected_tables(project, spec, dbt_args) or set(spec.tables)
            wh.only = needed if needed and len(needed) < len(spec.tables) else None
            with contextlib.redirect_stdout(io.StringIO()):  # dbt's own output for failing runs
                drifts = run(wh, project, start, days, 24, list(dbt_args), log=lambda *_: None, failures=failures)
        drifted = [d.model for d in drifts if not d.ok]
        if drifted and not failures:
            verdict, detail, silent = "SILENT DRIFT", "wrong data, no test failed: " + ", ".join(drifted), True
        elif failures:
            verdict = "caught"
            detail = f"dbt build failed on {len(failures)} of {days} days" + (f"; drift in {', '.join(drifted)}" if drifted else "")
        else:
            verdict, detail = "survived", "builds passed, incrementals match a full refresh"
        click.echo(f"{name:<17} {verdict:<16} {detail}")
    if silent:
        sys.exit(1)


@main.command()
@with_common
def dev(spec_path, project_dir, scale, history, db_path, keep):
    """Rebuild on save and show how the output differs from the last commit."""
    db_path = _warehouse_dir(project_dir, db_path, keep)
    from pathlib import Path

    from .dev import DevSession
    from .emulator import serve
    from .generate import Warehouse

    spec = Spec.load(spec_path)
    with serve() as emu:
        rows = sum(Warehouse(emu, spec, scale).advance_to(_start(spec, history)).values())
        click.echo(f"generated {rows:,} source rows")
        session = DevSession(emu, Path(project_dir), spec.dbt.get("database", "ANALYTICS"), log=click.echo)
        try:
            session.start()
            session.watch()
        finally:
            session.close()


@main.command()
@click.option("--spec", "spec_path", default="fauxflake.yml", show_default=True)
@click.option("--project-dir", default=".", show_default=True)
def check(spec_path, project_dir):
    """Verify the spec still covers every source column the project reads."""
    from .dbt import DbtProject, emulator_output
    from .emulator import serve
    from .init import check as find_problems
    from .init import project_functions, unknown_functions

    spec = Spec.load(spec_path)
    database = spec.dbt.get("database", "ANALYTICS")
    with serve() as emu:
        project = DbtProject(project_dir, emulator_output(emu.port, database))
        manifest = project.compile()  # (a model whose Jinja needs data to compile fails alone, as in `init`)
        made = project_functions(manifest)
        unknown = [name for name in unknown_functions(manifest, emu) if name not in spec.udfs and name not in made]
    problems = find_problems(manifest, spec, database)
    problems += [f"{name}(): not a function the emulator knows, add a stand-in under `udfs` in the spec" for name in unknown]
    for problem in problems:
        click.echo(problem)
    click.echo(f"{len(problems)} problem{'s' if len(problems) != 1 else ''}")
    sys.exit(1 if problems else 0)
