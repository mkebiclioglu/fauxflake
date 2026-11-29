"""Let simulated time pass and check that incremental models stay correct.

Run the project day after day while new, late and updated rows keep arriving,
then rebuild everything from scratch and compare. Any difference means an
incremental model has drifted from what a full refresh would produce: the class
of bug that only shows up in production, weeks after the merge.
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from datetime import datetime, timedelta

from . import emulator, objects
from .dbt import DbtProject, selectors_in
from .emulator import Emulator
from .generate import Warehouse


@dataclass
class Drift:
    model: str
    incremental_rows: int
    rebuilt_rows: int
    only_incremental: int
    only_rebuilt: int

    @property
    def ok(self) -> bool:
        return self.only_incremental == 0 and self.only_rebuilt == 0


ASIDE = "FX_SIMULATE"  # the schema the incremental results are kept in while the full refresh runs


def _relation(node: dict) -> str:
    return node.get("relation_name") or f'{node["database"]}.{node["schema"]}.{node.get("alias") or node["name"]}'


def incremental(project: DbtProject, picked: set[str] | None) -> dict[str, dict]:
    """The incremental models the run is about (those a selection picked), by unique id, as the last build placed them."""
    return {n["unique_id"]: n for n in project.incremental_models() if picked is None or n["unique_id"] in picked}


def keep_aside(emu: Emulator, models: dict[str, dict], log=print) -> dict[str, str]:  # noqa: ANN001
    """A copy of each incremental model's table, made before the full refresh: a project whose models go to a schema of
    their own (a generate_schema_name that ignores the target) rebuilds them in the same place."""
    cur, kept = emu.cursor(), {}
    for uid, node in models.items():
        aside = f'"{node["database"].strip(chr(34)).upper()}"."{ASIDE}"."{uid.split(".", 1)[1].replace(".", "__").upper()}"'
        try:
            emu.ensure_database(node["database"].strip('"').upper(), ASIDE)
            cur.execute(f"create or replace table {aside} as select * from {_relation(node)}")
            kept[uid] = aside
        except Exception as e:  # noqa: BLE001 - one model that cannot be read is named, the rest are compared
            log(f"could not keep {node['name']} to compare: {str(e).splitlines()[0][:200]}")
    return kept


def compare(emu: Emulator, kept: dict[str, str], rebuilt: dict[str, dict], log=print) -> list[Drift]:  # noqa: ANN001
    """Each kept incremental result against the same model built from scratch, wherever the full refresh put it."""
    cur, out = emu.cursor(), []
    for uid, a in kept.items():
        node = rebuilt.get(uid)
        if node is None:
            continue
        b = _relation(node)
        try:
            row = cur.execute(f"""
                select (select count(*) from {a}), (select count(*) from {b}),
                       (select count(*) from (select * from {a} except all select * from {b})),
                       (select count(*) from (select * from {b} except all select * from {a}))
            """).fetchone()
        except Exception as e:  # noqa: BLE001
            log(f"could not compare {node['name']}: {str(e).splitlines()[0][:200]}")
            continue
        out.append(Drift(node["name"], *row))
    return out


def check_snapshots(emu: Emulator, project: DbtProject) -> list[Drift]:
    """After many runs a snapshot must still hold one current row per key and no overlapping
    validity windows. Reported in the same shape as model drift: the two counts are keys with
    several current rows, and versions that overlap the next one."""
    cur, out = emu.cursor(), []
    for node in project.snapshots():
        rel = f'{node["database"]}.{node["schema"]}.{node.get("alias") or node["name"]}'
        key = node["config"].get("unique_key")
        keys = ", ".join(f'"{k.upper()}"' for k in ([key] if isinstance(key, str) else key or []))
        if not keys:
            continue
        rows, current, overlaps = cur.execute(f"""
            with v as (select *, lead(DBT_VALID_FROM) over (partition by {keys} order by DBT_VALID_FROM) as _next from {rel})
            select (select count(*) from {rel}),
                   (select count(*) from (select {keys} from {rel} where DBT_VALID_TO is null group by all having count(*) > 1)),
                   (select count(*) from v where _next is not null and (DBT_VALID_TO is null or DBT_VALID_TO > _next))
        """).fetchone()
        out.append(Drift(f"{node['name']} (snapshot)", rows, rows, current, overlaps))
    return out


def simulate(wh: Warehouse, project: DbtProject, start: datetime, days: int, step_hours: float = 24,
             dbt_args: list[str] | None = None, log=print, failures: list[datetime] | None = None,
             hours: tuple[int, int] | None = None) -> list[Drift]:
    """With `failures`, a failing dbt build is recorded there instead of ending the run. With `hours` (first, last),
    dbt runs only in those hours of the day, as a schedule that leaves the night out does: rows that land late have
    the night to catch up."""
    dbt_args = dbt_args or []
    given = list(dbt_args)  # (the full refresh below picks its own resource types)
    if failures is None and "--exclude-resource-type" not in dbt_args:
        # (what is compared is the models: a test about production data that fails on generated data would end the run
        # before anything is compared. `scenarios` keeps the tests: one that fails is how a bad day is caught)
        dbt_args = [*dbt_args, "--exclude-resource-type", "test", "unit_test"]
        log("tests are left out of the steps (`fauxflake build` runs them): what is compared is the incremental models")
    t0 = time.time()
    counts = wh.advance_to(start)
    log(f"{start:%Y-%m-%d %H:%M}  loaded {sum(counts.values()):>12,} rows  ({time.time() - t0:.1f}s)")
    if not project.invoke(["build", *dbt_args]):
        raise SystemExit("dbt build failed on the initial load")

    steps = round(days * 24 / step_hours)
    for i in range(1, steps + 1):
        now = start + timedelta(hours=step_hours * i)
        if hours and not (hours[0] <= now.hour <= hours[1] if hours[0] <= hours[1] else now.hour >= hours[0] or now.hour <= hours[1]):
            continue  # (no run at this hour: the rows that land meanwhile are there for the next one)
        t0 = time.time()
        counts = wh.advance_to(now)
        # Snowflake's scheduler would have fired every resumed task by now: run each once per step
        ran = objects.run_due_tasks(wh.emu, wh.spec.dbt.get("database", "ANALYTICS"))
        if ran:
            log(f"{now:%Y-%m-%d %H:%M}  ran task(s): {', '.join(ran)}")
        t1, sent = time.time(), emulator.STATEMENTS[0]
        if not project.invoke(["build", *dbt_args], quiet=True):
            if failures is None:
                raise SystemExit(f"dbt build failed at simulated time {now}")
            failures.append(now)
        # (the statements dbt sent: a macro that loops over periods sends many, and each costs some milliseconds)
        log(f"{now:%Y-%m-%d %H:%M}  +{sum(counts.values()):>11,} rows  "
            f"(generate {t1 - t0:.1f}s, dbt {time.time() - t1:.1f}s, {emulator.STATEMENTS[0] - sent:,} statements)")

    # the incremental models the run is about: those the selection picked (`-s fct_events+`), all of them otherwise
    chosen = selectors_in(given)
    picked = project.select(chosen) if chosen else None
    models = incremental(project, picked)
    kept = keep_aside(wh.emu, models, log)
    snapshots = check_snapshots(wh.emu, project)  # (before the refresh below, which leaves them as they are)
    log("rebuilding from scratch to compare ...")
    # snapshots keep history that cannot be rebuilt, so they are left alone here and checked separately
    rebuild = ["build", "--full-refresh", "--resource-type", "model", "--resource-type", "seed"]
    if not project.invoke([*rebuild, *given], schema="CI_REBUILD", quiet=True):
        raise SystemExit("dbt full refresh failed")
    rebuilt = {n["unique_id"]: n for n in project.incremental_models()}
    return compare(wh.emu, kept, rebuilt, log) + snapshots
