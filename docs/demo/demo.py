"""The live demo's Python side, run in the browser by Pyodide (see worker.js): fauxflake generates the tables a
spec describes, and Snowflake SQL runs against them. The same code as the CLI: the emulator without its HTTP endpoint,
on the DuckDB that Pyodide ships."""

from __future__ import annotations

import datetime as dt
import decimal
import json
import time
from io import StringIO

import duckdb
import yaml

if not hasattr(duckdb, "ResourceInUseException"):  # (fakesnow names it; the DuckDB Pyodide ships is older)
    duckdb.ResourceInUseException = type("ResourceInUseException", (duckdb.Error,), {})

from fauxflake import emulator  # noqa: E402
from fauxflake.generate import Warehouse  # noqa: E402
from fauxflake.spec import Spec  # noqa: E402

MAX_ROWS_SHOWN = 500
MAX_ROWS_GENERATED = 200_000


class Session:
    def __init__(self) -> None:
        self._engine = None
        self.emu = None
        self.spec: Spec | None = None
        self.database = self.schema = None

    def close(self) -> None:
        if self._engine is not None:
            self._engine.__exit__(None, None, None)
        self._engine = self.emu = None

    def generate(self, text: str) -> dict:
        began = time.perf_counter()
        raw = yaml.safe_load(text)
        if not isinstance(raw, dict) or not raw.get("tables"):
            raise ValueError("the spec needs a `tables:` entry with at least one table")
        raw.setdefault("start", "2025-01-01")
        spec = Spec.from_raw(raw, "/demo")
        days = int(spec.history or 30)
        expected = sum(float((t.raw.get("volume") or {}).get("rows_per_day", 1000)) for t in spec.tables.values()) * days
        if expected > MAX_ROWS_GENERATED:
            raise ValueError(f"that is about {int(expected):,} rows; the demo makes at most {MAX_ROWS_GENERATED:,}. "
                             "Lower `rows_per_day` or `history`.")
        self.close()
        self._engine = emulator.engine()
        self.emu = self._engine.__enter__()
        self.spec = spec
        end = dt.datetime.combine(spec.start, dt.time.min) + dt.timedelta(days=days)
        try:
            counts = Warehouse(self.emu, spec, 1.0).advance_to(end)
        except Exception:
            self.close()  # (nothing half made is left to query)
            raise
        emulator.FROZEN_NOW = end  # CURRENT_DATE is the day the history ends, as for a model built then
        first = next(iter(spec.tables))
        self.database, self.schema, _ = first.split(".")
        return {"tables": [{"name": name, "rows": int(n)} for name, n in counts.items()],
                "now": end.isoformat(sep=" "), "seconds": round(time.perf_counter() - began, 2)}

    def run(self, sql: str) -> dict:
        if self.emu is None:
            raise ValueError("generate the data first")
        from snowflake.connector.util_text import split_statements

        statements = [s for s, _ in split_statements(StringIO(sql), remove_comments=True) if s.strip()]
        if not statements:
            raise ValueError("nothing to run")
        conn = self.emu._fs.connect(database=self.database, schema=self.schema)
        cur = conn.cursor()
        began = time.perf_counter()
        try:
            for statement in statements:
                cur.execute(statement)
            columns = [{"name": d.name, "type": getattr(d, "type_name", "")} for d in (cur.description or [])]
            rows = cur.fetchmany(MAX_ROWS_SHOWN + 1)
            ran = getattr(cur, "_last_sql", None)
        finally:
            seconds = time.perf_counter() - began
            conn.close()
        more = len(rows) > MAX_ROWS_SHOWN
        return {"columns": columns, "rows": [[_shown(v) for v in row] for row in rows[:MAX_ROWS_SHOWN]], "more": more,
                "statements": len(statements), "seconds": round(seconds, 3), "duckdb": ran}


def _shown(value: object) -> str | None:
    """A value as Snowflake's worksheet writes it."""
    if value is None:
        return None
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, float):
        return format(value, ".15g") if value == value else "NaN"
    if isinstance(value, decimal.Decimal):
        return format(value, "f")
    if isinstance(value, dt.datetime):
        return value.isoformat(sep=" ", timespec="milliseconds")
    if isinstance(value, (dt.date, dt.time)):
        return value.isoformat()
    if isinstance(value, (bytes, bytearray)):
        return value.hex().upper()
    if isinstance(value, (list, dict)):
        return json.dumps(value)
    return str(value)


SESSION = Session()


def handle(kind: str, payload: str) -> str:
    """One request from the page, answered as JSON: {ok, result} or {ok: false, error}."""
    try:
        result = SESSION.generate(payload) if kind == "generate" else SESSION.run(payload)
        return json.dumps({"ok": True, "result": result})
    except yaml.YAMLError as e:
        return json.dumps({"ok": False, "error": f"the spec is not valid YAML: {e}"})
    except Exception as e:  # noqa: BLE001 - shown to the person, as Snowflake would show it
        return json.dumps({"ok": False, "error": str(e) or type(e).__name__})
