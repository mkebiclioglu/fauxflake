"""Teach a spec what reading the SQL could not tell, by trying the project out.

`init` reads the project's SQL to find each source's columns and types. That misses whatever
is only implied: a source read with `select *` and used three models later, a text column that
is summed, a column that must be unique because a test says so. `fit` finds those the way a
person would: run it, read the error, fix the spec, run it again.

Two loops, cheap one first:

* `learn_from_models` runs every compiled model straight on the emulator against a few
  generated rows. "Table X does not have a column named Y" adds Y to the source behind X;
  "Could not convert string 'amount_3fa2' to DOUBLE" retypes the column that produced the value.
* `learn_from_build` runs the real `dbt build` and reads `run_results.json`: models that only
  compile once their parents exist, and the tests (`unique`, `not_null`, `accepted_values`).

Nothing here hides a failure: what cannot be fixed by editing the spec is reported as it is.
"""

from __future__ import annotations

import contextlib
import copy
import graphlib
import json
import os
import re
import zlib
import threading
import time
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Callable

import sqlglot
from sqlglot import exp

from . import emulator
from .init import address_emails, follow_categories, guess, periods_have_length, unique_together, within_bounds
from .spec import column_name, quoted

Log = Callable[[str], None]

_MISSING = [
    re.compile(r'(?:Table|Values list) "(?P<table>[^"]+)" does not have a column named "(?P<col>[^"]+)"'),
    re.compile(r'Referenced column "(?P<col>[^"]+)" not found in FROM clause'),
    re.compile(r'Referenced column "?(?P<col>[^"\s]+)"? not found in FROM clause'),
    re.compile(r'Referenced column "(?P<col>[^"]+)" was not found because the FROM clause is missing'),
    re.compile(r'Column "(?P<col>[^"]+)" referenced that exists in the SELECT clause'),
    re.compile(r'Alias with name "+(?P<col>[^"]+)"+ exists, but aliases cannot be used'),
    re.compile(r'Column "(?P<col>[^"]+)" in EXCLUDE list not found'),
    # Snowflake's words, which the emulator gives for a name no relation of the query has (semantics: `where`)
    re.compile(r"invalid identifier '\"?(?P<col>[^'\"]+)\"?'"),
    re.compile(r'Referenced table "(?P<table>[^"]+)" not found!?\s+Candidate tables: (?P<cands>[^\n]+)\n\n?LINE \d+:[^\n]*?(?P=table)\.(?P<col>\w+)', re.S),
]
_CONVERT = [
    (re.compile(r"Could not convert string '(?P<value>[^']*)' to (?P<type>[A-Z0-9]+)"), None),
    (re.compile(r'Could not convert string "(?P<value>[^"]*)" to (?P<type>[A-Z0-9]+)'), None),
    (re.compile(r'(?P<type>date|timestamp|time) field (?:format|value out of range): "(?P<value>[^"]*)"'), None),
    (re.compile(r"""Malformed JSON.*?Input: "?(?P<value>[^"\n]*)""", re.S), "VARIANT"),
    (re.compile(r'Expected (?P<type>ARRAY|OBJECT), but got \w+: "?(?P<value>[^"\n]*)"?'), None),
    (re.compile(r'''Could not parse string "(?P<value>[^"]*)" according to format'''), "TIMESTAMP"),
    (re.compile(r"""Failed to cast value: Could not convert string '(?P<value>[^']*)' to (?P<type>[A-Z0-9]+)"""), None),
]
_NO_TABLE = re.compile(r'Table with name "?(?:[\w$]+\.)*(?P<name>[\w$]+)"? does not exist')
_FROM_COLUMN = re.compile(r"when casting from source column \"?([\w$][\w$ ()/.#%&-]*?)\"?\s*(?:$|\n)")
_BAD_CAST = re.compile(r"Unimplemented type for cast \((?P<from>[\w ]+?) -> (?P<to>[\w(), ]+?)\)")
_NO_FUNCTION = re.compile(r"No function matches the given name and argument types '(?P<name>\w+)\((?P<types>[^']*)\)'")
_TEMPORAL = {"epoch", "epoch_ms", "date_part", "datepart", "extract", "year", "month", "day", "hour", "minute", "second",
             "dayofweek", "dayofyear", "week", "quarter", "last_day", "dayname", "monthname"}
# `invalid type [_FS_GLOBAL.MAIN._SF_INT(UPDATED)] for parameter 'TO_NUMBER'` (semantics.refused_conversions): the column
_REFUSED_TYPE = re.compile(r"invalid type \[(?:[\w$.]*\()*(?:\w+\.)*(?P<col>\"[^\"]+\"|[A-Za-z_][\w$]*)(?: AS [\w ]+(?:\([\d, ]+\))?)?\)*\] "
                           r"for parameter '(?P<fn>\w+)'")
_NUMERIC = {"abs", "round", "floor", "ceil", "sqrt", "ln", "log", "exp", "power", "sign"}
_NOT_STRUCT = re.compile(r"""Cannot extract field '(?P<field>[^']+)' from expression "(?P<col>[^"]+)" because it is not a struct""")
_HINTS = {"INT8": "BIGINT", "INT16": "BIGINT", "INT32": "BIGINT", "INT64": "BIGINT", "INT128": "BIGINT", "UINT8": "BIGINT",
          "UINT16": "BIGINT", "UINT32": "BIGINT", "UINT64": "BIGINT", "HUGEINT": "BIGINT", "BIGINT": "BIGINT", "INTEGER": "BIGINT",
          "DOUBLE": "DOUBLE", "FLOAT": "DOUBLE", "DECIMAL": "DOUBLE", "BOOL": "BOOLEAN", "BOOLEAN": "BOOLEAN", "DATE": "DATE",
          "TIMESTAMP": "TIMESTAMP", "TIME": "TIMESTAMP", "VARIANT": "VARIANT", "ARRAY": "ARRAY", "OBJECT": "VARIANT"}
def system_columns(fq: str, read: list[str]) -> dict[str, dict]:
    """Generators for a relation nobody declared: a Snowflake system view (SNOWFLAKE.ACCOUNT_USAGE...) has its real
    columns and types, and fills some as Snowflake does (see catalog.habits); any other is guessed from the names read."""
    from . import catalog

    known = catalog.view(fq, tuple(read))
    columns = {"_LOADED_AT": {"gen": "loaded_at"},
               **{c: guess(c, known.get(c)) for c in dict.fromkeys([*known, *read]) if c != "_LOADED_AT"}}
    for col, habit in catalog.habits(fq, columns).items():
        columns[col] = {**columns[col], **habit} if "gen" not in habit else \
            {**habit, **({"type": columns[col]["type"]} if columns[col].get("type") else {})}
    return columns


_FREE = ("template", "pool")  # generators that only make up text: safe to retype


_WRITTEN_BY_DBT = re.compile(r"_DBT_SOURCE_RELATION\d*$", re.I)  # the column union_relations adds to say where a row came from


class _Readings:
    """The latest reading of the project, falling back on the ones before it for a column it lost track of
    (a model that was not compiled in the build it was read from)."""

    def __init__(self, latest, earlier) -> None:  # noqa: ANN001
        self.latest, self.earlier = latest, earlier
        self.spec, self.notes = latest.spec, latest.notes

    def place(self, node_id: str, column: str):  # noqa: ANN201
        return self.latest.place(node_id, column) or (self.earlier.place(node_id, column) if self.earlier is not None else None)

    def locate(self, node_id: str, column: str):  # noqa: ANN201
        return self.latest.locate(node_id, column) or (self.earlier.locate(node_id, column) if self.earlier is not None else None)


_MADE_UP_NUMBER = re.compile(r"Could not convert string '[a-z][a-z0-9_]*_[0-9a-f]{12}' to (?:DOUBLE|FLOAT|INT\d+|DECIMAL)")
_MADE_UP_FLAG = re.compile(r"Could not convert string '[a-z][a-z0-9_]*_[0-9a-f]{12}' to BOOL")
_NUMBER_OF = (exp.Sum, exp.Avg, exp.Max, exp.Min, exp.Abs, exp.Round, exp.Floor, exp.Ceil, exp.Nullif, exp.AnyValue, exp.Window,
              exp.Paren, exp.Cast, exp.TryCast, exp.Neg)


def _entry(entry: dict, fields: dict, i: int) -> dict:
    """One entry of a list written out whole, with the fields the reading knows its entries have (`[].time_frame`:
    one of the values the SQL names, each in its turn; a text of its own otherwise). A field with fields under it
    is an object (`[].options.event`), one with elements an array (`[].tags[]`), and one the SQL parses as JSON
    (`[].events~json[].name`) the JSON text of what is under it."""
    leaf = object()
    tree: dict = {}
    for path, gen in fields.items():
        if not path.startswith("[]."):
            continue
        node = tree
        for piece in [p for part in path[3:].split(".") for p in re.findall(r"~\w+|\[\]|[^~\[]+", part)]:
            node = node.setdefault(piece, {})
        node[leaf] = gen

    def made(name: str, gen: dict):  # noqa: ANN202
        if gen.get("gen") == "categorical" and gen.get("values"):
            values = list(gen["values"])
            return values[zlib.crc32(f"{name}:{i}".encode()) % len(values)]
        if gen.get("gen") == "template" and gen.get("template") and not gen.get("templates"):
            return str(gen["template"]).replace("{hex}", f"{zlib.crc32(f'{name}:{i}'.encode()):08x}").replace("{n}", str(i + 1))
        if gen.get("gen") == "dist":
            return i + 1
        return None

    def value(name: str, node: dict):  # noqa: ANN202
        if "~json" in node:
            inner = value(name, node["~json"])
            return None if inner is None else json.dumps(inner)
        if "[]" in node:
            inner = value(name, node["[]"])
            return None if inner is None else [inner]
        named = {key: value(key, under) for key, under in node.items() if key is not leaf and not key.startswith("~")}
        named = {key: v for key, v in named.items() if v is not None}
        if named:
            return named
        return made(name, node[leaf]) if leaf in node else None

    for name, node in sorted(tree.items()):
        if name in entry or not re.fullmatch(r"\w+", name):
            continue
        given = value(name, node)
        if given is not None:
            entry[name] = given
    return entry


def _value_flow(node: exp.Expression | None, depth: int = 0) -> list[exp.Column]:
    """The columns whose value an expression hands on as it is: through casts, COALESCE, IFF and CASE answers,
    MAX / MIN / ANY_VALUE and window functions over them."""
    if depth > 12 or node is None:
        return []
    if isinstance(node, exp.Column):
        return [node]
    if isinstance(node, exp.Coalesce):
        return [c for e in [node.this, *node.expressions] for c in _value_flow(e, depth + 1)]
    if isinstance(node, exp.If):
        return _value_flow(node.args.get("true"), depth + 1) + _value_flow(node.args.get("false"), depth + 1)
    if isinstance(node, exp.Case):
        values = [branch.args.get("true") for branch in node.args.get("ifs") or []] + [node.args.get("default")]
        return [c for e in values for c in _value_flow(e, depth + 1)]
    if isinstance(node, (exp.Paren, exp.Cast, exp.TryCast, exp.Max, exp.Min, exp.AnyValue, exp.Window, exp.Nullif,
                         exp.FirstValue, exp.LastValue, exp.IgnoreNulls, exp.RespectNulls)):
        return _value_flow(node.this, depth + 1)
    return []


def _said_text(node: exp.Expression | None) -> bool:
    """Text by how it is written: a text literal, or `nullif(x, '')` (a value that can be empty)."""
    while isinstance(node, exp.Paren):
        node = node.this
    if isinstance(node, exp.Nullif):
        node = node.expression
    return isinstance(node, exp.Literal) and node.is_string and not re.fullmatch(r"\s*-?\d+(\.\d+)?\s*", node.name)


def _given_back(node: exp.Expression) -> list[exp.Expression]:
    if isinstance(node, exp.Coalesce):
        return [node.this, *node.expressions]
    if isinstance(node, exp.If):
        return [v for v in (node.args.get("true"), node.args.get("false")) if v is not None]
    return [v for v in [b.args.get("true") for b in node.args.get("ifs") or []] + [node.args.get("default")] if v is not None]


def _number_flow(node: exp.Expression, depth: int = 0) -> list[exp.Column]:
    """The columns whose values make up a number written as `node`: the operands of a product or a quotient, what
    COALESCE, IFF and CASE give back (not what they test), the argument of SUM, MAX, ROUND and their kind. Not the
    sides of + and - (two dates subtract to a number) and not the arguments of other functions."""
    if depth > 12 or node is None:
        return []
    if isinstance(node, exp.Column):
        return [node]
    if isinstance(node, (exp.Coalesce, exp.If, exp.Case)) and any(_said_text(v) for v in _given_back(node)):
        return []  # `coalesce(nullif(id, ''), ip_address)`: what it gives back is text
    if isinstance(node, (exp.Mul, exp.Div)):
        return _number_flow(node.this, depth + 1) + _number_flow(node.expression, depth + 1)
    if isinstance(node, exp.Coalesce):
        return [c for e in [node.this, *node.expressions] for c in _number_flow(e, depth + 1)]
    if isinstance(node, exp.If):
        return _number_flow(node.args.get("true"), depth + 1) + _number_flow(node.args.get("false"), depth + 1)
    if isinstance(node, exp.Case):
        values = [branch.args.get("true") for branch in node.args.get("ifs") or []] + [node.args.get("default")]
        return [c for e in values for c in _number_flow(e, depth + 1)]
    if isinstance(node, _NUMBER_OF):
        return _number_flow(node.this, depth + 1)
    if isinstance(node, exp.Anonymous) and node.name.upper() in ("ZEROIFNULL", "NVL", "IFNULL", "NULLIFZERO", "DIV0", "DIV0NULL"):
        return [c for e in node.expressions for c in _number_flow(e, depth + 1)]
    return []


def _coalesced_with(tree: exp.Expression, text: str | None) -> list[str]:
    """`coalesce(context_ip, context_request_ip, ''::varchar)`: the columns given this text to fall back on."""
    out = []
    for node in tree.find_all(exp.Coalesce):
        args = [node.this, *node.expressions]
        bare = [a.this if isinstance(a, exp.Cast) and a.to.is_type(*exp.DataType.TEXT_TYPES) else a for a in args]
        if any(isinstance(a, exp.Literal) and a.is_string and a.name == text for a in bare):
            out += [a.name.upper() for a in bare if isinstance(a, exp.Column)]
    return out


def _numeric_columns(tree: exp.Expression, known: tuple[str, ...] = ()) -> set[str]:
    """Columns a query uses as numbers: added up, averaged, multiplied, cast to a number, compared with a number,
    or given a number to fall back on (`coalesce(posts, 0)`)."""
    number = lambda e: isinstance(e, exp.Literal) and not e.is_string  # noqa: E731
    def bare(e):  # noqa: ANN001, ANN202 - the column itself, not one a function is called on first (`datediff('day', a, b) / 30`)
        while isinstance(e, (exp.Paren, exp.Cast, exp.TryCast)):
            e = e.this
        return e if isinstance(e, exp.Column) else None

    out = {c.name.upper() for node in tree.find_all(exp.Sum, exp.Avg, exp.Mul, exp.Div)
           for c in (bare(node.this), bare(node.args.get("expression"))) if c is not None}
    def through_nullif(e):  # noqa: ANN001, ANN202 - `nullif("Count", '')::float`: the sheet's empty cells set aside first
        while isinstance(e, (exp.Paren, exp.Nullif)):
            e = e.this
        return e if isinstance(e, exp.Column) else None

    out |= {through_nullif(c.this).name.upper() for c in tree.find_all(exp.Cast, exp.TryCast)
            if through_nullif(c.this) is not None and c.to.is_type("float", "double", "decimal", "int", "bigint")}
    for node in tree.find_all(exp.Coalesce, exp.Greatest, exp.Least):
        parts = [node.this, *node.expressions]
        if any(number(e) for e in parts):
            out |= {e.name.upper() for e in parts if isinstance(e, exp.Column)}
    for node in tree.find_all(exp.GT, exp.GTE, exp.LT, exp.LTE, exp.EQ, exp.NEQ):
        for one, other in ((node.this, node.expression), (node.expression, node.this)):
            if isinstance(one, exp.Column) and number(other):
                out.add(one.name.upper())
    # `channels - channels_deleted`: a number when the other side is one (two dates are subtracted as well)
    out |= {k.upper() for k in known}
    pairs = [{a.name.upper(), b.name.upper()} for node in tree.find_all(exp.Add, exp.Sub)
             for a, b in [(bare(node.this), bare(node.expression))] if a is not None and b is not None]
    while any(pair & out and not pair <= out for pair in pairs):
        out |= {name for pair in pairs if pair & out for name in pair}
    return out


def _within_range(gen: dict, low, high) -> bool:  # noqa: ANN001
    """dbt_utils.accepted_range(min_value, max_value) on a generated number: its values are brought inside the range.
    False when there is nothing to change (not a number, or bounds that are not numbers: `current_date`)."""
    def number(value):  # noqa: ANN001, ANN202
        try:
            return float(value) if value is not None and str(value).strip() != "" else None
        except (TypeError, ValueError):
            return None

    low, high = number(low), number(high)
    values = gen.get("v")
    if gen.get("gen") != "dist" or not values or (low is None and high is None):
        return False
    whole = str(gen.get("type", "")).upper() != "DOUBLE"
    inside = [v if low is None else max(v, low) for v in values]
    inside = [v if high is None else min(v, high) for v in inside]
    if len(set(inside)) == 1:  # everything was outside: the whole range, or from the bound up (down) to as much again
        a = low if low is not None else min(high - 100, 0)
        b = high if high is not None else max(low + 100, 2 * low)
        inside = [a + (b - a) * i / (len(values) - 1) for i in range(len(values))] if len(values) > 1 else [a]
    inside = [int(v) if whole else v for v in inside]
    if inside == values:
        return False
    gen["v"] = inside
    return True


def _text_ids(gen: dict) -> bool:
    """A key whose ids are certainly text: some are named by the SQL, or they have a shape."""
    return bool(gen.get("template")) or any(not re.fullmatch(r"\d{1,18}", str(v)) for v in gen.get("named") or ())
# Jinja whose output depends on the columns or the list of relations it finds in the warehouse. (Asking
# whether the model's own table exists, as is_incremental() does, gives the first-run answer and is fine.)
_INSPECTS = re.compile(r"get_columns_in_relation|get_filtered_columns_in_relation|get_relations_by|list_relations|"
                       r"information_schema|get_column_values")
_HARMLESS = {"macro.dbt.is_incremental", "macro.dbt.should_full_refresh"}


def _same_format(written: str, failed: str) -> bool:
    """Is the format a node carries (strftime, or still Snowflake's) the one DuckDB reported?"""
    if written == failed:
        return True
    try:
        from sqlglot.dialects.snowflake import Snowflake

        return sqlglot.time.format_time(written, Snowflake.TIME_MAPPING, Snowflake.TIME_TRIE) == failed
    except Exception:  # noqa: BLE001
        return False


def duck_type(gen: dict) -> str:
    """The DuckDB type of the column a generator entry produces (close enough to add it empty)."""
    if gen.get("type"):
        return str(gen["type"])
    kind = gen["gen"]
    if kind in ("time_offset", "loaded_at", "event_time", "updated_at", "valid_to"):
        return "TIMESTAMP"
    if kind in ("object", "array"):
        return "JSON"
    if kind in ("sequence", "dist", "fk", "sum", "total"):
        return "BIGINT"
    return "VARCHAR"


def _said(result: dict) -> dict:
    """A result as dbt-core words it: dbt 2.0 says only `Error` of a test that returned rows, and how many."""
    if result.get("status") == "fail" and str(result.get("message") or "Error") == "Error" and isinstance(result.get("failures"), int):
        return {**result, "message": f"Got {result['failures']} result(s), configured to fail if != 0"}
    return result


def _fq(relation_name: str) -> str:
    return ".".join(part.strip('"').upper() for part in relation_name.split("."))


def tables_read(manifest: dict, picked: set[str], tables: dict) -> set[str]:
    """The spec's tables the nodes `picked` read: through source(), by a written-out name, and the tables those refer to
    (a reference is drawn from its parent's keys)."""
    nodes, sources = manifest["nodes"], manifest.get("sources", {})
    named = {_fq(f'{n["database"]}.{n["schema"]}.{n.get("identifier") or n["name"]}')
             for uid, n in sources.items() if any(uid in nodes[p]["depends_on"]["nodes"] for p in picked if p in nodes)}
    code = " ".join((nodes[uid].get("compiled_code") or nodes[uid].get("raw_code") or "").upper().replace('"', "")
                    for uid in picked if uid in nodes)
    named |= {fq for fq in tables if fq in code or fq.split(".", 1)[1] in code}
    stack = list(named)
    while stack:  # (`ref:` of a reference, `of:`/`rows:` of a total: any table a table's spec names)
        text = json.dumps(tables.get(stack.pop()) or {}, default=str).upper()
        for other in tables:
            if other not in named and re.search(rf'"{re.escape(other)}(\.[^"]+)?"', text):
                named.add(other)
                stack.append(other)
    return named & set(tables)


class Fitter:
    def __init__(self, emu, spec_path: Path, log: Log = print, bounds: dict | None = None,  # noqa: ANN001
                 homes: dict[str, Path] | None = None) -> None:
        from .specfile import SpecFiles

        self.emu, self.path, self.log = emu, Path(spec_path), log
        self.bounds = bounds or {}
        self.files = SpecFiles(self.path)
        self.homes = homes if self.files.split else None  # (where a table found while fitting goes, in a spec kept in folders)
        self.header = self.files.header
        self.spec = self.files.raw
        self.tables: dict[str, dict] = self.spec.setdefault("tables", {})
        self.existing: dict[str, dict] = self.spec.get("existing") or {}
        self.nodes: dict[str, dict] = {}
        self.project_relations: set[str] = set()
        self.relation_owner: dict[str, str] = {}
        self.source_names: dict[str, str] = {}  # source node -> generated table
        self.uncompiled: dict[str, str] = {}  # model -> why it did not compile
        self.pending: dict[str, dict[str, str]] = {}  # stand-ins for those models: relation -> columns read from it
        self.stand_ins: set[str] = set()
        self.unions: dict[str, list[str]] = {}  # model built by union_relations -> the tables it unions
        self.deferred: set[str] = set()  # models whose SQL only exists during a build
        self.retyped: set[str] = set()  # sources whose generated values changed since the last pass
        self.model_timeout = float(os.environ.get("FAUXFLAKE_FIT_TIMEOUT", "90"))  # seconds one model may take while fitting
        os.environ.setdefault("FAUXFLAKE_STATEMENT_TIMEOUT", str(self.model_timeout))  # the same limit inside the emulator
        self.learned: list[str] = []
        self.dirty = False
        # what each column referred to when the fitting began, and the ones put back once since
        self.links: dict[tuple[str, str], dict] = {
            (table, col): dict(gen) for table, held in self.tables.items()
            for col, gen in (held.get("columns") or {}).items() if gen.get("gen") == "fk"}
        self.relinked: set[tuple[str, str]] = set()
        self.trees: dict[str, exp.Expression | None] = {}
        self.sql_of: dict[str, str] = {}
        self.by_rel: dict[str, str] = {}
        self.parents: dict[str, set[str]] = {}
        self.scope: set[str] | None = None  # `fit --select`: the nodes fitted, with all they read; None is all of them
        self.scope_tables: set[str] | None = None  # the generated tables those nodes read
        self.scope_names: list[str] = []

    def set_scope(self, manifest: dict, picked: set[str]) -> None:
        """Fit only the nodes `picked` (what `--select` chose, with everything they read): only the source tables
        they read are generated, and each build builds only them."""
        nodes = manifest["nodes"]
        self.scope = set(picked)
        self.scope_names = sorted({nodes[uid]["name"] for uid in picked if uid in nodes})
        self.scope_tables = tables_read(manifest, picked, self.tables)

    def _within_scope(self, selected: list[str]) -> list[str]:
        """What a build round selects, kept to the nodes `--select` chose."""
        if self.scope is None:
            return selected
        chosen = self._selected(selected)
        names = self.scope_names if chosen is None else sorted(
            {self.nodes[uid]["name"] for uid in chosen & self.scope if uid in self.nodes}) or self.scope_names
        # (a test only when everything it reads is built: one that also reads a model left out would fail for that)
        return ["--select", *names, "--indirect-selection", "cautious"]

    # --- the spec

    def save(self) -> None:
        if self.existing:
            self.spec["existing"] = self.existing
        self.files.write(self.spec, self.header, self.homes)

    def generate(self, scale: float | None = None, history: int = 3, only: set[str] | None = None):  # noqa: ANN201
        from .generate import Warehouse
        from .spec import Spec

        self.repair()
        if only is None:
            self.save()
            spec = Spec.load(self.path)
        else:  # a few tables again, mid-pass: no need to write and read the whole file
            spec = Spec.from_raw(copy.deepcopy(self.spec), self.path)
        if scale is None:
            # a few hundred rows per table: enough for filters to let some through, little enough to be quick
            smallest = min((float((t.raw.get("volume") or {}).get("rows_per_day", 1000)) for t in spec.tables.values()), default=1000.0)
            scale = min(1.0, max(1e-5, 100.0 / max(smallest, 1.0)))
        wh = Warehouse(self.emu, spec, scale, keep_going=False)
        if only is None and not os.environ.get("FAUXFLAKE_FIT_REGENERATE_ALL"):
            only = self._changed_since_generated(spec, scale, history)
        if self.scope_tables is not None:  # (`--select`: the tables the chosen models read, and no others)
            only = self.scope_tables if only is None else only & self.scope_tables
        if only is None or only:
            wh.advance_to(datetime.combine(spec.start, datetime.min.time()) + timedelta(days=history),
                          only={t for t in only if t in spec.tables} if only is not None else None)
        self.dirty = False
        return wh

    def _changed_since_generated(self, spec, scale: float, history: int) -> set[str] | None:  # noqa: ANN001
        """The tables whose rows would differ from what this warehouse holds: those the spec changed since they
        were generated, and those that refer to one. None when everything has to be generated (a first time, another
        scale or history, something that moves every table). A table's rows are a function of its own spec, of the
        tables it refers to and of how many rows every table has; nothing else."""
        def calendar_of(raw: dict) -> dict:
            return {k: raw.get(k) for k in ("volume", "grain", "gaps", "from_day", "until_day", "mode", "log", "lifecycle")}

        raw = self.spec
        everything = json.dumps([{k: v for k, v in raw.items() if k not in ("tables", "dbt", "existing", "udfs")},
                                 {name: calendar_of(t) for name, t in sorted(self.tables.items())}], default=str)
        prints = {}
        for name, table in self.tables.items():
            text = json.dumps(table, default=str)
            parents = sorted({m.upper() for m in re.findall(r'"ref": "([^"]+)"', text)} - {name})
            # (of a table it refers to, only what its references are drawn from: the key, and a flag they keep away from)
            flags = set(re.findall(r'"spares": "([^"]+)"', text))
            drawn = []
            for p in parents:
                held = (self.tables.get(p) or {}).get("columns") or {}
                key = next((c for c, d in held.items() if d.get("gen") in ("sequence", "hash_id")), None)
                drawn.append(json.dumps([p, key, held.get(key), {f: held.get(f) for f in sorted(flags)}], default=str))
            prints[name] = hash((text, tuple(drawn)))
        key = (id(self.emu), scale, history, everything)
        held, self._generated = self.__dict__.get("_generated"), (key, prints)
        if held is None or held[0] != key:
            return None
        there = {".".join(r) for r in self.emu.duck.execute(
            "select table_catalog, table_schema, table_name from information_schema.tables where table_type = 'BASE TABLE'").fetchall()}
        return {name for name in spec.tables if prints.get(name) != held[1].get(name) or name not in there}

    def doubled_by_a_star(self, sql_key: str, message: str) -> bool:
        """`select o.id as sfid, o.* from source o`, refused (`duplicate column name 'SFID'`): the model writes the
        column out itself, so the source behind the star must not have one. Take it out of the generated table."""
        # (`ambiguous column name 'VALID_FROM'`: a later CTE reads the name a select gives twice, `"VALID_FROM", min(...) as
        # valid_from`, from a source whose columns a macro wrote out)
        m = re.search(r"(?:duplicate|ambiguous) column name '\"?([^'\"]+)\"?'", message)
        t = self.tree(sql_key) if m else None
        if t is None:
            return False
        col = m.group(1).upper()
        ctes = {c.alias.upper(): c.this for c in t.find_all(exp.CTE)}
        removed = False
        for select in t.find_all(exp.Select):
            stars = [e for e in select.expressions if isinstance(e, exp.Star) or (isinstance(e, exp.Column) and isinstance(e.this, exp.Star))]
            named = [e for e in select.expressions if e not in stars and e.alias_or_name.upper() == col]
            # `dbt_utils.star(source)` writes the source's columns out: a plain `type` beside a computed `... as type`
            listed = [e for e in named if isinstance(e, exp.Column)]
            if not (stars and named) and not (listed and len(named) > len(listed)):
                continue
            for owner in self.real_tables(select, ctes):
                if owner not in self.tables:
                    # `d.date_actual as snapshot_date, base.*` with base a model that is a `select *` of a source: the
                    # source behind it, when it has the column only because the fitter added it (a reader asked)
                    behind, seen = owner, set()
                    while behind and behind not in self.tables and behind not in seen and len(seen) < 6:
                        seen.add(behind)
                        behind = self.passthrough(behind)
                    # (or made up from its name alone, in an earlier run: nothing measured it, and Snowflake would refuse
                    # the model if the source had it)
                    held = ((self.tables.get(behind) or {}).get("columns") or {}).get(col) if behind else None
                    if not behind or behind not in self.tables or (f"{behind}.{col}: read by a model, added." not in self.learned
                                                                   and held != guess(col, None)):
                        continue
                    owner = behind
                columns = (self.tables.get(owner) or {}).get("columns") or {}
                if col in columns:
                    del columns[col]
                    gone = self.tables[owner].setdefault("not_columns", [])  # (so `fit` and `check` leave it out from now on)
                    if col not in gone:
                        gone.append(col)
                    with contextlib.suppress(Exception):
                        self.emu.duck.execute(f'alter table {quoted(owner)} drop column if exists "{col}"')
                    self.learned.append(f"{owner}.{col}: written out by a model beside `*` of it, so not the table's own; taken out.")
                    self.retyped.add(owner)
                    removed = True
        if removed:
            self.dirty = True
        return removed

    def add_column(self, table: str, col: str) -> bool:
        from .init import PLACEHOLDER

        columns = self.tables[table].setdefault("columns", {})
        if PLACEHOLDER.fullmatch(col):
            return False  # (`__PERIOD_START__`: a placeholder a macro replaces before the SQL runs, not a column)
        if col in columns or _WRITTEN_BY_DBT.match(col):
            return False  # (there already, or what dbt_utils.union_relations writes itself: never a source's column)
        if any(column_name(c).upper() == col.upper() for c in columns):
            return False  # ("Employee_ID" is there, quoted in its case: DuckDB cannot hold EMPLOYEE_ID beside it)
        columns[col] = guess(col, None)
        gone = self.tables[table].get("not_columns") or []
        if col in gone:  # (a model reads it of the table itself after all)
            gone.remove(col)
            if not gone:
                self.tables[table].pop("not_columns")
        self.emu.duck.execute(f'alter table {quoted(table)} add column if not exists "{col}" {duck_type(columns[col])}')
        self.learned.append(f"{table}.{col}: read by a model, added.")
        self.retyped.add(table)  # what was built from it (a view over `select *` keeps its old columns) is built again
        return True

    def undeclared_in(self, sql_key: str, database: str) -> bool:
        """Generate the three-part relations of `database` a model names and nothing provides."""
        from . import catalog

        t, node = self.tree(sql_key), self.nodes.get(sql_key)
        if t is None or node is None:
            return False
        changed = False
        for tb in t.find_all(exp.Table):
            if tb.catalog.upper() != database or not tb.db:
                continue
            fq = f"{database}.{tb.db.upper()}.{tb.name.upper()}"
            if fq in self.tables or fq in self.existing or fq in self.project_relations or tb.db.upper() == "INFORMATION_SCHEMA":
                continue
            usual = max((float((x.get("volume") or {}).get("rows_per_day", 0)) for x in self.tables.values()), default=0) or 100_000
            read = [c for c in self.columns_read(t, tb) if c != "_LOADED_AT"]
            columns = system_columns(fq, read)
            self.tables[fq] = {"volume": {"rows_per_day": int(usual), "weekly": [1] * 7},
                               "lateness": {"p": [0, 0.5, 0.99, 1], "seconds": [1, 30, 3600, 86400]}, "columns": columns}
            self.retyped.add(fq)
            self.learned.append(f"{fq}: read by {node['name']} but not declared as a source; now generated.")
            changed = True
        self.dirty |= changed
        return changed

    def missing_relation(self, sql_key: str, message: str) -> bool:
        """A model reads a relation that nothing has created. If the project builds it later (a
        hard-coded name instead of ref(), as in a model that looks at its own previous output), it
        starts out as an empty view, like a first run after the table was created by hand. Anything
        else is a source nobody declared: it becomes a generated table."""
        m = _NO_TABLE.search(message)
        vague = re.search(r'Ambiguous reference to catalog or schema "([\w$]+)"', message)
        if vague and not m:
            # `snowflake.account_usage.query_history` when no database SNOWFLAKE exists and schemas of
            # that name do: the relation is one nobody declared, in that database
            return self.undeclared_in(sql_key, vague.group(1).upper())
        t = self.tree(sql_key) if m else None
        node = self.nodes.get(sql_key)
        if t is None or node is None:
            return False
        ctes = {c.alias.upper() for c in t.find_all(exp.CTE)}
        name = m.group("name").upper()
        within = re.search(r'Table with name "?(?:[\w$]+\.)*([\w$]+)\.[\w$]+"? does not exist', message)
        for tb in t.find_all(exp.Table):
            if tb.name.upper() != name or (not tb.db and name in ctes):
                continue
            if within and tb.db and tb.db.upper() != within.group(1).upper():
                continue  # the same name in another schema: not the one DuckDB missed
            fq = ".".join([(tb.catalog or node["database"]).upper(), (tb.db or node["schema"]).upper(), name])
            if fq in self.tables or fq in self.existing or fq.split(".")[1] == "INFORMATION_SCHEMA":
                continue
            owner = self.relation_owner.get(fq)
            if owner and owner in self._ancestors(sql_key):
                if owner in self.uncompiled and fq not in self.pending:
                    # the parent could not even compile (its Jinja found nothing to work with). Stand in for
                    # it, to learn which columns this model expects from it: see push_pending()
                    self.emu.ensure_database(*fq.split(".")[:2])
                    self.pending[fq] = {c: duck_type(guess(c, None)) for c in self.columns_read(t, tb)}
                    self.stand_ins.add(fq)
                    self.create_pending(fq)
                    return True
                continue  # a ref() to a model that did not build: that model's failure, not a missing table
            db, schema, _ = fq.split(".")
            self.emu.ensure_database(db, schema)
            read = self.columns_read(t, tb)
            if fq in self.project_relations:
                self.existing[fq] = {"columns": {c: duck_type(guess(c, None)) for c in read}}
                self.create_existing(fq)
                self.learned.append(f"{fq}: read by {node['name']} before the project builds it; starts as an empty relation.")
            else:
                usual = max((float((t.get("volume") or {}).get("rows_per_day", 0)) for t in self.tables.values()), default=0) or 100_000
                self.tables[fq] = {"volume": {"rows_per_day": int(usual), "weekly": [1] * 7},
                                   "lateness": {"p": [0, 0.5, 0.99, 1], "seconds": [1, 30, 3600, 86400]},
                                   "columns": system_columns(fq, [c for c in read if c != "_LOADED_AT"])}
                cols = ", ".join(f'"{c}" {duck_type(g)}' for c, g in self.tables[fq]["columns"].items())
                self.emu.duck.execute(f"create table if not exists {quoted(fq)} ({cols})")
                self.learned.append(f"{fq}: read by {node['name']} but not declared as a source; now generated.")
                self.retyped.add(fq)
                self.dirty = True
            return True
        return False

    @staticmethod
    def columns_read(tree: exp.Expression, table: exp.Table) -> list[str]:
        """Columns a query reads from one table: those qualified with its name, and the bare
        ones in a SELECT that reads nothing else."""
        select = table.find_ancestor(exp.Select)
        if select is None:
            return []
        alias = table.alias_or_name.upper()
        alone = not select.args.get("joins") and select.args.get("from_") is not None and select.args["from_"].this is table
        # `cast(ts as date) as day ... group by day`: `day` is the SELECT's own alias, not a column of the table
        own = [p.alias.upper() if isinstance(p, exp.Alias) and not any(
            c.name.upper() == p.alias.upper() for c in p.this.find_all(exp.Column)) else None for p in select.expressions]
        position = {id(p): i for i, p in enumerate(select.expressions)}
        out: list[str] = []
        for col in select.find_all(exp.Column):
            if isinstance(col.this, exp.Star) or col.find_ancestor(exp.Select) is not select:
                continue
            top = col
            while top.parent is not select and top.parent is not None:
                top = top.parent
            # inside a projection only the aliases defined before it are visible; elsewhere all of them
            visible = own[:position[id(top)]] if id(top) in position else own
            if not col.table and col.name.upper() in visible:
                continue
            if (col.table.upper() == alias if col.table else alone) and col.name.upper() not in out:
                out.append(col.name.upper())
        return out

    def bootstrap(self, fq: str, built: str) -> None:
        """A model that reads its own relation by name was just built against the empty stand-in.
        Its real columns are now known: from here on the relation starts each run as an empty
        table of that shape, which is what a project like this finds in production."""
        duck = self.emu.duck
        kind = duck.execute("select table_type from information_schema.tables where table_catalog = ? and table_schema = ? "
                            "and table_name = ?", fq.split(".")).fetchone()
        duck.execute(f"drop {'view' if kind and kind[0] == 'VIEW' else 'table'} if exists {quoted(fq)}")
        duck.execute(f'alter table {built} rename to "{fq.split(".")[2]}"')
        columns = {r[0]: r[1] for r in duck.execute(f"describe {quoted(fq)}").fetchall()}
        keeps = {"keeps": self.existing[fq]["keeps"]} if self.existing[fq].get("keeps") else {}
        if self.existing[fq] != {"columns": columns, "as": "table", **keeps}:
            self.existing[fq] = {"columns": columns, "as": "table", **keeps}
            self.learned.append(f"{fq}: built once; later runs start from an empty table with its {len(columns)} columns.")

    def reads_itself_before_it_exists(self, uid: str, fq: str, message: str) -> bool:
        """dbt dropped the stand-in to build the model, and the model's query reads the model. Build it
        once against the stand-in: bootstrap() then records the table later runs start from."""
        if fq not in self.existing or self.existing[fq].get("as") == "table" \
                or f"Table with name {fq.split('.')[2]} does not exist" not in message:
            return False
        self.create_existing(fq)
        conn = self.emu._fs.connect(database=self.nodes[uid]["database"], schema=self.nodes[uid]["schema"])
        try:
            error = self.run_model(conn, uid, fq)
        finally:
            conn.close()
        if error and os.environ.get("FAUXFLAKE_FIT_DEBUG"):
            self.log(f"    {self.nodes[uid]['name']} against its stand-in: {error[:600]}")
        return self.existing[fq].get("as") == "table"

    def _ancestors(self, uid: str) -> set[str]:
        seen: set[str] = set()
        stack = list(self.nodes.get(uid, {}).get("depends_on", {}).get("nodes", []))
        while stack:
            node = stack.pop()
            if node not in seen:
                seen.add(node)
                stack += self.nodes.get(node, {}).get("depends_on", {}).get("nodes", [])
        return seen

    def create_pending(self, fq: str) -> None:
        from .generate import existing_view

        emulator.stand_in(self.emu.duck, fq, existing_view(fq, self.pending[fq], replace=True))

    def push_pending(self) -> None:
        """Stand-ins for models that did not compile have collected the columns read from them."""
        for fq, columns in self.pending.items():
            self.give_union_columns(fq, self.uncompiled.get(self.relation_owner.get(fq, ""), ""), list(columns))
        self.pending = {}

    def give_union_columns(self, fq: str, message: str, columns: list[str]) -> bool:
        """A model built with dbt_utils.union_relations over the tables it finds keeps only the columns
        a macro lists, so no SQL names them for the sources. What the models downstream read from it
        is what those tables must have: add the columns to the tables the failed compile looked at."""
        m = re.search(r"no columns found to union for relations ([^\n]+)", message)
        if not m or not columns:
            return False
        names = {n.strip().strip('"').upper() for n in m.group(1).split(",")}
        by_schema: dict[str, list[str]] = {}
        for table in self.tables:
            if table.split(".")[-1] in names:
                by_schema.setdefault(table.rsplit(".", 1)[0], []).append(table)
        if not by_schema:
            return False
        most = max(len(v) for v in by_schema.values())
        added = 0
        self.unions[fq] = [t for tables in by_schema.values() if len(tables) == most for t in tables]
        for tables in by_schema.values():
            if len(tables) < most:
                continue
            for table in tables:
                for col in columns:
                    if col not in self.tables[table].setdefault("columns", {}):
                        self.tables[table]["columns"][col] = guess(col, None)
                        self.retyped.add(table)
                        added += 1
        if added:
            self.dirty = True
            self.learned.append(f"{fq}: unions {len(names)} tables by a column list; gave them the {len(columns)} columns read from it.")
        return bool(added)

    def columns_children_read(self, uid: str) -> list[str]:
        """Columns the models that depend on `uid` read from it, also through a `select *` CTE."""
        fq = _fq(self.nodes[uid]["relation_name"])
        name = fq.split(".")[-1]
        out: list[str] = []
        for child, node in self.nodes.items():
            if uid not in node.get("depends_on", {}).get("nodes", []) or node.get("resource_type") != "model":
                continue
            trees = [self.tree(child)]
            try:  # what was compiled before the parent existed can be a placeholder: the Jinja itself says more
                trees.append(sqlglot.parse_one(self.sketch(child), read="snowflake"))
            except Exception:  # noqa: BLE001, S110
                pass
            for tree in trees:
                found: list[str] = []
                for tb in (tree.find_all(exp.Table) if tree is not None else ()):
                    if tb.name.upper() != name:
                        continue
                    found += self.columns_read(tree, tb)
                    select = tb.find_ancestor(exp.Select)
                    if select is not None and select.args.get("joins") and select.args.get("from_") is not None:
                        # joined only with CTEs that write their columns out: every other bare column is this table's
                        ctes = {c.alias.upper(): c.this for c in tree.find_all(exp.CTE)}
                        others = [r for r in [select.args["from_"].this, *[j.this for j in select.args["joins"]]] if r is not tb]
                        bodies = [ctes.get(r.name.upper()) if isinstance(r, exp.Table) and not r.db else None for r in others]
                        lists = lambda body: isinstance(body, exp.Select) and not any(  # noqa: E731 - `count(*)` is not `select *`
                            isinstance(e, exp.Star) or (isinstance(e, exp.Column) and isinstance(e.this, exp.Star)) for e in body.expressions)
                        if all(lists(body) for body in bodies):
                            given = {e.alias_or_name.upper() for body in bodies for e in body.expressions}
                            given |= {e.alias.upper() for e in select.expressions if isinstance(e, exp.Alias)}
                            found += [c.name.upper() for c in select.find_all(exp.Column)
                                      if not c.table and c.find_ancestor(exp.Select) is select and c.name.upper() not in given]
                    cte = select.parent if select is not None and isinstance(select.parent, exp.CTE) else None
                    listed = select is not None and all(isinstance(e, (exp.Star, exp.Column)) for e in select.expressions)
                    if cte is not None and listed and not select.args.get("joins"):  # select *, or dbt_utils.star written out
                        for other in tree.find_all(exp.Table):  # `with t as (select * from it) select a, b from t`
                            if other.name.upper() == cte.alias.upper() and not other.db:
                                found += self.columns_read(tree, other)
                out += [c for c in found if c not in out]
                if found:
                    break
        return out

    def create_existing(self, fq: str) -> None:
        from .generate import existing_view

        kind = self.emu.duck.execute("select table_type from information_schema.tables where table_catalog = ? and "
                                     "table_schema = ? and table_name = ?", fq.split(".")).fetchone()
        if kind is None or (kind[0] == "VIEW" and fq in emulator.STANDINS):  # once the project has built the real thing, leave it alone
            emulator.stand_in(self.emu.duck, fq, existing_view(fq, self.existing[fq].get("columns") or {}, replace=True))

    def sources_of(self, uid: str) -> list[str]:
        """The generated tables a model reads, directly or through the models before it."""
        ancestors = self._ancestors(uid)
        # (in a fixed order: a set of names comes out in another order in every process, and lessons about the tables
        # read side by side were learned differently from one run to the next)
        out = [self.source_names[dep] for dep in sorted(ancestors) if dep in self.source_names]
        for node_id in [uid, *sorted(a for a in ancestors if a.startswith(("model.", "snapshot.")))]:
            tree = self.tree(node_id) if node_id in self.sql_of else None
            if tree is not None:  # and tables it, or a model before it, names without source()
                out += [t for t in self.real_tables(tree, {c.alias.upper(): c.this for c in tree.find_all(exp.CTE)}) if t in self.tables]
        return [t for t in dict.fromkeys(out) if t in self.tables]

    def columns_used(self, uid: str, how: str, fmt: str | None = None) -> list[str]:
        """Columns the model's SQL uses in a way that says what they hold, for errors that name no column:
        compared with the empty string, parsed with a date format, or read as an array."""
        out = self._columns_used(self.tree(uid), how, fmt)
        if not out:  # a view upstream may hold the expression that fails when this model reads it
            for dep in self._ancestors(uid):
                if dep.startswith("model.") or dep.startswith("snapshot."):
                    out += self._columns_used(self.tree(dep), how, fmt)
        return list(dict.fromkeys(out))

    @staticmethod
    def _columns_used(tree, how: str, fmt: str | None = None) -> list[str]:  # noqa: ANN001
        out: list[str] = []
        if tree is None:
            return out
        if how == "time_of_day":  # date || ' ' || time, read as a timestamp: the last column is a time of day
            for node in tree.find_all(exp.DPipe, exp.Concat):
                if isinstance(node.parent, (exp.DPipe, exp.Concat)):
                    continue
                # only `date || ' ' || time` handed straight to a timestamp cast or TO_TIMESTAMP: a surrogate
                # key is also a concatenation inside a cast
                reader = node.parent
                while isinstance(reader, exp.Paren):
                    reader = reader.parent
                timed = (isinstance(reader, (exp.Cast, exp.TryCast)) and reader.to.is_type("timestamp", "timestampntz", "timestampltz", "timestamptz", "datetime")) \
                    or isinstance(reader, (exp.StrToTime, exp.TsOrDsToTimestamp)) \
                    or (isinstance(reader, exp.Anonymous) and "to_timestamp" in reader.name.lower())
                operands = [o for o in node.flatten()] if isinstance(node, exp.DPipe) else list(node.expressions)
                operands = [o.this if isinstance(o, (exp.Cast, exp.TryCast)) and isinstance(o.this, exp.Column) else o
                            for o in operands]  # `logdate::date || ' ' || logtime`
                columns = [o for o in operands if isinstance(o, exp.Column)]
                spaced = any(isinstance(o, exp.Literal) and o.is_string and o.name in (" ", "T") for o in operands)
                if timed and spaced and len(columns) == 2 and len(operands) == 3:
                    out.append(columns[-1].name.upper())
        elif how == "empty":
            for node in tree.find_all(exp.Nullif, exp.EQ, exp.NEQ):
                a, b = node.this, node.expression
                for col, other in ((a, b), (b, a)):
                    if isinstance(col, exp.Column) and isinstance(other, exp.Literal) and other.is_string and other.name == "":
                        out.append(col.name.upper())
            out += _coalesced_with(tree, "")  # coalesce(ip, ''::varchar): in Snowflake the '' is read as the column's type
        elif how == "literal":
            for node in tree.find_all(exp.EQ, exp.NEQ, exp.Nullif, exp.In, exp.Like, exp.ILike):
                others = [node.expression] if not isinstance(node, exp.In) else list(node.expressions)
                if isinstance(node.this, exp.Column) and any(isinstance(o, exp.Literal) and o.is_string and o.name == fmt for o in others):
                    out.append(node.this.name.upper())
                elif isinstance(node.expression, exp.Column) and isinstance(node.this, exp.Literal) and node.this.is_string and node.this.name == fmt:
                    out.append(node.expression.name.upper())
            out += _coalesced_with(tree, fmt)
        elif how == "format":
            for node in tree.find_all(exp.StrToTime, exp.StrToDate, exp.TsOrDsToDate, exp.TsOrDsToTimestamp):
                arg = node.this
                while isinstance(arg, (exp.Cast, exp.TryCast, exp.Paren, exp.Trim, exp.Nullif, exp.SplitPart, exp.Right, exp.Left)):
                    arg = arg.this
                written = node.args.get("format")
                if isinstance(arg, exp.Column) and isinstance(written, exp.Literal) and (fmt is None or _same_format(written.name, fmt)):
                    out.append(arg.name.upper())
        elif how == "array":
            for node in tree.find_all(exp.Cast, exp.TryCast):
                if node.to.is_type("array") and isinstance(node.this, exp.Column):
                    out.append(node.this.name.upper())
            for node in tree.find_all(exp.Explode, exp.Lateral, exp.Unnest):
                out += [c.name.upper() for c in node.find_all(exp.Column) if c.name.upper() not in ("VALUE", "THIS", "INDEX", "KEY")]
            for node in tree.find_all(exp.Func):  # array_except(col, [...]), array_contains(x, col), arrays_overlap(...)
                if node.sql_name().upper().startswith("ARRAY") or (isinstance(node, exp.Anonymous) and node.name.upper().startswith("ARRAY")):
                    out += [a.name.upper() for a in node.iter_expressions() if isinstance(a, exp.Column)]
        return list(dict.fromkeys(out))

    def bound(self, uid: str, kind: str, top: int) -> bool:
        """Columns the model casts to `kind` hold numbers up to `top`."""
        tree = self.tree(uid)
        target = exp.DataType.build(kind, dialect="snowflake")
        def cast_here(t) -> list[str]:  # noqa: ANN001
            out = []
            for cast in (t.find_all(exp.Cast, exp.TryCast) if t is not None else []):
                if cast.to == target:
                    out += [c.name.upper() for c in cast.this.find_all(exp.Column)]
                    # zone.value['factor']::number(6, 3): the key read out of the document
                    out += [b.expressions[0].name.upper() for b in cast.this.find_all(exp.Bracket)
                            if b.expressions and isinstance(b.expressions[0], exp.Literal) and b.expressions[0].is_string]
                    out += [str(k.this).upper() for j in cast.this.find_all(exp.JSONExtract) if isinstance(j.expression, exp.JSONPath)
                            for k in j.expression.expressions[-1:] if isinstance(k, exp.JSONPathKey)]
            return out

        names = cast_here(tree)
        if not names:  # the cast sits in a view upstream, and fails when this model reads it
            for dep in sorted(self._ancestors(uid)):
                if dep.startswith(("model.", "snapshot.")) and dep in self.sql_of:
                    names += cast_here(self.tree(dep))
        changed = False
        flat = lambda text: re.sub(r"[^a-z0-9]", "", text.lower())  # noqa: E731
        wanted = {flat(n) for c in names for n in [c, *self.origins(uid, c)]}
        for table in self.sources_of(uid):
            # the same for a number inside a document (`zone.value['factor']::number(6, 3)`, or `locationFactor` read
            # upstream and cast here as `location_factor`)
            for col, holder in (self.tables[table].get("columns") or {}).items():
                for path, field in ((holder.get("fields") or {}).items() if holder.get("gen") == "object" else ()):
                    last = re.sub(r"~\w+|\[\]", "", path).split(".")[-1]
                    if field.get("gen") == "dist" and flat(last) in wanted and max(field.get("v") or [0]) > top:
                        points = len(field.get("p") or [0, 1])
                        field["v"] = [round(top * i / max(points - 1, 1), 4) for i in range(points)]
                        field.setdefault("p", [0, 1])
                        self.retyped.add(table)
                        self.learned.append(f"{table}.{col}: field {path} cast to {kind}, bounded at {top}.")
                        changed = True
        for name in dict.fromkeys(n for c in names for n in [c, *self.origins(uid, c)]):
            for table in self.sources_of(uid):
                gen = (self.tables[table].get("columns") or {}).get(name)
                if not gen or gen.get("gen") != "dist" or max(gen.get("v") or [0]) <= top:
                    continue
                points = len(gen.get("p") or [0, 1])
                gen["v"] = [round(top * i / max(points - 1, 1), 4) for i in range(points)]
                gen.setdefault("p", [0, 1])
                self.retyped.add(table)
                self.learned.append(f"{table}.{name}: cast to {kind}, bounded at {top}.")
                changed = True
        self.dirty |= changed
        return changed

    def array_values(self, uid: str) -> None:
        """`array_except(skus, ['a', 'b'])`: the array column holds elements of that list."""
        tree = self.tree(uid)
        for node in (tree.find_all(exp.Func) if tree is not None else []):
            args = list(node.iter_expressions())
            lists = [a for a in args if isinstance(a, exp.Array) and a.expressions and all(isinstance(e, exp.Literal) and e.is_string for e in a.expressions)]
            columns = [a for a in args if isinstance(a, exp.Column)]
            if len(lists) != 1 or len(columns) != 1:
                continue
            for name in self.origins(uid, columns[0].name.upper()):
                for table in self.sources_of(uid):
                    gen = (self.tables[table].get("columns") or {}).get(name)
                    if gen and gen.get("gen") == "array" and not gen.get("values"):
                        gen["values"] = [e.name for e in lists[0].expressions]
                        self.retyped.add(table)
                        self.dirty = True

    def split_number(self, uid: str, name: str) -> bool:
        """`split_part(split_part(value, ':', 2), ',', 1) as field_id`, later read as a number: the text
        column holds delimited pieces, and that piece is a number. Generate text of that shape."""
        changed = False
        for node_id in [uid, *sorted(a for a in self._ancestors(uid) if a.startswith(("model.", "snapshot.")))]:
            tree = self.tree(node_id)
            for alias in (tree.find_all(exp.Alias) if tree is not None else []):
                if alias.alias.upper() != name:
                    continue
                arg, template = alias.this, "{n}"
                while isinstance(arg, (exp.Cast, exp.TryCast, exp.Paren, exp.Trim, exp.SplitPart, exp.Replace)):
                    if isinstance(arg, exp.SplitPart):
                        delimiter, part = arg.args.get("delimiter"), arg.args.get("part_index")
                        if not (isinstance(delimiter, exp.Literal) and isinstance(part, exp.Literal) and part.is_int):
                            break
                        # (every piece a number, and one more after the one read: `12.4.0`; a later lesson that reads a
                        # piece further on makes it longer, never back into text)
                        template = delimiter.name.join([*["{n}"] * (int(part.name) - 1), template, "{n}"])
                    arg = arg.this
                if not isinstance(arg, exp.Column) or template == "{n}":
                    continue
                scope = alias.find_ancestor(exp.Select)
                produced = scope is not None and scope.find(exp.Lateral, exp.TableFromRows, exp.Unnest) is not None \
                    and arg.name.upper() in ("VALUE", "SEQ", "INDEX", "KEY", "PATH", "THIS")
                longer = lambda held: template.count("{n}") > str(held.get("template") or "").count("{n}")  # noqa: E731
                # the text is a value inside a document, named in the same query: `row['version']::varchar as full_version`
                key = None
                for other in tree.find_all(exp.Alias):
                    inner = other.this
                    while isinstance(inner, (exp.Cast, exp.TryCast, exp.Paren)):
                        inner = inner.this
                    if other.alias.upper() == arg.name.upper() and isinstance(inner, exp.Bracket) and inner.expressions \
                            and isinstance(inner.expressions[0], exp.Literal) and inner.expressions[0].is_string:
                        key = inner.expressions[0].name.lower()
                for table in (self.sources_of(uid) if key else []):
                    for holder in (self.tables[table].get("columns") or {}).values():
                        fields = holder.get("fields") if holder.get("gen") == "object" else None
                        for path, field in list((fields or {}).items()):
                            if re.sub(r"~\w+|\[\]", "", path).split(".")[-1].lower() == key and field.get("gen") in ("template", "dist") \
                                    and not field.get("templates") and longer(field):  # (also a number an earlier lesson made of it)
                                fields[path] = {"gen": "template", "template": template}
                                self.retyped.add(table)
                                self.learned.append(f"{table}: field {path}: {name} is a piece of it read as a number; generated as {template!r}.")
                                changed = True
                for table in ([] if produced else self.sources_of(uid)):  # `value` of a table function is no source column
                    columns = self.tables[table].get("columns") or {}
                    column = arg.name.upper()
                    held = columns.get(column) or {}
                    if held.get("gen") in ("hash_id", "sequence", "fk") or ("{n}" in str(held.get("template") or "") and not longer(held)):
                        continue  # a key, or text that already has this many numbers in it: another table's column failed
                    if column in columns and columns[column] != {"gen": "template", "template": template}:
                        columns[column] = {"gen": "template", "template": template}
                        self.retyped.add(table)
                        self.learned.append(f"{table}.{column}: {name} is a piece of it read as a number; generated as {template!r}.")
                        changed = True
                if changed:
                    continue
                # the pieces come from an array written out as text (ARRAY_TO_STRING, then SPLIT_TO_TABLE on
                # '},{'): it is an array of objects whose first field is the number
                shape = {"gen": "array", "fields": {"id": "number", "value": "text"}}
                for written in tree.find_all(exp.ArrayToString):
                    source = written.this
                    for table in (self.sources_of(uid) if isinstance(source, exp.Column) else []):
                        columns = self.tables[table].get("columns") or {}
                        if source.name.upper() in columns and columns[source.name.upper()] != shape:
                            columns[source.name.upper()] = dict(shape)
                            self.retyped.add(table)
                            self.learned.append(f"{table}.{source.name.upper()}: written out and split into fields, one read as a number; "
                                                "generated as an array of {id, value} objects.")
                            changed = True
        self.dirty |= changed
        return changed

    def split_numbers(self, uid: str) -> bool:
        """`split_part(version, '.', 2)::number`: every piece the model reads as a number is one."""
        tree = self.tree(uid)
        shapes: dict[str, tuple[str, int]] = {}
        for cast in (tree.find_all(exp.Cast, exp.TryCast) if tree is not None else []):
            piece = cast.this.unnest()
            if not (cast.to.is_type("int", "bigint", "decimal", "double", "float") and isinstance(piece, exp.SplitPart)
                    and isinstance(piece.this, exp.Column)):
                continue
            delimiter, part = piece.args.get("delimiter"), piece.args.get("part_index")
            if isinstance(delimiter, exp.Literal) and isinstance(part, exp.Literal) and part.is_int and 0 < int(part.name) <= 8:
                column = piece.this.name.upper()
                # regexp_replace(nullif(p.version, ''), '[^0-9.]+') as cleaned_version, taken apart further down: the
                # column behind the name, when the same query gives it one
                for alias in tree.find_all(exp.Alias):
                    inner = alias.this
                    while isinstance(inner, (exp.RegexpReplace, exp.Nullif, exp.Trim, exp.Cast, exp.TryCast, exp.Paren, exp.Lower, exp.Upper)):
                        inner = inner.this
                    if alias.alias.upper() == column and isinstance(inner, exp.Column) and inner.name.upper() != column:
                        column = inner.name.upper()
                        break
                shapes[column] = (delimiter.name, max(int(part.name), shapes.get(column, ("", 0))[1]))
        changed = False
        for column, (delimiter, count) in shapes.items():
            fresh = {"gen": "template", "template": delimiter.join(["{n}"] * max(count, 2))}
            for table in self.sources_of(uid):
                columns = self.tables[table].get("columns") or {}
                # (the same value read out of a document by that name, in another branch of what the model reads)
                for held in columns.values():
                    field = (held.get("fields") or {}).get(column.lower()) if held.get("gen") == "object" else None
                    if field is not None and field == {"gen": "template", "template": f"{column.lower()}_{{hex}}"}:
                        held["fields"][column.lower()] = dict(fresh)
                        self.retyped.add(table)
                        self.learned.append(f"{table}: field {column.lower()}: its pieces are read as numbers; generated as {fresh['template']!r}.")
                        changed = True
                if column not in columns:  # (read under another name upstream)
                    renamed = [n for n in self.origins(uid, column, strict=True) if n in columns]
                    if not renamed:
                        continue
                    column_here = renamed[0]
                else:
                    column_here = column
                held = columns[column_here]
                if held.get("templates") and held.get("gen") == "template":
                    # `version ilike '%-pre'` elsewhere: the shapes it already has, with numbers where made-up text was
                    shaped = [str(t).replace("{hex}", fresh["template"]) if "{n}" not in str(t) else str(t) for t in held["templates"]
                              if "{hex}" in str(t) or "{n}" in str(t)]
                    shaped = list(dict.fromkeys(t for t in shaped if not re.fullmatch(r"[a-z0-9_]+_" + re.escape(fresh["template"]), t)))
                    wanted = {"gen": "template", "templates": [fresh["template"], *[t for t in shaped if t != fresh["template"]]]}
                    if held != wanted:
                        columns[column_here] = wanted
                        self.retyped.add(table)
                        self.learned.append(f"{table}.{column_here}: its pieces are read as numbers; generated as {wanted['templates']!r}.")
                        changed = True
                    continue
                column = column_here
                if held.get("gen") == "template" and held.get("templates"):
                    continue
                if held.get("gen") == "template" and delimiter and set(str(held.get("template", "")).split(delimiter)) == {"{n}"} \
                        and str(held["template"]).count("{n}") >= max(count, 2):
                    continue  # (already numbers, and as many as this model reads: another model reads more of them)
                if column in columns and columns[column] != fresh and columns[column].get("template") != fresh["template"] \
                        and columns[column].get("gen") in (*_FREE, "sequence", "dist", "hash_id"):
                    if columns[column].get("gen") in ("sequence", "hash_id"):
                        self._unkey(table)  # `version` took for a key: nothing can reference 1.2.3
                    columns[column] = dict(fresh)
                    self.retyped.add(table)
                    self.learned.append(f"{table}.{column}: its pieces are read as numbers; generated as {fresh['template']!r}.")
                    changed = True
        self.dirty |= changed
        return changed

    def split_format(self, uid: str, column: str, fmt: str) -> str:
        """`to_date(split_part(col, ' - ', 2), fmt)`: the column holds several dates in that format,
        joined by the delimiter. The format that makes every part parse."""
        tree = self.tree(uid)
        for node in (tree.find_all(exp.StrToTime, exp.StrToDate, exp.TsOrDsToDate, exp.TsOrDsToTimestamp) if tree is not None else []):
            arg, out = node.this, fmt
            while isinstance(arg, (exp.Cast, exp.TryCast, exp.Paren, exp.Trim, exp.Nullif, exp.SplitPart, exp.Right, exp.Left)):
                if isinstance(arg, exp.SplitPart):
                    delimiter, part = arg.args.get("delimiter"), arg.args.get("part_index")
                    if isinstance(delimiter, exp.Literal) and isinstance(part, exp.Literal) and part.is_int:
                        out = delimiter.name.join([out] * max(2, int(part.name)))
                elif isinstance(arg, exp.Right):
                    out = "run_" + out  # right(task_instance, 8): the date is how the text ends
                elif isinstance(arg, exp.Left):
                    out = out + "_run"
                arg = arg.this
            if isinstance(arg, exp.Column) and arg.name.upper() == column and out != fmt:
                return out
        return fmt

    def retype_column(self, uid: str, name: str, hint: str, fmt: str | None = None, direct: bool = False,
                      made_up: bool = False) -> bool:
        """The model converts column `name` to `hint`: make the sources it reads generate that. `direct`: the name is a
        source column's own (it was read off a generated value), not one to follow back through the models."""
        changed = False
        tables = self.sources_of(uid)
        # and the source columns an output column is made from
        # a date to add days to, text to compare with text, a number: only the columns whose value it is
        names = [name] if direct else list(dict.fromkeys(
            [name, *self.origins(uid, name, strict=hint in ("DAY", "TEXT", "VARIANT", "BIGINT", "DOUBLE"))]))
        for table, name in [(t, n) for t in tables for n in names]:
            columns = self.tables[table].get("columns") or {}
            if name not in columns:  # a name the spec keeps in its case (`"Desktop_Readership"`)
                name = next((c for c in columns if c.startswith('"') and column_name(c).upper() == name.upper()), name)
            if name not in columns:  # "Sum of Open Opportunities" is sum_of_open_opportunities in generated text
                flat = re.sub(r"\W+", "_", name).strip("_").upper()
                name = next((c for c in columns if re.sub(r"\W+", "_", column_name(c)).strip("_").upper() == flat), name)
            gen = columns.get(name)
            if gen is None:
                continue
            kind = gen.get("gen")
            if direct and made_up and not (kind == "template" and not gen.get("format")
                                           and (gen.get("template") == f"{column_name(name).lower()}_{{hex}}" or gen.get("templates"))):
                continue  # the value that failed is made-up text (`version_3fa2...`): this column makes something else by now
            numeric = hint in ("BIGINT", "DOUBLE")
            fresh = None
            kept_text = self.__dict__.setdefault("kept_text", set())  # columns a comparison showed to be text
            if hint == "TEXT":
                kept_text.add((table, name))
            as_text = str(gen.get("type", "")).upper() in ("VARCHAR", "TEXT", "STRING") and kind in (
                "sequence", "dist", "fk", "time_offset", "event_time", "updated_at", "categorical")
            reads = {"BIGINT": ("sequence", "dist", "fk"), "DOUBLE": ("sequence", "dist", "fk"),
                     "DATE": ("time_offset", "event_time", "updated_at"), "TIMESTAMP": ("time_offset", "event_time", "updated_at"),
                     "EPOCH": ("sequence", "dist"), "BOOLEAN": ("categorical",)}.get(hint)
            hashed = kind == "fk" and any(d.get("gen") == "hash_id" for d in (
                self.tables.get(str(gen.get("ref", "")).upper(), {}).get("columns") or {}).values())
            if as_text and hint != "TEXT" and not fmt and (reads is None or kind in reads) and not (numeric and hashed):
                continue  # already holds numbers, dates or booleans as text: a cast reads them (a reference to hashes does not)
            if kind in ("lifecycle", "loaded_at", "by"):
                continue  # (`by`: the value goes by another column, each case with a kind of its own)
            if kind in ("object", "array") and (gen.get("fields") or kind == "array") and hint not in ("VARIANT", "ARRAY", "TEXT"):
                continue  # a document the models read fields of: the value that failed is one of its fields
            if hint == "VARIANT" and kind not in _FREE:
                continue  # keys, times and numbers the spec already knows are not documents
            if numeric and kind == "hash_id":
                if _text_ids(gen):
                    continue  # ids the SQL names as text (`id = '0013p00001rIvwnAAC'`), or takes apart: not numbers
                fresh = {**gen, "gen": "sequence"}  # a text key read as a number: count instead of hashing
            elif numeric and kind == "fk":
                parent = self.tables.get(str(gen.get("ref", "")).upper(), {}).get("columns") or {}
                key = next((c for c, d in parent.items() if d.get("gen") == "hash_id"), None)
                if key is not None and _text_ids(parent[key]) and (table, name) in kept_text:
                    continue  # compared with text elsewhere, and its key is text: the number that failed is not this column's
                if key is not None and _text_ids(parent[key]):
                    # the model reads the same column of other tables too, and there it holds plain numbers (a UNION
                    # of event tables takes the type of the first): those are the odd ones out. They refer to the
                    # same key, as this one does, and the UNION is of text
                    own = self.__dict__.setdefault("own_numbers", set())  # columns found below to be numbers of their own
                    odd = [t for t in tables if t != table and (self.tables[t].get("columns") or {}).get(name, {}).get("gen") == "dist"
                           and not self.tables[t]["columns"][name].get("unique") and (t, name) not in own
                           and str(self.tables[t]["columns"][name].get("type", "BIGINT")).upper() in ("BIGINT", "DOUBLE", "INTEGER")]
                    for other in odd:
                        self.tables[other]["columns"][name] = {k: v for k, v in gen.items() if k in ("gen", "ref", "skew", "length", "null_rate")}
                        self.retyped.add(other)
                        self.learned.append(f"{other}.{name}: holds numbers where {table}.{name}, read beside it, refers to {gen['ref']}.{key}; "
                                            "generated as a reference to it too.")
                    if odd:
                        changed = True
                        continue
                    # the key it refers to is text the SQL takes apart or names (`1.2.3`), and this column is read as
                    # a number: it does not hold that key. A number of its own
                    columns[name] = guess(column_name(name), hint) if guess(column_name(name), hint).get("gen") == "dist" else \
                        {"gen": "dist", "type": "BIGINT" if hint == "BIGINT" else "DOUBLE", "p": [0, 1], "v": [1, 1000]}
                    own.add((table, name))  # (and not an odd one out, made a reference again by the next table read beside it)
                    self.retyped.add(table)
                    self.learned.append(f"{table}.{name}: read as a number, but {gen['ref']}.{key} which it was taken to refer to "
                                        "holds text; generated as a number of its own.")
                    changed = True
                    continue
                if key is None:
                    continue
                parent[key] = {**parent[key], "gen": "sequence"}  # the reference follows its parent's key
                self.retyped.add(str(gen["ref"]).upper())
                self.learned.append(f"{gen['ref']}.{key}: read as a number through {table}.{name}, now a sequence.")
                changed = True
                continue
            elif numeric and (kind in ("sequence", "dist") or (kind == "pool" and gen.get("numeric"))):
                continue
            elif numeric and (kind == "pool" and not gen.get("numeric") or kind == "template" and re.fullmatch(
                    r"\w+_\{n\}", str(gen.get("template") or "")) and not gen.get("templates")):
                # an id shared across tables by the joins between them, read as a number: every column that shares
                # it holds numbers from here on, so the joins still match
                pool = str(gen.get("pool") or str(gen["template"])[: -len("_{n}")])
                for other, spec in self.tables.items():
                    for col, d in (spec.get("columns") or {}).items():
                        if d.get("gen") == "pool" and d.get("pool") == pool and not d.get("numeric"):
                            d["numeric"] = True
                            d.pop("type", None)
                            self.retyped.add(other)
                        elif d.get("gen") == "template" and d.get("template") == f"{pool}_{{n}}" and not d.get("templates"):
                            spec["columns"][col] = {"gen": "dist", "type": "BIGINT", "p": [0, 1], "v": [1, 1000], "unique": True,
                                                    **({"follows": d["follows"]} if d.get("follows") else {})}
                            self.retyped.add(other)
                self.learned.append(f"{table}.{name}: read as a number; the ids it shares with other tables ({pool}) are numbers now.")
                changed = True
                continue
            elif hint in ("DATE", "TIMESTAMP") and not fmt and (kind == "pool" or kind == "template" and re.fullmatch(
                    r"\w+_\{n\}", str(gen.get("template") or "")) and not gen.get("templates")):
                # a value shared across tables by the joins between them, read as a date (the month of a budget sheet and
                # of the sheet of actuals): in every table that shares it, the same run of days, one per row
                pool = str(gen.get("pool") or str(gen["template"])[: -len("_{n}")])
                day = {"gen": "time_offset", **({"type": "DATE"} if hint == "DATE" else {}), "p": [0, 0.5, 1],
                       "seconds": [0, 86400, 604800], "unique": True, "every_days": 1}
                for other, spec in self.tables.items():
                    for col, d in (spec.get("columns") or {}).items():
                        if (d.get("gen") == "pool" and d.get("pool") == pool) or (
                                d.get("gen") == "template" and d.get("template") == f"{pool}_{{n}}" and not d.get("templates")):
                            spec["columns"][col] = dict(day)
                            self.retyped.add(other)
                self.learned.append(f"{table}.{name}: read as a date; the values it shares with other tables ({pool}) are days now.")
                changed = True
                continue
            elif fmt:
                fresh = {"gen": "time_offset", "format": fmt, "p": [0, 0.5, 1], "seconds": [0, 86400, 604800]}
            elif hint == "EPOCH":
                if gen.get("epoch"):
                    continue
                fresh = {"gen": "time_offset", "epoch": True, "p": [0, 0.5, 1], "seconds": [0, 86400, 604800]}
            elif hint == "BOOLEAN":
                if str(gen.get("type", "")).upper() == "BOOLEAN":
                    continue
                fresh = {"gen": "categorical", "type": "BOOLEAN", "values": {True: 0.5, False: 0.5}}
            elif hint == "TEXT":
                # the SQL treats it as text (compares it with '', or with a word) and may still cast it:
                # keep what it generates and hold it as text
                if kind == "pool" and gen.get("numeric") and not gen.get("type"):
                    fresh = {**gen, "type": "VARCHAR"}  # ids shared as numbers, compared with '' here: the same digits, held as text
                elif kind in ("hash_id", "template", "pool", "object", "array") or str(gen.get("type", "")).upper() in ("VARCHAR", "TEXT", "STRING"):
                    continue
                elif kind == "categorical" and str(gen.get("type", "")).upper() != "BOOLEAN":
                    continue
                else:
                    fresh = {**gen, "type": "VARCHAR"}
            elif hint == "ARRAY":
                if kind == "array":
                    continue
                if kind == "object" and any(str(path).startswith("[]") for path in gen.get("fields") or {}):
                    # a document whose places start with `[]` is a list already, with what its elements hold; held as
                    # text it is not one the model can flatten as it is, so it is held as a VARIANT
                    if not gen.get("type"):
                        continue
                    fresh = {k: v for k, v in gen.items() if k != "type"}
                else:
                    fresh = {"gen": "array"}
            elif hint == "DAY":  # `col + 1`: only a DATE takes a number of days
                if str(gen.get("type", "")).upper() == "DATE" or gen.get("format") or gen.get("epoch"):
                    continue
                fresh = {"gen": "time_offset", "type": "DATE", "p": [0, 0.5, 1], "seconds": [0, 86400, 604800]}
            elif hint in ("DATE", "TIMESTAMP"):
                if kind in ("time_offset", "event_time", "updated_at") and not gen.get("format") and not gen.get("epoch"):
                    continue
                if gen.get("format") and not re.search(r"%[YymdjbB]", str(gen["format"])):
                    continue  # a time of day (`%H:%M:%S`), read next to its date: it stays one
                if gen.get("format") and not re.search(r"%[dj]", str(gen["format"])) and not fmt:
                    continue  # a year and a month (`%Y%m`) the models complete with a day before casting: it stays that
                fresh = {"gen": "time_offset", **({"type": "DATE"} if hint == "DATE" else {}), "p": [0, 0.5, 1], "seconds": [0, 86400, 604800]}
            else:
                fresh = guess(column_name(name), hint)
                if fresh["gen"] in _FREE:
                    continue
            if numeric and (table, name) in kept_text and fresh.get("gen") not in _FREE:
                fresh = {**fresh, "type": "VARCHAR"}  # read as a number here and compared with text there: numbers, held as text
            if kind in ("sequence", "hash_id") and fresh.get("gen") not in ("sequence", "hash_id"):
                self._unkey(table)  # it was the table's key and is not one any more
            if "follows" in gen and fresh.get("gen") != "sequence":
                fresh["follows"] = gen["follows"]
            within_bounds(fresh, self.bounds.get((table, name)))
            if fresh == gen:
                continue
            columns[name] = fresh
            self.retyped.add(table)
            self.__dict__.setdefault("_taught", set()).add((table, name))  # (a failed build said so: a later reading leaves it)
            self.learned.append(f"{table}.{name}: used as {fresh.get('format') or hint}, retyped.")
            changed = True
        # relations that start out empty (read before they are built, or stand-ins): the declared type
        wanted = {"TEXT": "VARCHAR", "BIGINT": "BIGINT", "DOUBLE": "DOUBLE", "BOOLEAN": "BOOLEAN", "DATE": "DATE",
                  "TIMESTAMP": "TIMESTAMP", "ARRAY": "JSON", "VARIANT": "JSON", "DAY": "DATE"}.get(hint)
        tree = self.tree(uid)
        if wanted and tree is not None and not changed:
            # a declared column takes the type only when it is that value itself, not something made from it
            declared = list(dict.fromkeys([names[0], *self.origins(uid, names[0], strict=True)]))
            for fq in self.real_tables(tree, {c.alias.upper(): c.this for c in tree.find_all(exp.CTE)}):
                for name in declared:
                    if (fq, name) in self.__dict__.setdefault("_holds_text_after_all", set()):
                        continue  # declared a document once, and then text was written into it
                    if fq in self.existing and (self.existing[fq].get("columns") or {}).get(name) not in (None, wanted):
                        self.existing[fq]["columns"][name] = wanted
                        self.create_existing(fq)
                    elif fq in self.pending and self.pending[fq].get(name) not in (None, wanted):
                        self.pending[fq][name] = wanted
                        self.create_pending(fq)
                    else:
                        continue
                    self.learned.append(f"{fq}.{name}: used as {hint}, declared {wanted}.")
                    changed = True
        self.dirty |= changed
        return changed

    def parsed_as_url(self, uid: str, message: str) -> bool:
        """`PARSE_URL(landing_page)['parameters']['utm_campaign']`: Snowflake refuses text without a scheme (`Error
        parsing URL: scheme not specified`), naming no column. Each column the model parses holds web addresses, with
        the query parameters the model reads."""
        tree = self.tree(uid) if "Error parsing URL" in message else None
        if tree is None:
            return False
        url = getattr(exp, "ParseUrl", None)
        changed = False
        for call in tree.find_all(*([url] if url else []), exp.Anonymous):
            if isinstance(call, exp.Anonymous) and call.name.upper() != "PARSE_URL":
                continue
            arg = (call.expressions[0] if isinstance(call, exp.Anonymous) and call.expressions else call.this)
            arg = arg.unnest() if isinstance(arg, exp.Expression) else None
            if not isinstance(arg, exp.Column):
                continue
            params = sorted({b.expressions[0].name for c in tree.find_all(url or exp.Anonymous) if c.this == call.this
                             for b in [c.parent.parent] if isinstance(c.parent, exp.Bracket) and isinstance(b, exp.Bracket)
                             and c.parent.expressions and c.parent.expressions[0].name.lower() == "parameters"
                             and b.expressions and isinstance(b.expressions[0], exp.Literal)})
            query = "&".join(f"{p}={p.lower()}_{{hex}}" for p in params)
            for table, name in [(t, n) for t in self.sources_of(uid) for n in self.origins(uid, arg.name.upper())]:
                columns = self.tables[table].get("columns") or {}
                if name not in columns or str(columns[name].get("template", "")).startswith("https://"):
                    continue
                if columns[name].get("gen") in ("sequence", "hash_id"):
                    self._unkey(table)
                columns[name] = {"gen": "template",
                                 "template": f"https://www.example.com/{name.lower()}/{{hex}}" + (f"?{query}" if query else "")}
                self.retyped.add(table)
                self.learned.append(f"{table}.{name}: read with PARSE_URL, generated as web addresses.")
                changed = True
        if changed:
            self.dirty = True
        return changed

    def parsed_as_ip(self, uid: str) -> bool:
        """PARSE_IP(col, 'inet') on a column that was not generated as addresses."""
        tree = self.tree(uid)
        changed = False
        parse_ip = getattr(exp, "ParseIp", exp.Anonymous)
        for call in (tree.find_all(exp.Anonymous, parse_ip) if tree is not None else []):
            if isinstance(call, exp.Anonymous):
                arg = call.expressions[0].unnest() if call.name.upper() == "PARSE_IP" and call.expressions else None
            else:
                arg = call.this.unnest()
            if not isinstance(arg, exp.Column):
                continue
            for table, name in [(t, n) for t in self.sources_of(uid) for n in self.origins(uid, arg.name.upper())]:
                columns = self.tables[table].get("columns") or {}
                if name in columns and columns[name].get("gen") != "ip":
                    if columns[name].get("gen") in ("sequence", "hash_id"):
                        self._unkey(table)
                    # `split_part(network, '/', 2)::int` beside it: networks, written 10.2.3.0/24
                    cidr = any(isinstance(cut.this.unnest(), exp.Column) and cut.this.unnest().name.upper() == arg.name.upper()
                               and isinstance(cut.args.get("delimiter") or cut.args.get("expression"), exp.Literal)
                               and (cut.args.get("delimiter") or cut.args.get("expression")).name == "/"
                               for cut in tree.find_all(exp.SplitPart, exp.Split))
                    columns[name] = {"gen": "ip", **({"cidr": True} if cidr else {})}
                    self.retyped.add(table)
                    self.learned.append(f"{table}.{name}: read with PARSE_IP, generated as addresses.")
                    changed = True
        self.dirty |= changed
        return changed

    def drop_filler(self, uid: str, value: str) -> bool:
        """`replace(replace(hybrid__c, 'Yes', '1'), 'No', '0')::int` met `other_hybrid__c`, the value a categorical
        column carries for "anything else": this column has nothing else."""
        m = re.fullmatch(r"other_(\w+)", value)
        changed = False
        for table in self.sources_of(uid) if m else []:
            gen = (self.tables[table].get("columns") or {}).get(m.group(1).upper())
            values = gen.get("values") if gen and gen.get("gen") == "categorical" else None
            if isinstance(values, dict) and value in values and len(values) > 1:
                del values[value]
                total = sum(values.values()) or 1
                gen["values"] = {k: round(v / total, 4) for k, v in values.items()}
                self.retyped.add(table)
                self.learned.append(f"{table}.{m.group(1).upper()}: every value is converted by the model; no other values generated.")
                changed = True
        self.dirty |= changed
        return changed

    def text_merge_key(self, uid: str) -> bool:
        """dbt's merge compares the model's unique key with the table standing for the model, whose key
        was declared a number by its name (`ip_address_hash`) and holds text."""
        node = self.nodes.get(uid) or {}
        own = _fq(node["relation_name"]) if node.get("relation_name") else None
        key = (node.get("config") or {}).get("unique_key")
        keys = [str(k).upper().strip('"') for k in ([key] if isinstance(key, str) else key or [])]
        held = self.existing.get(own, {}).get("columns") if own else None
        changed = False
        for k in keys:
            if held and held.get(k) in ("BIGINT", "DOUBLE"):
                held[k] = "VARCHAR"
                changed = True
        if changed:
            self.create_existing(own)
            self.learned.append(f"{own}: its merge key holds text, declared VARCHAR.")
        return changed

    def cast_to_a_number(self, uid: str, name: str) -> bool:
        """Whether the model itself reads column `name` as a number: `name::int`, `to_number(name)`, `name + 1`."""
        tree = self.tree(uid)
        if tree is None:
            return False
        for cast in tree.find_all(exp.Cast, exp.TryCast, exp.ToNumber):
            if (isinstance(cast, exp.ToNumber) or cast.to.is_type("float", "double", "decimal", "int", "bigint")) and \
                    any(c.name.upper() == name for c in self._cast_reads(cast.this) if isinstance(c, exp.Column)):
                return True
        for node in tree.find_all(exp.Add, exp.Sub, exp.Mul, exp.Div, exp.Sum, exp.Avg):
            sides = [x.unnest() for x in (node.this, node.args.get("expression")) if x is not None]
            if any(isinstance(x, exp.Column) and x.name.upper() == name for x in sides):
                return True
        return False

    def compared_with_a_hash(self, uid: str, name: str, what: str = "a hash") -> bool:
        """An MD5 would not convert to a number: column `name` holds hashes (a surrogate key), and what the
        model compares it with was generated, or declared, as a number. That side is text too."""
        changed = False
        tree = self.tree(uid)
        own = _fq(self.nodes[uid]["relation_name"]) if (self.nodes.get(uid) or {}).get("relation_name") else None
        relations = self.real_tables(tree, {c.alias.upper(): c.this for c in tree.find_all(exp.CTE)}) if tree is not None else set()
        for fq in {*relations, *([own] if own else [])}:  # dbt's merge compares the model's key with the table standing for it
            for held in (self.existing.get(fq, {}).get("columns"), self.pending.get(fq)):
                if held and held.get(name) in ("BIGINT", "DOUBLE"):
                    held[name] = "VARCHAR"
                    self.create_existing(fq) if fq in self.existing else self.create_pending(fq)
                    self.learned.append(f"{fq}.{name}: compared with {what}, declared VARCHAR.")
                    changed = True
        # a hook that merges an MD5('-1') row into the model on this key: the key itself is text
        changed |= self.retype_column(uid, name, "TEXT")
        for eq in (tree.find_all(exp.EQ) if tree is not None else []):
            sides = [eq.this.unnest(), eq.expression.unnest()]
            if all(isinstance(x, exp.Column) for x in sides) and any(x.name.upper() == name for x in sides):
                for other in sides:
                    if other.name.upper() != name:
                        changed |= self.retype_column(uid, other.name.upper(), "TEXT")
        return changed

    def _unkey(self, table: str) -> None:
        """A table lost its key column: what referenced it becomes an ordinary column."""
        for other, spec in self.tables.items():
            for col, gen in list((spec.get("columns") or {}).items()):
                if gen.get("gen") == "fk" and str(gen.get("ref", "")).upper() == table:
                    spec["columns"][col] = guess(col, None)
                    self.retyped.add(other)

    def repair(self) -> None:
        """Keep the spec loadable whatever was learned: a reference needs a parent with a key."""
        if os.environ.get("FAUXFLAKE_FIT_WATCH"):
            self._watch(self.__dict__.get("_last_watched") or self._watched(), "something other than an error's lesson (seen at repair)")
        from .init import chain_versions

        for table, spec in self.tables.items():  # (a spec made before snapshot sources were generated as versions)
            if chain_versions(spec.get("columns") or {}):
                self.retyped.add(table)
                self.learned.append(f"{table}: a dbt snapshot kept as a source; each version is valid until the next.")
        keyed = {t for t, spec in self.tables.items()
                 if any(d.get("gen") in ("sequence", "hash_id") for d in (spec.get("columns") or {}).values())}
        for table, spec in self.tables.items():
            for col, gen in list((spec.get("columns") or {}).items()):
                if gen.get("gen") == "fk" and str(gen.get("ref", "")).upper() not in keyed:
                    spec["columns"][col] = guess(col, None)
                    self.learned.append(f"{table}.{col}: {gen.get('ref')} has no key any more; no longer a reference to it.")
                elif (table, col) in self.links and gen.get("gen") != "fk" and (table, col) not in self.relinked \
                        and str(self.links[table, col].get("ref", "")).upper() in keyed and gen in (guess(col, None), guess(col, "VARCHAR")):
                    # a reference a lesson about its table (or about the key it points at) turned into made-up values,
                    # with nothing learned about the column itself: the rows it joined would never meet again. Put back, once
                    spec["columns"][col] = dict(self.links[table, col])
                    self.relinked.add((table, col))
                    self.retyped.add(table)
                    self.learned.append(f"{table}.{col}: refers to {self.links[table, col].get('ref')} again.")
                elif self._holds_text(gen) and re.match(r"BIGINT|INT|SMALLINT|DECIMAL|NUMERIC|DOUBLE|FLOAT|HUGEINT", str(gen.get("type") or "").upper()):
                    # a number type left over from before the column's values were known to be text: the cast would fail
                    gen.pop("type")
                    self.learned.append(f"{table}.{col}: holds text now; the number type an earlier guess gave it is dropped.")
            # a category learned by running the project (the values a model pivots or filters on) may be what the
            # shapes of a text in the same table begin with
            columns = spec.get("columns") or {}
            before = {col: gen.get("begins_with") for col, gen in columns.items()}
            follow_categories(columns)
            for col, gen in columns.items():
                if gen.get("begins_with") and gen.get("begins_with") != before.get(col):
                    self.retyped.add(table)
                    self.learned.append(f"{table}.{col}: its shapes begin with values of {gen['begins_with']}; each row's text "
                                        "begins with the row's own.")
        for table, col in address_emails(self.tables):
            self.retyped.add(table)
            self.learned.append(f"{table}.{col}: holds emails; every value is an address.")

    def _holds_text(self, gen: dict) -> bool:
        number = lambda v: isinstance(v, (int, float)) or re.fullmatch(r"-?\d+(\.\d+)?", str(v)) is not None  # noqa: E731
        kind = gen.get("gen")
        if kind == "pool":
            return not gen.get("numeric")
        if kind == "template":
            return any(re.sub(r"\{n\}", "", str(t)) != "" for t in (gen.get("templates") or [gen.get("template")]))
        if kind == "categorical":
            return any(not number(v) for v in gen.get("values") or {})
        if kind == "row_of":
            return any(v is not None and not number(v) for v in gen.get("values") or [])
        if kind == "hash_id":
            return True
        if kind == "fk":
            parent = self.tables.get(str(gen.get("ref", "")).upper(), {}).get("columns") or {}
            return any(d.get("gen") == "hash_id" for d in parent.values())
        return False

    def retype(self, value: str, hint: str, fmt: str | None = None, only: set[str] | None = None) -> bool:
        """The generated text `value` was converted to `hint`: retype the column(s) that made it.
        Generated text starts with its column's name, which is how the column is found."""
        tokens = value.split()
        changed = False
        for position, token in enumerate(tokens):
            name = token.rsplit("_", 1)[0].upper() if "_" in token else ""
            for table, t in self.tables.items():
                if only and table not in only:
                    continue  # a column of that name in a table the model does not read is another column
                gen = (t.get("columns") or {}).get(name)
                for holder in (t.get("columns") or {}).values():  # the same, for a field inside an object column
                    fields = holder.get("fields") if holder.get("gen") == "object" else None
                    for path, field in list((fields or {}).items()):
                        if re.sub(r"~\w+|\[\]", "", path).split(".")[-1].upper() == name and field.get("gen") in _FREE and not field.get("format"):
                            fresh = {"gen": "time_offset", "format": fmt, "p": [0, 0.5, 1], "seconds": [0, 86400, 604800]} if fmt \
                                else guess(name, hint)
                            if fresh["gen"] not in _FREE or (field["gen"] == "template" and fresh["gen"] != "template"):
                                fields[path] = fresh
                                self.retyped.add(table)
                                self.learned.append(f"{table}: field {path} used as {fresh.get('format') or hint}, retyped.")
                                changed = True
                if not gen or gen.get("gen") not in _FREE or gen.get("type") or gen.get("format"):
                    continue
                if re.fullmatch(r".+_[0-9a-f]{12}", token) and gen.get("gen") == "template" and not gen.get("templates") \
                        and gen.get("template") != f"{name.lower()}_{{hex}}":
                    continue  # (made-up text failed; this column has been given a shape since and makes none)
                if fmt:  # parsed with an explicit format: text in that format
                    fresh = {"gen": "time_offset", "format": fmt, "p": [0, 0.5, 1], "seconds": [0, 86400, 604800]}
                elif hint == "TIMESTAMP" and len(tokens) > 1 and position > 0:
                    # `date_col || ' ' || time_col` read as a timestamp: this one is the time of day
                    fresh = {"gen": "time_offset", "format": "%H:%M:%S", "p": [0, 0.5, 1], "seconds": [0, 86400, 604800]}
                else:
                    fresh = guess(name, hint)
                if fresh["gen"] in _FREE:
                    continue
                if "follows" in gen:
                    fresh["follows"] = gen["follows"]
                within_bounds(fresh, self.bounds.get((table, name)))
                t["columns"][name] = fresh
                self.retyped.add(table)
                self.learned.append(f"{table}.{name}: used as {fresh.get('format') or hint}, retyped.")
                changed = True
        self.dirty |= changed
        return changed

    def make_variant(self, col: str, field: str) -> bool:
        changed = False
        for table, t in self.tables.items():
            gen = (t.get("columns") or {}).get(col.upper())
            if gen and gen.get("gen") in _FREE and not gen.get("type"):
                t["columns"][col.upper()] = {"gen": "object", "fields": {field.lower(): guess(field, None)}}
                self.retyped.add(table)
                self.learned.append(f"{table}.{col.upper()}: read as an object ({field}), retyped.")
                changed = True
            elif gen and gen.get("gen") == "object" and field.lower() not in gen.get("fields", {}) and field.upper() not in gen.get("fields", {}):
                gen.setdefault("fields", {})[field.lower()] = guess(field, None)
                self.retyped.add(table)
                changed = True
        self.dirty |= changed
        return changed

    # --- which source owns a column

    def tree(self, uid: str):  # noqa: ANN201
        if uid not in self.trees:
            box: dict = {}

            def parse() -> None:
                try:
                    box["tree"] = sqlglot.parse_one(self.sql_of[uid] if uid in self.sql_of else self.sketch(uid), read="snowflake")
                except BaseException:  # noqa: BLE001 - also RecursionError on SQL nested thousands deep
                    box["tree"] = None

            # in a thread of its own: generated SQL can nest deeper than the main thread's stack allows
            worker = threading.Thread(target=parse, name="fauxflake-parse")
            worker.start()
            worker.join()
            self.trees[uid] = box.get("tree")
        return self.trees[uid]

    def sketch(self, uid: str) -> str:
        """A model that never compiled still says which columns it reads. Its Jinja, with ref() and
        source() replaced by relation names, star() by `*` and everything else dropped, is close
        enough to SQL to read them from."""
        raw = self.nodes[uid].get("raw_code") or ""
        by_name = {n["name"]: n.get("relation_name") for n in self.nodes.values() if n.get("relation_name")}

        def expression(m: re.Match) -> str:
            inner = m.group(1)
            if re.search(r"\bstar\s*\(", inner):
                return "*"
            ref = re.search(r"\bref\s*\(\s*(?:'[^']*'\s*,\s*)?'([^']+)'", inner)
            if ref and by_name.get(ref.group(1)):
                return by_name[ref.group(1)]
            return "NULL"

        text = re.sub(r"\{#.*?#\}", "", raw, flags=re.S)
        text = re.sub(r"\{%.*?%\}", "", text, flags=re.S)
        return re.sub(r"\{\{(.*?)\}\}", expression, text, flags=re.S)

    def real_tables(self, node: exp.Expression, ctes: dict[str, exp.Expression], depth: int = 0) -> set[str]:
        out: set[str] = set()
        for t in node.find_all(exp.Table):
            name = t.name.upper()
            if not t.db and name in ctes:
                if depth < 6:
                    out |= self.real_tables(ctes[name], ctes, depth + 1)
            elif t.catalog and t.db:
                out.add(f"{t.catalog.upper()}.{t.db.upper()}.{name}")
        return out

    def passthrough(self, fq: str):  # noqa: ANN201
        """The single relation a model is a `select *` of, if that is what it is."""
        uid = self.by_rel.get(fq) or self.relation_owner.get(fq)
        if uid and uid not in self.sql_of and (self.nodes.get(uid) or {}).get("compiled_code"):
            self.sql_of[uid] = self.nodes[uid]["compiled_code"].strip().rstrip(";")
        t = self.tree(uid) if uid else None
        if t is None:
            return None
        ctes = {c.alias.upper(): c.this for c in t.find_all(exp.CTE)}
        tables = self.real_tables(t, ctes)
        if not t.find(exp.Star):
            # a macro wrote out the columns it found (`select "A", "B" from source`): still everything of that table
            top = t.unnest()
            listed = isinstance(top, exp.Select) and top.expressions and all(
                isinstance(e, exp.Column) or (isinstance(e, exp.Alias) and isinstance(e.this, exp.Column) and e.alias.upper() == e.this.name.upper())
                for e in top.expressions) and not top.args.get("joins") and not top.args.get("group")
            return next(iter(tables)) if listed and len(tables) == 1 else None
        # `select *` all the way down to one relation. A CTE that picks or renames columns
        # (`select email, optedout as opted_out from t`) is a projection, whatever `select *` follows it
        return self._star_owner(t, ctes)

    def defines(self, fq: str, col: str) -> bool:
        """The model writes `col` out itself (`select o.id as sfid, o.* from source o`): it is not one its star passes
        on, and the source must not get one (the star would then give the model two: Snowflake refuses that)."""
        uid = self.by_rel.get(fq) or self.relation_owner.get(fq)
        t = self.tree(uid) if uid else None
        if t is None:
            return False
        top = t.unnest()
        while isinstance(top, exp.SetOperation):
            top = top.left.unnest()
        return isinstance(top, exp.Select) and any(
            e.alias_or_name.upper() == col.upper() for e in top.expressions
            if not (isinstance(e, exp.Star) or (isinstance(e, exp.Column) and isinstance(e.this, exp.Star))))

    def _star_owner(self, node: exp.Expression, ctes: dict[str, exp.Expression]) -> str | None:
        """`select s.*, p.sku from a s join b p ...`: the columns nobody lists are those of `s`."""
        for _ in range(8):
            node = node.unnest()
            while isinstance(node, exp.SetOperation):  # the same table stacked on itself
                node = node.left.unnest()
            if not isinstance(node, exp.Select) or node.args.get("from_") is None:
                return None
            stars = [e for e in node.expressions if isinstance(e, exp.Star) or (isinstance(e, exp.Column) and isinstance(e.this, exp.Star))]
            listed = len(node.expressions) > 2 and not node.args.get("joins") and not node.args.get("group") and all(
                isinstance(e, exp.Column) or (isinstance(e, exp.Alias) and isinstance(e.this, exp.Column) and e.alias.upper() == e.this.name.upper())
                for e in node.expressions)  # dbt_utils.star written out
            if not stars and not listed:
                return None
            owner = next((e.table.upper() for e in stars if isinstance(e, exp.Column) and e.table), None)
            relations = [node.args["from_"].this, *[j.this for j in node.args.get("joins") or []]]
            chosen = next((r for r in relations if owner and r.alias_or_name.upper() == owner), None) if owner else relations[0]
            if isinstance(chosen, exp.Subquery):
                node = chosen.this
            elif isinstance(chosen, exp.Table) and not chosen.db and chosen.name.upper() in ctes:
                node = ctes[chosen.name.upper()]
            elif isinstance(chosen, exp.Table) and chosen.catalog and chosen.db:
                return f"{chosen.catalog.upper()}.{chosen.db.upper()}.{chosen.name.upper()}"
            else:
                return None
        return None

    def _union_members(self, fq: str) -> bool:
        """Is `fq` a model that only stacks generated tables (dbt_utils.union_relations, directly or
        through a macro of the project)? Remember which."""
        if fq in self.unions:
            return True
        uid = self.by_rel.get(fq) or self.relation_owner.get(fq)
        if not uid or uid not in self.nodes:
            return False
        if uid not in self.sql_of and self.nodes[uid].get("compiled_code"):
            self.sql_of[uid] = self.nodes[uid]["compiled_code"].strip().rstrip(";")
        tree = self.tree(uid)
        top = tree.unnest() if tree is not None else None
        if not isinstance(top, exp.SetOperation):
            return False
        members: list[str] = []
        ctes = {c.alias.upper(): c.this for c in tree.find_all(exp.CTE)}
        pile = [top]
        while pile:
            node = pile.pop().unnest()
            if isinstance(node, exp.SetOperation):
                pile += [node.left, node.right]
                continue
            source = node.args.get("from_") if isinstance(node, exp.Select) and not node.args.get("joins") else None
            behind = self.real_tables(source, ctes) if source is not None else set()  # also through `with a as (select ... from t)`
            if len(behind) != 1:
                return False
            members.append(next(iter(behind)))
        members = [m for m in dict.fromkeys(members) if m in self.tables or ((self.by_rel.get(m) or self.relation_owner.get(m)) and m != fq)]
        if not members:
            return False
        self.unions[fq] = members
        return True

    def _is_snapshot(self, fq: str) -> bool:
        uid = self.by_rel.get(fq) or self.relation_owner.get(fq)
        return (self.nodes.get(uid) or {}).get("resource_type") == "snapshot"

    def kept_by_snapshot(self, fq: str, col: str) -> bool:
        """A model reads from a snapshot a column the snapshotted model no longer writes. The snapshot
        table in production still has it, from when it did: the table is there before the build, with
        the columns the snapshot gives it and that one."""
        try:
            columns = {r[0]: r[1] for r in self.emu.duck.execute(f"describe {quoted(fq)}").fetchall()}
        except Exception:  # noqa: BLE001 - not built yet: nothing to start from
            return False
        if not columns or col in columns:
            return False
        # and the other columns its readers name that it lacks, in the same round: a build shows one at a time
        owner = self.by_rel.get(fq) or self.relation_owner.get(fq)
        also = [c for c in (self.columns_children_read(owner) if (self.nodes.get(owner) or {}).get("relation_name") else [])
                if c != col and c not in columns and not _WRITTEN_BY_DBT.match(c)]
        for name in [col, *also]:
            columns[name] = duck_type(guess(name, None))
            try:
                self.emu.duck.execute(f'alter table {quoted(fq)} add column if not exists "{name}" {columns[name]}')
            except Exception:  # noqa: BLE001, S110
                pass
        keeps = sorted({*((self.existing.get(fq) or {}).get("keeps") or []), col, *also})
        self.existing[fq] = {"columns": columns, "as": "table", "keeps": keeps}
        emulator.KEPT[fq] = {c: columns[c] for c in keeps if c in columns}
        col = ", ".join([col, *also[:5]]) + (" ..." if len(also) > 5 else "")
        self.learned.append(f"{fq}: {col} is read from this snapshot and the model it snapshots no longer writes it; "
                            f"the snapshot table starts out with the column, as it does where it has history.")
        self.dirty = True
        return True

    def blameable(self, fq: str, depth: int = 0) -> bool:
        if fq in self.tables or fq in self.existing or fq in self.pending or self._union_members(fq) or self._is_snapshot(fq) \
                or self.lists_columns(fq):
            return True
        parent = self.passthrough(fq) if depth <= 8 else None
        return bool(parent) and self.blameable(parent, depth + 1)

    def lists_columns(self, fq: str) -> bool:
        node = self.nodes.get(self.by_rel.get(fq) or self.relation_owner.get(fq) or "")
        return bool(node) and getattr(self, "project", None) is not None \
            and bool(re.search(r"union_relations|star\(", node.get("raw_code") or ""))

    def through_listed_columns(self, fq: str, col: str, depth: int = 0) -> bool:
        """A model that writes out the columns it finds (`union_relations`, `star`) was promised a column
        while it could not be compiled; once it is built it has only what its tables have. The tables
        it turned out to read get the column."""
        if not self.lists_columns(fq):
            return False
        owner = self.by_rel.get(fq) or self.relation_owner.get(fq)
        node, project = self.nodes[owner], self.project
        path = project.target_path / "compiled" / node["package_name"] / node["original_file_path"]
        try:
            tree = sqlglot.parse_one(path.read_text(), dialect="snowflake")
        except Exception:  # noqa: BLE001 - not built yet, or not SQL
            return False
        read = {f"{t.catalog.upper()}.{t.db.upper()}.{t.name.upper()}" for t in tree.find_all(exp.Table) if t.catalog and t.db}
        # everything it was promised and everything read from it, in one round
        wanted = list(dict.fromkeys([col, *self.pending.get(fq, {}), *self.columns_children_read(owner)]))
        added = any([self.add_column(t, c) for t in sorted(read) if t in self.tables for c in wanted])
        # a union of models that are unions themselves (events of every app, stacked): the column is asked of each
        for t in sorted(read):
            if t not in self.tables and t != fq and depth <= 6 and self.blameable(t, depth + 1) and self.blame(t, col, depth + 1):
                added = True
        return added

    def blame(self, fq: str, col: str, depth: int = 0) -> bool:
        if fq in self.tables:
            return self.add_column(fq, col)
        if self._union_members(fq):  # a model that unions tables by a column list: the tables need the column
            # and the other columns its children read, in one go: each round of a build shows only one
            owner = self.by_rel.get(fq) or self.relation_owner.get(fq)
            wanted = [col, *[c for c in (self.columns_children_read(owner) if owner in self.nodes else []) if c != col]]
            wanted = [c for c in wanted if not _WRITTEN_BY_DBT.match(c)]
            added = 0
            for name in wanted:
                for table in self.unions[fq]:
                    if table not in self.tables:  # a model stacked with others: whatever it is made of
                        if depth <= 8 and name == col and self.blameable(table, depth + 1) and self.blame(table, name, depth + 1):
                            added += 1
                        continue
                    if name not in self.tables[table].setdefault("columns", {}):
                        # stacked tables share a shape: what a sister table learned about the column holds here too
                        known = next((self.tables[t]["columns"][name] for t in self.unions[fq]
                                      if t in self.tables and name in (self.tables[t].get("columns") or {})
                                      and self.tables[t]["columns"][name].get("gen") not in ("sequence", "hash_id", "fk")), None)
                        self.tables[table]["columns"][name] = copy.deepcopy(known) if known else guess(name, None)
                        self.retyped.add(table)
                        added += 1
            if added:
                self.learned.append(f"{fq}: {', '.join(wanted[:6])}{' ...' if len(wanted) > 6 else ''} read from it, "
                                    f"added to the {len(self.unions[fq])} tables it unions.")
                self.dirty = True
            return bool(added)
        if fq in self.pending:
            if col in self.pending[fq]:
                return self.through_listed_columns(fq, col)
            self.pending[fq][col] = duck_type(guess(col, None))
            self.create_pending(fq)
            return True
        if fq in self.existing and self._is_snapshot(fq) and self.kept_by_snapshot(fq, col):
            return True  # (the snapshot is built and lacks it: the note in the spec alone does not put it there)
        if fq in self.existing:
            columns = self.existing[fq].setdefault("columns", {})
            added = col not in columns
            if added:
                columns[col] = duck_type(guess(col, None))
                self.create_existing(fq)
            # the stand-in is replaced when the model builds: what the model selects from needs it too
            parent = self.passthrough(fq) if depth <= 8 and not self.defines(fq, col) else None
            if parent and parent != fq and self.blameable(parent, depth + 1) and self.blame(parent, col, depth + 1):
                added = True
            elif not parent and self.through_listed_columns(fq, col, depth):
                added = True  # (a union the project also reads by name: its own tables need the column)
            return added
        if self.lists_columns(fq) and self.through_listed_columns(fq, col):
            return True
        parent = self.passthrough(fq) if depth <= 8 and not self.defines(fq, col) else None
        if self._is_snapshot(fq) and not (parent and self.blameable(parent, depth + 1)):
            return self.kept_by_snapshot(fq, col)
        if parent and self.blame(parent, col, depth + 1):
            try:  # the model was already built without the column: give it one so the pass can go on
                self.emu.duck.execute(f'alter table {quoted(fq)} add column if not exists "{col}" varchar')
            except Exception:  # noqa: BLE001, S110
                pass
            return True
        return False

    def cased_column(self, candidates: set[str], col: str, written: str, tree: exp.Expression | None = None) -> bool:
        """`"Date_Added"::date`: a quoted name is that name in its case, so the source's column DATE_ADDED is not it.
        The one source that has the column in upper case gets it in the case the model writes, in its place, and so
        do the source's other columns the model quotes in a case of their own (a sheet's columns come one by one)."""
        key = f'"{written}"'  # (in the spec, a name in double quotes keeps its case)

        def source(fq, depth=0):  # noqa: ANN001, ANN202 - a model that is a `select *` of a source passes the name on
            if fq in self.tables or depth > 8:
                return fq
            parent = self.passthrough(fq)
            return source(parent, depth + 1) if parent else fq
        candidates = {source(c) for c in candidates}
        having = [c for c in sorted(candidates) if c in self.tables and col in (self.tables[c].get("columns") or {})]
        if len(having) != 1 or key in self.tables[having[0]]["columns"]:
            only = next(iter(candidates)) if len(candidates) == 1 else None
            if only in self.tables and not having and key not in (self.tables[only].get("columns") or {}):
                self.tables[only].setdefault("columns", {})[key] = guess(written, None)
                self.retyped.add(only)
                self.learned.append(f'{only}."{written}": read by a model in its case, added.')
                self.dirty = True
                return True
            return False
        table = self.tables[having[0]]
        names = {col: written}
        for ident in tree.find_all(exp.Identifier) if tree is not None else ():
            other = ident.name
            if ident.quoted and other != other.upper() and other.upper() in table["columns"] and f'"{other}"' not in table["columns"]:
                names.setdefault(other.upper(), other)

        def renamed(value):  # noqa: ANN001, ANN202 - and where its sister columns name it (follows, keyed_by, ...)
            if isinstance(value, dict):
                return {k: renamed(v) for k, v in value.items()}
            if isinstance(value, list):
                return [renamed(v) for v in value]
            return names.get(value, value) if isinstance(value, str) else value
        table["columns"] = {(f'"{names[name]}"' if name in names else name): renamed(spec) for name, spec in table["columns"].items()}
        self.retyped.add(having[0])
        for upper, cased in names.items():
            self.learned.append(f'{having[0]}.{cased}: read as "{cased}", a quoted name in its case; renamed from {upper}.')
        self.dirty = True
        return True

    def missing_column(self, sql_key: str, message: str) -> bool:
        m = next((m for m in (p.search(message) for p in _MISSING) if m), None)
        t = self.tree(sql_key) if m else None
        if t is None:
            return False
        ctes = {c.alias.upper(): c.this for c in t.find_all(exp.CTE)}
        col = m.group("col").upper().split(".")[-1].strip('"')
        if not re.fullmatch(r"[\w$ ]+", col) and not (f"'\"{m.group('col').split('.')[-1].strip(chr(34))}\"'" in message
                                                    and re.fullmatch(r'[^"\n]+', col)):
            return False  # (in double quotes a name can hold anything: a sheet's `"Size (bytes)"`)
        candidates: set[str] = set()
        alias = (m.groupdict().get("table") or "").upper()
        if alias:
            for c in t.find_all(exp.Column):  # `s` can name a different table in each CTE: take the one in scope
                select = c.find_ancestor(exp.Select)
                if c.name.upper() != col or c.table.upper() != alias or select is None or select.args.get("from_") is None:
                    continue
                for rel in [select.args["from_"].this, *[j.this for j in select.args.get("joins") or []]]:
                    if rel.alias_or_name.upper() != alias:
                        continue
                    if isinstance(rel, exp.Table) and rel.catalog and rel.db:
                        candidates.add(f"{rel.catalog.upper()}.{rel.db.upper()}.{rel.name.upper()}")
                    elif isinstance(rel, exp.Table) and rel.name.upper() in ctes:
                        owner = self._star_owner(ctes[rel.name.upper()], ctes)
                        candidates |= {owner} if owner else self.real_tables(ctes[rel.name.upper()], ctes)
                    elif isinstance(rel, exp.Subquery):
                        owner = self._star_owner(rel.this, ctes)
                        candidates |= {owner} if owner else self.real_tables(rel.this, ctes)
        if alias and not candidates:
            for tb in t.find_all(exp.Table):
                if tb.alias_or_name.upper() != alias:
                    continue
                if not tb.db and tb.name.upper() in ctes:
                    candidates |= self.real_tables(ctes[tb.name.upper()], ctes)
                elif tb.catalog and tb.db:
                    candidates.add(f"{tb.catalog.upper()}.{tb.db.upper()}.{tb.name.upper()}")
            if not candidates and alias in ctes:
                candidates = self.real_tables(ctes[alias], ctes)
            for sub in t.find_all(exp.Subquery):  # `(select * from t where ...) so ... so.col`
                if not candidates and sub.alias.upper() == alias:
                    candidates = self.real_tables(sub.this, ctes)
            if alias in ("DBT_INTERNAL_SOURCE", "DBT_INTERNAL_DEST"):
                # dbt's own merge on the model's unique key: what the model selects lacks the key, and so
                # does the empty table that stands for the model before its first build
                owners = {c for c in self.real_tables(t, ctes) if self.blameable(c)}
                return any([self.blame(c, col) for c in sorted(owners)])
        if not candidates:
            candidates = self.real_tables(t, ctes)
        candidates = {c for c in candidates if self.blameable(c)}
        written = m.group("col").split(".")[-1].strip('"')
        if f"'\"{written}\"'" in message and written != written.upper() and self.cased_column(candidates, col, written, t):
            return True
        if len(candidates) > 1:
            # several sources could own it: the one already known to have a column of that name
            # cannot be the one missing it
            lacking = {c for c in candidates if c not in self.tables or col not in self.tables[c].get("columns", {})}
            candidates = lacking or candidates
        if len(candidates) > 1:
            # still ambiguous: prefer the tables this very SELECT reads directly
            direct = {f"{tb.catalog.upper()}.{tb.db.upper()}.{tb.name.upper()}" for tb in t.find_all(exp.Table) if tb.catalog and tb.db}
            if len(candidates & direct) == 1:
                candidates &= direct
        if len(candidates) > 1 and not alias:
            # read bare in a SELECT with one table and no join: that table's, whatever else the model reads
            certain: set[str] = set()
            for c in t.find_all(exp.Column):
                select = c.find_ancestor(exp.Select)
                if c.table or c.name.upper() != col or select is None or select.args.get("from_") is None or select.args.get("joins"):
                    continue
                certain |= self.real_tables(select.args["from_"], ctes) & candidates
            if certain:
                return any([self.blame(c, col) for c in sorted(certain)])
        if len(candidates) > 1 and not alias:
            # the model names the column with a table elsewhere (`opp.end_date`): that table owns it
            owners: set[str] = set()
            for c in t.find_all(exp.Column):
                if c.name.upper() != col or not c.table:
                    continue
                for tb in t.find_all(exp.Table):
                    if tb.alias_or_name.upper() != c.table.upper():
                        continue
                    owners |= {f"{tb.catalog.upper()}.{tb.db.upper()}.{tb.name.upper()}"} if tb.catalog and tb.db \
                        else self.real_tables(ctes.get(tb.name.upper(), tb), ctes)
            if len(owners & candidates) == 1:
                candidates &= owners
        if len(candidates) > 1 and not alias:
            # an unqualified column belongs to the table in its SELECT's FROM
            mains: set[str] = set()
            for c in t.find_all(exp.Column):
                select = c.find_ancestor(exp.Select)
                source = select.args.get("from_") if select is not None and not c.table and c.name.upper() == col else None
                if source is not None:  # not a table joined to it, nor one a subquery in its WHERE reads
                    mains |= self.real_tables(source, ctes)
            if len(candidates & mains) == 1:
                candidates &= mains
            else:
                # `where updated_at >= (select max(updated_at) from <its own table>)`: each SELECT reads
                # the column from its own FROM table, and each of those tables lacks it
                singles: set[str] = set()
                for c in t.find_all(exp.Column):
                    select = c.find_ancestor(exp.Select)
                    source = select.args.get("from_") if select is not None and not c.table and c.name.upper() == col else None
                    if source is not None and not select.args.get("joins"):
                        owners = self.real_tables(source, ctes) & candidates
                        singles |= owners if len(owners) == 1 else set()
                if len(singles) > 1:
                    return any([self.blame(c, col) for c in sorted(singles)])
        if len(candidates) > 1 and not alias:
            # a CTE that lists its columns (`sdd as (select server_id, min(...) as first_active_date ...)`) has
            # exactly those: a bare column read next to it comes from a relation that passes everything on
            wide: set[str] = set()
            for c in t.find_all(exp.Column):
                select = c.find_ancestor(exp.Select)
                if c.table or c.name.upper() != col or select is None or select.args.get("from_") is None:
                    continue
                for rel in [select.args["from_"].this, *[j.this for j in select.args.get("joins") or []]]:
                    body = ctes.get(rel.name.upper()) if isinstance(rel, exp.Table) and not rel.db else \
                        rel.this if isinstance(rel, exp.Subquery) else None
                    top = body.unnest() if body is not None else None
                    if isinstance(top, exp.Select) and not any(
                            isinstance(e, exp.Star) or (isinstance(e, exp.Column) and isinstance(e.this, exp.Star)) for e in top.expressions):
                        continue
                    wide |= self.real_tables(body if body is not None else rel, ctes) & candidates
            if wide and wide < candidates:
                candidates = wide
        if len(candidates) > 1 and not alias:
            # `left join mapping on form_url_clean = bizible_url`: a bare column in a join's ON that no relation
            # has yet is the joined relation's, the one the condition is there to bring in
            joined: set[str] = set()
            for c in t.find_all(exp.Column):
                join = c.find_ancestor(exp.Join)
                on = join.args.get("on") if join is not None and not c.table and c.name.upper() == col else None
                if on is not None and any(x is c for x in on.find_all(exp.Column)):
                    joined |= self.real_tables(join.this, ctes) & candidates
            if len(joined) == 1:
                candidates = joined
        if len(candidates) > 1 and not alias:
            # still several: the relation whose name shares the most words with the column's
            # (`pathfactory_content_type` and `..._to_pathfactory_mapping`)
            words = {w for w in re.split(r"[\W_]+", col.lower()) if len(w) > 2}
            score = {c: len(words & set(re.split(r"[\W_]+", c.split(".")[-1].lower()))) for c in candidates}
            best = max(score.values())
            if best and list(score.values()).count(best) == 1:
                candidates = {c for c, n in score.items() if n == best}
        if len(candidates) > 1 and self._unioned(t, ctes, candidates):
            # `select * from a union all select * from b`: the branches line up, so every one of them has it
            return any([self.blame(c, col) for c in sorted(candidates)])
        if len(candidates) != 1:
            return False
        owner = next(iter(candidates))
        if not self.blame(owner, col):
            return False
        if owner in self.tables:
            # one error names one column; the model usually reads many more from the same table
            # (a wide config table, read with `select *`): add them all now, not one run at a time
            for name in [*self.read_through(t, owner), *self.read_past_a_listing(t, ctes, owner, col)]:
                if name != col and re.fullmatch(r"[\w$ ]+", name):
                    self.add_column(owner, name)
        elif owner in self.existing or owner in self.unions or self.passthrough(owner):
            # the same for a relation that passes a source on (`select o.* from source o ...`, read by its name):
            # every column the model reads from it is the source's, and is asked for now
            for name in [*self.read_through(t, owner), *self.bare_columns_of(t, ctes, owner)]:
                if name != col and re.fullmatch(r"[\w$ ]+", name):
                    self.blame(owner, name)
        return True

    def bare_columns_of(self, tree: exp.Expression, ctes: dict[str, exp.Expression], owner: str) -> list[str]:
        """Columns written without a table in a SELECT that joins `owner` to relations whose columns are all
        known (CTEs that list theirs, tables that exist): the ones none of those has are the owner's."""
        out: list[str] = []
        for select in tree.find_all(exp.Select):
            relations = [r for r in [select.args["from_"].this if select.args.get("from_") is not None else None,
                                     *[j.this for j in select.args.get("joins") or []]] if r is not None]
            mine = [r for r in relations if isinstance(r, exp.Table) and r.catalog and r.db
                    and f"{r.catalog.upper()}.{r.db.upper()}.{r.name.upper()}" == owner]
            if len(mine) != 1 or len(relations) < 2:
                continue
            known: set[str] = set()
            for r in relations:
                if r is mine[0]:
                    continue
                body = ctes.get(r.name.upper()) if isinstance(r, exp.Table) and not r.db else r.this if isinstance(r, exp.Subquery) else None
                top = body.unnest() if body is not None else None
                while isinstance(top, exp.SetOperation):
                    top = top.left.unnest()
                if isinstance(top, exp.Select) and not any(
                        isinstance(e, exp.Star) or (isinstance(e, exp.Column) and isinstance(e.this, exp.Star)) for e in top.expressions):
                    known |= {e.alias_or_name.upper() for e in top.expressions}
                elif isinstance(r, exp.Table) and r.catalog and r.db:
                    known |= {c.upper() for c in self._columns_of(f"{r.catalog.upper()}.{r.db.upper()}.{r.name.upper()}")}
                else:
                    known = None  # a relation that passes on columns nobody listed: no telling whose a bare one is
                    break
            if known is None:
                continue
            own = {p.alias.upper() for p in select.expressions if isinstance(p, exp.Alias)}
            for c in select.find_all(exp.Column):
                name = c.name.upper()
                if not c.table and c.find_ancestor(exp.Select) is select and not isinstance(c.this, exp.Star) \
                        and name not in known and name not in own and name not in out:
                    out.append(name)
        return out

    def read_past_a_listing(self, tree: exp.Expression, ctes: dict[str, exp.Expression], owner: str, col: str) -> list[str]:
        """`with d as (select "A", "B", max(t) as m from T group by "A", "B") select a, b, c, e from d`: the CTE
        was written out from the columns T had when the model compiled, so the SELECT that reads `c` from it
        reads its other missing columns from T too. All of them now, not one compile at a time."""
        out: list[str] = []
        for c in tree.find_all(exp.Column):
            select = c.find_ancestor(exp.Select)
            if c.table or c.name.upper() != col or select is None or select.args.get("joins") or select.args.get("from_") is None:
                continue
            source = select.args["from_"].this
            inner = ctes.get(source.name.upper()) if isinstance(source, exp.Table) and not source.db else None
            inner = inner.unnest() if inner is not None else None
            if not isinstance(inner, exp.Select) or inner.find(exp.Star) or self.real_tables(inner, ctes) != {owner}:
                continue
            given = {e.alias_or_name.upper() for e in inner.expressions}
            own = {e.alias.upper() for e in select.expressions if isinstance(e, exp.Alias)}
            for other in select.find_all(exp.Column):
                name = other.name.upper()
                if not other.table and other.find_ancestor(exp.Select) is select and name not in given and name not in out \
                        and (name not in own or any(isinstance(e, exp.Alias) and e.alias.upper() == name and any(
                            x.name.upper() == name for x in e.this.find_all(exp.Column)) for e in select.expressions)):
                    out.append(name)
        return out

    def read_through(self, tree: exp.Expression, fq: str) -> list[str]:
        """Columns a query certainly reads from table `fq`: qualified with its alias, or bare where it
        is the only table, also through a CTE or subquery that is a `select *` of it."""
        out: list[str] = []
        for tb in tree.find_all(exp.Table):
            if not (tb.catalog and tb.db) or f"{tb.catalog.upper()}.{tb.db.upper()}.{tb.name.upper()}" != fq:
                continue
            out += self.columns_read(tree, tb)
            select = tb.find_ancestor(exp.Select)
            starred = select is not None and any(
                isinstance(e, exp.Star) or (isinstance(e, exp.Column) and isinstance(e.this, exp.Star)
                                            and (not e.table or e.table.upper() == tb.alias_or_name.upper()))
                for e in select.expressions)
            holder = select.parent if starred else None
            name = holder.alias.upper() if isinstance(holder, (exp.CTE, exp.Subquery)) and holder.alias else None
            if not name:
                continue
            # `s.*, row_number() over (...) as row_num`: what it writes out beside the star is not the table's
            written = {e.alias_or_name.upper() for e in select.expressions
                       if not (isinstance(e, exp.Star) or (isinstance(e, exp.Column) and isinstance(e.this, exp.Star)))}
            if isinstance(holder, exp.CTE):
                for other in tree.find_all(exp.Table):
                    if other.name.upper() == name and not other.db:
                        out += [c for c in self.columns_read(tree, other) if c not in written]
            else:
                outer = holder.find_ancestor(exp.Select)
                out += [c.name.upper() for c in (outer.find_all(exp.Column) if outer is not None else [])
                        if c.table and c.table.upper() == name and not isinstance(c.this, exp.Star) and c.name.upper() not in written]
        return list(dict.fromkeys(out))

    def _unioned(self, tree: exp.Expression, ctes: dict[str, exp.Expression], candidates: set[str]) -> bool:
        """Are these tables the branches of one UNION of `select *`s?"""
        for union in tree.find_all(exp.SetOperation):
            if isinstance(union.parent, exp.SetOperation):
                continue
            members: set[str] = set()
            branches = [union]
            while branches:
                node = branches.pop().unnest()
                if isinstance(node, exp.SetOperation):
                    branches += [node.left, node.right]
                elif isinstance(node, exp.Select) and node.find(exp.Star):
                    members |= self.real_tables(node, ctes)
                else:
                    members = set()
                    break
            if candidates <= members and members:
                return True
        return False

    def _source_behind(self, fq: str, depth: int = 0) -> str | None:
        """The generated table a relation is a `select *` of, however many models lie between."""
        if fq in self.tables:
            return fq
        parent = self.passthrough(fq) if depth <= 8 else None
        return self._source_behind(parent, depth + 1) if parent else None

    def _columns_of(self, fq: str) -> list[str]:
        db, schema, name = fq.split(".")
        rows = self.emu.duck.execute("select column_name from information_schema.columns where table_catalog = ? and table_schema = ? "
                                     "and table_name = ? order by ordinal_position", [db, schema, name]).fetchall()
        return [r[0] for r in rows]

    def union_widths(self, sql_key: str, message: str) -> bool:
        """`select * from a union all select * from b` with branches of different widths: a branch that
        is a source read with `select *` (its columns were never stated) has the other branch's columns."""
        tree = self.tree(sql_key)
        if "same number of result columns" not in message or tree is None:
            return False
        ctes = {c.alias.upper(): c.this for c in tree.find_all(exp.CTE)}
        changed = False
        for union in tree.find_all(exp.SetOperation):
            if isinstance(union.parent, exp.SetOperation):
                continue
            relations: list[str] = []
            pile = [union]
            while pile:
                node = pile.pop().unnest()
                if isinstance(node, exp.SetOperation):
                    pile += [node.left, node.right]
                    continue
                plain = isinstance(node, exp.Select) and node.expressions and all(
                    isinstance(e, (exp.Star, exp.Column)) for e in node.expressions)  # `select *`, or dbt_utils.star written out
                source = node.args.get("from_") if plain and not node.args.get("joins") else None
                tables = self.real_tables(source, ctes) if source is not None else set()  # not what a WHERE subquery reads
                if len(tables) != 1:
                    relations = []
                    break
                relations.append(next(iter(tables)))
            shapes = {r: self._columns_of(r) for r in relations}
            fixed = [cols for r, cols in shapes.items() if cols and self._source_behind(r) is None]
            target = fixed[0] if fixed else max(shapes.values(), key=len, default=[])
            for relation, cols in shapes.items():
                source = self._source_behind(relation)
                if source is None or cols == target or not target:
                    continue
                old = self.tables[source].get("columns") or {}
                extra = [] if fixed else [c for c in old if c not in target and old[c].get("gen") != "loaded_at"]
                fresh = {c: old.get(c) or guess(c, None) for c in [*target, *extra]}
                if list(fresh) == list(old):
                    continue
                self.tables[source]["columns"] = fresh
                self.retyped.add(source)
                self.learned.append(f"{source}: unioned with {len(target)} named columns, given the same ones.")
                changed = True
        self.dirty |= changed
        return changed

    def origins(self, uid: str, name: str, depth: int = 0, strict: bool = False) -> list[str]:
        """Source column names behind an output column: follows `x as name`, and the bare columns a
        CASE or COALESCE falls back to, through the models upstream."""
        out = [name]
        if depth > 4:
            return out
        for node_id in [uid, *sorted(self._ancestors(uid))]:
            tree = self.tree(node_id) if node_id == uid or node_id.startswith(("model.", "snapshot.")) else None
            if tree is None:
                continue
            for alias in tree.find_all(exp.Alias):
                if alias.alias.upper() != name:
                    continue
                inner = alias.this
                if strict:  # only the columns whose value it is: through casts, min/max and coalesce
                    found = [c for c in self._cast_reads(inner.this if isinstance(inner, (exp.Max, exp.Min, exp.AnyValue)) else inner)
                             if isinstance(c, exp.Column)] if not inner.find(exp.Add, exp.Sub, exp.Mul, exp.Div) else []
                    for col in found:
                        if col.name.upper() != name:
                            out += self.origins(node_id, col.name.upper(), depth + 1, strict=True)
                    continue
                found = [inner] if isinstance(inner, exp.Column) else []
                if isinstance(inner, exp.Case):  # what the branches give, not what they test
                    for e in [*(i.args.get("true") for i in inner.args.get("ifs") or []), inner.args.get("default")]:
                        found += list(e.find_all(exp.Column))[:2] if e is not None else []
                elif isinstance(inner, exp.Coalesce):  # coalesce(a, b, c) as n: each of them is that value
                    found += [c for c in self._cast_reads(inner) if isinstance(c, exp.Column)]
                elif not found and isinstance(inner, (exp.Max, exp.Min, exp.AnyValue)) and isinstance(inner.this, exp.Column):
                    found.append(inner.this)  # max(ts) as max_ts: the same kind of value
                elif not found and not inner.find(exp.Window, exp.AggFunc, exp.Subquery):
                    # a cast, a concatenation, a function of one or two columns: `concat(period, '01') as period_id`
                    columns = list(inner.find_all(exp.Column))
                    found += columns if len({c.name.upper() for c in columns}) <= 2 else []
                for col in found:
                    if col.name.upper() != name:
                        out += self.origins(node_id, col.name.upper(), depth + 1)
        return list(dict.fromkeys(out))

    def udf_input(self, sql_key: str, message: str) -> bool:
        """A Python function of the project raised on generated text. What it failed to decode says
        what the column holds: base64 of JSON, or JSON."""
        if "Python exception occurred while executing the UDF" not in message:
            return False
        shape = None
        if re.search(r"Incorrect padding|base64|Invalid base64", message):
            value = "e30="  # base64 of {}
        elif re.search(r"Expecting value|JSONDecodeError|Extra data", message):
            value = "{}"
        elif re.search(r"Symbol\.iterator|is not iterable", message):
            # `for (const x of V)` in a JavaScript function: the argument is an array, here of {key, value}
            value, shape = "an array", {"gen": "array", "fields": {"key": "text", "value": "text"}}
        else:
            return False
        from . import objects

        state = self.emu._fs.results_cache.get(objects._KEY)
        functions = set(state.functions) if state else set()
        names: list[str] = []
        fields: list[tuple[str, str]] = []
        for node_id in [sql_key, *sorted(self._ancestors(sql_key))]:
            tree = self.tree(node_id) if node_id == sql_key or node_id.startswith(("model.", "snapshot.")) else None
            for call in (tree.find_all(exp.Anonymous) if tree is not None else []):
                if call.name.upper() in functions or call.name.lower() in functions:
                    for arg in call.expressions:
                        inner = arg.unnest()
                        while isinstance(inner, (exp.Cast, exp.TryCast, exp.Paren)):
                            inner = inner.this
                        key = None
                        if isinstance(inner, exp.Bracket) and isinstance(inner.this, exp.Column) and len(inner.expressions) == 1 \
                                and isinstance(inner.expressions[0], exp.Literal) and inner.expressions[0].is_string:
                            key = inner.expressions[0].name
                        elif isinstance(inner, exp.JSONExtract) and isinstance(inner.this, exp.Column) \
                                and isinstance(inner.expression, exp.JSONPath):
                            keys = [str(k.this) for k in inner.expression.expressions if isinstance(k, exp.JSONPathKey)]
                            key = keys[0] if len(keys) == 1 else None
                        if key and shape:  # `f(value['event_params'])`: that field of the object is what the function reads
                            fields += [(n, key) for n in self.origins(node_id, inner.this.name.upper())]
                            continue
                        names += [n for c in arg.find_all(exp.Column) for n in self.origins(node_id, c.name.upper())]
        changed = False
        for name, key in dict.fromkeys(fields):
            for table in self.sources_of(sql_key):
                columns = self.tables[table].get("columns") or {}
                gen = columns.get(name)
                if gen is None or gen.get("gen") not in (*_FREE, "object", "array"):
                    continue
                held = dict(gen.get("fields") or {}) if gen.get("gen") == "object" else {}
                if held.get(key) == shape:
                    continue
                held[key] = dict(shape)
                columns[name] = {**(gen if gen.get("gen") == "object" else {}), "gen": "object", "fields": held}
                self.retyped.add(table)
                self.learned.append(f"{table}.{name}: a function of the project reads its field {key!r} as an array; generated as one.")
                changed = True
        for name in dict.fromkeys(names):
            for table in self.sources_of(sql_key):
                gen = (self.tables[table].get("columns") or {}).get(name)
                if gen is None or gen.get("gen") not in (_FREE if shape is None else (*_FREE, "object", "array")) or gen == shape:
                    continue
                self.tables[table]["columns"][name] = dict(shape) if shape else {"gen": "constant", "value": value}
                self.retyped.add(table)
                self.learned.append(f"{table}.{name}: a function of the project decodes it; holds {value!r} instead of made-up text.")
                changed = True
        self.dirty |= changed
        return changed

    def pivot_values(self, sql_key: str, message: str) -> bool:
        """`dbt_utils.pivot('role', get_column_values(...), prefix='count_', suffix='_daily')` makes one
        column per value found, and the model then names some of them (count_admin_daily): those
        are values the column must hold."""
        m = next((m for m in (p.search(message) for p in _MISSING) if m), None)
        raw = self.nodes.get(sql_key, {}).get("raw_code") or ""
        if not m or "pivot(" not in raw:
            return False
        compiled = self.sql_of.get(sql_key) or ""
        changed = False
        for call in re.finditer(r"pivot\(\s*['\"](\w+)['\"](.*?)\)\s*\}\}", raw, re.S):
            column, rest = call.group(1).upper(), call.group(2)
            prefix = re.search(r"prefix\s*=\s*['\"]([^'\"]*)['\"]", rest)
            suffix = re.search(r"suffix\s*=\s*['\"]([^'\"]*)['\"]", rest)
            prefix, suffix = (prefix.group(1) if prefix else ""), (suffix.group(1) if suffix else "")
            holder = (m.groupdict().get("table") or "").upper()
            tree = self.tree(sql_key)
            sources = self.sources_of(sql_key)
            if not holder and tree is not None:
                # (`invalid identifier 'SCREEN'`, of `stages_pivoted.screen`: the relation is the one the SQL names it of)
                holder = next((c.table.upper() for c in tree.find_all(exp.Column)
                               if c.table and c.name.upper() == m.group("col").upper()), "")
            if not prefix and not suffix:
                # no prefix to tell the pivoted columns by: they are what the model reads from the CTE that
                # pivots (`stages_pivoted.application_review`) and that CTE does not otherwise select
                cte = next((c.this.unnest() for c in tree.find_all(exp.CTE) if c.alias.upper() == holder), None) if tree is not None and holder else None
                if not isinstance(cte, exp.Select):
                    continue
                own = {e.alias_or_name.upper() for e in cte.expressions}
                named = [c.name for c in tree.find_all(exp.Column) if c.table.upper() == holder and c.name.upper() not in own]
                looked = re.search(r"get_column_values\(\s*ref\(\s*['\"](\w+)['\"]", rest)
                where = next((uid for uid, n in self.nodes.items() if looked and n.get("name") == looked.group(1)
                              and n.get("resource_type") == "model"), None)
                sources = self.sources_of(where) if where else sources  # the model whose values were pivoted
            else:
                named = re.findall(r"(?i)\.\s*" + re.escape(prefix) + r"(\w+?)" + re.escape(suffix) + r"\b", compiled)
            values = [v.lower() for v in dict.fromkeys(named) if not re.search(r"_[0-9a-f]{12}$", v)]
            if not values:
                continue
            for table, name in [(t, n) for t in sources for n in self.origins(sql_key, column)]:
                columns = self.tables[table].get("columns") or {}
                gen = columns.get(name)
                if gen is None or (gen.get("gen") == "categorical" and set(values) <= {str(v) for v in gen.get("values") or {}}):
                    continue
                # (with the values learned before: once the data holds one, the compiled pivot selects it itself and
                # only the others are left to name, so each round would otherwise trade one half for the other)
                held = [str(v) for v in gen.get("values") or {} if not re.search(r"_[0-9a-f]{12}$", str(v))] \
                    if gen.get("gen") == "categorical" else []
                merged = list(dict.fromkeys([*held, *values]))
                columns[name] = {"gen": "categorical", "values": {v: round(1 / len(merged), 4) for v in merged}}
                self.retyped.add(table)
                self.learned.append(f"{table}.{name}: pivoted into columns the model names; holds {', '.join(merged)}.")
                changed = True
        self.dirty |= changed
        return changed

    @staticmethod
    def _relations(select: exp.Select) -> list[exp.Expression]:
        source = select.args.get("from_")
        return [r for r in [source.this if source is not None else None, *[j.this for j in select.args.get("joins") or []]] if r is not None]

    def _flattened(self, node: exp.Expression, base: exp.Column, ctes: dict[str, exp.Expression], depth: int = 0) -> str | None:
        """The column whose JSON document `base` is an element of: `d.value` next to
        `lateral flatten(input => parse_json(jsontext)) d`, under whatever name later CTEs give it."""
        node = node.unnest()
        if not isinstance(node, exp.Select) or depth > 8:
            return None
        relations = self._relations(node)
        laterals = {r.alias.upper(): r for r in relations if isinstance(r, exp.Lateral)}
        if base.name.upper() == "VALUE" and (base.table.upper() in laterals or (not base.table and len(laterals) == 1)):
            arg = (laterals.get(base.table.upper()) or next(iter(laterals.values()))).this.this
            arg = arg.expression if isinstance(arg, exp.Kwarg) else arg
            while isinstance(arg, (exp.ParseJSON, exp.Cast, exp.TryCast, exp.Paren)):
                arg = arg.this
            return arg.name.upper() if isinstance(arg, exp.Column) else None
        for rel in relations:
            body = ctes.get(rel.name.upper()) if isinstance(rel, exp.Table) and not rel.db else rel.this if isinstance(rel, exp.Subquery) else None
            sub = body.unnest() if body is not None else None
            if not isinstance(sub, exp.Select):
                continue
            written = next((e for e in sub.expressions if e.alias_or_name.upper() == base.name.upper()), None)
            inner = written.unalias() if written is not None else base if any(isinstance(e, exp.Star) for e in sub.expressions) else None
            while isinstance(inner, (exp.Cast, exp.TryCast, exp.Paren)):
                inner = inner.this
            found = self._flattened(sub, inner, ctes, depth + 1) if isinstance(inner, exp.Column) else None
            if found:
                return found
        return None

    def element_field(self, uid: str, name: str, depth: int = 0, node: exp.Expression | None = None):  # noqa: ANN201
        """A model column that is one field of each element of a JSON document held by a source column
        (a YAML file loaded as one value, flattened, `value['key_path']::text as metrics_path`):
        (table, column, key, element), where `element` is set when the model column says whether the
        field, an array, contains it."""
        tree = self.tree(uid)
        if tree is None or depth > 12:
            return None
        ctes = {c.alias.upper(): c.this for c in tree.find_all(exp.CTE)}
        node = (tree if node is None else node).unnest()
        while isinstance(node, exp.SetOperation):
            node = node.left.unnest()
        if not isinstance(node, exp.Select):
            return None
        relations = [r for r in self._relations(node) if not isinstance(r, exp.Lateral)]

        def into(rel: exp.Expression, column: str):  # noqa: ANN202
            if isinstance(rel, exp.Subquery):
                return self.element_field(uid, column, depth + 1, rel.this)
            if isinstance(rel, exp.Table) and not rel.db and rel.name.upper() in ctes:
                return self.element_field(uid, column, depth + 1, ctes[rel.name.upper()])
            if isinstance(rel, exp.Table) and rel.catalog and rel.db:
                fq = f"{rel.catalog.upper()}.{rel.db.upper()}.{rel.name.upper()}"
                owner = self.by_rel.get(fq) or self.relation_owner.get(fq)
                if owner and owner != uid and owner in self.nodes:
                    if owner not in self.sql_of and self.nodes[owner].get("compiled_code"):
                        self.sql_of[owner] = self.nodes[owner]["compiled_code"].strip().rstrip(";")
                    return self.element_field(owner, column, depth + 1)
            return None

        written = next((e for e in node.expressions if e.alias_or_name.upper() == name), None)
        if written is None:
            if not any(isinstance(e, exp.Star) or (isinstance(e, exp.Column) and isinstance(e.this, exp.Star)) for e in node.expressions):
                return None
            return next((hit for hit in (into(rel, name) for rel in relations) if hit), None)
        inner, element = written.unalias(), None
        while isinstance(inner, (exp.Cast, exp.TryCast, exp.Paren, exp.Coalesce, exp.ArrayContains)):
            if isinstance(inner, exp.ArrayContains):
                value = inner.expression
                while isinstance(value, (exp.Cast, exp.Paren)):
                    value = value.this
                if not isinstance(value, exp.Literal):
                    return None
                element = value.name
            inner = inner.this
        if isinstance(inner, exp.Column):
            owners = [r for r in relations if inner.table and r.alias_or_name.upper() == inner.table.upper()] or relations
            hit = next((hit for hit in (into(rel, inner.name.upper()) for rel in owners) if hit), None)
            return (*hit[:3], element or hit[3]) if hit else None
        key = None
        if isinstance(inner, exp.Bracket) and len(inner.expressions) == 1 and isinstance(inner.expressions[0], exp.Literal):
            key = inner.expressions[0].name
        elif isinstance(inner, exp.JSONExtract) and isinstance(inner.expression, exp.JSONPath):
            keys = [str(k.this) for k in inner.expression.expressions if isinstance(k, exp.JSONPathKey)]
            key = keys[0] if len(keys) == 1 else None
        if key is None or not isinstance(inner.this, exp.Column):
            return None
        document = self._flattened(node, inner.this, ctes)
        table = next((t for t in self.sources_of(uid) if document and document in (self.tables[t].get("columns") or {})), None)
        return (table, document, key, element) if table else None

    def pivoted_upstream(self, sql_key: str, message: str) -> bool:
        """The model names columns ("counts.commit_comment") that the model before it makes with
        `dbt_utils.pivot` from the values a lookup finds when it compiles
        (`get_column_values(ref('dim_metric'), 'metrics_path', where="is_health_score_metric = TRUE")`).
        When those values are a field of the entries of a JSON document a source holds (a YAML file
        of definitions, loaded whole), the document lists the entries the models name."""
        m = next((m for m in (p.search(message) for p in _MISSING) if m), None)
        tree = self.tree(sql_key) if m else None
        if tree is None:
            return False
        named = sorted({c.name for c in tree.find_all(exp.Column) if isinstance(c.this, exp.Identifier) and c.this.quoted and c.name != c.name.upper()})
        if m.group("col").strip('"') not in named:
            return False
        changed = False
        for parent in self.nodes[sql_key].get("depends_on", {}).get("nodes", []):
            raw = (self.nodes.get(parent) or {}).get("raw_code") or ""
            if "pivot(" not in raw:
                continue
            for look in re.finditer(r"get_column_values\((.*?)\)\s*-?%\}", raw, re.S):
                args = look.group(1)
                ref = re.search(r"ref\s*\(\s*['\"](\w+)['\"]", args)
                column = re.search(r"column\s*=\s*['\"](\w+)['\"]", args) or re.search(r"\)\s*,\s*['\"](\w+)['\"]", args)
                where = re.search(r"where\s*=\s*\"([^\"]*)\"", args) or re.search(r"where\s*=\s*'([^']*)'", args)
                holder = next((uid for uid, n in self.nodes.items() if ref and n.get("name") == ref.group(1)
                               and n.get("resource_type") in ("model", "snapshot", "seed")), None)
                field = self.element_field(holder, column.group(1).upper()) if holder and column else None
                if not field:
                    continue
                table, document, key, _ = field
                flags: dict[str, object] = {}
                try:
                    tests = sqlglot.parse_one(f"select 1 from t where {where.group(1)}", read="snowflake").args["where"].this if where else None
                except Exception:  # noqa: BLE001
                    tests = None
                for test in ([tests] if isinstance(tests, exp.Column) else list(tests.find_all(exp.EQ, exp.Is)) if tests is not None else []):
                    flag = test if isinstance(test, exp.Column) else test.this
                    wanted = True if isinstance(test, exp.Column) else test.expression
                    if not isinstance(flag, exp.Column) or (not isinstance(test, exp.Column) and not (isinstance(wanted, exp.Boolean) and wanted.this)):
                        continue
                    other = self.element_field(holder, flag.name.upper())
                    if other and other[:2] == (table, document):
                        flags[other[2]] = [other[3]] if other[3] else True
                gen = self.tables[table]["columns"][document]
                try:
                    held = json.loads(gen["value"]) if gen.get("gen") == "constant" else []
                except (TypeError, ValueError):
                    held = []
                known = {entry.get(key) for entry in held if isinstance(entry, dict)}
                # what else is known of an entry (its `time_frame` is one of '28d', '7d', 'all'; its status 'active'):
                # the entries listed have those fields too, or every model that filters on one keeps nothing
                others = gen.get("fields") if gen.get("gen") == "object" else gen.get("of")
                entries = held + [_entry({key: value, **flags}, others or {}, len(held) + i)
                                  for i, value in enumerate(v for v in named if v not in known)]
                if len(entries) == len(held):
                    continue
                self.tables[table]["columns"][document] = {"gen": "constant", "value": json.dumps(entries), "type": gen.get("type") or "VARCHAR",
                                                           **({"of": others} if others else {})}
                self.retyped.add(table)
                self.learned.append(f"{table}.{document}: {self.nodes[parent]['name']} pivots the {key} of its entries into columns that "
                                    f"{self.nodes[sql_key]['name']} names; it now lists those {len(named)} entries.")
                changed = True
        self.dirty |= changed
        return changed

    def empty_lookup(self, sql_key: str, message: str) -> bool:
        """The model's Jinja loops over the values a lookup finds when it compiles
        (`get_column_values(ref('fiscal_years'), ...)`), and it found none: the model it reads is empty.
        What empties such a model here is periods without length (it lists the years a contract spans):
        in the sources behind it, an end known only by name now comes after its start."""
        if "'NoneType' object is not iterable" not in message:
            return False
        raw = self.nodes.get(sql_key, {}).get("raw_code") or ""
        changed = False
        for name in dict.fromkeys(re.findall(r"get_column_values\(\s*(?:table\s*=\s*)?ref\s*\(\s*['\"](\w+)['\"]", raw)):
            holder = next((uid for uid, n in self.nodes.items() if n.get("name") == name and n.get("resource_type") in ("model", "snapshot")), None)
            for uid in ([holder, *self._ancestors(holder)] if holder else []):
                if uid in self.nodes and uid not in self.sql_of and self.nodes[uid].get("compiled_code"):
                    self.sql_of[uid] = self.nodes[uid]["compiled_code"].strip().rstrip(";")
            for table in (self.sources_of(holder) if holder else []):
                ends = periods_have_length(self.tables[table].get("columns") or {})
                if ends:
                    self.retyped.add(table)
                    self.learned.append(f"{table}: {name} is looked up when {self.nodes[sql_key]['name']} compiles and was empty; "
                                        f"{', '.join(ends[:4])} now come{'s' if len(ends) == 1 else ''} after the start.")
                    changed = True
        self.dirty |= changed
        return changed

    def _names_its_lookup(self, sql_key: str, command: str) -> bool:
        """dbt 2.0 does not say which model a lookup it runs while compiling is for: it is this model's when the
        model's own code names what the lookup looks for (`schema=["mm_mobile_prod"]`)."""
        raw = (self.nodes.get(sql_key, {}).get("raw_code") or "").lower()
        said = emulator.objects._TRAILING_COMMENT.sub("", command)
        return any(f"'{v}'" in raw or f'"{v}"' in raw for v in {v.lower() for v in re.findall(r"'([\w$]+)'", said)})

    def looked_for(self, sql_key: str) -> bool:
        """The model's Jinja asked the warehouse which tables a schema holds (and for which names),
        found none, and compiled to nothing. Give it the tables it asked for by name."""
        name = self.nodes.get(sql_key, {}).get("name")
        if not name:
            return False
        changed = False
        for command in [c for c in emulator.EMPTY_LOOKUPS if f'"node_id": "{sql_key}"' in c or f".{name}\"" in c
                        or ('"node_id"' not in c and self._names_its_lookup(sql_key, c))]:
            try:
                tree = sqlglot.parse_one(emulator.objects._TRAILING_COMMENT.sub("", command), read="snowflake")
            except Exception:  # noqa: BLE001
                continue
            for select in tree.find_all(exp.Select):
                source = select.args.get("from_")
                table = source.this if source is not None else None
                if not isinstance(table, exp.Table) or table.db.upper() != "INFORMATION_SCHEMA" or select.args.get("where") is None:
                    continue
                database = (table.catalog or self.nodes[sql_key].get("database") or "").upper()
                wanted: dict[str, list[str]] = {"TABLE_SCHEMA": [], "TABLE_NAME": []}
                excluded: set[str] = set()
                for test in select.args["where"].find_all(exp.EQ, exp.In, exp.ILike, exp.Like):
                    if test.find_ancestor(exp.Not) is not None:
                        column = test.this.this if isinstance(test.this, (exp.Lower, exp.Upper)) else test.this
                        if isinstance(test, exp.In) and isinstance(column, exp.Column) and column.name.upper() == "TABLE_NAME":
                            excluded |= {v.name.upper() for v in test.expressions if isinstance(v, exp.Literal)}
                        continue
                    column = test.this.this if isinstance(test.this, (exp.Lower, exp.Upper)) else test.this
                    if not isinstance(column, exp.Column) or column.name.upper() not in wanted:
                        continue
                    values = test.expressions if isinstance(test, exp.In) else [test.expression]
                    wanted[column.name.upper()] += [v.name.upper() for v in values
                                                    if isinstance(v, exp.Literal) and v.is_string and "%" not in v.name]
                for schema in wanted["TABLE_SCHEMA"]:
                    names = wanted["TABLE_NAME"]
                    held = [t for t in self.tables if t.startswith(f"{database}.{schema}.") and t.rsplit(".", 1)[1] not in excluded]
                    if not names and database and not held:
                        names = ["EVENT"]  # it takes whatever tables the schema holds: one stands for them
                    for found in names:
                        fq = f"{database}.{schema}.{found}"
                        if not database or fq in self.tables or not re.fullmatch(r"[\w$]+", schema + found):
                            continue
                        if fq in self.project_relations or fq in self.existing:
                            continue  # it asked whether its own table is there yet: the project builds that one
                        usual = max((float((t.get("volume") or {}).get("rows_per_day", 0)) for t in self.tables.values()), default=0) or 100_000
                        columns = {"_LOADED_AT": {"gen": "loaded_at"},
                                   **{c: guess(c, None) for c in self.columns_children_read(sql_key) if c != "_LOADED_AT"}}
                        self.tables[fq] = {"volume": {"rows_per_day": int(usual), "weekly": [1] * 7},
                                           "lateness": {"p": [0, 0.5, 0.99, 1], "seconds": [1, 30, 3600, 86400]}, "columns": columns}
                        self.retyped.add(fq)
                        self.learned.append(f"{fq}: {name} looks for it in INFORMATION_SCHEMA and found nothing; now generated.")
                        changed = True
        self.dirty |= changed
        return changed

    def jinja_columns(self, sql_key: str, message: str) -> bool:
        """The model's SQL does not parse: a macro wrote it from the columns it found in the tables it
        reads (`if 'TYPE' in columns ... type not in (...)`), and they have none of them yet. Give those
        tables the columns the macro tests for by name and the ones the models downstream read."""
        if not re.search(r"Parser Error|syntax error|Expected |Required keyword|Invalid expression", message) \
                or re.search(r"Conversion Error|Expected \w+, but got", message):  # "Expected ARRAY, but got VARCHAR" is about a value
            return False
        code = (self.sql_of.get(sql_key) or self.nodes.get(sql_key, {}).get("compiled_code") or "").upper().replace('"', "")
        tables = [t for t in self.tables if t in code or t.split(".", 1)[1] in code]
        if not tables:
            return False
        macros, pile = {}, list(self.nodes.get(sql_key, {}).get("depends_on", {}).get("macros", []))
        while pile and len(macros) < 60:
            uid = pile.pop()
            macro = getattr(self, "macros", {}).get(uid)
            if macro is None or uid in macros or uid.startswith(("macro.dbt.", "macro.dbt_snowflake.")):
                continue
            macros[uid] = macro.get("macro_sql") or ""
            pile += macro.get("depends_on", {}).get("macros", [])
        tested = [c for text in macros.values() for c in re.findall(r"'([A-Z][A-Z0-9_]*)'\s+(?:not\s+)?in\s+[\w.\[\]]*column", text)]
        # (what the models downstream read of it, but not a name its own SQL gives, `id::number as member_id`)
        given = set(re.findall(r"\bAS\s+([A-Z_][A-Z0-9_$]*)", code))
        read = [c for c in self.columns_children_read(sql_key) if c.upper() not in given]
        wanted = [c for c in dict.fromkeys([*tested, *read]) if not _WRITTEN_BY_DBT.match(c)]
        changed = False
        for table in tables:
            columns = self.tables[table].setdefault("columns", {})
            for name in wanted:
                if name not in columns:
                    columns[name] = guess(name, None)
                    self.retyped.add(table)
                    changed = True
        if changed:
            self.learned.append(f"{self.nodes[sql_key]['name']}: its SQL is written from the columns of {len(tables)} table(s) and did not "
                                f"parse; gave them {', '.join(wanted[:8])}{' ...' if len(wanted) > 8 else ''}.")
        self.dirty |= changed
        return changed

    def hash_beside_a_column_in_a_coalesce(self, sql_key: str, message: str) -> bool:
        """`COALESCE(charge.quote_rate_plan_charge_id, MD5(-1))`: the column falls back to a hash, so it holds text (an
        id); made up as numbers, Snowflake would convert the hash to one and fail, naming only the hash."""
        if not re.search(r"Could not convert string ['\"][0-9a-f]{32}['\"] to (?:INT\d*|DOUBLE|FLOAT|DECIMAL|BIGINT)", message):
            return False
        tree = self.tree(sql_key)
        if tree is None:
            return False

        def hashed(e: exp.Expression) -> bool:
            return any(isinstance(n, (exp.MD5, exp.MD5Digest, exp.SHA, exp.SHA2)) or (isinstance(n, exp.Anonymous)
                       and n.name.upper() in ("MD5", "MD5_HEX", "SHA1", "SHA1_HEX", "SHA2", "SHA2_HEX"))
                       or (isinstance(n, exp.Literal) and n.is_string and re.fullmatch(r"[0-9a-f]{32}", n.name))
                       for n in e.walk())
        names: list[str] = []
        for call in tree.find_all(exp.Coalesce, exp.Nvl2):
            values = [call.this, *call.expressions]
            if not any(hashed(v) for v in values):
                continue
            for v in values:
                v = v.unnest()
                if isinstance(v, exp.Column) and not isinstance(v.this, exp.Star) and v.name.upper() not in names:
                    names.append(v.name.upper())
        changed = False
        for name in names:
            changed = self.retype_column(sql_key, name, "TEXT") or changed
        return changed

    def hash_cast_to_a_number(self, sql_key: str, message: str) -> bool:
        """`offer_id::NUMBER`, where OFFER_ID refers to a key made up as hashes: Snowflake names only the hash. The
        columns the model casts to a number that are generated as hashes, or refer to a key that is, hold numbers."""
        if not re.search(r"(?:Numeric value|Could not convert string) ['\"][0-9a-f]{32}['\"]", message):
            return False
        tree = self.tree(sql_key)
        if tree is None:
            return False
        numbers = ("decimal", "int", "bigint", "smallint", "tinyint", "double", "float")
        cast = []
        for c in tree.find_all(exp.Cast):
            inner = c.this.unnest() if isinstance(c.this, exp.Paren) else c.this
            if isinstance(c, exp.TryCast) or not c.to.is_type(*numbers) or not isinstance(inner, exp.Column) \
                    or isinstance(inner.this, exp.Star) or inner.name.upper() in cast:
                continue
            cast.append(inner.name.upper())

        def hashes(gen: dict) -> bool:
            if gen.get("gen") == "hash_id":
                return not _text_ids(gen)
            if gen.get("gen") == "fk":
                parent = self.tables.get(str(gen.get("ref", "")).upper(), {}).get("columns") or {}
                return any(d.get("gen") == "hash_id" and not _text_ids(d) for d in parent.values())
            return False
        held = {name for table in self.sources_of(sql_key) for name, gen in (self.tables[table].get("columns") or {}).items()
                if hashes(gen)}
        changed = False
        for name in cast:
            if name in held:
                changed = self.retype_column(sql_key, name, "BIGINT", direct=True) or changed
        return changed

    def hash_beside_numbers_in_a_union(self, sql_key: str, message: str) -> bool:
        """`Could not convert string '5685...2ab6c' to INT64`, in a model that reads a `union_relations` model:
        dbt_utils casts each column to the type the first table gives it, and a column one stacked table generates as
        hashes (an id) was made up as numbers in its sister tables. Stacked tables share a shape: the column is text
        in every one of them, made as the table that knew it was."""
        if not re.search(r"Could not convert string ['\"][0-9a-f]{32}['\"] to (?:INT\d*|DOUBLE|FLOAT|DECIMAL|BIGINT)", message):
            return False
        reads = {_fq(self.nodes[a]["relation_name"]) for a in [sql_key, *self._ancestors(sql_key)]
                 if (self.nodes.get(a) or {}).get("relation_name")}
        changed = False
        for fq, members in self.unions.items():
            if fq not in reads:
                continue
            held = [t for t in members if t in self.tables]
            names = {c for t in held for c in (self.tables[t].get("columns") or {})}
            for name in sorted(names):
                gens = {t: self.tables[t]["columns"].get(name) for t in held if (self.tables[t].get("columns") or {}).get(name)}
                hashed = next((g for g in gens.values() if g.get("gen") == "hash_id"), None)
                made_up = [t for t, g in gens.items() if g.get("gen") in ("dist", "sequence")
                           and str(g.get("type", "BIGINT")).upper() in ("BIGINT", "DOUBLE", "INTEGER") and not g.get("ref")]
                if hashed is None or not made_up:
                    continue
                for t in made_up:
                    self.tables[t]["columns"][name] = copy.deepcopy(hashed)
                    self.retyped.add(t)
                changed = True
                self.learned.append(f"{fq}: {name} holds hashes in one of the tables it unions and made-up numbers in "
                                    f"{len(made_up)} others; generated as hashes in all of them.")
        return changed

    def made_up_text_parsed(self, sql_key: str, message: str) -> bool:
        """`Error parsing JSON: unknown keyword "context_feature_skus_3bb8..."`: Snowflake's message names no column, but
        the made-up value names the one it was made for. The model (or a view it reads) parses it, so it holds
        documents: arrays where the SQL makes an array of it (`parse_json(...)::array`, `array_size`), else objects."""
        m = re.search(r'Error parsing JSON: unknown keyword "(?P<col>[a-z][a-z0-9_]*)_[0-9a-f]{12}"', message)
        if not m:
            return False
        name = m.group("col").upper()
        code = self.sql_of.get(sql_key, "").lower()
        as_array = bool(re.search(rf"{name.lower()}\b[^;]{{0,80}}?\)\s*::\s*array|array_size\(", code))
        if self.retype_column(sql_key, name, "ARRAY" if as_array else "VARIANT", direct=True, made_up=True):
            return True
        # a field of a document (`[].monthly_estimated_targets` of a YAML file loaded as JSON): its value is JSON text
        changed = False
        for table in self.sources_of(sql_key):
            for column, held in (self.tables[table].get("columns") or {}).items():
                fields = held.get("fields") if held.get("gen") == "object" else None
                for path, field in list((fields or {}).items()):
                    last = re.split(r"[.\[\]~]+", path.rstrip("[]"))[-1] if path else ""
                    if last != name.lower() or field.get("template") != f"{name.lower()}_{{hex}}" \
                            or any(other.startswith((path + "~", path + ".", path + "[")) for other in fields):
                        continue
                    fields[path + ("~json[]" if as_array else "~json")] = \
                        dict(field) if as_array else {"gen": "object", "fields": {}}
                    self.retyped.add(table)
                    self.learned.append(f"{table}.{column}: {path} parsed as JSON, generated as JSON text.")
                    changed = True
        if changed:
            self.dirty = True
        return changed

    def divided_by_zero(self, sql_key: str, message: str) -> bool:
        """`payment_applied / total_billed`: Snowflake refuses a division by zero, naming nothing. The numbers each
        divisor is made of (through the models before it) are generated above zero, as the amounts billed are."""
        tree = self.tree(sql_key) if re.search(r"\bDivision by zero\b", message) else None
        if tree is None:
            return False
        names = list(dict.fromkeys(c.name.upper() for div in tree.find_all(exp.Div) for c in div.expression.find_all(exp.Column)
                                   if not isinstance(c.this, exp.Star)))
        made = {a.alias.upper(): a.this for a in tree.find_all(exp.Alias)}
        for name in list(names):  # (`sum(invoice.amount) as total_billed` in a CTE: the amounts it adds up)
            for c in (made[name].find_all(exp.Column) if name in made else ()):
                if not isinstance(c.this, exp.Star) and c.name.upper() not in names:
                    names.append(c.name.upper())
        changed = False
        for table in self.sources_of(sql_key):
            columns = self.tables[table].get("columns") or {}
            for name in dict.fromkeys(n for name in names for n in [name, *self.origins(sql_key, name)]):
                d = columns.get(name)
                if not d or d.get("gen") != "dist" or not d.get("v") or min(d["v"]) > 0:
                    continue
                low = min((v for v in d["v"] if v > 0), default=1)
                d["v"] = [v if v > 0 else round(low / 10, 6) or 1 for v in d["v"]]
                self.retyped.add(table)
                self.learned.append(f"{table}.{name}: divided by, generated above zero.")
                changed = True
        if changed:
            self.dirty = True
        return changed

    def made_up_text_read_as_a_document(self, sql_key: str, message: str) -> bool:
        """`OBJECT_KEYS(stage.value['groups'])` on a field made up as text: Snowflake refuses the cast (`Failed to cast
        variant value "groups_80272ae923bf" to OBJECT`), naming the made-up value, which names the field it was made for.
        That field of the documents the model reads is an object (an array) instead."""
        m = re.search(r'Failed to cast variant value "(?P<name>[a-z][a-z0-9_]*)_[0-9a-f]{12}" to (?P<kind>OBJECT|ARRAY)', message)
        if not m:
            return False
        name, made = m.group("name"), {"gen": "object", "fields": {}} if m.group("kind") == "OBJECT" else {"gen": "array"}
        changed = False
        for table in self.sources_of(sql_key):
            for column, held in (self.tables[table].get("columns") or {}).items():
                fields = held.get("fields") if held.get("gen") == "object" else None
                for path, field in list((fields or {}).items()):
                    last = re.split(r"[.\[\]~]+", path.rstrip("[]"))[-1] if path else ""
                    # (`status.Failure~json` beside it: the same made-up text, also handed to PARSE_JSON somewhere. An
                    # object is what both read, PARSE_JSON of one giving it back: that entry goes, or it writes text)
                    texts = [other for other in fields if other == path + "~json" and fields[other].get("gen") == "template"]
                    if last.lower() != name or field.get("gen") != "template" or field.get("template") != f"{name}_{{hex}}" \
                            or any(other.startswith((path + ".", path + "[", path + "~")) and other not in texts for other in fields):
                        continue
                    for other in texts:
                        del fields[other]
                    fields[path] = {**copy.deepcopy(made), **({"optional": field["optional"]} if "optional" in field else {})}
                    self.retyped.add(table)
                    self.learned.append(f"{table}.{column}: {path} read as an {m.group('kind').lower()}, generated as one.")
                    changed = True
        if changed:
            self.dirty = True
        return changed

    def made_up_text_in_a_written_document(self, sql_key: str, message: str) -> bool:
        """A list written out whole (a YAML file of definitions, loaded as one document) whose entries were written
        before the reading said what one of their fields holds: `PARSE_JSON(data_by_row['events'])` of
        `events_847b5431` (`Error parsing JSON: unknown keyword "events_847b5431"`). Those entries are written again
        from what the reading now knows of them: JSON text of a list, an object, a list."""
        m = re.search(r'(?:Error parsing JSON: unknown keyword|Failed to cast variant value) "(?P<name>[a-z][a-z0-9_]*)_[0-9a-f]{8}"', message)
        if not m:
            return False
        name, changed = m.group("name"), False
        made_up = re.compile(rf"{re.escape(name)}_[0-9a-f]{{8}}")
        for table in self.sources_of(sql_key):
            for column, gen in (self.tables[table].get("columns") or {}).items():
                shape = gen.get("of") if gen.get("gen") == "constant" and isinstance(gen.get("value"), str) else None
                if not shape or not any(p.startswith((f"[].{name}~", f"[].{name}.", f"[].{name}[")) for p in shape):
                    continue
                try:
                    held = json.loads(gen["value"])
                except ValueError:
                    continue
                redone = 0
                for i, entry in enumerate(held if isinstance(held, list) else []):
                    if isinstance(entry, dict) and isinstance(entry.get(name), str) and made_up.fullmatch(entry[name]):
                        del entry[name]
                        _entry(entry, shape, i)
                        redone += 1
                if redone:
                    gen["value"] = json.dumps(held)
                    self.retyped.add(table)
                    self.learned.append(f"{table}.{column}: {redone} entries written before {name} was known to hold more than "
                                        "text; written again.")
                    changed = True
        self.dirty |= changed
        return changed

    def text_to_a_time_function(self, sql_key: str, message: str) -> bool:
        """`Function DATE_TRUNC does not support VARCHAR argument type`: Snowflake refuses text given to DATE_TRUNC,
        EXTRACT, DATE_PART or LAST_DAY when it compiles, and the message names no column. Every column the model gives
        to one of them holds times; those generated as text become times, all at once."""
        m = re.search(r"Function (?:DATE_TRUNC|EXTRACT|LAST_DAY|DATE_PART)\w* does not support VARCHAR", message)
        tree = self.tree(sql_key) if m else None
        if tree is None:
            return False
        from .semantics import _EXTRACTS

        names: list[str] = []
        for node in tree.find_all(exp.TimestampTrunc, exp.DateTrunc, exp.Extract, exp.LastDay, *_EXTRACTS):
            arg = node.args.get("expression" if isinstance(node, exp.Extract) else "this")
            while isinstance(arg, exp.Paren):
                arg = arg.this
            if isinstance(arg, exp.Column) and not isinstance(arg.this, exp.Star) and arg.name.upper() not in names:
                names.append(arg.name.upper())
        changed = False
        for name in names:
            changed = self.retype_column(sql_key, name, "TIMESTAMP") or changed
        return changed

    def time_added_as_an_amount(self, sql_key: str, message: str) -> bool:
        """`DATEADD('s', _uploaded_at, '1970-01-01')`: an amount to add is a number, and Snowflake refuses a time there
        when it compiles, naming no column. Every column the model adds as an amount holds numbers, epoch seconds when
        generated as times; all of them at once."""
        tree = self.tree(sql_key) if "Invalid argument types for function 'DATEADD'" in message else None
        if tree is None:
            return False
        names: list[str] = []
        for node in tree.find_all(exp.DateAdd, exp.TimestampAdd, exp.TsOrDsAdd, exp.DateSub):
            arg = node.args.get("expression")
            while isinstance(arg, (exp.Paren, exp.Cast, exp.TryCast)):
                arg = arg.this
            if isinstance(arg, exp.Column) and not isinstance(arg.this, exp.Star) and arg.name.upper() not in names:
                names.append(arg.name.upper())
        changed = False
        for name in names:
            changed = self.retype_column(sql_key, name, "EPOCH") or changed
        return changed

    def ambiguous_column(self, sql_key: str, message: str) -> bool:
        """Two joined tables both have a column the model reads without saying from which. In the real
        warehouse only one has it: the one the model also names it with (`opp.end_date`). The other
        got it from an earlier guess; take it back."""
        m = re.search(r"Ambiguous reference to column name \"([^\"]+)\" \(use: '([^']+)' or '([^']+)'\)", message)
        tree = self.tree(sql_key) if m else None
        if tree is None:
            return False
        col = m.group(1).upper()
        aliases = [m.group(i).rsplit(".", 1)[0].strip('"').upper() for i in (2, 3)]
        named = {a: sum(1 for c in tree.find_all(exp.Column) if c.name.upper() == col and c.table.upper() == a) for a in aliases}
        keep = [a for a in aliases if named[a]]
        if len(keep) != 1:
            # neither is named with it: a CTE whose SELECT writes the column out has it for certain
            wrote = {c.alias.upper(): c.this for c in tree.find_all(exp.CTE)}
            keep = [a for a in aliases if a in wrote and any(e.alias.upper() == col for e in wrote[a].find_all(exp.Alias))]
        if len(keep) != 1:
            # no other evidence: the column is read from the table in FROM, not from one joined to it
            firsts = {s.args["from_"].this.alias_or_name.upper() for c in tree.find_all(exp.Column)
                      if c.name.upper() == col and not c.table
                      for s in [c.find_ancestor(exp.Select)] if s is not None and s.args.get("from_") is not None}
            keep = [a for a in aliases if a in firsts]
        if len(keep) != 1:
            return False
        drop = next(a for a in aliases if a != keep[0])
        ctes = {c.alias.upper(): c.this for c in tree.find_all(exp.CTE)}
        changed = False
        for tb in tree.find_all(exp.Table):
            if tb.alias_or_name.upper() != drop:
                continue
            for fq in self.real_tables(tb, ctes) if tb.catalog and tb.db else self.real_tables(ctes.get(tb.name.upper(), tb), ctes):
                source = self._source_behind(fq)
                columns = (self.tables.get(source or "", {}).get("columns") or {})
                if source and col in columns and self.named_with(source, col):
                    # another model reads `<this table>.<col>`: it is the other side that guessed
                    changed |= self._take_back(tree, ctes, keep[0], col, drop)
                    continue
                if col in columns and columns[col].get("gen") in (*_FREE, "dist", "time_offset", "categorical"):
                    del columns[col]
                    self.retyped.add(source)
                    self.learned.append(f"{source}.{col}: the model reads {col} unqualified next to {keep[0]}, which has it; removed here.")
                    changed = True
        self.dirty |= changed
        return changed

    def named_with(self, fq: str, col: str) -> bool:
        """Does some model read `col` from `fq` by the table's name or alias (`invoices.charge`)?"""
        short = fq.rsplit(".", 1)[-1]
        for uid, sql in list(self.sql_of.items()):
            text = sql.upper()
            if col not in text or short not in text:
                continue
            tree = self.tree(uid)
            if tree is None:
                continue
            for c in tree.find_all(exp.Column):
                select = c.find_ancestor(exp.Select)
                if c.name.upper() != col or not c.table or select is None or select.args.get("from_") is None:
                    continue
                for rel in [select.args["from_"].this, *[j.this for j in select.args.get("joins") or []]]:
                    if not (isinstance(rel, exp.Table) and rel.catalog and rel.db and rel.alias_or_name.upper() == c.table.upper()):
                        continue
                    name = f"{rel.catalog.upper()}.{rel.db.upper()}.{rel.name.upper()}"
                    if name == fq or (short in name and self._source_behind(name) == fq):
                        return True
        return False

    def _take_back(self, tree, ctes: dict, alias: str, col: str, other: str) -> bool:  # noqa: ANN001
        changed = False
        for tb in tree.find_all(exp.Table):
            if tb.alias_or_name.upper() != alias:
                continue
            for fq in self.real_tables(tb, ctes) if tb.catalog and tb.db else self.real_tables(ctes.get(tb.name.upper(), tb), ctes):
                source = self._source_behind(fq)
                columns = (self.tables.get(source or "", {}).get("columns") or {})
                if col in columns and columns[col].get("gen") in (*_FREE, "dist", "time_offset", "categorical") \
                        and not self.named_with(source, col):
                    del columns[col]
                    self.retyped.add(source)
                    self.learned.append(f"{source}.{col}: the model reads {col} unqualified next to {other}, which has it; removed here.")
                    changed = True
        return changed

    def few_values(self, sql_key: str) -> bool:
        """`dbt_utils.pivot('feature', get_column_values(...))` writes one column per value it finds.
        On made-up text that is one column per row; the column really holds a handful of values."""
        raw = self.nodes.get(sql_key, {}).get("raw_code") or ""
        names = re.findall(r"get_column_values\([^,]+,\s*['\"](\w+)['\"]", raw) + re.findall(r"pivot\(\s*['\"](\w+)['\"]", raw)
        changed = False
        for column in dict.fromkeys(n.upper() for n in names):
            for table, name in [(t, n) for t in self.sources_of(sql_key) for n in self.origins(sql_key, column)]:
                gen = (self.tables[table].get("columns") or {}).get(name)
                if gen is None or gen.get("gen") not in _FREE:
                    continue
                values = [f"{name.lower()}_{i}" for i in range(1, 7)]
                self.tables[table]["columns"][name] = {"gen": "categorical", "values": {v: round(1 / len(values), 4) for v in values}}
                self.retyped.add(table)
                self.learned.append(f"{table}.{name}: pivoted into one column per value; generated with {len(values)} values.")
                changed = True
        self.dirty |= changed
        return changed

    def runaway(self, sql_key: str, message: str) -> bool:
        """The model did not finish, or filled the disk: on generated data that is a join that pairs
        every row with every row. Tables joined on a range (`a.day between b.start and b.finish`) are
        small reference tables in real life: generate them small."""
        if not re.search(r"statement stopped after|stopped after \d+s|No space left on device|max_temp_directory_size|"
                         r"Out of Memory|could not allocate|exceeds the limit", message, re.I):
            return False
        changed = self.few_values(sql_key)
        tree = self.tree(sql_key)
        if tree is None:
            return changed
        ctes = {c.alias.upper(): c.this for c in tree.find_all(exp.CTE)}
        targets: set[str] = set()
        ranged = False
        for join in tree.find_all(exp.Join):
            on = join.args.get("on")
            equal = [e for e in (on.find_all(exp.EQ) if on is not None else [])
                     if isinstance(e.this, exp.Column) and isinstance(e.expression, exp.Column) and e.this.table != e.expression.table]
            if equal or join.args.get("using"):
                continue  # joined on a key
            ranged = True
            for fq in self.real_tables(join.this, ctes):
                source = self._source_behind(fq) or (fq if fq in self.tables else None)
                owner = self.by_rel.get(fq) or self.relation_owner.get(fq) or ""
                targets |= {source} if source else {t for t in self.sources_of(owner) if t in self.tables}
        for table in sorted(targets):
            volume = self.tables[table].setdefault("volume", {})
            rows = float(volume.get("rows_per_day", 1000))
            if rows <= 1000:
                continue
            volume["rows_per_day"] = max(1000, int(rows / 100))
            self.retyped.add(table)
            self.learned.append(f"{table}: joined on a range by {self.nodes.get(sql_key, {}).get('name', sql_key)}, which did not "
                                f"finish; generated as a small reference table ({volume['rows_per_day']} rows a day before scaling).")
            changed = True
        if ranged and self.fewer_groups(sql_key, tree):
            changed = True
        if not changed and getattr(self, "project", None) is not None:
            # nothing left to narrow: the model keeps a row a day for each row it reads, for as long as the history
            # runs, or is simply too wide for this machine at these volumes (forty tables joined, six hundred columns
            # grouped). A tenth of the rows, then (down to a row a day), and only in a real build: a trial pass
            # runs on a few hundred rows whatever the volumes say.
            model = self.nodes.get(sql_key, {}).get("name", sql_key)
            # a table is cut once a round: the failure reaches more than one lesson, and a model and the tests
            # that read it fail together on the same rows
            cut, n_round = self.__dict__.setdefault("_cut", set()), self.__dict__.get("n_round")
            for table in self.sources_of(sql_key):
                if n_round is not None and (table, n_round) in cut:
                    continue
                volume = self.tables[table].setdefault("volume", {})
                rows = float(volume.get("rows_per_day", 1000))
                if rows > 1:
                    # (down to a row a day: over years of history that is still a thousand rows and more)
                    cut.add((table, n_round))
                    volume["rows_per_day"] = max(1, int(rows / 10))
                    self.retyped.add(table)
                    changed = True
            if changed:
                self.learned.append(f"{model}: did not finish with a handful of groups either; the tables it reads hold a tenth of the rows.")
        self.dirty |= changed
        return changed

    def fewer_groups(self, sql_key: str, tree) -> bool:  # noqa: ANN001
        """`from dates d join per_server s on d.date >= s.first_seen group by ...` keeps a row a day for
        every group, for as long as the history runs. Made-up text gives one group per row and guessed
        ids a thousand: the columns the model groups by get a handful of values instead."""
        names: set[str] = set()
        for select in tree.find_all(exp.Select):
            group = select.args.get("group")
            for e in (group.expressions if group is not None else []):
                if isinstance(e, exp.Literal) and e.is_int and 0 < int(e.name) <= len(select.expressions):
                    e = select.expressions[int(e.name) - 1]
                names |= {c.name.upper() for c in e.find_all(exp.Column)}
        changed = False
        model = self.nodes.get(sql_key, {}).get("name", sql_key)
        if "_parsed_names" not in self.__dict__:  # columns some model hands to PARSE_JSON: text that must stay JSON
            self._parsed_names = {m.upper() for code in self.sql_of.values()
                                  for m in re.findall(r"(?i)parse_json\(\s*(?:\w+\.)?\"?(\w+)\"?\s*\)", code)}
        names -= self._parsed_names
        for table in self.sources_of(sql_key):
            columns = self.tables[table].get("columns") or {}
            key = self.tables[table].get("key") or []
            for name in sorted({n for column in names for n in self.origins(sql_key, column)} & set(columns)):
                gen = columns[name]
                if gen.get("unique") or name in ([key] if isinstance(key, str) else key):
                    continue
                if gen.get("gen") in _FREE:
                    values = [f"{name.lower()}_{i}" for i in range(1, 7)]
                    columns[name] = {"gen": "categorical", "values": {v: round(1 / len(values), 4) for v in values}}
                elif gen.get("gen") == "dist" and gen.get("type") == "BIGINT" and gen.get("v") == [1, 1000] and name.endswith("ID"):
                    columns[name] = {**gen, "v": [1, 50]}
                else:
                    continue
                self.retyped.add(table)
                self.learned.append(f"{table}.{name}: {model} keeps a row a day for each value and did not finish; generated with a handful of values.")
                changed = True
        return changed

    def aggregate_out_of_place(self, sql_key: str, message: str) -> bool:
        """`where updated_at >= (select max(updated_at) from {{ this }})`, with an empty relation standing in for
        `this` that has no such column: the name falls through to the outer query, and the engine refuses an
        aggregate in a WHERE. The stand-in gets the columns the model reads from it."""
        if not re.search(r"cannot contain aggregates", message):
            return False
        tree = self.tree(sql_key)
        if tree is None:
            return False
        changed = False
        for tb in tree.find_all(exp.Table):
            fq = ".".join(part.upper() for part in (tb.catalog, tb.db, tb.name) if part)
            if fq not in self.existing:
                continue
            columns = self.existing[fq].setdefault("columns", {})
            missing = [c for c in self.columns_read(tree, tb) if c not in columns]
            for c in missing:
                columns[c] = duck_type(guess(c, None))
            if missing:
                self.create_existing(fq)
                self.learned.append(f"{fq}: {self.nodes.get(sql_key, {}).get('name', sql_key)} reads {', '.join(missing[:6])} from it "
                                    "before it is built; the empty relation it starts as has them now.")
                changed = True
        return changed

    def text_into_a_document(self, sql_key: str, message: str) -> bool:
        """`Malformed JSON ... when casting from source column CUSTOMER_ID`, in a model that writes into its own table,
        which started as an empty relation with that column declared a document: the declaration was wrong (it came
        from another column of the same name). The column is text."""
        named = re.search(r"Malformed JSON.*when casting from source column \"?(\w+)", message, re.S)
        relation = (self.nodes.get(sql_key) or {}).get("relation_name")
        fq = _fq(relation) if relation else None
        if not named or fq not in self.existing:
            return False
        name, columns = named.group(1).upper(), self.existing[fq].get("columns") or {}
        if columns.get(name) != "JSON":
            return False
        columns[name] = "VARCHAR"
        self.__dict__.setdefault("_holds_text_after_all", set()).add((fq, name))
        self.create_existing(fq)
        self.learned.append(f"{fq}.{name}: declared a document, but the model writes text into it; declared VARCHAR.")
        return True

    def numbers_upstream(self, sql_key: str) -> bool:
        """Made-up text met a number in this model. The error names one column, and a wide model (sixty sums over
        a snapshot of opportunities) would learn the others one build at a time. What the model and the models
        before it use as numbers is known from their SQL; followed back through the names they are given
        (`amount * probability as weighted`, `coalesce(arr, 0) as arr`), the source columns that nothing is
        known about yet are numbers too, all in this round."""
        uids = [u for u in [sql_key, *sorted(self._ancestors(sql_key))] if u == sql_key or u.startswith(("model.", "snapshot."))]
        trees = [t for t in (self.tree(u) for u in uids) if t is not None]
        made: dict[str, list[exp.Expression]] = {}
        seeds: set[str] = set()
        for tree in trees:
            seeds |= _numeric_columns(tree)
            seeds |= {c.name.upper() for node in tree.find_all(exp.Sum, exp.Avg, exp.Mul, exp.Div) for c in _number_flow(node)}
            for alias in tree.find_all(exp.Alias):
                made.setdefault(alias.alias.upper(), []).append(alias.this)
        names, pile = set(), list(seeds)
        while pile and len(names) < 5000:
            name = pile.pop()
            if name in names:
                continue
            names.add(name)
            for inner in made.get(name, []):
                pile += [c.name.upper() for c in _number_flow(inner) if c.name.upper() not in names]
        changed = False
        for table in self.sources_of(sql_key):
            columns = self.tables[table].get("columns") or {}
            for name in sorted(names & set(columns)):
                gen = columns[name]
                if gen.get("gen") == "template" and gen.get("template") == f"{name.lower()}_{{hex}}" and not gen.get("templates"):
                    columns[name] = guess(name, "DOUBLE")
                    self.retyped.add(table)
                    self.learned.append(f"{table}.{name}: used as a number by the models that read it; retyped as DOUBLE.")
                    changed = True
        self.dirty |= changed
        return changed

    def flags_upstream(self, sql_key: str) -> bool:
        """Made-up text met a BOOLEAN in this model. The error names one column, and a model that reads a hundred
        settings (`enable_x::boolean`, each from its own table) would learn them one build at a time. Every column the
        model and the models before it cast to a boolean, followed back through the names it is given, is one."""
        uids = [u for u in [sql_key, *sorted(self._ancestors(sql_key))] if u == sql_key or u.startswith(("model.", "snapshot."))]
        made: dict[str, list[exp.Expression]] = {}
        pile: list[str] = []
        for tree in (t for t in (self.tree(u) for u in uids) if t is not None):
            for cast in tree.find_all(exp.Cast, exp.TryCast):
                if cast.to.is_type("boolean"):
                    pile += [c.name.upper() for c in _value_flow(cast.this)]
            for alias in tree.find_all(exp.Alias):
                made.setdefault(alias.alias.upper(), []).append(alias.this)
        names: set[str] = set()
        while pile and len(names) < 5000:
            name = pile.pop()
            if name in names:
                continue
            names.add(name)
            for inner in made.get(name, []):
                pile += [c.name.upper() for c in _value_flow(inner) if c.name.upper() not in names]
        changed = False
        for table in self.sources_of(sql_key):
            columns = self.tables[table].get("columns") or {}
            for name in sorted(names & set(columns)):
                gen = columns[name]
                if gen.get("gen") == "template" and gen.get("template") == f"{name.lower()}_{{hex}}" and not gen.get("templates"):
                    columns[name] = guess(name, "BOOLEAN")
                    self.retyped.add(table)
                    self.learned.append(f"{table}.{name}: cast to a boolean by the models that read it; retyped as BOOLEAN.")
                    changed = True
        self.dirty |= changed
        return changed

    def learn(self, sql_key: str, message: str) -> bool:
        """Apply whatever one error message teaches. True when the spec changed."""
        before = self._watched()  # for working on the fitter: FAUXFLAKE_FIT_WATCH=TABLE.COLUMN,... whose changes are written down
        done = self._learn(sql_key, message)
        if done and _MADE_UP_NUMBER.search(message):
            self.numbers_upstream(sql_key)
        if done and _MADE_UP_FLAG.search(message):
            self.flags_upstream(sql_key)
        self._watch(before, f"{sql_key}: {message[:600]}")
        return done

    def _watched(self) -> dict[str, dict | None]:
        spots = [w for w in os.environ.get("FAUXFLAKE_FIT_WATCH", "").upper().split(",") if "." in w]
        return {w: copy.deepcopy((self.tables.get(w.rsplit(".", 1)[0], {}).get("columns") or {}).get(w.rsplit(".", 1)[1])) for w in spots}

    def _watch(self, before: dict[str, dict | None], by: str) -> None:
        for spot, held in before.items():
            now = (self.tables.get(spot.rsplit(".", 1)[0], {}).get("columns") or {}).get(spot.rsplit(".", 1)[1])
            if now != held:
                with open(os.environ.get("FAUXFLAKE_FIT_DEBUG", "fit") + ".watch.txt", "a") as out:
                    out.write(f"{spot}: {held} -> {now}\n  by {by}\n  learned: {self.learned[-3:]}\n")
        self.__dict__["_last_watched"] = self._watched()

    def _learn(self, sql_key: str, message: str) -> bool:
        if self.text_into_a_document(sql_key, message):
            return True
        if self.runaway(sql_key, message) or self.looked_for(sql_key) or self.jinja_columns(sql_key, message) \
                or self.ambiguous_column(sql_key, message) or self.aggregate_out_of_place(sql_key, message):
            return True
        if self.text_to_a_time_function(sql_key, message) or self.made_up_text_parsed(sql_key, message) \
                or self.hash_beside_numbers_in_a_union(sql_key, message) or self.time_added_as_an_amount(sql_key, message) \
                or self.parsed_as_url(sql_key, message) or self.hash_beside_a_column_in_a_coalesce(sql_key, message) \
                or self.hash_cast_to_a_number(sql_key, message) or self.made_up_text_read_as_a_document(sql_key, message) \
                or self.made_up_text_in_a_written_document(sql_key, message) or self.divided_by_zero(sql_key, message):
            return True
        if self.udf_input(sql_key, message) or self.pivot_values(sql_key, message) or self.pivoted_upstream(sql_key, message) \
                or self.missing_column(sql_key, message) or self.missing_relation(sql_key, message) \
                or self.union_widths(sql_key, message) or self.doubled_by_a_star(sql_key, message):
            return True
        refused = _REFUSED_TYPE.search(message)
        if refused:
            # Snowflake refuses a conversion of a column's type when it compiles (the emulator says so before DuckDB
            # runs it): `updated::int` read as a time means epoch numbers; `x::date` of a number means a time
            column = refused.group("col").strip('"').upper()
            if refused.group("fn") in ("TO_NUMBER", "TO_DOUBLE", "TO_DECIMAL", "TO_NUMERIC") and self.retype_column(sql_key, column, "EPOCH"):
                return True
            if refused.group("fn") in ("TO_TIMESTAMP", "TO_DATE", "TO_TIME") and self.retype_column(sql_key, column, "TIMESTAMP"):
                return True
            if refused.group("fn") == "TO_BOOLEAN" and self.retype_column(sql_key, column, "BOOLEAN"):
                return True
        named = _FROM_COLUMN.search(message)
        bad = _BAD_CAST.search(message)
        if bad and named and bad.group("from").startswith(("TIMESTAMP", "DATE")) and re.match(r"DECIMAL|DOUBLE|BIGINT|INTEGER|HUGEINT", bad.group("to")):
            # a column the SQL casts to a number before reading it as a time holds epoch numbers
            return self.retype_column(sql_key, named.group(1).upper(), "EPOCH")
        if bad and named and re.match(r"DECIMAL|DOUBLE|BIGINT|INTEGER|HUGEINT", bad.group("from")) and bad.group("to").startswith(("DATE", "TIMESTAMP")):
            # `max_ts::date` on a column generated as a number: Snowflake has no such cast, so it is a time
            if self.retype_column(sql_key, named.group(1).upper(), "TIMESTAMP"):
                return True
        for pattern, fixed in _CONVERT:
            m = pattern.search(message)
            if m:
                hint = fixed or _HINTS.get(m.group("type").upper())
                fmt = re.search(r'according to format specifier "([^"]+)"', message)
                fmt = fmt.group(1) if fmt else None
                if not hint:
                    return False
                if hint in ("BIGINT", "DOUBLE", "BOOLEAN", "DATE", "TIMESTAMP") and self.drop_filler(sql_key, m.group("value")):
                    return True
                if hint in ("BIGINT", "DOUBLE") and self.parsed_as_ip(sql_key):
                    return True
                if hint in ("BIGINT", "DOUBLE") and re.search(r"DBT_INTERNAL_DEST|__FX_MERGE", message) and self.text_merge_key(sql_key):
                    return True
                if named and hint in ("BIGINT", "DOUBLE") and re.fullmatch(r"[0-9a-f]{32}", m.group("value")) \
                        and not self.cast_to_a_number(sql_key, named.group(1).upper()) \
                        and self.compared_with_a_hash(sql_key, named.group(1).upper()):
                    # (`run_id::float` written out in the model is no comparison: the column holds numbers)
                    return True
                if named and hint in ("BIGINT", "DOUBLE") and re.fullmatch(r"[a-z][a-z0-9_]*_[0-9a-f]{12}", m.group("value")) \
                        and not self.cast_to_a_number(sql_key, named.group(1).upper()) \
                        and self.compared_with_a_hash(sql_key, named.group(1).upper(), "text"):
                    # account_id = partner_account: an id generated as text met one generated as a number, and
                    # nothing in the model reads it as a number. Ids are text on both sides.
                    return True
                if named and self.retype_column(sql_key, named.group(1).upper(), hint, fmt):
                    tree = self.tree(sql_key)
                    kinds = {"DATE": ("date",), "TIMESTAMP": ("timestamp", "timestampntz", "timestampltz", "timestamptz"), "BOOLEAN": ("boolean",),
                             "DOUBLE": ("float", "double", "decimal", "int", "bigint"), "BIGINT": ("float", "double", "decimal", "int", "bigint")}.get(hint)
                    if kinds and not fmt and tree is not None:
                        # `a::date ... b::date ... c::date`: the error names one; the model casts the others the same way
                        sources = self.sources_of(sql_key)
                        alike = [c.this.name.upper() for c in tree.find_all(exp.Cast, exp.TryCast)
                                 if c.to.is_type(*kinds) and isinstance(c.this, exp.Column)]
                        casts = len(alike)
                        if hint in ("DOUBLE", "BIGINT"):
                            alike += sorted(_numeric_columns(tree, (named.group(1),)))  # and the ones it adds up or compares with numbers
                        for c in dict.fromkeys(alike):
                            gens = [(self.tables[t].get("columns") or {}).get(c) for t in sources]
                            gens = [g for g in gens if g]
                            if not gens and hint in ("DOUBLE", "BIGINT"):
                                # SUM(created_arr), SUM(net_arr), ... over sixty columns made upstream: the error names the
                                # source column behind one of them. The source columns behind the others, as long as
                                # nothing is known about them yet, are numbers too, learned in this round and not one
                                # round each.
                                # (only the columns whose value it is: not the stage name a `case when stage = ...
                                # then 1` counts by)
                                for origin in dict.fromkeys(self.origins(sql_key, c, strict=True)):
                                    for t in sources:
                                        held = (self.tables[t].get("columns") or {}).get(origin)
                                        if held and held.get("gen") == "template" and not held.get("templates") \
                                                and held.get("template") == f"{origin.lower()}_{{hex}}":
                                            self.tables[t]["columns"][origin] = guess(origin, hint)
                                            self.retyped.add(t)
                                            self.learned.append(f"{t}.{origin}: behind {c}, which the model adds up; retyped as {hint}.")
                            if not gens and (c not in alike[:casts] or hint in ("DOUBLE", "BIGINT")):
                                continue  # a name the model gave to something it worked out (`term_days`), not a column it reads
                            if any(g.keys() & {"format", "epoch"} for g in gens):
                                continue  # already learned how this one is written
                            if hint in ("DOUBLE", "BIGINT", "BOOLEAN") and not all(g.get("gen") in _FREE for g in gens):
                                continue  # a key or a reference read as a number is a lesson of its own
                            if c not in alike[:casts] or hint in ("DOUBLE", "BIGINT"):
                                # (a number beside the one that failed: only the column of that very name in a table the
                                # model reads, while nothing is known about it; `date` here is not `logdate` upstream)
                                for t in sources:
                                    held = (self.tables[t].get("columns") or {}).get(c)
                                    if held and held.get("gen") == "template" and held.get("template") == f"{c.lower()}_{{hex}}" \
                                            and not held.get("templates"):
                                        self.tables[t]["columns"][c] = guess(c, hint)
                                        self.retyped.add(t)
                                        self.learned.append(f"{t}.{c}: used as {hint} beside the column that failed, retyped.")
                                continue
                            self.retype_column(sql_key, c, hint)
                    return True  # DuckDB named the column it was reading
                if named and not fmt and self.tree(sql_key) is not None:
                    # UNPIVOT (headcount FOR month IN ("2020-04-30", ...)): the value comes from every listed column
                    listed = [c.name.upper() for pivot in self.tree(sql_key).find_all(exp.Pivot)
                              if pivot.args.get("unpivot") and any(e.name.upper() == named.group(1).upper() for e in pivot.expressions)
                              for field in pivot.args.get("fields") or [] for c in field.find_all(exp.Column)]
                    if any([self.retype_column(sql_key, c, hint) for c in dict.fromkeys(listed)]):
                        return True
                precision = re.search(r"to DECIMAL\((\d+),\s*(\d+)\)", message)
                if precision and re.fullmatch(r"-?[\d.]+", m.group("value")):
                    # a number that does not fit NUMBER(p, s): the column holds smaller ones
                    top = 10 ** (int(precision.group(1)) - int(precision.group(2))) - 1
                    return self.bound(sql_key, f"DECIMAL({precision.group(1)}, {precision.group(2)})", top)
                if hint in ("DATE", "TIMESTAMP") and named and re.fullmatch(r".{6,}01", m.group("value")) and \
                        not re.fullmatch(r"\d{4}-\d\d-\d\d", m.group("value")):
                    # period || '01' read as a date: the column holds a year and a month
                    if self.retype_column(sql_key, named.group(1).upper(), "DATE", "%Y%m"):
                        tree = self.tree(sql_key)
                        for node in (tree.find_all(exp.DPipe, exp.Concat) if tree is not None else []):
                            # and every other period the model completes the same way, in the same lesson
                            parts = list(node.flatten()) if isinstance(node, exp.DPipe) else list(node.expressions)
                            if len(parts) == 2 and isinstance(parts[1], exp.Literal) and parts[1].name == "01":
                                inner = parts[0]
                                while isinstance(inner, (exp.Cast, exp.TryCast, exp.Paren)):
                                    inner = inner.this
                                if isinstance(inner, exp.Column) and inner.name.upper() != named.group(1).upper():
                                    self.retype_column(sql_key, inner.name.upper(), "DATE", "%Y%m")
                        return True
                if hint == "TIMESTAMP" and re.fullmatch(r"\d{4}-\d\d-\d\d \d{4}-\d\d-\d\d[ T][\d:.]+", m.group("value")):
                    return any([self.retype_column(sql_key, c, "TIMESTAMP", "%H:%M:%S") for c in self.columns_used(sql_key, "time_of_day")])
                if hint in ("BIGINT", "DOUBLE") and re.fullmatch(r"\d{4}-\d\d-\d\d(?:[ T][\d:.]+)?", m.group("value")) \
                        and self.a_time_read_as_a_number(sql_key):
                    return True
                if hint in ("BIGINT", "DOUBLE") and named and self.split_number(sql_key, named.group(1).upper()):
                    return True
                if m.group("value") == "" and hint in ("BIGINT", "DOUBLE") and self.split_numbers(sql_key):
                    return True
                if m.group("value") == "" and hint in ("BIGINT", "DOUBLE", "DATE", "TIMESTAMP", "BOOLEAN"):
                    # `nullif(col, '')` on a column generated as a number or a date: the SQL treats it as text
                    return any([self.retype_column(sql_key, c, "TEXT") for c in self.columns_used(sql_key, "empty")])
                if hint in ("DATE", "TIMESTAMP") and re.fullmatch(r"-?\d+(\.\d+)?", m.group("value")):
                    tree = self.tree(sql_key)
                    direct = [c.this.name.upper() for c in (tree.find_all(exp.Cast, exp.TryCast) if tree is not None else [])
                              if c.to.is_type("date", "timestamp", "timestampntz", "timestampltz", "timestamptz")
                              and isinstance(c.this, exp.Column)]
                    if any([self.retype_column(sql_key, c, hint) for c in dict.fromkeys(direct)]):
                        return True
                compared = self.columns_used(sql_key, "literal", m.group("value"))
                if compared and hint in ("BIGINT", "DOUBLE", "DATE", "TIMESTAMP", "BOOLEAN") and \
                        any([self.retype_column(sql_key, c, "TEXT") for c in compared]):
                    return True  # the value is a word the SQL compares a column with: that column is text
                if hint == "VARIANT":  # text pasted into JSON ('[' || ids || ']'): numbers fit, words do not
                    pasted = [t.rsplit("_", 1)[0].upper() for t in re.findall(r"[a-z][a-z0-9_]*_[0-9a-f]{12}", m.group("value"))]
                    if pasted and any([self.retype_column(sql_key, c, "BIGINT") for c in dict.fromkeys(pasted)]):
                        return True
                if fmt and any([self.retype_column(sql_key, c, hint, self.split_format(sql_key, c, fmt))
                                for c in self.columns_used(sql_key, "format", fmt)]):
                    return True
                if hint == "ARRAY" and any([self.retype_column(sql_key, c, "ARRAY") for c in self.columns_used(sql_key, "array")]):
                    self.array_values(sql_key)
                    return True
                for token in m.group("value").split():  # generated text starts with its column's name
                    if "_" in token and self.retype_column(sql_key, token.rsplit("_", 1)[0].upper(), hint, fmt, direct=True,
                                                           made_up=bool(re.fullmatch(r".+_[0-9a-f]{12}", token))):
                        if hint in ("DATE", "TIMESTAMP", "BOOLEAN") and not fmt:
                            self.cast_alike(sql_key, hint)
                        if hint in ("BIGINT", "DOUBLE") and self.tree(sql_key) is not None:
                            # a sheet of thirty columns each cast to a number: all of them in one go
                            beside = _numeric_columns(self.tree(sql_key), (token.rsplit("_", 1)[0],))
                            for table in self.sources_of(sql_key):
                                columns = self.tables[table].get("columns") or {}
                                for name in sorted(c for c in columns if column_name(c).upper() in {b.upper() for b in beside}):
                                    gen = columns[name]
                                    if gen.get("gen") == "template" and gen.get("template") == f"{column_name(name).lower()}_{{hex}}" \
                                            and not gen.get("templates"):
                                        columns[name] = guess(column_name(name), hint)
                                        self.retyped.add(table)
                                        self.learned.append(f"{table}.{name}: used as {hint} beside the column that failed, retyped.")
                        return True
                # the tables the model reads; when none of them made the value (a model that reads another's
                # table by its written-out name has no such table among its ancestors), whichever table did
                if self.retype(m.group("value"), hint, fmt, only=set(self.sources_of(sql_key))):
                    return True
                before = set(self.retyped)
                if not self.retype(m.group("value"), hint, fmt):
                    return False
                if hint in ("BIGINT", "DOUBLE") and self.tree(sql_key) is not None:
                    # the error names one value; the model adds up, averages and compares a row of such columns of the
                    # same table (active users, posts, teams ...): all of them are numbers, in one round
                    tree, changed_here = self.tree(sql_key), set(self.retyped) - before or set(self.retyped)
                    made_up = re.fullmatch(r"([a-z][a-z0-9_]*)_[0-9a-f]{12}", m.group("value"))
                    numeric = _numeric_columns(tree, (made_up.group(1),) if made_up else ())
                    for table in changed_here:
                        columns = self.tables.get(table, {}).get("columns") or {}
                        for name in sorted(numeric & set(columns)):
                            gen = columns[name]
                            if gen.get("gen") == "template" and gen.get("template") == f"{name.lower()}_{{hex}}" and not gen.get("templates"):
                                columns[name] = guess(name, hint)
                                self.learned.append(f"{table}.{name}: used as {hint} beside the column that failed, retyped.")
                return True
        if "Failed to cast value to numerical" in message:
            # coalesce(payload['minutes'], minutes)::float where `minutes` was generated as an object
            tree = self.tree(sql_key)
            names, changed = [], False
            for cast in (tree.find_all(exp.Cast, exp.TryCast) if tree is not None else []):
                hint = "DOUBLE" if cast.to.is_type("float", "double", "decimal", "int", "bigint") else \
                    "BOOLEAN" if cast.to.is_type("boolean") else None
                for leaf in self._cast_reads(cast.this) if hint else []:
                    if isinstance(leaf, exp.Column) and hint == "DOUBLE":
                        names.append(leaf.name.upper())
                    elif isinstance(leaf, (exp.JSONExtract, exp.Bracket)) and isinstance(leaf.this, exp.Column):
                        changed |= self.retype_field(sql_key, leaf, hint)
            if any([self.retype_column(sql_key, c, "DOUBLE") for c in dict.fromkeys(names)]) or changed:
                return True
            # nullif(coalesce(payload, rebuilt)['is_dedicated'], -1)::boolean: no cast names the place; the made-up
            # text that failed does (it starts with the name of what made it)
            made = re.search(r'Failed to cast value to numerical: "([a-z][\w.\-]*_[0-9a-f]{12})"', message)
            return bool(made) and self.retype(made.group(1), "BIGINT", only=set(self.sources_of(sql_key)))
        if re.search(r"argument types '[-+]\((?:TIMESTAMP[^,]*, (?:INTEGER|BIGINT|TINYINT|SMALLINT)|(?:INTEGER|BIGINT)[^,]*, TIMESTAMP)", message):
            # `term_date + 1`: Snowflake adds days to a DATE and refuses a TIMESTAMP, so the column is a DATE
            tree = self.tree(sql_key)
            names = []
            for node in (tree.find_all(exp.Add, exp.Sub) if tree is not None else []):
                sides = [node.this.unnest(), node.expression.unnest()]
                if any(isinstance(x, exp.Literal) and x.is_int for x in sides):
                    names += [x.name.upper() for x in sides if isinstance(x, exp.Column)]
            if any([self.retype_column(sql_key, c, "DAY") for c in dict.fromkeys(names)]):
                return True
        m = _NOT_STRUCT.search(message)
        if m:
            return self.make_variant(m.group("col"), m.group("field"))
        tree = self.tree(sql_key)
        if tree is not None and re.search(r"argument types '[-+]\((?:BIGINT|INTEGER|HUGEINT|DOUBLE|DECIMAL\([\d, ]+\)), INTERVAL\)", message):
            # `first_seen + INTERVAL '1 DAY'` on a column generated as a number: it is a time
            names = [side.name.upper() for node in tree.find_all(exp.Add, exp.Sub) if isinstance(node.expression.unnest(), exp.Interval)
                     for side in [node.this.unnest()] for side in [side.this if isinstance(side, (exp.Max, exp.Min)) else side]
                     if isinstance(side, exp.Column)]  # also `max(date) - interval '2 day'`
            if any([self.retype_column(sql_key, c, "TIMESTAMP") for c in dict.fromkeys(names)]):
                return True
        if tree is not None and re.search(r"argument types '(?:sum|avg)\((?:DATE|TIMESTAMP[^)]*)\)'", message):
            # SUM over a column generated as a date (`active_users_monthly`): it is a number
            names = [leaf.name.upper() for node in tree.find_all(exp.Sum, exp.Avg) for leaf in self._cast_reads(node.this)
                     if isinstance(leaf, exp.Column)]
            if any([self.retype_column(sql_key, c, "DOUBLE") for c in dict.fromkeys(names)]):
                return True
        m = _NO_FUNCTION.search(message)
        if m and "VARCHAR" in m.group("types"):
            return self.wrong_type(sql_key, m.group("name").lower())
        return False

    @staticmethod
    def _cast_reads(node: exp.Expression) -> list[exp.Expression]:
        """The columns and object fields whose value a cast converts as it is: through COALESCE, IFF,
        CASE and arithmetic, not through a function that makes new text (SPLIT_PART, REGEXP_SUBSTR)."""
        if isinstance(node, (exp.Column, exp.JSONExtract)):
            return [node]
        if isinstance(node, exp.Bracket) and isinstance(node.this, exp.Column) and len(node.expressions) == 1 \
                and isinstance(node.expressions[0], exp.Literal) and node.expressions[0].is_string:
            return [node]  # minutes['business']
        if isinstance(node, (exp.Paren, exp.Cast, exp.TryCast, exp.Neg)):
            return Fitter._cast_reads(node.this)
        if isinstance(node, (exp.Coalesce, exp.Nullif, exp.Binary)) and not isinstance(node, (exp.DPipe, exp.Predicate, exp.Connector)):
            return [leaf for arg in node.iter_expressions() for leaf in Fitter._cast_reads(arg)]
        if isinstance(node, exp.If):
            return [leaf for arg in (node.args.get("true"), node.args.get("false")) if arg is not None for leaf in Fitter._cast_reads(arg)]
        if isinstance(node, exp.Case):
            results = [i.args.get("true") for i in node.args.get("ifs") or []] + [node.args.get("default")]
            return [leaf for arg in results if arg is not None for leaf in Fitter._cast_reads(arg)]
        return []

    def cast_alike(self, uid: str, hint: str) -> None:
        """`coalesce(c.inquiry_date, l.inquiry_date)::date ... c.mql_date::date`: one of them failed as made-up
        text; the others the model casts the same way, and that are still made-up text, hold the same kind."""
        tree = self.tree(uid)
        kinds = {"DATE": ("date",), "TIMESTAMP": ("timestamp", "timestampntz", "timestampltz", "timestamptz"), "BOOLEAN": ("boolean",)}[hint]
        sources = self.sources_of(uid)
        names = [leaf.name.upper() for cast in (tree.find_all(exp.Cast, exp.TryCast) if tree is not None else []) if cast.to.is_type(*kinds)
                 for leaf in self._cast_reads(cast.this) if isinstance(leaf, exp.Column)]
        for name in dict.fromkeys(names):
            gens = [g for origin in self.origins(uid, name, strict=True) for t in sources
                    if (g := (self.tables[t].get("columns") or {}).get(origin))]
            if gens and all(g.get("gen") == "template" and not g.get("type") for g in gens):
                self.retype_column(uid, name, hint)

    def a_time_read_as_a_number(self, sql_key: str) -> bool:
        """`Could not convert string '2017-12-07 07:58:43' to INT64`: something the model casts to a number was generated
        as a time, on the strength of its name (`fabrication_time`, `duration_time`). It is a number."""
        tree = self.tree(sql_key)
        changed = False
        for cast in (tree.find_all(exp.Cast, exp.TryCast) if tree is not None else []):
            if not cast.to.is_type("float", "double", "decimal", "int", "bigint"):
                continue
            for leaf in self._cast_reads(cast.this):
                if isinstance(leaf, (exp.JSONExtract, exp.Bracket)) and isinstance(leaf.this, exp.Column):
                    changed |= self.retype_field(sql_key, leaf, "DOUBLE", times=True)
                elif isinstance(leaf, exp.Column):
                    for table in self.sources_of(sql_key):
                        columns = self.tables[table].get("columns") or {}
                        gen = columns.get(leaf.name.upper())
                        if gen and gen.get("gen") == "time_offset" and not (gen.keys() & {"format", "epoch", "type", "unique"}):
                            columns[leaf.name.upper()] = {"gen": "dist", "type": "BIGINT", "p": [0, 1], "v": [1, 1000]}
                            self.retyped.add(table)
                            self.learned.append(f"{table}.{leaf.name.upper()}: generated as a time for its name, cast to a number; a number.")
                            changed = True
        self.dirty |= changed
        return changed

    def retype_field(self, uid: str, access: exp.JSONExtract, hint: str, times: bool = False) -> bool:
        """`col:field::int` on an object column whose field was generated as text (`times`: or as a time, for its name)."""
        if isinstance(access, exp.Bracket):
            keys = [access.expressions[0].name]
        else:
            keys = [str(k.this) for k in access.expression.expressions if isinstance(k, exp.JSONPathKey)] \
                if isinstance(access.expression, exp.JSONPath) else []
        if not keys:
            return False
        col, changed = access.this.name.upper(), False
        for table in self.sources_of(uid):
            gen = (self.tables[table].get("columns") or {}).get(col)
            fields = gen.get("fields") if gen and gen.get("gen") == "object" else None
            for path, field in list((fields or {}).items()):
                timed = times and field.get("gen") == "time_offset" and not (field.keys() & {"format", "epoch", "type", "unique"})
                if path.lower() not in (".".join(keys).lower(), keys[-1].lower()) or (field.get("gen") not in _FREE and not timed) \
                        or field.get("format"):
                    continue
                if times and not timed:
                    continue
                fresh = {"gen": "categorical", "type": "BOOLEAN", "values": {True: 0.5, False: 0.5}} if hint == "BOOLEAN" \
                    else {"gen": "dist", "type": "BIGINT", "p": [0, 1], "v": [1, 1000]}
                fields[path] = fresh
                self.retyped.add(table)
                self.learned.append(f"{table}: field {col}:{path} used as {hint}, retyped.")
                changed = True
        self.dirty |= changed
        return changed

    def output_columns(self, uid: str) -> list[str] | None:
        """The columns a model's SQL writes out by name, or None when a `*` reaches a real relation
        (then they depend on that relation, not on the SQL alone)."""
        tree = self.tree(uid) if uid in self.sql_of else None
        if tree is None:
            return None
        ctes = {c.alias.upper(): c.this for c in tree.find_all(exp.CTE)}

        def columns(node: exp.Expression, depth: int = 0) -> list[str] | None:
            node = node.unnest()
            if isinstance(node, exp.SetOperation):
                return columns(node.left, depth + 1)
            if not isinstance(node, exp.Select) or depth > 12:
                return None
            out: list[str] = []
            for e in node.expressions:
                star = isinstance(e, exp.Star) or (isinstance(e, exp.Column) and isinstance(e.this, exp.Star))
                if not star:
                    if not e.alias_or_name:
                        return None
                    out.append(e.alias_or_name.upper())
                    continue
                if isinstance(e, exp.Star) and (e.args.get("except_") or e.args.get("replace") or e.args.get("rename")):
                    return None
                source = node.args.get("from_")
                relations = [source.this, *[j.this for j in node.args.get("joins") or []]] if source is not None else []
                if isinstance(e, exp.Column):
                    relations = [r for r in relations if r.alias_or_name.upper() == e.table.upper()]
                if not relations:
                    return None
                for r in relations:
                    inner = r.this if isinstance(r, exp.Subquery) else \
                        ctes.get(r.name.upper()) if isinstance(r, exp.Table) and not r.db else None
                    found = columns(inner, depth + 1) if inner is not None else None
                    if found is None:
                        return None
                    out += found
            return out

        return columns(tree)

    def test_names_a_column_the_model_does_not_write(self, node: dict, message: str) -> bool:
        """`unique: status_id` on a model whose SELECT renames it to `id`: the test fails in the
        warehouse as well, whatever the data."""
        m = next((m for m in (p.search(message) for p in _MISSING) if m), None)
        tested = node.get("attached_node") or next((d for d in node["depends_on"]["nodes"] if d.startswith("model.")), None)
        if not m or not tested or len([d for d in node["depends_on"]["nodes"] if d in self.nodes]) != 1:
            return False
        if tested not in self.sql_of and (self.nodes.get(tested) or {}).get("compiled_code"):
            self.sql_of[tested] = self.nodes[tested]["compiled_code"].strip().rstrip(";")
        written = self.output_columns(tested)
        return written is not None and m.group("col").upper().strip('"') not in written

    def learn_upstream(self, uid: str, message: str, depth: int = 0, seen: set[str] | None = None) -> bool:
        """A view runs when it is read: the statement that failed can be the SQL of a view the model
        (or the test) selects from. Offer the error to those, nearest first."""
        seen = seen if seen is not None else set()
        parents = [d for d in ((self.nodes.get(uid) or {}).get("depends_on") or {}).get("nodes") or []
                   if d in self.nodes and d not in seen and self.nodes[d].get("resource_type") == "model"]
        seen.update(parents)
        for parent in parents:
            node = self.nodes[parent]
            lazy = (node.get("config") or {}).get("materialized") in ("view", "ephemeral")
            if not lazy:
                continue
            if parent not in self.sql_of and node.get("compiled_code"):
                self.sql_of[parent] = node["compiled_code"].strip().rstrip(";")
            if parent in self.sql_of and self.learn(parent, message):
                return True
            if depth < 4 and self.learn_upstream(parent, message, depth + 1, seen):
                return True
        return False

    def wrong_type(self, sql_key: str, function: str) -> bool:
        """Snowflake does not read text as a date in DATE_PART or EXTRACT, or as a number in a few
        other places: a text column handed to one of them is really a timestamp or a number."""
        hint = "TIMESTAMP" if function in _TEMPORAL else "DOUBLE" if function in _NUMERIC else None
        tree = self.tree(sql_key)
        if hint is None or tree is None:
            return False
        classes = (exp.Extract, exp.TimeToUnix, exp.UnixToTime) if hint == "TIMESTAMP" else (exp.Func,)
        names = set()
        for node in tree.find_all(*classes):
            if hint == "DOUBLE" and node.sql_name().lower() != function and getattr(node, "name", "").lower() != function:
                continue
            for arg in ([node.expression] if isinstance(node, exp.Extract) else list(node.iter_expressions())):
                if isinstance(arg, exp.Column):
                    names.update(self.origins(sql_key, arg.name.upper()))
        changed = False
        for name in names:
            for table, t in self.tables.items():
                gen = (t.get("columns") or {}).get(name)
                if gen and gen.get("gen") in _FREE and not gen.get("type") and not gen.get("format"):
                    t["columns"][name] = guess(name, hint)
                    self.retyped.add(table)
                    self.learned.append(f"{table}.{name}: passed to {function}(), which takes no text; retyped as {hint}.")
                    changed = True
        self.dirty |= changed
        return changed

    # --- loop 1: compiled models straight on the emulator

    def load(self, manifest: dict) -> list[str]:
        nodes = self.nodes = manifest["nodes"]
        self.macros = manifest.get("macros") or {}
        self.project_relations = {_fq(n["relation_name"]) for n in nodes.values() if n.get("relation_name")}
        self.relation_owner = {_fq(n["relation_name"]): uid for uid, n in nodes.items() if n.get("relation_name")}
        self.source_names = {uid: _fq(f'{n["database"]}.{n["schema"]}.{n.get("identifier") or n["name"]}')
                             for uid, n in manifest.get("sources", {}).items()}
        self.uncompiled = {uid: n.get("compile_error") or "" for uid, n in nodes.items()
                           if n["resource_type"] == "model" and not n.get("compiled_code")}
        self.sql_of = {uid: n["compiled_code"].strip().rstrip(";") for uid, n in nodes.items()
                       if n["resource_type"] in ("model", "snapshot") and n.get("compiled_code") and n.get("language", "sql") == "sql"
                       and n.get("relation_name") and n["config"].get("materialized") != "ephemeral"}
        self.trees = {}
        rel = {uid: _fq(nodes[uid]["relation_name"]) for uid in self.sql_of}
        self.by_rel = {fq: uid for uid, fq in rel.items() if fq.count(".") == 2}
        ephemeral = {uid for uid, n in nodes.items() if n["resource_type"] == "model" and n["config"].get("materialized") == "ephemeral"}

        def deps(uid: str, seen: frozenset = frozenset()) -> set[str]:
            out: set[str] = set()
            for d in nodes[uid]["depends_on"]["nodes"]:
                if d in ephemeral and d not in seen:
                    out |= deps(d, seen | {d})
                elif d in self.sql_of:
                    out.add(d)
            return out

        graph = {uid: deps(uid) - {uid} for uid in self.sql_of if rel[uid].count(".") == 2}
        self.parents = graph
        # Models whose Jinja looks at the warehouse while compiling (dbt_utils.star, union_relations,
        # get_column_values, run_query) compile to a placeholder when nothing is there yet. Their real
        # SQL only exists during a build, so they and everything downstream are left to the build.
        macros = manifest.get("macros", {})
        verdict: dict[str, bool] = {}

        def inspects(macro: str, depth: int = 0) -> bool:
            if macro in verdict or macro in _HARMLESS or depth > 12:
                return verdict.get(macro, False)
            verdict[macro] = False
            body = macros.get(macro, {})
            verdict[macro] = bool(_INSPECTS.search(body.get("macro_sql") or "")) or any(
                inspects(m, depth + 1) for m in (body.get("depends_on") or {}).get("macros", []))
            return verdict[macro]

        def called(uid: str) -> list[str]:  # the macros the model's own SQL calls (not its hooks)
            raw = nodes[uid].get("raw_code") or ""
            return [m for m in nodes[uid]["depends_on"].get("macros", []) if re.search(r"\b" + re.escape(m.split(".")[-1]) + r"\s*\(", raw)]

        self.deferred = {uid for uid in graph if _INSPECTS.search(nodes[uid].get("raw_code") or "")
                         or any(inspects(m) for m in called(uid))}
        try:
            order = list(graphlib.TopologicalSorter(graph).static_order())
        except graphlib.CycleError:
            order = list(graph)
        for uid in order:  # parents come first, so one sweep carries it downstream
            if any(p in self.deferred for p in graph.get(uid, ())):
                self.deferred.add(uid)
        return [uid for uid in order if uid not in self.deferred]

    def hidden_dependencies(self) -> None:
        """A model that names another model's table without ref() depends on it in a way dbt cannot
        see: on a first run the table may not be there yet, and with several threads that is a matter
        of luck. Production has the table from an earlier run; give this warehouse one too."""
        for uid in self.sql_of:
            tree, node = self.tree(uid), self.nodes[uid]
            if tree is None:
                continue
            ctes = {c.alias.upper() for c in tree.find_all(exp.CTE)}
            ancestors = None
            for tb in tree.find_all(exp.Table):
                name = tb.name.upper()
                if not isinstance(tb.this, exp.Identifier) or (not tb.db and name in ctes):
                    continue
                fq = ".".join([(tb.catalog or node["database"]).upper(), (tb.db or node["schema"]).upper(), name])
                owner = self.relation_owner.get(fq)
                if owner is None or owner == uid or fq in self.existing or self.nodes[owner]["resource_type"] not in ("model", "snapshot"):
                    continue  # (a model that reads its own relation, `{{ this }}` in an incremental one, needs no stand-in)
                ancestors = self._ancestors(uid) if ancestors is None else ancestors
                if owner in ancestors:
                    continue
                self.emu.ensure_database(*fq.split(".")[:2])
                self.existing[fq] = {"columns": {c: duck_type(guess(c, None)) for c in self.columns_read(tree, tb)}}
                self.create_existing(fq)
                self.learned.append(f"{fq}: read by {node['name']} by name, not through ref(); starts as an empty relation.")

    def run_model(self, conn, uid: str, fq: str) -> str | None:  # noqa: ANN001
        """Build one model straight on the emulator. Whenever the error names something the spec can
        supply (a column, a relation), supply it and bind again. Returns the error that remains, if any."""
        db, schema, _ = fq.split(".")
        target = f'{db}.{schema}."__FX_BOOT"' if fq in self.existing else fq
        body = self.sql_of[uid]
        if self.nodes.get(uid, {}).get("resource_type") == "snapshot":
            # what `dbt snapshot` adds to the query's columns, so the models that read the snapshot bind
            body = ("select _s.*, 'x' as dbt_scd_id, current_timestamp::timestamp_ntz as dbt_updated_at, "
                    f"current_timestamp::timestamp_ntz as dbt_valid_from, null::timestamp_ntz as dbt_valid_to from (\n{body}\n) as _s")
        statement = f"create or replace table {target} as (\n{body}\n)"
        fast: list[str] | None = None  # the statement as DuckDB SQL, to retry without transpiling again
        fallbacks = 0
        seen: set[str] = set()
        began = time.time()
        failure = None
        for _ in range(400):
            cur = conn.cursor()
            try:
                if time.time() - began > self.model_timeout:
                    raise TimeoutError
                if fast is None:
                    cur.execute(statement)  # the path dbt takes
                else:
                    for part in fast:
                        emulator.run_guarded(cur, lambda part=part: cur._duck_conn.execute(part))
                if target != fq:
                    self.bootstrap(fq, target)
                break
            except Exception as e:  # noqa: BLE001
                message = str(e)
                if self.missing_column(uid, message) or self.missing_relation(uid, message):
                    if fast is None:  # the column or relation now exists (empty): bind again
                        try:
                            parsed = sqlglot.parse_one(emulator.rewrite(statement), read="snowflake")
                            fast = [cur._transform(part, None).sql(dialect="duckdb") for part in cur._transform_explode(parsed)]
                        except Exception:  # noqa: BLE001
                            fast = None
                    continue
                if fast is not None and fallbacks < 3:
                    fast, fallbacks = None, fallbacks + 1  # something else: the full path can rewrite the statement
                    continue
                if "INTERRUPT" in message.upper() or "statement stopped after" in message or isinstance(e, TimeoutError):
                    message = f"stopped after {self.model_timeout:.0f}s: the query runs away on the generated data"
                    self.runaway(uid, message)
                else:
                    known, self.retyped = self.retyped, set()
                    learned = self.learn(uid, message)
                    fresh, self.retyped = self.retyped, known | self.retyped
                    if learned and fresh and message not in seen and len(seen) < 25:
                        # its own source was generated wrongly: make those tables again and run it again,
                        # so a model with ten mistyped columns costs one pass and not ten
                        seen.add(message)
                        try:
                            self.generate(only=fresh)
                            fast = None
                            continue
                        except Exception:  # noqa: BLE001, S110 - the next full generation will say why
                            pass
                failure = message
                break
            finally:
                cur.close()
        if time.time() - began > 20:
            self.log(f"    slow: {self.nodes[uid]['name']} took {time.time() - began:.0f}s")
        return failure

    def learn_from_models(self, manifest: dict, database: str, passes: int = 12) -> dict[str, str]:
        """Returns {model: error} for the models that still fail after the spec stopped changing."""
        order = [uid for uid in self.load(manifest)]
        if self.deferred:
            self.log(f"  {len(self.deferred)} model(s) inspect the warehouse while compiling, or read one that does: left to the build")
        self.hidden_dependencies()
        nodes = manifest["nodes"]
        for uid in order:  # `(log_date || ' ' || log_time)::timestamp`: known from the SQL before anything runs
            for column in self._columns_used(self.tree(uid), "time_of_day"):
                self.retype_column(uid, column, "TIMESTAMP", "%H:%M:%S")
        sources = {uid: _fq(f'{n["database"]}.{n["schema"]}.{n.get("identifier") or n["name"]}')
                   for uid, n in manifest.get("sources", {}).items()}
        failures: dict[str, str] = {}
        todo = set(order)
        if self.scope is not None:  # `fit --select`: those models and what they read
            todo = {uid for uid in todo if uid in self.scope}
            order = [uid for uid in order if uid in todo]
        for n_pass in range(1, passes + 1):
            self.generate()
            before = len(self.learned)
            self.retyped = set()
            failures = {uid: m for uid, m in failures.items() if uid not in todo}
            conn = self.emu._fs.connect(database=database, schema="CI")
            started, done = time.time(), 0
            trace = open(os.environ["FAUXFLAKE_FIT_TRACE"], "a") if os.environ.get("FAUXFLAKE_FIT_TRACE") else None  # noqa: SIM115
            for uid in order:
                if uid not in todo:
                    continue
                done += 1
                if done % 250 == 0:
                    self.log(f"    {done}/{len(todo)} models, {time.time() - started:.0f}s")
                fq = _fq(nodes[uid]["relation_name"])
                db, schema, _ = fq.split(".")
                self.emu.ensure_database(db, schema)
                broken = next((p for p in self.parents.get(uid, ()) if p in failures), None)
                if broken:  # its input is wrong, so its errors would teach nothing true
                    failures[uid] = f"upstream failed: {broken}"
                    continue
                if fq in self.stand_ins:  # it compiles now: the stand-in has done its job
                    self.emu.duck.execute(f"drop view if exists {quoted(fq)}")
                    self.stand_ins.discard(fq)
                    self.pending.pop(fq, None)
                if trace:
                    trace.write(f"{nodes[uid]['name']}\n")
                    trace.flush()
                error = self.run_model(conn, uid, fq)
                if error:
                    failures[uid] = error
            emulator.close_duck(conn)  # (a model given up on may still be running on it: see close_duck)
            self.push_pending()
            roots = sum(1 for m in failures.values() if not m.startswith("upstream failed"))
            self.log(f"  pass {n_pass}: {len(order) - len(failures)}/{len(order)} models run ({roots} fail on their own), "
                     f"{len(self.learned) - before} thing(s) learned ({time.time() - started:.0f}s for {done} model(s))")
            if os.environ.get("FAUXFLAKE_FIT_DEBUG"):  # for working on the fitter: what each pass learned and what failed
                with open(os.environ["FAUXFLAKE_FIT_DEBUG"] + ".passes.txt", "a") as out:
                    out.write(f"pass {n_pass}: learned {self.learned[before:][:40]}\n  failing on their own: "
                              f"{sorted(nodes[u]['name'] + ': ' + m[:160] for u, m in failures.items() if not m.startswith('upstream failed'))}\n")
            if len(self.learned) == before:
                break
            state = (frozenset(failures), tuple(sorted(self.learned[before:])))
            seen = self.__dict__.setdefault("_passes_seen", set())
            if state in seen:
                break  # the same lessons about the same failures as an earlier pass: more passes would go round again
            seen.add(state)
            # next pass: what failed, what reads a source whose values changed, and everything downstream of those
            again = set(failures)
            if self.retyped:
                for uid in order:
                    if any(sources.get(dep) in self.retyped for dep in self._ancestors(uid) if dep in sources):
                        again.add(uid)
            for uid in order:  # parents come first in `order`, so one sweep carries it downstream
                if uid not in again and any(p in again for p in self.parents.get(uid, ())):
                    again.add(uid)
            todo = again
        self.save()
        if os.environ.get("FAUXFLAKE_FIT_DEBUG"):  # why each model did not run, for working on the emulator
            Path(os.environ["FAUXFLAKE_FIT_DEBUG"]).write_text(json.dumps(failures, indent=1))
            Path(os.environ["FAUXFLAKE_FIT_DEBUG"] + ".learned.txt").write_text("\n".join(self.learned))
        return failures

    def drop_models(self, manifest: dict) -> None:
        """Remove what loop 1 built, so dbt starts from the state a first run has."""
        for uid in self.sql_of:
            fq = _fq(manifest["nodes"][uid]["relation_name"])
            if fq.count(".") == 2:
                try:
                    self.emu.duck.execute(f"drop table if exists {quoted(fq)}")
                except Exception:  # noqa: BLE001, S110
                    pass

    # --- loop 2: the real dbt build

    models_only = False  # a build round fixes models that fail, and nothing about what tests say of the data

    def learn_from_build(self, project, analysis, rounds: int = 30) -> dict:  # noqa: ANN001
        """Run `dbt build`, read the results, fix what the spec can fix. Returns the last summary."""
        summary: dict = {}
        selected: list[str] = []
        outcome: dict[str, tuple[str, str, str]] = {}  # node -> (kind, status, message), across rounds
        os.environ["FAUXFLAKE_STATEMENT_TIMEOUT"] = "300"  # a real build, at build scale: more room than a trial run gets
        self.project = project
        # a round builds everything on a fresh warehouse (what `fauxflake build` gives), or only what the round before
        # left to do: what failed, and what reads a source that changed. Partial rounds cost minutes where full ones
        # cost the whole project; the last word is always a full one.
        fresh = True
        redo: set[str] = set()  # models that failed in the round before
        for n_round in range(1, rounds + 1):
            self.n_round = n_round
            took = {"start": time.monotonic()}
            if os.environ.get("FAUXFLAKE_FIT_PROFILE"):  # for working on the fitter: where this thread's time goes, round by round
                import cProfile

                if self.__dict__.get("_profile") is not None:
                    self._profile.disable()
                    self._profile.dump_stats(f"{os.environ['FAUXFLAKE_FIT_PROFILE']}.round{n_round - 1}.prof")
                self._profile = cProfile.Profile()
                self._profile.enable()
            if n_round > 1 and self.__dict__.get("_round_logged"):
                self.log(f"    (and {took['start'] - self._round_logged:.0f}s on what the round taught, before the next)")
            # at the scale and history `fauxflake build` uses, so that what is reported here is what a build gives
            self.generate(scale=0.001, history=int(self.spec.get("history") or 60))
            took["generated"] = time.monotonic()
            before = len(self.learned)
            self.retyped = set()
            results_path = project.target_path / "run_results.json"
            results_path.unlink(missing_ok=True)  # what is there is from the compile step
            if n_round > 1 and fresh:
                # a full round is the build a fresh warehouse gives (what `fauxflake build` will run): what the
                # round before left behind goes, and relations the project reads before building them
                # start empty again
                from .generate import existing_view, kept_columns

                for node in self.nodes.values():
                    if node.get("resource_type") in ("model", "snapshot", "seed") and node.get("relation_name") \
                            and _fq(node["relation_name"]).count(".") == 2:
                        for kind in ("table", "view"):
                            try:
                                self.emu.duck.execute(f"drop {kind} if exists {quoted(_fq(node['relation_name']))}")
                            except Exception:  # noqa: BLE001, S110 - it is the other kind
                                pass
                for fq, rel in self.existing.items():
                    try:
                        self.emu.ensure_database(*fq.split(".")[:2])
                        emulator.stand_in(self.emu.duck, fq, existing_view(fq, rel.get("columns") or {}, table=rel.get("as") == "table"),
                                          keeps=kept_columns(rel))
                    except Exception:  # noqa: BLE001, S110
                        pass
            if fresh:
                selected = []
            if fresh:
                project.build_prior(self.existing, within=self.scope)
            else:
                # a model that failed and reads its own table: what the round before left of it has the columns of
                # then. It starts again from the empty relation, which has the ones learned since.
                from .generate import existing_view, kept_columns

                # and so does every incremental model the round rebuilds: the rows an earlier round left in it were
                # made from data the spec has changed since
                again_now = {uid for uid in (self._selected(selected) or ()) if uid in self.nodes
                             and self.nodes[uid].get("resource_type") == "model"
                             and (self.nodes[uid].get("config") or {}).get("materialized") == "incremental"}
                for uid in redo | again_now:
                    fq = _fq(self.nodes[uid]["relation_name"]) if uid in self.nodes and self.nodes[uid].get("relation_name") else None
                    if fq and fq.count(".") == 2:
                        # (whatever an earlier round built of a model that fails now goes too: an incremental model
                        # would otherwise run against a table shaped by what was known then)
                        for kind in ("table", "view"):
                            try:
                                self.emu.duck.execute(f"drop {kind} if exists {quoted(fq)}")
                            except Exception:  # noqa: BLE001, S110 - it is the other kind
                                pass
                    if fq in self.existing:
                        try:
                            emulator.stand_in(self.emu.duck, fq, existing_view(fq, self.existing[fq].get("columns") or {},
                                                                               table=self.existing[fq].get("as") == "table"),
                                              keeps=kept_columns(self.existing[fq]))
                        except Exception:  # noqa: BLE001, S110
                            pass
            results_path.unlink(missing_ok=True)
            os.environ["FAUXFLAKE_TESTS_DO_NOT_BLOCK"] = "1"  # (every failing test in one round; see DbtProject.invoke)
            took["ready"] = time.monotonic()
            try:
                project.invoke(["build", *self._within_scope(selected)], silent=True)
            finally:
                os.environ.pop("FAUXFLAKE_TESTS_DO_NOT_BLOCK", None)
            took["built"] = time.monotonic()
            if not results_path.exists():
                self.log(f"  dbt build did not run: {project.last_error[:600] or 'no results were written'}")
                return {"error": project.last_error or "dbt build wrote no results"}
            results = [_said(r) for r in json.loads(results_path.read_text())["results"]]
            manifest = json.loads((project.target_path / "manifest.json").read_text())
            nodes = self.nodes = manifest["nodes"]
            self.macros = manifest.get("macros") or {}
            self.project_relations = {_fq(n["relation_name"]) for n in nodes.values() if n.get("relation_name")}
            self.relation_owner = {_fq(n["relation_name"]): uid for uid, n in nodes.items() if n.get("relation_name")}
            self.source_names = {uid: _fq(f'{n["database"]}.{n["schema"]}.{n.get("identifier") or n["name"]}')
                                 for uid, n in manifest.get("sources", {}).items()}
            for uid, n in nodes.items():  # what the build compiled, also for the models loop 1 left alone
                code = n.get("compiled_code")
                if code and n.get("resource_type") in ("model", "snapshot") and n.get("language", "sql") == "sql":
                    if self.sql_of.get(uid) != code.strip().rstrip(";"):
                        self.sql_of[uid] = code.strip().rstrip(";")
                        self.trees.pop(uid, None)
                    if n.get("relation_name") and _fq(n["relation_name"]).count(".") == 2:
                        self.by_rel[_fq(n["relation_name"])] = uid
            # every round: a model skipped in one (its parent failed) is compiled in a later one
            failed = [r for r in results if r["status"] in ("error", "fail")]
            # (a full build with nothing failing is the answer: the spec that gave it is kept as it is)
            analysis = self.read_again(manifest, analysis, keep=fresh and not failed)
            redo = {r["unique_id"] for r in failed if r["unique_id"].startswith(("model.", "snapshot."))}
            expected = self.spec.setdefault("dbt", {}).setdefault("expected_failures", [])
            self.failing_now = {nodes[r["unique_id"]]["name"] for r in failed
                                if r["unique_id"] in nodes and nodes[r["unique_id"]]["resource_type"] == "test"}
            accepted = 0
            again: set[str] = set()  # models to build in the next round, with everything downstream
            behind_sources: set[str] = set()  # and what reads a source one of whose tests failed
            for r in failed:
                node = nodes.get(r["unique_id"])
                if node is None:
                    continue
                message = r.get("message") or ""
                if node["resource_type"] == "test" and self.models_only:
                    # (what the data should be like is the user's to say in the spec: a failing test is reported, not
                    # taught. A test whose own SQL fails is another thing: it reads a view that cannot be read, as
                    # `'name_1a2b' is not recognized` where the view casts the generated text to a number)
                    compiled = self._compiled(project, node) if r["status"] == "error" else None
                    if compiled:
                        self.sql_of[node["unique_id"]] = compiled
                        self.trees.pop(node["unique_id"], None)
                        if self.learn(node["unique_id"], message) or self.learn_upstream(node["unique_id"], message):
                            tested = nodes.get(node.get("attached_node") or "")
                            if tested:
                                again.add(tested["name"])
                    continue
                if node["resource_type"] == "test":
                    # (whatever comes of it: dbt skipped what is downstream of the model it tests, which the next round builds)
                    tested = nodes.get(node.get("attached_node") or "") or next(
                        (nodes[d] for d in node["depends_on"]["nodes"] if d in nodes), None)
                    if tested:
                        again.add(tested["name"])
                    for dep in node["depends_on"]["nodes"]:
                        # a test on a source: everything that reads the source was skipped
                        src = manifest.get("sources", {}).get(dep)
                        if src:
                            behind_sources.add(f"source:{src['source_name']}.{src['name']}+")
                    if r["status"] == "fail" and self.trial_blamed(node["name"]):
                        continue
                    # a failing test either teaches the spec something, or states a fact about production
                    # data that invented data does not share: that one goes on the list of expected failures
                    if r["status"] == "error":  # the test's own SQL failed: the same lessons as for a model
                        compiled = self._compiled(project, node)
                        if compiled:
                            self.sql_of[node["unique_id"]] = compiled
                            self.trees.pop(node["unique_id"], None)
                            if not self.learn(node["unique_id"], message) and not self.learn_upstream(node["unique_id"], message) \
                                    and self.test_names_a_column_the_model_does_not_write(node, message) and node["name"] not in expected:
                                expected.append(node["name"])
                                accepted += 1
                                outcome.pop(r["unique_id"], None)
                                self.learned.append(f"test {node['name']}: names a column its model does not write; listed as an expected failure.")
                    if r["status"] == "fail" and not self.learn_from_test(node, analysis) \
                            and not self.learn_from_singular(node, analysis, self._compiled(project, node)) \
                            and not self.learn_from_twice(node, analysis) and node["name"] not in expected:
                        expected.append(node["name"])
                        accepted += 1
                        outcome.pop(r["unique_id"], None)
                    continue
                again.add(node["name"])
                if "no columns found to union" in message and node.get("relation_name"):
                    self.give_union_columns(_fq(node["relation_name"]), message, self.columns_children_read(node["unique_id"]))
                    continue
                if "Compilation Error" in message and self.empty_lookup(node["unique_id"], message):
                    continue
                if ("RecursionError" in message or "MB of SQL text" in message) and (
                        self.few_values(node["unique_id"])
                        or any([self.few_values(a) for a in sorted(self._ancestors(node["unique_id"]))])):
                    continue  # a pivot with one column per row (here, or in a model this one lists the columns of)
                compiled = self._compiled(project, node)
                if compiled and node.get("relation_name") and _fq(node["relation_name"]).count(".") == 2:
                    uid, fq = node["unique_id"], _fq(node["relation_name"])
                    self.sql_of[uid] = compiled
                    self.trees.pop(uid, None)
                    self.by_rel[fq] = uid
                    if self.reads_itself_before_it_exists(uid, fq, message):
                        continue
                    if not self.learn(uid, message):
                        self.learn_upstream(uid, message)  # the SQL that failed may be a view this model selects from
                        continue
                    # the error taught something: keep going on this model, as loop 1 does, so that one
                    # round finds every column it is missing instead of one per round
                    conn = self.emu._fs.connect(database=node["database"], schema=node["schema"])
                    try:
                        self.run_model(conn, uid, fq)
                    finally:
                        conn.close()
            for r in results:
                node = nodes.get(r["unique_id"], {})
                if node.get("resource_type") == "test" and node.get("name") in expected:
                    continue
                if (node.get("config") or {}).get("materialized") == "ephemeral":
                    continue  # (dbt 2.0 lists an ephemeral model as skipped; dbt-core leaves it out: nothing is built)
                outcome[r["unique_id"]] = (node.get("resource_type", "other"), r["status"], (r.get("message") or "").strip())
            counts: dict[str, int] = {}
            for kind, status, _ in outcome.values():
                counts[f"{kind}:{status}"] = counts.get(f"{kind}:{status}", 0) + 1
            summary = {"counts": counts, "failed": [(uid, status, message) for uid, (_, status, message) in outcome.items()
                                                    if status in ("error", "fail")]}
            self.log(f"  build {n_round}{'' if fresh else ' (what changed)'}: " + ", ".join(f"{k}={v}" for k, v in sorted(counts.items()))
                     + f"; {len(self.learned) - before} thing(s) learned")
            self._round_logged = time.monotonic()
            self.log(f"    ({self._round_logged - took['start']:.0f}s: {took['generated'] - took['start']:.0f}s generating data, "
                     f"{took['ready'] - took['generated']:.0f}s setting up, {took['built'] - took['ready']:.0f}s in dbt, "
                     f"{self._round_logged - took['built']:.0f}s reading the results)")
            if os.environ.get("FAUXFLAKE_FIT_DEBUG"):
                Path(os.environ["FAUXFLAKE_FIT_DEBUG"] + f".build{n_round}.json").write_text(json.dumps(
                    {"failed": {r["unique_id"]: (r.get("message") or "")[:2000] for r in failed},
                     "slow": sorted(((round(r.get("execution_time") or 0), r["unique_id"]) for r in results), reverse=True)[:15],
                     "learned": self.learned[before:], "statements": dict(emulator.FAILED_STATEMENTS)}, indent=1))
                emulator.FAILED_STATEMENTS.clear()
            # the same lessons about the same failures as an earlier round of the same kind: going round in circles
            # (whether the round was a full one or not: a full build that fails and learns as a partial one did before
            # it is the same circle)
            state = (frozenset(r["unique_id"] for r in failed), tuple(sorted(self.learned[before:])))
            rounds_seen = self.__dict__.setdefault("_rounds_seen", set())
            looked = False  # whether this round has already asked the empty models what the data lacks
            nothing_new = (len(self.learned) == before or (state in rounds_seen and bool(failed))) and not accepted
            rounds_seen.add(state)
            if (not failed or nothing_new) and not fresh and n_round < rounds:
                # nothing left to learn from a partial round. Before the full build that has the last word, the models
                # that built with no rows are asked what the data lacks: what that teaches is rebuilt in part as well,
                # and one full build confirms everything at the end, not one after each look
                if expected and not getattr(self, "_second_look", False) and not self.models_only:
                    # (and the tests listed along the way are looked at again with all that was learned since)
                    self._second_look = True
                    by_name = {n["name"]: n for n in nodes.values() if n.get("resource_type") == "test"}
                    taught = [name for name in list(expected) if name in by_name and (
                        self.learn_from_test(by_name[name], analysis)
                        or self.learn_from_singular(by_name[name], analysis, self._compiled(project, by_name[name])))]
                    if taught:
                        expected[:] = [name for name in expected if name not in taught]
                        self.log(f"  a second look at the listed tests: {len(taught)} can be taught to the spec")
                looks = self.__dict__.setdefault("_row_looks", 0)
                if not failed and looks < 2 and not os.environ.get("FAUXFLAKE_FIT_NO_ROWS_LOOK") and not self.models_only:
                    self._row_looks, looked = looks + 1, True
                    taught = self.learn_from_empties(nodes)
                    if taught:
                        self.log(f"  {taught} model(s) that came out empty said what the data lacks; building what reads it again")
                if len(self.learned) == before or failed:
                    fresh, selected = True, []
                    self.log("  nothing more to fix in what was rebuilt; a full build on a fresh warehouse to confirm")
                    continue
            if not failed or nothing_new:
                # before stopping: the tests listed along the way were judged with what was known then. With all that
                # was read and learned since, some can be taught to the spec after all; those come off the list and
                # the build runs once more
                if expected and not getattr(self, "_second_look", False) and n_round < rounds and not self.models_only:
                    self._second_look = True
                    by_name = {n["name"]: n for n in nodes.values() if n.get("resource_type") == "test"}
                    taught = [name for name in list(expected) if name in by_name and (
                        self.learn_from_test(by_name[name], analysis)
                        or self.learn_from_singular(by_name[name], analysis, self._compiled(project, by_name[name])))]
                    if taught:
                        expected[:] = [name for name in expected if name not in taught]
                        self.log(f"  a second look at the listed tests: {len(taught)} can be taught to the spec; building again")
                        fresh, selected = True, []
                        continue
                # and the models that built, but with no rows: where the rows stop may be something the data can meet
                looks = self.__dict__.setdefault("_row_looks", 0)
                if not failed and looks < 2 and n_round < rounds and not looked and not self.models_only \
                        and not os.environ.get("FAUXFLAKE_FIT_NO_ROWS_LOOK"):
                    self._row_looks = looks + 1
                    taught = self.learn_from_empties(nodes)
                    if taught:
                        self.log(f"  {taught} model(s) that came out empty said what the data lacks; building what reads it again")
                if len(self.learned) == before or failed:
                    break
            # next round: what failed, what reads a source whose values changed, and everything downstream
            changed = [f"source:{n['source_name']}.{n['name']}+" for uid, n in manifest.get("sources", {}).items()
                       if self.source_names.get(uid) in self.retyped]
            # and the models that name a changed table themselves, or find it by looking at the warehouse
            hit = {fq.upper() for fq in self.retyped} | {fq.split(".", 1)[1].upper() for fq in self.retyped}
            for node in nodes.values():
                code = (node.get("compiled_code") or "").upper().replace('"', "") if node.get("resource_type") in ("model", "snapshot") else ""
                if code and any(name in code for name in hit):
                    again.add(node["name"])
            for fq, members in self.unions.items():
                owner = self.by_rel.get(fq) or self.relation_owner.get(fq)
                if owner in nodes and any(m in self.retyped for m in members):
                    again.add(nodes[owner]["name"])
            others = len(self.learned) - before - len(self.retyped)  # lessons about something else than a source's values
            changed = sorted({*changed, *behind_sources})
            broke = sorted({nodes[uid]["name"] for uid, (kind, status, _) in outcome.items()
                            if status == "error" and kind in ("model", "snapshot", "seed") and uid in nodes})
            if broke and len(broke) <= 400 and len(again) + len(changed) > 300:
                # models still fail, and the lessons touched most of the sources: the models that failed and what waits
                # on them are built first, to find the next errors; the rest is seen again by the full build that confirms
                selected = ["--select", *[f"{name}+" for name in broke]]
            elif not (again or behind_sources) or len(again) + len(changed) > 300 or (others > 0 and not changed and not again):
                selected = []
            else:
                selected = ["--select", *[f"{name}+" for name in sorted(again)], *sorted(changed)]
            fresh = not selected
            if n_round == rounds - 1 and not fresh:
                # the last round is a full build on a fresh warehouse whatever is left: a partial round leaves out what
                # it defers to that build, and reads tables earlier rounds left behind
                selected, fresh = [], True
        self.recheck_expected(project)
        if not self.spec["dbt"].get("expected_failures"):
            self.spec["dbt"].pop("expected_failures", None)
        self.save()
        return summary

    # --- rows: a model that builds with no rows proves little

    _MADE_UP_VALUE = re.compile(r"[a-z0-9_ ]*_?[0-9a-f]{8,12}|[0-9a-f]{12}.*[0-9a-f]{12}|other_\w+", re.I)

    def _made_up(self, uid: str, column: str) -> list[tuple[str, str]]:
        """The source columns behind a model's column that hold made-up text: nothing is known of them yet."""
        names = list(dict.fromkeys([column, *self.origins(uid, column, strict=True)]))
        out = []
        for table in self.sources_of(uid):
            columns = self.tables[table].get("columns") or {}
            for name in names:
                gen = columns.get(name)
                if gen and gen.get("gen") == "template" and not gen.get("format") and (
                        gen.get("template") == f"{name.lower()}_{{hex}}" or gen.get("templates")):
                    out.append((table, name))
        return out

    def learn_from_empty(self, uid: str, finding) -> bool:  # noqa: ANN001
        """A model came out empty and `finding` names where its rows stop. Two things the spec can do about it:
        a join whose one side is made-up text and whose other side holds real values (the months of a calendar, the
        names in a seed) gets those values; a filter on made-up text for values it names gets them too."""
        changed = False
        if finding.kind == "join" and len(finding.sides) == 2:
            shape = lambda side: side[0].replace(side[1], "_")  # noqa: E731 - how the condition reshapes the column
            if shape(finding.sides[0]) != shape(finding.sides[1]):
                return False  # the two sides are reshaped differently: equal columns would not make them meet
            for mine, theirs in (finding.sides, finding.sides[::-1]):
                column = sqlglot.parse_one(mine[1], read="snowflake")
                real = [v for v in theirs[2] if isinstance(v, str) and v.strip() and not self._MADE_UP_VALUE.fullmatch(v)]
                if not isinstance(column, exp.Column) or len(real) < max(1, len(theirs[2]) // 2):
                    continue
                for table, name in self._made_up(uid, column.name.upper()):
                    values = real[:200]
                    self.tables[table]["columns"][name] = {"gen": "categorical", "values": {v: round(1 / len(values), 6) for v in values}}
                    self.retyped.add(table)
                    self.learned.append(f"{table}.{name}: {self.nodes[uid]['name']} joins it to {theirs[1]}, which holds "
                                        f"{len(theirs[2])} value(s) such as {values[0]!r}; it holds those now.")
                    changed = True
                if changed:
                    break
        elif finding.kind == "where" and finding.clause and finding.clause != "LIMIT 0":
            try:
                tests = sqlglot.parse_one(f"select 1 from t where {finding.clause}", read="snowflake").args["where"].this
            except Exception:  # noqa: BLE001
                return False
            for test in tests.find_all(exp.EQ, exp.In):
                held = test.this
                while isinstance(held, (exp.Lower, exp.Upper, exp.Trim, exp.Cast, exp.TryCast, exp.Paren)):
                    held = held.this
                values = test.expressions if isinstance(test, exp.In) else [test.expression]
                named = [v.name for v in values if isinstance(v, exp.Literal) and v.is_string and v.name and len(v.name) <= 80]
                if not isinstance(held, exp.Column) or not named or isinstance(test.parent, exp.Not):
                    continue
                for table, name in self._made_up(uid, held.name.upper()):
                    gen = self.tables[table]["columns"][name]
                    known = [t for t in gen.get("templates") or [] if t not in named]
                    self.tables[table]["columns"][name] = {"gen": "template", "templates": [
                        *(known or [f"{name.lower()}_{{hex}}"])[:-1], *named, (known or [f"{name.lower()}_{{hex}}"])[-1]]}
                    self.retyped.add(table)
                    self.learned.append(f"{table}.{name}: {self.nodes[uid]['name']} keeps only {', '.join(map(repr, named[:4]))}"
                                        f"{' ...' if len(named) > 4 else ''}; some rows hold those now.")
                    changed = True
        self.dirty |= changed
        return changed

    def behind_relation(self, ctes: list, relation: exp.Expression, column: str, depth: int = 0) -> tuple[str, str] | None:
        """The model (its id) and column behind a column of something a query reads: a relation a model built, or a
        CTE that passes the column on from one (`dim_project as (select * from prod.common.dim_project)`)."""
        if not isinstance(relation, exp.Table) or depth > 6:
            return None
        if relation.db:
            fq = ".".join(part.upper() for part in (relation.catalog, relation.db, relation.name) if part)
            uid = self.by_rel.get(fq) or self.relation_owner.get(fq)
            return (uid, column.upper()) if uid else None
        cte = next((c for c in ctes if c.alias.upper() == relation.name.upper()), None)
        select = cte.this.unnest() if cte is not None else None
        if not isinstance(select, exp.Select) or select.args.get("from_") is None:
            return None
        read = {t.alias_or_name.upper(): t for t in [select.args["from_"].this, *(j.this for j in select.args.get("joins") or [])]}
        written = next((p.unalias() for p in select.expressions if p.alias_or_name.upper() == column.upper() and not isinstance(p, exp.Star)), None)
        while isinstance(written, (exp.Cast, exp.TryCast, exp.Paren)):
            written = written.this
        earlier = ctes[: ctes.index(cte)]
        if isinstance(written, exp.Column):
            source = read.get(written.table.upper()) if written.table else (next(iter(read.values())) if len(read) == 1 else None)
            return self.behind_relation(earlier, source, written.name, depth + 1) if source is not None else None
        if written is None and len(read) == 1 and any(isinstance(p, exp.Star) or (isinstance(p, exp.Column) and isinstance(p.this, exp.Star))
                                                      for p in select.expressions):
            return self.behind_relation(earlier, next(iter(read.values())), column, depth + 1)
        return None

    def learn_from_relationship(self, node: dict, analysis, table: str, col: str, kwargs: dict) -> bool:  # noqa: ANN001
        """A `relationships` test fails: rows name something the other model does not hold. Either the column is not
        generated as a reference to what that model is built from, or it is, and the model leaves some of its rows
        out by a flag (`where is_deleted = false`): then nothing refers to the rows the flag marks, as nothing
        refers to a deleted account."""
        gen = self.tables[table]["columns"][col]
        parents = [n for n in (node.get("depends_on") or {}).get("nodes") or [] if n != node.get("attached_node")]
        field = str(kwargs.get("field") or "")
        if len(parents) != 1 or not re.fullmatch(r"\w+", field):
            return False
        there = analysis.place(parents[0], field)
        if not there or there[2] or there[0] not in self.tables or there[1] not in self.tables[there[0]].get("columns", {}):
            return False
        parent, pcol = there[0], there[1]
        held = self.tables[parent]["columns"]
        key = next((c for c, d in held.items() if d.get("gen") in ("sequence", "hash_id")), None)
        if gen.get("gen") != "fk" or str(gen.get("ref", "")).upper() != parent:
            if pcol != key or gen.get("gen") in ("sequence", "hash_id") or (parent == table and pcol == col):
                return False
            # (a row that names itself as its parent has none above it: half of them are roots)
            fresh = {"gen": "fk", "ref": parent, "skew": 1.5, **({"null_rate": gen["null_rate"]} if gen.get("null_rate") else {}),
                     **({"null_rate": 0.5} if parent == table and not gen.get("null_rate") else {})}
            self.tables[table]["columns"][col] = fresh
            self.learned.append(f"{table}.{col}: a `relationships` test failed; generated as a reference to {parent}.")
            self.retyped.add(table)
            self.dirty = True
            return True
        if gen.get("spares") or pcol != key or held[key].get("of") or self.tables[parent].get("grain"):
            return False
        # the reference is right: which of its rows does the other model leave out?
        from .why import _conjuncts

        chain, uid = [], parents[0]
        for _ in range(4):
            if uid not in self.sql_of:
                break
            chain.append(uid)
            above = [d for d in (self.nodes.get(uid, {}).get("depends_on") or {}).get("nodes") or [] if d.startswith("model.")]
            if len(above) != 1:
                break
            uid = above[0]
        for uid in chain:
            try:
                tree = self.tree(uid)
            except Exception:  # noqa: BLE001
                continue
            for where in tree.find_all(exp.Where) if tree is not None else []:
                for cond in _conjuncts(where.this):
                    flag, dropped = None, None  # the flag, and the value of the rows left out
                    if isinstance(cond, (exp.EQ, exp.Is)) and isinstance(cond.this, exp.Column) and isinstance(cond.expression, exp.Boolean):
                        flag, dropped = cond.this, not cond.expression.this
                    elif isinstance(cond, exp.Not) and isinstance(cond.this, exp.Column):
                        flag, dropped = cond.this, True
                    elif isinstance(cond, exp.NEQ) and isinstance(cond.this, exp.Column) and isinstance(cond.expression, exp.Boolean):
                        flag, dropped = cond.this, bool(cond.expression.this)
                    spot = analysis.place(uid, flag.name) if flag is not None else None
                    marked = held.get(spot[1]) if spot and spot[0] == parent and not spot[2] else None
                    if not marked or marked.get("gen") != "categorical" or str(marked.get("type", "")).upper() != "BOOLEAN":
                        continue
                    if not marked.get("every"):
                        marked.update(every=7, marks=bool(dropped))  # one row in seven, the same ones every time
                        self.retyped.add(parent)
                    gen["spares"] = spot[1]
                    self.retyped.add(table)
                    self.dirty = True
                    self.learned.append(f"{table}.{col}: a `relationships` test failed; {self.nodes[uid]['name']} leaves out the rows of "
                                        f"{parent} that {spot[1]} marks, and nothing refers to those now (`spares`).")
                    return True
        return False

    def learn_from_twice(self, node: dict, analysis) -> bool:  # noqa: ANN001
        """A `unique` test fails on a column whose source holds every value once: the model itself brings a row
        twice, or a model it reads does. The warehouse the build left says where (`why.Twice`): a join that pairs a
        row with several on the other side. In the real data the other side has one row for what it is matched on
        (one set of settings for a project, one current plan for a namespace); the column behind it is generated
        without repeats."""
        meta = node.get("test_metadata") or {}
        tested = node.get("attached_node") or next(iter(reversed(node.get("depends_on", {}).get("nodes") or [])), None)
        column = node.get("column_name") or (meta.get("kwargs") or {}).get("column_name")
        tried = self.__dict__.setdefault("_twice_tried", set())
        if meta.get("name") != "unique" or not tested or not column or not re.fullmatch(r"\w+", str(column)) or node["name"] in tried:
            return False
        tried.add(node["name"])
        return self.comes_twice(tested, str(column), analysis, node["name"])

    def comes_twice(self, uid: str, column: str, analysis, test: str, depth: int = 0) -> bool:  # noqa: ANN001
        """Where the values of a model's column come to repeat, followed up through the models it reads; True when
        the spec was taught something about it (now, or for another test that led to the same place)."""
        from . import why

        seen = self.__dict__.setdefault("_twice_seen", {})
        if (uid, column.upper()) in seen:
            return seen[uid, column.upper()]
        seen[uid, column.upper()] = False
        model = self.nodes.get(uid)
        if not model or uid not in self.sql_of or depth > 4 or len(seen) > 400:
            return False
        try:
            conn = self.emu._fs.connect(database=model["database"], schema=model["schema"])
        except Exception:  # noqa: BLE001
            return False
        # a few minutes for one walk, and no more than a share of an hour for all of them in one fitting: on a model of
        # a thousand lines every count is a query of its own
        spent = self.__dict__.setdefault("_twice_spent", 0.0)
        if spent > 1500:
            conn.close()
            return False
        started, limit = time.monotonic(), os.environ.get("FAUXFLAKE_STATEMENT_TIMEOUT")
        os.environ["FAUXFLAKE_STATEMENT_TIMEOUT"] = "45"
        try:
            walk = why.Twice(conn.cursor(), self.sql_of[uid], column)
            walk.deadline = started + 150
            finding = walk.find()
        except Exception:  # noqa: BLE001 - a query the walk cannot take apart teaches nothing
            return False
        finally:
            conn.close()
            self._twice_spent = spent + time.monotonic() - started
            if limit is None:
                os.environ.pop("FAUXFLAKE_STATEMENT_TIMEOUT", None)
            else:
                os.environ["FAUXFLAKE_STATEMENT_TIMEOUT"] = limit
        ctes = list(walk.ctes)
        if finding.scope != "the final select":  # inside a CTE: what it reads are the CTEs before it
            at = next((i for i, c in enumerate(ctes) if finding.scope.split(",")[0].upper() == c.alias.upper()), len(ctes))
            ctes = ctes[:at]
        changed = False
        if finding.kind == "join" and isinstance(finding.node, exp.Join) and finding.node.args.get("on") is not None:
            join = finding.node
            alias = (join.this.alias_or_name or "").upper()
            asked: list[tuple[str, str]] = []
            # what the other side is matched on by equality (a bound of a period, or a flag, is not what names its row)
            for cond in join.args["on"].find_all(exp.EQ):
                for mine, theirs in ((cond.this, cond.expression), (cond.expression, cond.this)):
                    if isinstance(mine, exp.Column) and mine.table.upper() == alias and isinstance(theirs, exp.Column) and theirs.table.upper() != alias:
                        behind = self.behind_relation(ctes, join.this, mine.name)
                        if behind:
                            asked.append(behind)
            asked = list(dict.fromkeys(asked))
            if len(asked) > 1 and len({other for other, _ in asked}) == 1:
                # matched on several columns: together they name one row of the other side
                asked, changed = [], self.together(asked[0][0], [name for _, name in asked], analysis, test)
            for other, name in asked:
                before = len(self.learned)
                # the other side is a model that repeats what it is matched on: where that comes from, first
                if self.comes_twice(other, name, analysis, test, depth + 1):
                    changed = True
                elif self.learn_from_test({"name": test, "attached_node": other, "column_name": name, "depends_on": {"nodes": [other]},
                                           "test_metadata": {"name": "unique", "kwargs": {}}}, analysis):
                    changed = True
                    self.learned[before:] = [f"{line} (test {test}: {model['name']} met several rows of "
                                             f"{self.nodes[other]['name'] if other in self.nodes else other} for one {name.lower()})"
                                             for line in self.learned[before:]]
        elif finding.kind == "input" and finding.node is not None:
            behind = self.behind_relation(ctes, finding.node, column)
            if behind and behind[0] != uid:
                changed = self.comes_twice(behind[0], behind[1], analysis, test, depth + 1)
        seen[uid, column.upper()] = changed
        return changed

    def learn_from_empties(self, nodes: dict, limit: int = 200) -> int:
        """After a build with nothing failing: the models that came out empty although everything they read has
        rows. Where the rows stop is asked of the warehouse the build left (`why.explain`), and what that says about
        the generated data is taught to the spec. Returns how many models taught something."""
        from . import why

        def rows(fq: str) -> int | None:
            try:
                return int(self.emu.duck.execute(f"select count(*) from {quoted(fq)}").fetchone()[0])
            except Exception:  # noqa: BLE001
                return None

        built = {uid: _fq(n["relation_name"]) for uid, n in nodes.items() if n.get("resource_type") in ("model", "snapshot", "seed")
                 and n.get("relation_name") and _fq(n["relation_name"]).count(".") == 2}
        counts = {uid: rows(fq) for uid, fq in built.items()}
        frontier = [uid for uid, n in counts.items() if n == 0 and nodes[uid].get("resource_type") == "model" and uid in self.sql_of
                    and all(counts.get(p) != 0 for p in nodes[uid].get("depends_on", {}).get("nodes", []))]
        taught = 0
        for uid in sorted(frontier)[:limit]:
            node = nodes[uid]
            conn = self.emu._fs.connect(database=node["database"], schema=node["schema"])
            try:
                finding = why.Why(conn.cursor(), self.sql_of[uid], timeout=30.0).find()
            except Exception:  # noqa: BLE001 - a query the walk cannot take apart teaches nothing
                continue
            finally:
                conn.close()
            before = self._watched()
            if self.learn_from_empty(uid, finding):
                taught += 1
            self._watch(before, f"{uid} came out empty: {finding.kind} {finding.clause[:300]}")
        return taught

    def read_again(self, manifest: dict, analysis, keep: bool = False):  # noqa: ANN001, ANN201
        """Models written by macros that look at the warehouse (dbt_utils.union_relations, star, pivot) have
        their real SQL only once a build has compiled them. Read the project again with that SQL: what those
        models compare, join and take apart now reaches the sources, for the columns nothing was known about."""
        from . import init

        compiled = {uid: n.get("compiled_code") for uid, n in manifest.get("nodes", {}).items()
                    if n.get("resource_type") in ("model", "snapshot")}
        seen = (len(compiled), sum(1 for code in compiled.values() if code), hash(tuple(sorted((u, c or "") for u, c in compiled.items()))))
        if getattr(self, "_read", None) == seen:
            return analysis  # nothing was compiled that had not been read
        self._read = seen
        # a model the build skipped has no SQL in this manifest: the SQL the first reading compiled stands in
        filled = {**manifest, "nodes": {uid: ({**n, "compiled_code": self.sql_of[uid]} if not n.get("compiled_code") and uid in self.sql_of
                                              and n.get("resource_type") in ("model", "snapshot") else n)
                                        for uid, n in manifest.get("nodes", {}).items()}}
        try:
            fresh = init.analyse(filled, str(self.spec.get("dbt", {}).get("database") or "ANALYTICS"))
        except Exception:  # noqa: BLE001 - the first reading stands
            return analysis
        fresh = _Readings(fresh, analysis)
        for watch in [w for w in os.environ.get("FAUXFLAKE_FIT_WATCH", "").upper().split(",") if "." in w]:
            # for working on the fitter: what this reading says of TABLE.COLUMN
            table, column = watch.rsplit(".", 1)
            said = (fresh.spec["tables"].get(table, {}).get("columns") or {}).get(column)
            held = (self.tables.get(table, {}).get("columns") or {}).get(column)
            stem = os.environ.get("FAUXFLAKE_FIT_DEBUG", "fit")
            with open(stem + ".watch.txt", "a") as out:
                out.write(f"{watch}: read again; held {held}; the reading says {said}\n")
            if said != held and not os.path.exists(stem + ".watch.manifest.json"):
                Path(stem + ".watch.manifest.json").write_text(json.dumps(filled, default=str))

        def unknown(name: str, gen: dict) -> bool:
            label = re.sub(r"~\w+|\[\]", "", name).split(".")[-1].lower()
            return gen.get("gen") == "template" and gen.get("template") == f"{label}_{{hex}}" and not gen.get("templates")

        def guessed(name: str, gen: dict) -> bool:
            """Still what its name alone suggested, also when a cast to text has been noted since. (A column a
            failed build retyped to a date or a number is known, not guessed: it stays.)"""
            if unknown(name, gen) or gen == init.guess(name, None):
                return True
            plain = {k: v for k, v in gen.items() if k != "type"}
            return str(gen.get("type") or "").upper() in ("VARCHAR", "TEXT") and plain == {
                k: v for k, v in init.guess(name, None).items() if k != "type"}

        def told(gen: dict) -> bool:
            return gen.get("gen") in ("categorical", "pool", "fk", "link", "hash_id", "row_of") or bool(gen.get("templates")) or bool(
                gen.get("parts")) or (gen.get("gen") == "template" and "{n}" in str(gen.get("template")))

        if keep:
            return fresh  # read for what the tests' lessons need; the spec stays as the build that passed had it
        gave = self.__dict__.setdefault("_read_gave", {})  # what a reading put in place of a guess, by (table, column)
        changed = 0
        for table, spec in fresh.spec["tables"].items():
            mine = self.tables.get(table, {}).get("columns")
            if mine is None:
                continue
            for col, gen in spec["columns"].items():
                held = mine.get(col)
                if held is None:
                    continue
                if gen.get("gen") == "object" and held.get("gen") == "object":
                    fields = held.setdefault("fields", {})
                    for path, field in (gen.get("fields") or {}).items():
                        if path not in fields or (unknown(path, fields[path]) and told(field)):
                            if fields.get(path) != field:
                                fields[path] = field
                                changed += 1
                                self.retyped.add(table)
                elif guessed(col, held) and (told(gen) or (gen.get("gen") == "object" and gen.get("fields"))):
                    if gen.get("gen") == "fk" and str(gen.get("ref", "")).upper() not in self.tables:
                        continue
                    told_now = {**gen, **({"follows": held["follows"]} if held.get("follows") and gen.get("gen") == "template" else {}),
                                # a cast to text the models need stays; a number the name suggested does not (the ids are texts now)
                                **({"type": held["type"]} if str(held.get("type") or "").upper() in ("VARCHAR", "TEXT")
                                   and gen.get("gen") in ("fk", "pool") and "type" not in gen else {})}
                    if told_now == held:
                        continue  # (what the name suggested is what the SQL says as well)
                    if ((table, col) in gave and gave[(table, col)] != held) or (table, col) in self.__dict__.get("_taught", ()):
                        continue  # a failed build has corrected what was here: the build knows better
                    mine[col] = gave[(table, col)] = told_now
                    changed += 1
                    self.retyped.add(table)
        for table, spec in fresh.spec["tables"].items():
            # ids the SQL asks for by name, which the table a foreign key refers to must hold
            for col, gen in spec["columns"].items():
                held = (self.tables.get(table, {}).get("columns") or {}).get(col)
                if gen.get("named") and held is not None and held.get("gen") in ("sequence", "hash_id") and held.get("named") != gen["named"]:
                    held["named"] = gen["named"]
                    if gen.get("gen") == "hash_id":
                        held["gen"] = "hash_id"
                    changed += 1
                    self.retyped.add(table)
        for table, spec in fresh.spec["tables"].items():
            # rules about the rows that the built SQL states (a list empty, a column null, unless something holds of the
            # row): they say when a column has a value, whatever generates the value
            for col, gen in spec["columns"].items():
                for rule in ("empty_unless", "null_unless"):
                    if not gen.get(rule):
                        continue
                    # (a list empty unless...: said of one table of a schema that holds one table per kind of event,
                    # it holds in the others with the same columns, which the reading may not have taken for lists yet)
                    for other in [table, *(t for t in self.tables if rule == "empty_unless" and t != table
                                           and t.rsplit(".", 1)[0] == table.rsplit(".", 1)[0])]:
                        mine = self.tables.get(other, {}).get("columns") or {}
                        held = mine.get(col)
                        if held is None or held.get(rule) or (other, col, rule) in gave or held.get("gen") in ("sequence", "hash_id"):
                            continue
                        if rule == "empty_unless" and held.get("gen") != "array":
                            continue
                        if init.rule_binds(str(gen[rule]), col, mine):
                            held[rule] = gave[(other, col, rule)] = gen[rule]
                            if rule == "empty_unless":
                                held.pop("null_rate", None)
                            changed += 1
                            self.retyped.add(other)
        if changed:
            self.dirty = True
            self.learned.append(f"read the project again with the SQL the build compiled: {changed} column(s) and field(s) "
                                "take the values its models compare, join and read.")
            self.log(f"    read again with the built SQL: {changed} column(s) and field(s) learned")
        return fresh

    def recheck_expected(self, project) -> None:  # noqa: ANN001
        """A test listed in an early round is left out of the rounds after it. What the spec learned since may
        have made it pass: run the listed tests once more on the last build and keep only those that still fail."""
        listed = list(self.spec.get("dbt", {}).get("expected_failures") or [])
        if not listed:
            return
        held = os.environ.pop("FAUXFLAKE_EXPECTED_FAILURES", None)
        results_path = project.target_path / "run_results.json"
        try:
            results_path.unlink(missing_ok=True)
            project.invoke(["test", "--select", *listed], silent=True)
            if not results_path.exists():
                return
            status = {r["unique_id"].split(".")[2]: r["status"] for r in json.loads(results_path.read_text())["results"]
                      if r["unique_id"].startswith("test.")}
        except Exception:  # noqa: BLE001 - the list stays as it was
            return
        finally:
            if held is not None:
                os.environ["FAUXFLAKE_EXPECTED_FAILURES"] = held
        passing = [name for name in listed if status.get(name) in ("pass", "warn")]
        if passing:
            self.spec["dbt"]["expected_failures"] = [name for name in listed if name not in passing]
            self.learned.append(f"{len(passing)} test(s) listed as expected failures pass on the data as it is now; taken off the list.")
            self.log(f"  {len(passing)} listed test(s) pass now and are off the list; {len(listed) - len(passing)} remain")

    def _selected(self, selected: list[str]) -> set[str] | None:
        """The nodes `--select name+ source:x.y+ ...` covers; None when everything is built."""
        if not selected:
            return None
        children: dict[str, list[str]] = {}
        for uid, node in self.nodes.items():
            for parent in node.get("depends_on", {}).get("nodes", []):
                children.setdefault(parent, []).append(uid)
        by_name = {node["name"]: uid for uid, node in self.nodes.items() if node.get("resource_type") in ("model", "snapshot", "seed")}
        sources = {f"source:{uid.split('.', 2)[2]}": uid for uid in self.source_names}
        pile = [by_name.get(s.rstrip("+")) or sources.get(s.rstrip("+")) for s in selected if not s.startswith("--")]
        chosen: set[str] = set()
        while pile:
            uid = pile.pop()
            if uid and uid not in chosen:
                chosen.add(uid)
                pile += children.get(uid, [])
        return chosen

    def _compiled(self, project, node: dict) -> str | None:  # noqa: ANN001
        if node.get("compiled_code"):
            return node["compiled_code"].strip().rstrip(";")
        path = project.target_path / "compiled" / node["package_name"] / node["original_file_path"]
        if path.is_dir():  # a test declared in a .yml: dbt keeps its SQL in a folder named after the file
            path = next((p for p in (path / f"{node.get(key)}.sql" for key in ("alias", "name")) if p.is_file()), path)
        return path.read_text().strip().rstrip(";") if path.is_file() else None

    def together(self, uid: str, names: list[str], analysis, test: str) -> bool:  # noqa: ANN001
        """These columns of a model (or source) are unique together, a test says. They are looked for in the model
        and then in what it reads, nearest first: where all of them are plain columns of one generated table, that
        table is given the combination once."""
        if not names or not all(re.fullmatch(r"\w+", n) for n in names):
            return False
        pile, seen = [uid], set()
        while pile and len(seen) < 40:
            here = pile.pop(0)
            if here in seen:
                continue
            seen.add(here)
            spots = [analysis.place(here, n) for n in names]
            if all(spots) and len({s[0] for s in spots}) == 1 and not any(s[2] for s in spots) and spots[0][0] in self.tables:
                did = unique_together(self.tables[spots[0][0]], [s[1] for s in spots])
                if did:
                    self.retyped.add(spots[0][0])
                    self.dirty = True
                    self.learned.append(f"{spots[0][0]}: test {test} says {', '.join(names)} are unique together; {did}.")
                return bool(did)
            pile += [d for d in (self.nodes.get(here) or {}).get("depends_on", {}).get("nodes", []) if d.startswith(("model.", "snapshot.", "source."))]
        return False

    def chain_of_rows(self, node: dict, analysis, tree: exp.Expression) -> bool:  # noqa: ANN001
        """`lag(block_hash) over (order by block_timestamp) as prior_hash ... where prior_hash <> prev_hash`: the test
        returns the rows that do not name the row before them. The table is a log: its rows come in order, and the
        one field holds what the other held in the row before."""
        lagged = {}  # alias -> the column LAG reads
        for alias in tree.find_all(exp.Alias):
            inner = alias.this
            while isinstance(inner, (exp.Window, exp.IgnoreNulls, exp.RespectNulls, exp.Paren)):
                inner = inner.this
            if isinstance(inner, exp.Lag) and isinstance(inner.this, exp.Column):
                lagged[alias.alias.upper()] = inner.this.name
        if not lagged:
            return False
        owners = []
        for tb in tree.find_all(exp.Table):
            fq = ".".join(part.upper() for part in (tb.catalog, tb.db, tb.name) if part)
            uid = (self.by_rel.get(fq) or self.relation_owner.get(fq)) if tb.db else None
            if uid and uid not in owners:
                owners.append(uid)
        for test in tree.find_all(exp.NEQ):
            sides = [test.this, test.expression]
            if not all(isinstance(side, exp.Column) for side in sides):
                continue
            prior = next((side for side in sides if side.name.upper() in lagged), None)
            other = next((side for side in sides if side is not prior), None)
            if prior is None or other is None or len(owners) != 1:
                continue
            was, now = analysis.place(owners[0], lagged[prior.name.upper()]), analysis.place(owners[0], other.name)
            if not was or not now or was[:2] != now[:2] or was == now or was[0] not in self.tables or bool(was[2]) != bool(now[2]):
                continue
            table = self.tables[was[0]]
            column = table.get("columns", {}).get(was[1]) or {}
            holder, of, key = (column.get("fields"), was[2], now[2]) if was[2] else (table.get("columns"), was[1], now[1])
            if not holder or of not in holder or key not in holder or holder[key] == {"gen": "previous", "of": of}:
                continue
            holder[key] = {"gen": "previous", "of": of}
            table["log"] = True
            self.retyped.add(was[0])
            self.dirty = True
            self.learned.append(f"{was[0]}: test {node['name']} wants every row to name the one before it; generated as a log, "
                                f"in order, with {key} holding the {of} of the row before.")
            return True
        return False

    def learn_from_singular(self, node: dict, analysis, compiled: str | None) -> bool:  # noqa: ANN001
        """A failing test the project wrote out as a query returns the rows that break a rule. Two rules are
        read off the query: `group by subscription_id having count(*) > 2` (no more than two rows for one
        parent) and `where start_at > end_at` (one time never after the other)."""
        if node.get("test_metadata") or not compiled:
            return False
        try:
            tree = sqlglot.parse_one(compiled, read="snowflake")
        except Exception:  # noqa: BLE001
            return False
        select = tree if isinstance(tree, exp.Select) else tree.find(exp.Select)
        if select is None:
            return False
        relations = {}
        for tb in select.find_all(exp.Table):
            if tb.find_ancestor(exp.Select) is select and tb.db:
                fq = ".".join(part.upper() for part in (tb.catalog, tb.db, tb.name) if part)
                relations[tb.alias_or_name.upper()] = self.by_rel.get(fq) or self.relation_owner.get(fq)

        def spot(column: exp.Expression):  # noqa: ANN202
            if not isinstance(column, exp.Column):
                return None
            owners = [relations.get(column.table.upper())] if column.table else list(relations.values())
            found = [s for s in (analysis.place(uid, column.name) for uid in owners if uid) if s]
            return found[0] if len(found) == 1 and found[0][0] in self.tables else None

        def held(place):  # noqa: ANN001, ANN202
            gen = self.tables[place[0]].get("columns", {}).get(place[1])
            if gen is None or not place[2]:
                return gen
            return (gen.get("fields") or {}).get(place[2]) if gen.get("gen") == "object" else None

        if self.chain_of_rows(node, analysis, tree):
            return True
        having, group = select.args.get("having"), select.args.get("group")
        if having is not None and group is not None and isinstance(having.this, exp.GT) and isinstance(having.this.this, exp.Count) \
                and isinstance(having.this.expression, exp.Literal) and having.this.expression.name == "1" and len(relations) == 1:
            # `select day, kind from m group by 1, 2 having count(*) > 1`: the rows returned are the repeats
            keys = [select.expressions[int(e.name) - 1].unalias() if isinstance(e, exp.Literal) and e.is_int
                    and 0 < int(e.name) <= len(select.expressions) else e for e in group.expressions]
            if all(isinstance(k, exp.Column) for k in keys) and next(iter(relations.values())):
                return self.together(next(iter(relations.values())), [k.name.upper() for k in keys], analysis, node["name"])
        if having is not None and group is not None and len(group.expressions) == 1:
            test = having.this
            place = spot(group.expressions[0])
            gen = held(place) if place else None
            if isinstance(test, (exp.GT, exp.GTE)) and isinstance(test.this, exp.Count) and isinstance(test.expression, exp.Literal) \
                    and test.expression.is_int and gen is not None and gen.get("gen") == "fk":
                most = int(test.expression.name) - (1 if isinstance(test, exp.GTE) else 0)
                if most >= 1 and gen.get("per_parent") != most:
                    gen["per_parent"] = most
                    self.retyped.add(place[0])
                    self.dirty = True
                    self.learned.append(f"{place[0]}.{place[1]}: test {node['name']} allows at most {most} row(s) for one parent; generated so.")
                    return True
        where = select.args.get("where")
        test = where.this if where is not None else None
        if isinstance(test, (exp.GT, exp.GTE, exp.LT, exp.LTE)) and having is None:
            # the rows returned break the rule: `where start_at > end_at` says the start is never after the end
            first, second = (test.this, test.expression) if isinstance(test, (exp.GT, exp.GTE)) else (test.expression, test.this)
            early, late = spot(first), spot(second)
            before, after = (held(early) if early else None), (held(late) if late else None)
            if before and after and early[0] == late[0] and before.get("gen") == after.get("gen") == "time_offset" and not after.get("unique"):
                top = max(before["seconds"])
                if min(after["seconds"]) <= top:
                    after.update(p=[0, 0.5, 1], seconds=[top + 86400, top + 30 * 86400, top + 365 * 86400])
                    self.retyped.add(late[0])
                    self.dirty = True
                    self.learned.append(f"{late[0]}.{late[1]}: test {node['name']} says it is never before {early[1]}; generated after it.")
                    return True
        return self.try_succession(node)

    def try_succession(self, node: dict) -> bool:
        """A test that compares what two models hold (the raw events of one system with a blend of two) and that
        no rule read off its SQL explains. Projects blend a system with the one that replaced it, and state that
        nothing is lost: true when one stops where the other starts, false when both run side by side with
        unrelated numbers. That is tried, in both orders: the tables behind only one of the models in use for the
        first half of the history, the others from then on. What does not make the test pass is taken back."""
        trials = self.__dict__.setdefault("trials", {})
        name = node["name"]
        trial = trials.get(name)
        if trial and trial.get("applied"):
            self._end_trial(name, trial, "the test still fails")
        if trial is None:
            trial = trials[name] = {"left": [], "applied": None}
            timed = lambda t: any(d.get("gen") in ("event_time", "time_offset", "loaded_at")  # noqa: E731
                                  for d in (self.tables[t].get("columns") or {}).values())
            refs = [d for d in (node.get("depends_on") or {}).get("nodes") or [] if d.startswith(("model.", "snapshot."))]
            behind = [{t for t in self.sources_of(ref) if timed(t)} for ref in refs]
            every = set().union(*behind) if behind else set()
            narrow = sorted((b for b in behind if b and b < every), key=lambda b: (len(b), sorted(b)))
            free = all(not self.tables[t].get("from_day") and self.tables[t].get("until_day") is None
                       and not self.tables[t].get("grain") for t in every)
            if narrow and len(every) <= 8 and free:
                one, other = sorted(narrow[0]), sorted(every - narrow[0])
                trial["left"] = [(one, other), (other, one)]
        if not trial["left"]:
            return False
        early, late = trial["left"].pop(0)
        spec = self.__dict__.get("spec") or {}
        days = int(spec.get("history") or 60)
        half = max(2, days // 2)
        try:
            # one system takes over from another when a month begins, more often than not: what the project counts
            # by calendar month then sees one system in each month. The month that begins nearest the middle
            begun = date.fromisoformat(str(spec.get("start")))
            firsts = [d for d in range(2, days - 1) if (begun + timedelta(days=d)).day == 1]
            half = min(firsts, key=lambda d: (abs(d - half), d)) if firsts else half
        except (TypeError, ValueError):
            pass
        for table in early:
            self.tables[table]["until_day"] = half
        for table in late:
            self.tables[table]["from_day"] = half
        trial.update(applied=(early, late), failing=set(self.__dict__.get("failing_now") or ()), round=self.__dict__.get("n_round") or 0)
        self.retyped.update([*early, *late])
        self.dirty = True
        self.learned.append(f"test {name}: compares models built from {', '.join(early)} and from {', '.join(late)}; trying the "
                            f"first in use until day {half} of the history and the second from then on (`until_day`, `from_day`).")
        return True

    def _end_trial(self, name: str, trial: dict, why: str) -> None:
        early, late = trial["applied"]
        for table in early:
            self.tables[table].pop("until_day", None)
        for table in late:
            self.tables[table].pop("from_day", None)
        trial["applied"] = None
        self.retyped.update([*early, *late])
        self.dirty = True
        self.learned.append(f"test {name}: {why}; {', '.join(early)} and {', '.join(late)} cover the whole history again.")

    def trial_blamed(self, name: str) -> bool:
        """A test that passed until something was tried for another test, and fails in the round after: what was
        tried is taken back, and the test is looked at again once the data is what it was."""
        for other, trial in (self.__dict__.get("trials") or {}).items():
            if trial.get("applied") and other != name and name not in trial.get("failing", ()) \
                    and (self.__dict__.get("n_round") or 0) == (trial.get("round") or 0) + 1:
                self._end_trial(other, trial, f"test {name} fails with it")
                trial["left"] = []
                return True
        return False

    _ROW_RULES = ("null_unless", "empty_unless", "length", "spares")

    def learn_from_test(self, node: dict, analysis) -> bool:  # noqa: ANN001
        """A failing generic test states a fact about the data the spec did not know. What a lesson puts in a column's
        place keeps the rules the column had about its rows (when it has a value, how long an id is): those say
        nothing of how the value is made, and another test relies on them."""
        rules = {(name, col): {k: gen[k] for k in self._ROW_RULES if k in gen}
                 for name, table in self.tables.items() for col, gen in (table.get("columns") or {}).items()
                 if any(k in gen for k in self._ROW_RULES)}
        changed = self._learn_from_test(node, analysis)
        for (name, col), kept in rules.items() if changed else ():
            gen = (self.tables.get(name, {}).get("columns") or {}).get(col)
            if gen is not None:
                for key, value in kept.items():
                    if key == "empty_unless" and gen.get("gen") != "array":
                        continue
                    gen.setdefault(key, value)
        return changed

    def _learn_from_test(self, node: dict, analysis) -> bool:  # noqa: ANN001
        """A failing generic test states a fact about the data the spec did not know."""
        meta = node.get("test_metadata")
        tested = node.get("attached_node") or next(iter(reversed(node.get("depends_on", {}).get("nodes") or [])), None)
        if not meta or not tested:
            return False
        node = {**node, "attached_node": tested}  # a test under a source names no attached node
        kwargs = meta["kwargs"].get("arguments") or meta["kwargs"]
        if meta["name"] == "unique_combination_of_columns":
            return self.together(node["attached_node"], [str(c) for c in kwargs.get("combination_of_columns") or []], analysis, node["name"])
        column = node.get("column_name") or kwargs.get("column_name") or meta["kwargs"].get("column_name")
        here = analysis.place(node["attached_node"], column) if column and re.fullmatch(r"\w+", str(column)) else None
        if (not here or here[0] not in self.tables or here[1] not in self.tables[here[0]].get("columns", {})) \
                and meta["name"] == "not_null" and column and re.fullmatch(r"\w+", str(column)):
            # a column no one source column is behind (the branches of a UNION, a COALESCE): none of the source columns
            # it comes from is null
            changed = False
            for origin in dict.fromkeys(self.origins(node["attached_node"], str(column).upper(), strict=True)):
                for t in self.sources_of(node["attached_node"]):
                    held = (self.tables[t].get("columns") or {}).get(origin)
                    if held and held.get("null_rate"):
                        held.pop("null_rate")
                        self.retyped.add(t)
                        self.learned.append(f"{t}.{origin}: behind {column}, which a `not_null` test checks; never null now.")
                        changed = True
            self.dirty |= changed
            return changed
        if not here or here[0] not in self.tables or here[1] not in self.tables[here[0]].get("columns", {}):
            return False
        table, col, path = here
        columns = self.tables[table]["columns"]
        name = meta["name"]
        if path:
            # the column is a value inside a source's document: the fact is about that field
            fields = columns[col].get("fields") if columns[col].get("gen") == "object" else None
            field = (fields or {}).get(path)
            if field is None:
                return False
            if name == "unique":
                if field.get("gen") in ("hash_id", "link") or field.get("unique"):
                    return False
                kind = str(field.get("type") or "").upper()
                if field.get("gen") == "dist":
                    fields[path] = {**field, "unique": True}
                elif field.get("numeric") or kind.startswith(("BIGINT", "INT", "DECIMAL", "NUMERIC", "DOUBLE")) \
                        or (field.get("gen") == "fk" and self.tables.get(str(field.get("ref", "")).upper(), {}).get("columns") and any(
                            d.get("gen") == "sequence" for d in self.tables[str(field["ref"]).upper()]["columns"].values())):
                    fields[path] = {"gen": "dist", "type": "BIGINT", "p": [0, 1], "v": [1, 1000], "unique": True}  # read as a number
                else:
                    fields[path] = {"gen": "hash_id", "domain": f"{table}.{col}.{path}"}
            elif name == "not_null":
                if not field.get("null_rate") and not field.get("optional"):
                    return False
                field.pop("null_rate", None)
                field.pop("optional", None)
            elif name == "accepted_values":
                values = kwargs.get("values") or []
                if not values or field.get("gen") in ("hash_id", "link"):
                    return False
                fields[path] = {"gen": "categorical", "values": {v: round(1 / len(values), 4) for v in values}}
            elif name == "accepted_range":
                if not _within_range(field, kwargs.get("min_value"), kwargs.get("max_value")):
                    return False
            else:
                return False
            self.learned.append(f"{table}.{col}: field {path}: a `{name}` test failed; generated to pass it.")
            self.dirty = True
            self.retyped.add(table)
            return True
        gen = columns[col]
        if name in ("relationships", "relationships_where"):
            return self.learn_from_relationship(node, analysis, table, col, kwargs)
        if name == "unique":
            if gen["gen"] in ("sequence", "hash_id"):
                return False
            numeric = gen["gen"] == "dist" or str(gen.get("type", "")).upper().startswith(("BIGINT", "INT", "DECIMAL", "DOUBLE"))
            if gen["gen"] == "fk" and not gen.get("per_parent") and not gen.get("first"):
                # a reference nobody shares (one invoice line per charge): each row takes the next parent in turn; it
                # still is a reference, and the join it feeds still meets
                columns[col] = {**gen, "per_parent": 1}
                self.learned.append(f"{table}.{col}: a `unique` test failed; each row refers to a parent of its own now.")
                self.retyped.add(table)
                self.dirty = True
                return True
            if gen["gen"] in ("time_offset", "event_time", "updated_at"):
                if gen.get("unique"):
                    return False
                # a date nobody shares (a sheet with one row per month): stays a date, one day per row
                columns[col] = {"p": [0, 0.5, 1], "seconds": [0, 86400, 604800], **gen, "gen": "time_offset", "unique": True}
            elif not any(d["gen"] in ("sequence", "hash_id") for d in columns.values()):
                columns[col] = {"gen": "sequence" if numeric else "hash_id"}  # the table had no key: this is it
            elif numeric:
                if gen.get("unique"):
                    return False
                columns[col] = {"gen": "dist", "type": gen.get("type", "BIGINT"), "p": [0, 1], "v": [1, 1000], "unique": True}
            else:
                fresh = {"gen": "template", "template": f"{col.lower()}_{{hex}}"}  # one value per row
                held = [v for v in (gen.get("values") or ()) if isinstance(v, str)] if gen["gen"] in ("categorical", "row_of") else []
                if held:
                    # the values it shares with a seed or another table (what a join meets on): each once, in the first rows
                    fresh["named"] = list(dict.fromkeys(held))[:500]
                # in a table of readings, what no two rows of a model share is said of the thing the readings are
                # about (a server's installation id), not of each reading: one per thing
                about = next((c for c, d in columns.items() if d.get("gen") in ("sequence", "hash_id") and d.get("of")), None)
                if about and about != col:
                    fresh["follows"] = about
                    if gen.get("gen") == "template" and gen.get("named"):
                        fresh["named"] = list(gen["named"])
                if gen == fresh or (gen.get("gen") == "template" and gen.get("named") and gen.get("follows") == fresh.get("follows")):
                    return False
                columns[col] = fresh
            self.learned.append(f"{table}.{col}: a `unique` test failed, now generated without repeats.")
        elif name == "not_null":
            if not gen.get("null_rate"):
                return False
            gen.pop("null_rate")
            self.learned.append(f"{table}.{col}: a `not_null` test failed, no longer generated with NULLs.")
        elif name == "accepted_values":
            values = kwargs.get("values") or []
            if not values or gen["gen"] in ("sequence", "hash_id", "fk"):
                return False
            columns[col] = {"gen": "categorical", "values": {v: round(1 / len(values), 4) for v in values}}
            self.learned.append(f"{table}.{col}: an `accepted_values` test failed, now drawn from its values.")
        elif name == "accepted_range":
            if not _within_range(gen, kwargs.get("min_value"), kwargs.get("max_value")):
                return False
            self.learned.append(f"{table}.{col}: an `accepted_range` test failed, now generated within its range.")
        else:
            return False
        self.dirty = True
        self.retyped.add(table)
        return True
