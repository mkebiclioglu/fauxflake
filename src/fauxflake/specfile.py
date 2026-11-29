"""The spec on disk: one `fauxflake.yml`, or that file and a `fauxflake/` folder beside it.

A project with many sources keeps their tables in the folder, a file to each dbt source (`fauxflake/stripe.yml`,
holding only `tables:`), in subfolders if you like. The top file holds the rest: seed, start, dbt, and any table not
kept in the folder. Every `.yml` file under the folder is read; `init`, `fit` and `profile` write each table back to
the file it came from, so tables can be moved between files by hand. (The folder is not under `models/`: dbt reads
every YAML file there as its own.)"""

from __future__ import annotations

import re
from pathlib import Path

import yaml

FOLDER = "fauxflake"
NESTED_HEADER = ("# yaml-language-server: $schema=https://mkebiclioglu.github.io/fauxflake/schema/fauxflake.schema.json\n"
                 "# Source tables for fauxflake. The rest of the spec is in fauxflake.yml, beside this folder.\n")


class _Dumper(yaml.SafeDumper):
    def ignore_aliases(self, data):  # noqa: ANN001, ANN201 - repeat shared lists instead of emitting &anchors
        return True


def dump(data: dict) -> str:
    return yaml.dump(data, Dumper=_Dumper, sort_keys=False, default_flow_style=None, width=110)


def folder(path: str | Path) -> Path:
    """The folder of spec files that goes with the top file at `path`."""
    return Path(path).resolve().parent / FOLDER


def nested(path: str | Path) -> list[Path]:
    """The other spec files that belong with the top one at `path`."""
    where = folder(path)
    return sorted(f for f in where.rglob("*.yml") if f.is_file()) if where.is_dir() else []


def header_of(text: str) -> str:
    return "".join(line + "\n" for line in text.splitlines() if line.startswith("#"))


class SpecFiles:
    """The spec as one dict, and which file each table lives in."""

    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)
        text = self.path.read_text()
        self.header = header_of(text)
        self.raw: dict = yaml.safe_load(text) or {}
        tables = self.raw.setdefault("tables", {}) or {}
        self.raw["tables"] = tables
        self.owners: dict[str, Path] = {}  # table -> the nested file it is in (absent: the top file)
        self.headers: dict[Path, str] = {}
        for file in nested(self.path):
            text = file.read_text()
            self.headers[file] = header_of(text)
            held = (yaml.safe_load(text) or {}).get("tables") or {}
            for name, table in held.items():
                if name in tables:
                    raise ValueError(f"{name} is in both {self._shown(self.owners.get(name))} and {self._shown(file)}")
                tables[name] = table
                self.owners[name] = file

    def _shown(self, file: Path | None) -> str:
        return str(file or self.path)

    @property
    def split(self) -> bool:
        return bool(self.owners) or bool(self.headers)

    def write(self, raw: dict | None = None, header: str | None = None, homes: dict[str, Path] | None = None) -> None:
        """Write `raw` (by default the dict read) back: each table to the file it came from. A table no file holds yet
        goes to its home in `homes` (the file of its dbt source, in the folder) when `homes` is given, else to the
        top file."""
        raw = self.raw if raw is None else raw
        tables = raw.get("tables") or {}
        if homes:
            for name in tables:
                if name not in self.owners and name in homes:
                    self.owners[name] = homes[name]
        by_file: dict[Path, dict] = {}
        for name, table in tables.items():
            file = self.owners.get(name)
            if file is not None:
                by_file.setdefault(file, {})[name] = table
        top = {k: v for k, v in raw.items() if k != "tables"}
        rest = {name: t for name, t in tables.items() if name not in self.owners}
        out: dict = {}
        for k, v in raw.items():  # (the keys in the order they were in)
            if k == "tables":
                if rest or not self.owners:
                    out["tables"] = rest
            else:
                out[k] = top[k]
        self.path.write_text((self.header if header is None else header) + dump(out))
        for file in {*self.headers, *by_file}:
            held = by_file.get(file)
            if not held and file not in self.headers:
                continue
            file.parent.mkdir(parents=True, exist_ok=True)
            file.write_text(self.headers.get(file, NESTED_HEADER) + dump({"tables": held or {}}))
            self.headers.setdefault(file, NESTED_HEADER)


def homes(manifest: dict, path: str | Path) -> dict[str, Path]:
    """Where each source table goes in a spec kept in a folder: the file of the dbt source that declares it."""
    where = folder(path)
    out = {}
    for node in (manifest.get("sources") or {}).values():
        fq = ".".join(str(node.get(k) or "").strip('"').upper() for k in ("database", "schema")) + "." + \
            str(node.get("identifier") or node["name"]).strip('"').upper()
        name = re.sub(r"[^\w.-]+", "_", str(node.get("source_name") or "sources")).strip("._") or "sources"
        out[fq] = where / f"{name}.yml"
    return out
