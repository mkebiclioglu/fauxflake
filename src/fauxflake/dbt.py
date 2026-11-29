"""Run dbt in-process against the emulator, with a generated profile.

The dbt project is used untouched: fauxflake writes its own profiles.yml that
points the project's profile at the local endpoint. dbt 2.0 (the `dbt` package, an
engine of its own that reaches Snowflake through its ADBC driver) and dbt-core 1.x
with `dbt-snowflake` both run it. dbt-core runs in this process; dbt 2.0 in one of its
own for each command, since it keeps the packages of the first project it reads for as
long as the process lives.
"""

from __future__ import annotations

import json
import os
import re
from pathlib import Path

import yaml


def engine() -> int:
    """The major version of the dbt that runs the project: 2 for dbt 2.0, 1 for dbt-core."""
    try:
        import dbt._core  # noqa: F401

        return 2
    except ImportError:
        return 1


def _for_engine(cmd: list[str]) -> list[str]:
    """dbt-core's flags as the installed dbt spells them. dbt 2.0's levels below the default hide its errors too,
    which fauxflake reads (the variable a parse is missing): a silent command is a quiet one there, and what it says
    is not shown (see run_dbt). It also keeps a state of what it built, to reuse a node whose inputs it thinks
    unchanged: generated data changes under it (the clock moves, a scenario replaces a day), so every node is
    built again."""
    if engine() != 2:
        return cmd
    out, skip = [], False
    for i, a in enumerate(cmd):
        if skip:
            skip = False
        elif a == "--log-level" and i + 1 < len(cmd) and cmd[i + 1] == "none":
            skip = True
            if "--quiet" not in cmd:
                out.append("--quiet")
        else:
            out.append(a)
    command = next((a for a in out if not a.startswith("-") and a not in ("error", "warn", "info", "debug")), "")
    if command in ("build", "run", "test", "seed", "snapshot") and "--state-mode" not in out:
        out += ["--state-mode", "noop"]
    return out


class Outcome:
    """What one dbt command came to, whichever dbt ran it: whether it succeeded, its error, and its result rows
    (`unique_id`, `status`, `message`, `compiled_code`)."""

    def __init__(self, success: bool, error: str = "", rows: list[dict] | None = None) -> None:
        self.success, self.error, self.rows = success, error, rows or []


def run_dbt(cmd: list[str], echo: bool = True) -> Outcome:
    """Run one dbt command. dbt 2.0's output is shown as it comes unless `echo` is off; its errors are the lines
    it marks `[error]`."""
    cmd = _for_engine(cmd)
    if engine() == 1:
        from dbt.cli.main import dbtRunner

        result = dbtRunner().invoke(cmd)
        rows = []
        for r in getattr(result.result, "results", None) or []:
            node = getattr(r, "node", None)
            if node is not None:
                rows.append({"unique_id": node.unique_id, "status": str(r.status), "message": r.message,
                             "compiled_code": getattr(node, "compiled_code", None)})
        return Outcome(bool(result.success), str(result.exception) if result.exception else "", rows)
    import shutil
    import subprocess
    import sys
    import time

    at = cmd.index("--target-path") + 1 if "--target-path" in cmd else None
    target = Path(cmd[at]) if at else None
    if target is not None and not target.is_absolute() and "--project-dir" in cmd:
        target = Path(cmd[cmd.index("--project-dir") + 1]) / target
    for kept in ("warehouse", "compile"):
        # dbt 2.0 keeps the columns it found in the warehouse from one run to the next, as Snowflake's tables
        # keep theirs; here the data is generated again, columns and all, so what it found last time is stale
        shutil.rmtree(target / "private" / "metadata" / kept, ignore_errors=True) if target is not None else None
    started = time.time()
    proc = subprocess.Popen([sys.executable, "-c", "from dbt.cli.main import cli; cli()", *cmd], stdout=subprocess.PIPE,
                            stderr=subprocess.STDOUT, text=True, errors="replace", env=os.environ.copy())
    errors, said = [], []
    for line in proc.stdout:
        said.append(line)
        if echo:
            sys.stdout.write(line)
            sys.stdout.flush()
        if line.lstrip().startswith("[error]") or line.startswith("error:"):
            errors.append(line.strip())
    proc.wait()
    rows = []
    path = target / "run_results.json" if target is not None else None
    if path is not None and path.exists() and path.stat().st_mtime >= started - 1:  # (written by this command)
        rows = [{k: r.get(k) for k in ("unique_id", "status", "message", "compiled_code")}
                for r in json.loads(path.read_text()).get("results", [])]
    error = "\n".join(errors) or ("" if proc.returncode in (0, 2) else "".join(said[-20:]).strip())
    return Outcome(proc.returncode in (0, 2) and not errors, error, rows)


def emulator_output(port: int, database: str, threads: int = 4) -> dict:
    threads = int(os.environ.get("FAUXFLAKE_THREADS") or threads)
    return {
        "type": "snowflake", "account": "fauxflake", "user": "ci", "password": "ci",
        "host": "127.0.0.1", "port": port, "protocol": "http",
        "database": database.upper(), "schema": "{{ env_var('FAUXFLAKE_SCHEMA', 'CI') }}",
        "warehouse": "LOCAL", "threads": threads,
    }


def snowflake_output(connection_name: str, database: str, threads: int = 4) -> dict:
    """A dbt target for a real account, from ~/.snowflake/connections.toml (key-pair auth)."""
    import tomllib

    conn = tomllib.loads((Path.home() / ".snowflake" / "connections.toml").read_text())[connection_name]
    out = {
        "type": "snowflake", "account": conn["account"], "user": conn["user"],
        "database": database.upper(), "schema": "{{ env_var('FAUXFLAKE_SCHEMA', 'CI') }}",
        "threads": threads,
    }
    for src, dst in (("role", "role"), ("warehouse", "warehouse"), ("private_key_file", "private_key_path")):
        if conn.get(src):
            out[dst] = conn[src]
    return out


def _tolerate_exposures() -> None:
    """When an on-run-start hook fails, dbt marks every node as skipped and reads `node.schema` on
    each, which exposures do not have: the run dies with an AttributeError that hides the hook's
    error. Give exposures an empty schema so dbt reports what actually failed."""
    try:
        from dbt.contracts.graph.nodes import Exposure
    except ImportError:
        return
    if not hasattr(Exposure, "schema"):
        Exposure.schema = ""


def _close_connections() -> None:
    """dbt keeps a session open for the next command. Its temporary tables go when it ends, and the
    emulator it talks to may be gone by the time dbt closes it on its own: end it now."""
    try:
        from dbt.adapters.factory import cleanup_connections

        cleanup_connections()
    except Exception:  # noqa: BLE001, S110 - nothing was open
        pass


def selectors_in(args) -> list[str] | None:  # noqa: ANN001
    """The selectors of a dbt command's arguments (`-s a+ b`, `--select`, `-m`), or None: no selection, or a named
    `--selector` (resolved only by dbt itself)."""
    args = list(args or [])
    if "--selector" in args:
        return None
    chosen, taking = [], False
    for a in args:
        if a in ("-s", "--select", "-m", "--models"):
            taking = True
        elif a.startswith("-"):
            taking = False
        elif taking:
            chosen.append(a)
    return chosen or None


class DbtProject:
    def __init__(self, project_dir: str | Path, output: dict, name: str = "emulator"):
        self.dir = Path(project_dir).resolve()
        self.last_error = ""
        self._local = output.get("host") == "127.0.0.1"
        self._databases_ready = False
        project = yaml.safe_load((self.dir / "dbt_project.yml").read_text())
        # a profile for each emulator: two fauxflake commands on one project at once (`dev` beside `build`) would
        # otherwise point each other's dbt at the other's port, where it waits for good
        self.profiles_dir = self.dir / ".fauxflake" / name / str(output.get("port") or output.get("account") or "default")
        self.profiles_dir.mkdir(parents=True, exist_ok=True)
        import time

        for old in self.profiles_dir.parent.iterdir():  # (what runs a day ago left)
            try:
                if old != self.profiles_dir and old.is_dir() and time.time() - old.stat().st_mtime > 86400:
                    for f in old.iterdir():
                        f.unlink()
                    old.rmdir()
            except OSError:
                pass
        self.target_path = self.dir / "target" / name
        # projects that branch on `target.name` can pick the name: `dbt: {target: ci}` in the spec
        self.target = os.environ.get("FAUXFLAKE_TARGET") or "fauxflake"
        profile = {project["profile"]: {"target": self.target, "outputs": {self.target: output}}}
        (self.profiles_dir / "profiles.yml").write_text(yaml.safe_dump(profile, sort_keys=False))
        (self.dir / ".fauxflake" / ".gitignore").write_text("*\n")
        self._default_selector = False
        for name in ("selectors.yml", "selectors.yaml"):
            if (self.dir / name).exists():
                try:
                    selectors = (yaml.safe_load((self.dir / name).read_text()) or {}).get("selectors") or []
                    self._default_selector = any(str(sel.get("default", "")).strip().lower() not in ("", "false", "none") for sel in selectors)
                except yaml.YAMLError:
                    pass
        declared = any((self.dir / f).exists() for f in ("packages.yml", "dependencies.yml"))
        if declared and not (self.dir / "dbt_packages").exists():
            self.deps()  # so a fresh checkout works without a separate step

    def deps(self) -> bool:
        return run_dbt(["--quiet", "--no-version-check", "deps", "--project-dir", str(self.dir)], echo=False).success

    def _create_databases(self) -> None:
        """On Snowflake the databases a project writes to already exist. Create them here."""
        from . import emulator

        self._databases_ready = True
        flags = ["--project-dir", str(self.dir), "--profiles-dir", str(self.profiles_dir),
                 "--target", self.target, "--target-path", str(self.target_path)]
        if emulator.CURRENT is None or not run_dbt(["--quiet", "--no-version-check", "parse", *flags], echo=False).success:
            return
        manifest = json.loads((self.target_path / "manifest.json").read_text())
        for node in [*manifest["nodes"].values(), *manifest["sources"].values()]:
            names = [str(node.get(k) or "").strip('"') for k in ("database", "schema")]
            if all(re.fullmatch(r"[\w$]+", n) for n in names):  # skips names dbt has not rendered yet
                emulator.CURRENT.ensure_database(*names)

    def build_prior(self, existing, schema: str = "CI", within: set[str] | None = None) -> int:  # noqa: ANN001
        """Relations the project reads by a written-out name (not through ref()) and builds itself hold,
        in production, what the last run left. dbt sees no dependency there, so on an empty warehouse
        the reader can run first and find nothing. They are built once before the real build, with all
        they need: the build then starts from the state a warehouse that has run before is in.
        Returns how many relations that was."""
        existing = {str(name).replace('"', "").upper() for name in existing or ()}
        if not existing or not self._local:
            return 0
        if not self._databases_ready:
            self._create_databases()
        path = self.target_path / "manifest.json"
        if not path.exists():
            return 0
        nodes = json.loads(path.read_text())["nodes"]
        owners = sorted(n["name"] for uid, n in nodes.items() if n.get("resource_type") in ("model", "snapshot")
                        and str(n.get("relation_name") or "").replace('"', "").upper() in existing
                        and (within is None or uid in within))  # (`fit --select`: only those it builds)
        if owners:
            self.invoke(["build", "--select", *[f"+{name}" for name in owners], "--exclude-resource-type", "test", "unit_test"],
                        schema=schema, silent=True)
        return len(owners)

    def invoke(self, args: list[str], schema: str = "CI", quiet: bool = False, silent: bool = False) -> bool:
        os.environ["FAUXFLAKE_SCHEMA"] = schema
        if self._local and not self._databases_ready and args and args[0] in ("build", "run", "seed", "snapshot", "test", "compile", "show"):
            self._create_databases()  # (dbt 2.0 runs `on-run-start` when it compiles too)
        os.environ.setdefault("DBT_SEND_ANONYMOUS_USAGE_STATS", "false")
        args = list(args)
        if args and args[0] == "build":
            for first in filter(None, os.environ.get("FAUXFLAKE_FIRST", "").splitlines()):
                self.invoke(first.split(), schema=schema, quiet=quiet, silent=silent)  # (dbt.first in the spec)
        if args and args[0] in ("build", "run", "test") and self._default_selector \
                and not any(a in ("-s", "--select", "--selector", "-m", "--models") for a in args):
            # the project's default selector assumes a warehouse that already holds part of the project
            # (views built by another job, say). This one starts empty: build everything.
            args += ["--select", "fqn:*"]
        expected = os.environ.get("FAUXFLAKE_EXPECTED_FAILURES", "").split()
        if expected and args and args[0] in ("build", "test"):
            # tests known to fail on generated data (dbt.expected_failures in the spec) are left out by name
            at = args.index("--exclude") + 1 if "--exclude" in args else None
            args = args[:at] + expected + args[at:] if at else [*args, "--exclude", *expected]
        # the project may pin another dbt version than the one fauxflake ships: its SQL is what is under test
        cmd = ["--no-version-check"] + (["--log-level", "none"] if silent else ["--quiet"] if quiet else []) + args + [
            "--project-dir", str(self.dir), "--profiles-dir", str(self.profiles_dir), "--target", self.target,
            "--target-path", str(self.target_path),
        ]
        _tolerate_exposures()
        restore = None
        if os.environ.get("FAUXFLAKE_TESTS_DO_NOT_BLOCK") and args and args[0] == "build" and engine() == 2:
            return self._build_then_test(cmd)
        if os.environ.get("FAUXFLAKE_TESTS_DO_NOT_BLOCK") and args and args[0] == "build":
            # while a spec is being fitted: a failing test does not keep dbt from building what comes after it, so
            # one round shows every test that fails instead of the first of each chain
            from dbt.task.build import BuildTask

            marked = BuildTask._mark_dependent_errors

            def mark(task, node_id, result, cause):  # noqa: ANN001, ANN202
                if not str(node_id).startswith(("test.", "unit_test.")):
                    marked(task, node_id, result, cause)

            BuildTask._mark_dependent_errors = mark
            restore = lambda: setattr(BuildTask, "_mark_dependent_errors", marked)  # noqa: E731
        try:
            result = run_dbt(cmd, echo=not silent)
        finally:
            if restore:
                restore()
        _close_connections()
        self.last_error = result.error
        return result.success

    def _build_then_test(self, cmd: list[str]) -> bool:
        """`dbt build` where a failing test keeps nothing after it from building, on dbt 2.0 (dbt-core's build is
        patched for it instead): everything but the tests, then the tests, one run_results.json for both."""
        at = cmd.index("build")
        echo = "none" not in cmd
        first = run_dbt([*cmd[:at + 1], "--exclude-resource-type", "test", "unit_test", *cmd[at + 1:]], echo=echo)
        path = self.target_path / "run_results.json"
        built = json.loads(path.read_text()) if path.exists() else {"results": []}
        # (what only building takes, `--full-refresh`, `test` refuses)
        tested = run_dbt([*cmd[:at], "test", *[a for a in cmd[at + 1:] if a not in ("--full-refresh", "-f")]], echo=echo)
        if path.exists():
            merged = json.loads(path.read_text())
            merged["results"] = [*built.get("results", []), *merged.get("results", [])]
            path.write_text(json.dumps(merged))
        self.last_error = "\n".join(r.error for r in (first, tested) if r.error)
        return first.success and tested.success

    def compile(self, only: list[str] | None = None) -> dict:
        """Compile every model that compiles and return the manifest with their SQL. A model whose
        Jinja needs relations that do not exist yet fails alone instead of stopping the rest. `only`: these models and
        snapshots, by name, and no others (`fit --select` on a large project)."""
        os.environ["FAUXFLAKE_SCHEMA"] = "CI"
        os.environ.setdefault("DBT_SEND_ANONYMOUS_USAGE_STATS", "false")
        if self._local and not self._databases_ready and engine() == 2:
            self._create_databases()  # (dbt 2.0 runs `on-run-start` when it compiles: `create schema if not exists prep.x`)
        restore = None
        if engine() == 1:
            from dbt.task.compile import CompileTask

            saved = CompileTask.raise_on_first_error, CompileTask._mark_dependent_errors
            CompileTask.raise_on_first_error = lambda self: False
            CompileTask._mark_dependent_errors = lambda self, *a, **k: None  # compiling needs no upstream
            restore = lambda: setattr(CompileTask, "raise_on_first_error", saved[0]) or setattr(  # noqa: E731
                CompileTask, "_mark_dependent_errors", saved[1])
        try:
            result = run_dbt([
                "--no-version-check", "--log-level", "none", "compile", "--select",
                *(only or ["resource_type:model", "resource_type:snapshot"]),
                "--project-dir", str(self.dir), "--profiles-dir", str(self.profiles_dir), "--target", self.target,
                "--target-path", str(self.target_path)], echo=False)
        finally:
            if restore:
                restore()
            _close_connections()
        self.last_error = result.error
        manifest = json.loads((self.target_path / "manifest.json").read_text())
        for r in result.rows:
            code, node = r.get("compiled_code"), manifest["nodes"].get(r["unique_id"])
            if node is None:
                continue
            if code:
                node["compiled_code"] = code
            if str(r.get("status")) in ("error", "RunStatus.Error") or not code:
                node["compile_error"] = str(r.get("message") or "")
                node["compiled_code"] = None
        return manifest

    def select(self, selectors: list[str]) -> set[str]:
        """The unique ids of the models, snapshots and seeds dbt's own `--select` picks."""
        cmd = ["--no-version-check", "--quiet", "ls", "--select", *selectors,
               "--resource-type", "model", "snapshot", "seed", "--output", "json", "--output-keys", "unique_id",
               "--project-dir", str(self.dir), "--profiles-dir", str(self.profiles_dir), "--target", self.target,
               "--target-path", str(self.target_path)]
        os.environ.setdefault("DBT_SEND_ANONYMOUS_USAGE_STATS", "false")
        if engine() == 1:
            from dbt.cli.main import dbtRunner

            result = dbtRunner().invoke(cmd)
            lines = [str(line) for line in (result.result or [])]
        else:
            import subprocess
            import sys

            proc = subprocess.run([sys.executable, "-c", "from dbt.cli.main import cli; cli()", *_for_engine(cmd)],
                                  capture_output=True, text=True, errors="replace", env=os.environ.copy(), check=False)
            lines = proc.stdout.splitlines()
        picked = set()
        for line in lines:
            line = line.strip()
            if line.startswith("{"):
                try:
                    picked.add(json.loads(line)["unique_id"])
                except (ValueError, KeyError):
                    pass
        return picked

    def models(self) -> list[dict]:
        manifest = json.loads((self.target_path / "manifest.json").read_text())
        return [n for n in manifest["nodes"].values()
                if n["resource_type"] == "model" and n["config"]["materialized"] != "ephemeral"]

    def snapshots(self) -> list[dict]:
        manifest = json.loads((self.target_path / "manifest.json").read_text())
        return [n for n in manifest["nodes"].values() if n["resource_type"] == "snapshot"]

    def incremental_models(self) -> list[dict]:
        return [
            n for n in self.models()
            if n["config"]["materialized"] == "incremental"
            and (n["config"].get("meta") or {}).get("fauxflake_drift", True)
        ]
