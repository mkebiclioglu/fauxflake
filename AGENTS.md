# fauxflake: notes for agents working on this repository

fauxflake runs a dbt-on-Snowflake project with no Snowflake: dbt talks to a Snowflake endpoint on 127.0.0.1 (fakesnow's
server, patched), statements are translated to DuckDB with Snowflake's answers, and source tables are generated from a
spec (`fauxflake.yml`) that `fauxflake init` writes by reading the project. User documentation: `docs/` (published at
https://mkebiclioglu.github.io/fauxflake/). This file is about changing fauxflake itself.

## Commands

```sh
uv sync                                   # dev environment (dbt 2.0, pytest, pytest-xdist, jsonschema)
uv run pytest                             # all tests, four workers, about a minute and a half
uv run pytest -m "not slow"               # without the tests that build whole dbt projects
uv run pytest -n 0 tests/test_x.py -k y   # one test, in this process (for a debugger, or print output)
uv run fauxflake conformance              # replay the answers recorded on Snowflake (also a test)
uvx --with mkdocs-material==9.8.2 mkdocs build --strict     # the site; `serve` to look at it
uv run python scripts/build_demo.py && node scripts/demo_smoke.mjs <dir with node_modules/pyodide>   # the browser demo
```

dbt 2.0 (PyPI `dbt`) is what fauxflake installs. dbt-core 1.x with dbt-snowflake also works, but the two cannot share an
environment (both own the `dbt` package): CI's `dbt-core` job swaps them (`.github/workflows/ci.yml`). `dbt.engine()`
says which is installed; code that calls dbt goes through `dbt.run_dbt` and `DbtProject`, never `dbtRunner` directly.

## Where things live

| | |
| --- | --- |
| `src/fauxflake/emulator.py` | the endpoint, `serve()` and `engine()` (no HTTP), and the per-statement pipeline (`_transform_once`) |
| `src/fauxflake/semantics.py` | where DuckDB's answer differs from Snowflake's: node rewrites, macros (`MACROS`), and `finish`, the last pass on the DuckDB side |
| `src/fauxflake/zoned.py` | TIMESTAMP_TZ and TIMESTAMP_LTZ (a struct of instant and offset) |
| `src/fauxflake/objects.py`, `account.py`, `scripting.py` | statements about objects; the account (`SHOW`, parameters, time zone); procedure bodies |
| `src/fauxflake/generate.py`, `spec.py`, `specfile.py` | the generator, the spec as data, and the spec's files on disk (one file, or a `fauxflake/` folder) |
| `src/fauxflake/init.py` | what `init` reads from compiled SQL (`scan_model`, `build_spec`) |
| `src/fauxflake/fit.py` | what `init` and `fit` learn by running the project (`Fitter`): model passes, then build rounds |
| `src/fauxflake/cli.py` | every command |
| `conformance/cases.yml`, `golden.json` | queries and the answers Snowflake gave them; a test replays each |
| `docs/` | the site; `docs/demo/` the browser demo (Pyodide), `docs/schema/` the spec's JSON Schema |
| `tests/projects/`, `examples/` | small dbt projects the tests build (each pytest worker builds its own copy: `tests/conftest.py`) |

## How changes are made here

- **A difference from Snowflake** is fixed in `semantics.py` (or `zoned.py`, `objects.py`) and pinned by a case in
  `conformance/cases.yml` whose answer was recorded on real Snowflake (`fauxflake conformance --connection <name>`
  records them all; record only the new ones when you can). Never write an expected answer by hand: if you cannot run
  Snowflake, say so and leave the case for someone who can.
- **Something `init` or `fit` gets wrong** is fixed in `init.py` (what the SQL says) or `fit.py` (what a run teaches),
  with a test in `tests/test_init.py`, `test_fit.py` or `test_fit_lessons.py`. Tests build a manifest by hand
  (`build_spec(manifest, "A")`) or run a fixture project; they never name real companies' tables, and use made-up names.
- **Tests are sentences**: `test_a_snapshot_key_written_beside_the_star_is_not_the_sources`. Comments say why, in
  plain words, often in parentheses; there is no emoji anywhere (code, docs, commits).
- **Nothing is listed as an expected failure to make a test pass.** The one `xfail` (`HLL_ACCUMULATE`'s bytes come from
  Snowflake's unpublished hash) is documented under Limits.
- Commits: a short title, one or two sentences of why.

## Traps

- **A DuckDB macro must read each argument once.** DuckDB expands an argument at every mention while binding; macros
  that repeat theirs and nest grow exponentially (a past out-of-memory on large projects). Use a lambda over a one-element
  list, or a helper macro, to name a value once. `tests/test_init.py` and `test_types.py` check some of this.
- **Names clash quietly**: a macro parameter named `at` or `bit` breaks DuckDB 1.5 (the browser demo); a module-level
  function named like a local variable in `init.py`'s long functions is shadowed (`test_no_helper_of_the_reading_shares_its_name_with_a_variable`).
- **`init.py` and `fit.py` are long and stateful.** Read the function you change and its callers; the comments carry
  the reasons. `Fitter.scope` (`fit --select`) limits passes, generation and build rounds.
- **sqlglot writes some Snowflake formats as DuckDB's `%n`**, which is broken followed by more text: `semantics.finish`
  writes fractions of a second itself. Timestamps are held in microseconds (nanoseconds only from `DATEADD(nanosecond)`).
- **The browser demo** runs on Pyodide's DuckDB (1.5) with no threads and a stand-in Snowflake connector
  (`docs/demo/shims`). A change to the emulator's startup or imports can break it: `node scripts/demo_smoke.mjs`.
- **Two fauxflake commands on one project at once** each get their own dbt profile (`.fauxflake/emulator/<port>/`) but
  share `target/emulator`.

## Releasing

Version in `pyproject.toml`, `src/fauxflake/__init__.py` and `uv.lock` (`uv lock`); the `@vX.Y.Z` pins in `README.md`,
`docs/ci.md` and `examples/jaffle-shop/.github/workflows/*.yml`; then a tag and a GitHub release with notes. CI
(`ci.yml`: dbt 2.0, dbt-core, jaffle-shop) and `pages.yml` (site and demo) must be green first.
