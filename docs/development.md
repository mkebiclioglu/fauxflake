---
title: Development
description: Working on fauxflake itself: tests, conformance cases, and testing changes in small steps.
---

# Development

```sh
git clone https://github.com/mkebiclioglu/fauxflake && cd fauxflake
uv sync
uv run pytest                     # everything, on four workers (about a minute and a half)
uv run pytest -m "not slow"       # without the tests that build a whole dbt project
uv run pytest -n 0 tests/test_fit.py -k select    # one test, in this process, for a debugger
```

Building a project kept in the repository (`examples/minimal`, `tests/projects/*`) writes into it, so each worker
builds its own copy (`tests/conftest.py` makes them, and lists the slow tests).

## Where things live

| | |
| --- | --- |
| `src/fauxflake/semantics.py` | where DuckDB's answer differs from Snowflake's: each fix, pinned by a case in `conformance/cases.yml` |
| `src/fauxflake/emulator.py` | the Snowflake endpoint and the statement pipeline |
| `src/fauxflake/objects.py`, `scripting.py` | statements about objects other than tables and views; procedure bodies |
| `src/fauxflake/generate.py`, `spec.py`, `specfile.py` | the generator, the spec, and the spec's files on disk |
| `src/fauxflake/init.py`, `fit.py` | what `init` reads from the SQL, and what it learns by running the project |
| `docs/` | this site (`uvx --with mkdocs-material mkdocs serve`); `docs/demo/` is the browser demo |

## Answers recorded on Snowflake

```sh
uv run fauxflake conformance                          # replay the recorded answers
uv run fauxflake conformance --connection <name>      # record them again from Snowflake
uv run python scripts/selftest.py <package>/integration_tests --snowflake <name>
```

A report of SQL that answers differently from Snowflake is most useful with the statement and Snowflake's answer: it
becomes a case in `conformance/cases.yml`.

## Testing a change on a large project, in small steps

A change to `init` or `fit` is proven on real projects, and a project of thousands of models takes an hour a build
round. Work on a part of it instead:

1. **Fit only what the change is about.** `fauxflake fit --select model_that_failed+` fits that model, what reads it
   and everything they read, generating only their sources: minutes instead of hours, on a laptop.
2. **Look at the data behind a failure.** `fauxflake build --keep -s model_that_failed`, then
   `fauxflake query --model model_that_failed` or `fauxflake why model_that_failed`.
3. **See what a spec makes without dbt.** `fauxflake sample TABLE` prints generated rows in a second.
4. **Cut the model out.** `fauxflake repro model_that_failed` writes its SQL and a warehouse of only the tables it
   reads; `fauxflake query --db-path repro/model_that_failed/warehouse -f repro/model_that_failed/model.sql` runs it
   in a second, which makes trying a fix to the emulator quick.
5. **Pin it with a small test.** The fixture projects under `tests/projects/` are a few models each; a case that
   reproduces the failure in a dozen lines of SQL there runs in seconds, in CI, forever.
6. **Then confirm the whole.** One full `fauxflake fit` (or `init`) on the project, when the parts pass.

## The browser demo

`docs/demo/` holds the demo: `demo.py` (the Python side, run by Pyodide), `worker.js`, `demo.js`, the example specs,
and `shims/`, a stand-in for the parts of the Snowflake connector fakesnow imports (the real one has compiled parts the
browser cannot load). `scripts/build_demo.py` gathers the wheels it loads into `docs/demo/dist`, and
`scripts/demo_smoke.mjs` runs it under Node, as the site's workflow does before it publishes:

```sh
uv run python scripts/build_demo.py
npm install --prefix docs/demo pyodide@314.0.8 && node scripts/demo_smoke.mjs
uvx --with mkdocs-material mkdocs serve
```
