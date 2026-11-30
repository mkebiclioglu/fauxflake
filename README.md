<div align="center">

# fauxflake

**Your dbt-on-Snowflake project, built and tested on your laptop and in CI, with no Snowflake.**

[![ci](https://github.com/mkebiclioglu/fauxflake/actions/workflows/ci.yml/badge.svg)](https://github.com/mkebiclioglu/fauxflake/actions/workflows/ci.yml)
[![release](https://img.shields.io/github/v/release/mkebiclioglu/fauxflake)](https://github.com/mkebiclioglu/fauxflake/releases)
[![python](https://img.shields.io/badge/python-3.12%2B-blue)](pyproject.toml)
[![license](https://img.shields.io/badge/license-MIT-green)](LICENSE)

**[Documentation](https://mkebiclioglu.github.io/fauxflake/)** ·
**[Try it in your browser](https://mkebiclioglu.github.io/fauxflake/demo/)** ·
**[Spec reference](https://mkebiclioglu.github.io/fauxflake/spec/)**

<img src="docs/assets/demo.svg" alt="fauxflake init, fauxflake build and fauxflake parity on the example project" width="820">

</div>

The project runs unchanged. dbt talks to a Snowflake endpoint on `127.0.0.1` the way it talks to an account, through
dbt 2.0's own Snowflake driver (or dbt-core 1.x's `dbt-snowflake` adapter), and DuckDB does the work underneath, giving
Snowflake's answers. The source tables are generated from a small spec that `fauxflake init` writes by reading your
SQL. CI needs no credentials, no production rows leave the warehouse, and nothing costs credits.

- **Zero config.** `init` reads the project, generates sources that fit it, and keeps running it until it builds. On
  public projects of 46 to 3,000 models that took no hand edits.
- **Snowflake's answers, measured.** 1,236 queries recorded on Snowflake replay in CI. 2,037 of 2,070 package models
  match Snowflake row for row, and dbt-snowflake's own test suite passes.
- **More than a build.** See what a change does to the rows (`diff`), why a model is empty (`why`), whether an
  incremental model drifts over two weeks (`simulate`), and what a late or duplicated load does (`scenarios`).

## Quick start

```sh
uv tool install git+https://github.com/mkebiclioglu/fauxflake    # or: pipx install git+https://...
cd your-dbt-project
fauxflake init
```

`init` needs no Snowflake access. It prints what it read and learned, then writes `fauxflake.yml`:

```console
$ fauxflake init
trying the spec out on 42 models
  pass 1: 42/42 models run (0 fail on their own), 1 thing(s) learned (12s for 42 model(s))
  build 1: model:success=42, seed:success=4, test:fail=21, test:pass=140; 0 thing(s) learned
wrote fauxflake.yml: 13 source tables, 374 columns
  note: RAW.SLACK.MESSAGES.TEXT: models read a value of RAW.SLACK.USERS.ID out of it, between `(<@` and `>)`; generated with one there.
  note: on the generated data: 46/46 models, seeds and snapshots build; 140/161 tests pass.
next: fauxflake build
```

<sub>That is [Meltano's own dbt project](https://gitlab.com/meltano/squared), from nothing but its code. Tests that
state facts about production data fail on invented data. They are reported, never hidden; the spec is where you state
those facts, or `init --fit-tests` fits the data to them.</sub>

From then on:

```sh
fauxflake build                  # dbt build, offline: any selector works (-s my_model+)
fauxflake dev                    # rebuild on save, show what changed against your last commit
fauxflake diff --base origin/main
fauxflake sample ORDERS          # a few rows of what the spec makes for a table
```

fauxflake installs dbt 2.0. A project that still needs dbt-core 1.x runs on it instead: install `dbt-core` and
`dbt-snowflake` in fauxflake's environment in place of `dbt`, and fauxflake uses what is there.

## The spec

`fauxflake.yml` says how many rows each source table gets a day, how late they arrive, and a generator for each column:

```yaml
RAW.SHOP.ORDERS:
  volume: {rows_per_day: 1200000, weekly: [0.9, 0.95, 1, 1, 1.15, 1.3, 1.2]}
  lateness: {p: [0, 0.5, 0.99, 1], seconds: [1, 20, 7200, 86400]}
  columns:
    ORDER_ID: {gen: sequence}
    CUSTOMER_ID: {gen: fk, ref: RAW.SHOP.CUSTOMERS, skew: 1.6}
    STATUS: {gen: categorical, values: {placed: 0.2, shipped: 0.5, delivered: 0.3}}
    AMOUNT: {gen: dist, type: 'NUMBER(12,2)', p: [0, 0.5, 0.95, 1], v: [1.5, 39, 180, 5000]}
    ORDERED_AT: {gen: event_time}
```

The [spec reference](https://mkebiclioglu.github.io/fauxflake/spec/) explains every key with the rows it makes, and
editors check the file as you type against its JSON Schema. A project with hundreds of sources can keep them in a
`fauxflake/` folder, a file to each dbt source (`init --split`), and fit a part of the project at a time
(`fit --select fct_orders+`); see [Large projects](https://mkebiclioglu.github.io/fauxflake/large-projects/).

## Proven on real projects

`init` was pointed at public dbt projects written for Snowflake alone, with no configuration and no access to their
data (dbt-core 1.12 with dbt-snowflake; the same projects on dbt 2.0 and the method are on the
[results page](https://mkebiclioglu.github.io/fauxflake/results/)):

| project | models | sources `init` generated | models, seeds and snapshots that build | tests that pass |
| --- | ---: | --- | --- | --- |
| [Meltano squared](https://gitlab.com/meltano/squared) | 46 | 13 tables, 374 columns | 46/46 | 140/161 |
| [dbt-snowflake-monitoring](https://github.com/get-select/dbt-snowflake-monitoring) | 28 | 13 tables, 214 columns | 28/28 | 3/5 |
| [Mattermost](https://github.com/mattermost/mattermost-data-warehouse), legacy `snowflake-dbt` | 249 | 646 tables, 3,342 columns | 249/249 | 17/18 |
| [Mattermost](https://github.com/mattermost/mattermost-data-warehouse), `mattermost-analytics` | 274 | 563 tables, 7,994 columns | 274/274 | 449/460 |
| [GitLab analytics](https://gitlab.com/gitlab-data/analytics) | 2,912 | 1,096 tables, 18,486 columns | 3,046/3,046 | 4,761/5,036 |
| [Flipside NEAR](https://github.com/FlipsideCrypto/near-models-archive) | 64 | 7 tables, 38 columns | 17 or 18 of 64 | 52 or 53 of 469 |

<sub>Failing tests state facts about production data (row counts, values that must appear, freshness) and are listed
by `init`. Flipside's models nest each model's query tag inside the next one's; past 2,000 characters Snowflake refuses
the tag, and so does the emulator.</sub>

| measured against real Snowflake | result |
| --- | --- |
| 1,236 queries whose answers were recorded on Snowflake | 1,235 match; 1 is a known gap (`HLL_ACCUMULATE`'s bytes come from Snowflake's unpublished hash) |
| 36 third-party packages (2,070 models), built on both and compared row for row | 2,037 identical; the other 33 differ where Snowflake's own answer is not fixed |
| dbt-snowflake's own functional test suite | 343 of the 347 tests that pass on Snowflake pass |
| `fauxflake parity` on GitLab, Tuva, Mattermost and five more projects, 2,946 models | 2,866 identical, 79 whose rows depend on how ties are ordered (on Snowflake too), and 1 the comparison ran out of memory on (identical when compared alone) |

## In CI

```yaml
- uses: actions/checkout@v7
  with: {fetch-depth: 0}
- uses: mkebiclioglu/fauxflake@v0.6.2
  with: {command: build}
- uses: mkebiclioglu/fauxflake@v0.6.2
  with: {command: simulate, args: --days 14}
```

[`examples/jaffle-shop`](examples/jaffle-shop) is dbt Labs' jaffle-shop with a complete pull request workflow: spec
check, build, simulation, scenarios, and the data diff posted as a comment.

## With a coding agent

In Claude Code, this installs a skill that knows how to set fauxflake up on a dbt project, what the spec needs from you
(lateness, which column is the load time), and how to read what fails:

```
/plugin install fauxflake --marketplace mkebiclioglu/fauxflake
```

Working on fauxflake itself: [`AGENTS.md`](AGENTS.md) is the map of the repository for agents and people alike.

## Documentation

| | |
| --- | --- |
| [Get started](https://mkebiclioglu.github.io/fauxflake/getting-started/) | install, `init`, build, keeping the spec up to date |
| [Commands](https://mkebiclioglu.github.io/fauxflake/commands/) | `dev`, `query`, `why`, `diff`, `simulate`, `scenarios`, `parity`, `sample` and the rest, with what they print |
| [Spec reference](https://mkebiclioglu.github.io/fauxflake/spec/) | every key and generator |
| [Snowflake coverage](https://mkebiclioglu.github.io/fauxflake/snowflake/) | what it speaks, its limits, and security |
| [Development](https://mkebiclioglu.github.io/fauxflake/development/) | tests, conformance cases, and testing changes in small steps |

Issues and pull requests are welcome. A report of SQL that answers differently from Snowflake is most useful with
the statement and Snowflake's answer: it becomes a case in `conformance/cases.yml`.
