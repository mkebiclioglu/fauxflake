# fauxflake

Run a dbt project written for Snowflake on your laptop or in CI. fauxflake reads your SQL, generates synthetic source tables and runs the build on DuckDB. The local build needs no Snowflake credentials or production data.

[![ci](https://github.com/mkebiclioglu/fauxflake/actions/workflows/ci.yml/badge.svg)](https://github.com/mkebiclioglu/fauxflake/actions/workflows/ci.yml)
[![release](https://img.shields.io/github/v/release/mkebiclioglu/fauxflake)](https://github.com/mkebiclioglu/fauxflake/releases)
[![python](https://img.shields.io/badge/python-3.12%2B-blue)](pyproject.toml)
[![license](https://img.shields.io/badge/license-MIT-green)](LICENSE)

**[Documentation](https://mkebiclioglu.github.io/fauxflake/)** ·
**[Try it in your browser](https://mkebiclioglu.github.io/fauxflake/demo/)** ·
**[Spec reference](https://mkebiclioglu.github.io/fauxflake/spec/)**

## Try it on a sample project

You’ll need Git, [uv](https://docs.astral.sh/uv/) and Python 3.12 or later. The example fetches a pinned copy of dbt Labs’ Jaffle Shop and adds a ready-made data specification.

```sh
git clone https://github.com/mkebiclioglu/fauxflake.git
cd fauxflake/examples/jaffle-shop
sh fetch.sh
cd jaffle-shop
uv tool install git+https://github.com/mkebiclioglu/fauxflake
fauxflake check
fauxflake build
```

`check` verifies that the spec covers the source columns your models read. `build` creates the synthetic tables and runs dbt. See the [example walkthrough](examples/jaffle-shop) for the pull request workflow.

## Use your own dbt project

Install fauxflake with the `uv tool install` command above. From the directory containing your `dbt_project.yml`, run these commands.

```sh
fauxflake init
fauxflake build
```

`init` reads the SQL, tries a build and writes `fauxflake.yml`. Review the generated column types, keys and value distributions before committing the file. Run `fauxflake fit` to update it as you add sources or columns.

**A successful build can still have failing tests.** For example, a test may expect every order to have a matching customer. Check the join and the generated keys before changing the test. Use `init --fit-tests` if you want test results to guide data generation.

<img src="docs/assets/demo.svg" alt="fauxflake init, fauxflake build and fauxflake parity on the example project" width="820">

| If you want to… | Run |
| --- | --- |
| Inspect an example source | `fauxflake sample ORDERS` |
| Find the filter or join that emptied a model | `fauxflake why my_model` |
| Compare rows with the base branch | `fauxflake diff --base origin/main` |
| Check two weeks of incremental builds against a full refresh | `fauxflake simulate --days 14` |
| Test late arrivals, duplicates and missing values | `fauxflake scenarios` |

Replace `ORDERS` and `my_model` with names from your project. Fetch the base branch before running `diff`.

## How it works

dbt connects to a local Snowflake-compatible endpoint on `127.0.0.1`. fauxflake translates the statements for DuckDB. This lets you test SQL logic and data changes locally. Check warehouse performance, permissions and unsupported SQL on Snowflake.

The default install includes dbt 2.0. If you need dbt-core 1.x, use `dbt-core` and `dbt-snowflake` in place of `dbt` in fauxflake’s environment. The two engines share a Python package name and need separate environments. See [installation options](https://mkebiclioglu.github.io/fauxflake/getting-started/).

## Define the source data

This excerpt models orders with a daily volume, arrival delays and a customer key. The referenced `RAW.SHOP.CUSTOMERS` table needs its own entry in the spec.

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

See the [spec reference](https://mkebiclioglu.github.io/fauxflake/spec/) for generators and the editor schema. For [large projects](https://mkebiclioglu.github.io/fauxflake/large-projects/), use `init --split` to write one file per source and `fit --select fct_orders+` to update a subset.

## Run in GitHub Actions

Commit the spec alongside your models. Add these steps to a job that runs from the dbt project root.

```yaml
- uses: actions/checkout@v7
  with: {fetch-depth: 0}
- uses: mkebiclioglu/fauxflake@v0.6.2
  with: {command: build}
- uses: mkebiclioglu/fauxflake@v0.6.2
  with: {command: simulate, args: --days 14}
```

## How closely do results match Snowflake?

The comparison suite matched **1,235 of 1,236 recorded queries**. The gap is the binary output of `HLL_ACCUMULATE`. Across 36 third-party packages, **2,037 of 2,070 model outputs** matched row for row. Queries with ties can return rows in a different order.

<details>
<summary>Build results for six public projects and full comparison results</summary>

These projects ran with dbt-core 1.12 and dbt-snowflake using generated data. The [results page](https://mkebiclioglu.github.io/fauxflake/results/) covers the method and dbt 2.0 runs.

| project | models | sources `init` generated | models, seeds and snapshots that build | tests that pass |
| --- | ---: | --- | --- | --- |
| [Meltano squared](https://gitlab.com/meltano/squared) | 46 | 13 tables, 374 columns | 46/46 | 140/161 |
| [dbt-snowflake-monitoring](https://github.com/get-select/dbt-snowflake-monitoring) | 28 | 13 tables, 214 columns | 28/28 | 3/5 |
| [Mattermost](https://github.com/mattermost/mattermost-data-warehouse), legacy `snowflake-dbt` | 249 | 646 tables, 3,342 columns | 249/249 | 17/18 |
| [Mattermost](https://github.com/mattermost/mattermost-data-warehouse), `mattermost-analytics` | 274 | 563 tables, 7,994 columns | 274/274 | 449/460 |
| [GitLab analytics](https://gitlab.com/gitlab-data/analytics) | 2,912 | 1,096 tables, 18,486 columns | 3,046/3,046 | 4,761/5,036 |
| [Flipside NEAR](https://github.com/FlipsideCrypto/near-models-archive) | 64 | 7 tables, 38 columns | 17 or 18 of 64 | 52 or 53 of 469 |

Some tests expect specific production values, row counts or freshness. The Flipside models also nest query tags until they exceed Snowflake’s 2,000-character limit.

| measured against real Snowflake | result |
| --- | --- |
| 1,236 queries whose answers were recorded on Snowflake | 1,235 match. One is a known gap (`HLL_ACCUMULATE`'s bytes come from Snowflake's unpublished hash) |
| 36 third-party packages (2,070 models), built on both and compared row for row | 2,037 identical. The other 33 differ where Snowflake's own answer is not fixed |
| dbt-snowflake's own functional test suite | 343 of 347 passing Snowflake tests also passed locally |
| `fauxflake parity` on GitLab, Tuva, Mattermost and five more projects, 2,946 models | 2,866 matched directly. Tie ordering affected 79. One ran out of memory and matched when rerun alone. |

</details>

## Further reading

| Guide | Covers |
| --- | --- |
| [Get started](https://mkebiclioglu.github.io/fauxflake/getting-started/) | install, `init`, build, keeping the spec up to date |
| [Commands](https://mkebiclioglu.github.io/fauxflake/commands/) | `dev`, `query`, `why`, `diff`, `simulate`, `scenarios`, `parity`, `sample` and the rest, with what they print |
| [Spec reference](https://mkebiclioglu.github.io/fauxflake/spec/) | every key and generator |
| [Snowflake coverage](https://mkebiclioglu.github.io/fauxflake/snowflake/) | supported SQL, limitations and security |
| [Development](https://mkebiclioglu.github.io/fauxflake/development/) | tests, conformance cases, and testing changes in small steps |

For Claude Code, run `/plugin install fauxflake --marketplace mkebiclioglu/fauxflake` to add the setup skill. Contributors can start with [AGENTS.md](AGENTS.md). When reporting a mismatch, include a minimal SQL statement, the expected Snowflake result and the local output. Remove sensitive data first.
