# jaffle-shop on fauxflake

[jaffle-shop](https://github.com/dbt-labs/jaffle-shop), dbt Labs' example project, set up the way fauxflake
recommends for a dbt project on Snowflake: every pull request builds and tests the project on generated data,
with no Snowflake account and no credentials in CI.

This folder holds only what a dbt repo adds to use fauxflake. jaffle-shop itself is fetched, at a pinned
commit, by `fetch.sh`; its raw tables, which it would otherwise load as seeds, are what fauxflake generates.

| File | What it is |
| --- | --- |
| `fauxflake.yml` | The spec: what the raw tables hold. Written by `fauxflake init`, committed, reviewed like code. |
| `.github/workflows/dbt-ci.yml` | The pull request workflow. Copy it to `.github/workflows/` in your repo. |
| `.github/workflows/refresh-profile.yml` | Optional, and the only job that talks to Snowflake: re-measures production weekly. |
| `fetch.sh` | Fetches jaffle-shop into `./jaffle-shop` and puts the spec beside its `dbt_project.yml`. |

## Run it

```sh
sh fetch.sh
cd jaffle-shop
uv tool install git+https://github.com/mkebiclioglu/fauxflake
fauxflake check               # the spec covers every source column the project reads
fauxflake build               # dbt build on generated data: 13 models, 27 data tests, 3 unit tests
fauxflake simulate --days 14  # two weeks of new rows, then a full rebuild to compare with
fauxflake scenarios           # late data, duplicates, nulls, spikes, an empty day, an outage, a new column
```

It runs on dbt 2.0, which jaffle-shop requires; fauxflake installs it.

## What each step catches

- **`check`** fails when a model reads a source column the spec does not generate: a new column, a renamed one,
  a new source. Run `fauxflake fit` and commit the spec it updates.
- **`build`** is `dbt build` against the emulator, which speaks Snowflake's SQL with its types and its answers,
  on DuckDB. A model that does not compile or run fails here, and so does a test that fails on the data.
- **`simulate`** moves the clock forward a day at a time and builds again, then rebuilds from scratch. An
  incremental model or a snapshot that drifts from the full rebuild is reported by name.
- **`scenarios`** replays bad days. A model that gives wrong data with no test failing is reported as silent
  drift, and the step fails.
- **The data diff** builds the base branch and the pull request on the same generated data and posts what
  changed, model by model, as a comment.

## The spec

`init` read jaffle-shop's SQL and tests and wrote `fauxflake.yml`. Nothing in it was edited by hand. What it
learned, for example:

- `raw_items.sku` and `raw_supplies.sku` refer to `raw_products.sku`, because models join on them.
- `raw_orders.order_total` is `subtotal + tax_paid`, and `subtotal` is the sum of the prices of the order's
  items, because the `expression_is_true` tests say so.
- The project names its schemas for the `prod` target, so it is built as that target. Nothing leaves the machine.

Volumes and distributions are placeholders. `fauxflake profile` measures them from production (aggregates
only), and `refresh-profile.yml` does that weekly and opens a pull request with what moved.

## In your repo

1. `uv tool install git+https://github.com/mkebiclioglu/fauxflake`, then `fauxflake init` in the project.
2. Read the notes it prints and commit `fauxflake.yml`.
3. Copy `.github/workflows/dbt-ci.yml`. It installs fauxflake from `main`, where dbt 2.0 support is until the
   next release; pin it to that release's tag once there is one.
4. When a pull request changes what the models read, `check` fails: run `fauxflake fit` and commit the spec.
