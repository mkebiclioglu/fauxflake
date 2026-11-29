---
name: fauxflake
description: Set up and use fauxflake on a dbt-on-Snowflake project - build and test it offline on generated data, check incremental models for drift from late or duplicated loads, and diagnose what fails. Use when the user wants dbt CI without Snowflake credentials, asks whether an incremental model loses or doubles rows, wants to try fauxflake on their project, or is reading fauxflake's output (init notes, failing tests, DRIFT, empty models).
---

# Using fauxflake on a dbt project

fauxflake runs a dbt project against a Snowflake emulator on 127.0.0.1 (DuckDB underneath, Snowflake's answers), on
source tables generated from a spec, `fauxflake.yml`. No credentials and no production rows are involved, except in
`profile` and `parity`, which the user runs deliberately against their own account. Documentation:
https://mkebiclioglu.github.io/fauxflake/ (the spec reference is `/spec/`).

## Set up

```sh
uv tool install git+https://github.com/mkebiclioglu/fauxflake   # once; dbt 2.0 comes with it
cd <the dbt project>
fauxflake init                     # writes fauxflake.yml from the project's SQL and fits it until the project builds
fauxflake init --select <selector> --split   # a large project: fit one part first; a file per dbt source
```

A project still on dbt-core 1.x needs `dbt-core` and `dbt-snowflake` installed in fauxflake's environment in place of
`dbt`. A project written for dbt 1.x that should run on dbt 2.0 is migrated with dbt Labs' `dbt-autofix` first.

Read what `init` prints: it says what it learned, what still fails and why. Then `fauxflake build`.

## What the spec needs from the user

`init` reads structure from the SQL: columns, types, keys, values compared by name. It cannot know facts about
production, and three of them decide whether a test of incremental logic means anything. Ask the user, or measure:

1. **Lateness**: how long after its event a row lands. `init` writes a placeholder (half within 30 s, the last within a
   day), and `simulate` warns while it is there. Real numbers come from `fauxflake profile --connection <name>`
   (aggregates only), or the user states quantiles: `lateness: {p: [0, 0.5, 0.99, 1], seconds: [5, 2880, 28800, 172800]}`.
   A source filled by a scheduled loader lands in order, a batch at a time: add `every: <seconds between loads>`.
   Without it, each row is late on its own and the drift `simulate` reports comes out much larger than production's.
   Ask how often dbt runs in production too: `simulate --step-hours 3 --hours 6-22` follows such a schedule.
2. **Which column is the load time** (`gen: loaded_at`) and which the event time (`gen: event_time`). An incremental
   model's watermark is checked against these. `init` guesses from names (`_LOADED_AT`, `_EXTRACTED_AT`, `INGESTED_AT`
   ...); confirm them with the user, and run `fauxflake sample TABLE` to see the generated rows.
3. **The account's time zone**, if not UTC: `account: {parameters: {TIMEZONE: America/New_York}}` in the spec.

Volumes need not be real: `build` uses a thousandth of `rows_per_day`, and the shape matters more than the size.

## Checking incremental logic

```sh
fauxflake simulate --days 14 -s <incremental model>+   # steps the clock, then compares with a full refresh
fauxflake scenarios                                    # late spikes, duplicate storms, null surges, outages
```

`DRIFT` means the incremental model and a full refresh of it hold different rows after time passed: the shape of a
watermark that misses late rows, or a merge that doubles them. `SILENT DRIFT` in `scenarios` means every test passed
while the data went wrong. Report which rows differ (`only_incremental`, `only_rebuilt`) and inspect them with
`fauxflake build --keep` then `fauxflake query "..."`.

## Reading failures

- **A test fails on generated data**: usually a fact about production (a row count, a value that must appear), not a
  bug. `build` says so after the run. State the rule in the spec, or list the test under `dbt.expected_failures`.
- **A model fails**: `fauxflake fit` (or `fit --select <model>+`) learns what it can from the error; what it cannot,
  it reports. `fauxflake repro <model>` cuts the model out with only the tables it reads, for a bug report.
- **A model is empty**: `fauxflake why <model>` names the join or filter where its rows stop.
- **An answer differs from Snowflake**: that is a fauxflake bug. The statement and Snowflake's answer make the report.
- **A table could not be generated**: `build` names it and leaves it empty; `fauxflake sample TABLE` shows the error.

## Limits to tell the user plainly

Cost, query plans and warehouse sizing cannot be learned from DuckDB. `HASH()` values differ. Where Snowflake leaves an
order undefined (ties, `LISTAGG` without `ORDER BY`) the engines may pick differently. Cortex functions are not
emulated. Timestamps are held to the microsecond. A selection (`simulate -s model+`) generates only the
source tables it reads at each step; `--step-hours 24` takes fewer steps.
