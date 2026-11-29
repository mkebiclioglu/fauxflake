---
title: Spec reference
description: Every key of fauxflake.yml, with what each generator makes.
---

# The spec

`fauxflake.yml` describes your source tables: how many rows arrive each day, how late, and what each column holds. It
never holds a row of production data. `fauxflake init` writes it from your dbt project, and `fauxflake profile` can
replace its placeholder volumes and distributions with measurements (aggregates only). You edit it like code.

To see what a table's spec makes, print a few rows:

```sh
fauxflake sample ORDERS -n 5
```

Or try specs in the [browser demo](demo.md), where nothing needs installing.

!!! tip "Checked as you type"
    The first line `init` writes, `# yaml-language-server: $schema=...`, points editors at
    [the spec's JSON Schema](schema/fauxflake.schema.json). With the YAML extension, VS Code completes keys, shows what
    each means, and underlines a misspelt generator or a missing `ref`.

## How the data is made

Three ideas explain everything below.

1. **A table is a stream of rows over days.** Each table has a volume (rows a day), and the history starts on `start`.
   Row number *n* of a table is always the same row: every value is a function of `(seed, table, column, n)`. The same
   spec gives the same data on every machine.
2. **Every row has an event time and a load time.** The event time is when it happened; the load time is when it
   reached the warehouse, later by the table's `lateness`. The warehouse at simulated time *T* holds the rows loaded
   by *T*. Moving the clock forward (`simulate`, `scenarios`) adds the rows that arrived since, which is how late data,
   duplicates from at-least-once loaders and out-of-order updates appear without being scripted.
3. **Each column has a generator** (`gen:`), the rule its values follow. A few options (`null_rate`, `type`) work on
   any of them.

A whole spec, for two tables:

```yaml
seed: 42                     # another seed, other data
start: '2025-01-01'          # the first day of the history
history: 60                  # days of data when a run begins
dbt:
  database: ANALYTICS        # where dbt builds the models

tables:
  RAW.SHOP.CUSTOMERS:
    volume: {rows_per_day: 40000}
    columns:
      CUSTOMER_ID: {gen: sequence}                          # the key
      EMAIL: {gen: template, template: 'user_{hex}@example.com'}
      COUNTRY: {gen: categorical, values: {US: 0.46, DE: 0.17, GB: 0.14, FR: 0.11, JP: 0.12}}
      CREATED_AT: {gen: event_time}

  RAW.SHOP.ORDERS:
    volume: {rows_per_day: 1200000, weekly: [0.9, 0.95, 1, 1, 1.15, 1.3, 1.2]}
    lateness: {p: [0, 0.5, 0.99, 1], seconds: [1, 20, 7200, 86400]}   # half within 20 s, the last after a day
    duplicate_rate: 0.002                                              # at-least-once delivery
    columns:
      ORDER_ID: {gen: sequence}
      CUSTOMER_ID: {gen: fk, ref: RAW.SHOP.CUSTOMERS, skew: 1.6}       # a few customers order a lot
      AMOUNT: {gen: dist, type: 'NUMBER(12,2)', p: [0, 0.5, 0.95, 1], v: [1.5, 39, 180, 5000]}
      ORDERED_AT: {gen: event_time}
      _LOADED_AT: {gen: loaded_at}
```

`build` generates a thousandth of each volume by default (`--scale`), so a spec can state production's real volumes.

## Distributions: `p` and its values

Numbers, times and delays are given by their **quantiles**: `p` is a list of cumulative probabilities from 0 to 1, and
a second list of the same length holds the value at each. Between two points values are spread evenly.

```yaml
AMOUNT: {gen: dist, p: [0, 0.5, 0.95, 1], v: [1, 40, 250, 2000]}
```

reads: the smallest amount is 1, half are below 40, 95% below 250, and the largest is 2,000. Two points make a uniform
range (`p: [0, 1], v: [18, 90]`). `fauxflake profile` measures these points from production.

## Late rows

`lateness` gives the delay between a row's event and its load as quantiles. By itself, each row draws its own delay, so
a row can land after rows that happened later. Most loaders do not deliver that way: they run on a schedule and take
everything that has happened up to a point, so rows land in the order of their time. `every` says so:

```yaml
lateness: {every: 3600, p: [0, 0.5, 0.99, 1], seconds: [60, 2880, 28800, 36000]}
```

reads: a loader runs every hour, and each run takes every row older than its own lag, drawn from the quantiles (half of
the runs lag 48 minutes or less, one in a hundred eight hours). A run never takes less than the one before, so the rows
land in order, in batches, on the hour. An incremental model whose watermark is the event time then loses what the
batches leave behind, which is far less than what independent delays would make it lose; use `every` for any source
that a scheduled loader fills. `fauxflake profile` measures the quantiles.

## Top-level keys

| key | meaning |
| --- | --- |
| `seed` | every value is a function of it: another seed, other data |
| `start` | the first event day of the history (`YYYY-MM-DD`) |
| `history` | days of history present when a run begins (60 unless the dates your SQL compares with need more) |
| `recent`, `older` | in a history of several years: the last `recent` days hold the full volume, the days before them the share `older`, so a long history costs what a short one does |
| `least_rows` | every table holds at least this many rows at any scale (set when the project picks tables by size, `row_count >= 100`) |
| `tables` | one entry per source table, named `DATABASE.SCHEMA.TABLE`; see below |
| `existing` | relations the project reads before it builds them (its own previous output, by a written-out name): they start each run empty, with these `columns` |
| `udfs` | stand-ins, in DuckDB SQL, for functions that exist only in your account |
| `locations` | cloud storage prefixes that `COPY INTO` reads from a local directory instead: `{"s3://bucket/x": ./fixtures/x}` |
| `time_travel` | tables whose earlier states are kept from the first statement, for `AT` and `BEFORE` |
| `account` | what the account holds, as `SHOW` lists it: `warehouses`, `resource_monitors`, `network_policies`, `users`, `roles`..., each a list of objects (`{name: transforming, warehouse_size: medium}`), and `parameters` (`TIMEZONE: America/New_York` is the clock of every session that does not set its own) |
| `dbt` | `database`, `target` (the name `target.name` sees), `role`, `env` (placeholders for environment variables), `expected_failures`, `first` (dbt commands run before each build, such as `[seed]`) |

## Table keys

| key | meaning |
| --- | --- |
| `volume` | `rows_per_day`; optionally `weekly` (seven factors, Monday first), `growth_per_year` (0.3 is 30%), `noise` (day-to-day variation) |
| `lateness` | how long after its event a row is loaded: `{p: [...], seconds: [...]}`, a delay for each row; with `every`, rows land in order, a batch at a time (see [Late rows](#late-rows)) |
| `duplicate_rate` | the share of rows loaded twice |
| `mode: upsert` | the table holds the latest version of each key, not every version (a replicated table, not a change log) |
| `grain` | a table of readings: one row a day (or an hour) for each combination of these columns; see [Readings](#tables-of-readings) |
| `gaps` | in a table with a grain: the share of readings left out |
| `from_day`, `until_day` | the table has rows only from, or before, that day of the history (a system another took over from) |
| `scale: false` | the table keeps its volume whatever `--scale` says (a small lookup table) |
| `not_columns` | columns a model writes out beside `*` of the table, which the table itself does not have (`fit` finds these) |
| `columns` | a generator for each column |

## Generators

### Keys

`sequence`
:   Whole numbers, one per row: the table's key. Each table's numbers start at their own offset, so ids of different
    tables never meet by accident.

    ```yaml
    ACCOUNT_ID: {gen: sequence}            # 552000000001, 552000000002, ...
    ```

`hash_id`
:   A 32-character hex id, one per row, for tables keyed by text.

    ```yaml
    USER_ID: {gen: hash_id}                # b32eaefce527517f02599c039bee0152
    ```

A table needs one `sequence` or `hash_id` column if another table refers to it.

### References

`fk`
:   A key of another table, so joins match. `skew` above 1 gives a few parents most of the rows; `spares` names a flag
    of the parent (see `every` below) whose rows are never referred to; `per_parent` caps the rows per parent.

    ```yaml
    ACCOUNT_ID: {gen: fk, ref: RAW.APP.ACCOUNTS, skew: 1.5, spares: IS_DELETED}
    ```

    A row only refers to parents that existed by its own day.

`pool`
:   One of `size` values shared by every column that names the same `pool`: two tables that join on a code that is
    nobody's key. `numeric: true` gives the numbers 1 to `size`; `suffix` adds text after each value, `dotted: true`
    makes versions like `7.3.1`.

    ```yaml
    REGION: {gen: pool, size: 5, pool: regions}            # regions_0 ... regions_4
    VERSION: {gen: pool, size: 12, dotted: true}           # 10.0.0, 7.0.0, ...
    ```

### Values

`categorical`
:   One of a list of values, with weights (they need not add up to 1).

    ```yaml
    PLAN: {gen: categorical, values: {free: 0.7, team: 0.25, enterprise: 0.05}}
    ```

    With `every: 10` instead of `values` it is a boolean flag that marks one row in ten, always the same rows (the
    deleted accounts that an `fk` can `spare`).

`dist`
:   A number from a distribution given by its quantiles. `round` sets decimal places; `type` the column's type.

    ```yaml
    AMOUNT: {gen: dist, type: 'NUMBER(12,2)', p: [0, 0.5, 0.95, 1], v: [1, 40, 250, 2000]}
    AGE: {gen: dist, type: INTEGER, p: [0, 0.5, 0.9, 1], v: [18, 34, 55, 90]}
    ```

`template`
:   Text built from a pattern. `{n}` is the row number, `{hex}` twelve hex digits, `{org}` an organisation (one of 24
    large ones for half of the values, a small one of its own for the rest), and `{0}`, `{1}` the values of the
    generators listed under `parts`. `templates` (a list) gives several shapes, one per row.

    ```yaml
    EMAIL: {gen: template, template: 'user_{hex}@{org}.example.com'}    # user_ef52042e30cb@org305984.example.com
    TICKET: {gen: template, template: 'TCK-{0}', parts: [{gen: dist, p: [0, 1], v: [1000, 9999], type: INTEGER}]}   # TCK-6533
    ```

`constant`
:   The same value in every row: `{gen: constant, value: USD}`.

`ip`
:   An IPv4 address (`62.72.54.249`); `cidr: true` gives ranges like `10.2.3.0/24`.

### Times

`event_time`
:   When the row happened, spread over its day (the day comes from the table's volume).

`time_offset`
:   A time some seconds after the row's event, from a distribution: a shipping date, an end time. `epoch: true` writes
    seconds since 1970 (with `scale: 3` milliseconds), `format: '%Y/%m/%d'` text in that format, and `trunc: hour` cuts
    it to the hour.

    ```yaml
    SHIPPED_AT: {gen: time_offset, p: [0, 0.5, 1], seconds: [3600, 86400, 604800]}   # an hour to a week later
    ```

`loaded_at`
:   When the row reached the warehouse: its event time plus the table's `lateness`. dbt's source freshness and
    incremental models read it.

`updated_at`
:   When this version of the row was written; with a `lifecycle`, each version's own time.

`lifecycle`
:   A row that changes state over time. Each version is a row of its own (a change log), unless the table is
    `mode: upsert`, which keeps only the latest.

    ```yaml
    STATUS:
      gen: lifecycle
      initial: placed
      steps:
        - {to: shipped, p: 0.9, delay: {p: [0, 0.5, 1], seconds: [3600, 43200, 172800]}}
        - {to: delivered, p: 0.95, delay: {p: [0, 1], seconds: [86400, 432000]}}
    UPDATED_AT: {gen: updated_at}
    ```

    One order's rows:

    ```text
    ORDER_ID      STATUS     UPDATED_AT
    459000000001  placed     2025-01-01 03:54:10
    459000000001  shipped    2025-01-01 14:58:29
    459000000001  delivered  2025-01-03 03:18:02
    ```

    A step happens with probability `p`, after a delay drawn from its distribution; later steps happen only to rows
    that took the ones before.

### Documents

`object`
:   A JSON object (a `VARIANT` column), a generator for each field. Fields nest.

    ```yaml
    PAYLOAD:
      gen: object
      fields:
        device: {gen: categorical, values: {ios: 1, android: 1}}
        version: {gen: pool, size: 8, dotted: true}
        tags: {gen: array, values: [a, b, c, d]}
    ```

    ```text
    {"device":"android","version":"7.0.0","tags":["c","d","a"]}
    ```

`array`
:   A JSON array of up to four elements: drawn from `values`, or objects with `fields` (`{name: number}` or
    `{name: text}`).

### Derived from other columns

`by`
:   The value goes by another column of the row: a generator for each of its values under `cases`, and `else` for the
    rest.

    ```yaml
    DETAIL: {gen: by, of: KIND, cases: {click: {gen: template, template: 'button_{n}'}}, else: {gen: dist, p: [0, 1], v: [1, 60]}}
    ```

`previous`
:   Another column's value in the row before: `{gen: previous, of: STATUS}`.

`sum`
:   Other columns of the row added up: `{gen: sum, of: [SUBTOTAL, TAX_PAID], type: 'NUMBER(12,2)'}`.

`total`
:   The sum over another table's rows that refer to this one (an order's subtotal from its items):
    `{gen: total, of: RAW.SHOP.PRODUCTS.PRICE, rows: RAW.SHOP.ITEMS, by: ORDER_ID, via: SKU}`. `init` writes these when
    a test says the numbers add up.

`link`, `row_of`, `valid_to`
:   Written by `init` for shapes it finds in a project: ids inside documents that point at other documents (`link`),
    the rows of a seed taken whole (`row_of`), and the end of each version in a dbt snapshot kept as a source
    (`valid_to`).

## Options every column takes

| option | meaning |
| --- | --- |
| `null_rate: 0.1` | one row in ten has no value |
| `type: 'NUMBER(12,2)'` | the column's type, as Snowflake or DuckDB names it |
| `null_unless: "{{STATUS}} <> 'placed'"` | no value in the rows where the rule does not hold (`{{COLUMN}}` is another column of the row) |
| `empty_unless` | the same for an array: empty where the rule does not hold |
| `follows: ACCOUNT_ID` | the same value wherever that column has the same value (an account's name is the same on all its rows) |
| `unique: true` | one value per row (a `unique` test covers it) |
| `length: 26` | an id rewritten at that length, the same way in every column that holds it |
| `named: [a, b]` | values the models ask for by name: the first rows hold them |
| `of: 20` (on a key) | the key names twenty things in turn, for readings taken day after day |

## Tables of readings

A meter, a daily snapshot or a sensor has one row a period for each thing it reads, rather than a volume. `grain`
lists the columns that make a row unique; a key with `of` says how many things there are, and an `event_time` with
`trunc` how long a period is:

```yaml
RAW.OPS.READINGS:
  grain: [SENSOR_ID, READ_AT]
  columns:
    SENSOR_ID: {gen: sequence, of: 3}            # three sensors
    READ_AT: {gen: event_time, trunc: day}       # one reading a day each
    CELSIUS: {gen: dist, p: [0, 0.5, 1], v: [15, 21, 30], round: 1}
```

```text
SENSOR_ID     READ_AT     CELSIUS
556000000001  2025-01-01  19.6
556000000002  2025-01-01  16.0
556000000003  2025-01-01  29.1
556000000001  2025-01-02  22.8
...
```

`gaps: 0.05` leaves one reading in twenty out.

## Keeping the spec in a folder

A spec with hundreds of tables can keep them in a `fauxflake/` folder beside `fauxflake.yml`, a file to each dbt
source; `init --split` and `fit --split` write it that way. See [Large projects](large-projects.md#keep-the-spec-in-a-folder-split).
