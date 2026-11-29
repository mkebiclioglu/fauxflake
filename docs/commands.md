---
title: Commands
description: Every fauxflake command, with what it prints.
---

# Commands

| when | command |
| --- | --- |
| Starting out | `fauxflake init` writes the spec and fits it until the project builds |
| While editing a model | `fauxflake dev` rebuilds on save and shows what changed against your last commit |
| Before pushing | `fauxflake build` (any dbt selector works: `fauxflake build -s my_model+`) |
| A model came out wrong | `fauxflake build --keep`, then `fauxflake query "select ..."` or `fauxflake query --model my_model` |
| A model came out empty | `fauxflake why my_model` names the join or filter where its rows stop (`--all` for every such model) |
| One model or one test again | `fauxflake dbt test -s my_model` runs any dbt command on the kept warehouse |
| One model, on its own | `fauxflake repro my_model` cuts it out with only the tables it reads |
| Reviewing a pull request | `fauxflake diff --base origin/main` shows which rows a change alters |
| Incremental models and snapshots | `fauxflake simulate --days 14` lets time pass, then compares with a full refresh |
| Bad days | `fauxflake scenarios` replays late data, duplicates, nulls, spikes and outages |
| What a table's spec makes | `fauxflake sample ORDERS` prints a few generated rows |
| The project grew | `fauxflake fit` adds new sources and columns to the spec and keeps your edits |
| Is the spec still complete? | `fauxflake check` lists what the models read that the spec lacks |
| Matching production's shape | `fauxflake profile` measures volumes and distributions, aggregates only |
| Switching engines or upgrading | `fauxflake parity --connection <name>` builds on both engines and compares every model |
| Another client | `fauxflake serve` keeps the emulator running for Snowpark, a notebook or a BI tool |

Every command takes `--spec` (default `fauxflake.yml`) and `--project-dir` (default `.`); `--help` on any of them lists
the rest.

## dev: while you type

```console
$ fauxflake dev
generated 1,872,531 source rows
ok     everything  (1.1s)
watching for changes (Ctrl-C to stop)
ok     stg_orders.sql  (0.5s)
       fct_orders: 3,715 of 79,967 rows differ from HEAD  [NET_AMOUNT 3,715]
       stg_orders: 3,715 of 79,967 rows differ from HEAD
```

Save a file and the edited models and their children are rebuilt, followed by how the output now differs from your
last commit.

## build and query: look at what happened

```sh
fauxflake build --keep                       # keeps the warehouse in .fauxflake/warehouse
fauxflake query "select status, count(*) from fct_orders group by 1"
fauxflake query --model fct_orders --limit 5 # the model's compiled SQL, as the build ran it
fauxflake query -f scratch.sql
fauxflake dbt run -s fct_orders+             # any dbt command, on the same kept warehouse
```

`query` speaks Snowflake SQL, and its clock stands where the build left it, so `current_date` means what it meant to
the models. The functions the project created during the build are there too, so views that call them can be read.

## repro: one model, on its own

```console
$ fauxflake build --keep -s +fct_orders
$ fauxflake repro fct_orders
  ANALYTICS.CI.STG_CUSTOMERS: 2,284 rows
  ANALYTICS.CI.STG_ORDERS: 79,968 rows
wrote repro/fct_orders: model.sql and 2 table(s). Run it again with:
  fauxflake query --db-path repro/fct_orders/warehouse -f repro/fct_orders/model.sql
```

The model's compiled SQL and a warehouse of only the tables it reads (through ephemeral models too), taken from the
kept one. It runs again in a second with no dbt and no project, so it can be shared, or kept as a test; `--rows 1000`
keeps it small.

## sample: what a spec makes

```console
$ fauxflake sample customers -n 3
RAW.SHOP.CUSTOMERS
CUSTOMER_ID   EMAIL                          COUNTRY  CREATED_AT                  _LOADED_AT
------------  -----------------------------  -------  --------------------------  --------------------------
265000000001  user_26fdb396b74a@example.com  US       2025-01-01 00:54:31.557000  2025-01-01 00:57:33.077000
265000000002  user_39726d142a47@example.com  DE       2025-01-01 01:37:06.893000  2025-01-01 01:44:10.982000
265000000003  user_c4c70d39dbcc@example.com  DE       2025-01-01 02:09:34.625000  2025-01-01 02:16:41.901000
```

Name a table in full or by its last part; with none named, every table is shown. Only the generator runs: no dbt and
no Snowflake, so it answers in a second. A table with more than six columns is shown a column to a line.

## why: a model with no rows

A model that builds empty passes every test on it and proves only that its SQL binds. After `fauxflake build --keep`:

```console
$ fauxflake why silver_social__decoded_actions silver__nft_mints_s3
silver_social__decoded_actions: no rows; rows stop in all_social_receipts: where
  _partition_by_block_number >= 75000000
  reads ANALYTICS.silver_social.receipts: 2520 row(s)
  _partition_by_block_number holds: 9820466, 9820555, 9820569, 9820847, 9821144
silver__nft_mints_s3: no rows; rows stop in mint_transactions: where
  tx_status = 'Success'
  reads ANALYTICS.silver.streamline_transactions_final: 3017 row(s)
  tx_status holds: 'Fail'
```

It walks the model's CTEs on the kept warehouse, finds the first one that is empty although what it reads is not, and
in it the join, `WHERE` condition, `FLATTEN`, `QUALIFY` or `HAVING` that keeps nothing, with a sample of what each
column involved holds. `fauxflake why --all` does this for every model where rows stop.

A `unique` test that fails has the mirror question, and `fauxflake why my_model --unique order_id` answers it: the join
after which a row meets several on the other side, the `UNION` whose sides share keys, or the relation that already
held the key twice.

## diff: what did my change do?

```sh
fauxflake diff --base origin/main
```

The base branch and your working tree are built on the same generated rows, so every difference in the output comes
from the code change:

| model | rows | changed rows | columns |
| --- | --- | --- | --- |
| `fct_orders` | 79,967 | 3,715 (4.6%) | `NET_AMOUNT` 3,715 |
| `stg_orders` | 79,967 | 3,715 (4.6%) |  |

The output is Markdown, ready to post on the pull request (`--output diff.md`); `--fail-on-change` exits 1 when any
model's output changed.

## simulate: let time pass

```console
$ fauxflake simulate --days 14
2025-03-02 00:00  loaded    1,872,531 rows  (0.2s)
2025-03-03 00:00  +     38,016 rows  (generate 0.1s, dbt 0.7s)
...
ok    fct_orders          incremental=98,682 rebuilt=98,682 only_incremental=0 only_rebuilt=0
DRIFT fct_daily_events    incremental=296 rebuilt=296 only_incremental=60 only_rebuilt=60
```

Each day brings that day's rows plus the late tail of earlier days. After the last run every incremental model is
compared with a full refresh and every snapshot is checked for one current row per key. Tests are left out of the
steps (a test about production data would end the run before anything is compared; `build` runs them), and with a
selection (`simulate --days 14 -s fct_events+`) only the source tables it reads are generated, which on a project of
hundreds of sources is most of each step; only the incremental models the selection picks are compared. The steps
are only as late as the spec's `lateness` says: `simulate` warns while it is still the placeholder `init` wrote, and a
source a scheduled loader fills should have `every` ([Late rows](spec.md#late-rows)), or the drift comes out larger
than production's. `--hours 6-22` runs dbt only in those hours of the day, as a schedule that leaves the night out
does. Each step says how many statements dbt sent: a macro that loops over periods sends many, and
`FAUXFLAKE_EMULATOR_TIMING=0.2` prints each one that takes longer than that, with where its time went.

The incremental results are kept aside before the full refresh, and the refresh is compared wherever dbt builds it, so
a project whose models go to schemas of their own (a `generate_schema_name` that ignores the target) is compared as
it should be. Tasks that are resumed and
have a schedule run at every step. Every dbt test can pass while an incremental model is wrong; this is the check that
finds it.

## scenarios: bad days

```console
$ fauxflake scenarios
scenario          verdict          detail
late-spike        SILENT DRIFT     wrong data, no test failed: fct_daily_events
duplicate-storm   survived         builds passed, incrementals match a full refresh
null-surge        caught           dbt build failed on 6 of 7 days; drift in fct_daily_events
volume-spike      survived         builds passed, incrementals match a full refresh
empty-day         survived         builds passed, incrementals match a full refresh
loader-outage     survived         builds passed, incrementals match a full refresh
new-column        survived         builds passed, incrementals match a full refresh
```

**Survived**, **caught** (a test failed, someone would have been paged) or **silent drift** (every test passed and
the data is wrong; exit code 1).

## parity: the same project on the emulator and on Snowflake

```console
$ fauxflake parity --connection prod_readonly_ci --schema ANALYTICS_CI
...
DIFF rows          fct_subscriptions
     emulator=1366 snowflake=1366 only_emulator=12 only_snowflake=12 differ in QUANTITY: emulator '12' snowflake '12.00000'
DIFF undetermined  int_active_days
     the order of rows is not determined: 71 tied group(s) in MAX(is_active) OVER (PARTITION BY user_id ORDER BY day ROWS BETWEEN 6 PRECEDING AND CURRENT ROW)

233/259 models built on both engines hold the same rows; 1 difference(s); 9 model(s) whose rows the data does not determine
```

The generated sources are loaded into a schema of your Snowflake account, the project is built on both engines, and
every model is compared row for row. Each difference names the columns that differ, with a value from each side. A
model whose result depends on the order of rows that tie (`ROW_NUMBER()`, `LAG`, `ARRAY_AGG` without `WITHIN GROUP`)
gives other rows on any engine, Snowflake included; it is reported as `undetermined`. `--select` narrows the run;
`--report diff.json` keeps every difference. It costs credits: run it when you change engines or upgrade, not on every
pull request.

## init and fit: from a dbt project to a build that passes

`init` reads what the project already says, then tries it out. Reading the SQL gives each source's columns and the
shape of their values; running the project teaches it the rest. Tests on marts are traced back through staging to the
raw column. Sources in the `SNOWFLAKE` database (`ACCOUNT_USAGE`, `ORGANIZATION_USAGE`) get their real columns.
`fit` does the same on an existing spec, keeping every edit, whenever the project changes.

??? info "What the SQL tells init about the data"

    | the SQL says | so the data has |
    | --- | --- |
    | `user:login::string` | a JSON column with a `login` field |
    | `to_date(x, 'YYYY/MM/DD')` | text dates in that format |
    | `to_timestamp(v:created::string)` and `v:created::int` | an epoch number |
    | `where state = 'open'` | `open` among the values |
    | `where block_id between 9820000 and 10000000` | numbers in that range |
    | `where name like 'tap-%'`, `like any ('tap-%', 'target-%')` | names that fit the patterns |
    | `rlike(uri, '^/[1-9]+[.][0-9]+/.*')`, `regexp_substr(status, 'Success')` | text the expression matches |
    | `split(filename, '/')[0]::number` | text whose first part is a number |
    | `split_part(request, ' ', 1) = 'POST'` | text whose first piece is `POST` |
    | `try_parse_json(replace(log, 'EVENT_JSON:')):event` | that mark, then JSON with an `event` key |
    | `iff(v:status:Failure is not null, 'Fail', 'Success')` | a `Failure` key in few of the documents |
    | `where not is_deleted`, `iff(active, 1, 0)` | a boolean |
    | `parse_ip(network, 'INET')` | IP ranges |
    | `a.account_id = b.id`, `a.account_id in (select id from b)` | `account_id` drawn from `b`'s keys, so the join matches |
    | `on q.warehouse_id = m.entity_id and q.hour = m.start_time` | a meter: one row an hour for each of a few entities |
    | `on i.created_at between r.window_start and r.release_date` | periods that follow one another, so a row falls in one |
    | `group by license_id having count(distinct seats) = 1` | one number of seats per license |
    | `sum(x)`, `x * 2`, `x > 100` | a number |
    | columns lined up by a `UNION` | one type |
    | a `unique`, `relationships` or `accepted_values` test | a key, a reference, those values |
    | `unique_combination_of_columns`, `expression_is_true: "ended_at > started_at"` | the combination once; the two times in that order |
    | a seed joined on two columns | the pairs the seed lists |

??? info "What running the project teaches it"

    | the run says | so the spec gets |
    | --- | --- |
    | a model reads a column of a source that was only ever `select *`-ed | that column |
    | `Could not convert string 'amount_3fa2' to DOUBLE` | `amount` as a number |
    | `dbt_utils.union_relations` finds no columns in the event tables | the columns the next model reads |
    | a model reads its own table, or a sibling's, by a hard-coded name | an empty table of that shape to start from |
    | a model reads a table nobody declared | a generated source |
    | a model that keeps a row a day for every group runs out of memory | a handful of groups |
    | the project creates a function in a hook | nothing: the function is used as written |

    Tests that fail on the generated data are reported, not fitted: whether a key repeats or a status is allowed is a
    fact about your data, and the spec is where you state it. `--fit-tests` also learns from them:

    | the test says | so the spec gets |
    | --- | --- |
    | a `unique` test fails | a column without repeats |
    | a test returns rows from `group by day, kind having count(*) > 1` | one row a day for each kind |
    | a test returns rows from `group by subscription_id having count(*) > 2` | at most two rows per subscription |
    | a test returns rows from `where started_at > ended_at` | the end after the start |
    | a test about production data still fails | an entry under `dbt.expected_failures` |

On a large project, `fit --select` fits part of it at a time and `--split` keeps the spec in a folder: see
[Large projects](large-projects.md).
