---
title: Large projects
description: Fitting a project of thousands of models a part at a time, and keeping its spec in a folder.
---

# Large projects

On a project of a few hundred models, `fauxflake init` and `fauxflake fit` take minutes. GitLab's analytics project
(2,912 models, 1,096 source tables, 18,486 columns) takes about an hour a build round on a 64 GB machine. Three
things keep such a project quick to work on.

## Fit a part of the project: `--select`

```sh
fauxflake fit --select fct_orders+          # fct_orders, what reads it, and everything they read
fauxflake fit -s tag:finance -s path:models/marts/sales
fauxflake init --select "+dim_customers"    # a first spec, fitted on one corner of the project
```

`--select` takes dbt's own selector syntax (it is resolved by `dbt ls`), as many as you like. The models it picks are
fitted together with everything they read, so each has its inputs: only those are compiled, only the source tables
they read are generated, and each build round builds only them (and the tests whose every input is among them). The
rest of the spec is kept as it is. (`init --select` still reads the whole project once, to write a spec for every
source, and fits only the part.)

On jaffle-shop, `fit --select orders+` builds 8 of the 13 models in three seconds. On GitLab's project (2,912 models,
dbt 2.0, an 8-core machine), `fit --select fct_crm_opportunity` fits its 62 nodes in about 40 minutes, where a full
`fit` takes several hours: a round of the whole project takes most of an hour. Most of what is left is dbt itself, which
reads the whole project each time it runs. Fix what a part of the project needs, then let one full `fit` confirm the
whole.

## Keep the spec in a folder: `--split`

A spec of a thousand tables is a long file to read and a hard one to review. With `--split`, the tables go to a
`fauxflake/` folder beside `fauxflake.yml`, a file to each dbt source:

```text
fauxflake.yml              seed, start, dbt, and anything that is not a table
fauxflake/
  stripe.yml               tables: RAW.STRIPE.CHARGES, RAW.STRIPE.CUSTOMERS, ...
  salesforce.yml
  app_events.yml
```

```sh
fauxflake init --split     # a new spec, in a folder from the start
fauxflake fit --split      # an existing spec, moved into one
```

Every `.yml` file under `fauxflake/` is read, in subfolders too, so you can arrange the files as you like and move
tables between them by hand: `init`, `fit` and `profile` write each table back to the file it is in, and a table that
is new goes to the file of its dbt source. A table in two files is an error that names both. The folder is not under
`models/`, because dbt reads every YAML file there as its own.

## Memory and time

- **Only what a selection reads.** `build -s x+`, `simulate -s x+` and `scenarios -s x+` generate only the source
  tables the selected models read: generating a table costs time whatever its rows, and a `simulate` step on 650 tables
  spent 15 seconds on generating alone.
- **Generated volume.** `build` makes a thousandth of each table's `rows_per_day` by default (`--scale 0.001`);
  `history` in the spec (or `--history`) sets how many days there are. `init` and `fit` try models on a few hundred
  rows per table, which is enough to find what fails.
- **DuckDB's memory.** fauxflake gives DuckDB three quarters of what DuckDB would take by itself, so that dbt and the
  machine keep room; `FAUXFLAKE_MEMORY=4GB` sets it, and DuckDB spills to disk past it.
- **Threads.** dbt runs four models at a time; `FAUXFLAKE_THREADS=2` halves the memory a build needs at its peak.
- **A statement that runs away** on invented data (a date spine between two random dates) is stopped after
  `FAUXFLAKE_STATEMENT_TIMEOUT` seconds, and the build goes on.
