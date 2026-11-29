---
title: Get started
description: Install fauxflake, write a spec for your dbt project, and build it offline.
---

# Get started

## Install

```sh
uv tool install git+https://github.com/mkebiclioglu/fauxflake    # or: pipx install git+https://...
```

fauxflake needs Python 3.12 or later and installs dbt 2.0. A project that still needs dbt-core 1.x runs on it
instead: install `dbt-core` and `dbt-snowflake` in fauxflake's environment in place of `dbt` (the two cannot share
one), and fauxflake uses what is there.

Two extras add what some projects need:

```sh
uv tool install "fauxflake[snowpark] @ git+https://github.com/mkebiclioglu/fauxflake"   # Python models on Snowpark
uv tool install "fauxflake[geo] @ git+https://github.com/mkebiclioglu/fauxflake"        # the H3_* functions
```

## Write the spec

In your dbt project:

```sh
fauxflake init
```

`init` needs no Snowflake access. It reads the project, writes `fauxflake.yml`, and then tries it out: it runs the
models on generated data and builds the project, and what fails teaches the spec (a column a model reads, a value a
filter asks for, a type a function needs). It stops when the project builds, and prints what it learned and what still
fails.

Open `fauxflake.yml` to see what it made. Each source table has a volume and a generator per column; the
[spec reference](spec.md) explains every key, and `fauxflake sample TABLE` prints a few rows of what a table's spec
makes. With the [YAML extension](https://marketplace.visualstudio.com/items?itemName=redhat.vscode-yaml), VS Code checks
the file and completes keys as you type: the first line of the spec points it at the schema.

## Build

```sh
fauxflake build                  # dbt build on generated data
fauxflake build -s my_model+     # any dbt selector
fauxflake build --keep           # and keep the warehouse to look at afterwards
fauxflake query "select status, count(*) from fct_orders group by 1"
```

A test that fails on generated data says one of two things: the model is wrong, or the data lacks a fact production
has (every order has a customer, a status is one of four values). The second kind is stated in the spec, or listed
under `dbt.expected_failures` while you get to it; `init --fit-tests` fits the data to those tests itself.

## Keep it up to date

```sh
fauxflake fit                    # new sources and columns into the spec, keeping your edits
fauxflake check                  # does the spec still cover what the models read?
fauxflake profile --connection prod_readonly   # optional: real volumes and distributions, aggregates only
```

`check` is quick and belongs in CI; `fit` is what you run when it fails. See [In CI](ci.md) for the workflow, and
[Large projects](large-projects.md) when the project has hundreds of sources.

## With a coding agent

In Claude Code, `/plugin install fauxflake --marketplace mkebiclioglu/fauxflake` installs a skill for this: setting
fauxflake up on a project, the facts the spec needs from you (how late rows land, which column is the load time, the
account's time zone), and how to read `init`'s notes, failing tests and drift.
