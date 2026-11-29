---
title: fauxflake
description: Your dbt-on-Snowflake project, built and tested on your laptop and in CI, with no Snowflake.
hide: [navigation, toc]
---

<div class="ff-hero" markdown>

# Your dbt-on-Snowflake project, built and tested with no Snowflake

<p class="ff-lead">dbt talks to a Snowflake endpoint on 127.0.0.1, DuckDB does the work, and the answers are
Snowflake's. The source tables are generated from a spec that fauxflake writes by reading your SQL. CI needs no
credentials, no production rows leave the warehouse, and nothing costs credits.</p>

[Try it in your browser](demo.md){ .md-button .md-button--primary }
[Get started](getting-started.md){ .md-button }
[GitHub](https://github.com/mkebiclioglu/fauxflake){ .md-button }

<div class="ff-install" markdown>

```sh
uv tool install git+https://github.com/mkebiclioglu/fauxflake
cd your-dbt-project && fauxflake init
```

</div>
</div>

<div class="ff-stats" markdown="0">
  <div class="ff-stat"><b>1,235 / 1,236</b><span>queries answer as recorded on real Snowflake</span></div>
  <div class="ff-stat"><b>2,037 / 2,070</b><span>package models identical to Snowflake, row for row</span></div>
  <div class="ff-stat"><b>3,046 / 3,046</b><span>GitLab's models, seeds and snapshots build, from its code alone</span></div>
  <div class="ff-stat"><b>0</b><span>credentials, warehouses and credits CI needs</span></div>
</div>

<div class="ff-cards" markdown="0">
  <div class="ff-card"><h3>Zero config</h3><p><code>init</code> reads the project, generates sources that fit it,
  and keeps running it until it builds. Public projects of 46 to 3,000 models needed no hand edits.</p></div>
  <div class="ff-card"><h3>Snowflake's answers, measured</h3><p>Number scale and rounding, NULL ordering, implicit
  conversions, VARIANT, time zones: each correction is pinned by an answer recorded on Snowflake.</p></div>
  <div class="ff-card"><h3>More than a build</h3><p>What a change does to the rows (<code>diff</code>), why a model is
  empty (<code>why</code>), whether an incremental model drifts (<code>simulate</code>), and bad days
  (<code>scenarios</code>).</p></div>
  <div class="ff-card"><h3>Your project, unchanged</h3><p>dbt 2.0 or dbt-core with dbt-snowflake, packages, hooks,
  Python models, procedures, streams and tasks: the project runs as it does on an account.</p></div>
</div>

## From nothing but the code

`init` needs no Snowflake access. Pointed at [Meltano's dbt project](https://gitlab.com/meltano/squared), it prints
what it read and learned, then writes `fauxflake.yml`:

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

Tests that state facts about production data fail on invented data. They are reported, never hidden, and the spec is
where you state those facts (or `init --fit-tests` fits the data to them).

## How it works

```mermaid
flowchart LR
    project["your dbt project<br/>(unchanged)"] --> adapter["dbt 2.0<br/>(or dbt-core + dbt-snowflake)"]
    adapter -- "Snowflake's wire protocol" --> endpoint["fauxflake<br/>127.0.0.1"]
    endpoint --> translate["Snowflake SQL, objects,<br/>scripting to DuckDB<br/>with Snowflake's answers"]
    translate --> duck[("DuckDB")]
    spec["fauxflake.yml"] --> gen["generator:<br/>deterministic history"] --> duck
```

- **The endpoint** speaks the protocol the Snowflake connector uses, so dbt, Snowpark and any client connect as they
  would to an account.
- **The translation** rewrites each statement into DuckDB and corrects every place where DuckDB's answer differs from
  Snowflake's. Statements about objects (functions, procedures, streams, tasks, policies, stages, tags) are carried
  out by the emulator itself.
- **The generator** makes the whole history a deterministic function of `(seed, table, column, row number)`. The
  warehouse at simulated time `T` holds the rows loaded by `T`, so moving the clock forward brings late, duplicated and
  out-of-order data the way a real loader does.

## What you do with it

| when | command |
| --- | --- |
| Starting out | `fauxflake init` writes the spec and fits it until the project builds |
| While editing a model | `fauxflake dev` rebuilds on save and shows what changed against your last commit |
| Before pushing | `fauxflake build` (any dbt selector works: `fauxflake build -s my_model+`) |
| A model came out wrong | `fauxflake build --keep`, then `fauxflake query "select ..."` |
| A model came out empty | `fauxflake why my_model` names the join or filter where its rows stop |
| Reviewing a pull request | `fauxflake diff --base origin/main` shows which rows a change alters |
| Incremental models and snapshots | `fauxflake simulate --days 14` lets time pass, then compares with a full refresh |
| The project grew | `fauxflake fit` adds new sources and columns to the spec and keeps your edits |

Every command is described under [Commands](commands.md); the measurements behind the numbers above are under
[Results](results.md).
