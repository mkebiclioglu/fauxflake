---
title: In CI
description: Run fauxflake on every pull request with its GitHub Action.
---

# In CI

fauxflake needs no secrets in CI: the dbt profile it writes points at `127.0.0.1`. The GitHub Action installs it and
runs one command:

```yaml
- uses: actions/checkout@v7
  with: {fetch-depth: 0}
- uses: mkebiclioglu/fauxflake@v0.6.1
  with: {command: check}      # the spec still covers what the models read
- uses: mkebiclioglu/fauxflake@v0.6.1
  with: {command: build}
- uses: mkebiclioglu/fauxflake@v0.6.1
  with: {command: simulate, args: --days 14}
```

| input | meaning |
| --- | --- |
| `command` | the fauxflake command: `build`, `check`, `simulate`, `scenarios`, `diff` and so on |
| `args` | what follows it, such as `--days 14` or `-s my_model+` |
| `project-dir` | the dbt project, if it is not the repository's root |

Elsewhere (GitLab CI, Buildkite, a Makefile) install it with `uv tool install` or `pipx` and run the same commands:
nothing in fauxflake depends on GitHub.

## A complete pull request workflow

[`examples/jaffle-shop`](https://github.com/mkebiclioglu/fauxflake/tree/main/examples/jaffle-shop) is dbt Labs'
jaffle-shop set up this way, with a complete pull request workflow
([`dbt-ci.yml`](https://github.com/mkebiclioglu/fauxflake/blob/main/examples/jaffle-shop/.github/workflows/dbt-ci.yml):
spec check, build, simulation, scenarios, and the data diff posted as a comment) and an optional weekly one
([`refresh-profile.yml`](https://github.com/mkebiclioglu/fauxflake/blob/main/examples/jaffle-shop/.github/workflows/refresh-profile.yml))
that measures production again and opens a pull request with what moved. fauxflake's own CI runs it on every push.

## What it does not replace

fauxflake may accept SQL that Snowflake refuses when it compiles, and it says nothing about performance or cost. A
cheap stage on Snowflake closes the first gap: `dbt build --empty --select state:modified+` type-checks the changed
models and scans no rows. See [Snowflake coverage](snowflake.md#limits) for the rest.
