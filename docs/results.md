---
title: Results
description: fauxflake measured on public dbt projects and against real Snowflake.
---

# Results

Everything here was run; the commands are in the repository.

## It gives Snowflake's answers

| measured | result |
| --- | --- |
| 1,236 queries whose answers were recorded on real Snowflake | 1,235 match; 1 is a known gap (`HLL_ACCUMULATE`'s bytes come from Snowflake's unpublished hash) |
| 36 third-party packages (2,070 models) built here and on Snowflake, compared row for row | 2,037 identical; the other 33 differ where Snowflake's own answer is not fixed: the clock, an order it leaves undefined, `HASH` values, float rounding |
| dbt-snowflake's own functional test suite, run against the emulator | 343 of the 347 tests that pass on Snowflake pass; the other 4 test refusals the emulator does not make (an unknown role or warehouse, a key-pair login) |
| dbt-utils, dbt-expectations, dbt-date, dbt_artifacts, Snowplow and The Tuva Project run against their own test suites | all 2,098 models and tests pass |

**It runs where you are.** A build takes about as long as on an X-Small warehouse (Meltano's 46 models: 27 s here, 29
to 35 s on Snowflake) and costs nothing. It runs on an 8 GB laptop; generating 281 million rows takes 102 seconds
there.

## Public projects, from their code alone

`init` was pointed at public dbt projects written for Snowflake alone: hooks that create functions and procedures,
models that inspect the warehouse while compiling, sources never declared column by column. No configuration and no
access to their data. Measured on dbt-core 1.12 with dbt-snowflake:

| project | models | sources `init` generated | models, seeds and snapshots that build | tests that pass |
| --- | ---: | --- | --- | --- |
| [Meltano squared](https://gitlab.com/meltano/squared) | 46 | 13 tables, 374 columns | 46/46 | 140/161 |
| [dbt-snowflake-monitoring](https://github.com/get-select/dbt-snowflake-monitoring) | 28 | 13 tables, 214 columns | 28/28 | 3/5 |
| [Mattermost](https://github.com/mattermost/mattermost-data-warehouse), legacy `snowflake-dbt` | 249 | 646 tables, 3,342 columns | 249/249 | 17/18 |
| [Mattermost](https://github.com/mattermost/mattermost-data-warehouse), `mattermost-analytics` | 274 | 563 tables, 7,994 columns | 274/274 | 449/460 |
| [GitLab analytics](https://gitlab.com/gitlab-data/analytics) | 2,912 | 1,096 tables, 18,486 columns | 3,046/3,046 | 4,761/5,036 |
| [Flipside NEAR](https://github.com/FlipsideCrypto/near-models-archive) | 64 | 7 tables, 38 columns | 17 or 18 of 64 | 52 or 53 of 469 |

Failing tests state facts about production data (row counts, values that must appear, freshness) and are listed by
`init`; `--fit-tests` fits the data to them. Flipside's models nest each model's query tag inside the next one's; past
2,000 characters Snowflake refuses the tag, and so does the emulator. GitLab's spec was made by `init` and then
`fauxflake fit`; of its tests, 29 stop with an error instead of failing: 8 name columns their models rename (on
Snowflake too), and 21 read columns and views fauxflake has been fixed for since, not yet measured again.

On dbt 2.0.13, the same projects migrated with dbt Labs' `dbt-autofix` (`deprecations --all`, then
`packages --force-upgrade`), from an empty spec with `init --split` (every spec file checked against the schema, and
`check`, `sample` and `repro` run on each):

| project | models, seeds and snapshots that build | tests that pass |
| --- | --- | --- |
| Meltano squared | 46/46 | 140/161 |
| dbt-snowflake-monitoring | 28/28 | 3/5 |
| Mattermost, legacy `snowflake-dbt` | 249/249 | 17/18 |
| Mattermost, `mattermost-analytics` | 274/274 | 444 or 445 of 460 |
| [The Tuva Project](https://github.com/tuva-health/tuva) | 662/662 | 453/453 |
| GitLab analytics | 3,039/3,046 | 4,755/5,023 |
| Flipside NEAR | 63 of 64 | 61 of 469 |

GitLab's spec was fitted from the dbt-core one with `fauxflake fit` (4 h 23 min, 30 GB of memory at the peak); a
plain `fauxflake build` of it then takes 45 minutes. Of its 7 models that do not build, 6 follow the seventh, which
dbt 2.0 renders differently from dbt-core: it passes `quote_identifiers = TRUE` to `dbt_utils.pivot`, which dbt-core's
Jinja reads as undefined (so the pivot's columns are not quoted) and dbt 2.0 reads as true. The columns are then quoted
in lower case, and the model's unquoted names for them do not match, on Snowflake too. Ephemeral models are not
counted. [jaffle-shop](https://github.com/mkebiclioglu/fauxflake/tree/main/examples/jaffle-shop), which needs dbt 2.0,
builds in full (13 models, 27 of 27 data tests and 3 unit tests).

## The same rows on both engines

`fauxflake parity` built each project on the emulator and on a real Snowflake account from the same generated rows
and compared every model:

| project | models compared | identical | undetermined (ties, on Snowflake too) | differences |
| --- | ---: | ---: | ---: | ---: |
| [GitLab analytics](https://gitlab.com/gitlab-data/analytics) | 1,980 | 1,953 | 26 | 1, the comparison's own memory limit on a 1,332-column table; compared alone: identical |
| [The Tuva Project](https://github.com/tuva-health/tuva) | 535 | 512 | 23 | 0 |
| Mattermost, `mattermost-analytics` | 266 | 242 | 24 | 0 |
| [datavault4dbt demo](https://github.com/ScalefreeCOM/datavault4dbt-snowflake-demo) | 45 | 45 | 0 | 0 |
| Meltano squared | 42 | 42 | 0 | 0 |
| [dbt-snowflake-evaluator](https://github.com/infinitelambda/dbt-snowflake-evaluator) | 35 | 34 | 1 | 0 |
| dbt-snowflake-monitoring | 27 | 22 | 5 | 0 |
| Flipside NEAR | 16 | 16 | 0 | 0 |

A model is undetermined when its rows depend on how tied rows are ordered (`ROW_NUMBER()`, `LAG`, `ARRAY_AGG` without
`WITHIN GROUP`): Snowflake itself gives other rows from one run to the next.

## How each line was measured

**Answers recorded from Snowflake.** [`conformance/cases.yml`](https://github.com/mkebiclioglu/fauxflake/blob/main/conformance/cases.yml)
holds 1,236 small queries, among them one call of each signature of Snowflake's built-in functions, recorded in UTC.
`fauxflake conformance --connection <name>` runs them on real Snowflake and stores the answers; CI replays them against
the emulator with no Snowflake access. A case that stops matching fails CI.

**Packages built twice.** 36 packages that ship seed data (Fivetran's, Snowplow's, dbt-audit-helper and dbt-codegen)
were built on the emulator and on a real account, and every model compared row for row
(`scripts/selftest.py <project> --snowflake <connection>`).

??? info "The 36 packages"

    | package | models | identical | where the rest differ |
    | --- | --- | --- | --- |
    | Ad Reporting | 331 | 329 | `LISTAGG` without `ORDER BY` |
    | Shopify | 211 | 206 | `LISTAGG` order (4), float rounding of a summed id (1) |
    | HubSpot | 167 | 167 | |
    | QuickBooks | 96 | 95 | a running balance over rows whose order ties |
    | NetSuite | 93 | 93 | |
    | Greenhouse | 84 | 84 | |
    | Zendesk | 76 | 73 | durations measured up to now |
    | Pendo | 68 | 68 | |
    | Stripe | 63 | 63 | |
    | Lever | 53 | 53 | |
    | Zuora | 53 | 53 | |
    | Snowplow unified | 51 | 50 | one staging model of JSON context documents |
    | Iterable | 49 | 49 | |
    | Recurly | 49 | 49 | |
    | Jira | 48 | 41 | `LISTAGG` order (4), durations measured up to now (3) |
    | Xero | 43 | 41 | float rounding (1), a pivot whose column order ties (1) |
    | Intercom | 42 | 42 | |
    | Recharge | 40 | 40 | |
    | Marketo | 40 | 40 | |
    | Qualtrics | 40 | 40 | |
    | Google Ads | 39 | 39 | |
    | GitHub | 37 | 31 | durations measured up to now |
    | Mailchimp | 33 | 33 | |
    | dbt-audit-helper | 30 | 25 | `HASH` values (1), the clock (2), models whose unit tests fail on Snowflake too (2) |
    | Asana | 28 | 28 | |
    | Workday | 27 | 27 | |
    | LinkedIn Ads | 25 | 25 | |
    | Facebook Ads | 24 | 24 | |
    | Salesforce | 24 | 24 | |
    | Sage Intacct | 23 | 23 | |
    | Fivetran Platform | 22 | 22 | |
    | Twilio | 20 | 20 | |
    | Klaviyo | 18 | 18 | |
    | Amplitude | 8 | 7 | the clock |
    | dbt-codegen | 8 | 8 | |
    | Mixpanel | 7 | 7 | |

**Packages that test themselves.** dbt-utils (237), dbt-expectations (169), dbt-date (73), dbt_artifacts (136),
Snowplow (234) and The Tuva Project's integration project (1,249: its seeds load from S3 with `COPY INTO`) pass in full.
