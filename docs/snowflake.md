---
title: Snowflake coverage
description: What Snowflake fauxflake speaks, and where it differs.
---

# What Snowflake it speaks

| | locally |
| --- | --- |
| **SQL** | Snowflake's dialect and its answers: number scale and rounding, NULL ordering, implicit conversions, time zones, `QUALIFY`, `PIVOT`, `LATERAL FLATTEN`, `ASOF JOIN`, `CONNECT BY`, lateral column aliases, `GENERATOR`, `RESULT_SCAN`; unnamed columns are named as Snowflake names them (`COUNT(*)`, `A+1`) |
| **Semi-structured data** | `VARIANT`, `OBJECT`, `ARRAY` and `MAP` with path access, `FLATTEN`, and the object, array and map functions |
| **Vectors and geospatial** | `VECTOR(FLOAT, n)` and `VECTOR(INT, n)` with the `VECTOR_*` distance and aggregate functions; `GEOGRAPHY` and `GEOMETRY` from WKT, EWKT, GeoJSON and WKB with Snowflake's spherical (S2) and planar measures, predicates and constructors; the `H3_*` functions (`pip install "fauxflake[geo]"`) |
| **Types as Snowflake describes them** | the `VARCHAR(n)` a `CREATE ... AS SELECT` or a view derives (`'initial'` is `VARCHAR(7)`, `a \|\| b` adds the lengths), collations kept through queries and shown by `DESCRIBE`, `SHOW COLUMNS` and `GET_DDL`, `ALTER COLUMN ... SET DATA TYPE` allowed and refused as Snowflake does |
| **dbt** | tables, views, incremental models (`merge`, `delete+insert`, `append`), snapshots, seeds, ephemeral models, tests, unit tests, hooks, packages, `persist_docs`, `grants`, dynamic tables, secure and materialized views |
| **Python models** | Snowpark sends its SQL here, so a Python model runs like a SQL one (`pip install "fauxflake[snowpark]"`); models that only use `session.sql`, `session.table` and pandas need no extra |
| **Functions** | SQL functions and SQL table functions become macros; Python functions run as written; JavaScript functions run in an embedded engine |
| **Procedures** | Snowflake Scripting (variables, `IF`, `CASE`, loops, cursors, `RESULTSET`, `EXECUTE IMMEDIATE`, exception handlers), JavaScript with the `snowflake` API, Python with a session; `CALL`, anonymous blocks and anonymous procedures |
| **Streams** | show the rows inserted and deleted since they were last consumed; a DML statement that reads one consumes it |
| **Tasks** | stored with their schedule and predecessors; `EXECUTE TASK` runs one and its resumed children; `simulate` runs the scheduled ones at every step |
| **Masking and row access policies** | applied wherever the table is read, for the current role (`USE ROLE`, or `dbt: {role: ...}` in the spec) |
| **Loading** | `COPY INTO` from S3, GCS, Azure or HTTPS with `PATTERN` and `FILES`; internal stages and file formats; external table definitions; pipes and alerts, stored and run on demand |
| **Other statements that change things** | sequences, `CLONE` of tables and schemas, `SWAP WITH`, `MERGE`, `INSERT OVERWRITE` |
| **System views and functions** | `INFORMATION_SCHEMA`; `ACCOUNT_USAGE` and `ORGANIZATION_USAGE` as generated sources with their real columns; table functions such as `TASK_HISTORY()` with the right columns and no rows |
| **Transactions** | `BEGIN`, `COMMIT`, `ROLLBACK`: DML and `MERGE` roll back, DDL commits the open transaction, and a statement that fails leaves it open |
| **Tags** | `CREATE TAG` with allowed values, `SET TAG` and `UNSET TAG` on objects and columns, `SHOW TAGS`, `TAG_REFERENCES`, `TAG_REFERENCES_ALL_COLUMNS` and `SYSTEM$GET_TAG`, with inheritance from schema and database |
| **The account** | `CREATE`, `ALTER` and `DROP` of warehouses, resource monitors, network policies and roles; a `GRANT` to a role the account lacks fails once its roles are described; `ALTER ACCOUNT SET`; `SHOW PARAMETERS` at every scope with Snowflake's defaults; every account-level `SHOW` with the columns a real account returns |
| **Constraints** | `PRIMARY KEY`, `UNIQUE` and `FOREIGN KEY`, inline or added by `ALTER TABLE`, with `RELY`/`NORELY`, kept and never enforced (as on Snowflake: only `NOT NULL` is); `SHOW PRIMARY`/`UNIQUE`/`IMPORTED`/`EXPORTED KEYS`; the `INFORMATION_SCHEMA` views for them |
| **Tables and their metadata** | `SHOW TABLES / OBJECTS / VIEWS` with Snowflake's columns, `INFORMATION_SCHEMA.TABLES` with exact row counts, `GET_DDL`, comments, `CLONE`, `COPY GRANTS`, grants kept and shown; dynamic tables refreshed on create, on `ALTER ... REFRESH` and when their lag has passed |
| **Sessions** | the parameters a client logs in with and `ALTER SESSION SET` / `UNSET` are kept and shown by `SHOW PARAMETERS`; `USE WAREHOUSE` |
| **Staged files** | `SELECT $1, METADATA$FILENAME FROM @stage/path (FILE_FORMAT => ..., PATTERN => ...)`, as Snowpark's `session.read` uses it |
| **Accepted, with nothing to act on** | clustering keys, warehouse sizes |

When the emulator does not know a statement it fails at once with a message that starts with `fauxflake emulator:`.
It does not hang and it does not pass silently.

## Limits

- **`HASH()` returns different numbers.** The algorithm is Snowflake's own and unpublished. The values are stable and
  well distributed, which is what joins and sampling need. An `HLL_ACCUMULATE` state holds registers of that hash, so
  its bytes differ too; its layout, and the estimates `HLL_ESTIMATE` and `APPROX_COUNT_DISTINCT` make from it, are
  Snowflake's.
- **`APPROX_PERCENTILE` over tens of thousands of values** is close to Snowflake's rather than equal: Snowflake builds
  parts of its t-digest in parallel and merges them. Below that the state and the answers are Snowflake's.
- **The account's time zone is UTC** (Snowflake's default is `America/Los_Angeles`) unless the spec names yours:
  `account: {parameters: {TIMEZONE: America/New_York}}`. `ALTER SESSION SET TIMEZONE` changes it for the session as on
  Snowflake.
- **Timestamps are held to the microsecond.** A value with nanoseconds keeps six digits of them (`FF9` writes the last
  three as 0); `DATEADD(nanosecond, ...)` on a `TIMESTAMP_NTZ` keeps all nine.
- **Where Snowflake leaves an order undefined** (`LISTAGG` without `ORDER BY`, ties in a window) the two engines pick
  differently.
- **Time travel keeps history only for tables read with `AT` or `BEFORE`** (from that statement on), or listed under
  `time_travel` in the spec (from the start).
- **A transaction that writes to two databases is not isolated** from other sessions until it ends. `COMMIT` and
  `ROLLBACK` treat it as one, as Snowflake does.
- **External functions, and Java or Scala handlers, return NULL** with a warning: they call services or runtimes that
  are not here. A Python function whose packages are not installed does the same. Give them a stand-in under `udfs`.
- **Cortex AI functions are not emulated.** `AI_COMPLETE`, `SNOWFLAKE.CORTEX.*` and the like call Snowflake's models;
  give them a stand-in under `udfs`.
- **Geospatial overlays are missing**: `ST_BUFFER`, `ST_SIMPLIFY`, `ST_UNION_AGG`, `ST_INTERSECTION` and
  `ST_DIFFERENCE` fail with a clear error.
- **`SYSTEM$TYPEOF` and `COLLATION()` are missing.**
- **A `CREATE ... AS SELECT` of a number literal is `NUMBER(38,0)`** where Snowflake derives the precision (`1 as id`
  is `NUMBER(1,0)` there). Text lengths are derived as Snowflake derives them.
- **Unknown roles and warehouses are accepted** (`USE ROLE nobody` succeeds) until the spec's `account:` lists them;
  key-pair and OAuth logins are accepted without checking the key.
- **It may accept SQL Snowflake refuses when it compiles.** Text given to `DATE_TRUNC`, `EXTRACT` and `LAST_DAY` is
  refused as on Snowflake; other type checks may be missing. A cheap stage on Snowflake closes this:
  `dbt build --empty --select state:modified+` type-checks changed models and scans no rows.
- **It says nothing about performance or cost.** Query plans, pruning and warehouse sizing cannot be learned from
  DuckDB.
- **Generated data knows what the spec knows.** Columns are sampled independently unless the spec ties them together,
  and a business rule the SQL never states is not in the data.

## Security

- CI needs no Snowflake credentials. The dbt profile fauxflake generates points at `127.0.0.1`.
- `init`, `fit` and `sample` never connect to Snowflake. Only `profile`, `parity` and `conformance --connection` do,
  and only when you run them.
- The spec holds aggregates only. `profile` records a categorical value only if at least `--k-anonymity` rows share it
  (default 50) and never reads high-cardinality columns.
- Python and JavaScript in the project (functions, procedures, Python models) run on the machine that runs fauxflake,
  with its permissions, as dbt macros already do.
- `COPY INTO` from cloud storage reads the URL the project names. A private bucket uses the credentials in the
  environment; `locations` in the spec points it at local files instead.
