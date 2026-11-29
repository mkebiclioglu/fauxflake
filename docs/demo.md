---
title: Try it
description: Generate a table from a fauxflake spec and run Snowflake SQL on it, in your browser.
hide: [navigation, toc]
---

# Try it in your browser

Write a spec for a table, generate it, and query it with Snowflake SQL. Everything runs on this page: fauxflake's
generator and its Snowflake translation, in Python compiled to WebAssembly ([Pyodide](https://pyodide.org)), on
DuckDB. Nothing is sent anywhere, and there is no Snowflake account behind it.

<div class="ff-demo" id="ff-demo" markdown="0">
  <div class="ff-demo-status" id="ff-status">Loading Python and DuckDB (about 40 MB, once)...</div>
  <div class="ff-demo-grid">
    <div class="ff-pane">
      <div class="ff-pane-head">
        <span>fauxflake.yml</span>
        <label>Example <select id="ff-preset">
          <option value="orders">Orders</option>
          <option value="events">Events with JSON</option>
        </select></label>
      </div>
      <textarea class="ff-editor" id="ff-spec" spellcheck="false" aria-label="The spec"></textarea>
      <div class="ff-pane-foot">
        <button class="ff-run" id="ff-generate" disabled>Generate</button>
        <span class="ff-generated" id="ff-generated"></span>
      </div>
    </div>
    <div class="ff-pane">
      <div class="ff-pane-head"><span>Snowflake SQL</span><span class="ff-hint">Ctrl+Enter runs it</span></div>
      <div class="ff-chips" id="ff-chips"></div>
      <textarea class="ff-editor ff-sql" id="ff-sql" spellcheck="false" aria-label="The query"></textarea>
      <div class="ff-pane-foot">
        <button class="ff-run" id="ff-query" disabled>Run</button>
        <span class="ff-hint" id="ff-where"></span>
      </div>
    </div>
  </div>
  <div class="ff-result" id="ff-result"></div>
</div>

<script src="../demo/queries.js"></script>
<script src="../demo/demo.js"></script>

## What you are looking at

- **The spec** describes a source table: how many rows a day, how late they arrive, and a generator for each column.
  The [spec reference](spec.md) explains every key. In a real project `fauxflake init` writes it for you, from your dbt
  code.
- **The data** is a deterministic function of the spec: the same spec gives the same rows, here and in CI. The clock
  stands at the end of the history, so `CURRENT_DATE` is that day and rows that would land later are not there yet.
- **The SQL** is Snowflake's dialect, with Snowflake's answers: `10/4` is `2.500000`, an unnamed column is called
  `COUNT(*)`, a JSON `null` is not SQL `NULL`. Open "What DuckDB ran" under a result to see the translation.

!!! note "The browser build"
    This page runs DuckDB 1.5, the version Pyodide ships; the `fauxflake` command runs DuckDB 2.0. All but about
    fifteen of the 1,235 answers recorded on Snowflake match here as well (the `H3_*` functions are not in the browser
    build). To run your own project, [install fauxflake](getting-started.md).
