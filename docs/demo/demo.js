// The live demo's page side: the editors, the example queries, and the results table. The work happens in
// worker.js (Pyodide), so the page stays responsive while DuckDB generates and queries.
(function () {
  const root = document.getElementById("ff-demo");
  if (!root) return;
  const base = new URL(".", document.currentScript.src).href;  // (where demo.js, worker.js and dist/ are)

  const QUERIES = window.FF_QUERIES;  // (queries.js)

  const $ = (id) => document.getElementById(id);
  const status = $("ff-status"), spec = $("ff-spec"), sql = $("ff-sql"), result = $("ff-result");
  const generateButton = $("ff-generate"), queryButton = $("ff-query"), preset = $("ff-preset");
  let generated = false;

  const worker = new Worker(base + "worker.js", { type: "module" });
  worker.onerror = (event) => { status.textContent = "The demo could not start: " + (event.message || "its worker failed to load"); };
  let nextId = 0;
  const waiting = new Map();
  worker.onmessage = (event) => {
    const message = event.data;
    if (message.progress) { status.textContent = message.progress + "..."; return; }
    const done = waiting.get(message.id);
    waiting.delete(message.id);
    if (done) done(message);
  };
  const ask = (kind, payload) => new Promise((resolve) => {
    const id = ++nextId;
    waiting.set(id, resolve);
    worker.postMessage({ id, kind, payload });
  });

  function chips(name) {
    const holder = $("ff-chips");
    holder.textContent = "";
    for (const [label, text] of QUERIES[name]) {
      const chip = document.createElement("button");
      chip.className = "ff-chip";
      chip.textContent = label;
      chip.onclick = () => { sql.value = text; if (generated) run(); };
      holder.appendChild(chip);
    }
    sql.value = QUERIES[name][0][1];
  }

  async function loadPreset(name) {
    spec.value = await (await fetch(base + "presets/" + name + ".yml")).text();
    chips(name);
  }

  function showError(text) {
    result.textContent = "";
    const box = document.createElement("div");
    box.className = "ff-error";
    box.textContent = text;
    result.appendChild(box);
  }

  async function generate() {
    generateButton.disabled = queryButton.disabled = true;
    $("ff-generated").textContent = "generating...";
    const answer = await ask("generate", spec.value);
    generateButton.disabled = false;
    if (!answer.ok) {
      $("ff-generated").textContent = "";
      generated = false;
      showError(answer.error);
      return;
    }
    generated = true;
    queryButton.disabled = false;
    const r = answer.result;
    const rows = r.tables.reduce((n, t) => n + t.rows, 0);
    $("ff-generated").textContent = `${rows.toLocaleString()} rows in ${r.seconds}s`;
    $("ff-where").textContent = `${r.tables.map((t) => t.name).join(", ")}  ·  today is ${r.now.slice(0, 10)}`;
    await run();
  }

  async function run() {
    if (!generated) return;
    queryButton.disabled = true;
    const answer = await ask("run", sql.value);
    queryButton.disabled = false;
    if (!answer.ok) { showError(answer.error); return; }
    render(answer.result);
  }

  function render(r) {
    result.textContent = "";
    const meta = document.createElement("div");
    meta.className = "ff-result-meta";
    meta.textContent = `${r.rows.length}${r.more ? "+" : ""} row${r.rows.length === 1 ? "" : "s"} in ${r.seconds}s` +
      (r.statements > 1 ? `, the last of ${r.statements} statements` : "");
    result.appendChild(meta);
    const wrap = document.createElement("div");
    wrap.className = "ff-table-wrap";
    const table = document.createElement("table");
    table.className = "ff-table";
    const head = table.createTHead().insertRow();
    // (the connector's names for Snowflake's types, as the worksheet shows them)
    const TYPES = { FIXED: "NUMBER", REAL: "FLOAT", TEXT: "VARCHAR" };
    const numeric = r.columns.map((c) => /^(FIXED|REAL)$/.test(c.type || ""));
    for (const c of r.columns) {
      const th = document.createElement("th");
      th.textContent = c.name;
      if (c.type) { const small = document.createElement("small"); small.textContent = TYPES[c.type] || c.type; th.appendChild(small); }
      head.appendChild(th);
    }
    const body = table.createTBody();
    for (const row of r.rows) {
      const tr = body.insertRow();
      row.forEach((value, i) => {
        const td = tr.insertCell();
        if (value === null) { td.textContent = "NULL"; td.className = "ff-null"; }
        else { td.textContent = value; td.title = value; if (numeric[i]) td.className = "ff-num"; }
      });
    }
    wrap.appendChild(table);
    result.appendChild(wrap);
    if (r.duckdb) {
      const details = document.createElement("details");
      details.className = "ff-duck";
      const summary = document.createElement("summary");
      summary.textContent = "What DuckDB ran";
      const pre = document.createElement("pre");
      const code = document.createElement("code");
      code.textContent = r.duckdb;
      pre.appendChild(code);
      details.append(summary, pre);
      result.appendChild(details);
    }
  }

  for (const editor of [spec, sql]) {
    editor.addEventListener("keydown", (event) => {
      if (event.key === "Tab" && !event.shiftKey) {
        event.preventDefault();
        const { selectionStart: a, selectionEnd: b } = editor;
        editor.setRangeText("  ", a, b, "end");
      } else if (event.key === "Enter" && (event.ctrlKey || event.metaKey)) {
        event.preventDefault();
        (editor === spec ? generate : run)();
      }
    });
  }
  generateButton.onclick = generate;
  queryButton.onclick = run;
  preset.onchange = async () => { await loadPreset(preset.value); if (!generateButton.disabled) generate(); };

  loadPreset("orders");
  ask("init", base).then((answer) => {
    if (!answer.ok) { status.textContent = "Could not start: " + answer.error; return; }
    status.textContent = "Ready. Everything below runs in this tab.";
    status.classList.add("ff-ready");
    generateButton.disabled = false;
    generate();
  });
})();
