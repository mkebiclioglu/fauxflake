// The site's browser demo, run under Node with the same Pyodide the page loads: every example spec is generated and
// every example query run, and the answers a few of them must give are checked. The site's workflow runs it before it
// publishes. Run `uv run python scripts/build_demo.py` first, and install pyodide (see docs/development.md):
//
//     node scripts/demo_smoke.mjs [directory holding node_modules/pyodide]
import fs from "node:fs";
import path from "node:path";
import { createRequire } from "node:module";
import { fileURLToPath } from "node:url";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const demo = path.join(root, "docs", "demo");
const modules = path.resolve(process.argv[2] || demo);
// (an error inside Pyodide prints its whole minified source: the message is what matters)
process.on("uncaughtException", (e) => { console.log("ERROR " + String((e && e.message) || e).slice(-3000)); process.exit(2); });
const { loadPyodide } = createRequire(path.join(modules, "noop.js"))("pyodide");

const window = {};
new Function("window", fs.readFileSync(path.join(demo, "queries.js"), "utf8"))(window);
const worker = fs.readFileSync(path.join(demo, "worker.js"), "utf8");
const packages = JSON.parse(worker.match(/loadPackage\((\[[\s\S]*?\])\)/)[1].replace(/'/g, '"'));

const started = Date.now();
const py = await loadPyodide();
await py.loadPackage(packages);
const manifest = JSON.parse(fs.readFileSync(path.join(demo, "dist", "manifest.json"), "utf8"));
py.FS.mkdirTree("/demo/wheels");
for (const name of manifest.wheels) py.FS.writeFile("/demo/wheels/" + name, fs.readFileSync(path.join(demo, "dist", name)));
py.unpackArchive(new Uint8Array(fs.readFileSync(path.join(demo, "dist", "shims.zip"))), "zip", { extractDir: "/demo/shims" });
py.FS.writeFile("/demo/demo.py", fs.readFileSync(path.join(demo, "demo.py"), "utf8"));
await py.runPythonAsync(`
import glob, sys, micropip
await micropip.install(["emfs:" + w for w in sorted(glob.glob("/demo/wheels/*.whl"))], deps=False)
sys.path[:0] = ["/demo/shims", "/demo"]
import demo
`);
const handle = py.globals.get("demo").handle;
const ask = (kind, payload) => JSON.parse(handle(kind, payload));
console.log(`ready in ${((Date.now() - started) / 1000).toFixed(1)}s`);

let failed = 0;
const fail = (what) => { failed++; console.log("FAIL " + what); };
for (const [preset, queries] of Object.entries(window.FF_QUERIES)) {
  const made = ask("generate", fs.readFileSync(path.join(demo, "presets", preset + ".yml"), "utf8"));
  if (!made.ok) { fail(`${preset}: ${made.error}`); continue; }
  console.log(`${preset}: ${made.result.tables.map((t) => `${t.name} ${t.rows} rows`).join(", ")} in ${made.result.seconds}s`);
  for (const [label, sql] of queries) {
    const answer = ask("run", sql);
    if (!answer.ok) { fail(`${preset} / ${label}: ${answer.error}`); continue; }
    if (!answer.result.rows.length) fail(`${preset} / ${label}: no rows`);
    console.log(`  ok  ${label}: ${answer.result.rows.length} row(s), columns ${answer.result.columns.map((c) => `${c.name} ${c.type}`).join(", ")}`);
    if (label === "Snowflake's numbers") {
      const [a, b, c] = answer.result.rows[0];
      if (a !== "2.500000" || b !== "0.333333" || c !== "3") fail(`Snowflake's numbers: ${answer.result.rows[0]}`);
    }
  }
}
const wrong = ask("run", "select nope from events");  // (the last example spec's table)
if (wrong.ok || !/invalid identifier/.test(wrong.error)) fail(`an unknown column: ${JSON.stringify(wrong)}`);
const bad = ask("generate", "tables: [");
if (bad.ok || !/YAML/.test(bad.error)) fail(`a spec that is not YAML: ${JSON.stringify(bad)}`);
console.log(failed ? `${failed} failure(s)` : `all passed in ${((Date.now() - started) / 1000).toFixed(1)}s`);
process.exit(failed ? 1 : 0);
