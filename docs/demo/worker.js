// The demo's engine, off the page's main thread: Pyodide, the wheels docs/demo/dist holds, and demo.py.
// Messages in: {id, kind: "init" | "generate" | "run", payload}. Out: {id, ok, result | error}, and {progress}.
// (a module worker: this Pyodide loads its engine as an ES module. It is imported once the page asks, so that the
// handler below is in place before the first message arrives)
const PYODIDE = "https://cdn.jsdelivr.net/pyodide/v314.0.8/full/";

let ready = null;
let handle = null;

async function start(base) {
  const say = (text) => postMessage({ progress: text });
  say("Starting Python");
  const { loadPyodide } = await import(PYODIDE + "pyodide.mjs");
  const py = await loadPyodide({ indexURL: PYODIDE });
  say("Loading DuckDB");
  await py.loadPackage(["duckdb", "pyyaml", "numpy", "pyarrow", "micropip",
                        "starlette", "anyio", "sniffio", "idna", "typing-extensions"]);
  say("Installing fauxflake");
  const manifest = await (await fetch(base + "dist/manifest.json")).json();
  py.FS.mkdirTree("/demo/wheels");
  for (const name of manifest.wheels) {
    const bytes = new Uint8Array(await (await fetch(base + "dist/" + name)).arrayBuffer());
    py.FS.writeFile("/demo/wheels/" + name, bytes);
  }
  const shims = await (await fetch(base + "dist/shims.zip")).arrayBuffer();
  py.unpackArchive(shims, "zip", { extractDir: "/demo/shims" });
  py.FS.writeFile("/demo/demo.py", await (await fetch(base + "demo.py")).text());
  await py.runPythonAsync(`
import glob, sys, micropip
await micropip.install(["emfs:" + w for w in sorted(glob.glob("/demo/wheels/*.whl"))], deps=False)
sys.path[:0] = ["/demo/shims", "/demo"]
import demo
`);
  handle = py.globals.get("demo").handle;
  say("Ready");
}

onmessage = async (event) => {
  const { id, kind, payload } = event.data;
  try {
    if (kind === "init") {
      ready = ready || start(payload);
      await ready;
      postMessage({ id, ok: true, result: null });
      return;
    }
    await ready;
    postMessage({ id, ...JSON.parse(handle(kind, payload)) });
  } catch (error) {
    postMessage({ id, ok: false, error: String(error && error.message || error) });
  }
};
