// Browser smoke test, run in Node with the same Pyodide release the site loads.
//
//   uv run python scripts/build_web.py --no-copy   (builds dist/raftsim-*.whl)
//   cd web && npm install && npm run smoke
//
// Loads the wheel into Pyodide, answers web/smoke-requests.json, and requires
// every response to match CPython's byte for byte (scripts/smoke_trace.py).

import { execFileSync } from "node:child_process";
import { readdirSync, readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { loadPyodide } from "pyodide";

const here = dirname(fileURLToPath(import.meta.url));
const root = join(here, "..");
const wheelName = readdirSync(join(root, "dist")).find((f) => /^raftsim-.*\.whl$/.test(f));
if (!wheelName) throw new Error("No wheel in dist/. Run: uv run python scripts/build_web.py --no-copy");

const pyodide = await loadPyodide();
pyodide.unpackArchive(new Uint8Array(readFileSync(join(root, "dist", wheelName))), "wheel");
const api = pyodide.pyimport("raftsim.api");
const python = pyodide.runPython("import sys; sys.version.split()[0]");

const requests = JSON.parse(readFileSync(join(here, "smoke-requests.json"), "utf8"));
const inPyodide = requests.map((r) => api.handle(JSON.stringify(r)));
const inCPython = execFileSync("uv", ["run", "python", "scripts/smoke_trace.py"], { cwd: root, encoding: "utf8" })
  .trimEnd()
  .split(/\r?\n/);

let failures = 0;
requests.forEach((request, i) => {
  if (inPyodide[i] !== inCPython[i]) {
    failures++;
    console.error(`Response ${i} (${request.op}) differs between Pyodide and CPython.`);
  }
});
const events = inPyodide.reduce((n, r) => n + (JSON.parse(r).events?.length ?? 0), 0);
if (failures || inPyodide.length !== inCPython.length) {
  console.error(`FAILED: ${failures} of ${requests.length} responses differ.`);
  process.exit(1);
}
console.log(
  `Pyodide ${pyodide.version} (Python ${python}) loaded ${wheelName} and matched CPython on all ` +
    `${requests.length} responses (${events} trace events).`,
);
