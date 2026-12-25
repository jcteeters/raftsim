// Runs raftsim in Pyodide, off the page's main thread. A module worker:
// Pyodide 314 doesn't run in classic workers, so start it with
// new Worker(url, { type: "module" }).
//
// The site serves this file next to the wheel and build.json, copied there by
// scripts/build_web.py. It holds no simulation logic: it loads Python, unpacks
// the wheel and passes JSON strings to raftsim.api.handle.
//
// Messages in:   { type: "call", id, request }   request: the JSON string handle() takes
// Messages out:  { type: "progress", stage }      stage: "python" | "raftsim"
//                { type: "ready", python, pyodide }
//                { type: "result", id, response } response: the JSON string handle() returns
//                { type: "failed", message }

const PYODIDE_VERSION = "314.0.8";
const INDEX_URL = `https://cdn.jsdelivr.net/pyodide/v${PYODIDE_VERSION}/full/`;

let handle = null;
const waiting = [];

function answer({ id, request }) {
  self.postMessage({ type: "result", id, response: handle(request) });
}

async function fetchOk(url, init) {
  const response = await fetch(url, init);
  if (!response.ok) throw new Error(`${url} answered ${response.status}`);
  return response;
}

async function start() {
  try {
    self.postMessage({ type: "progress", stage: "python" });
    const { loadPyodide } = await import(`${INDEX_URL}pyodide.mjs`);
    const pyodide = await loadPyodide({ indexURL: INDEX_URL });

    self.postMessage({ type: "progress", stage: "raftsim" });
    const build = await (await fetchOk("build.json", { cache: "no-cache" })).json();
    const wheel = await (await fetchOk(`${build.wheel}?v=${build.commit}`)).arrayBuffer();
    pyodide.unpackArchive(wheel, "wheel");
    const api = pyodide.pyimport("raftsim.api");
    handle = (request) => api.handle(request);

    const python = pyodide.runPython("import sys; sys.version.split()[0]");
    self.postMessage({ type: "ready", python, pyodide: pyodide.version });
    for (const call of waiting.splice(0)) answer(call);
  } catch (error) {
    self.postMessage({ type: "failed", message: error instanceof Error ? error.message : String(error) });
  }
}

self.onmessage = (event) => {
  const message = event.data;
  if (message.type !== "call") return;
  if (handle) answer(message);
  else waiting.push(message);
};

start();
