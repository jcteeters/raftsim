"""Answer web/smoke-requests.json with CPython, one JSON response per line.

web/smoke.mjs runs the same requests through the built wheel in Pyodide and
requires identical output.
"""

import json
import sys
from pathlib import Path

from raftsim.api import handle

requests = json.loads(
    (Path(__file__).resolve().parent.parent / "web" / "smoke-requests.json").read_text()
)
for request in requests:
    sys.stdout.write(handle(json.dumps(request)) + "\n")
