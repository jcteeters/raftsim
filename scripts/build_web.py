"""Build the wheel and copy it, with the worker, into the portfolio site.

    uv run python scripts/build_web.py [--site <path to cs-projects>] [--no-copy]

Writes public/pyodide/raftsim/ in the site: the wheel, web/worker.js and a
build.json naming the commit they came from. The site commits those files:
Vercel serves them as they are. Build from a clean commit so build.json names
exactly what was built; the site's tests reject a dirty build.
"""

import argparse
import json
import shutil
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
REPOSITORY = "https://github.com/jcteeters/raftsim"
PYODIDE_VERSION = "314.0.8"


def git(*args: str) -> str:
    return subprocess.run(
        ["git", *args], cwd=ROOT, capture_output=True, text=True, check=True
    ).stdout.strip()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--site", type=Path, default=ROOT.parent / "cs-projects")
    parser.add_argument("--no-copy", action="store_true", help="only build the wheel")
    args = parser.parse_args()

    dist = ROOT / "dist"
    shutil.rmtree(dist, ignore_errors=True)
    subprocess.run(["uv", "build", "--wheel", "--out-dir", str(dist)], cwd=ROOT, check=True)
    (wheel,) = dist.glob("raftsim-*.whl")
    print(f"Built {wheel.name}")
    if args.no_copy:
        return 0

    site = args.site.resolve()
    if not (site / "package.json").exists():
        print(
            f"No site at {site}. Pass --site <path>, or --no-copy to only build.", file=sys.stderr
        )
        return 1
    out = site / "public" / "pyodide" / "raftsim"
    shutil.rmtree(out, ignore_errors=True)
    out.mkdir(parents=True)
    shutil.copy2(wheel, out / wheel.name)
    shutil.copy2(ROOT / "web" / "worker.js", out / "worker.js")
    build = {
        "repository": REPOSITORY,
        "commit": git("rev-parse", "HEAD"),
        "dirty": git("status", "--porcelain", "--", "src", "web", "pyproject.toml") != "",
        "pyodide": PYODIDE_VERSION,
        "wheel": wheel.name,
    }
    (out / "build.json").write_text(json.dumps(build, indent=2) + "\n", encoding="utf-8")
    print(f"Wrote {wheel.name}, worker.js and build.json to {out}")
    if build["dirty"]:
        print("Warning: the working tree has uncommitted changes, so build.json says dirty.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
