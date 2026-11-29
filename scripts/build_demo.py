"""Gather what the site's live demo loads into docs/demo/dist: fauxflake's wheel, built from this checkout, the
pure-Python wheels it needs that Pyodide does not ship (fakesnow and sqlglot, at the versions uv.lock pins), and the
stand-in for the Snowflake connector (docs/demo/shims). Run before `mkdocs build`:

    uv run python scripts/build_demo.py
"""

from __future__ import annotations

import json
import shutil
import subprocess
import sys
import tomllib
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DEMO = ROOT / "docs" / "demo"
DIST = DEMO / "dist"
FROM_PYPI = ("fakesnow", "sqlglot")


def locked(name: str) -> str:
    lock = tomllib.loads((ROOT / "uv.lock").read_text())
    return next(p["version"] for p in lock["package"] if p["name"] == name)


def main() -> None:
    shutil.rmtree(DIST, ignore_errors=True)
    DIST.mkdir(parents=True)
    subprocess.run(["uv", "build", "--wheel", "-o", str(DIST), str(ROOT)], check=True, capture_output=True)
    for stray in DIST.glob(".gitignore"):
        stray.unlink()
    pins = [f"{name}=={locked(name)}" for name in FROM_PYPI]
    subprocess.run(["uvx", "--from", "pip", "pip", "download", "--no-deps", "--only-binary", ":all:", "--quiet",
                    "-d", str(DIST), *pins], check=True)
    with zipfile.ZipFile(DIST / "shims.zip", "w", zipfile.ZIP_DEFLATED) as z:
        for path in sorted((DEMO / "shims").rglob("*.py")):
            z.write(path, path.relative_to(DEMO / "shims"))
    wheels = sorted(p.name for p in DIST.glob("*.whl"))
    (DIST / "manifest.json").write_text(json.dumps({"wheels": wheels, "pins": pins}, indent=1) + "\n")
    print(f"docs/demo/dist: {', '.join(wheels)}, shims.zip", file=sys.stderr)


if __name__ == "__main__":
    main()
