# 05 — UNION v2 ATTEMPT: dynamic, runtime-discovered partitions
# Pair: 05_dynamic_partitions_dagster.py
#
# Same real source of truth as the Dagster pair: the LIVE GitHub releases API.
# The Dagster side registers each discovered release tag as a partition in a
# persistent catalog (grown by a sensor), so each tag is an addressable,
# individually-runnable partition with its own history. Union v2 has no partition
# catalog: we discover the tags at runtime and fan out with flyte.map. It works,
# but the tags are ephemeral to the run — no per-tag heatmap, no "run just this
# release", no sensor-grown partition set that persists between runs.

import os
import sys
import types

import flyte

# --- runner shim ---------------------------------------------------------------
# Some runners (e.g. the flyte MCP) `exec_module()` this file WITHOUT registering
# it in sys.modules. flyte's default code bundler (copy_style="loaded_modules")
# walks sys.modules to decide what to ship, so an unregistered module bundles to
# nothing ("No files found to bundle"). Register a stand-in under our own name so
# the file is included. No-op for `python file.py` / `flyte run` (already in
# sys.modules as __main__ / the real module).
if __name__ not in sys.modules:
    _self = types.ModuleType(__name__)
    _self.__file__ = __file__
    sys.modules[__name__] = _self
# -------------------------------------------------------------------------------

env = flyte.TaskEnvironment(
    name="release-ingest",
    image=flyte.Image.from_debian_base().with_pip_packages("requests"),
    resources=flyte.Resources(cpu="1", memory="500Mi"),
)

REPO = "dagster-io/dagster"
_API = f"https://api.github.com/repos/{REPO}/releases"


def _headers() -> dict:
    h = {"Accept": "application/vnd.github+json"}
    token = os.environ.get("GITHUB_TOKEN")
    if token:
        h["Authorization"] = f"Bearer {token}"
    return h


@env.task
async def discover_releases(limit: int = 5) -> list[str]:
    """Poll the live API for release tags — the analog of the Dagster sensor,
    but with no persistent catalog behind it; re-run and you rediscover."""
    import requests

    resp = requests.get(_API, headers=_headers(), params={"per_page": limit}, timeout=30)
    resp.raise_for_status()
    return [rel["tag_name"] for rel in resp.json()]


@env.task
async def release_metadata(tag: str) -> dict:
    """Fetch real metadata for one release tag (the per-partition work)."""
    import requests

    resp = requests.get(f"{_API}/tags/{tag}", headers=_headers(), timeout=30)
    resp.raise_for_status()
    data = resp.json()
    return {
        "tag": tag,
        "author": (data.get("author") or {}).get("login"),
        "published_at": data.get("published_at"),
        "notes_kb": round(len(data.get("body") or "") / 1024, 2),
    }


@env.task
async def ingest(limit: int = 5) -> list[dict]:
    tags = await discover_releases(limit=limit)
    # Fan out one fetch per discovered tag. Contrast the pair: these are children
    # of one run, rediscovered from scratch each time — not a registered,
    # per-tag-runnable partition catalog.
    return [r async for r in flyte.map.aio(release_metadata, tags)]


if __name__ == "__main__":
    flyte.init_from_config()
    run = flyte.run(ingest)
    print(run.url)
    run.wait()
