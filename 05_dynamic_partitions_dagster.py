# 05 — DAGSTER STRENGTH: dynamic, runtime-registered partitions
# Pair: 05_dynamic_partitions_union.py
# Load: dg dev
#
# Faithful to the official example
#   https://github.com/dagster-io/dagster/tree/master/examples/assets_dynamic_partitions
# A sensor polls the LIVE GitHub releases API and registers each release tag it
# discovers as a partition — the keys are genuinely not known at definition time.
# (We keep the real spine: DynamicPartitionsDefinition + cursor-based release
# sensor + a per-tag asset that fetches real release metadata. We drop the
# zipball download/extract and the duckdb warehouse io-manager from the source so
# it runs with no extra services.)

import os

import dagster as dg
import requests

REPO = os.environ.get("DAGSTER_RELEASES_REPO", "dagster-io/dagster")
_API = f"https://api.github.com/repos/{REPO}/releases"


def _headers() -> dict:
    h = {"Accept": "application/vnd.github+json"}
    token = os.environ.get("GITHUB_TOKEN")  # optional: avoids the 60/hr anon limit
    if token:
        h["Authorization"] = f"Bearer {token}"
    return h


def _semver(tag: str) -> tuple:
    """Best-effort version sort key; non-numeric tags sort last."""
    try:
        return (0, tuple(int(p) for p in tag.lstrip("v").split(".")))
    except ValueError:
        return (1, tag)


# Keys are added at runtime by the sensor below — contrast 01's static framing.
releases_partitions_def = dg.DynamicPartitionsDefinition(name="releases")


@dg.asset(partitions_def=releases_partitions_def, compute_kind="github")
def release_metadata(context: dg.AssetExecutionContext) -> dict:
    """Fetch real metadata for the release tag in this partition."""
    tag = context.partition_key
    resp = requests.get(f"{_API}/tags/{tag}", headers=_headers(), timeout=30)
    resp.raise_for_status()
    data = resp.json()
    return {
        "tag": tag,
        "name": data.get("name"),
        "author": (data.get("author") or {}).get("login"),
        "published_at": data.get("published_at"),
        "body_chars": len(data.get("body") or ""),
        "html_url": data.get("html_url"),
    }


@dg.asset(partitions_def=releases_partitions_def, compute_kind="python")
def release_summary(context: dg.AssetExecutionContext, release_metadata: dict) -> dict:
    """Light real work on the fetched metadata (stands in for the source's
    zip/extract/duckdb-summary chain)."""
    return {
        "tag": release_metadata["tag"],
        "published_at": release_metadata["published_at"],
        "notes_kb": round(release_metadata["body_chars"] / 1024, 2),
    }


release_job = dg.define_asset_job(
    "release_job",
    selection=dg.AssetSelection.assets(release_metadata, release_summary),
    partitions_def=releases_partitions_def,
)


# The sensor is what makes the partition set dynamic: it polls the live API,
# diffs against a cursor (the latest tag it has already seen), registers any new
# tags as partitions, and launches a run for the newest one. This is the source's
# release_sensor, minus the GitHub auth requirement.
@dg.sensor(job=release_job, minimum_interval_seconds=300, default_status=dg.DefaultSensorStatus.STOPPED)
def release_sensor(context: dg.SensorEvaluationContext):
    resp = requests.get(_API, headers=_headers(), params={"per_page": 10}, timeout=30)
    resp.raise_for_status()
    all_tags = [rel["tag_name"] for rel in resp.json()]

    last_seen = context.cursor
    if last_seen is None:
        new_tags = all_tags
    else:
        new_tags = [t for t in all_tags if _semver(t) > _semver(last_seen)]

    if not new_tags:
        return dg.SkipReason("No new releases")

    ordered = sorted(new_tags, key=_semver)
    context.log.info("registering release partitions: %s", ordered)
    # Only launch a run for the newest tag, to avoid a flood of runs the first
    # time the sensor turns on (exactly what the source does).
    return dg.SensorResult(
        run_requests=[dg.RunRequest(partition_key=ordered[-1])],
        cursor=ordered[-1],
        dynamic_partitions_requests=[releases_partitions_def.build_add_request(ordered)],
    )


defs = dg.Definitions(
    assets=[release_metadata, release_summary],
    jobs=[release_job],
    sensors=[release_sensor],
)


# --- headless demonstration ---------------------------------------------------
# Run the sensor's discovery + one partition materialization without the UI:
# poll the live API, register each release tag as a partition (the catalog), then
# materialize the newest tag's assets. The partition keys are registered, durable,
# and individually runnable — the thing the Union pair cannot give you.
if __name__ == "__main__":
    resp = requests.get(_API, headers=_headers(), params={"per_page": 5}, timeout=30)
    resp.raise_for_status()
    tags = sorted([r["tag_name"] for r in resp.json()], key=_semver)
    print("=" * 70)
    print("Dagster: dynamic, runtime-registered partition catalog")
    print("=" * 70)
    print(f"\ndiscovered {len(tags)} release tags from the live API: {tags}")

    with dg.DagsterInstance.ephemeral() as instance:
        # Register every discovered tag as a partition — this is the catalog the
        # sensor grows. Each becomes addressable and individually runnable.
        instance.add_dynamic_partitions(releases_partitions_def.name, tags)
        registered = instance.get_dynamic_partitions(releases_partitions_def.name)
        print(f"registered partition catalog now holds {len(registered)} keys")

        newest = tags[-1]
        print(f"\nmaterializing just the newest partition: {newest}")
        result = dg.materialize(
            [release_metadata, release_summary], partition_key=newest, instance=instance
        )
        print(f"  RUN SUCCESS={result.success}")
    print("\n  Each tag is a registered, durable partition with its own history —")
    print("  you can backfill or re-run ONE release by key. The Union pair only")
    print("  re-discovers an ephemeral list per run (no catalog, no per-key reruns).")

# Differences from the union pair:
#   - Partition keys live in a registered catalog (per-tag runs, history, "run
#     just this release"), grown by the sensor as new releases ship — not an
#     ephemeral list rebuilt every run.
