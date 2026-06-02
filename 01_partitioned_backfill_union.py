# 01 — UNION v2 ATTEMPT at the same job
# Pair: 01_partitioned_backfill_dagster.py
#
# No time-partitioned asset primitive in v2 today. The pattern is:
# parameterize on `day`, schedule with Cron for ongoing, fan out with
# flyte.map for historical backfills. Works — but no per-day heatmap,
# no "include downstream" button, no partition catalog.
# Artifacts roadmap (H2 2026) is meant to close this.

from datetime import date, timedelta
import flyte
from flyte import Cron, Trigger

env = flyte.TaskEnvironment(name="podcast-curation",
                            resources=flyte.Resources(cpu="4", memory="16Gi"))


@env.task
async def curate_for_day(day: str) -> dict:
    raw = {"day": day, "n": 42}
    if raw["n"] == 0:
        raise ValueError(f"empty ingest {day}")  # no @asset_check primitive
    return {"day": day, "training_prefix": f"s3://training/dt={day}/"}


# Daily schedule — equivalent of Dagster's auto-materialization.
@env.task(triggers=(Trigger(name="daily", automation=Cron("0 10 * * *"),
                            inputs={"day": "auto"}),))
async def scheduled(day: str) -> dict:
    return await curate_for_day(day=day)


# Backfill — this is the awkward part. flyte.map fans out one child
# task per day. One run with N children, not N independently
# retryable runs. To retry a single failed day, you write more code.
@env.task
async def backfill(start: str, end: str) -> list[dict]:
    s, e = date.fromisoformat(start), date.fromisoformat(end)
    days = [(s + timedelta(days=i)).isoformat() for i in range((e - s).days + 1)]
    return list(await flyte.map(curate_for_day, days))


if __name__ == "__main__":
    flyte.init()
    flyte.run(backfill, start="2026-03-01", end="2026-04-15")
