# 01 — DAGSTER STRENGTH: partitioned assets + range backfill
# Pair: 01_partitioned_backfill_union.py
# Load: dagster dev -f 01_partitioned_backfill_dagster.py

from datetime import timedelta
import dagster as dg

daily = dg.DailyPartitionsDefinition(start_date="2026-01-01")


@dg.asset(partitions_def=daily)
def raw_podcast_episodes(context: dg.AssetExecutionContext) -> dict:
    return {"day": context.partition_key, "n": 42}


@dg.asset_check(asset=raw_podcast_episodes, blocking=True)
def raw_nonempty(raw_podcast_episodes: dict) -> dg.AssetCheckResult:
    return dg.AssetCheckResult(passed=raw_podcast_episodes["n"] > 0)


# Same partitions_def → Dagster auto-maps day-to-day.
@dg.asset(partitions_def=daily)
def transcribed_episodes(context, raw_podcast_episodes: dict) -> dict:
    return {"day": context.partition_key, "wer": 0.08}


@dg.asset(
    partitions_def=daily,
    freshness_policy=dg.FreshnessPolicy.cron(
        deadline_cron="0 10 * * *", lower_bound_delta=timedelta(hours=12)
    ),
)
def curated_training_set(context, transcribed_episodes: dict) -> dict:
    return {"day": context.partition_key}


defs = dg.Definitions(
    assets=[raw_podcast_episodes, transcribed_episodes, curated_training_set],
    asset_checks=[raw_nonempty],
)

# Backfill 2026-03-01..2026-04-15: in the UI, click Materialize on
# transcribed_episodes → select range → "include downstream". 46 runs
# fan out, per-day retry, heatmap of green/red. The partition key is
# part of the asset's identity, not a parameter — that's why this is
# a primitive here and a script in Union.
