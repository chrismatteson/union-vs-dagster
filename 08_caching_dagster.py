# 08 — DAGSTER ATTEMPT: skip recompute on identical inputs
# Pair: 08_caching_union.py
# Run it:  python 08_caching_dagster.py     (headless; runs the job twice)
# Or load: dg dev   (job `compute_job`)
#
# Dagster has no one-line, input-keyed task memoization. Re-running a job
# re-executes its ops every time. The intended "don't recompute" path is the
# ASSET model — `code_version` + staleness + auto-materialization — which is more
# setup and a different mental model (materialized assets, not memoized calls).
# This file runs the same job TWICE and counts how many times the expensive body
# actually executes: 2 (no skip), versus Union's 1 (cache hit on the second call).

import os
import tempfile
import time

import dagster as dg

# A side-channel so we can count REAL executions across two runs (an op has no
# durable, input-keyed cache to consult on its own).
_RUNS_FILE = os.path.join(tempfile.gettempdir(), "dagster_expensive_runs.txt")


# `code_version` is the closest Dagster knob: it participates in staleness for
# ASSETS, but it does not give a job's op input-keyed memoization — re-execute
# the job and this body runs again.
@dg.op
def expensive(context: dg.OpExecutionContext) -> int:
    x = context.op_config["x"]
    with open(_RUNS_FILE, "a") as f:
        f.write("run\n")
    context.log.info(f"COMPUTING expensive({x}) — re-ran, no input-keyed cache")
    time.sleep(2)
    return x * x


@dg.job(config={"ops": {"expensive": {"config": {"x": 21}}}})
def compute_job():
    expensive()


defs = dg.Definitions(jobs=[compute_job])


# --- headless demonstration ---------------------------------------------------
if __name__ == "__main__":
    open(_RUNS_FILE, "w").close()  # reset the counter

    print("=" * 70)
    print("Dagster: re-run the same job twice with identical inputs")
    print("=" * 70)
    print("\n[run 1] executing compute_job(x=21)...")
    r1 = compute_job.execute_in_process()
    print("[run 2] executing compute_job(x=21) again (same inputs)...")
    r2 = compute_job.execute_in_process()

    executions = sum(1 for _ in open(_RUNS_FILE))
    print(f"\n  expensive body executed: {executions} times across 2 runs")
    print(f"  (Union with `cache=Cache(\"auto\")`: 1 time — the 2nd call is a cache")
    print(f"   hit and launches no pod at all.)")
    print("\n  Dagster's real 'skip recompute' lives in the asset model")
    print("  (code_version + staleness + auto-materialize) — more setup, different")
    print("  mental model than a one-line input-keyed task cache.")

# Differences from the Union version:
#   - No `cache=Cache("auto")` equivalent for op/job calls; re-runs recompute.
#   - Avoiding recompute means adopting assets + code_version + staleness, not a
#     single argument on the task.
