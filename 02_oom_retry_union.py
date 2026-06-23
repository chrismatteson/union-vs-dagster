# 02 — UNION STRENGTH: catch an OOM and retry the SAME task with more memory
# Pair: 02_oom_retry_dagster.py
# Adapted from flyte-sdk/examples/basics/oomer.py (runs as-is on the demo cluster).
#
# The task is given 250Mi and allocates ~800MB, so the pod is OOMKilled.
# Union raises a typed `flyte.errors.OOMError` INTO the parent program.
# The parent catches it and re-invokes the exact same task with
# `.override(resources=...)` bumped to 1Gi. No new task definition, no
# YAML, no operator — just Python try/except around a normal call.

import asyncio

import flyte
import flyte.errors

env = flyte.TaskEnvironment(
    name="oom-retry",
    resources=flyte.Resources(cpu=1, memory="250Mi"),
)


@env.task
async def hungry(x: int) -> int:
    big = [0] * 100_000_000  # ~800MB — OOMs under a 250Mi limit
    return len(big)


@env.task
async def always_succeeds() -> int:
    await asyncio.sleep(1)
    return 42


@env.task
async def failure_recovery() -> int:
    try:
        return await hungry(2)
    except flyte.errors.OOMError as e:
        print(f"OOM at 250Mi ({e.code}); retrying the same task at 1Gi")
        # Same task object, escalated resources, one line:
        return await hungry.override(resources=flyte.Resources(cpu=1, memory="1Gi"))(5)


if __name__ == "__main__":
    flyte.init_from_config()
    run = flyte.run(failure_recovery)
    print(run.url)
    run.wait()

# Why Dagster gets stuck (see the pair):
#   A Dagster RetryPolicy re-runs the SAME op with the SAME pod spec, so an
#   OOMKill (exit 137) just retries into the same wall. There is no typed
#   OOM exception delivered to your code and no per-attempt resource bump —
#   you'd hard-code separate ops per memory tier or drive it from a sensor.
