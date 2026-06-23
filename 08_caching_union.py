# 08 — UNION STRENGTH: input-keyed caching in one line
# Pair: 08_caching_dagster.py
#
# `cache=flyte.Cache("auto")` memoizes a task on its inputs + function body. Call
# it again with the same inputs and the task does NOT re-execute — no pod is even
# launched; the stored output is returned. Change an input or the function body
# and the cache key changes and it recomputes. One argument; no IO manager, no
# code-version bookkeeping, no freshness policy.

import time

import flyte

env = flyte.TaskEnvironment(
    name="caching",
    resources=flyte.Resources(cpu=1, memory="500Mi"),
)


@env.task(cache=flyte.Cache("auto"))
async def expensive(x: int) -> int:
    """Stand-in for heavy compute. On a cache HIT this body never runs — you'll
    see neither the sleep nor the print, and no pod is launched for it."""
    print(f"COMPUTING expensive({x}) — this only prints on a real run")
    time.sleep(8)
    return x * x


@env.task
async def main(x: int = 21) -> int:
    result = await expensive(x)
    print(f"expensive({x}) = {result}")
    return result


if __name__ == "__main__":
    flyte.init_from_config()
    run = flyte.run(main, x=21)
    print(run.url)
    run.wait()

# Why Dagster is more work (see the pair):
#   Dagster has no one-line, input-keyed task memoization. Re-running a job
#   re-executes its ops every time. The intended "don't recompute" path is the
#   ASSET model — `code_version` + staleness + auto-materialization / declarative
#   automation — which is more setup and a different mental model (materialized
#   assets, not memoized function calls). For an op keyed on its inputs you end
#   up hand-rolling the memo yourself.
