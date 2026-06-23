# 06 — UNION STRENGTH: the workflow is just imperative Python
# Pair: 06_dynamic_workflow_dagster.py
#
# The shape of the DAG — how deep it recurses, how wide it fans out — is decided
# at RUNTIME, from the data, with ordinary Python: `if`, recursion, and
# `asyncio.gather`. A task can call ITSELF. There is no graph compiled ahead of
# time; the structure emerges as the code runs.
#
# Here: adaptively bisect a range until each chunk is "small enough" (a runtime
# predicate), process the leaves, and reduce. The depth and the number of leaves
# are not known until the code runs — and each split/leaf is its own observable,
# retryable, independently-scheduled task node.

import asyncio

import flyte

env = flyte.TaskEnvironment(
    name="dynamic-workflow",
    resources=flyte.Resources(cpu=1, memory="500Mi"),
)


@env.task
async def process_leaf(lo: int, hi: int) -> int:
    """The real work at a leaf of the recursion."""
    return sum(range(lo, hi))


@env.task
async def split(lo: int, hi: int, threshold: int = 5) -> dict:
    """Recurse or not — decided at runtime from the data. This task AWAITS
    ITSELF on each half; the tree depth is whatever the data requires."""
    if hi - lo <= threshold:
        total = await process_leaf(lo, hi)
        return {"leaves": 1, "depth": 1, "sum": total}

    mid = (lo + hi) // 2
    left, right = await asyncio.gather(
        split(lo, mid, threshold),   # <-- recursion: split calls split
        split(mid, hi, threshold),
    )
    return {
        "leaves": left["leaves"] + right["leaves"],
        "depth": 1 + max(left["depth"], right["depth"]),
        "sum": left["sum"] + right["sum"],
    }


# Defaults kept modest so the recursion fits a single-node devbox: every internal
# `split` holds a pod while awaiting its children, so a deep tree needs real
# cluster capacity. n=20/threshold=5 -> depth 3, 4 leaves, 7 task nodes.
@env.task
async def main(n: int = 20, threshold: int = 5) -> dict:
    shape = await split(0, n, threshold)
    # The tree shape is a runtime fact, not a definition-time one:
    print(f"runtime-built tree: {shape['leaves']} leaves, depth {shape['depth']}, "
          f"sum(0..{n}) = {shape['sum']}")
    return shape


if __name__ == "__main__":
    flyte.init_from_config()
    run = flyte.run(main, n=50, threshold=5)
    print(run.url)
    run.wait()

# Why Dagster gets stuck (see the pair):
#   A Dagster graph is built at definition time. `DynamicOut` gives ONE level of
#   runtime fan-out, but you cannot map over the dynamic outputs of a dynamic op,
#   and an op cannot recurse — so a data-dependent *depth* is not expressible in
#   the graph. The idiomatic escape is to run the whole recursion inside ONE op,
#   which works but collapses the tree into a single node: no per-subtask
#   parallelism across the cluster, no per-node retries, caching, or lineage.
