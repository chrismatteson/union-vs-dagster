# 07 — UNION STRENGTH: the inner loop — same code runs local AND remote
# Pair: 07_local_to_remote_dagster.py
#
# The whole point: ONE definition, ONE command shape.
#   flyte run --local 07_local_to_remote_union.py pipeline   # in-process, no cluster, ~1s
#   flyte run         07_local_to_remote_union.py pipeline   # real pods on the cluster
# The task BODY that runs locally is the exact body that runs remotely. The
# image and resources are declared in the code, so "it worked locally" and "it
# worked remotely" exercise the same definition — flip one flag to scale out.

import flyte

env = flyte.TaskEnvironment(
    name="inner-loop",
    # Declared in code -> travels with the task to the cluster. Locally it's the
    # same body; remotely THIS is the pod spec that actually runs (not inert).
    resources=flyte.Resources(cpu=1, memory="500Mi"),
)


@env.task
async def clean(rows: list[int]) -> list[int]:
    return [r for r in rows if r >= 0]


@env.task
async def stats(rows: list[int]) -> dict:
    return {"n": len(rows), "sum": sum(rows), "mean": (sum(rows) / len(rows)) if rows else 0.0}


@env.task
async def pipeline(rows: list[int] = [3, -1, 4, 1, -5, 9, 2, 6]) -> dict:
    cleaned = await clean(rows)
    result = await stats(cleaned)
    print(f"cleaned {len(rows)} -> {len(cleaned)} rows; stats={result}")
    return result


if __name__ == "__main__":
    flyte.init_from_config()
    run = flyte.run(pipeline)
    print(run.url)
    run.wait()

# Why Dagster is more friction (see the pair):
#   Dagster runs locally too (`execute_in_process`), but the local path is NOT
#   the deployed path: it swaps in the in-process executor and default IO
#   managers, and the `dagster-k8s/config` resource tags are INERT locally. So a
#   green local run does not validate the executor, the IO managers, or the pod
#   resources that only take effect once deployed to a Dagster+k8s instance —
#   a separate `dg dev` / deployment you maintain alongside. Union's `--local`
#   runs the real task body; remote is the same code, one flag away.
