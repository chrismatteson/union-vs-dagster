# 03 — UNION STRENGTH: warm container pool for fast fan-out
# Pair: 03_warm_reuse_dagster.py
# Adapted from flyte-sdk/examples/reuse/reusable.py.
#
# `reusable=flyte.ReusePolicy(...)` keeps a small pool of warm workers alive
# and dispatches each task call onto an already-running container. Fan out
# 60 sub-second tasks and you pay container startup a handful of times, not
# 60 times. The pool scales 1..4 and tears down after idle_ttl seconds.
#
# HOW THIS FILE PROVES REUSE (run it, read the number):
# every call reports the worker it landed on (hostname:pid). `fan_out` then
# counts the DISTINCT workers that served all 2*n calls. The same file, run two
# ways, tells the whole story:
#   - Union commercial platform : 60 calls -> <=4 distinct workers (REUSE).
#   - OSS flyte-binary devbox    : 60 calls -> ~61 distinct workers (NO reuse;
#       ReusePolicy is a Union-platform feature and degrades to one pod per
#       call here — exactly the Dagster-k8s behavior the pair complains about).
# See the README "Verified" table for the actual numbers from each backend.

import asyncio
import os
import socket
from typing import List

import flyte

# `unionai-reuse` provides the in-container worker that accepts dispatched calls.
actor_image = flyte.Image.from_debian_base().with_pip_packages("unionai-reuse")

env = flyte.TaskEnvironment(
    name="warm-pool",
    resources=flyte.Resources(cpu=1, memory="500Mi"),
    reusable=flyte.ReusePolicy(replicas=(1, 4), idle_ttl=300),
    image=actor_image,
)


def _worker() -> str:
    """Identity of the container/process serving this call. Reused warm workers
    keep the same hostname:pid across many calls; cold pods never repeat."""
    return f"{socket.gethostname()}:{os.getpid()}"


@env.task
async def square(x: int) -> dict:
    return {"value": x**2, "worker": _worker()}


@env.task
async def cube(x: int) -> dict:
    return {"value": x**3, "worker": _worker()}


# Driver runs in a cloned, non-reusable env so it doesn't occupy a pool slot.
driver_env = env.clone_with(name="warm-pool-driver", reusable=None, depends_on=[env])


@driver_env.task
async def fan_out(n: int = 30) -> dict:
    squares = [square(x) for x in range(n)]
    cubes = [cube(x) for x in range(n)]
    # 2*n calls land on a pool of at most 4 warm containers (on the Union platform).
    results = await asyncio.gather(*squares) + await asyncio.gather(*cubes)

    workers = sorted({r["worker"] for r in results})
    summary = {"calls": len(results), "distinct_workers": len(workers), "workers": workers}
    # This line is the demonstration — read it in the task logs:
    print(f"{summary['calls']} calls ran on {summary['distinct_workers']} distinct workers")
    print(f"workers: {workers}")
    return summary


if __name__ == "__main__":
    flyte.init_from_config()
    run = flyte.run(fan_out, n=30)
    print(run.url)
    run.wait()

# Why Dagster gets stuck (see the pair):
#   On the dagster-k8s executor every op is a brand-new pod: 60 fan-out steps
#   = 60 cold starts (image pull + Python import each time). There is no
#   warm-actor / persistent-worker primitive. The in-process multiprocess
#   executor avoids cold starts but is pinned to a single machine's cores.
