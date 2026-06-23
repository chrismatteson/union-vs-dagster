# 03 — DAGSTER ATTEMPT: fan out 60 sub-second steps
# Pair: 03_warm_reuse_union.py
# Run it:  python 03_warm_reuse_dagster.py     (headless; prints distinct-worker count)
# Or load: dg dev   (job `fan_out`)
#
# Dagster has no warm-worker / actor-pool primitive. You pick one of two
# executors, and neither matches Union's `ReusePolicy`:
#   - multiprocess_executor: each step runs in a FRESH subprocess (spawned and
#     torn down per step). No cold image pull, but no warm reuse either, and it's
#     pinned to one machine's cores.
#   - k8s_job_executor: each dynamic step is a brand-new pod (image pull +
#     interpreter start). 60 fan-out steps = 60 cold pods.
#
# This file uses the SAME worker-identity metric as the Union pair: every step
# reports hostname:pid, and we count the DISTINCT workers that served all 60
# steps. Run it and compare to the README table:
#   - Dagster multiprocess (local) : 60 steps -> ~60 distinct workers (no reuse)
#   - Union commercial platform     : 60 calls -> <=4 distinct workers (REUSE)
# Same "no warm pool" story as the OSS Flyte devbox — warm reuse is a Union
# *platform* feature, not something either OSS stack gives you.

import os
import socket

import dagster as dg


def _worker() -> str:
    return f"{socket.gethostname()}:{os.getpid()}"


@dg.op(out=dg.DynamicOut(int))
def make_inputs():
    # Dynamic fan-out: Dagster materializes one step per yielded item.
    for x in range(30):
        yield dg.DynamicOutput(x, mapping_key=f"x_{x}")


@dg.op
def square(x: int) -> dict:
    return {"value": x**2, "worker": _worker()}


@dg.op
def cube(x: int) -> dict:
    return {"value": x**3, "worker": _worker()}


@dg.op
def collect(context: dg.OpExecutionContext, squares: list[dict], cubes: list[dict]) -> dict:
    workers = sorted({r["worker"] for r in squares + cubes})
    summary = {"calls": len(squares) + len(cubes), "distinct_workers": len(workers)}
    context.log.info(f"{summary['calls']} steps ran on {summary['distinct_workers']} distinct workers")
    return summary


# multiprocess_executor: warm-ish (no image pull) but a fresh process per step and
# pinned to this one machine. Swap to k8s_job_executor and each step is a cold pod.
@dg.job(executor_def=dg.multiprocess_executor)
def fan_out():
    xs = make_inputs()
    squares = xs.map(square).collect()
    cubes = xs.map(cube).collect()
    collect(squares, cubes)


defs = dg.Definitions(jobs=[fan_out])


# --- headless demonstration ---------------------------------------------------
# We drive the multiprocess executor through the `dagster` CLI on purpose:
# `execute_in_process()` would force the in-process executor (all 60 steps in one
# process — neither a pool nor a fair picture). The CLI honors the job's
# multiprocess_executor, so you see the real fresh-process-per-step behavior.
if __name__ == "__main__":
    import os
    import re
    import subprocess
    import sys

    print("=" * 70)
    print("Dagster: fan out 60 steps — how many warm workers get reused?")
    print("=" * 70)
    print("Running fan_out on the multiprocess executor (fresh process per step)...\n")

    dagster_cli = os.path.join(os.path.dirname(sys.executable), "dagster")
    out = subprocess.run(
        [dagster_cli, "job", "execute", "-f", __file__, "-j", "fan_out"],
        capture_output=True, text=True,
    )
    log = out.stdout + out.stderr
    m = re.search(r"(\d+) steps ran on (\d+) distinct workers", log)
    if m:
        calls, workers = int(m.group(1)), int(m.group(2))
        print(f"  {calls} steps ran on {workers} distinct workers")
        print(f"  reuse ratio: {calls / max(workers, 1):.1f} calls/worker  "
              f"(1.0 = every step paid a fresh process)")
    print("\n  No `ReusePolicy(replicas=(1,4))` knob exists: you cannot ask Dagster")
    print("  to keep N warm containers and dispatch onto them. multiprocess spawns")
    print("  a fresh process per step; k8s would spawn a fresh POD per step.")
    print("  Union on its platform: 60 calls -> <=4 warm workers (see README).")

# Differences from the Union version:
#   - No `ReusePolicy(replicas=(1,4), idle_ttl=...)`: nothing keeps a warm
#     container alive between calls.
#   - k8s executor = one pod per dynamic step (cold start tax on every call).
#   - multiprocess executor = warm-ish but single-node; can't span the cluster
#     the way a warm pool of remote actors does.
#   - You choose the executor at the job level, not per-task — no "this fan-out
#     reuses workers, the driver doesn't" split like Union's cloned env.
