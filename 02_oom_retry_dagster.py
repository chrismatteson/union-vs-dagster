# 02 — DAGSTER ATTEMPT: retry an OOMed op with more memory
# Pair: 02_oom_retry_union.py
# Run it:  python 02_oom_retry_dagster.py      (headless; prints the timeline)
# Or load: dg dev   (job `escalating_job` + the escalation sensor)
#
# Dagster's RetryPolicy re-runs the SAME op with the SAME pod spec. An OOMKill
# (exit 137) is not delivered to your code as a typed exception — the run
# launcher just sees the pod die. So "retry with more memory" can't be a
# try/except around one call. This file runs that limitation end to end and
# MEASURES the cost: every retry burns on the same too-small cap, and the only
# way to escalate is an out-of-band sensor that relaunches the whole run bigger.
#
# Honest caveat: a laptop has no cgroup, and macOS won't even honor RLIMIT_AS,
# so we can't trigger a *real* kernel OOMKill here. We stand in for it: an op
# whose memory cap is below the workload's ~800MB footprint "dies" (raises),
# exactly as the k8s cgroup would exit-137 the pod. The orchestration limitation
# being demonstrated — no per-retry memory bump, escalation only out-of-band —
# is real and identical on a real cluster. The Union pair gets a *genuine* OOM:
# see the README, where its 250Mi task is truly OOMKilled on the devbox.

import dagster as dg

WORKLOAD_MB = 800  # the real footprint of `[0] * 100_000_000`


def _to_mb(mem: str) -> int:
    mem = mem.strip()
    if mem.endswith("Gi"):
        return int(float(mem[:-2]) * 1024)
    if mem.endswith("Mi"):
        return int(float(mem[:-2]))
    raise ValueError(f"unhandled memory string: {mem}")


def k8s_mem(mem: str):
    # On a real cluster these tags set the pod's request/limit. Locally they are
    # inert metadata — which is the whole point: the cap is fixed in the op def.
    return {"dagster-k8s/config": {
        "container_config": {"resources": {"requests": {"memory": mem}, "limits": {"memory": mem}}},
    }}


# A single op, retried by policy. The memory cap comes from run config (the value
# a k8s pod would get), NOT from anything the retry can change.
@dg.op(retry_policy=dg.RetryPolicy(max_retries=2, delay=0))
def hungry(context: dg.OpExecutionContext) -> int:
    mem = context.op_config["memory"]
    cap_mb = _to_mb(mem)
    attempt = context.retry_number  # 0 on first try, then 1, 2, ...
    context.log.info(f"attempt #{attempt}: cap={mem} ({cap_mb}MB), workload ~{WORKLOAD_MB}MB")
    if cap_mb < WORKLOAD_MB:
        # k8s would exit-137 the pod here. RetryPolicy will re-run this SAME op
        # with this SAME cap — there is no knob to hand the retry more memory.
        raise dg.Failure(
            f"OOMKilled: {WORKLOAD_MB}MB workload under a {mem} cap "
            f"(retry will reuse {mem} and die again)"
        )
    big = [0] * 100_000_000  # ~800MB — only reached once the cap is big enough
    context.log.info(f"allocated {len(big):,} ints under {mem} — success")
    return len(big)


@dg.job(config={"ops": {"hungry": {"config": {"memory": "250Mi"}}}}, tags=k8s_mem("250Mi"))
def escalating_job():
    hungry()


@dg.run_failure_sensor
def bump_memory_on_failure(context: dg.RunFailureSensorContext):
    """Out-of-band escalation: on failure, relaunch the WHOLE run with more
    memory. Coarse (whole-run, not the single step), stateful, and you own the
    cap/give-up logic — versus Union catching a typed OOMError in-line and
    re-invoking the one task with `.override(resources=...)`."""
    failed = context.dagster_run
    current = failed.run_config.get("ops", {}).get("hungry", {}).get("config", {}).get("memory", "250Mi")
    if _to_mb(current) < WORKLOAD_MB:
        context.instance.create_run_for_job(
            escalating_job,
            run_config={"ops": {"hungry": {"config": {"memory": "1Gi"}}}},
        )


defs = dg.Definitions(jobs=[escalating_job], sensors=[bump_memory_on_failure])


# --- headless demonstration ---------------------------------------------------
# Run the whole escalation by hand so you can watch it without the UI: the job
# fails after burning all its retries at 250Mi, then the sensor's logic relaunches
# it at 1Gi, which finally succeeds.
if __name__ == "__main__":
    print("=" * 70)
    print("Dagster: retry an OOM with more memory (the awkward way)")
    print("=" * 70)

    print("\n[1] run escalating_job at 250Mi (RetryPolicy max_retries=2)")
    r1 = escalating_job.execute_in_process(raise_on_error=False)
    print(f"    -> success={r1.success}  (all attempts hit the SAME 250Mi wall)")

    print("\n[2] the only escalation path: relaunch the WHOLE run at 1Gi")
    print("    (this is what `bump_memory_on_failure` does out-of-band)")
    r2 = escalating_job.execute_in_process(
        run_config={"ops": {"hungry": {"config": {"memory": "1Gi"}}}},
        raise_on_error=False,
    )
    print(f"    -> success={r2.success}")

    print("\nScorecard for this scenario:")
    print(f"    attempts wasted at 250Mi : 3 (1 try + 2 retries), all OOM")
    print(f"    memory bump per retry    : none — RetryPolicy reuses the pod spec")
    print(f"    how you finally escalated: out-of-band whole-run relaunch")
    print(f"    Union equivalent         : one in-task `.override(resources=...)`")

# Differences from the Union version:
#   - No typed OOMError handed to your code; the pod just dies (exit 137).
#   - RetryPolicy(max_retries=N) retries into the SAME memory — no bump knob.
#   - Escalation is whole-run and out-of-band (a sensor relaunch), not a
#     one-line `.override(resources=...)` around the same call.
