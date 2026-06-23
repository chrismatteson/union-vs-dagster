# 07 — DAGSTER ATTEMPT: the inner loop — local run != deployed run
# Pair: 07_local_to_remote_union.py
# Run it:  python 07_local_to_remote_dagster.py     (headless, in-process)
# Or load: dg dev   (job `pipeline`)
#
# Dagster runs locally via `execute_in_process()` — but the local path is NOT the
# deployed path. Locally it forces the in-process executor and default IO
# managers, and the `dagster-k8s/config` resource tags below are INERT. So a
# green local run does not exercise the executor, the IO managers, or the pod
# resources that only take effect once you deploy to a Dagster+k8s instance (a
# separate `dg dev` / deployment you maintain). "Works locally" != "works in prod".

import dagster as dg


def k8s(cpu: str, mem: str):
    # On a real cluster this sets the pod request/limit. Locally: ignored.
    return {"dagster-k8s/config": {
        "container_config": {"resources": {"requests": {"cpu": cpu, "memory": mem}}},
    }}


@dg.op(tags=k8s("2", "2Gi"))  # <-- only honored when deployed to k8s; inert locally
def clean(context: dg.OpExecutionContext, rows: list[int]) -> list[int]:
    context.log.info(f"executor in effect: {context.instance.run_launcher.__class__.__name__}")
    return [r for r in rows if r >= 0]


@dg.op
def stats(rows: list[int]) -> dict:
    return {"n": len(rows), "sum": sum(rows), "mean": (sum(rows) / len(rows)) if rows else 0.0}


@dg.op
def source() -> list[int]:
    return [3, -1, 4, 1, -5, 9, 2, 6]


@dg.job
def pipeline():
    stats(clean(source()))


defs = dg.Definitions(jobs=[pipeline])


# --- headless demonstration ---------------------------------------------------
if __name__ == "__main__":
    print("=" * 70)
    print("Dagster: same code locally and deployed? Not quite.")
    print("=" * 70)
    result = pipeline.execute_in_process()
    print(f"\n  local run success: {result.success}, stats={result.output_for_node('stats')}")
    print("\n  What the local run did NOT exercise:")
    print("    - the `dagster-k8s/config` 2cpu/2Gi tags on `clean` (inert locally)")
    print("    - the k8s_job_executor (execute_in_process forces in-process)")
    print("    - the production IO managers (defaults used locally)")
    print("  None of those are validated until you deploy to a separate Dagster")
    print("  instance. Union's `flyte run --local` runs the real task body, and")
    print("  `flyte run` is the same code one flag away (see README).")

# Differences from the Union version:
#   - Local and deployed are different code paths (executor + IO managers swap;
#     resource tags inert locally), so local success doesn't validate prod config.
#   - You maintain a separate deployment; there is no single `--local`/remote flag
#     over one definition the way Flyte has.
