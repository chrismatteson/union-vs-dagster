# 04 — DAGSTER ATTEMPT: same logic, three hardware sizes
# Pair: 04_resource_override_union.py
# Run it:  python 04_resource_override_dagster.py    (headless; prints the routing)
# Or load: dg dev   (job `sized_dispatch`)
#
# An op's resources live in its definition (tags), resolved at load time. There
# is no per-invocation `.override(resources=...)`. To run one body at three sizes
# you must enumerate three ops and route to them yourself — the size is a
# STRUCTURAL choice (which op you wired), not a runtime decision from the data.
#
# Honest caveat: the k8s resource tags below are inert on a laptop (no cluster to
# honor them), so "running" this can't show three differently-sized pods the way
# the Union pair literally does on the devbox (verified: 256Mi / 1Gi / 2Gi pods —
# see README). What it DOES show, and what actually matters, is the API shape:
# three op definitions, one per size, and a hard-coded routing table.

import dagster as dg

SIZES = {"small": ("1", "256Mi"), "medium": ("2", "1Gi"), "large": ("4", "2Gi")}


def k8s(cpu: str, mem: str):
    return {"dagster-k8s/config": {
        "container_config": {"resources": {"requests": {"cpu": cpu, "memory": mem}}},
    }}


# The SAME body, copy-pasted into three ops, because resources are baked into the
# op definition and cannot vary per call. Each reports the size it was wired to.
def _process(shard: str, tier: str) -> dict:
    cpu, mem = SIZES[tier]
    return {"shard": shard, "tier": tier, "cpu": cpu, "memory": mem}


# The shard each op handles is bound to the op too — you route by *picking the op*.
@dg.op(tags=k8s(*SIZES["small"]))
def process_small() -> dict:
    return _process("a-small", "small")


@dg.op(tags=k8s(*SIZES["medium"]))
def process_medium() -> dict:
    return _process("b-med", "medium")


@dg.op(tags=k8s(*SIZES["large"]))
def process_large() -> dict:
    return _process("c-big", "large")


# Routing is structural: each shard is wired to a specific op at graph-build time.
# You cannot look at the shard at runtime and pick the pod spec for one shared op
# the way `.override(resources=...)` does.
@dg.op
def report(context: dg.OpExecutionContext, small: dict, medium: dict, large: dict) -> list[dict]:
    rows = [small, medium, large]
    for r in rows:
        context.log.info(f"{r['shard']:>8} -> op=process_{r['tier']:<6} cpu={r['cpu']} mem={r['memory']}")
    return rows


@dg.job
def sized_dispatch():
    report(process_small(), process_medium(), process_large())


defs = dg.Definitions(jobs=[sized_dispatch])


# --- headless demonstration ---------------------------------------------------
if __name__ == "__main__":
    print("=" * 70)
    print("Dagster: same logic at three hardware sizes")
    print("=" * 70)
    result = sized_dispatch.execute_in_process()
    rows = result.output_for_node("report")
    print(f"\n  {'shard':>8}  {'op (size is fixed in its def)':<30} {'cpu':>4} {'mem':>7}")
    for r in rows:
        print(f"  {r['shard']:>8}  process_{r['tier']:<22} {r['cpu']:>4} {r['memory']:>7}")
    print(f"\n  ops defined to cover 3 sizes : 3 (one body, copy-pasted)")
    print(f"  size chosen by               : which op you wired (structural)")
    print(f"  per-call override from data  : not possible")
    print(f"  Union equivalent             : ONE `process` task, "
          f".override(resources=...) per call")

# Differences from the Union version:
#   - No per-call `.override(resources=...)`: resources are fixed in the op def.
#   - Same body duplicated across N ops (or a config-driven job run N times).
#   - Size choice is structural (which op you wired), not a runtime decision
#     from the data inside one running task.
