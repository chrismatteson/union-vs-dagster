# 02 — DAGSTER ATTEMPT at multi-cluster GPU routing
# Pair: 02_multicluster_routing_union.py
#
# Dagster has no `queue=` knob. With the dagster-k8s executor you
# steer placement via per-asset `op_tags` carrying raw K8s pod-spec
# fragments. Works on ONE cluster. For 3 real clusters you reach
# for SkyPilot / KubeFlow / Argo on top — the stitched-stack tax.

import dagster as dg


def k8s(pool: str, gpu: int | None = None, cpu: str = "4", mem: str = "16Gi"):
    """Helper to build the dagster-k8s tag dict — untyped K8s YAML
    smuggled into a Python dict. Typos here are silently ignored."""
    resources = {"cpu": cpu, "memory": mem}
    if gpu:
        resources["nvidia.com/gpu"] = str(gpu)
    return {"dagster-k8s/config": {
        "container_config": {"resources": {"requests": resources}},
        "pod_spec_config": {"node_selector": {"example.com/pool": pool}},
    }}


@dg.asset(op_tags=k8s("cpu-curation", cpu="16", mem="64Gi"))
def curated_shards() -> str:
    return "s3://training/dt=2026-05-27/"


@dg.asset(op_tags=k8s("h100-pretrain", gpu=8, cpu="32", mem="512Gi"))
def pretrain_checkpoint(curated_shards: str) -> str:
    return "s3://checkpoints/v42/"


@dg.asset(op_tags=k8s("a100-finetune", gpu=4, cpu="16", mem="128Gi"))
def finetuned_adapter(pretrain_checkpoint: str, curated_shards: str) -> str:
    return "s3://adapters/v42/"


defs = dg.Definitions(assets=[curated_shards, pretrain_checkpoint, finetuned_adapter])

# Differences from the Union version:
#   - Single cluster only. 3 clusters = reach for SkyPilot/Argo on top.
#   - Placement is untyped K8s YAML, not a typed argument.
#   - No `interruptible=True` abstraction — express via tolerations.
#   - Image management is separate (CI does `docker build`).
