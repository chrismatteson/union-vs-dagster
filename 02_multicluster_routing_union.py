# 02 — UNION STRENGTH: route tasks to specific K8s clusters
# Pair: 02_multicluster_routing_dagster.py
#
# Three clusters registered with Union: H100, A100, CPU.
# `queue=` on each TaskEnvironment is the placement primitive.
# One parent task chains across all three.

import flyte

img = flyte.Image.from_debian_base(python_version=(3, 12))

cpu_env = flyte.TaskEnvironment(
    name="curate",
    resources=flyte.Resources(cpu="16", memory="64Gi"),
    queue="cpu-curation",
)

a100_env = flyte.TaskEnvironment(
    name="finetune",
    resources=flyte.Resources(cpu="16", memory="128Gi", gpu="A100:4"),
    queue="a100-finetune",
    interruptible=True,  # spot OK
)

h100_env = flyte.TaskEnvironment(
    name="pretrain",
    resources=flyte.Resources(cpu="32", memory="512Gi", gpu="H100:8"),
    queue="h100-pretrain",
    interruptible=False,
)


@cpu_env.task
async def curate(day: str) -> str:
    return f"s3://training/dt={day}/"

@h100_env.task
async def pretrain(training_uri: str) -> str:
    return "s3://checkpoints/v42/"

@a100_env.task
async def finetune(ckpt: str, training_uri: str) -> str:
    return "s3://adapters/v42/"


orch = flyte.TaskEnvironment(name="orch")


@orch.task
async def end_to_end(day: str) -> str:
    shards = await curate(day=day)          # → CPU pool
    ckpt = await pretrain(training_uri=shards)  # → H100 pool
    return await finetune(ckpt=ckpt, training_uri=shards)  # → A100 pool

# Per-call override also works: `@h100_env.task(queue="a100-finetune")`
# for a one-off cheap experiment. One control plane, one CLI, one UI.
