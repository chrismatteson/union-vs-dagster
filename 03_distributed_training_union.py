# 03 — UNION STRENGTH: gang-scheduled multi-node PyTorch
# Pair: 03_distributed_training_dagster.py
#
# 4 nodes × 8 H100s = 32 GPUs, NCCL, elastic restart on worker death.
# In v2 it's `plugin_config=Elastic(...)`. SDK generates the
# PyTorchJob CRD, headless rdzv service, env vars, restart policy.

import flyte
from flyteplugins.pytorch import Elastic

env = flyte.TaskEnvironment(
    name="pretrain",
    image=flyte.Image.from_debian_base(python_version=(3, 12))
        .with_pip_packages("torch", "transformers"),
    resources=flyte.Resources(cpu="32", memory="512Gi", gpu="H100:8", shm="128Gi"),
    queue="h100-pretrain",
    plugin_config=Elastic(
        nnodes=4,                          # gang: 4 pods scheduled together
        nproc_per_node=8,                  # one process per H100
        max_restarts=2,                    # elastic agent retries the group
        nccl_async_error_handling=True,    # crash-exit on stuck collective
        nccl_collective_timeout_sec=300,   # bound worst-case detection time
    ),
)


@env.task
async def pretrain(base_model: str, steps: int = 10_000) -> str:
    import torch.distributed as dist
    dist.init_process_group(backend="nccl")  # RANK/WORLD_SIZE injected by SDK
    rank = dist.get_rank()
    # ... model = build(); ddp = DDP(model); train_loop(...) ...
    ckpt = f"s3://checkpoints/{base_model.replace('/', '_')}/step={steps}/"
    if rank == 0:
        pass  # torch.save(...) — only rank-0 writes
    dist.destroy_process_group()
    return ckpt

# What the SDK does for you: JobSet CRD, headless service for rdzv,
# pod anti-affinity, env var injection, elastic restart, per-rank
# logs in one task view in the UI.
