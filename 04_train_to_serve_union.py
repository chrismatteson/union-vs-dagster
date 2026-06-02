# 04 — UNION STRENGTH: training → serving in one program
# Pair: 04_train_to_serve_dagster.py
#
# Pretrain on H100s, vLLM serving picks up the new checkpoint.
# The wire is `Parameter(value=RunOutput(...))` on the
# AppEnvironment — Union resolves the latest pretrain output
# and injects it as the MODEL_URI env var on the next replica.

import flyte
from flyte.app import AppEnvironment, Parameter, RunOutput, Scaling

img = flyte.Image.from_debian_base(python_version=(3, 12))

h100_env = flyte.TaskEnvironment(
    name="pretrain",
    image=img.with_pip_packages("torch", "transformers"),
    resources=flyte.Resources(gpu="H100:8", cpu="32", memory="512Gi"),
    queue="h100-pretrain",
)


@h100_env.task
async def pretrain(base_model: str) -> str:
    return f"s3://checkpoints/{base_model.replace('/', '_')}/"  # mocked


vllm_app = AppEnvironment(
    name="vllm-serve",
    image=img.with_pip_packages("vllm"),
    resources=flyte.Resources(gpu="H100:1", cpu="16", memory="128Gi"),
    cluster_pool="inference-pool",
    port=8000,
    scaling=Scaling(replicas=(1, 8)),
    parameters=[Parameter(
        name="MODEL_URI", type="string", env_var="MODEL_URI",
        value=RunOutput(type="string",
                        task_name="pretrain.pretrain",
                        task_auto_version="latest"),
    )],
    args=["vllm", "serve", "--host", "0.0.0.0", "--port", "8000"],
)


orch = flyte.TaskEnvironment(name="orch")


@orch.task
async def train_and_deploy(base_model: str = "meta-llama/Llama-3.1-8B") -> str:
    ckpt = await pretrain(base_model=base_model)
    # flyte.deploy(vllm_app)  # rolling redeploy; new replica reads `ckpt`
    return ckpt

# One control plane owns training, the checkpoint blob, and the
# serving replica. When the rollout breaks, one place to look.
