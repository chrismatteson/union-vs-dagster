# 03 — DAGSTER ATTEMPT at multi-node distributed training
# Pair: 03_distributed_training_union.py
#
# A Dagster step is ONE pod (k8s executor) or ONE process. No
# decorator produces a PyTorchJob CRD. Realistic patterns:
#   1. Asset wraps `kubectl apply` of a hand-written CRD (below).
#   2. dagster-ray to launch a RayJob (still maintaining Ray).
#   3. Asset submits to KubeFlow Pipelines and polls.

import textwrap
import dagster as dg

PYTORCHJOB_YAML = textwrap.dedent("""
    apiVersion: kubeflow.org/v1
    kind: PyTorchJob
    metadata: {{name: {job_name}, namespace: ml-training}}
    spec:
      elasticPolicy: {{rdzvBackend: c10d, nProcPerNode: 8, maxRestarts: 2}}
      pytorchReplicaSpecs:
        Worker:
          replicas: 4
          template:
            spec:
              nodeSelector: {{example.com/pool: h100-pretrain}}
              containers:
              - name: pytorch
                image: registry.example.com/pretrain:{image_tag}
                command: ["torchrun", "--nnodes=4", "--nproc-per-node=8", "train.py"]
                resources: {{limits: {{nvidia.com/gpu: 8}}}}
""").strip()


@dg.asset
def pretrain_checkpoint(context: dg.AssetExecutionContext) -> str:
    """Submits a PyTorchJob and polls until done. Everything inside
    this asset is glue — Dagster is orchestrating the thing that
    does the training, not doing the training."""
    job = f"pretrain-{context.run.run_id[:7]}"
    yaml_doc = PYTORCHJOB_YAML.format(job_name=job, image_tag="abc1234")
    context.log.info(f"submitting:\n{yaml_doc}")

    # subprocess.run(["kubectl", "apply", "-f", "-"], input=yaml_doc, ...)
    # while not job_completed(job): time.sleep(30); stream_pod_logs(...)
    # if not job_succeeded(job): raise Exception("check rank-0 logs in K8s")

    return "s3://checkpoints/v42/"


defs = dg.Definitions(assets=[pretrain_checkpoint])

# What you own that Union owns for you: YAML templating, K8s polling,
# log fan-in from N pods, per-rank failure surfacing, CRD cleanup
# on retry/cancel, image build pipeline. Switching CRDs (Kubeflow →
# JobSet → MPI Operator) is a rewrite of this asset.
