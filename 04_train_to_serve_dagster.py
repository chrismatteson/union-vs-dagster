# 04 — DAGSTER ATTEMPT at training-to-serving
# Pair: 04_train_to_serve_union.py
#
# Dagster has no long-running app primitive. An asset materializes
# and finishes; a serving endpoint is a service. Standard shape:
# asset writes a KServe YAML to Git, Argo CD rolls it out, a sensor
# polls KServe to close the loop. Three systems, three audit logs.

import textwrap
import dagster as dg

KSERVE_YAML = textwrap.dedent("""
    apiVersion: serving.kserve.io/v1beta1
    kind: InferenceService
    metadata: {{name: vllm-serve, namespace: ml-serving}}
    spec:
      predictor:
        containers:
        - name: vllm
          image: vllm/vllm-openai:latest
          args: ["--model", "{model_uri}", "--port", "8000"]
          resources: {{limits: {{nvidia.com/gpu: 1}}}}
""").strip()


@dg.asset
def pretrain_checkpoint() -> str:
    return "s3://checkpoints/v42/"  # see file 03 for the real version


@dg.asset(deps=[pretrain_checkpoint])
def vllm_deployment_spec(
    context: dg.AssetExecutionContext, pretrain_checkpoint: str
) -> str:
    """Materializing this asset = writing a YAML to a Git repo.
    The actual rollout is owned by Argo CD watching that repo."""
    yaml_doc = KSERVE_YAML.format(model_uri=pretrain_checkpoint)
    # write file, git add/commit/push  →  Argo CD picks it up
    context.add_output_metadata({"model_uri": pretrain_checkpoint,
                                 "rollout_via": "argo-cd (out of band)"})
    return yaml_doc


@dg.sensor(asset_selection=dg.AssetSelection.assets("vllm_deployment_spec"))
def kserve_rollout_complete(context):
    # poll KServe; emit downstream materialization when generation
    # matches and status.url is set. Dozens of lines, omitted.
    return dg.SkipReason("not implemented")


defs = dg.Definitions(
    assets=[pretrain_checkpoint, vllm_deployment_spec],
    sensors=[kserve_rollout_complete],
)

# Not a Dagster bug — Dagster is an orchestrator, not an app
# platform. The architectural question: do you want model-serving
# in your orchestrator (Union), or in a separate system
# (Dagster + KServe + Argo CD)?
