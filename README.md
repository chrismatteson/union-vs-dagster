# Dagster vs Union v2 — side-by-side scenarios

Four head-to-head comparisons aimed at a foundation-model-training team
running on a mix of K8s clusters (H100 pretrain, A100 fine-tune, CPU
curation). Each comparison is two files — open the pair in split-pane
VS Code and walk through them top-to-bottom. Numbered so they sort.

## 01 — Time-partitioned assets + range backfill **(Dagster wins)**

- [01_partitioned_backfill_dagster.py](01_partitioned_backfill_dagster.py) — `DailyPartitionsDefinition`, asset checks, freshness policy, range backfill is one UI click. Loads in `dagster dev`.
- [01_partitioned_backfill_union.py](01_partitioned_backfill_union.py) — `flyte.map` over a date list plus a Cron trigger. Works, but no catalog of partitions, no per-day heatmap, no "include downstream" affordance. Union's Artifacts roadmap (H2 2026) is meant to close this.

## 02 — Routing tasks across heterogeneous K8s clusters **(Union wins)**

- [02_multicluster_routing_union.py](02_multicluster_routing_union.py) — `queue="h100-pretrain"` / `queue="a100-finetune"` / `queue="cpu-curation"` on three `TaskEnvironment`s; one parent task chains across all three clusters in one program.
- [02_multicluster_routing_dagster.py](02_multicluster_routing_dagster.py) — `dagster-k8s` executor with per-asset `op_tags` carrying raw `nodeSelector` / `tolerations` dicts. Single-cluster only; multi-cluster means reaching for SkyPilot / KubeFlow on top.

## 03 — Gang-scheduled multi-node PyTorch training **(Union wins)**

- [03_distributed_training_union.py](03_distributed_training_union.py) — `plugin_config=Elastic(nnodes=4, nproc_per_node=8, ...)` on the `TaskEnvironment`. NCCL timeout knobs, elastic restart, per-rank logs — all in the SDK. Verified against `flyteplugins.pytorch` 2.3.6.
- [03_distributed_training_dagster.py](03_distributed_training_dagster.py) — an asset whose body templates a `PyTorchJob` YAML and shells out to `kubectl apply`. Polling, log streaming, per-rank failure surfacing all on you. Dagster doesn't pretend this is its job.

## 04 — Training output → serving deployment in one program **(Union wins)**

- [04_train_to_serve_union.py](04_train_to_serve_union.py) — `AppEnvironment` with `parameters=[Parameter(value=RunOutput(task_name=..., latest))]` wires the upstream pretrain checkpoint into the next vLLM replica as an env var. One control plane owns training, the checkpoint blob, and the serving replica.
- [04_train_to_serve_dagster.py](04_train_to_serve_dagster.py) — Dagster writes a KServe `InferenceService` YAML to a Git repo; Argo CD rolls it out; a sensor polls KServe to close the loop. Three systems, three audit logs. Honest framing: this isn't a Dagster bug, it's an architectural choice — Dagster is an orchestrator, not an app platform.

---

## Honest scorecard

|                                | Dagster        | Union v2       |
|--------------------------------|----------------|----------------|
| Partition-aware lineage + UI   | **first-class** | scripted       |
| Multi-cluster GPU routing      | k8s YAML       | **first-class** |
| Gang-scheduled distributed     | external CRD   | **one decorator** |
| Training → serving in one SDK  | not the model  | **first-class** |

## One-liner takeaway

> Dagster owns partition-aware data lineage; Union v2 owns multi-cluster training-to-serving in one SDK. A foundation-model team typically has both problems — the question is which one is worth stitching around.

---

## Spot-check commands

```bash
# Dagster files — load in the UI:
dagster dev -f 01_partitioned_backfill_dagster.py
dagster dev -f 02_multicluster_routing_dagster.py
dagster dev -f 03_distributed_training_dagster.py
dagster dev -f 04_train_to_serve_dagster.py

# Union files — register or run against the demo cluster:
flyte run --remote 02_multicluster_routing_union.py end_to_end \
    --day 2026-05-27 --base_model meta-llama/Llama-3.1-8B
flyte run --remote 04_train_to_serve_union.py train_and_deploy \
    --base_model meta-llama/Llama-3.1-8B
```

All 8 files load cleanly under `dagster==1.13.6` and `flyte==2.3.6` (verified by import) in `.venv/`.
