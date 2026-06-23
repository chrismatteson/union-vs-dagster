# Dagster vs Union v2 — side-by-side scenarios

Nine head-to-head comparisons. Each is two files — open the pair in split-pane
VS Code and read them top-to-bottom. Numbered so they sort.

**Every example in this repo was actually run.** Each file has a `__main__` (or a
`dg dev` job) that executes the real thing and prints what happened; the numbers
in this README came from those runs, not from a sketch. Where a behavior can't be
reproduced on a laptop, the file says so out loud and the "Verified" tables below
record exactly which backend produced each result.

Two groups:

- **01–05 — the runtime / hardware.** Where heavy compute runs (01), typed
  failures (02), warm pools (03), per-call resources (04), dynamic partitions
  (05). 01 is a real Whisper pipeline ported from an official Dagster example;
  05 is a case Dagster wins.
- **06–09 — the developer experience.** The things you feel on every line: the
  workflow is just imperative Python (06), the same code runs local and remote
  (07), one-line caching (08), typed data hand-offs with no IO managers (09).
  This is where Union's "it's just Python, the platform is the runtime" model
  separates most from Dagster's declarative asset/op graph.

## What actually runs where (read this first)

The Union side has three possible backends, and **they are not equivalent** — one
of the five scenarios is a Union *commercial-platform* feature that the
open-source Flyte stack does not implement:

| | OSS Flyte devbox (local k3s) | Union commercial cloud |
|---|---|---|
| 01 native Whisper task | ✅ runs | ✅ runs |
| 02 OOM → retry bigger   | ✅ **real OOMKill** at 250Mi → retry @1Gi | ✅ |
| 03 warm worker pool     | ❌ **no reuse** — 60 cold pods | ✅ **reuse: 60 calls → 4 workers** |
| 04 per-call resources   | ✅ three distinctly-sized pods | ✅ |
| 06 imperative recursion | ✅ real multi-node tree | ✅ |
| 07 local ↔ remote       | ✅ `--local` in-proc == remote | ✅ |
| 08 one-line caching     | ❌ no-op (no catalog service) | ✅ **cache hit: 25s → 0s** |
| 09 typed File/dataclass | ✅ auto-offloaded artifact | ✅ |

So 02, 04, 06, 07, 09 are genuine **OSS Flyte** advantages over Dagster. Two
scenarios — **03** (warm reuse via `ReusePolicy`) and **08** (caching) — depend on
platform services (the actor pool and the data catalog) that the minimal
flyte-binary devbox doesn't run, so they no-op on OSS and engage on the **Union
platform**. This repo verifies both on the real Union cloud and is explicit about
the OSS gap.

## 01 — Podcast transcription with Whisper **(real work; Union runs it natively)**

Ported from the official **[dagster-modal-demo](https://github.com/dagster-io/dagster-modal-demo)** (RSS → audio → Whisper transcript → summary → e-mail). Both sides do the same real work: parse a live RSS feed, download an episode, transcribe it with `openai-whisper`. The difference is *where the GPU work runs*.

- [01_podcast_transcription_dagster.py](01_podcast_transcription_dagster.py) — RSS sensor registers one `DynamicPartition` per episode; a download asset, then a transcript asset. In the real repo the transcript asset **offloads Whisper to Modal via Dagster Pipes** (`modal.run("modal_project.transcribe")`) — Dagster orchestrates, Modal owns the transcription image + GPU. (Here Modal is removed so it runs locally; everything else is faithful.)
- [01_podcast_transcription_union.py](01_podcast_transcription_union.py) — the same Whisper transcription runs as a **first-class Flyte task**: the deps live in the task's own `Image`, the hardware comes from `Resources(cpu/gpu=...)`, and the per-episode fan-out is `flyte.map`. One platform, one definition — no Pipes/Modal second hop.

> **Verified.** Dagster side (local, `python 01_..._dagster.py`): Whisper `tiny`
> transcribed the first 60s of a live *Practical AI* episode → `RUN SUCCESS=True`,
> 859 chars. Union side (devbox, run `rwqdh77bdmdqqgb9pwgg`): native Whisper task
> → all pods `Completed`.

## 02 — Retry an OOMed task with more memory **(Union — works on OSS Flyte)**

- [02_oom_retry_union.py](02_oom_retry_union.py) — a 250Mi task allocates ~800MB and is OOMKilled; Union raises a typed `flyte.errors.OOMError` into the parent, which retries the **same** task with `.override(resources=memory="1Gi")`. One try/except.
- [02_oom_retry_dagster.py](02_oom_retry_dagster.py) — a `RetryPolicy` re-runs the same op with the **same** pod spec, so an OOMKill (exit 137) just retries into the same wall. No typed OOM exception reaches your code; escalation has to come from an out-of-band run-failure sensor that relaunches the whole run bigger. (`python 02_..._dagster.py` runs the whole escalation and prints the scorecard.)

> **Verified.** Union (devbox, run `rlspn5ntjnpzbs9pqdm2`): the 250Mi pod was
> **genuinely OOMKilled (exit 137)** — `kubectl` shows pod `…-64n3…` in state
> `OOMKilled` — the typed error reached the parent (`OOM at 250Mi (OOMKilled);
> retrying the same task at 1Gi`), and the 1Gi retry pod `Completed`. Dagster
> (local): 3 attempts at 250Mi all failed (`success=False`); only the out-of-band
> relaunch at 1Gi succeeded.
>
> *Honest caveat on the Dagster side:* a Mac has no cgroup and won't honor
> `RLIMIT_AS`, so the Dagster file can't trigger a *real* kernel OOM locally — it
> stands in for one (an op whose cap is below the workload "dies"). The
> orchestration limitation it demonstrates — no per-retry memory bump, escalation
> only out-of-band — is real and identical on a cluster. The **Union** OOM above
> is genuine (a real cgroup OOMKill on the devbox).

## 03 — Warm container pool for fast fan-out **(Union — *platform* feature only)**

- [03_warm_reuse_union.py](03_warm_reuse_union.py) — `reusable=flyte.ReusePolicy(replicas=(1,4), idle_ttl=300)` keeps warm workers alive; 60 sub-second calls should land on ≤4 already-running containers. Each call reports its `hostname:pid`; `fan_out` counts the distinct workers — that count *is* the proof.
- [03_warm_reuse_dagster.py](03_warm_reuse_dagster.py) — no warm-worker primitive. The multiprocess executor spawns a fresh process per step (60 steps = 60 workers); the k8s executor makes every dynamic step a fresh pod (60 cold starts). (`python 03_..._dagster.py` runs it and prints the distinct-worker count.)

> **Verified — same file, three backends, one metric (60 calls → distinct workers):**
>
> | Backend | distinct workers | reuse? |
> |---|---|---|
> | **Union commercial cloud** (run `u6s4j7j2vhqlp5brgsn6`) | **4** (`warm-pool-…` actors) | ✅ yes |
> | Union OSS devbox (run `r8rd6xmd8b96vc9qrvrb`) | 60 (one pod each) | ❌ no |
> | Dagster multiprocess (local) | 60 (one process each) | ❌ no |
>
> The win is real but it's a **Union-platform** win: `ReusePolicy`/actors only
> engages on the Union commercial backend. On OSS Flyte it's a no-op and you get
> the same cold-per-call behavior as Dagster.

## 04 — Same task, different hardware per call **(Union — works on OSS Flyte)**

- [04_resource_override_union.py](04_resource_override_union.py) — one `process` task invoked at three sizes via `.override(resources=...)`, with the size chosen at the call site from the data.
- [04_resource_override_dagster.py](04_resource_override_dagster.py) — an op's resources live in its definition (tags), fixed at load time. Three sizes = three ops (same body duplicated) and structural routing; you can't vary one op's pod spec per invocation. (`python 04_..._dagster.py` runs it and prints the structural routing table.)

> **Verified.** Union (devbox, run `rhj44pbx2pmqrmcxmg6s`): the one `process` task
> launched **three pods with distinct specs** — `{cpu:1, mem:256Mi}`,
> `{cpu:2, mem:1Gi}`, `{cpu:4, mem:2Gi}` — chosen per call. Dagster (local): three
> separate op defs (`process_small/medium/large`), size fixed in each def; routing
> is structural (which op you wired), not a runtime decision.

## 05 — Dynamic, runtime-registered partitions **(Dagster wins)**

- [05_dynamic_partitions_dagster.py](05_dynamic_partitions_dagster.py) — a sensor polls the **live GitHub releases API** and registers each release tag as a `DynamicPartition` (`build_add_request`); a per-tag asset fetches real release metadata. Each tag becomes an addressable, individually-runnable partition with its own history. (`python 05_..._dagster.py` discovers tags, registers the catalog, materializes the newest.)
- [05_dynamic_partitions_union.py](05_dynamic_partitions_union.py) — discover the same release tags from the live API at runtime and `flyte.map` over them. Works, but the keys are ephemeral to the run: no persistent partition catalog, no per-tag heatmap, no sensor-grown partition set.

> **Verified.** Dagster (local): discovered 5 live tags (`1.13.6 … 1.13.10`),
> registered a 5-key partition catalog, materialized the newest → `RUN SUCCESS=True`.
> Union (devbox, run `r8tzncbhs28nqqsv27jr`): discover + `flyte.map` over 5 tags →
> 7 pods (`parent` + `discover` + 5 per-tag), all `Completed` — but no durable,
> per-key catalog.

---

# 06–09 — the developer experience

The first five are about *where compute runs*. These four are about *what writing
the pipeline feels like* — the everyday DX where Union's "plain imperative Python,
platform is the runtime" model diverges most from Dagster's declarative graph.

## 06 — The workflow is just imperative Python **(Union)**

- [06_dynamic_workflow_union.py](06_dynamic_workflow_union.py) — adaptively bisect a range until each chunk is small enough, with ordinary `if` / recursion / `asyncio.gather`. A task **calls itself**; the DAG's depth and width are decided at runtime from the data, and each split/leaf is its own observable, retryable task node.
- [06_dynamic_workflow_dagster.py](06_dynamic_workflow_dagster.py) — a Dagster graph is built at definition time. `DynamicOut` gives one level of fan-out but can't nest, and an op can't recurse, so a data-dependent *depth* isn't expressible. The only way to get the behavior is to run the whole recursion inside **one op** — collapsing the tree to a single node. (`python 06_..._dagster.py`.)

> **Verified.** Same shape both sides (`n=20`): 4 leaves, depth 3, `sum(0..20)=190`.
> Union (devbox, run `rxg547qc65dkl58jdvzq`): the recursion ran as a **real
> multi-node tree** (12 pods — each split/leaf its own task). Dagster (local): same
> tree, but **1 graph node** (the 7 recursive calls hidden inside the op — no
> per-leaf parallelism/retries/lineage). *Note: each Union `split` holds a pod
> while awaiting its children, so a deep tree needs real cluster capacity; the
> single-node devbox caps the demo at depth 3.*

## 07 — Same code runs local and remote **(Union — tighter inner loop)**

- [07_local_to_remote_union.py](07_local_to_remote_union.py) — `flyte run --local file.py pipeline` runs the **exact task body** in-process with no cluster (~1s); `flyte run file.py pipeline` runs the same code as real pods. Image and resources are declared in code, so local and remote exercise one definition — scale out by flipping a flag.
- [07_local_to_remote_dagster.py](07_local_to_remote_dagster.py) — Dagster runs locally too (`execute_in_process`), but the local path **isn't** the deployed path: it forces the in-process executor and default IO managers, and the `dagster-k8s/config` resource tags are inert. A green local run doesn't validate the executor, IO managers, or pod resources that only bite once deployed. (`python 07_..._dagster.py`.)

> **Verified.** Union: `flyte run --local` → in-process `o0={n:6, sum:25,
> mean:4.17}`, identical to the remote run (devbox, run `rb65b6fkmt2px4d4lvr2`,
> `cleaned 8→6 rows; stats={n:6, sum:25, mean:4.17}`). Dagster (local): runs, but
> the 2cpu/2Gi tags, the k8s executor, and prod IO managers are **not exercised**.

## 08 — Input-keyed caching in one line **(Union — *platform* feature)**

- [08_caching_union.py](08_caching_union.py) — `cache=flyte.Cache("auto")` memoizes a task on its inputs + function body. Call it again with the same inputs and it doesn't re-execute — no pod is even launched. One argument; no IO manager, no code-version bookkeeping.
- [08_caching_dagster.py](08_caching_dagster.py) — Dagster has no one-line, input-keyed task memoization; re-running a job recomputes. The intended "don't recompute" path is the asset model (`code_version` + staleness + auto-materialize) — more setup, a different mental model. (`python 08_..._dagster.py` runs the job twice.)

> **Verified — like 03, a Union-platform feature (needs the data catalog the
> minimal devbox doesn't run):**
>
> | Backend | 2nd call with same input |
> |---|---|
> | **Union commercial cloud** (runs `uz4x6f…` / `uphrth…`) | `expensive` **25s → 0s** (cache hit, no pod) |
> | Union OSS devbox | recomputed — real pod, `COMPUTING` printed (no catalog) |
> | Dagster (local) | `expensive` body executed **2×** across 2 runs |

## 09 — Typed data hand-offs, no IO managers **(Union)**

- [09_typed_io_union.py](09_typed_io_union.py) — a task returns a `@dataclass` or a `flyte.io.File`; the next task takes it as a typed parameter. Flyte serializes the dataclass and auto-offloads the `File` to blob storage, passing a reference. No IO manager to author or wire — the function signature is the data contract.
- [09_typed_io_dagster.py](09_typed_io_dagster.py) — Dagster passes outputs through IO managers. A dataclass round-trips via the default pickle manager, but for a file artifact there's no typed `File` to return: you hand back a path string and own the storage, or author a custom IOManager. (`python 09_..._dagster.py`.)

> **Verified.** Union (devbox, run `rmppjqp486qgs9shv528`): `Stats(n=4, total=100,
> mean=25.0)` passed as a dataclass, and the report `File` was **auto-offloaded to
> blob storage** (`…/report.txt`) and read back downstream — no IO manager.
> Dagster (local): dataclass round-trips via the default IO manager; the file is a
> **bare path string** the op manages by hand.

---

## Honest scorecard

|                                   | Dagster              | Union v2          | Where Union's edge lives |
|-----------------------------------|----------------------|-------------------|--------------------------|
| Run GPU/Whisper compute (01)      | offload to Modal     | **native task**   | OSS Flyte |
| Retry an OOM with more memory (02)| sensor relaunch      | **one `.override`** | OSS Flyte (real OOMKill verified) |
| Warm worker pool for fan-out (03) | cold pod / process   | **`ReusePolicy`** | **Union platform only** (OSS = no reuse) |
| Per-call resource selection (04)  | N op defs            | **`.override`**   | OSS Flyte |
| Dynamic, registered partitions (05)| **first-class**     | re-discovered/run | — (Dagster wins) |
| Imperative recursion / runtime DAG (06)| 1 op (tree hidden) | **recursion is just `await`** | OSS Flyte |
| Same code local & remote (07)     | local ≠ deployed path| **`--local` → `run`** | OSS Flyte |
| One-line input-keyed cache (08)   | asset code_version   | **`cache="auto"`** | **Union platform only** (OSS = no-op) |
| Typed File/dataclass hand-off (09)| IO managers          | **typed return value** | OSS Flyte |

## One-liner takeaway

> Dagster owns partition-aware data lineage (05). Union v2 owns the *runtime* and
> the *programming model* — it runs heavy compute natively (01), hands typed
> failures to your code so an OOM becomes a one-line `.override` retry (02), and
> re-shapes a task's hardware per call (04); and the workflow is just imperative
> Python — recursion is `await` (06), the same code runs local and remote (07),
> and data hand-offs are typed return values, not IO managers (09) — all on OSS
> Flyte. Two edges (warm pools 03, caching 08) need the **Union commercial
> platform**; on OSS Flyte they fall back to Dagster-like behavior.

---

## Setup (one environment for both sides)

A single `uv sync` installs both the Dagster and the Union/flyte stacks:

```bash
uv sync                 # dagster + dagster-dg-cli + dagster-webserver + flyte
source .venv/bin/activate
```

System deps for the Whisper example (01): `ffmpeg` on PATH. The `tiny` model
downloads on first use (~75MB).

### Run the Dagster side

Every Dagster file runs headless and prints what it did:

```bash
python 01_podcast_transcription_dagster.py   # real Whisper, first 60s (WHISPER_MAX_SECONDS)
python 02_oom_retry_dagster.py               # retry-into-the-wall, then out-of-band escalate
python 03_warm_reuse_dagster.py              # 60 steps -> 60 distinct workers (no reuse)
python 04_resource_override_dagster.py       # 3 fixed-size ops, structural routing
python 05_dynamic_partitions_dagster.py      # live tags -> registered partition catalog
python 06_dynamic_workflow_dagster.py        # recursion collapsed into 1 op node
python 07_local_to_remote_dagster.py         # local run skips the deployed config
python 08_caching_dagster.py                 # same job twice -> recomputes both times
python 09_typed_io_dagster.py                # dataclass via IO manager; file is a bare path
```

Or serve all five as one code location at http://localhost:3000 and drive them
from the UI (turn on `rss_sensor` / `release_sensor`, launch jobs from **Jobs**):

```bash
dg dev
```

### Run the Union side

The union files run against a Flyte/Union cluster via `flyte.init_from_config()`.

**Local OSS devbox** (verifies 01, 02, 04, 05 — *not* 03's reuse):

```bash
flyte start devbox                                          # one-time: local k3s at :30080
flyte create project --id flytesnacks --name flytesnacks    # one-time, if missing
# .flyte/config.yaml points at dns:///localhost:30080 (NOTE: no /v2 suffix — that
# path 404s project/upload calls; the /v2 path is the UI only).

flyte run --project flytesnacks --domain development 01_podcast_transcription_union.py transcribe_feed
flyte run --project flytesnacks --domain development 02_oom_retry_union.py failure_recovery
flyte run --project flytesnacks --domain development 03_warm_reuse_union.py fan_out --n 30   # NO reuse here
flyte run --project flytesnacks --domain development 04_resource_override_union.py dispatch --shards '["a-small","b-med","c-big"]'
flyte run --project flytesnacks --domain development 05_dynamic_partitions_union.py ingest
flyte run --project flytesnacks --domain development 06_dynamic_workflow_union.py main --n 20 --threshold 5
flyte run --project flytesnacks --domain development 07_local_to_remote_union.py pipeline
flyte run --project flytesnacks --domain development 08_caching_union.py main --x 21   # cache no-ops on OSS
flyte run --project flytesnacks --domain development 09_typed_io_union.py main

# 07's whole point — the same file, in-process, no cluster (~1s):
flyte run --local 07_local_to_remote_union.py pipeline
```

**Union commercial cloud** (required to see 03's warm reuse and 08's cache engage):

```bash
# ~/.union/config.yaml -> demo.hosted.unionai.cloud (org demo, project chrismatteson)
flyte --config ~/.union/config.yaml run 03_warm_reuse_union.py fan_out --n 30
# fan_out prints: "60 calls ran on 4 distinct workers"
flyte --config ~/.union/config.yaml run 08_caching_union.py main --x 21   # run twice; 2nd is a cache hit
```

## Verified runs (this pass)

All five Union files reached `Completed`/`SUCCEEDED`; the Dagster files all ran
headless to `RUN SUCCESS`. Ground truth for the cluster runs is pod state in k3s
(the 2.3.8 CLI's phase table is unreliable against the 2.5.x devbox backend).

| # | Union run | Backend | Evidence |
|---|-----------|---------|----------|
| 01 | `rwqdh77bdmdqqgb9pwgg` | devbox | native Whisper task, pods `Completed` |
| 02 | `rlspn5ntjnpzbs9pqdm2` | devbox | pod `OOMKilled` @250Mi (exit 137) → retry @1Gi `Completed` |
| 03 | `u6s4j7j2vhqlp5brgsn6` | **cloud** | 60 calls → **4** warm workers (reuse) |
| 03 | `r8rd6xmd8b96vc9qrvrb` | devbox | 60 calls → 60 workers (no reuse on OSS) |
| 04 | `rhj44pbx2pmqrmcxmg6s` | devbox | 3 pods: `{1/256Mi}`, `{2/1Gi}`, `{4/2Gi}` |
| 05 | `r8tzncbhs28nqqsv27jr` | devbox | discover + `flyte.map` over 5 tags, 7 pods `Completed` |
| 06 | `rxg547qc65dkl58jdvzq` | devbox | recursion → 4 leaves, depth 3, real multi-node tree (12 pods) |
| 07 | `rb65b6fkmt2px4d4lvr2` + `--local` | devbox + local | `--local` in-proc == remote (`stats={n:6,sum:25,mean:4.17}`) |
| 08 | `uz4x6ffwjm2vcnfnn9hs` / `uphrthbhlxcpdnqcvr9j` | **cloud** | `expensive` 25s → **0s** on 2nd call (cache hit) |
| 09 | `rmppjqp486qgs9shv528` | devbox | dataclass + auto-offloaded `File` (`…/report.txt`) read back |

Pinned in `pyproject.toml`: `dagster>=1.13.7`, `flyte>=2.3.6`, `openai-whisper`.
