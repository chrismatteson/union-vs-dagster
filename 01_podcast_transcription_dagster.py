# 01 — REAL podcast transcription pipeline (adapted from the official
#       dagster-modal-demo), running Whisper LOCALLY instead of on Modal.
# Pair: 01_podcast_transcription_union.py
# Load: dg dev
#
# Source: https://github.com/dagster-io/dagster-modal-demo
#   (RSS feed -> audio -> Whisper transcript -> OpenAI summary -> e-mail)
# We keep the real spine — an RSS sensor that registers one DynamicPartition per
# episode, a download asset, and a Whisper-transcription asset — but run
# `openai-whisper` in-process and drop the Cloudflare-R2 / OpenAI / Gmail
# integrations so the example runs on a laptop.
#
# THE COMPARISON (see the union pair): in dagster-modal-demo Dagster does NOT
# run Whisper itself. The transcript asset shells the GPU work out to Modal via
# Dagster Pipes — `modal.run("modal_project.transcribe")` — so an external
# platform owns the transcription container, image, and hardware. Dagster
# orchestrates and ferries metadata back over Pipes. The union pair runs the
# exact same Whisper transcription as a first-class task with its own image and
# resources, no second platform. (We removed Modal here only so it runs offline;
# the structural point is unchanged.)

import json
import os
from pathlib import Path

import dagster as dg
import feedparser
import requests

DATA_DIR = Path(__file__).parent / ".podcast_data"
RSS_URL = os.environ.get("PODCAST_RSS", "https://changelog.com/practicalai/feed")
WHISPER_MODEL = os.environ.get("WHISPER_MODEL", "tiny")  # tiny ~= 75MB, fast on CPU
# Optional demo affordance: cap transcription length so a full episode doesn't
# take many minutes on a laptop CPU. The real example handles long audio by
# fanning segments across Modal containers; we just trim.
WHISPER_MAX_SECONDS = os.environ.get("WHISPER_MAX_SECONDS")


def _sanitize(text: str) -> str:
    return "".join(c if c.isalnum() else "_" for c in text)[:120]


def _audio_url(entry) -> str:
    for link in entry.get("links", []):
        if link.get("type", "").startswith("audio"):
            return link["href"]
    for enc in entry.get("enclosures", []):
        return enc.get("href") or enc.get("url")
    raise ValueError("no audio enclosure found in RSS entry")


# Episodes aren't known at definition time -> dynamic partitions, registered by
# the sensor below (this is exactly what dagster-modal-demo does, per feed).
episode = dg.DynamicPartitionsDefinition(name="episode")


class AudioConfig(dg.Config):
    audio_url: str


@dg.asset(partitions_def=episode, compute_kind="python")
def podcast_audio(context: dg.AssetExecutionContext, config: AudioConfig) -> dg.MaterializeResult:
    """Download the episode audio for this partition (the source uploads to
    Cloudflare R2; we write local disk)."""
    DATA_DIR.mkdir(exist_ok=True)
    path = DATA_DIR / f"{context.partition_key}.mp3"
    if path.exists():
        return dg.MaterializeResult(metadata={"status": "cached", "path": str(path)})
    context.log.info("downloading %s", config.audio_url)
    resp = requests.get(config.audio_url, timeout=300)
    resp.raise_for_status()
    path.write_bytes(resp.content)
    return dg.MaterializeResult(
        metadata={"status": "downloaded", "bytes": len(resp.content), "path": str(path)}
    )


@dg.asset(partitions_def=episode, deps=[podcast_audio], compute_kind="whisper")
def podcast_transcript(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    """Transcribe the audio with OpenAI Whisper.

    In dagster-modal-demo this asset's body is essentially
    `modal.run("modal_project.transcribe", ...)` — Whisper runs on MODAL, not in
    this process. With Modal removed we load the model and transcribe locally;
    the union pair shows the same work running natively in a Flyte task.
    """
    import whisper

    audio_path = DATA_DIR / f"{context.partition_key}.mp3"
    out_path = audio_path.with_suffix(".json")
    if out_path.exists():
        return dg.MaterializeResult(metadata={"status": "cached", "path": str(out_path)})

    context.log.info("loading whisper model %s", WHISPER_MODEL)
    model = whisper.load_model(WHISPER_MODEL)
    audio = whisper.load_audio(str(audio_path))  # ffmpeg decode -> 16kHz float32
    if WHISPER_MAX_SECONDS:
        audio = audio[: int(float(WHISPER_MAX_SECONDS) * whisper.audio.SAMPLE_RATE)]
    result = model.transcribe(audio, language="en")
    text = result["text"].strip()
    out_path.write_text(json.dumps({"text": text}))

    return dg.MaterializeResult(
        metadata={"chars": len(text), "preview": text[:280], "path": str(out_path)}
    )


podcast_job = dg.define_asset_job(
    "podcast_job",
    selection=dg.AssetSelection.assets(podcast_audio, podcast_transcript),
    partitions_def=episode,
)


@dg.sensor(job=podcast_job, minimum_interval_seconds=300, default_status=dg.DefaultSensorStatus.STOPPED)
def rss_sensor(context: dg.SensorEvaluationContext):
    """Poll the feed; register one dynamic partition per recent episode and kick
    a run for it. (The source threads an etag cursor to fetch only new entries;
    we bound to the newest episode to keep the demo small.)"""
    feed = feedparser.parse(requests.get(RSS_URL, timeout=60).content)
    entries = feed.entries[:1]
    if not entries:
        return dg.SkipReason("no entries in feed")
    run_requests, keys = [], []
    for entry in entries:
        key = _sanitize(entry.get("id") or entry.get("title", "episode"))
        keys.append(key)
        run_requests.append(
            dg.RunRequest(
                partition_key=key,
                run_config=dg.RunConfig(
                    ops={"podcast_audio": AudioConfig(audio_url=_audio_url(entry))}
                ),
            )
        )
    return dg.SensorResult(
        run_requests=run_requests,
        dynamic_partitions_requests=[episode.build_add_request(keys)],
    )


defs = dg.Definitions(
    assets=[podcast_audio, podcast_transcript],
    jobs=[podcast_job],
    sensors=[rss_sensor],
)


# --- headless demonstration ---------------------------------------------------
# Run the real pipeline without the UI: register one dynamic partition for the
# newest episode (or a cached one), then materialize download + transcript,
# running Whisper LOCALLY in this process. This is the body the real
# dagster-modal-demo ships to Modal; here it runs in-process, no second platform.
if __name__ == "__main__":
    import glob

    # Rebind the module global (it was read at import, before this block ran) so
    # the asset's trim actually applies and a CPU run stays quick.
    WHISPER_MAX_SECONDS = os.environ.get("WHISPER_MAX_SECONDS", "60")

    cached = sorted(glob.glob(str(DATA_DIR / "*.mp3")))
    if cached:
        key = Path(cached[0]).stem
        audio_url = "cached"  # mp3 already on disk; download asset short-circuits
        print(f"using cached episode audio: {key}.mp3")
    else:
        feed = feedparser.parse(requests.get(RSS_URL, timeout=60).content)
        entry = feed.entries[0]
        key = _sanitize(entry.get("id") or entry.get("title", "episode"))
        audio_url = _audio_url(entry)
        print(f"discovered newest episode: {key}")

    # Force a real transcription (don't short-circuit on a stale cached .json).
    out_json = DATA_DIR / f"{key}.json"
    out_json.unlink(missing_ok=True)

    print(f"transcribing first {WHISPER_MAX_SECONDS}s with Whisper "
          f"'{WHISPER_MODEL}' locally (no Modal)...")
    with dg.DagsterInstance.ephemeral() as instance:
        instance.add_dynamic_partitions(episode.name, [key])
        result = dg.materialize(
            [podcast_audio, podcast_transcript],
            partition_key=key,
            run_config=dg.RunConfig(ops={"podcast_audio": AudioConfig(audio_url=audio_url)}),
            instance=instance,
        )
    mats = {m.asset_key.to_user_string(): m.metadata
            for m in result.get_asset_materialization_events()
            for m in [m.step_materialization_data.materialization]}
    tx = mats.get("podcast_transcript", {})
    print(f"\n  RUN SUCCESS={result.success}")
    if "chars" in tx:
        print(f"  transcript chars : {tx['chars'].value}")
        print(f"  preview          : {tx['preview'].value!r}")
    print("\n  Whisper ran in THIS process. In dagster-modal-demo this asset's body")
    print("  is `modal.run(...)` — the GPU/Whisper work runs on Modal, a second")
    print("  platform Dagster orchestrates via Pipes. Union runs it as a native task.")

# Differences from the union pair:
#   - Dagster orchestrates but offloads the GPU/Whisper compute to Modal (Pipes);
#     here we removed Modal and run it locally. The transcription image + hardware
#     are NOT a Dagster concept — they live in the Modal app in the real repo.
#   - Per-episode work is a registered DynamicPartition (own run + history +
#     "transcribe just this episode"), grown by the RSS sensor.
