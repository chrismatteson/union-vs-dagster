# 01 — UNION v2: the same real podcast transcription pipeline, with Whisper
#       running NATIVELY in a Flyte task (no external compute platform).
# Pair: 01_podcast_transcription_dagster.py
#
# The Dagster pair is the official dagster-modal-demo: RSS feed -> download
# audio -> Whisper transcript. Crucially, Dagster does NOT run Whisper itself —
# the transcript asset offloads to Modal via Dagster Pipes (`modal.run(...)`),
# so Modal owns the transcription container, image, and GPU. Dagster orchestrates
# across two platforms.
#
# Flyte runs the SAME `openai-whisper` transcription as a first-class task:
#   - the heavy deps live in the task's OWN image (built/shipped by Flyte),
#   - the hardware comes from the task's `resources` (add gpu=... for GPU),
#   - the per-episode fan-out is `flyte.map`.
# One platform, one definition. That's the whole comparison.

import flyte

# The transcription image is part of the task definition — there is no separate
# Modal app to deploy the way the Dagster example requires.
whisper_image = (
    flyte.Image.from_debian_base()
    .with_apt_packages("ffmpeg")
    .with_pip_packages("openai-whisper", "feedparser", "requests")
)

env = flyte.TaskEnvironment(
    name="podcast-transcription",
    image=whisper_image,
    resources=flyte.Resources(cpu="2", memory="4Gi"),  # add gpu="1" to transcribe on GPU
)

RSS_URL = "https://changelog.com/practicalai/feed"
WHISPER_MODEL = "tiny"


@env.task
async def discover_episodes(rss_url: str = RSS_URL, limit: int = 1) -> list[dict]:
    """Analog of the Dagster RSS sensor: list recent episodes (id + audio url).
    Here it's just a task; there's no persistent partition catalog behind it."""
    import feedparser
    import requests

    # Fetch with requests (certifi) then parse — feedparser's urllib fetch can
    # hit SSL cert errors in some envs.
    feed = feedparser.parse(requests.get(rss_url, timeout=60).content)
    episodes = []
    for entry in feed.entries[:limit]:
        audio_url = None
        for link in entry.get("links", []):
            if link.get("type", "").startswith("audio"):
                audio_url = link["href"]
                break
        if audio_url is None and entry.get("enclosures"):
            audio_url = entry.enclosures[0].get("href")
        episodes.append({"id": entry.get("id") or entry.get("title"), "audio_url": audio_url})
    return episodes


@env.task
async def transcribe_episode(episode: dict) -> dict:
    """Download + Whisper-transcribe ONE episode. This is the body that the
    Dagster pair sends to Modal; in Flyte it's an ordinary task running on the
    image/resources declared above."""
    import os
    import tempfile

    import requests
    import whisper

    resp = requests.get(episode["audio_url"], timeout=300)
    resp.raise_for_status()
    with tempfile.NamedTemporaryFile(suffix=".mp3", delete=False) as f:
        f.write(resp.content)
        audio_path = f.name

    model = whisper.load_model(WHISPER_MODEL)
    audio = whisper.load_audio(audio_path)  # ffmpeg decode -> 16kHz float32
    max_s = os.environ.get("WHISPER_MAX_SECONDS")  # optional: trim for a quick demo
    if max_s:
        audio = audio[: int(float(max_s) * whisper.audio.SAMPLE_RATE)]
    result = model.transcribe(audio, language="en")
    text = result["text"].strip()
    return {"id": episode["id"], "chars": len(text), "preview": text[:280]}


@env.task
async def transcribe_feed(rss_url: str = RSS_URL, limit: int = 1) -> list[dict]:
    episodes = await discover_episodes(rss_url=rss_url, limit=limit)
    # Fan out one transcription per episode — the analog of the Dagster pair's
    # per-episode dynamic partitions, but as map children of a single run.
    return [r async for r in flyte.map.aio(transcribe_episode, episodes)]


if __name__ == "__main__":
    flyte.init_from_config()
    run = flyte.run(transcribe_feed)
    print(run.url)
    run.wait()
