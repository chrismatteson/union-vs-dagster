# 09 — UNION STRENGTH: typed data passing, no IO managers
# Pair: 09_typed_io_dagster.py
#
# A task returns a rich, typed Python object — a `@dataclass`, or a `flyte.io.File`
# for a real artifact — and the next task just takes it as a typed parameter.
# Flyte serializes dataclasses and auto-offloads `File`/`Dir` to blob storage,
# passing a reference; you never configure WHERE or HOW. There is no IO manager
# to author or wire — the function signature IS the data contract.

from dataclasses import dataclass

import flyte
from flyte.io import File

env = flyte.TaskEnvironment(
    name="typed-io",
    resources=flyte.Resources(cpu=1, memory="500Mi"),
)


@dataclass
class Stats:
    n: int
    total: int
    mean: float


@env.task
async def summarize(rows: list[int]) -> Stats:
    """Return a typed dataclass — no IO manager, no serializer to register."""
    return Stats(n=len(rows), total=sum(rows), mean=sum(rows) / len(rows))


@env.task
async def write_report(s: Stats) -> File:
    """Produce a real file artifact. `File.from_local` offloads it to blob storage
    automatically; downstream receives a typed `File`, not a path you manage."""
    local = "report.txt"
    with open(local, "w") as f:
        f.write(f"n={s.n}\ntotal={s.total}\nmean={s.mean:.3f}\n")
    return await File.from_local(local)


@env.task
async def main(rows: list[int] = [10, 20, 30, 40]) -> dict:
    s = await summarize(rows)           # task -> dataclass
    report = await write_report(s)      # dataclass -> File (auto-offloaded)
    # The downstream task just got a typed File; read it back to prove the hand-off.
    path = await report.download()
    body = open(path).read()
    print(f"stats={s}")
    print(f"report File offloaded to: {report.path}")
    print(f"report contents:\n{body}")
    return {"stats": s.__dict__, "report_uri": report.path}


if __name__ == "__main__":
    flyte.init_from_config()
    run = flyte.run(main)
    print(run.url)
    run.wait()

# Why Dagster is more ceremony (see the pair):
#   Dagster passes op outputs through IO MANAGERS. The default one pickles to
#   storage, so a dataclass round-trips — but you don't return-and-receive, you
#   configure where outputs live. For a file/DataFrame artifact you either return
#   a path string and manage the storage yourself, or author/wire a custom
#   IOManager. The storage indirection is deliberate, but it's ceremony for a
#   plain "hand this object to the next task."
