# 09 — DAGSTER ATTEMPT: pass typed data + a file artifact between steps
# Pair: 09_typed_io_union.py
# Run it:  python 09_typed_io_dagster.py     (headless)
# Or load: dg dev   (job `report_job`)
#
# Dagster passes op outputs through IO MANAGERS. The default one pickles to
# storage, so a @dataclass round-trips for free — fine. But you don't
# return-and-receive; you configure WHERE outputs live. For a real file artifact
# there is no typed `File` you just return: you either hand back a path string and
# own the storage yourself, or author/wire a custom IOManager. The indirection is
# deliberate (storage separation), but it's ceremony for "hand this to the next op."

import os
import tempfile
from dataclasses import dataclass

import dagster as dg


@dataclass
class Stats:
    n: int
    total: int
    mean: float


@dg.op
def summarize() -> Stats:
    rows = [10, 20, 30, 40]
    # A dataclass passes via the DEFAULT io manager (pickled to storage) — ok.
    return Stats(n=len(rows), total=sum(rows), mean=sum(rows) / len(rows))


@dg.op
def write_report(context: dg.OpExecutionContext, s: Stats) -> str:
    # There's no typed `File` to return. You manage the artifact's storage by
    # hand (a path string here) — or you write a custom IOManager. Flyte's pair
    # just returns a `flyte.io.File` and the platform offloads it for you.
    path = os.path.join(tempfile.gettempdir(), "dagster_report.txt")
    with open(path, "w") as f:
        f.write(f"n={s.n}\ntotal={s.total}\nmean={s.mean:.3f}\n")
    context.log.info(f"wrote artifact by hand to {path} (you own this path)")
    return path  # a bare path — the contract is 'str', not a typed File


@dg.op
def consume(context: dg.OpExecutionContext, report_path: str) -> dict:
    body = open(report_path).read()
    context.log.info(f"read artifact from the path string I was handed:\n{body}")
    return {"report_path": report_path, "bytes": len(body)}


@dg.job
def report_job():
    consume(write_report(summarize()))


defs = dg.Definitions(jobs=[report_job])


# --- headless demonstration ---------------------------------------------------
if __name__ == "__main__":
    print("=" * 70)
    print("Dagster: typed data + a file artifact between ops")
    print("=" * 70)
    result = report_job.execute_in_process()
    s = result.output_for_node("summarize")
    out = result.output_for_node("consume")
    print(f"\n  dataclass passed via default IO manager : {s}")
    print(f"  file artifact contract                  : bare path str "
          f"({out['report_path']})")
    print("\n  The dataclass round-trips for free (pickle IO manager). The FILE,")
    print("  though, has no typed `File` return — you hand-manage the path or author")
    print("  a custom IOManager. Union returns a `flyte.io.File`; the platform")
    print("  offloads + passes the reference, no IO manager (see README).")

# Differences from the Union version:
#   - No typed `File`/`Dir` return value; file artifacts are bare paths you own,
#     or a custom IOManager you write.
#   - Data hand-off is mediated by IO managers (configure where/how), not a plain
#     typed return value the next task receives directly.
