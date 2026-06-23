"""dg entrypoint.

The four Dagster examples are loose, digit-prefixed scripts at the repo root
(``01_partitioned_backfill_dagster.py`` ...). Digit-prefixed filenames are not
importable as normal modules, so we load each by path and merge the ``defs``
each one defines into a single code location that ``dg dev`` can serve.
"""

import importlib.util
from pathlib import Path

import dagster as dg

_REPO_ROOT = Path(__file__).resolve().parents[2]

_DAGSTER_EXAMPLES = [
    "01_podcast_transcription_dagster.py",
    "02_oom_retry_dagster.py",
    "03_warm_reuse_dagster.py",
    "04_resource_override_dagster.py",
    "05_dynamic_partitions_dagster.py",
    "06_dynamic_workflow_dagster.py",
    "07_local_to_remote_dagster.py",
    "08_caching_dagster.py",
    "09_typed_io_dagster.py",
]


def _load_defs(filename: str) -> dg.Definitions:
    path = _REPO_ROOT / filename
    spec = importlib.util.spec_from_file_location(f"example_{path.stem}", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.defs


@dg.definitions
def defs() -> dg.Definitions:
    return dg.Definitions.merge(*(_load_defs(f) for f in _DAGSTER_EXAMPLES))
