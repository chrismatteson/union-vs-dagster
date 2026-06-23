# 04 — UNION STRENGTH: same task, different hardware per call
# Pair: 04_resource_override_dagster.py
# Pattern from flyte-sdk/examples/advanced/resource_tuner.py (the `.override` knob).
#
# One task definition, invoked three times at three resource sizes via
# `.override(resources=...)`. The shape of the hardware is decided at the
# call site, at runtime, from data — not baked into the definition.

import asyncio
from typing import List

import flyte

env = flyte.TaskEnvironment(
    name="resource-override",
    resources=flyte.Resources(cpu=1, memory="256Mi"),  # the default size
)

# Pick the box from the input size at runtime.
SIZING = {
    "small": flyte.Resources(cpu=1, memory="256Mi"),
    "medium": flyte.Resources(cpu=2, memory="1Gi"),
    "large": flyte.Resources(cpu=4, memory="2Gi"),
}


@env.task
async def process(shard: str) -> str:
    return f"processed:{shard}"


@env.task
async def dispatch(shards: List[str]) -> List[str]:
    coros = []
    for shard in shards:
        tier = "large" if shard.endswith("big") else "medium" if shard.endswith("med") else "small"
        # Same `process` task, hardware chosen per call:
        coros.append(
            process.override(short_name=f"process-{tier}", resources=SIZING[tier])(shard=shard)
        )
    return await asyncio.gather(*coros)


if __name__ == "__main__":
    flyte.init_from_config()
    run = flyte.run(dispatch, shards=["a-small", "b-med", "c-big"])
    print(run.url)
    run.wait()

# Why Dagster gets stuck (see the pair):
#   An op's resources live in its definition (op_tags / k8s config), fixed at
#   load time. To run the same logic at three sizes you define three ops (or a
#   configurable job materialized three ways) — you cannot vary one op's pod
#   spec per invocation inside a single run the way `.override(...)` does.
