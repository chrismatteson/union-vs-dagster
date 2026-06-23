# 06 — DAGSTER ATTEMPT: a data-dependent recursion depth
# Pair: 06_dynamic_workflow_union.py
# Run it:  python 06_dynamic_workflow_dagster.py     (headless)
# Or load: dg dev   (job `dynamic_tree`)
#
# Dagster's graph is built at definition time. `DynamicOut` gives you ONE level
# of runtime fan-out, but:
#   - you cannot `.map(...)` over the dynamic outputs of a dynamic op (no nesting),
#   - an op cannot call itself (no recursion),
# so a data-dependent *depth* is not expressible as a graph. The only way to get
# the adaptive-bisection behavior of the Union pair is to run the whole recursion
# INSIDE one op — which works, but collapses the tree into a single node: no
# per-subtask parallelism across the cluster, no per-node retries/caching/lineage.

import dagster as dg


def _bisect(lo: int, hi: int, threshold: int, counter: dict) -> dict:
    """Plain Python recursion — but it all happens INSIDE one op, invisible to
    Dagster. Each call here is NOT a graph node; the orchestrator sees one step."""
    counter["nodes"] += 1
    if hi - lo <= threshold:
        return {"leaves": 1, "depth": 1, "sum": sum(range(lo, hi))}
    mid = (lo + hi) // 2
    left = _bisect(lo, mid, threshold, counter)
    right = _bisect(mid, hi, threshold, counter)
    return {
        "leaves": left["leaves"] + right["leaves"],
        "depth": 1 + max(left["depth"], right["depth"]),
        "sum": left["sum"] + right["sum"],
    }


@dg.op
def adaptive_tree(context: dg.OpExecutionContext) -> dict:
    n = context.op_config.get("n", 50)
    threshold = context.op_config.get("threshold", 5)
    counter = {"nodes": 0}
    shape = _bisect(0, n, threshold, counter)
    shape["op_nodes_in_graph"] = 1            # the whole tree is ONE Dagster step
    shape["python_calls_hidden"] = counter["nodes"]
    context.log.info(
        f"tree: {shape['leaves']} leaves, depth {shape['depth']} — but Dagster saw "
        f"1 op node ({counter['nodes']} recursive calls were invisible)"
    )
    return shape


@dg.job(config={"ops": {"adaptive_tree": {"config": {"n": 20, "threshold": 5}}}})
def dynamic_tree():
    adaptive_tree()


defs = dg.Definitions(jobs=[dynamic_tree])


# --- headless demonstration ---------------------------------------------------
if __name__ == "__main__":
    print("=" * 70)
    print("Dagster: data-dependent recursion depth (the unavoidable single op)")
    print("=" * 70)
    result = dynamic_tree.execute_in_process()
    shape = result.output_for_node("adaptive_tree")
    print(f"\n  runtime tree shape : {shape['leaves']} leaves, depth {shape['depth']}, "
          f"sum={shape['sum']}")
    print(f"  Dagster graph nodes: {shape['op_nodes_in_graph']} "
          f"(the {shape['python_calls_hidden']} recursive calls are hidden inside the op)")
    print("\n  The tree is real but INVISIBLE to the orchestrator: no per-leaf")
    print("  parallelism across the cluster, no per-node retries/caching/lineage.")
    print("  Union runs each split/leaf as its own observable task node (see README).")

# Differences from the Union version:
#   - No recursion in the graph; `DynamicOut` can't nest, so depth can't be
#     data-dependent. The recursion has to hide inside one op.
#   - One op node regardless of tree size: you trade away the per-subtask
#     parallelism, retries, caching, and lineage that make an orchestrator useful.
