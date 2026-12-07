"""Backend verification for the Dask screen. Run: .venv/bin/python test_dask.py"""
import json
import sys

import numpy as np

import dask_runner as dr
from processing import gaussian_kernel, load_folder


def main():
    images, kernel = load_folder("images"), gaussian_kernel()
    assert len(images) == 10
    out = {}

    # 1. building the Delayed graph must not execute the filter (and no cluster exists)
    before = dr.LOCAL_CALLS
    tasks, build_s = dr.build_graph(images, kernel)
    info = dr.graph_info(tasks)
    assert dr.LOCAL_CALLS == before == 0, "filter ran during graph construction"
    assert info["dependency_edges"] == 0 and all(n["dependencies"] == [] for n in info["tasks"])
    graph_keys = info["task_keys"]
    out["build"] = {"tasks": len(tasks), "graph_nodes": info["graph_nodes"], "seconds": round(build_s, 5),
                    "local_calls_after_build": dr.LOCAL_CALLS}
    # control: computing the same graph in-process DOES execute it (proves the counter works)
    import dask
    dask.compute(*tasks[:2], scheduler="sync")
    out["build"]["local_calls_after_sync_control_of_2"] = dr.LOCAL_CALLS
    assert dr.LOCAL_CALLS == 2
    dr.LOCAL_CALLS = 0

    # 2. both modes, independently
    for mode in ("delayed", "futures"):
        if mode == "delayed":
            t, b = dr.build_graph(images, kernel)
            res, outs = dr.run_experiment(images, kernel, mode, t, b)
        else:
            res, outs = dr.run_experiment(images, kernel, mode)
        T, ph = res["tasks"], res["phases"]
        if mode == "delayed":
            assert [t["key"] for t in T] == [x.key for x in t], "run keys differ from graph keys"
        workers = {t["worker"] for t in T}
        t0_ok = all(t["start"] >= -1e-6 and t["end"] <= res["t_executed"] + 1e-3 for t in T)
        per = {}
        for t in T:
            per.setdefault(t["worker"], []).append(t)
        overlap_same_worker = any(a["end"] > b["start"] + 1e-9
                                  for ts in per.values()
                                  for a, b in zip(*(lambda s: (s, s[1:]))(sorted(ts, key=lambda x: x["start"]))))
        out[mode] = {
            "workers_configured": len(res["cluster"]), "workers_used": sorted(workers),
            "tasks_per_worker": {w["worker"]: w["tasks"] for w in res["workers"]},
            "distinct_pids": len({t["pid"] for t in T}), "pids_differ_from_server": all(t["pid"] != __import__("os").getpid() for t in T),
            "assignment_by_index": [t["worker"] for t in T],
            "durations_ms": [round(t["duration"] * 1000) for t in T],
            "timestamps_within_compute_window": t0_ok, "overlap_on_same_worker": overlap_same_worker,
            "phases_s": {k: (None if v is None else round(v, 3)) for k, v in ph.items()},
            "sequential_s": round(res["sequential"]["compute"], 3),
            "speedup": {k: round(v, 2) for k, v in res["speedup"].items()},
            "correctness": res["correctness"],
            "local_calls_in_server_process": dr.LOCAL_CALLS,
        }
        assert res["correctness"]["identical"] == 10 and len(workers) == 2 and t0_ok and not overlap_same_worker
        assert dr.LOCAL_CALLS == 0
    print(json.dumps(out, indent=1))


if __name__ == "__main__":      # guard required: Dask worker processes re-import this module
    main()
