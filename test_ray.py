"""Backend verification for the Ray screen. Run: .venv/bin/python test_ray.py"""
import json
import os
import threading

import ray_runner as rr
from processing import load_folder


def overlap(a, b):
    return max(0.0, min(a["end"], b["end"]) - max(a["start"], b["start"]))


def main():
    images = load_folder("images")
    out = {}
    for mode in ("remote", "actors"):
        res, outs = rr.run_experiment(images, mode)
        T, ph = res["tasks"], res["phases"]
        lanes = {}
        for t in T:
            lanes.setdefault(t["lane"], []).append(t)
        same_lane_overlap = max((overlap(a, b) for ts in lanes.values() for i, a in enumerate(ts) for b in ts[i + 1:]), default=0)
        cross = sum(overlap(a, b) for a in lanes.get(0, []) for b in lanes.get(1, []))
        o = {
            "lanes": [(l["label"], l["pid"]) for l in res["lanes"]], "driver_pid": os.getpid(),
            "pids_differ_from_driver": all(t["pid"] != os.getpid() for t in T),
            "tasks_per_lane": {k: len(v) for k, v in lanes.items()},
            "objectrefs_distinct": len({t["ref"] for t in T}) == len(T), "ref_example": T[0]["ref"][:20],
            "max_overlap_within_one_lane_s": same_lane_overlap, "overlap_between_lanes_ms": round(cross * 1000),
            "timestamps_in_window": all(t["start"] >= t["submit_at"] - 1e-3 and t["end"] <= res["t_executed"] + 1e-3 for t in T),
            "phases_s": {k: round(v, 3) for k, v in ph.items()},
            "sequential_s": round(res["sequential"]["compute"], 3),
            "speedup": {k: round(v, 2) for k, v in res["speedup"].items()},
            "correctness": res["correctness"],
        }
        assert res["correctness"]["identical"] == len(images) and o["objectrefs_distinct"] and same_lane_overlap < 1e-9
        assert len(res["lanes"]) <= 2 or mode == "remote"
        if mode == "actors":
            st = res["actor_state"]
            assert all(s["count"] == 0 and s["cumulative"] == 0 for s in st["initial"]), "initial state not empty"
            for lane, s in enumerate(st["final"]):          # state persisted across calls and matches the recorded calls
                calls = sorted(lanes[lane], key=lambda t: t["start"])
                assert s["count"] == len(calls) == calls[-1]["count_after"]
                assert [t["count_after"] for t in calls] == list(range(1, len(calls) + 1))
                assert abs(s["cumulative"] - sum(t["duration"] for t in calls)) < 1e-9
                assert abs(s["cumulative"] - calls[-1]["cumulative_after"]) < 1e-12
            o["actor_state"] = {"initial": [(s["actor"], s["count"], s["cumulative"]) for s in st["initial"]],
                                "final": [(s["actor"], s["count"], round(s["cumulative"], 3)) for s in st["final"]],
                                "distinct_actor_ids": len({s["actor_id"] for s in st["final"]}) == 2}
        out[mode] = o
    # thread check: Flask serves requests from worker threads
    box = {}
    th = threading.Thread(target=lambda: box.update(r=rr.run_experiment(images, "remote")[0]["correctness"]))
    th.start(); th.join()
    out["from_non_main_thread"] = box.get("r")
    print(json.dumps(out, indent=1, default=str))


if __name__ == "__main__":
    main()
