"""Ray execution of the SAME filter as Sequential/Dask (processing.process_task), on 2 CPUs.

Two programming models:
  remote  stateless  @ray.remote function, submitted with .remote(), results via ray.get()
  actors  stateful   @ray.remote class ImageProcessor; 2 actors (1 CPU each) keep a counter + cumulative time

Timing boundaries (perf_counter in the driver; no sleeps, no UI) - same idea as dask_runner.py:
  init      ray.init(num_cpus=2)
  actors    Actors only: creating both actors and reading their initial state (stats())
  compute   t0 = just before the first .remote() ... t3 = ray.get() has returned every result
              submit   t0 -> t1  the .remote() calls (each returns an ObjectRef immediately)
              execute  t1 -> t2  ray.wait(refs, all): tasks / method calls run on the workers
              gather   t2 -> t3  ray.get(refs): results copied to the driver
  state     Actors only: reading final actor state (outside the compute window)
  shutdown  ray.shutdown()
  total     init + actors + compute + state + shutdown
Each call records its own start/end (perf_counter, machine-wide monotonic clock on Linux) and who ran it.
"""
import logging
import os
import time

import numpy as np
import ray

from processing import KERNEL_SIZE, SIGMA, gaussian_kernel, process_task, run_sequential

N_CPUS = 2
N_ACTORS = 2


@ray.remote
def ray_task(name, img, kernel):
    """Stateless task: everything it needs arrives as arguments."""
    r = process_task(name, img, kernel)
    r["pid"] = os.getpid()
    r["worker_id"] = ray.get_runtime_context().get_worker_id()
    return r


@ray.remote(num_cpus=1)
class ImageProcessor:
    """Stateful worker: keeps the Gaussian configuration and its own statistics between calls."""

    def __init__(self, label, size, sigma):
        self.label, self.size, self.sigma = label, size, sigma
        self.kernel = gaussian_kernel(size, sigma)     # filter configuration lives in the actor
        self.count = 0                                 # images processed so far
        self.total = 0.0                               # cumulative filtering time (s)

    def process(self, name, img):
        r = process_task(name, img, self.kernel)
        self.count += 1
        self.total += r["abs_end"] - r["abs_start"]
        r.update(pid=os.getpid(), actor=self.label, count_after=self.count, cumulative_after=self.total)
        return r

    def stats(self):
        return {"actor": self.label, "pid": os.getpid(), "actor_id": ray.get_runtime_context().get_actor_id(),
                "kernel": self.size, "sigma": self.sigma, "count": self.count, "cumulative": self.total}


def run_ray(images, mode):
    ph, t = {}, time.perf_counter()
    ray.init(num_cpus=N_CPUS, include_dashboard=False, logging_level=logging.ERROR,
             object_store_memory=200 * 1024 * 1024)
    ph["init"] = time.perf_counter() - t
    initial = final = None
    try:
        kernel = gaussian_kernel()
        if mode == "actors":
            t = time.perf_counter()
            handles = [ImageProcessor.remote(f"Actor {i}", KERNEL_SIZE, SIGMA) for i in range(N_ACTORS)]
            initial = ray.get([h.stats.remote() for h in handles])
            ph["actors"] = time.perf_counter() - t

        refs, submit_at = [], []
        t0 = time.perf_counter()
        for i, (name, img) in enumerate(images):
            if mode == "remote":
                refs.append(ray_task.remote(name, img, kernel))
            else:                                       # routing rule of THIS program: image i -> actor i mod 2
                refs.append(handles[i % N_ACTORS].process.remote(name, img))
            submit_at.append(time.perf_counter() - t0)
        t1 = time.perf_counter()
        ray.wait(refs, num_returns=len(refs), fetch_local=False)
        t2 = time.perf_counter()
        results = ray.get(refs)
        t3 = time.perf_counter()
        ref_ids = [r.hex() for r in refs]
        if mode == "actors":
            t = time.perf_counter()
            final = ray.get([h.stats.remote() for h in handles])
            ph["state"] = time.perf_counter() - t
    finally:
        ts = time.perf_counter()
        ray.shutdown()
        ph["shutdown"] = time.perf_counter() - ts

    ph.update(submit=t1 - t0, execute=t2 - t1, gather=t3 - t2, compute=t3 - t0)
    ph["total"] = ph["init"] + ph.get("actors", 0.0) + ph["compute"] + ph.get("state", 0.0) + ph["shutdown"]

    if mode == "actors":
        lanes = [{"label": s["actor"], "pid": s["pid"], "actor_id": s["actor_id"]} for s in initial]
        lane_of = {s["actor"]: i for i, s in enumerate(initial)}
    else:                                               # lanes = worker processes that actually ran tasks
        pids = []
        for r in sorted(results, key=lambda r: r["abs_start"]):
            if r["pid"] not in pids:
                pids.append(r["pid"])
        lanes = [{"label": f"Worker {i}", "pid": p, "worker_id": next(r["worker_id"] for r in results if r["pid"] == p)[:8]}
                 for i, p in enumerate(pids)]
        lane_of = {p: i for i, p in enumerate(pids)}

    recs = []
    for i, ((name, img), r, ref) in enumerate(zip(images, results, ref_ids)):
        rec = {"index": i, "name": name, "ref": ref, "pid": r["pid"],
               "lane": lane_of[r["actor"]] if mode == "actors" else lane_of[r["pid"]],
               "start": r["abs_start"] - t0, "end": r["abs_end"] - t0, "duration": r["abs_end"] - r["abs_start"],
               "submit_at": submit_at[i], "width": img.shape[1], "height": img.shape[0]}
        if mode == "actors":
            rec.update(actor=r["actor"], count_after=r["count_after"], cumulative_after=r["cumulative_after"])
        recs.append(rec)
    for rank, i in enumerate(sorted(range(len(recs)), key=lambda i: recs[i]["end"]), start=1):
        recs[i]["order"] = rank
    return ({"mode": mode, "phases": ph, "lanes": lanes, "tasks": recs, "cpus": N_CPUS,
             "actor_state": None if mode == "remote" else {"initial": initial, "final": final},
             "t_submitted": t1 - t0, "t_executed": t2 - t0},
            [r["output"] for r in results])


def run_experiment(images, mode):
    """Sequential reference first (same data, same function), then Ray; verify every output."""
    seq_records, seq_total = run_sequential(images, gaussian_kernel())
    seq_out = [r["output"] for r in seq_records]
    res, outs = run_ray(images, mode)
    n = len(images)
    for rec, ref, out, (_, orig) in zip(res["tasks"], seq_out, outs, images):
        diff = np.abs(ref.astype(np.int16) - out.astype(np.int16))
        rec["identical"] = bool(ref.shape == out.shape and np.array_equal(ref, out))
        rec["max_abs_diff"] = int(diff.max())
        rec["mean_abs_change"] = float(np.abs(orig.astype(int) - out.astype(int)).mean())
    ph = res["phases"]
    workers = {}
    for t in res["tasks"]:
        w = workers.setdefault(t["lane"], {"lane": t["lane"], "pid": t["pid"], "tasks": 0, "busy": 0.0})
        w["tasks"] += 1
        w["busy"] += t["duration"]
    res.update(
        task_count=n, workers=sorted(workers.values(), key=lambda w: w["lane"]),
        sequential={"compute": seq_total, "total": seq_total, "busy": sum(r["duration"] for r in seq_records)},
        speedup={"compute": seq_total / ph["compute"], "end_to_end": seq_total / ph["total"]},
        throughput=n / ph["compute"],
        correctness={"identical": sum(t["identical"] for t in res["tasks"]), "total": n,
                     "max_abs_diff": max(t["max_abs_diff"] for t in res["tasks"])})
    return res, outs
