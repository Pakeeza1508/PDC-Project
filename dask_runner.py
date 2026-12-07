"""Dask Distributed execution of the SAME filter as the Sequential screen (processing.process_task).

Timing boundaries (all perf_counter, measured in this process; no sleeps, no UI):
  init      LocalCluster + Client creation until both workers are connected
  build     Delayed only: constructing the lazy graph (no cluster exists yet, nothing is executed)
  compute   t0 = just before the first submission ... t3 = all results gathered back in the client
              submit   t0 -> t1  client.submit(...) x N  /  client.compute(delayed list)
              execute  t1 -> t2  distributed.wait(futures): workers run the filter
              gather   t2 -> t3  client.gather(futures): output images copied back to the client
  shutdown  client.close() + cluster.close()
  total     init + build + compute + shutdown
Each task additionally records its own start/end (perf_counter, same machine-wide clock as the client on
Linux) plus the worker that actually ran it.
"""
import os
import threading
import time

import numpy as np
from dask import delayed
from dask.core import get_dependencies
from distributed import Client, LocalCluster, get_worker, wait

from processing import process_task, run_sequential

N_WORKERS, THREADS_PER_WORKER = 2, 1
LOCAL_CALLS = 0          # filter calls executed inside THIS process (must stay 0 while building a graph)


def dask_task(name, img, kernel):
    """The unit of work: processing.process_task plus the identity of the worker that ran it."""
    global LOCAL_CALLS
    r = process_task(name, img, kernel)
    try:
        w = get_worker()
        r["worker"], r["address"] = str(w.name), w.address
    except ValueError:                 # not running on a Dask worker
        LOCAL_CALLS += 1
        r["worker"], r["address"] = "local", "in-process"
    r["pid"], r["thread"] = os.getpid(), threading.current_thread().name
    return r


def build_graph(images, kernel):
    """Delayed: create the lazy task graph. Nothing is computed here."""
    t = time.perf_counter()
    tasks = [delayed(dask_task, pure=False)(name, img, kernel) for name, img in images]
    seconds = time.perf_counter() - t
    return tasks, seconds


def graph_info(tasks):
    """Structure read from the real Dask graph: node keys and the dependencies Dask itself reports."""
    nodes = []
    for t in tasks:
        dsk = dict(t.__dask_graph__().items())
        nodes.append({"key": t.key, "function": "dask_task",
                      "dependencies": sorted(str(d) for d in get_dependencies(dsk, t.key))})
    return {"task_keys": [n["key"] for n in nodes], "tasks": nodes,
            "graph_nodes": sum(len(t.__dask_graph__()) for t in tasks),
            "dependency_edges": sum(len(n["dependencies"]) for n in nodes)}


def run_dask(images, kernel, mode, tasks=None, build_seconds=None):
    """Run the batch on a fresh 2-worker LocalCluster. Returns (result dict, outputs list by dataset index)."""
    ph = {}
    t = time.perf_counter()
    cluster = LocalCluster(n_workers=N_WORKERS, threads_per_worker=THREADS_PER_WORKER,
                           processes=True, dashboard_address=None)
    client = Client(cluster)
    try:
        client.wait_for_workers(N_WORKERS, timeout=120)
        ph["init"] = time.perf_counter() - t
        cluster_info = [{"name": str(w["name"]), "address": a, "threads": w["nthreads"]}
                        for a, w in sorted(client.scheduler_info()["workers"].items(), key=lambda kv: str(kv[1]["name"]))]

        submit_at = None
        t0 = time.perf_counter()
        if mode == "futures":
            futs, submit_at = [], []
            for name, img in images:
                futs.append(client.submit(dask_task, name, img, kernel, pure=False))
                submit_at.append(time.perf_counter() - t0)       # when each submit() returned
        else:
            futs = client.compute(tasks)                          # lazy graph -> futures, still non-blocking
        t1 = time.perf_counter()
        wait(futs)
        t2 = time.perf_counter()
        results = client.gather(futs)
        t3 = time.perf_counter()
        keys = [f.key for f in futs]
    finally:
        ts = time.perf_counter()
        client.close()
        cluster.close()
        ph["shutdown"] = time.perf_counter() - ts

    ph.update(submit=t1 - t0, execute=t2 - t1, gather=t3 - t2, compute=t3 - t0)
    ph["build"] = build_seconds if mode == "delayed" else None
    ph["total"] = ph["init"] + (build_seconds or 0.0) + ph["compute"] + ph["shutdown"]

    recs = []
    for i, ((name, img), r, key) in enumerate(zip(images, results, keys)):
        recs.append({"index": i, "name": name, "key": key, "worker": r["worker"], "pid": r["pid"],
                     "thread": r["thread"], "start": r["abs_start"] - t0, "end": r["abs_end"] - t0,
                     "duration": r["abs_end"] - r["abs_start"],
                     "submit_at": None if submit_at is None else submit_at[i],
                     "width": img.shape[1], "height": img.shape[0]})
    order = sorted(range(len(recs)), key=lambda i: recs[i]["end"])
    for rank, i in enumerate(order, start=1):
        recs[i]["order"] = rank                                   # completion order, as recorded
    return ({"mode": mode, "phases": ph, "cluster": cluster_info, "tasks": recs,
             "t_submitted": t1 - t0, "t_executed": t2 - t0},
            [r["output"] for r in results])


def run_experiment(images, kernel, mode, tasks=None, build_seconds=None):
    """Sequential reference first (same data, same function), then Dask; verify every output."""
    seq_records, seq_total = run_sequential(images, kernel)
    seq_out = [r["output"] for r in seq_records]
    res, outs = run_dask(images, kernel, mode, tasks, build_seconds)
    n = len(images)
    for rec, ref, out, (_, orig) in zip(res["tasks"], seq_out, outs, images):
        diff = np.abs(ref.astype(np.int16) - out.astype(np.int16))
        rec["identical"] = bool(ref.shape == out.shape and np.array_equal(ref, out))
        rec["max_abs_diff"] = int(diff.max())
        rec["mean_abs_change"] = float(np.abs(orig.astype(int) - out.astype(int)).mean())
    ph = res["phases"]
    workers = {}
    for t in res["tasks"]:
        w = workers.setdefault(t["worker"], {"worker": t["worker"], "pid": t["pid"], "tasks": 0, "busy": 0.0})
        w["tasks"] += 1
        w["busy"] += t["duration"]
    res.update(
        task_count=n, workers=sorted(workers.values(), key=lambda w: w["worker"]),
        sequential={"compute": seq_total, "total": seq_total,
                    "busy": sum(r["duration"] for r in seq_records)},
        speedup={"compute": seq_total / ph["compute"], "end_to_end": seq_total / ph["total"]},
        throughput=n / ph["compute"],
        correctness={"identical": sum(t["identical"] for t in res["tasks"]), "total": n,
                     "max_abs_diff": max(t["max_abs_diff"] for t in res["tasks"])})
    return res, outs
