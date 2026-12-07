"""
Temporary baseline testing script for image-filtering benchmark.
Tests Sequential Python, Dask Distributed, and Ray Remote Tasks
using the same scipy.signal.convolve2d computation from the original repo.
"""

import time
import sys
import numpy as np
import scipy.signal
from dask.distributed import Client


# ---------- Parameters (small workload for baseline) ----------
RANDOM_SEED = 42
IMAGE_SIZE = (500, 500)
NUM_FILTERS = 10
NUM_WORKERS = 2


def create_image():
    return np.zeros(IMAGE_SIZE)


def create_filters():
    np.random.seed(RANDOM_SEED)
    return [np.random.normal(size=(4, 4)) for _ in range(NUM_FILTERS)]


def process_image(image, random_filter):
    return scipy.signal.convolve2d(image, random_filter)[::5, ::5]


# ---------- Sequential ----------
def run_sequential(image, filters):
    results = []
    for f in filters:
        results.append(process_image(image, f))
    return results


# ---------- Dask ----------
def run_dask(image, filters, n_workers):
    client = Client(n_workers=n_workers, threads_per_worker=1)
    try:
        image_scattered = client.scatter(image, broadcast=True)
        futures = [client.submit(process_image, image_scattered, f)
                   for f in filters]
        results = client.gather(futures)
    finally:
        client.close()
    return results


# ---------- Ray ----------
def run_ray(image, filters, n_workers):
    import ray

    @ray.remote
    def process_image_remote(image, random_filter):
        return scipy.signal.convolve2d(image, random_filter)[::5, ::5]

    ray.init(num_cpus=n_workers)
    try:
        image_ref = ray.put(image)
        futures = [process_image_remote.remote(image_ref, f) for f in filters]
        results = ray.get(futures)
    finally:
        ray.shutdown()
    return results


# ---------- Correctness check ----------
def verify_outputs(ref_results, test_results, label):
    if len(ref_results) != len(test_results):
        print(f"  {label}: FAIL — length mismatch "
              f"({len(ref_results)} vs {len(test_results)})")
        return False
    for i, (r, t) in enumerate(zip(ref_results, test_results)):
        if not np.allclose(r, t):
            print(f"  {label}: FAIL — output mismatch at filter {i}")
            return False
    print(f"  {label}: PASS — all {len(ref_results)} outputs match reference")
    return True


# ---------- Main ----------
def main():
    print("=" * 60)
    print("Baseline Image-Filtering Benchmark Test")
    print(f"Image size: {IMAGE_SIZE}, Filters: {NUM_FILTERS}, "
          f"Workers: {NUM_WORKERS}")
    print("=" * 60)

    image = create_image()
    filters = create_filters()

    # --- Sequential ---
    print("\n--- Sequential Python ---")
    t0 = time.perf_counter()
    seq_results = run_sequential(image, filters)
    seq_time = time.perf_counter() - t0
    print(f"  Computation time: {seq_time:.4f} s")

    # --- Dask ---
    print("\n--- Dask Distributed ---")
    t0 = time.perf_counter()
    dask_results = run_dask(image, filters, NUM_WORKERS)
    dask_total = time.perf_counter() - t0
    print(f"  Total time (init + compute + shutdown): {dask_total:.4f} s")

    # --- Ray ---
    print("\n--- Ray Remote Tasks ---")
    ray_results = None
    try:
        import ray  # noqa: F811
        t0 = time.perf_counter()
        ray_results = run_ray(image, filters, NUM_WORKERS)
        ray_total = time.perf_counter() - t0
        print(f"  Total time (init + compute + shutdown): {ray_total:.4f} s")
    except (ImportError, OSError) as e:
        print(f"  BLOCKED — {type(e).__name__}: {e}")

    # --- Correctness verification ---
    print("\n--- Output Correctness ---")
    verify_outputs(seq_results, dask_results, "Dask vs Sequential")
    if ray_results is not None:
        verify_outputs(seq_results, ray_results, "Ray  vs Sequential")
    else:
        print("  Ray: SKIPPED (import blocked)")

    # --- Summary ---
    print("\n--- Timing Summary ---")
    print(f"  Sequential:  {seq_time:.4f} s")
    print(f"  Dask:        {dask_total:.4f} s")
    if ray_results is not None:
        print(f"  Ray:         {ray_total:.4f} s")
    else:
        print(f"  Ray:         N/A (blocked)")

    print("\nDone.")


if __name__ == "__main__":
    main()
