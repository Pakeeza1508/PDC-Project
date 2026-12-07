# PDC Mini Project: Parallel Image Processing with Dask and Ray

## Objective
Compare Sequential Python, Dask, and Ray for parallel image filtering.
Demonstrate parallelism patterns, measure performance, and verify correctness.

## Mandatory Requirements
1. Apply convolution filters (blur, sharpen, edge-detect) to batches of actual images.
2. **Dask Delayed (DAG):** Build a lazy graph with meaningful task dependencies (e.g. filter → combine → reduce).
3. **Dask Futures:** Reactive task submission via Client.submit/gather.
4. **Ray Remote Tasks:** Stateless parallel functions via @ray.remote.
5. **Ray Actor:** Stateful @ray.remote class holding filters and tracking processing statistics.
6. **Sequential baseline** as correctness reference for all parallel outputs.
7. Verify every parallel result with np.allclose against the sequential reference.
8. Benchmark: warmup + 3 measured runs; report median time and speedup.
9. Time init, computation, shutdown, and total separately; never time graph generation or verification.
10. Save results to CSV; generate simple comparison bar charts.
11. Sweep across image counts and worker counts.

## Environment
- WSL2 Ubuntu 24.04, Python 3.12.3
- CPU: AMD Ryzen 5 7430U, 12 logical cores, 3.5 GB RAM
- Venv: `/home/pakeeza/pdc_project/.venv`
- Core packages: NumPy 2.5.5, SciPy 1.18.1, Dask 2026.11.0, Ray 2.61.0
- Additional (install in .venv only): Pillow, matplotlib, pandas

## Constraints
- Keep code simple enough for a student viva — plain functions, no unnecessary abstractions.
- Use existing venv; install only Pillow, matplotlib, pandas if missing.
- No TensorFlow, cloud services, complex GUI, or unrelated frameworks.
- Preserve original repository files and baseline_test.py.
- Use SciPy convolve2d for all filtering; same images/filters/precision across all methods.
- Do not assume parallel is always faster — report honest results.
- Worker counts must respect available CPU/memory (max 8 workers for 3.5 GB RAM).

## Visualizer Direction (approved; frontend changed from Streamlit to Flask + vanilla web)
- Streamlit (`app.py`) did not meet design goals; kept untouched as a reference only. Do not extend it.
- Stack: Flask (`server.py`) + `static/index.html`, `style.css`, `app.js` (HTML5/CSS3/vanilla JS). No React/Node/Tailwind. `processing.py` unchanged and reused.
- Run: `cd /home/pakeeza/pdc_project && .venv/bin/python server.py` -> http://localhost:8000
- Design (revised to follow the user's mockup): light theme, navy header with top nav (Sequential / Dask / Ray / Comparison, only Sequential live, no sidebar), sticky step bar, and FIVE separate numbered step cards (1 Input, 2 Configure, 3 Execute/visualize, 4 Timeline, 5 Results) so it is not one crowded hero screen. Steps 3-5 stay dimmed until Run; Run scrolls to step 3.
- Backend does ALL computation and timing (`time.perf_counter()` in `processing.run_sequential`); JS only replays recorded events. Replay clock is separate: processing phases = recorded duration x10 (fixed STRETCH), flights between queues = fixed 0.5 s, all labelled "not measured".
- API: GET /api/kodak, POST /api/upload (>=10 valid images, <=30, PNG/JPEG/BMP/WEBP, <=15 MB, <=8 MP, whole batch rejected if any invalid), POST /api/run, GET /api/{original,thumb,processed,processed_thumb}/<i>. Dataset/run kept in-memory in `STATE` (single user) for future Dask/Ray screens.
- Filter: Gaussian blur, 9x9 normalized kernel, sigma 2.0, scipy `convolve2d` per RGB channel.

## Dask screen (Phase 2)
- `/dask` page (dask.html/js/css) + `dask_runner.py` (LocalCluster 2 workers x 1 thread; Delayed via `client.compute`, Futures via `client.submit`). Shares dataset/filter with Sequential; results are invalidated when the dataset changes (`STATE["id"]`).
- Speedup always states its boundary: computation = submit->gathered vs the Sequential loop; end-to-end adds init/build/shutdown. Replay (STRETCH 10, FLIGHT 0.5) is separate from measured time. `.venv/bin/python test_dask.py` runs the backend checks.

## Ray screen (Phase 3)
- `/ray` page + `ray_runner.py` (num_cpus=2). Modes: Remote Tasks (`@ray.remote` function, ObjectRefs, `ray.get`) and Actors (`ImageProcessor` x2 with persistent counter/cumulative time). Same timing boundaries as Dask (computation = first `.remote()` to `ray.get()` done); actor creation and state read reported separately and counted in end-to-end.
- Ray is imported lazily in the route so it never affects Sequential/Dask timings. Actor routing (i mod 2) is the program's rule, not Ray's scheduling. Run `.venv/bin/python test_ray.py` for backend checks.
