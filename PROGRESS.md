# Progress Tracker

## Completed
1. Repository cloned and inspected (original benchmarks use TF, matplotlib, seaborn).
2. `baseline_test.py` created — validates Sequential, Dask Futures, Ray Remote Tasks.
3. All three methods produce numerically identical output (np.allclose verified).
4. Ray Windows blocker resolved — execution moved to WSL2 Ubuntu 24.04.
5. Baseline timings (500x500 zeros, 10 filters, 2 workers):
   - Sequential: 0.1094s | Dask: 2.2236s | Ray: 5.3018s (includes init/shutdown).
6. WSL2 resources verified: 12 CPUs, 3.5 GB RAM.
7. CLAUDE.md and PROGRESS.md created.

8. Phase 1 DONE - Sequential screen (`app.py`, `processing.py`, `.streamlit/config.toml`). Installed streamlit 1.68.0 + Pillow 13.0.0 in .venv.
   Verified: 10 Kodak images load (768x512 / 512x768); blur output keeps dimensions, mean abs change 4-18/255;
   matches scipy.ndimage Gaussian within rounding (<=0.5); 10 tasks ~155-166 ms each, total ~1.5-1.6 s, no overlap;
   Streamlit AppTest runs Run Sequential without errors; server returns HTTP 200 from Windows at http://localhost:8501.
   Not verified: visual layout in a real browser (headless Edge screenshot only captured the loading skeleton); upload flow tested only by code review.

9. Frontend architecture change: Streamlit replaced by Flask + vanilla HTML/CSS/JS (Streamlit files kept as reference). Flask installed in .venv.
   Verified (2026-12-07): API run returns 10 tasks, ~1.4-1.5 s total, non-overlapping, speedup 1.0; image endpoints 200/404 correct;
   upload rejects <10 files, fake and truncated images, accepts 12 valid; headless Edge (CDP) at 1440x900: 10 thumbnails load, play/pause/step/reset/speed/Space key work,
   10/10 completes, original and processed previews have equal dimensions, no console errors, no page scroll.
   Not verified: real file-picker upload through the browser UI (API tested directly), other browsers/screen sizes, Windows-side access beyond localhost.

10. UI restructured into 5 step cards (light theme, per user mockup): gallery with names/dimensions, config, queue->processor->queue visualizer with transport, timeline, results + side-by-side preview.
   Re-verified in headless Edge: 10 cards load, steps 3-5 locked until Run, auto-scroll to step 3, step bar tracks scroll, replay completes 10/10, timeline-block click opens preview in step 5, no console errors.
   Fixed: queue auto-scroll no longer scrolls the page; repaired non-ASCII characters in app.js.
11. Visual refinement (CSS/HTML/JS presentation only; backend, processing and timings untouched): semantic colours (nav #102A43, bg #F4F7FB, blue = actions/active step, slate = pending, amber = processing, green = completed, violet = Gaussian filter, red = errors).
   Colours follow the replay state: processor border/pill (Ready/Loading/Processing/Storing/Complete), input and output queue slots, timeline blocks (with ms), flyer border, step bar green checks. Added empty states (timeline, preview, output slots), playhead time label, dark matte thumbnails.
   Tested in headless Edge at 1440x900, 1280x720, 1920x1080 (before/during/after run): no horizontal overflow, no console errors, state classes match playback, all 5 steps complete at the end. Fixed a `.proc` class collision on the preview label.
   Not tested: browser file picker, widths under 1000 px.

12. Phase 2 DONE - Dask screen (`/dask`; `dask_runner.py`, `static/dask.html|dask.js|dask.css`, `/api/dask/*` in `server.py`, `test_dask.py`). distributed 2026.11.0, LocalCluster 2 workers x 1 thread (processes), fresh cluster per run.
   Delayed (Build graph = lazy, no cluster, 0 filter calls) and Futures share one screen via a mode switch. Same `processing.process_task` / dataset / kernel; Sequential reference re-run in the same request.
   Timing boundaries: init | graph build (Delayed) | submit | execute | gather | shutdown; computation = submit->gathered; speedup(computation) = Seq loop / computation; speedup(end-to-end) = Seq loop / (init+build+compute+shutdown).
   Verified: 10/10 outputs identical to Sequential (max diff 0) in both modes; both workers used, distinct PIDs, no overlap within a worker, assignment not round-robin; graph build ran 0 filters (control: sync compute of 2 -> counter 2).
   Typical runs (WSL2, vary with load): init 1.6-2.3 s, computation 1.2-1.8 s vs Sequential 1.8-2.7 s -> computation speedup 1.4-1.9x, end-to-end 0.5-0.8x (start-up dominates for 10 short tasks).
   Headless Edge at 1440x900, 1280x720, 1920x1080: no overflow or console errors; replay state matches recorded events at 9 positions; 10/10 done; 5 steps complete. Sequential regression OK.
   Not tested: dataset change from a second tab, widths < 1000 px, real file-picker upload.

13. Dask step 2 redesigned (Delayed vs Futures). Delayed: Build graph shows a 10-row DAG (image -> `dask_task` node with real graph key -> output) read from the actual Dask graph (0 dependency edges; image/kernel arrows labelled simplified), gate strip Build -> compute() -> executed n/10, separate Compute button. Futures: client.submit() rows with recorded return times, real Future keys and states, "eligible on submit", client.gather() collection step.
   Backend: `graph_info` now returns keys + dependencies from Dask; `test_dask.py` asserts 0 edges and run keys == graph keys (passes). Browser (1440x900, 1280x720, 1920x1080, both modes): no overflow/errors, replay sync checks pass, 10/10 identical.

14. Phase 3 DONE - Ray screen (`/ray`; `ray_runner.py`, `static/ray.html|ray.js|ray.css`, `/api/ray/*`, `test_ray.py`). Ray 2.61.0, `ray.init(num_cpus=2)` fresh per run, imported lazily so Dask/Sequential timings are unaffected.
   Remote Tasks: `@ray.remote ray_task`, `.remote()` returns real ObjectRefs (hex shown), `ray.wait` then `ray.get`. Actors: `@ray.remote class ImageProcessor` x2 (1 CPU each) keeping the Gaussian config, a counter and cumulative filter time; calls routed i mod 2 by the program (disclosed); state before/after read via `stats()` and also shown live per recorded call.
   Timing: init | actors (creation + initial state) | submit | execute | gather | state read | shutdown; computation = first `.remote()` -> `ray.get()` done. Speedups use the same two boundaries as Dask.
   Verified (test_ray.py + browser): 10/10 identical to Sequential in both modes; 2 worker/actor processes, distinct pids, no overlap within one worker/actor, ~2 s overlap between the two; distinct ObjectRefs; actor counters 0 -> 5 per actor and cumulative time equals the sum of recorded call durations; works from a Flask worker thread.
   Browser 1440x900, 1280x720, 1920x1080, both modes: no overflow/console errors, replay sync checks pass, 5 steps complete. Regression: Sequential, Dask Delayed + Futures, test_dask.py all pass.
   Observed (single runs, machine was ~2x slower than earlier today: Sequential 3.4-4.4 s): Ray init 4.4-6.7 s; Actors computation 2.1-2.5 s (speedup ~1.5-2.1x); Remote Tasks computation 4.1-5.2 s (0.8-0.9x) because the first task started 1.9-2.4 s after submission (worker start-up falls inside the Remote window; Actors pay it in the creation phase). End-to-end 0.3-0.4x.
   Not tested: widths < 1000 px, more than 2 CPUs, dataset change from a second tab. Git: .gitignore extended; no ignored/sensitive files tracked or in history; nothing committed since the first commit.

## Current Status
- Phases 1-3 (Sequential, Dask, Ray) complete and uncommitted work awaits approval. Next: Comparison screen.

## Pending Tasks
1. Approve revised implementation plan.
2. Install Pillow, matplotlib, pandas in .venv.
3. Create sample images directory and generate/source test images.
4. Implement `pdc_benchmark.py` with all five methods.
5. Run benchmarks across image counts x worker counts.
6. Generate CSV results and performance charts.
7. Final correctness verification and cleanup.

## Next Step
Review /, /dask and /ray at http://localhost:8000, approve the commit, then Phase 4 (Comparison screen).
