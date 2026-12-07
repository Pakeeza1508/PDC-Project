"""Flask backend: runs the real sequential filtering and serves images + recorded timings.

Run:  .venv/bin/python server.py   ->  http://localhost:8000
Single-user demo app, so the dataset and last run are kept in one in-memory dict.
"""
import io
import threading
from pathlib import Path

import numpy as np
from flask import Flask, jsonify, request, send_file, send_from_directory
from PIL import Image, UnidentifiedImageError

import dask_runner
from processing import KERNEL_SIZE, SIGMA, gaussian_kernel, load_folder, run_sequential

app = Flask(__name__, static_folder="static", static_url_path="/static")
app.config["MAX_CONTENT_LENGTH"] = 300 * 1024 * 1024

IMAGE_DIR = Path(__file__).parent / "images"
MIN_UPLOAD, MAX_UPLOAD = 10, 30
MAX_FILE_BYTES, MAX_PIXELS = 15 * 1024 * 1024, 8_000_000
ALLOWED = {"PNG", "JPEG", "BMP", "WEBP"}

STATE = {"dataset": [], "label": None, "run": None, "id": 0,      # dataset: list of (name, uint8 array)
         "graph": None, "dask": None, "ray": None}                              # Dask: lazy graph + last run
run_lock = threading.Lock()                             # one benchmark at a time -> clean timings


def jpeg_bytes(arr, size=None, quality=85):
    im = Image.fromarray(arr)
    if size:
        im.thumbnail((size, size))
    buf = io.BytesIO()
    im.save(buf, "JPEG", quality=quality)
    return buf.getvalue()


def png_response(arr):
    buf = io.BytesIO()
    Image.fromarray(arr).save(buf, "PNG")
    buf.seek(0)
    return send_file(buf, mimetype="image/png")


def dataset_json():
    return {"id": STATE["id"], "label": STATE["label"], "count": len(STATE["dataset"]),
            "images": [{"index": i, "name": n, "width": a.shape[1], "height": a.shape[0]}
                       for i, (n, a) in enumerate(STATE["dataset"])]}


def set_dataset(images, label):
    STATE["dataset"], STATE["label"], STATE["run"] = images, label, None
    STATE["id"] += 1
    STATE["graph"] = STATE["dask"] = STATE["ray"] = None      # old graphs / Dask comparisons are no longer valid


@app.get("/")
def index():
    return send_from_directory("static", "index.html")


@app.get("/dask")
def dask_page():
    return send_from_directory("static", "dask.html")


@app.get("/ray")
def ray_page():
    return send_from_directory("static", "ray.html")


@app.get("/api/kodak")
def kodak():
    set_dataset(load_folder(IMAGE_DIR), "Kodak test set")
    return jsonify(dataset_json())


@app.post("/api/upload")
def upload():
    files = request.files.getlist("files")
    if len(files) < MIN_UPLOAD:
        return jsonify(error=f"Select at least {MIN_UPLOAD} images (received {len(files)})."), 400
    if len(files) > MAX_UPLOAD:
        return jsonify(error=f"Select at most {MAX_UPLOAD} images (received {len(files)})."), 400
    images, problems = [], []
    for f in files:
        name = Path(f.filename or "unnamed").name
        data = f.read()
        if len(data) > MAX_FILE_BYTES:
            problems.append(f"{name}: larger than 15 MB")
            continue
        try:
            im = Image.open(io.BytesIO(data))
            if im.format not in ALLOWED:
                problems.append(f"{name}: unsupported format {im.format}")
                continue
            if im.width * im.height > MAX_PIXELS:
                problems.append(f"{name}: more than 8 megapixels")
                continue
            images.append((name, np.asarray(im.convert("RGB"))))   # decodes fully -> catches truncation
        except (UnidentifiedImageError, OSError, ValueError):
            problems.append(f"{name}: not a valid image")
    if problems or len(images) < MIN_UPLOAD:
        return jsonify(error=f"Upload rejected: {len(images)} of {len(files)} files are valid; "
                             f"fix or remove the invalid ones (need {MIN_UPLOAD}+ valid images).",
                       problems=problems), 400
    set_dataset(images, "Custom upload")
    return jsonify(dataset_json())


@app.get("/api/dataset")
def dataset():
    return jsonify(dataset_json())


@app.get("/api/original/<int:i>")
def original(i):
    if not 0 <= i < len(STATE["dataset"]):
        return jsonify(error="no such image"), 404
    return png_response(STATE["dataset"][i][1])


@app.get("/api/thumb/<int:i>")
def thumb(i):
    if not 0 <= i < len(STATE["dataset"]):
        return jsonify(error="no such image"), 404
    return send_file(io.BytesIO(jpeg_bytes(STATE["dataset"][i][1], 200)), mimetype="image/jpeg")


@app.post("/api/run")
def run():
    if not STATE["dataset"]:
        return jsonify(error="No dataset loaded."), 400
    if not run_lock.acquire(blocking=False):
        return jsonify(error="A run is already in progress."), 409
    try:
        kernel = gaussian_kernel()
        records, total = run_sequential(STATE["dataset"], kernel)      # the measured part
    finally:
        run_lock.release()
    # everything below is outside the measured region
    outputs = {}
    tasks = []
    for r in records:
        i = r["order"] - 1            # the loop walks the dataset in order
        outputs[i] = r["output"]
        orig = STATE["dataset"][i][1]
        tasks.append({"index": i, "name": r["name"], "order": r["order"], "start": r["start"],
                      "end": r["end"], "duration": r["duration"],
                      "width": orig.shape[1], "height": orig.shape[0],
                      "mean_abs_change": float(np.abs(orig.astype(int) - r["output"].astype(int)).mean())})
    STATE["run"] = outputs
    n = len(records)
    return jsonify(tasks=tasks, total_seconds=total, busy_seconds=sum(r["duration"] for r in records),
                   task_count=n, throughput=n / total, speedup=1.0, workers=1,
                   filter={"name": "Gaussian Blur", "kernel": KERNEL_SIZE, "sigma": SIGMA},
                   dataset=STATE["label"])


@app.get("/api/processed/<int:i>")
def processed(i):
    out = (STATE["run"] or {}).get(i)
    if out is None:
        return jsonify(error="no processed image"), 404
    return png_response(out)


@app.get("/api/processed_thumb/<int:i>")
def processed_thumb(i):
    out = (STATE["run"] or {}).get(i)
    if out is None:
        return jsonify(error="no processed image"), 404
    return send_file(io.BytesIO(jpeg_bytes(out, 200)), mimetype="image/jpeg")


# ---------------------------------------------------------------- Dask (Delayed / Futures)
@app.post("/api/dask/build")
def dask_build():
    """Delayed: build the lazy graph only. No cluster is started and no filtering is executed."""
    if not STATE["dataset"]:
        return jsonify(error="No dataset loaded."), 400
    before = dask_runner.LOCAL_CALLS
    tasks, seconds = dask_runner.build_graph(STATE["dataset"], gaussian_kernel())
    STATE["graph"] = {"tasks": tasks, "seconds": seconds, "dataset_id": STATE["id"]}
    return jsonify(dataset_id=STATE["id"], build_seconds=seconds, task_count=len(tasks),
                   filter_calls_during_build=dask_runner.LOCAL_CALLS - before, cluster_running=False,
                   outputs_computed=0, **dask_runner.graph_info(tasks))


@app.post("/api/dask/run")
def dask_run():
    mode = (request.get_json(silent=True) or {}).get("mode")
    if mode not in ("delayed", "futures"):
        return jsonify(error="mode must be 'delayed' or 'futures'."), 400
    if not STATE["dataset"]:
        return jsonify(error="No dataset loaded."), 400
    g = STATE["graph"]
    if mode == "delayed" and not (g and g["dataset_id"] == STATE["id"]):
        return jsonify(error="Build the Delayed graph first."), 400
    if not run_lock.acquire(blocking=False):
        return jsonify(error="A run is already in progress."), 409
    try:
        dataset_id = STATE["id"]
        res, outs = dask_runner.run_experiment(STATE["dataset"], gaussian_kernel(), mode,
                                               g["tasks"] if mode == "delayed" else None,
                                               g["seconds"] if mode == "delayed" else None)
    except Exception as e:                       # report a failed cluster honestly
        return jsonify(error=f"Dask run failed: {type(e).__name__}: {e}"), 500
    finally:
        run_lock.release()
    if STATE["id"] != dataset_id:
        return jsonify(error="The dataset changed during the run; results discarded."), 409
    STATE["dask"] = {"mode": mode, "outputs": dict(enumerate(outs))}
    res.update(dataset_id=dataset_id, dataset=STATE["label"],
               filter={"name": "Gaussian Blur", "kernel": KERNEL_SIZE, "sigma": SIGMA})
    return jsonify(res)


@app.get("/api/dask/processed/<int:i>")
def dask_processed(i):
    out = ((STATE["dask"] or {}).get("outputs") or {}).get(i)
    if out is None:
        return jsonify(error="no processed image"), 404
    return png_response(out)


@app.get("/api/dask/processed_thumb/<int:i>")
def dask_processed_thumb(i):
    out = ((STATE["dask"] or {}).get("outputs") or {}).get(i)
    if out is None:
        return jsonify(error="no processed image"), 404
    return send_file(io.BytesIO(jpeg_bytes(out, 200)), mimetype="image/jpeg")


# ---------------------------------------------------------------- Ray (Remote Tasks / Actors)
@app.post("/api/ray/run")
def ray_run():
    mode = (request.get_json(silent=True) or {}).get("mode")
    if mode not in ("remote", "actors"):
        return jsonify(error="mode must be 'remote' or 'actors'."), 400
    if not STATE["dataset"]:
        return jsonify(error="No dataset loaded."), 400
    if not run_lock.acquire(blocking=False):
        return jsonify(error="A run is already in progress."), 409
    try:
        import ray_runner                          # imported lazily: Ray is only loaded when this screen is used
        dataset_id = STATE["id"]
        res, outs = ray_runner.run_experiment(STATE["dataset"], mode)
    except Exception as e:
        return jsonify(error=f"Ray run failed: {type(e).__name__}: {e}"), 500
    finally:
        run_lock.release()
    if STATE["id"] != dataset_id:
        return jsonify(error="The dataset changed during the run; results discarded."), 409
    STATE["ray"] = {"mode": mode, "outputs": dict(enumerate(outs))}
    res.update(dataset_id=dataset_id, dataset=STATE["label"],
               filter={"name": "Gaussian Blur", "kernel": KERNEL_SIZE, "sigma": SIGMA})
    return jsonify(res)


@app.get("/api/ray/processed/<int:i>")
def ray_processed(i):
    out = ((STATE["ray"] or {}).get("outputs") or {}).get(i)
    if out is None:
        return jsonify(error="no processed image"), 404
    return png_response(out)


@app.get("/api/ray/processed_thumb/<int:i>")
def ray_processed_thumb(i):
    out = ((STATE["ray"] or {}).get("outputs") or {}).get(i)
    if out is None:
        return jsonify(error="no processed image"), 404
    return send_file(io.BytesIO(jpeg_bytes(out, 200)), mimetype="image/jpeg")


if __name__ == "__main__":
    set_dataset(load_folder(IMAGE_DIR), "Kodak test set")
    app.run(host="127.0.0.1", port=8000, threaded=True)
