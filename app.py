"""Task Parallelism Visualizer - Dask & Ray. Phase 1: Sequential screen (UI only)."""
import time

import numpy as np
import streamlit as st
from PIL import Image

from processing import gaussian_kernel, load_folder, load_image, run_sequential, KERNEL_SIZE, SIGMA

st.set_page_config(page_title="Task Parallelism Visualizer", layout="wide")

ACCENT, GREY, DONE = "#2F5D8A", "#9AA5B1", "#4F7F6B"

st.markdown(f"""
<style>
.block-container {{ max-width: 1150px; padding-top: 2.5rem; }}
h1, h2, h3 {{ color:#1F2933; letter-spacing:-0.01em; }}
h2 {{ margin-top:2.2rem; padding-top:1.2rem; border-top:1px solid #E3E7EB; font-size:1.35rem; }}
.step {{ color:{ACCENT}; font-weight:600; font-size:.8rem; letter-spacing:.08em; text-transform:uppercase; }}
.muted {{ color:#616E7C; font-size:.92rem; }}
.note {{ background:#fff; border:1px solid #E3E7EB; border-left:3px solid {ACCENT}; padding:.8rem 1rem;
        border-radius:4px; font-size:.92rem; color:#323F4B; }}
.cfg {{ width:100%; border-collapse:collapse; background:#fff; border:1px solid #E3E7EB; font-size:.92rem; }}
.cfg td {{ padding:.55rem .9rem; border-bottom:1px solid #EEF1F4; }}
.cfg td:first-child {{ color:#616E7C; width:35%; }}
.chips {{ display:grid; grid-template-columns:repeat(5,1fr); gap:.6rem; }}
.chip {{ border:1px solid #D9DEE3; border-radius:4px; padding:.5rem .65rem; background:#fff; font-size:.82rem; }}
.chip b {{ display:block; font-weight:600; }}
.chip.pending {{ color:{GREY}; border-style:dashed; }}
.chip.running {{ border-color:{ACCENT}; background:#EBF1F7; color:{ACCENT}; }}
.chip.done {{ border-color:#B9D0C5; background:#F1F6F3; color:{DONE}; }}
.gantt {{ background:#fff; border:1px solid #E3E7EB; padding:.8rem 1rem; font-size:.78rem; }}
.grow {{ display:flex; align-items:center; height:22px; }}
.glabel {{ width:100px; color:#616E7C; font-family:monospace; }}
.gtrack {{ position:relative; flex:1; height:12px; background:#F1F3F5; border-radius:2px; }}
.gbar {{ position:absolute; top:0; height:12px; background:{ACCENT}; border-radius:2px; }}
.gaxis {{ display:flex; justify-content:space-between; margin-left:100px; color:#616E7C; margin-top:.3rem; }}
.tag {{ display:inline-block; font-size:.72rem; padding:.1rem .5rem; border-radius:3px; border:1px solid #D9DEE3; color:#616E7C; }}
[data-testid="stMetric"] {{ background:#fff; border:1px solid #E3E7EB; border-radius:4px; padding:.8rem 1rem; }}
</style>
""", unsafe_allow_html=True)


# ---------------------------------------------------------------- navigation
st.sidebar.markdown("### Task Parallelism Visualizer")
st.sidebar.caption("Dask & Ray - PDC mini project")
page = st.sidebar.radio("Navigate", ["Sequential", "Dask", "Ray", "Comparison"],
                        format_func=lambda p: p if p == "Sequential" else f"{p}  (upcoming)")
if page != "Sequential":
    st.title(page)
    st.markdown(f'<span class="tag">Upcoming</span>', unsafe_allow_html=True)
    st.write(f"The {page} screen will be added in a later phase. "
             "The dataset selected on the Sequential screen is kept for it.")
    st.stop()


# ---------------------------------------------------------------- helpers
@st.cache_data
def kodak():
    return load_folder("images")


def thumb(arr, size=360):
    im = Image.fromarray(arr)
    im.thumbnail((size, size))
    return im


def state_at(rec, t):
    if t >= rec["end"]:
        return "done"
    return "running" if t >= rec["start"] else "pending"


def chips_html(records, t):
    out = []
    for r in records:
        s = state_at(r, t)
        label = {"pending": "Pending", "running": "Processing", "done": f"Done - {r['duration']*1000:.0f} ms"}[s]
        order = f"#{r['order']} " if s != "pending" else ""
        out.append(f'<div class="chip {s}"><b>{r["name"]}</b>{order}{label}</div>')
    return f'<div class="chips">{"".join(out)}</div>'


def gantt_html(records, total, t):
    rows = []
    for r in records:
        if t < r["start"]:
            bar = ""
        else:
            end = min(t, r["end"])
            bar = (f'<div class="gbar" style="left:{r["start"]/total*100:.3f}%;'
                   f'width:{max((end-r["start"])/total*100, 0.3):.3f}%"></div>')
        rows.append(f'<div class="grow"><div class="glabel">{r["name"]}</div><div class="gtrack">{bar}</div></div>')
    ticks = "".join(f"<span>{total*i/4:.2f}s</span>" for i in range(5))
    return f'<div class="gantt">{"".join(rows)}<div class="gaxis">{ticks}</div></div>'


# ---------------------------------------------------------------- 1. introduction
st.title("Sequential Execution")
st.markdown('<p class="muted">Task Parallelism Visualizer - Dask &amp; Ray</p>', unsafe_allow_html=True)
st.write("In sequential execution a single Python thread processes one image at a time. "
         "The next image starts only after the previous one has finished, so tasks never overlap. "
         "This is the reference implementation that the Dask and Ray versions will be compared against.")

# ---------------------------------------------------------------- 2. input dataset
st.markdown('<div class="step">Step 1</div>', unsafe_allow_html=True)
st.header("Input dataset")

source = st.radio("Dataset source", ["Kodak test set (10 images)", "Custom upload"], horizontal=True)
if source.startswith("Kodak"):
    dataset, label = kodak(), "Kodak test set"
else:
    files = st.file_uploader("Upload a batch of images", type=["png", "jpg", "jpeg", "bmp"],
                             accept_multiple_files=True)
    if files:
        dataset, label = [(f.name, load_image(f)) for f in files], "Custom upload"
    else:
        st.info("No files uploaded yet - using the Kodak set until you add some.")
        dataset, label = kodak(), "Kodak test set"

st.session_state["dataset"] = dataset            # retained for the Dask / Ray screens
st.session_state["dataset_label"] = label
sig = tuple((n, a.shape) for n, a in dataset)

c1, c2, c3 = st.columns(3)
c1.metric("Images", len(dataset))
c2.metric("Source", label)
c3.metric("Total pixels", f"{sum(a.shape[0]*a.shape[1] for _, a in dataset)/1e6:.2f} MP")

cols = st.columns(5)
for i, (name, arr) in enumerate(dataset):
    with cols[i % 5]:
        st.image(thumb(arr, 240), caption=f"{name}\n{arr.shape[1]} x {arr.shape[0]} px", width="stretch")

# ---------------------------------------------------------------- 3. configuration
st.markdown('<div class="step">Step 2</div>', unsafe_allow_html=True)
st.header("Processing configuration")
kernel = gaussian_kernel()
st.markdown(f"""
<table class="cfg">
<tr><td>Filter</td><td>Gaussian Blur ({KERNEL_SIZE} x {KERNEL_SIZE} kernel, sigma = {SIGMA}, normalized)</td></tr>
<tr><td>Operation</td><td>scipy.signal.convolve2d on each RGB channel</td></tr>
<tr><td>Execution mode</td><td>Sequential Python (single loop)</td></tr>
<tr><td>Workers</td><td>1</td></tr>
<tr><td>Images queued</td><td>{len(dataset)} from: {label}</td></tr>
</table>""", unsafe_allow_html=True)
st.write("")
if st.button("Run Sequential", type="primary"):
    with st.spinner("Processing..."):
        records, total = run_sequential(dataset, kernel)
    st.session_state["seq"] = {"records": records, "total": total, "sig": sig}

res = st.session_state.get("seq")
if not res or res["sig"] != sig:
    st.info("Press **Run Sequential** to process the batch. The visualizer and results appear below.")
    st.stop()
records, total = res["records"], res["total"]
originals = dict(dataset)

# ---------------------------------------------------------------- 4. execution visualizer
st.markdown('<div class="step">Step 3</div>', unsafe_allow_html=True)
st.header("Execution visualizer")
st.markdown('<div class="note">Durations and timestamps below are <b>measured</b> with time.perf_counter() '
            'around each filter call. The slider and the Play button only <b>replay</b> the recorded '
            'timeline for teaching purposes; they do not re-run or influence the computation.</div>',
            unsafe_allow_html=True)
st.write("")

t = st.slider("Replay position (seconds since loop start)", 0.0, float(total), float(total),
              step=float(total) / 100, format="%.2f s")
play = st.button("Play replay (not measured)")
chips, gantt, prog = st.empty(), st.empty(), st.empty()


def draw(t):
    n_done = sum(r["end"] <= t for r in records)
    running = [r["name"] for r in records if state_at(r, t) == "running"]
    chips.markdown(chips_html(records, t), unsafe_allow_html=True)
    gantt.markdown(gantt_html(records, total, t), unsafe_allow_html=True)
    prog.progress(n_done / len(records),
                  text=f"{n_done} / {len(records)} tasks completed" + (f"  -  processing {running[0]}" if running else ""))


if play:
    for tt in np.linspace(0, total, 40):
        draw(tt)
        time.sleep(0.05)
    draw(total)
else:
    draw(t)

st.markdown("**Measured execution order**")
st.dataframe(
    [{"Order": r["order"], "Image": r["name"], "Start (s)": round(r["start"], 4),
      "End (s)": round(r["end"], 4), "Duration (ms)": round(r["duration"] * 1000, 1)} for r in records],
    hide_index=True, width="stretch")
overlap = any(records[i + 1]["start"] < records[i]["end"] for i in range(len(records) - 1))
st.caption("Overlap check: " + ("tasks overlap" if overlap else "no two tasks overlap - each starts after the previous one ends."))

# ---------------------------------------------------------------- 5. results
st.markdown('<div class="step">Step 4</div>', unsafe_allow_html=True)
st.header("Processing results")
n = len(records)
busy = sum(r["duration"] for r in records)
m = st.columns(5)
m[0].metric("Total computation time", f"{total:.3f} s")
m[1].metric("Completed images", f"{n} / {n}")
m[2].metric("Avg time per image", f"{busy/n*1000:.0f} ms")
m[3].metric("Throughput", f"{n/total:.2f} img/s")
m[4].metric("Speedup", "1.00x", help="Sequential is the reference implementation.")

name = st.selectbox("Inspect image", [r["name"] for r in records])
rec = next(r for r in records if r["name"] == name)
orig, out = originals[name], rec["output"]
diff = np.abs(orig.astype(int) - out.astype(int)).mean()
a, b = st.columns(2)
a.image(orig, caption=f"Original - {orig.shape[1]} x {orig.shape[0]}", width="stretch")
b.image(out, caption=f"Gaussian blur - {out.shape[1]} x {out.shape[0]} - {rec['duration']*1000:.0f} ms", width="stretch")
st.caption(f"Mean absolute pixel change: {diff:.2f} (0-255 scale). Dimensions preserved: {orig.shape == out.shape}.")

st.markdown(f"""
<div class="note"><b>What happened.</b> The loop took {n} images in order, blurred each one on a single
thread and moved on only when it finished. Total time ({total:.3f} s) is therefore the sum of the
individual task times ({busy:.3f} s) plus negligible loop overhead. Because this is the reference, its
speedup is 1.00x; Dask and Ray will be measured against this time.</div>""", unsafe_allow_html=True)
