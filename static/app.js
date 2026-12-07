// Frontend: only REPLAYS what the Flask backend measured. No image processing or timing happens here.
const $ = (id) => document.getElementById(id);

// Replay constants (educational, NOT measured):
const STRETCH = 10;   // at 1x, a task's recorded duration is shown 10x longer so it is watchable
const FLIGHT = 0.5;   // seconds (replay time) for an image to travel between a queue and the processor

const S = { ds: null, run: null, segs: [], total: 0, p: 0, P: 0, playing: false, speed: 1,
            last: 0, sel: null, scrolled: -1, shownTask: -1 };

// ---------- data loading ----------
async function api(url, opts) {
  const r = await fetch(url, opts);
  const j = await r.json().catch(() => ({}));
  if (!r.ok) throw Object.assign(new Error(j.error || r.statusText), { problems: j.problems });
  return j;
}

function showMsg(text, problems, ok) {
  const m = $("msg");
  m.className = "msg" + (ok ? " ok" : "");
  m.innerHTML = "";
  m.append(text);
  if (problems && problems.length) {
    const ul = document.createElement("ul");
    problems.slice(0, 8).forEach((p) => { const li = document.createElement("li"); li.textContent = p; ul.append(li); });
    m.append(ul);
  }
  m.hidden = !text;
}

function setDataset(ds) {
  S.ds = ds; S.run = null; S.segs = []; S.p = S.P = 0; S.playing = false; S.sel = null;
  $("inCount").textContent = `· ${ds.count} images`;
  $("outCount").textContent = "";
  $("inGrid").innerHTML = ""; $("outGrid").innerHTML = ""; $("gallery").innerHTML = "";
  ds.images.forEach((im, i) => {
    const c = document.createElement("div"); c.className = "card";
    c.innerHTML = `<div class="im"><img alt="" src="/api/thumb/${i}"></div>` +
      `<div class="cap"><b></b><span>${im.width} × ${im.height}</span></div>`;
    c.querySelector("b").textContent = im.name; c.querySelector("b").title = im.name;
    $("gallery").append(c);
    $("inGrid").append(slot(`/api/thumb/${i}`, i + 1, `${im.name} (${im.width}×${im.height})`));
    const o = slot(`/api/thumb/${i}`, i + 1, "");
    o.className = "slot empty";
    $("outGrid").append(o);
  });
  $("track").innerHTML = '<div class="empty">Run to record the timeline</div>'; $("axis").innerHTML = ""; $("tlInfo").textContent = "";
  ["mTotal", "mThru", "mTasks", "mSpeed"].forEach((id) => ($(id).textContent = "–"));
  ["pvOrig", "pvProc"].forEach((id) => { $(id).removeAttribute("src"); $(id).parentElement.classList.add("empty"); });
  $("pvName").textContent = "";
  $("pvInfo").textContent = "Click an output image or a timeline block to inspect it.";
  setControls(false);
  ["step3", "step4", "step5"].forEach((id) => $(id).classList.add("locked"));
  const mp = ds.images.reduce((a, im) => a + im.width * im.height, 0) / 1e6;
  $("dsInfo").innerHTML = `<b>${ds.count} images</b> · ${ds.label} · ${mp.toFixed(2)} MP in total · kept for Dask & Ray`;
  $("explain").textContent = "Run the batch to see a summary.";
  render();
}

function slot(src, n, title) {
  const d = document.createElement("div");
  d.className = "slot"; d.title = title;
  d.innerHTML = `<img alt="" src="${src}"><span class="n">${n}</span>`;
  return d;
}

function setControls(hasRun) {
  ["btnReset", "btnPlay", "btnStep"].forEach((id) => ($(id).disabled = !hasRun));
}

// ---------- run (real computation happens in Flask) ----------
async function runSequential() {
  $("btnRun").disabled = true; $("btnRun").textContent = "Running…"; showMsg("");
  try {
    const run = await api("/api/run", { method: "POST" });
    S.run = run; S.total = run.total_seconds;
    buildSegments(); buildTimeline(); showMetrics();
    // swap output placeholders to the real processed thumbnails
    run.tasks.forEach((t) => { $("outGrid").children[t.index].querySelector("img").src = `/api/processed_thumb/${t.index}`; });
    setControls(true);
    ["step3", "step4", "step5"].forEach((id) => $(id).classList.remove("locked"));
    $("explain").textContent = `${run.task_count} images were processed one after another by a single worker. ` +
      `Total time ${run.total_seconds.toFixed(3)} s is the sum of the per-image times (${run.busy_seconds.toFixed(3)} s) ` +
      `plus negligible loop overhead; no two tasks overlapped. Sequential is the reference, so its speedup is 1.00×.`;
    $("step3").scrollIntoView({ behavior: "smooth" });
    S.p = 0; S.sel = null; S.playing = true; S.last = performance.now();
    requestAnimationFrame(tick);
  } catch (e) { showMsg(e.message); }
  $("btnRun").disabled = false; $("btnRun").innerHTML = "&#9654; Run Sequential";
}

function showMetrics() {
  const r = S.run;
  $("mTotal").textContent = `${r.total_seconds.toFixed(3)} s`;
  $("mThru").textContent = `${r.throughput.toFixed(2)} img/s`;
  $("mTasks").textContent = `${r.task_count}`;
  $("mSpeed").textContent = `${r.speedup.toFixed(2)}×`;
  // read-only check on the recorded timestamps
  const T = r.tasks;
  const overlap = T.some((t, i) => i > 0 && t.start < T[i - 1].end);
  $("tlInfo").textContent = overlap ? "overlap detected" : "no overlapping tasks · avg " +
    (r.busy_seconds / r.task_count * 1000).toFixed(0) + " ms / image";
}

// ---------- replay timeline: a list of segments built from the recorded events ----------
function buildSegments() {
  let t = 0; S.segs = [];
  S.run.tasks.forEach((task, k) => {
    const add = (ph, len) => { S.segs.push({ k, ph, a: t, b: t + len }); t += len; };
    add("in", FLIGHT); add("proc", task.duration * STRETCH); add("out", FLIGHT);
  });
  S.P = t;
}

function buildTimeline() {
  const track = $("track"); track.innerHTML = "";
  const total = S.total;
  S.run.tasks.forEach((t, k) => {
    const b = document.createElement("div");
    b.className = "blk"; b.id = "blk" + k;
    b.style.left = (t.start / total * 100) + "%";
    b.style.width = ((t.end - t.start) / total * 100) + "%";
    b.innerHTML = `<b>${t.order}</b><small>${(t.duration * 1000).toFixed(0)} ms</small>`;
    b.title = `#${t.order} ${t.name}\nstart ${(t.start * 1000).toFixed(1)} ms\nend ${(t.end * 1000).toFixed(1)} ms\nduration ${(t.duration * 1000).toFixed(1)} ms`;
    b.onclick = () => { select(k); $("step5").scrollIntoView({ behavior: "smooth" }); };
    track.append(b);
  });
  const ph = document.createElement("div"); ph.className = "playhead"; ph.id = "playhead"; track.append(ph);
  $("axis").innerHTML = [0, 1, 2, 3, 4].map((i) => `<span>${(total * i / 4 * 1000).toFixed(0)} ms</span>`).join("");
}

// ---------- deterministic render from replay position p ----------
const ease = (u) => u * u * (3 - 2 * u);
const lerp = (a, b, u) => a + (b - a) * u;

function render() {
  const run = S.run, flyer = $("flyer"), stage = $("stage");
  stage.classList.toggle("playing", S.playing);
  if (!run) { flyer.hidden = true; $("procPanel").dataset.state = "idle"; $("procState").textContent = "Idle"; updateSteps(); return; }

  const N = run.tasks.length, p = S.p;
  const inA = (k) => S.segs[3 * k], procSeg = (k) => S.segs[3 * k + 1], outSeg = (k) => S.segs[3 * k + 2];
  let completed = 0, cur = -1, curSeg = null;
  for (let k = 0; k < N; k++) {
    const taken = p > inA(k).a, filled = p >= outSeg(k).b;
    const ie = $("inGrid").children[run.tasks[k].index];
    ie.classList.toggle("taken", taken); ie.classList.toggle("cur", taken && !filled); ie.classList.toggle("fin", filled);
    const o = $("outGrid").children[run.tasks[k].index];
    o.classList.toggle("cur", !filled && p >= procSeg(k).b);
    o.classList.toggle("empty", !filled); o.classList.toggle("filled", filled);
    o.onclick = filled ? () => select(k) : null;
    if (p >= procSeg(k).b) completed++;
    if (p >= inA(k).a && p < outSeg(k).b) { cur = k; curSeg = S.segs.slice(3 * k, 3 * k + 3).find((s) => p < s.b); }
  }

  // timeline blocks + playhead (recorded clock; held still during flights)
  let rec = 0;
  if (cur >= 0) {
    const t = run.tasks[cur];
    rec = curSeg.ph === "in" ? t.start : curSeg.ph === "out" ? t.end : t.start + (p - curSeg.a) / STRETCH;
  } else if (p >= S.P) rec = S.total;
  else if (p > 0) rec = run.tasks[Math.max(0, S.segs.filter((s) => s.ph === "out" && s.b <= p).length - 1)].end;
  $("playhead").style.left = Math.min(rec / S.total, 1) * 100 + "%";
  $("playhead").dataset.t = (rec * 1000).toFixed(0) + " ms";
  run.tasks.forEach((t, k) => {
    const el = $("blk" + k);
    el.classList.toggle("done", p >= procSeg(k).b);
    el.classList.toggle("active", cur === k && curSeg.ph === "proc");
  });

  // processor colour + pill follow the replay state: slate ready, amber moving/processing, green complete
  const idleNow = cur < 0 || (curSeg.ph === "in" && p === curSeg.a);
  const st = p >= S.P ? "done" : idleNow ? "ready" : curSeg.ph === "proc" ? "proc" : "move";
  $("procPanel").dataset.state = st;
  $("procState").textContent = { done: "Complete", ready: "Ready", proc: "Processing",
    move: curSeg && curSeg.ph === "in" ? "Loading" : "Storing" }[st];

  // flyer = the image currently travelling / being processed
  $("procPanel").classList.toggle("active", cur >= 0 && curSeg.ph === "proc");
  $("procIdle").hidden = cur >= 0;
  $("procIdle").textContent = p >= S.P ? "Replay complete" : "Ready";
  if (cur < 0 || (curSeg.ph === "in" && p === curSeg.a)) {
    flyer.hidden = true;
    $("procLabel").textContent = p >= S.P ? `Complete — ${N} tasks, one at a time` : " ";
  } else {
    placeFlyer(cur, curSeg);
    const t = run.tasks[cur];
    $("procLabel").textContent = `Task ${t.order}/${N} · ${t.name} · ` +
      (curSeg.ph === "proc" ? `${((p - curSeg.a) / STRETCH * 1000).toFixed(0)} / ${(t.duration * 1000).toFixed(0)} ms recorded` :
       curSeg.ph === "in" ? "entering processor" : "leaving processor");
    if (curSeg.ph !== "in" && S.sel !== "pin" && S.shownTask !== cur) showPreview(cur);
  }

  $("progFill").style.width = (completed / N * 100) + "%";
  $("progText").textContent = `${completed} / ${N} tasks completed (replay)`;
  $("btnPlay").innerHTML = S.playing ? "&#10074;&#10074;" : "&#9654;";
  updateSteps();
}

function updateSteps() {          // step bar + card badges: green check once a step is complete
  const ran = !!S.run, fin = ran && S.p >= S.P;
  const state = { step1: !!S.ds, step2: ran, step3: fin, step4: fin, step5: fin };
  Object.entries(state).forEach(([id, d]) => {
    const n = id.slice(4), link = document.querySelector(`#stepbar [data-step=${id}]`);
    $(id).classList.toggle("done", d); link.classList.toggle("done", d);
    link.querySelector("b").textContent = d ? "\u2713" : n;
    $(id).querySelector(".num").textContent = d ? "\u2713" : n;
  });
}

function rectIn(el) {
  const s = $("stage").getBoundingClientRect(), r = el.getBoundingClientRect();
  return { x: r.left - s.left, y: r.top - s.top, w: r.width, h: r.height };
}

function placeFlyer(k, seg) {
  const t = S.run.tasks[k], flyer = $("flyer");
  const o = flyer.querySelector(".o"), pr = flyer.querySelector(".p");
  if (flyer.dataset.k !== String(k)) {
    flyer.dataset.k = k;
    o.src = `/api/thumb/${t.index}`; pr.src = `/api/processed_thumb/${t.index}`;
  }
  if (S.scrolled !== k) {            // keep the active slot visible in long queues
    S.scrolled = k;
    keepVisible($("inGrid"), $("inGrid").children[t.index]);
    keepVisible($("outGrid"), $("outGrid").children[t.index]);
  }
  const inR = rectIn($("inGrid").children[t.index]), outR = rectIn($("outGrid").children[t.index]);
  const box = rectIn($("procBox"));
  const side = Math.min(box.w - 24, (box.h - 24) * 1.5), pw = side, ph = side / 1.5;
  const proc = { x: box.x + (box.w - pw) / 2, y: box.y + (box.h - ph) / 2, w: pw, h: ph };
  const u = ease(Math.min(1, Math.max(0, (S.p - seg.a) / (seg.b - seg.a))));
  const [A, B] = seg.ph === "in" ? [inR, proc] : seg.ph === "out" ? [proc, outR] : [proc, proc];
  const g = (key) => lerp(A[key], B[key], seg.ph === "proc" ? 0 : u);
  Object.assign(flyer.style, { left: g("x") + "px", top: g("y") + "px", width: g("w") + "px", height: g("h") + "px" });
  flyer.hidden = false; flyer.dataset.ph = seg.ph;
  const frac = seg.ph === "proc" ? (S.p - seg.a) / (seg.b - seg.a) : seg.ph === "out" ? 1 : 0;
  pr.style.clipPath = `inset(0 ${(1 - frac) * 100}% 0 0)`;
  const scan = flyer.querySelector(".scan");
  scan.style.display = seg.ph === "proc" ? "block" : "none";
  scan.style.left = frac * 100 + "%";
}

function keepVisible(grid, el) {      // scroll inside the queue only, never the page
  if (el.offsetTop < grid.scrollTop) grid.scrollTop = el.offsetTop;
  else if (el.offsetTop + el.offsetHeight > grid.scrollTop + grid.clientHeight)
    grid.scrollTop = el.offsetTop + el.offsetHeight - grid.clientHeight;
}

function select(k) {
  S.sel = "pin"; showPreview(k);
}

function showPreview(k) {
  const t = S.run.tasks[k]; S.shownTask = k;
  $("pvOrig").src = `/api/original/${t.index}`; $("pvProc").src = `/api/processed/${t.index}`;
  $("pvOrig").parentElement.classList.remove("empty"); $("pvProc").parentElement.classList.remove("empty");
  $("pvName").textContent = `#${t.order} ${t.name}`;
  $("pvInfo").textContent = `${t.width}×${t.height}px · ${(t.duration * 1000).toFixed(1)} ms · mean change ${t.mean_abs_change.toFixed(1)}/255`;
  document.querySelectorAll("#outGrid .slot").forEach((e) => e.classList.remove("sel"));
  $("outGrid").children[t.index].classList.add("sel");
}

// ---------- playback ----------
function tick(now) {
  if (!S.playing) return;
  S.p = Math.min(S.P, S.p + (now - S.last) / 1000 * S.speed);
  S.last = now;
  if (S.p >= S.P) S.playing = false;
  render();
  if (S.playing) requestAnimationFrame(tick);
}

function togglePlay() {
  if (!S.run) return;
  if (S.playing) { S.playing = false; render(); return; }
  if (S.p >= S.P) { S.p = 0; S.sel = null; }
  S.playing = true; S.last = performance.now(); requestAnimationFrame(tick);
}

function step() {                        // finish the next task, then pause
  if (!S.run) return;
  S.playing = false; S.sel = null;
  const next = S.segs.filter((s) => s.ph === "out" && s.b > S.p + 1e-9)[0];
  S.p = next ? next.b : S.P;
  render();
  const k = next ? next.k : S.run.tasks.length - 1;
  showPreview(k);
}

function reset() {
  S.playing = false; S.p = 0; S.sel = null; S.shownTask = -1; S.scrolled = -1; render();
}

// ---------- wiring ----------
$("btnRun").onclick = runSequential;
$("btnPlay").onclick = togglePlay;
$("btnStep").onclick = step;
$("btnReset").onclick = reset;
$("speed").onclick = (e) => {
  const b = e.target.closest("button"); if (!b) return;
  S.speed = Number(b.dataset.s);
  document.querySelectorAll("#speed button").forEach((x) => x.classList.toggle("on", x === b));
};
$("btnKodak").onclick = async () => {
  try { setDataset(await api("/api/kodak")); showMsg(""); markInput("btnKodak"); } catch (e) { showMsg(e.message); }
};
$("btnUpload").onclick = () => $("fileInput").click();
$("fileInput").onchange = async (e) => {
  const files = [...e.target.files]; e.target.value = "";
  if (!files.length) return;
  const fd = new FormData(); files.forEach((f) => fd.append("files", f));
  try {
    setDataset(await api("/api/upload", { method: "POST", body: fd }));
    markInput("btnUpload"); showMsg(`${files.length} images validated and loaded.`, null, true);
  } catch (err) { showMsg(err.message, err.problems); }
};
function markInput(id) {
  ["btnKodak", "btnUpload"].forEach((b) => $(b).classList.toggle("on", b === id));
}
document.addEventListener("keydown", (e) => {
  if (e.target.closest && e.target.closest("input,select")) return;
  if (e.code === "Space") { e.preventDefault(); togglePlay(); }
  else if (e.code === "ArrowRight") step();
  else if (e.key === "r" || e.key === "R") reset();
});
window.addEventListener("resize", () => render());

api("/api/kodak").then(setDataset).catch((e) => showMsg(e.message));

// highlight the step bar link of the section currently in view
const links = [...document.querySelectorAll("#stepbar a")];
const io = new IntersectionObserver((entries) => {
  entries.forEach((en) => { if (en.isIntersecting) links.forEach((a) => a.classList.toggle("on", a.dataset.step === en.target.id)); });
}, { rootMargin: "-30% 0px -60% 0px" });
document.querySelectorAll(".step").forEach((el) => io.observe(el));
