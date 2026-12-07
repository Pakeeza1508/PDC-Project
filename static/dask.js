// Dask screen frontend: REPLAYS what the Flask/Dask backend recorded. No filtering or timing happens here.
const $ = (id) => document.getElementById(id);

// Replay constants (educational, NOT measured):
const STRETCH = 10;   // at 1x, recorded time is shown 10x slower so it is watchable
const FLIGHT = 0.5;   // seconds (replay time) for an image to travel between a queue and a worker

const S = { ds: null, mode: "delayed", graph: null, run: null, ev: [], Tmax: 0, P: 0, p: 0, playing: false,
            speed: 1, last: 0, sel: null, shownTask: -1, busy: false };

async function api(url, opts) {
  const r = await fetch(url, opts);
  const j = await r.json().catch(() => ({}));
  if (!r.ok) throw Object.assign(new Error(j.error || r.statusText), { problems: j.problems });
  return j;
}
const fmtS = (s) => (s < 1 ? `${(s * 1000).toFixed(s < 0.01 ? 1 : 0)} ms` : `${s.toFixed(2)} s`);
const clamp = (v, a, b) => Math.min(b, Math.max(a, v));
const ease = (u) => u * u * (3 - 2 * u);
const lerp = (a, b, u) => a + (b - a) * u;

function showMsg(text, ok) {
  const m = $("msg"); m.className = "msg" + (ok ? " ok" : ""); m.textContent = text || ""; m.hidden = !text;
}

function slot(src, n, title) {
  const d = document.createElement("div");
  d.className = "slot"; d.title = title || "";
  d.innerHTML = `<img alt="" ${src ? `src="${src}"` : ""}><span class="n">${n}</span>`;
  return d;
}

// ---------- dataset (shared with the Sequential screen; never uploaded again here) ----------
function setDataset(ds) {
  S.ds = ds; S.graph = null;
  $("gallery").innerHTML = ""; $("inGrid").innerHTML = "";
  ds.images.forEach((im, i) => {
    const c = document.createElement("div"); c.className = "card";
    c.innerHTML = `<div class="im"><img alt="" src="/api/thumb/${i}"></div><div class="cap"><b></b><span>${im.width} × ${im.height}</span></div>`;
    c.querySelector("b").textContent = im.name; c.querySelector("b").title = im.name;
    $("gallery").append(c);
    $("inGrid").append(slot(`/api/thumb/${i}`, i + 1, `${im.name} (${im.width}×${im.height})`));
  });
  const mp = ds.images.reduce((a, im) => a + im.width * im.height, 0) / 1e6;
  $("dsInfo").innerHTML = `<b>${ds.count} images</b> · ${ds.label} · ${mp.toFixed(2)} MP in total · shared with Sequential`;
  $("inCount").textContent = `· ${ds.count} images`;
  clearRun(); updatePrep();
}

function setMode(m) {
  if (S.busy || m === S.mode) return;
  S.mode = m; clearRun();
  document.querySelectorAll("#modeSeg button").forEach((b) => b.classList.toggle("on", b.dataset.m === m));
  updatePrep();
}

// ---------- step 2: preparation (Delayed = visual DAG, Futures = submission + gather) ----------
const shortKey = (k) => (k && k.length > 22 ? k.slice(0, 22) + "…" : k || "—");

function buildRows() {
  if (!S.ds) return;
  const d = S.mode === "delayed", gt = S.graph && S.graph.tasks, r = S.run, g = $("dgrid");
  g.className = "dgrid " + S.mode; g.innerHTML = "";
  S.ds.images.forEach((im, i) => {
    const key = r ? r.tasks[i].key : d && gt ? gt[i].key : "";
    const row = document.createElement("div"); row.className = "drow";
    const th = `<div class="dthumb" title="${im.name}"><img alt="" src="/api/thumb/${i}"><span class="n">${i + 1}</span></div>`;
    const out = `<div class="dout" id="dout${i}"><img alt="" ${r ? `src="/api/dask/processed_thumb/${i}"` : ""}><span></span></div>`;
    const arrow = (l, id) => `<i class="darrow" data-l="${l}" ${id ? `id="${id}"` : ""}></i>`;
    row.innerHTML = d
      ? th + arrow("argument", "a1_" + i) +
        `<div class="tchip dnode" id="chip${i}" title="${key}"><b>T${i + 1} · gaussian_blur</b><code class="k">${shortKey(key)}</code>` +
        `<span class="st"></span><small>dependencies on other tasks: ${gt ? gt[i].dependencies.length : "–"}</small></div>` + arrow("result", "a2_" + i) + out
      : th + arrow("submit()", "a1_" + i) + `<div class="dcall" id="call${i}"><code>submit()</code><span></span></div>` +
        arrow("Future", "a2_" + i) +
        `<div class="tchip dnode" id="chip${i}" title="${key}"><b>Future · T${i + 1}</b><code class="k">${shortKey(key)}</code><span class="st"></span></div>` +
        arrow("gather()", "a3_" + i) + out;
    g.append(row);
  });
}

function updatePrep() {
  const d = S.mode === "delayed", g = S.graph, r = S.run;
  $("prepLead").textContent = d
    ? "Delayed: describe the work as a graph first, then trigger it with compute()."
    : "Futures: each submit() hands a task to the scheduler immediately and returns a reference.";
  $("why").innerHTML = d
    ? "<b>Same Dask scheduler, two interfaces.</b> Delayed records the calls as a lazy graph you can inspect; nothing runs until <code>compute()</code>."
    : "<b>Same Dask scheduler, two interfaces.</b> Futures skip the planning step: a task is eligible to run as soon as <code>submit()</code> returns, and <code>gather()</code> collects the results. A Future can also be passed to another <code>submit()</code> to express a dependency.";
  $("btnBuild").hidden = !d;
  $("btnBuild").textContent = g ? "Rebuild graph" : "Build graph";
  $("btnBuild").disabled = S.busy;
  $("btnRun").disabled = S.busy || (d && !g);
  $("btnRun").title = d && !g ? "Build the graph first" : "";
  $("btnRun").innerHTML = S.busy ? "Running…" : d ? "&#9654; Compute graph" : "&#9654; Submit tasks";
  let html;
  if (S.busy) html = "Running the Sequential reference, then starting 2 Dask workers — about 10 s.";
  else if (d) html = g
    ? `Structure read from the Dask graph: ${g.task_count} task nodes, <b>${g.dependency_edges} dependency edges</b> between tasks. ` +
      "The image → task and task → output arrows are simplified: the image and the 9×9 kernel are literal arguments inside each task, not graph nodes." +
      (r ? " The keys shown are the real graph keys; the Futures returned by compute() carry the same keys." : "")
    : "Each image will become one lazy task node. Building does not start a cluster and does not filter any image.";
  else if (!r) html = "client.submit(dask_task, image, kernel) will be called once per image. The tasks in this demo are independent of each other.";
  else {
    const lag = r.tasks.map((t) => (t.start - t.submit_at) * 1000);
    html = `Recorded: each task started ${Math.min(...lag).toFixed(0)}–${Math.max(...lag).toFixed(0)} ms after its own submit() returned; no separate compute step was called.`;
  }
  $("prepInfo").innerHTML = html;
  updateChips();
}

function updateChips() {
  if (!S.ds) return;
  const r = S.run, d = S.mode === "delayed", g = S.graph, p = S.p, N = S.ds.count;
  const called = !!r && p > 0;
  let executed = 0, submitted = 0;
  const gathered = !!r && p >= S.Pdone;
  S.ds.images.forEach((im, i) => {
    const c = $("chip" + i); if (!c) return;
    let cls = "tchip dnode", st = "", fill = false, sub = false;
    if (d) {
      if (!g) { cls += " ghost"; st = "not created"; }
      else if (!called) { cls += " built"; st = "lazy · not executed"; }
    } else if (!r) { cls += " ghost"; st = "not submitted"; }
    if (r && (d ? called : true)) {
      const t = r.tasks[i], e = S.ev[i];
      sub = !d && p >= t.submit_at * STRETCH;
      if (p >= e.b1) { cls += " done"; st = `finished · W${t.lane}`; executed++; fill = d; }
      else if (p >= e.a1) { cls += " busy"; st = `running · W${t.lane}`; }
      else if (d || sub) { cls += " built"; st = d ? "pending" : "pending"; }
      else { cls += " ghost"; st = "not submitted"; }
      if (sub) submitted++;
      if (!d && gathered) fill = true;
    }
    if (c.className !== cls) c.className = cls;
    const sp = c.querySelector(".st"); if (sp.textContent !== st) sp.textContent = st;
    const o = $("dout" + i); o.classList.toggle("filled", fill);
    o.querySelector("span").textContent = fill ? "" : d ? "output" : "result";
    $("a1_" + i).classList.toggle("on", d ? called : sub);
    if (!d) {
      const cl = $("call" + i), on = r && sub;
      cl.classList.toggle("on", !!on);
      const t2 = on ? `returned +${(r.tasks[i].submit_at * 1000).toFixed(1)} ms` : "not called";
      if (cl.querySelector("span").textContent !== t2) cl.querySelector("span").textContent = t2;
    }
  });
  const box = (cls, title, text) => `<div class="gb ${cls}"><b>${title}</b><span>${text}</span></div>`;
  let h;
  if (d) {
    h = box(g ? "done" : "act", "① Build graph", g ? `built in ${fmtS(g.build_seconds)} · ${g.task_count} task nodes · ${g.filter_calls_during_build} filter calls` : "not built yet") +
      '<i class="gsep">›</i>' +
      box(called ? (gathered ? "done" : "busy") : g ? "act" : "", "② compute()", called ? `called · graph sent in ${fmtS(r.phases.submit)}` : g ? "not called — nothing has run" : "needs the graph") +
      '<i class="gsep">›</i>' +
      box(executed === N && r ? "done" : executed ? "busy" : "", "Tasks executed", `${executed} / ${N}${called ? " (replay)" : " · 0 filter calls so far"}`);
  } else {
    h = box(r && p > 0 ? "done" : "act", "client.submit() × " + N, r && p > 0 ? `${submitted} / ${N} returned · all in ${fmtS(r.phases.submit)}` : "not called") +
      '<i class="gsep">›</i>' +
      box(called ? (gathered ? "done" : "busy") : "", "Eligible on submit", called ? "no compute() step; workers take tasks as they arrive" : "no compute() step exists") +
      '<i class="gsep">›</i>' +
      box(executed === N && r ? "done" : executed ? "busy" : "", "Futures finished", `${executed} / ${N}${called ? " (replay)" : ""}`) +
      '<i class="gsep">›</i>' +
      box(gathered ? "done" : called ? "busy" : "", "client.gather()", gathered ? `collected ${N} results · took ${fmtS(r.phases.gather)}` : called ? "waiting for all Futures" : "not called");
  }
  if (S.gateHtml !== h) { S.gateHtml = h; $("gate").innerHTML = h; }
}

async function build() {
  S.busy = true; updatePrep(); showMsg("");
  try {
    S.graph = await api("/api/dask/build", { method: "POST" });
    clearRun();
  } catch (e) { showMsg(e.message); }
  S.busy = false; updatePrep();
}

async function run() {
  S.busy = true; showMsg(""); updatePrep();
  try {
    const j = await api("/api/dask/run", { method: "POST", headers: { "Content-Type": "application/json" },
                                           body: JSON.stringify({ mode: S.mode }) });
    if (j.dataset_id !== S.ds.id) throw new Error("The dataset changed during the run; results discarded.");
    j.tasks.forEach((t) => { const i = j.cluster.findIndex((w) => w.name === t.worker); t.lane = i < 0 ? 0 : i; });
    S.run = j; S.p = 0; S.sel = null; S.shownTask = -1;
    buildRows(); buildEvents(); buildTimeline(); buildOutput(); buildFlyers(); showMetrics();
    j.cluster.forEach((w, i) => { $("wt" + i).textContent = `1 thread · pid ${(j.workers.find((x) => x.worker === w.name) || {}).pid || "–"}`; });
    ["btnReset", "btnPlay", "btnStep"].forEach((id) => ($(id).disabled = false));
    ["step3", "step4", "step5"].forEach((id) => $(id).classList.remove("locked"));
    S.busy = false; updatePrep();
    $("step3").scrollIntoView({ behavior: "smooth" });
    S.playing = true; S.last = performance.now(); requestAnimationFrame(tick);
  } catch (e) { S.busy = false; showMsg(e.message); updatePrep(); }
  S.busy = false; updatePrep();
}

// ---------- replay events built from the recorded tasks ----------
// Recorded time r (s since submission) is shown at replay time r*STRETCH + FLIGHT; flights take FLIGHT either side.
function buildEvents() {
  const T = S.run.tasks;
  S.ev = T.map((t) => ({ a0: t.start * STRETCH, a1: t.start * STRETCH + FLIGHT,
                         b1: t.end * STRETCH + FLIGHT, b2: t.end * STRETCH + 2 * FLIGHT }));
  S.P = Math.max(...S.ev.map((e) => e.b2)); S.Pdone = Math.max(...S.ev.map((e) => e.b1));
  S.Tmax = Math.max(...T.map((t) => t.end));
}

function clearRun() {
  S.run = null; S.p = S.P = S.Pdone = 0; S.playing = false; S.sel = null; S.shownTask = -1;
  document.querySelectorAll(".flyer").forEach((f) => f.remove());
  $("outGrid").innerHTML = ""; $("outCount").textContent = "";
  for (let i = 0; S.ds && i < S.ds.count; i++) { const o = slot("", i + 1, ""); o.className = "slot empty"; $("outGrid").append(o); }
  [0, 1].forEach((w) => { const t = $("track" + w); t.innerHTML = w ? "" : '<div class="empty">Run to record the timeline</div>'; });
  $("axis").innerHTML = ""; $("tlInfo").textContent = "";
  ["mInit", "mComp", "mTotal", "mThru", "mSeq", "mSpC", "mSpE", "mOK"].forEach((id) => { $(id).textContent = "–"; $(id).style.color = ""; });
  $("phwrap").hidden = true; $("explain").textContent = "Run the batch to see a summary.";
  ["pvOrig", "pvProc"].forEach((id) => { $(id).removeAttribute("src"); $(id).parentElement.classList.add("empty"); });
  $("pvName").textContent = ""; $("pvInfo").textContent = "Click a completed image or a timeline block to inspect it.";
  ["btnReset", "btnPlay", "btnStep"].forEach((id) => ($(id).disabled = true));
  ["step3", "step4", "step5"].forEach((id) => $(id).classList.add("locked"));
  [0, 1].forEach((w) => { $("wt" + w).textContent = "1 thread"; });
  buildRows(); render(); updatePrep();
}

function buildOutput() {
  S.run.tasks.forEach((t, k) => {
    const o = $("outGrid").children[t.order - 1];
    o.querySelector("img").src = `/api/dask/processed_thumb/${k}`;
    o.title = `completion #${t.order}: ${t.name} (Worker ${t.worker})`;
  });
}

function buildFlyers() {
  S.run.tasks.forEach((t, k) => {
    const f = document.createElement("div"); f.className = "flyer"; f.id = "fly" + k; f.hidden = true;
    f.innerHTML = `<img class="o" alt="" src="/api/thumb/${k}"><img class="p" alt="" src="/api/dask/processed_thumb/${k}"><div class="scan"></div>`;
    $("stage").append(f);
  });
}

function buildTimeline() {
  const r = S.run, T = r.tasks, Tm = S.Tmax;
  [0, 1].forEach((w) => ($("track" + w).innerHTML = ""));
  T.forEach((t, k) => {
    const b = document.createElement("div");
    b.className = "blk"; b.id = "blk" + k;
    b.style.left = (t.start / Tm * 100) + "%"; b.style.width = ((t.end - t.start) / Tm * 100) + "%";
    b.innerHTML = `<b>${t.order}</b><small>${(t.duration * 1000).toFixed(0)} ms</small>`;
    b.title = `completion #${t.order} · ${t.name} · Worker ${t.worker} (pid ${t.pid})\nstart ${(t.start * 1000).toFixed(1)} ms\nend ${(t.end * 1000).toFixed(1)} ms\nduration ${(t.duration * 1000).toFixed(1)} ms`;
    b.onclick = () => { select(k); $("step5").scrollIntoView({ behavior: "smooth" }); };
    $("track" + t.lane).append(b);
  });
  [0, 1].forEach((w) => { const ph = document.createElement("div"); ph.className = "playhead"; ph.id = "ph" + w; $("track" + w).append(ph); });
  $("axis").innerHTML = [0, 1, 2, 3, 4].map((i) => `<span>${(Tm * i / 4 * 1000).toFixed(0)} ms</span>`).join("");
  // both-workers-busy time, from the recorded timestamps only
  let both = 0;
  T.filter((t) => t.lane === 0).forEach((a) => T.filter((t) => t.lane === 1).forEach((b) => {
    both += Math.max(0, Math.min(a.end, b.end) - Math.max(a.start, b.start));
  }));
  const same = [0, 1].some((w) => { const L = T.filter((t) => t.lane === w).sort((a, b) => a.start - b.start); return L.some((t, i) => i && t.start < L[i - 1].end - 1e-9); });
  $("tlInfo").textContent = same ? "overlap on one worker detected" :
    `both workers busy ${(both * 1000).toFixed(0)} ms of ${(Tm * 1000).toFixed(0)} ms (${(both / Tm * 100).toFixed(0)}%)`;
}

function showMetrics() {
  const r = S.run, ph = r.phases, c = r.correctness;
  $("mInit").textContent = fmtS(ph.init);
  $("mComp").textContent = fmtS(ph.compute);
  $("mTotal").textContent = fmtS(ph.total);
  $("mThru").textContent = `${r.throughput.toFixed(2)} img/s`;
  $("mSeq").textContent = fmtS(r.sequential.total);
  $("mSpC").textContent = `${r.speedup.compute.toFixed(2)}×`;
  $("mSpE").textContent = `${r.speedup.end_to_end.toFixed(2)}×`;
  $("mOK").textContent = `${c.identical} / ${c.total}`;
  $("mOK").style.color = c.identical === c.total ? "var(--done)" : "var(--err)";
  $("mOK").title = `max abs pixel difference vs Sequential: ${c.max_abs_diff}`;

  const segs = [["Graph build", ph.build, "ph-build"], ["Init", ph.init, "ph-init"], ["Submit", ph.submit, "ph-submit"],
                ["Execute", ph.execute, "ph-exec"], ["Gather", ph.gather, "ph-gather"], ["Shutdown", ph.shutdown, "ph-shut"]]
    .filter((s) => s[1] != null);
  $("phasebar").innerHTML = segs.map((s) => `<i class="${s[2]}" style="width:${s[1] / ph.total * 100}%" title="${s[0]} ${fmtS(s[1])}"></i>`).join("");
  $("phlegend").innerHTML = segs.map((s) => `<span><i class="${s[2]}"></i>${s[0]} ${fmtS(s[1])}</span>`).join("");
  const lead = (ph.build || 0) + ph.init;
  $("cbr").style.left = (lead / ph.total * 100) + "%"; $("cbr").style.width = (ph.compute / ph.total * 100) + "%";
  $("phwrap").hidden = false;

  const e2e = r.speedup.end_to_end;
  $("explain").textContent =
    `Computation speedup ${r.speedup.compute.toFixed(2)}× = Sequential loop ${fmtS(r.sequential.total)} ÷ Dask submit→gathered ${fmtS(ph.compute)}. ` +
    `End-to-end ${e2e.toFixed(2)}× compares the same loop with Dask init + ${ph.build != null ? "graph build + " : ""}computation + shutdown (${fmtS(ph.total)})` +
    (e2e < 1 ? ": for this small batch, cluster start-up and shutdown cost more than the parallel gain." : ".") +
    ` Single run; timings vary with machine load.`;
}

// ---------- deterministic render from the replay position ----------
function rectIn(el) {
  const s = $("stage").getBoundingClientRect(), r = el.getBoundingClientRect();
  return { x: r.left - s.left, y: r.top - s.top, w: r.width, h: r.height };
}
function keepVisible(grid, el) {
  if (el.offsetTop < grid.scrollTop) grid.scrollTop = el.offsetTop;
  else if (el.offsetTop + el.offsetHeight > grid.scrollTop + grid.clientHeight) grid.scrollTop = el.offsetTop + el.offsetHeight - grid.clientHeight;
}

function setWorker(w, state, pill, label, stat) {
  $("w" + w).dataset.state = state; $("wp" + w).textContent = pill;
  $("wl" + w).textContent = label; $("ws" + w).textContent = stat;
  $("wb" + w).querySelector(".idle").hidden = state === "proc";
}

function render() {
  const run = S.run;
  $("stage").classList.toggle("playing", S.playing);
  if (!run) {
    document.querySelectorAll(".flyer").forEach((f) => (f.hidden = true));
    $("cluster").dataset.state = "idle"; $("clState").textContent = "Idle";
    [0, 1].forEach((w) => setWorker(w, "idle", "Idle", " ", " "));
    $("progFill").style.width = "0"; $("progText").textContent = "0 / 0 tasks completed";
    $("btnPlay").innerHTML = "&#9654;"; updateSteps(); return;
  }
  const T = run.tasks, N = T.length, p = S.p;
  const act = [null, null], assigned = [0, 0], pd = [0, 0], busy = [0, 0];
  let completed = 0, lastDone = -1, lastB = -1, firstIn = -1, firstOut = -1;

  T.forEach((t, k) => {
    const e = S.ev[k], w = t.lane;
    const taken = p > e.a0, started = p >= e.a1, procDone = p >= e.b1, filled = p >= e.b2;
    const ie = $("inGrid").children[k];
    ie.classList.toggle("taken", taken); ie.classList.toggle("cur", taken && !filled); ie.classList.toggle("fin", filled);
    const o = $("outGrid").children[t.order - 1];
    o.classList.toggle("cur", procDone && !filled); o.classList.toggle("empty", !filled); o.classList.toggle("filled", filled);
    o.querySelector(".n").textContent = filled ? k + 1 : t.order;
    o.onclick = filled ? () => select(k) : null;
    assigned[w]++;
    if (started && !procDone) act[w] = k;
    if (procDone) { completed++; pd[w]++; busy[w] += t.duration; if (e.b1 > lastB) { lastB = e.b1; lastDone = k; } }
    if (p >= e.a0 && p < e.a1 && firstIn < 0) firstIn = k;
    if (procDone && !filled && firstOut < 0) firstOut = k;
    const el = $("blk" + k);
    el.classList.toggle("done", procDone); el.classList.toggle("active", started && !procDone);
  });
  $("outCount").textContent = `· ${completed} of ${N} done`;
  if (firstIn >= 0) keepVisible($("inGrid"), $("inGrid").children[firstIn]);
  if (firstOut >= 0) keepVisible($("outGrid"), $("outGrid").children[T[firstOut].order - 1]);

  T.forEach((t, k) => placeFlyer(k, t, S.ev[k], p));

  const rec = clamp((p - FLIGHT) / STRETCH, 0, S.Tmax);
  [0, 1].forEach((w) => { const ph = $("ph" + w); ph.style.left = rec / S.Tmax * 100 + "%"; });
  $("ph0").dataset.t = (rec * 1000).toFixed(0) + " ms";

  run.cluster.forEach((c, w) => {
    const stat = `${pd[w]} / ${assigned[w]} tasks done · busy ${(busy[w] * 1000).toFixed(0)} ms`;
    if (act[w] != null) {
      const t = T[act[w]], e = S.ev[act[w]];
      setWorker(w, "proc", "Processing", `Task ${act[w] + 1} · ${t.name} · ${((p - e.a1) / STRETCH * 1000).toFixed(0)} / ${(t.duration * 1000).toFixed(0)} ms recorded`, stat);
    } else if (assigned[w] > 0 && pd[w] === assigned[w]) setWorker(w, "done", "Complete", `All ${assigned[w]} tasks done`, stat);
    else setWorker(w, "ready", "Idle", p <= 0 ? "Waiting for a task" : "Idle between tasks", stat);
  });
  const st = p <= 0 ? "idle" : p >= S.P ? "done" : "run";
  $("cluster").dataset.state = st; $("clState").textContent = { idle: "Idle", run: "Running", done: "Complete" }[st];

  $("progFill").style.width = (completed / N * 100) + "%";
  $("progText").textContent = `${completed} / ${N} tasks completed (replay)`;
  $("btnPlay").innerHTML = S.playing ? "&#10074;&#10074;" : "&#9654;";
  if (S.sel !== "pin" && lastDone >= 0 && S.shownTask !== lastDone) showPreview(lastDone);
  updateChips(); updateSteps();
}

function placeFlyer(k, t, e, p) {
  const f = $("fly" + k); if (!f) return;
  if (p < e.a0 || p >= e.b2) { f.hidden = true; return; }
  const ph = p < e.a1 ? "in" : p < e.b1 ? "proc" : "out";
  const box = rectIn($("wb" + t.lane));
  const side = Math.min(box.w - 24, (box.h - 24) * 1.5), pw = side, phh = side / 1.5;
  const proc = { x: box.x + (box.w - pw) / 2, y: box.y + (box.h - phh) / 2, w: pw, h: phh };
  const inR = rectIn($("inGrid").children[k]), outR = rectIn($("outGrid").children[t.order - 1]);
  const [a, b] = ph === "in" ? [e.a0, e.a1] : ph === "proc" ? [e.a1, e.b1] : [e.b1, e.b2];
  const u = ease(clamp((p - a) / (b - a), 0, 1));
  const [A, B] = ph === "in" ? [inR, proc] : ph === "out" ? [proc, outR] : [proc, proc];
  const g = (key) => lerp(A[key], B[key], ph === "proc" ? 0 : u);
  Object.assign(f.style, { left: g("x") + "px", top: g("y") + "px", width: g("w") + "px", height: g("h") + "px" });
  f.hidden = false; f.dataset.ph = ph;
  const frac = ph === "proc" ? (p - a) / (b - a) : ph === "out" ? 1 : 0;
  f.querySelector(".p").style.clipPath = `inset(0 ${(1 - frac) * 100}% 0 0)`;
  const scan = f.querySelector(".scan"); scan.style.display = ph === "proc" ? "block" : "none"; scan.style.left = frac * 100 + "%";
}

function updateSteps() {
  const ran = !!S.run, fin = ran && S.p >= S.P;
  const state = { step1: !!S.ds, step2: ran || (S.mode === "delayed" && !!S.graph), step3: fin, step4: fin, step5: fin };
  Object.entries(state).forEach(([id, d]) => {
    const n = id.slice(4), link = document.querySelector(`#stepbar [data-step=${id}]`);
    $(id).classList.toggle("done", d); link.classList.toggle("done", d);
    link.querySelector("b").textContent = d ? "✓" : n; $(id).querySelector(".num").textContent = d ? "✓" : n;
  });
}

function select(k) { S.sel = "pin"; showPreview(k); }

function showPreview(k) {
  const t = S.run.tasks[k]; S.shownTask = k;
  $("pvOrig").src = `/api/original/${k}`; $("pvProc").src = `/api/dask/processed/${k}`;
  $("pvOrig").parentElement.classList.remove("empty"); $("pvProc").parentElement.classList.remove("empty");
  $("pvName").textContent = `#${k + 1} ${t.name}`;
  $("pvInfo").textContent = `${t.width}×${t.height}px · Worker ${t.worker} · completed ${t.order}${["st", "nd", "rd"][t.order - 1] || "th"} · ${(t.duration * 1000).toFixed(1)} ms · ` +
    (t.identical ? "identical to Sequential" : `differs from Sequential (max ${t.max_abs_diff})`) + ` · mean change ${t.mean_abs_change.toFixed(1)}/255`;
  document.querySelectorAll("#outGrid .slot").forEach((e) => e.classList.remove("sel"));
  $("outGrid").children[t.order - 1].classList.add("sel");
}

// ---------- playback ----------
function tick(now) {
  if (!S.playing) return;
  S.p = Math.min(S.P, S.p + (now - S.last) / 1000 * S.speed); S.last = now;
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
function step() {                       // finish the next task to complete, then pause
  if (!S.run) return;
  S.playing = false; S.sel = null;
  let nk = -1;
  S.ev.forEach((e, k) => { if (e.b2 > S.p + 1e-9 && (nk < 0 || e.b2 < S.ev[nk].b2)) nk = k; });
  S.p = nk < 0 ? S.P : S.ev[nk].b2;
  render(); showPreview(nk < 0 ? S.run.tasks.reduce((m, t, k) => (t.order > S.run.tasks[m].order ? k : m), 0) : nk);
}
function reset() { S.playing = false; S.p = 0; S.sel = null; S.shownTask = -1; render(); }

// ---------- wiring ----------
$("btnBuild").onclick = build;
$("btnRun").onclick = run;
$("btnPlay").onclick = togglePlay; $("btnStep").onclick = step; $("btnReset").onclick = reset;
$("modeSeg").onclick = (e) => { const b = e.target.closest("button"); if (b) setMode(b.dataset.m); };
$("speed").onclick = (e) => {
  const b = e.target.closest("button"); if (!b) return;
  S.speed = Number(b.dataset.s);
  document.querySelectorAll("#speed button").forEach((x) => x.classList.toggle("on", x === b));
};
document.addEventListener("keydown", (e) => {
  if (e.target.closest && e.target.closest("input,select")) return;
  if (e.code === "Space") { e.preventDefault(); togglePlay(); }
  else if (e.code === "ArrowRight") step();
  else if (e.key === "r" || e.key === "R") reset();
});
window.addEventListener("resize", () => render());

// if the dataset was changed on the Sequential screen, the old graph and comparison are invalid
async function checkDataset() {
  if (!S.ds || S.busy) return;
  try {
    const ds = await api("/api/dataset");
    if (ds.id !== S.ds.id) { setDataset(ds); showMsg("The dataset changed: the previous Dask graph and results were discarded.", true); }
  } catch (e) { /* ignore */ }
}
window.addEventListener("focus", checkDataset);
document.addEventListener("visibilitychange", () => { if (!document.hidden) checkDataset(); });

api("/api/dataset").then((ds) => (ds.count ? ds : api("/api/kodak"))).then(setDataset).catch((e) => showMsg(e.message));

const links = [...document.querySelectorAll("#stepbar a")];
const io = new IntersectionObserver((entries) => {
  entries.forEach((en) => { if (en.isIntersecting) links.forEach((a) => a.classList.toggle("on", a.dataset.step === en.target.id)); });
}, { rootMargin: "-30% 0px -60% 0px" });
document.querySelectorAll(".step").forEach((el) => io.observe(el));
