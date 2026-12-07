// Ray screen frontend: REPLAYS what the Flask/Ray backend recorded. No filtering or timing happens here.
const $ = (id) => document.getElementById(id);

// Replay constants (educational, NOT measured):
const STRETCH = 10;   // at 1x, recorded time is shown 10x slower so it is watchable
const FLIGHT = 0.5;   // seconds (replay time) for an image to travel between a queue and a worker

const S = { ds: null, mode: "remote", run: null, ev: [], Tmax: 0, P: 0, Pdone: 0, p: 0, playing: false,
            speed: 1, last: 0, sel: null, shownTask: -1, busy: false, gateHtml: "", actHtml: "" };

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
const isActors = () => S.mode === "actors";
const shortRef = (h) => (h ? `${h.slice(0, 16)}…` : "—");
const laneLabels = () => (S.run ? S.run.lanes.map((l) => l.label) : [0, 1].map((i) => (isActors() ? `Actor ${i}` : `Worker ${i}`)));

function showMsg(text, ok) {
  const m = $("msg"); m.className = "msg" + (ok ? " ok" : ""); m.textContent = text || ""; m.hidden = !text;
}
function slot(src, n, title) {
  const d = document.createElement("div");
  d.className = "slot"; d.title = title || "";
  d.innerHTML = `<img alt="" ${src ? `src="${src}"` : ""}><span class="n">${n}</span>`;
  return d;
}

// ---------- dataset (shared with the other screens; never uploaded again here) ----------
function setDataset(ds) {
  S.ds = ds;
  $("gallery").innerHTML = ""; $("inGrid").innerHTML = "";
  ds.images.forEach((im, i) => {
    const c = document.createElement("div"); c.className = "card";
    c.innerHTML = `<div class="im"><img alt="" src="/api/thumb/${i}"></div><div class="cap"><b></b><span>${im.width} × ${im.height}</span></div>`;
    c.querySelector("b").textContent = im.name; c.querySelector("b").title = im.name;
    $("gallery").append(c);
    $("inGrid").append(slot(`/api/thumb/${i}`, i + 1, `${im.name} (${im.width}×${im.height})`));
  });
  const mp = ds.images.reduce((a, im) => a + im.width * im.height, 0) / 1e6;
  $("dsInfo").innerHTML = `<b>${ds.count} images</b> · ${ds.label} · ${mp.toFixed(2)} MP in total · shared with Sequential and Dask`;
  $("inCount").textContent = `· ${ds.count} images`;
  clearRun(); updatePrep();
}

function setMode(m) {
  if (S.busy || m === S.mode) return;
  S.mode = m; clearRun();
  document.querySelectorAll("#modeSeg button").forEach((b) => b.classList.toggle("on", b.dataset.m === m));
  updatePrep();
}

// ---------- step 2: submission (Remote Tasks) / actor creation + method calls (Actors) ----------
function buildRows() {
  if (!S.ds) return;
  const a = isActors(), r = S.run, g = $("dgrid");
  g.className = "dgrid futures"; g.innerHTML = "";
  S.ds.images.forEach((im, i) => {
    const t = r && r.tasks[i], row = document.createElement("div"); row.className = "drow";
    const th = `<div class="dthumb" title="${im.name}"><img alt="" src="/api/thumb/${i}"><span class="n">${i + 1}</span></div>`;
    const out = `<div class="dout" id="dout${i}"><img alt="" ${r ? `src="/api/ray/processed_thumb/${i}"` : ""}><span></span></div>`;
    const arrow = (l, id) => `<i class="darrow" data-l="${l}" ${id ? `id="${id}"` : ""}></i>`;
    row.innerHTML = th + arrow(a ? "call" : ".remote()", "a1_" + i) +
      `<div class="dcall" id="call${i}"><code>${a ? `Actor ${t ? t.lane : i % 2}` : "ray_task"}</code><span>not called</span></div>` +
      arrow("ObjectRef", "a2_" + i) +
      `<div class="tchip dnode" id="chip${i}" title="${t ? t.ref : ""}"><b>ObjectRef · T${i + 1}</b><code class="k">${shortRef(t && t.ref)}</code><span class="st"></span></div>` +
      arrow("ray.get()", "a3_" + i) + out;
    g.append(row);
  });
}

function actorCards(final) {
  const r = S.run, p = S.p, parts = [];
  for (let i = 0; i < 2; i++) {
    if (!r) { parts.push(`<div class="acard ghost"><h4>Actor ${i} · ImageProcessor <span class="id">not created yet</span></h4>` +
      `<div class="cfg2">ImageProcessor.remote() will create it and keep its state between calls</div></div>`); continue; }
    const ini = r.actor_state.initial[i], fin = r.actor_state.final[i];
    const calls = r.tasks.filter((t) => t.lane === i).sort((a, b) => a.start - b.start);
    let cnt = 0, cum = 0, busy = false;
    if (final) { cnt = fin.count; cum = fin.cumulative; }
    else calls.forEach((t) => { const e = S.ev[t.index]; if (p >= e.b1) { cnt = t.count_after; cum = t.cumulative_after; } if (p >= e.a1 && p < e.b1) busy = true; });
    const cls = final || (cnt === calls.length && cnt > 0) ? "done" : busy ? "busy" : "";
    const st = final ? "final state" : busy ? "processing" : cnt === calls.length && cnt > 0 ? "all calls done" : p > 0 ? "idle" : "created";
    parts.push(`<div class="acard ${cls}"><h4>${r.lanes[i].label} · ImageProcessor <span class="id">${st}</span></h4>` +
      `<div class="id">actor id ${r.lanes[i].actor_id.slice(0, 14)}… · pid ${r.lanes[i].pid}</div>` +
      `<div class="cfg2"><b>Gaussian blur</b> ${ini.kernel}×${ini.kernel}, σ = ${ini.sigma} · kept inside the actor</div>` +
      `<div class="st"><div>images processed<b>${cnt} / ${calls.length}</b><em>before: ${ini.count}</em></div>` +
      `<div>cumulative filter time<b>${(cum * 1000).toFixed(0)} ms</b><em>before: ${(ini.cumulative * 1000).toFixed(0)} ms</em></div></div></div>`);
  }
  return parts.join("");
}

function updatePrep() {
  const a = isActors(), r = S.run;
  $("prepLead").textContent = a
    ? "Create two actors, then send method calls; each actor keeps its own state between calls."
    : "Each .remote() call returns an ObjectRef immediately. There is no graph and no compute() step.";
  $("why").innerHTML = a
    ? "<b>Actors (stateful).</b> An <code>@ray.remote</code> class is a worker process that stays alive: each <code>ImageProcessor</code> keeps its Gaussian filter and its own counters between calls. Calls to one actor run one at a time, in order; two actors run concurrently."
    : "<b>Remote Tasks (stateless).</b> An <code>@ray.remote</code> function runs on any free CPU; each call gets all its inputs as arguments and keeps nothing afterwards. <code>.remote()</code> returns an ObjectRef at once and <code>ray.get()</code> collects the results.";
  $("btnRun").disabled = S.busy;
  $("btnRun").innerHTML = S.busy ? "Running…" : a ? "&#9654; Create actors &amp; submit calls" : "&#9654; Submit tasks";
  $("actors").hidden = !a;
  let html;
  if (S.busy) html = "Running the Sequential reference, then starting Ray with 2 CPUs — about 15 s.";
  else if (!r) html = a
    ? "Routing rule of this program: image i goes to Actor (i mod 2). Each actor then runs its own calls one at a time, in order."
    : "ray_task.remote(name, image, kernel) will be called once per image. The tasks are independent: each one only needs its own arguments.";
  else if (a) {
    const n = [0, 1].map((l) => r.tasks.filter((t) => t.lane === l).length);
    html = `Recorded: Actor 0 ran ${n[0]} calls and Actor 1 ran ${n[1]} (program routing rule i mod 2). Calls to the same actor never overlapped; ` +
      `the two actors overlapped for ${(overlapMs(r) ).toFixed(0)} ms. Actor creation took ${fmtS(r.phases.actors)} and is counted in end-to-end time.`;
  } else {
    const first = Math.min(...r.tasks.map((t) => t.start));
    html = `Recorded: ${r.lanes.length} worker processes ran the tasks; the first task started ${fmtS(first)} after submission began; ` +
      `all ${r.task_count} .remote() calls returned in ${fmtS(r.phases.submit)}.`;
  }
  $("prepInfo").innerHTML = html;
  updateRows();
}

function overlapMs(r) {            // time during which at least two tasks were running (recorded timestamps only)
  const ev = [];
  r.tasks.forEach((t) => { ev.push([t.start, 1], [t.end, -1]); });
  ev.sort((a, b) => a[0] - b[0] || a[1] - b[1]);
  let n = 0, last = 0, tot = 0;
  ev.forEach(([t, d]) => { if (n >= 2) tot += t - last; n += d; last = t; });
  return tot * 1000;
}

function updateRows() {
  if (!S.ds) return;
  const r = S.run, a = isActors(), p = S.p, N = S.ds.count;
  const called = !!r && p > 0, gathered = !!r && p >= S.Pdone;
  let executed = 0, submitted = 0;
  S.ds.images.forEach((im, i) => {
    const c = $("chip" + i); if (!c) return;
    let cls = "tchip dnode", st = "not submitted", fill = false, sub = false;
    if (!r) cls += " ghost";
    else {
      const t = r.tasks[i], e = S.ev[i], who = (a ? "Actor " : "W") + t.lane;
      sub = p >= t.submit_at * STRETCH;
      if (p >= e.b1) { cls += " done"; st = `finished · ${who}`; executed++; }
      else if (p >= e.a1) { cls += " busy"; st = `running · ${who}`; }
      else if (sub) { cls += " built"; st = "pending"; }
      else cls += " ghost";
      if (sub) submitted++;
      fill = gathered;
    }
    if (c.className !== cls) c.className = cls;
    const sp = c.querySelector(".st"); if (sp.textContent !== st) sp.textContent = st;
    const o = $("dout" + i); o.classList.toggle("filled", fill);
    o.querySelector("span").textContent = fill ? "" : "result";
    $("a1_" + i).classList.toggle("on", sub);
    const cl = $("call" + i), on = r && sub;
    cl.classList.toggle("on", !!on);
    const t2 = on ? `returned +${(r.tasks[i].submit_at * 1000).toFixed(1)} ms` : "not called";
    if (cl.querySelector("span").textContent !== t2) cl.querySelector("span").textContent = t2;
  });
  const box = (cls, title, text) => `<div class="gb ${cls}"><b>${title}</b><span>${text}</span></div>`, sep = '<i class="gsep">›</i>';
  const fin = executed === N && r ? "done" : executed ? "busy" : "";
  let h = "";
  if (a) h += box(r ? "done" : "act", "① Create 2 actors", r ? `ImageProcessor.remote() × 2 · ready in ${fmtS(r.phases.actors)} · state 0 / 0 ms` : "not created yet") + sep;
  h += box(called ? "done" : r ? "" : a ? "" : "act", a ? `② process.remote() × ${N}` : `ray_task.remote() × ${N}`,
    called ? `${submitted} / ${N} returned · all in ${fmtS(r.phases.submit)}` : "not called") + sep;
  h += box(fin, a ? "Calls finished" : "Objects ready", `${executed} / ${N}${called ? " (replay)" : ""} · ${a ? "each actor: one call at a time" : "eligible as soon as submitted"}`) + sep;
  h += box(gathered ? "done" : called ? "busy" : "", "ray.get()", gathered ? `collected ${N} results · took ${fmtS(r.phases.gather)}` : called ? "waiting for every ObjectRef" : "not called");
  if (S.gateHtml !== h) { S.gateHtml = h; $("gate").innerHTML = h; }
  if (a) { const ah = actorCards(false); if (S.actHtml !== ah) { S.actHtml = ah; $("actors").innerHTML = ah; } }
}

async function run() {
  S.busy = true; showMsg(""); updatePrep();
  try {
    const j = await api("/api/ray/run", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ mode: S.mode }) });
    if (j.dataset_id !== S.ds.id) throw new Error("The dataset changed during the run; results discarded.");
    S.run = j; S.p = 0; S.sel = null; S.shownTask = -1; S.actHtml = "";
    buildRows(); buildEvents(); buildWorkers(); buildLanes(); buildTimeline(); buildOutput(); buildFlyers(); showMetrics();
    ["btnReset", "btnPlay", "btnStep"].forEach((id) => ($(id).disabled = false));
    ["step3", "step4", "step5"].forEach((id) => $(id).classList.remove("locked"));
    S.busy = false; updatePrep();
    $("step3").scrollIntoView({ behavior: "smooth" });
    S.playing = true; S.last = performance.now(); requestAnimationFrame(tick);
  } catch (e) { S.busy = false; showMsg(e.message); }
  S.busy = false; updatePrep();
}

// ---------- replay events built from the recorded tasks ----------
// Recorded time r (s since the first .remote()) is shown at replay time r*STRETCH + FLIGHT; flights take FLIGHT either side.
function buildEvents() {
  const T = S.run.tasks;
  S.ev = T.map((t) => ({ a0: t.start * STRETCH, a1: t.start * STRETCH + FLIGHT, b1: t.end * STRETCH + FLIGHT, b2: t.end * STRETCH + 2 * FLIGHT }));
  S.P = Math.max(...S.ev.map((e) => e.b2)); S.Pdone = Math.max(...S.ev.map((e) => e.b1));
  S.Tmax = Math.max(...T.map((t) => t.end));
}

function buildWorkers() {
  const labels = laneLabels(), r = S.run;
  $("workers").innerHTML = labels.map((l, i) =>
    `<section class="proc wk" id="w${i}" data-state="idle"><h3>${l} <span class="pill" id="wp${i}">Idle</span></h3>` +
    `<div class="chips"><span class="tag" id="wt${i}">${r ? "pid " + r.lanes[i].pid : isActors() ? "1 CPU" : "worker process"}</span></div>` +
    `<div class="procbox" id="wb${i}"><div class="idle">Waiting</div></div><div class="proclabel" id="wl${i}">&nbsp;</div>` +
    `<div class="wkstat" id="ws${i}">&nbsp;</div></section>`).join("");
}
function buildLanes() {
  $("lanes").innerHTML = laneLabels().map((l, i) =>
    `<div class="lane"><span class="lname">${l}</span><div class="track" id="track${i}">${S.run ? "" : '<div class="empty">Run to record the timeline</div>'}</div></div>`).join("");
}

function clearRun() {
  S.run = null; S.p = S.P = S.Pdone = 0; S.playing = false; S.sel = null; S.shownTask = -1; S.gateHtml = S.actHtml = "";
  document.querySelectorAll(".flyer").forEach((f) => f.remove());
  $("outGrid").innerHTML = ""; $("outCount").textContent = "";
  for (let i = 0; S.ds && i < S.ds.count; i++) { const o = slot("", i + 1, ""); o.className = "slot empty"; $("outGrid").append(o); }
  buildWorkers(); buildLanes();
  $("axis").innerHTML = ""; $("tlInfo").textContent = "";
  ["mInit", "mActors", "mComp", "mShut", "mTotal", "mThru", "mSeq", "mSpC", "mSpE", "mOK"].forEach((id) => { $(id).textContent = "–"; $(id).style.color = ""; });
  $("tActors").hidden = !isActors(); $("actorFinal").hidden = true;
  $("phwrap").hidden = true; $("explain").textContent = "Run the batch to see a summary.";
  ["pvOrig", "pvProc"].forEach((id) => { $(id).removeAttribute("src"); $(id).parentElement.classList.add("empty"); });
  $("pvName").textContent = ""; $("pvInfo").textContent = "Click a completed image or a timeline block to inspect it.";
  ["btnReset", "btnPlay", "btnStep"].forEach((id) => ($(id).disabled = true));
  ["step3", "step4", "step5"].forEach((id) => $(id).classList.add("locked"));
  buildRows(); render(); updatePrep();
}

function buildOutput() {
  S.run.tasks.forEach((t, k) => {
    const o = $("outGrid").children[t.order - 1];
    o.querySelector("img").src = `/api/ray/processed_thumb/${k}`;
    o.title = `completion #${t.order}: ${t.name} (${S.run.lanes[t.lane].label})`;
  });
}
function buildFlyers() {
  S.run.tasks.forEach((t, k) => {
    const f = document.createElement("div"); f.className = "flyer"; f.id = "fly" + k; f.hidden = true;
    f.innerHTML = `<img class="o" alt="" src="/api/thumb/${k}"><img class="p" alt="" src="/api/ray/processed_thumb/${k}"><div class="scan"></div>`;
    $("stage").append(f);
  });
}

function buildTimeline() {
  const r = S.run, T = r.tasks, Tm = S.Tmax, L = r.lanes.length;
  T.forEach((t, k) => {
    const b = document.createElement("div");
    b.className = "blk"; b.id = "blk" + k;
    b.style.left = (t.start / Tm * 100) + "%"; b.style.width = ((t.end - t.start) / Tm * 100) + "%";
    b.innerHTML = `<b>${t.order}</b><small>${(t.duration * 1000).toFixed(0)} ms</small>`;
    b.title = `completion #${t.order} · ${t.name} · ${r.lanes[t.lane].label} (pid ${t.pid})\nstart ${(t.start * 1000).toFixed(1)} ms\nend ${(t.end * 1000).toFixed(1)} ms\nduration ${(t.duration * 1000).toFixed(1)} ms` +
      (t.count_after ? `\nactor counter after call: ${t.count_after}` : "");
    b.onclick = () => { select(k); $("step5").scrollIntoView({ behavior: "smooth" }); };
    $("track" + t.lane).append(b);
  });
  for (let w = 0; w < L; w++) { const ph = document.createElement("div"); ph.className = "playhead"; ph.id = "ph" + w; $("track" + w).append(ph); }
  $("axis").innerHTML = [0, 1, 2, 3, 4].map((i) => `<span>${(Tm * i / 4 * 1000).toFixed(0)} ms</span>`).join("");
  const both = overlapMs(r);
  const same = r.lanes.some((_, w) => { const q = T.filter((t) => t.lane === w).sort((a, b) => a.start - b.start); return q.some((t, i) => i && t.start < q[i - 1].end - 1e-9); });
  $("tlInfo").textContent = same ? "overlap inside one worker detected" :
    `${isActors() ? "each actor: calls never overlap · " : ""}two tasks ran at once for ${both.toFixed(0)} ms of ${(Tm * 1000).toFixed(0)} ms (${(both / 1000 / Tm * 100).toFixed(0)}%)`;
}

function showMetrics() {
  const r = S.run, ph = r.phases, c = r.correctness, a = isActors();
  $("tActors").hidden = !a;
  $("mInit").textContent = fmtS(ph.init); $("mActors").textContent = a ? fmtS(ph.actors) : "–";
  $("mComp").textContent = fmtS(ph.compute); $("mShut").textContent = fmtS(ph.shutdown); $("mTotal").textContent = fmtS(ph.total);
  $("mThru").textContent = `${r.throughput.toFixed(2)} img/s`; $("mSeq").textContent = fmtS(r.sequential.total);
  $("mSpC").textContent = `${r.speedup.compute.toFixed(2)}×`; $("mSpE").textContent = `${r.speedup.end_to_end.toFixed(2)}×`;
  $("mOK").textContent = `${c.identical} / ${c.total}`;
  $("mOK").style.color = c.identical === c.total ? "var(--done)" : "var(--err)";
  $("mOK").title = `max abs pixel difference vs Sequential: ${c.max_abs_diff}`;

  const segs = [["Init", ph.init, "ph-init"], ["Actors", ph.actors, "ph-build"], ["Submit", ph.submit, "ph-submit"], ["Execute", ph.execute, "ph-exec"],
                ["Gather", ph.gather, "ph-gather"], ["State", ph.state, "ph-build"], ["Shutdown", ph.shutdown, "ph-shut"]].filter((s) => s[1] != null);
  $("phasebar").innerHTML = segs.map((s) => `<i class="${s[2]}" style="width:${s[1] / ph.total * 100}%" title="${s[0]} ${fmtS(s[1])}"></i>`).join("");
  $("phlegend").innerHTML = segs.map((s) => `<span><i class="${s[2]}"></i>${s[0]} ${fmtS(s[1])}</span>`).join("");
  $("cbr").style.left = ((ph.init + (ph.actors || 0)) / ph.total * 100) + "%"; $("cbr").style.width = (ph.compute / ph.total * 100) + "%";
  $("cbr").firstElementChild.textContent = "computation: .remote() + wait + ray.get()";
  $("phwrap").hidden = false;
  if (a) { $("actorFinal").innerHTML = actorCards(true); $("actorFinal").hidden = false; } else $("actorFinal").hidden = true;

  const e2e = r.speedup.end_to_end, sc = r.speedup.compute;
  $("explain").textContent =
    `Computation speedup ${sc.toFixed(2)}× = Sequential loop ${fmtS(r.sequential.total)} ÷ Ray .remote() → ray.get() ${fmtS(ph.compute)}` +
    (sc < 1 ? " (in this run the parallel window was not faster than the loop)" : "") + `. ` +
    `End-to-end ${e2e.toFixed(2)}× compares the same loop with ray.init + ${a ? "actor creation + state read + " : ""}computation + shutdown (${fmtS(ph.total)})` +
    (e2e < 1 ? ": for this small batch, Ray start-up and shutdown cost more than any parallel gain." : ".") + " Single run; timings vary with machine load.";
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
  if (!$("w" + w)) return;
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
  const T = run.tasks, N = T.length, p = S.p, L = run.lanes.length;
  const act = Array(L).fill(null), assigned = Array(L).fill(0), pd = Array(L).fill(0), busy = Array(L).fill(0);
  const st = run.lanes.map(() => ({ cnt: 0, cum: 0 }));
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
    if (procDone) {
      completed++; pd[w]++; busy[w] += t.duration;
      if (t.count_after && t.count_after > st[w].cnt) st[w] = { cnt: t.count_after, cum: t.cumulative_after };   // the actor's own recorded state
      if (e.b1 > lastB) { lastB = e.b1; lastDone = k; }
    }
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
  for (let w = 0; w < L; w++) $("ph" + w).style.left = rec / S.Tmax * 100 + "%";
  $("ph0").dataset.t = (rec * 1000).toFixed(0) + " ms";

  run.lanes.forEach((ln, w) => {
    const stat = isActors() ? `processed ${st[w].cnt} · cumulative ${(st[w].cum * 1000).toFixed(0)} ms (actor state)`
                            : `${pd[w]} / ${assigned[w]} tasks done · busy ${(busy[w] * 1000).toFixed(0)} ms`;
    if (act[w] != null) {
      const t = T[act[w]], e = S.ev[act[w]];
      setWorker(w, "proc", "Processing", `Task ${act[w] + 1} · ${t.name} · ${((p - e.a1) / STRETCH * 1000).toFixed(0)} / ${(t.duration * 1000).toFixed(0)} ms recorded`, stat);
    } else if (assigned[w] > 0 && pd[w] === assigned[w]) setWorker(w, "done", "Complete", `All ${assigned[w]} tasks done`, stat);
    else setWorker(w, "ready", "Idle", p <= 0 ? "Waiting for a task" : isActors() ? "Idle: next call not started" : "Idle between tasks", stat);
  });
  const cs = p <= 0 ? "idle" : p >= S.P ? "done" : "run";
  $("cluster").dataset.state = cs; $("clState").textContent = { idle: "Idle", run: "Running", done: "Complete" }[cs];
  $("progFill").style.width = (completed / N * 100) + "%";
  $("progText").textContent = `${completed} / ${N} tasks completed (replay)`;
  $("btnPlay").innerHTML = S.playing ? "&#10074;&#10074;" : "&#9654;";
  if (S.sel !== "pin" && lastDone >= 0 && S.shownTask !== lastDone) showPreview(lastDone);
  updateRows(); updateSteps();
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
  const state = { step1: !!S.ds, step2: ran, step3: fin, step4: fin, step5: fin };
  Object.entries(state).forEach(([id, d]) => {
    const n = id.slice(4), link = document.querySelector(`#stepbar [data-step=${id}]`);
    $(id).classList.toggle("done", d); link.classList.toggle("done", d);
    link.querySelector("b").textContent = d ? "✓" : n; $(id).querySelector(".num").textContent = d ? "✓" : n;
  });
}

function select(k) { S.sel = "pin"; showPreview(k); }
function showPreview(k) {
  const t = S.run.tasks[k]; S.shownTask = k;
  $("pvOrig").src = `/api/original/${k}`; $("pvProc").src = `/api/ray/processed/${k}`;
  $("pvOrig").parentElement.classList.remove("empty"); $("pvProc").parentElement.classList.remove("empty");
  $("pvName").textContent = `#${k + 1} ${t.name}`;
  $("pvInfo").textContent = `${t.width}×${t.height}px · ${S.run.lanes[t.lane].label} · completed ${t.order}${["st", "nd", "rd"][t.order - 1] || "th"} · ${(t.duration * 1000).toFixed(1)} ms · ` +
    (t.count_after ? `actor's call #${t.count_after} · ` : "") +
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

// if the dataset was changed on the Sequential screen, the old comparison is invalid
async function checkDataset() {
  if (!S.ds || S.busy) return;
  try {
    const ds = await api("/api/dataset");
    if (ds.id !== S.ds.id) { setDataset(ds); showMsg("The dataset changed: the previous Ray results were discarded.", true); }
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
