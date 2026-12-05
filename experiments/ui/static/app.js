"use strict";
// RescueMesh demo UI. Reads the server's event stream (/api/events) and posts
// actions (/api/action). Everything shown comes from the running system:
// `rm-ctl status`, rm-ctl answers, and the demo steps' narration and events.

const $ = (s, r = document) => r.querySelector(s);
const $$ = (s, r = document) => [...r.querySelectorAll(s)];
const NODE_COLORS = { 1: "#2f6fde", 2: "#e07a2f", 3: "#18a058" };
const fmt = (n) => (n == null || Number.isNaN(n) ? "—" : Math.round(n).toLocaleString("en-US"));
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const esc = (s) => String(s).replace(/[&<>"]/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" }[c]));

function toast(msg, err = false) {
  const t = $("#toast");
  t.textContent = msg;
  t.className = "toast show" + (err ? " err" : "");
  clearTimeout(toast.h);
  toast.h = setTimeout(() => (t.className = "toast"), 3500);
}

async function api(action, extra = {}) {
  try {
    const r = await fetch("/api/action", { method: "POST", body: JSON.stringify({ action, ...extra }) });
    const j = await r.json();
    if (!r.ok) throw new Error(j.error || r.statusText);
    return j;
  } catch (e) {
    toast(e.message, true);
    return null;
  }
}

// ------------------------------------------------------------------ tabs, logs
$$("#tabs button").forEach((b) =>
  b.addEventListener("click", () => {
    $$("#tabs button").forEach((x) => x.classList.toggle("active", x === b));
    $$(".tab").forEach((t) => t.classList.toggle("active", t.id === "tab-" + b.dataset.tab));
    if (b.dataset.tab === "cloud") Chart.draw();
  })
);

function appendLog(tab, line, kind) {
  const pre = $(`pre[data-log="${tab}"]`);
  if (!pre) return;
  const span = document.createElement("span");
  if (kind && kind !== "out") span.className = kind;
  span.textContent = line + "\n";
  pre.appendChild(span);
  while (pre.childNodes.length > 600) pre.removeChild(pre.firstChild);
  pre.scrollTop = pre.scrollHeight;
}

// A queue per tab, so a burst of events plays at a pace the audience can follow.
class Player {
  constructor(handler, pace) { this.q = []; this.running = false; this.handler = handler; this.pace = pace; }
  push(ev) { this.q.push(ev); if (!this.running) this.run(); }
  clear() { this.q = []; }
  async run() {
    this.running = true;
    while (this.q.length) {
      const ev = this.q.shift();
      try { await this.handler(ev); } catch (e) { console.error(e); }
      const p = this.pace(ev);
      if (p) await sleep(p);
    }
    this.running = false;
  }
}

// ------------------------------------------------------------------ cloud (1-5)
const Cloud = {
  samples: [], // {t, plans: {id: n}}
  series: [], // {t, r: {id: rate}}
  markers: [], // {t, label, color}
  prev: null,
  silencedAt: {},
  wokeAt: {},
  frozenAt: {},
  coord: null,
  view: null,
  commit: null,
  first: null,

  update(nodes) {
    const now = Date.now() / 1000;
    if (this.first == null) this.first = now;
    const by = {};
    nodes.forEach((n) => (by[n.node] = n));
    // plans/s from the cumulative `plans` counters, over about a second
    const plans = {};
    for (const id of [1, 2, 3]) plans[id] = by[id] && !by[id].error ? by[id].plans : null;
    this.samples.push({ t: now, plans });
    while (this.samples.length > 2 && now - this.samples[1].t > 1.2) this.samples.shift();
    const old = this.samples[0];
    const rates = {};
    for (const id of [1, 2, 3]) {
      const dt = now - old.t;
      rates[id] = plans[id] != null && old.plans[id] != null && dt > 0.3 ? Math.max(0, (plans[id] - old.plans[id]) / dt) : 0;
    }
    this.series.push({ t: now, r: rates });
    while (this.series.length && now - this.series[0].t > 120) this.series.shift();
    this.detect(by, now);
    this.render(by, rates);
    Chart.draw();
  },

  detect(by, now) {
    const live = Object.values(by).filter((n) => !n.error && !n.silenced);
    const coord = live.length ? mode(live.map((n) => n.coordinator)) : null;
    const view = live.length ? Math.max(...live.map((n) => n.view)) : null;
    const epoch = live.length ? Math.max(...live.map((n) => n.epoch)) : null;
    const cn = by[coord];
    this.commit = cn && !cn.error ? cn.commit : this.commit;
    if (this.prev) {
      for (const id of [1, 2, 3]) {
        const a = this.prev[id], b = by[id];
        if (!a || !b) continue;
        if (!a.error && b.error) this.feed(`Node ${id} does not answer`, "bad", now, "#999");
        if (a.error && !b.error) this.feed(`Node ${id} answers again`, "good", now);
        if (a.error || b.error) continue;
        if (!a.silenced && b.silenced) { this.silencedAt[id] = now; this.feed(`Node ${id} SILENCED: ignores all traffic`, "bad", now, "#d64545"); }
        if (b.silenced) this.frozenAt[id] = b.applied;
        if (a.silenced && !b.silenced) {
          this.wokeAt[id] = now;
          this.feed(`Node ${id}: silence over, it rejoins`, "warn", now);
        }
        if (a.status !== b.status) {
          const s = b.status.toUpperCase();
          if (s === "ACTIVE") {
            const woke = this.wokeAt[id];
            const took = woke ? ` ${((now - woke) * 1000).toFixed(0)} ms after waking` : "";
            const n = this.frozenAt[id] != null ? ` ${fmt(b.applied - this.frozenAt[id])} log entries` : "";
            this.feed(`Node ${id} ACTIVE in view ${b.view}: caught up${n}${took}, takes work again`, "good", now, "#18a058");
            delete this.frozenAt[id]; delete this.wokeAt[id];
          } else this.feed(`Node ${id} ${s}: catching up from the coordinator, plans nothing yet`, "warn", now, "#e8a317");
        }
        const sa = (a.suspected || []).join(","), sb = (b.suspected || []).join(",");
        if (sb && sb !== sa) this.feed(`Node ${id} suspects node ${sb}`, "warn", now);
        const ka = (a.load_knob || {}).threads || 0, kb = (b.load_knob || {}).threads || 0;
        if (ka !== kb) this.feed(kb ? `Burner ON in node ${id} (${kb} threads)` : `Burner OFF in node ${id}`, "info", now, "#7c5cd6");
      }
      if (coord != null && this.coord != null && coord !== this.coord)
        this.feed(`Node ${coord} elected COORDINATOR (epoch ${epoch})`, "info", now, "#2f6fde");
      if (view != null && this.view != null && view !== this.view) {
        const act = (live.find((n) => n.view === view) || {}).active || [];
        this.feed(`New view ${view}: [${act.join(", ")}]`, "info", now);
      }
    }
    if (coord != null) this.coord = coord;
    if (view != null) this.view = view;
    this.prev = by;
    $("#clusterPill").innerHTML = live.length
      ? `Coordinator <b>node ${coord}</b> · view <b>${view}</b> · epoch <b>${epoch}</b> · log <b>${fmt(this.commit)}</b>`
      : "no cluster";
    if (this.commit != null) $("#offCommit").textContent = fmt(this.commit);
  },

  feed(text, cls, now, color) {
    const li = document.createElement("li");
    li.className = cls || "";
    const t = new Date().toLocaleTimeString("en-GB");
    li.innerHTML = `<span class="tm">${t}</span><span>${esc(text)}</span>`;
    $("#feed").prepend(li);
    while ($("#feed").children.length > 60) $("#feed").lastChild.remove();
    if (color) this.markers.push({ t: now, label: text.split(":")[0], color });
  },

  render(by, rates) {
    const total = Object.values(rates).reduce((a, b) => a + b, 0) || 1;
    const html = [1, 2, 3].map((id) => {
      const n = by[id];
      if (!n || n.error) {
        return `<div class="node down"><div class="nh"><span class="nid">Node ${id}</span><span class="badge down">UNREACHABLE</span></div>
          <div class="meta">${esc((n && n.error) || "no answer")}</div></div>`;
      }
      const coord = n.role === "Coordinator" && !n.silenced;
      const st = n.silenced ? "silenced" : n.status.toLowerCase() === "active" ? "active" : "syncing";
      const label = n.silenced ? "SILENCED" : n.status.toUpperCase();
      const knob = (n.load_knob || {}).threads || 0;
      const share = (rates[id] / total) * 100;
      const cpu = Math.min(100, (n.cpu_permille || 0) / 10);
      return `<div class="node ${coord ? "coord" : ""} ${st === "silenced" ? "silenced" : st === "syncing" ? "syncing" : ""}">
        <div class="nh"><span class="nid" style="color:${NODE_COLORS[id]}">Node ${id}</span>
          ${coord ? '<span class="crown">👑</span><span class="badge coord">COORDINATOR</span>' : ""}
          <span class="badge ${st}">${label}</span>${knob ? `<span class="badge knob">BURNER ×${knob}</span>` : ""}</div>
        <div class="rate"><b>${fmt(rates[id])}</b><span class="hint">plans/s · ${share.toFixed(0)}% of the work</span></div>
        <div class="bar"><i style="width:${share}%;background:${NODE_COLORS[id]}"></i></div>
        <div class="kv">
          <div><small>view</small><b>${n.view}</b></div><div><small>epoch</small><b>${n.epoch}</b></div>
          <div><small>queue</small><b>${n.queue_len}</b></div><div><small>log</small><b>${fmt(n.applied)}</b></div>
        </div>
        <div style="margin-top:8px"><small class="hint">CPU ${cpu.toFixed(0)}%</small><div class="gauge"><i style="width:${cpu}%"></i></div></div>
      </div>`;
    });
    $("#nodes").innerHTML = html.join("");
  },
};

function mode(arr) {
  const c = {};
  arr.forEach((x) => (c[x] = (c[x] || 0) + 1));
  return Number(Object.entries(c).sort((a, b) => b[1] - a[1])[0][0]);
}

const Chart = {
  draw() {
    const cv = $("#chart");
    if (!cv || !cv.offsetParent) return;
    const dpr = window.devicePixelRatio || 1;
    const W = cv.clientWidth, H = 230;
    cv.width = W * dpr; cv.height = H * dpr;
    const g = cv.getContext("2d");
    g.scale(dpr, dpr);
    g.clearRect(0, 0, W, H);
    const s = Cloud.series;
    const now = Date.now() / 1000, span = 90;
    const L = 44, R = 10, T = 10, B = 24;
    let max = 10;
    s.forEach((p) => Object.values(p.r).forEach((v) => (max = Math.max(max, v))));
    max = niceMax(max * 1.1);
    const x = (t) => L + ((t - (now - span)) / span) * (W - L - R);
    const y = (v) => T + (1 - v / max) * (H - T - B);
    g.strokeStyle = "#e7ebf2"; g.fillStyle = "#8a93a5"; g.font = "11px -apple-system, sans-serif"; g.lineWidth = 1;
    for (let i = 0; i <= 4; i++) {
      const v = (max * i) / 4, yy = y(v);
      g.beginPath(); g.moveTo(L, yy); g.lineTo(W - R, yy); g.stroke();
      g.fillText(fmt(v), 4, yy + 4);
    }
    for (let k = 0; k <= span; k += 15) g.fillText(k === 0 ? "now" : `-${k}s`, x(now - k) - 12, H - 6);
    let lastLabelX = -1e9;
    Cloud.markers.filter((m) => m.t > now - span).forEach((m) => {
      g.strokeStyle = m.color; g.setLineDash([4, 4]);
      g.beginPath(); g.moveTo(x(m.t), T); g.lineTo(x(m.t), H - B); g.stroke(); g.setLineDash([]);
      if (x(m.t) - lastLabelX < 14) return; // keep labels apart
      lastLabelX = x(m.t);
      g.save(); g.translate(x(m.t) + 3, T + 4); g.rotate(Math.PI / 2); g.fillStyle = m.color;
      g.fillText(m.label.slice(0, 34), 0, 0); g.restore();
    });
    for (const id of [1, 2, 3]) {
      g.strokeStyle = NODE_COLORS[id]; g.lineWidth = 2.2; g.beginPath();
      let started = false;
      s.filter((p) => p.t > now - span).forEach((p) => {
        const xx = x(p.t), yy = y(p.r[id] || 0);
        if (!started) { g.moveTo(xx, yy); started = true; } else g.lineTo(xx, yy);
      });
      g.stroke();
    }
    $("#legend").innerHTML = [1, 2, 3].map((id) => `<span style="--c:${NODE_COLORS[id]}">node ${id}</span>`).join("") +
      '<span style="--c:repeating-linear-gradient(90deg,#999 0 4px,transparent 4px 8px)">events (dashed)</span>';
  },
};
function niceMax(v) { const p = Math.pow(10, Math.floor(Math.log10(v))); return Math.ceil(v / p) * p; }
window.addEventListener("resize", () => Chart.draw());

// ------------------------------------------------------------------ discovery (6)
const Disc = {
  find(ev) {
    const v = $("#findVerdict");
    const ok = /^agree/.test(ev.verdict || "");
    const q = ev.query || {};
    const what = [q.zone != null && q.zone !== "" ? `zone ${q.zone}` : null, q.capability ? `capability ${q.capability}` : null]
      .filter(Boolean).join(" with ") || "everyone online";
    v.className = "verdict " + (ok ? "ok" : "bad");
    v.textContent = `Who is in ${what}? → ${ev.verdict || "no answer"}`;
    $("#findCols").innerHTML = (ev.answers || []).map((a) => {
      if (a.error) return `<div class="col"><h4>Node ${a.node}</h4><div class="verdict bad">${esc(a.error)}</div></div>`;
      const chips = (a.users || []).slice(0, 60).map((u) =>
        `<span class="chip ${u.caps && u.caps.length ? "cap" : ""}">${esc(u.user)} · z${u.zone} · ${esc(u.role)}${u.caps && u.caps.length ? " · " + esc(u.caps.join("/")) : ""}</span>`).join("");
      return `<div class="col"><h4 style="color:${NODE_COLORS[a.node]}">Node ${a.node} <span class="hint">${esc(a.status)}</span></h4>
        <div class="bigline">${fmt(a.matched)} <span class="hint">users</span></div>
        <div class="meta">answer reflects log position ${fmt(a.applied)}</div><div class="chips">${chips}</div></div>`;
    }).join("");
  },
  dir(ev) {
    const v = $("#dirVerdict");
    const ok = /^agree/.test(ev.verdict || "");
    v.className = "verdict " + (ok ? "ok" : "bad");
    v.textContent = (ok ? "✓ " : "") + (ev.verdict || "no answer");
    $("#dirCols").innerHTML = (ev.nodes || []).map((n) =>
      `<div class="col"><h4 style="color:${NODE_COLORS[n.node]}">Node ${n.node} <span class="hint">${esc(n.status || "")}</span></h4>
       <div class="bigline">${fmt(n.online)} <span class="hint">online of ${fmt(n.records)} records</span></div>
       <div class="meta">applied up to log position ${fmt(n.applied)}</div><div class="hash">${esc(n.hash || "—")}</div></div>`).join("");
  },
};

// ------------------------------------------------------------------ P2P (7)
const SVGNS = "http://www.w3.org/2000/svg";
function sv(tag, attrs = {}, parent) {
  const e = document.createElementNS(SVGNS, tag);
  for (const [k, v] of Object.entries(attrs)) e.setAttribute(k, v);
  if (parent) parent.appendChild(e);
  return e;
}
const P2P = {
  pos: { cloud: [450, 85], A: [170, 360], B: [730, 360] },
  build() {
    const s = $("#p2pScene");
    s.innerHTML = "";
    const defs = sv("defs", {}, s);
    const f = sv("filter", { id: "sh" }, defs);
    sv("feDropShadow", { dx: 0, dy: 2, stdDeviation: 3, "flood-opacity": 0.18 }, f);
    // cloud
    const c = sv("g", { filter: "url(#sh)" }, s);
    sv("rect", { x: 300, y: 30, width: 300, height: 110, rx: 22, fill: "#fff", stroke: "#cbd5e1" }, c);
    [1, 2, 3].forEach((i) => sv("circle", { cx: 340 + i * 55, cy: 95, r: 18, fill: NODE_COLORS[i], opacity: 0.85 }, c));
    [1, 2, 3].forEach((i) => { const t = sv("text", { x: 340 + i * 55, y: 100, "text-anchor": "middle", fill: "#fff", "font-size": 13, "font-weight": 700 }, c); t.textContent = i; });
    const ct = sv("text", { x: 450, y: 56, "text-anchor": "middle", "font-size": 15, "font-weight": 700, fill: "#334155" }, c);
    ct.textContent = "Cloud: Discovery Service (replicated)";
    // zone band
    sv("rect", { x: 40, y: 250, width: 820, height: 200, rx: 24, fill: "#eef4ff", stroke: "#c7d7fb", "stroke-dasharray": "6 6" }, s);
    this.zoneLabel = sv("text", { x: 60, y: 276, "font-size": 14, fill: "#4b6cb7", "font-weight": 700 }, s);
    this.zoneLabel.textContent = "zone 5";
    this.links = sv("g", {}, s);
    this.direct = sv("line", { x1: 230, y1: 360, x2: 670, y2: 360, stroke: "#93c5fd", "stroke-width": 3, "stroke-dasharray": "2 8", opacity: 0.0 }, s);
    const dl = sv("text", { x: 450, y: 348, "text-anchor": "middle", "font-size": 13, fill: "#2f6fde", opacity: 0 }, s);
    dl.textContent = "direct peer link (TCP) — the cloud is not on this path";
    this.directLabel = dl;
    this.proc = {};
    for (const who of ["A", "B"]) {
      const [x, y] = this.pos[who];
      const g = sv("g", { filter: "url(#sh)" }, s);
      const circ = sv("circle", { cx: x, cy: y, r: 52, fill: "#fff", stroke: who === "A" ? "#2f6fde" : "#e07a2f", "stroke-width": 4 }, g);
      const t = sv("text", { x, y: y + 9, "text-anchor": "middle", "font-size": 30, "font-weight": 800, fill: "#1c2330" }, g);
      t.textContent = who;
      const sub = sv("text", { x, y: y + 78, "text-anchor": "middle", "font-size": 13, fill: "#475569" }, s);
      sub.textContent = `client process ${who}`;
      const addr = sv("text", { x, y: y + 96, "text-anchor": "middle", "font-size": 12, fill: "#94a3b8", "font-family": "Menlo, monospace" }, s);
      const tag = sv("text", { x, y: y - 64, "text-anchor": "middle", "font-size": 15, "font-weight": 900, fill: "#d64545", opacity: 0 }, s);
      tag.textContent = "OFFLINE";
      this.proc[who] = { circ, sub, addr, tag };
    }
    this.parcel = sv("g", { opacity: 0 }, s);
    sv("rect", { x: 250, y: 300, width: 132, height: 30, rx: 8, fill: "#fff1cc", stroke: "#e8a317" }, this.parcel);
    this.parcelText = sv("text", { x: 316, y: 320, "text-anchor": "middle", "font-size": 13, "font-weight": 700, fill: "#8a5a00" }, this.parcel);
    this.dots = sv("g", {}, s);
  },
  reset() {
    this.build();
    this.lat = [];
    $("#p2pDelivered").textContent = "0 / 20";
    $("#p2pLatency").textContent = "—";
    $("#p2pPeer").textContent = "0";
    $("#p2pCloud").textContent = "0";
    $("#p2pHeld").textContent = "0";
    $$("#p2pSteps li").forEach((li) => (li.className = ""));
  },
  step(i) {
    $$("#p2pSteps li").forEach((li, k) => (li.className = k < i ? "done" : k === i ? "on" : ""));
  },
  flash(from, to, color, label) {
    const [x1, y1] = this.pos[from], [x2, y2] = this.pos[to];
    const l = sv("line", { x1, y1, x2, y2, stroke: color, "stroke-width": 3, "stroke-dasharray": "8 6", opacity: 0.9 }, this.links);
    let t;
    if (label) {
      t = sv("text", { x: (x1 + x2) / 2 + (to === "cloud" || from === "cloud" ? (from === "B" || to === "B" ? 20 : -20) : 0), y: (y1 + y2) / 2 - 8, "text-anchor": "middle", "font-size": 13, "font-weight": 600, fill: color }, this.links);
      t.textContent = label;
    }
    setTimeout(() => { l.remove(); if (t) t.remove(); }, 1400);
  },
  dot(from, to, color, ms = 650, label) {
    const [x1, y1] = this.pos[from], [x2, y2] = this.pos[to];
    const c = sv("circle", { r: 9, fill: color, stroke: "#fff", "stroke-width": 2 }, this.dots);
    let t;
    if (label) { t = sv("text", { "font-size": 12, "font-weight": 700, fill: color, "text-anchor": "middle" }, this.dots); t.textContent = label; }
    const t0 = performance.now();
    return new Promise((res) => {
      let done = false;
      const finish = () => { if (done) return; done = true; c.remove(); if (t) t.remove(); res(); };
      // A hidden or background page gets no animation frames: never wait on them.
      setTimeout(finish, ms + 250);
      const f = (now) => {
        if (done) return;
        const k = Math.min(1, (now - t0) / ms), e = k < 0.5 ? 2 * k * k : 1 - Math.pow(-2 * k + 2, 2) / 2;
        const x = x1 + (x2 - x1) * e, y = y1 + (y2 - y1) * e - Math.sin(Math.PI * e) * 40;
        c.setAttribute("cx", x); c.setAttribute("cy", y);
        if (t) { t.setAttribute("x", x); t.setAttribute("y", y - 14); }
        if (k < 1) requestAnimationFrame(f); else finish();
      };
      requestAnimationFrame(f);
    });
  },
  setOffline(who, off) {
    const p = this.proc[who];
    p.circ.setAttribute("fill", off ? "#f1f5f9" : "#fff");
    p.circ.setAttribute("stroke-dasharray", off ? "6 6" : "none");
    p.tag.setAttribute("opacity", off ? 1 : 0);
  },
  async on(ev) {
    switch (ev.ev) {
      case "register":
        this.reset();
        this.step(0);
        this.zoneLabel.textContent = `zone ${ev.zone}`;
        this.proc.A.sub.textContent = `client process A · user ${ev.a}`;
        this.proc.B.sub.textContent = `client process B · user ${ev.b}`;
        this.proc.A.addr.textContent = ev.a_addr; this.proc.B.addr.textContent = ev.b_addr;
        this.flash("A", "cloud", "#64748b", "register");
        this.flash("B", "cloud", "#64748b", "register");
        break;
      case "discover":
        this.step(1);
        this.flash("A", "cloud", "#7c5cd6", `who is in ${this.zoneLabel.textContent}?`);
        await this.dot("A", "cloud", "#7c5cd6", 600);
        await this.dot("cloud", "A", "#7c5cd6", 600, `${ev.users} users, B among them`);
        this.direct.setAttribute("opacity", 1); this.directLabel.setAttribute("opacity", 1);
        break;
      case "publish": this.step(2); break;
      case "deliver":
        this.dot("A", "B", "#2f6fde", 700);
        this.lat.push(ev.latency_ms);
        $("#p2pDelivered").textContent = `${ev.k} / ${ev.of}`;
        { const s = [...this.lat].sort((a, b) => a - b); $("#p2pLatency").textContent = `${s[Math.floor(s.length / 2)]} ms`; }
        break;
      case "bytes":
        $("#p2pPeer").textContent = fmt(ev.peer);
        $("#p2pCloud").textContent = fmt(ev.cloud);
        break;
      case "offer": this.step(3); await this.dot("A", "B", "#18a058", 800, "resource offer: medic ×2"); break;
      case "offer_recv": break;
      case "ack": this.step(4); await this.dot("B", "A", "#7c5cd6", 800, "ack: \"on my way\""); break;
      case "ack_recv": break;
      case "offline": this.step(5); this.setOffline("B", true); break;
      case "held":
        $("#p2pHeld").textContent = ev.held;
        this.parcelText.textContent = `held for B: ${ev.held} (≤ R = ${ev.retention})`;
        this.parcel.setAttribute("opacity", 1);
        break;
      case "online": this.step(6); this.setOffline("B", false); break;
      case "held_delivered":
        this.parcel.setAttribute("opacity", 0);
        await this.dot("A", "B", "#e8a317", 900, `held update, ${ev.latency_ms} ms after publish`);
        $("#p2pHeld").textContent = "0";
        break;
      case "done": this.step(7); toast("Direct P2P exchange complete: none of the payload went through the cloud"); break;
    }
  },
};
const P2PPlayer = new Player((ev) => P2P.on(ev), (ev) => ({ deliver: 140, bytes: 0, publish: 300, offer_recv: 0, ack_recv: 0 }[ev.ev] ?? 700));

// ------------------------------------------------------------------ offline (8)
const Off = {
  reset() {
    this.q = 0; this.reads = 0; this.cached = 0; this.since = null;
    clearInterval(this.timer);
    $("#offQueued").textContent = "0"; $("#offReads").textContent = "0 / 0"; $("#offTimer").textContent = "0.0 s";
    this.link("waiting", "");
    $$("#recon li").forEach((li) => { li.className = ""; $("em", li).textContent = ""; });
    $("#offVerdict").className = "verdict"; $("#offVerdict").textContent = "—";
    $("#offConflicts").innerHTML = "";
    this.nconf = 0;
  },
  link(text, cls) { const l = $("#offLink"); l.textContent = text; l.className = "link-state " + cls; },
  stepState(k, cls, val) { const li = $(`#recon li[data-k="${k}"]`); li.className = cls; if (val != null) $("em", li).textContent = val; },
  async on(e) {
    if (e.process) $(".proc-name").textContent = `client process ${e.process}`;
    switch (e.ev) {
      case "offline_start":
        this.link("OFFLINE", "offline");
        this.since = Date.now();
        clearInterval(this.timer);
        this.timer = setInterval(() => ($("#offTimer").textContent = `${((Date.now() - this.since) / 1000).toFixed(1)} s`), 100);
        break;
      case "offline_queued": if (!e.error) { this.q++; $("#offQueued").textContent = this.q; } break;
      case "offline_read": this.reads++; this.cached += e.cached ? 1 : 0; $("#offReads").textContent = `${this.cached} / ${this.reads}`; break;
      case "offline_end":
        clearInterval(this.timer);
        $("#offTimer").textContent = `${(e.offline_ms / 1000).toFixed(1)} s`;
        this.link("RECONNECTING", "reconnecting");
        this.stepState("catchup", "on");
        break;
      case "conflict":
        this.nconf++;
        this.stepState("catchup", "done"); this.stepState("detect", "on", `${this.nconf}`);
        if (this.nconf <= 8) {
          const li = document.createElement("li"); li.className = "warn";
          li.innerHTML = `<span class="tm">${esc(e.conflict_type)}</span><span>queued update ${esc(e.req)} crossed a cloud change to resource ${esc(e.resource || "?")}: reported, not silently applied</span>`;
          $("#offConflicts").appendChild(li);
        }
        break;
      case "reconciled": {
        this.stepState("catchup", "done", `${fmt(e.fetched)} changes, ${e.pages} pages`); await sleep(500);
        this.stepState("detect", "done", `${e.concurrent_updates} conflict(s)`); await sleep(500);
        this.stepState("replay", "done", `${e.replayed} replayed · ${e.refused_on_replay} refused · ${e.obsolete_dropped} obsolete`); await sleep(500);
        this.stepState("online", "done", "✓"); this.link("ONLINE", "online"); await sleep(400);
        this.stepState("again", "done", "✓");
        const v = $("#offVerdict");
        v.className = "verdict ok";
        v.textContent = `✓ Reconciled in ${fmt(e.delay_ms)} ms after the link came back: ${e.replayed} writes replayed under their original ids, none lost or applied twice.`;
        break;
      }
    }
  },
};
const OffPlayer = new Player((e) => Off.on(e), (e) => ({ offline_queued: 0, offline_read: 0, conflict: 120 }[e.ev] ?? 300));

// ------------------------------------------------------------------ conflict (9)
const Conf = {
  reset() {
    $("#resId").textContent = "—"; $("#resState").textContent = "—"; $("#resState").className = "res-state";
    $("#resCard").className = "resource"; $("#resUnits").innerHTML = ""; $("#leases").textContent = "—";
    $$(".client").forEach((c) => { c.className = "client"; $(".cs", c).textContent = "—"; });
    this.units = 0;
  },
  c(who, cls, text) { const el = $(`.client[data-who="${who}"]`); el.className = "client " + (cls || ""); $(".cs", el).innerHTML = text; },
  state(text, cls) { $("#resState").textContent = text; $("#resState").className = "res-state " + (cls || ""); $("#resCard").className = "resource " + (cls === "reconciling" ? "reconciling" : ""); },
  fill(cls, label) { $("#resUnits").innerHTML = Array.from({ length: this.units }, () => `<div class="unit ${cls}">${label}</div>`).join(""); },
  leases(list) {
    $("#leases").innerHTML = list.length ? list.map((l) =>
      `<div class="lease ${l.reconciling_with ? "recon" : ""}"><b>${esc(l.client)}</b> holds ${l.units} unit(s)
        ${l.speculative ? '<span class="tag spec">SPECULATIVE</span>' : ""}${l.reconciling_with ? '<span class="tag rec">RECONCILING</span>' : ""}
        <div class="mono">lease ${esc(l.id)}${l.reconciling_with ? ` ↔ ${esc(l.reconciling_with)}` : ""}</div></div>`).join("") : "no claims";
  },
  async on(e) {
    switch (e.ev) {
      case "offer":
        this.reset();
        this.units = e.units;
        $("#resId").textContent = `${e.resource} · zone ${e.zone}`;
        this.state(`${e.units} UNITS FREE`, "");
        this.fill("", "free");
        this.c("owner", "", `offers the generator<br><span class="mono">${esc(e.owner)}</span>`);
        this.c("A", "", `<span class="mono">${esc(e.a)}</span>`); this.c("B", "", `<span class="mono">${esc(e.b)}</span>`); this.c("C", "", `<span class="mono">${esc(e.c)}</span>`);
        break;
      case "cached": this.c("A", "", `has the generator in its cache at version <b>${e.version}</b>`); break;
      case "offline": this.c("A", "offline", "link <b>DOWN</b>: offline"); break;
      case "claim":
        if (e.who === "A") this.c("A", "offline", `claims ${e.units} unit <b>offline</b> → queued as a <span class="tag spec">SPECULATIVE</span> claim carrying the version it saw`);
        if (e.who === "B") { this.c("B", "granted", `claims ${e.units} unit(s) online → <b>GRANTED</b> (first committed claim)`); this.fill("b", "B"); this.state("HELD BY B", "held"); }
        if (e.who === "C") this.c("C", "refused", `claims 1 unit online → <b>REFUSED</b>: ${esc(e.reason)}. First committed claim wins; no conflict state needed`);
        break;
      case "online": this.c("A", "", "back <b>online</b>: catch up, then replay its outbox"); break;
      case "reconciled":
        this.c("A", e.reconciling ? "recon" : "", `replayed ${e.replayed} claim in ${e.delay_ms} ms → B's lease was granted after the version A saw → <b>RECONCILING</b>`);
        break;
      case "claims": {
        this.leases(e.leases);
        const pair = e.leases.some((l) => l.reconciling_with);
        if (pair) {
          this.state("RECONCILING", "reconciling"); this.fill("contested", "B ↔ A");
          this.c("B", "recon", "its lease is in <b>Reconciling</b> with A's: both visible to every client, no unit given twice");
          this.c("owner", "", "must decide which claim keeps the units");
        }
        break;
      }
      case "resolved":
        this.state("RESOLVED: B KEEPS IT", "resolved"); this.fill("b", "B");
        this.c("owner", "kept", `resolves for the earlier claim, B's, after ${(e.ms / 1000).toFixed(1)} s in Reconciling`);
        this.c("B", "kept", "<b>keeps</b> the generator"); this.c("A", "dropped", "its speculative claim is <b>dropped</b>; it sees this in its next query");
        break;
      case "done": toast("Conflict detected and resolved: the units were never given twice"); break;
    }
  },
};
// The Reconciling pair is the point of the step: hold it on screen before the owner's decision.
const ConfPlayer = new Player((e) => Conf.on(e), (e) =>
  e.ev === "claims" ? (e.leases.some((l) => l.reconciling_with) ? 4500 : 300) : e.ev === "done" ? 0 : 1100);

// ------------------------------------------------------------------ actions
const ACTIONS = {
  start: () => api("start", { rate: +$("#baseRate").value }),
  start_auto: () => api("start_auto", { rate: +$("#baseRate").value }),
  stop: () => api("stop"),
  base_load: () => api("base_load", { rate: +$("#baseRate").value }),
  burst: () => api("burst", { rate: 600, secs: 10 }),
  knob_on: () => api("knob", { node: +$("#knobNode").value, threads: +$("#knobThreads").value }),
  knob_off: () => api("knob", { node: +$("#knobNode").value, threads: 0 }),
  silence: () => api("silence", { target: $("#silTarget").value, ms: +$("#silMs").value }),
  users: () => api("users", { users: 500, processes: 2 }),
  users_stop: () => api("users_stop"),
  find: async () => { const r = await api("find", { zone: $("#qAnyZone").checked ? null : +$("#qZone").value, capability: $("#qCap").value || null }); },
  directory: () => api("directory"),
  p2p: () => { P2PPlayer.clear(); P2P.reset(); return api("p2p", { zone: 5 }); },
  offline: () => { OffPlayer.clear(); Off.reset(); return api("offline", { secs: +$("#offSecs").value }); },
  conflict: () => { ConfPlayer.clear(); Conf.reset(); return api("conflict", { zone: 4 }); },
};
$$("button[data-act]").forEach((b) => b.addEventListener("click", async () => {
  b.disabled = true;
  try { await ACTIONS[b.dataset.act](); } finally { setTimeout(() => (b.disabled = false), 800); }
}));

// ------------------------------------------------------------------ event stream
function onEvent(ev) {
  switch (ev.type) {
    case "status":
      Cloud.update(ev.nodes || []);
      document.body.classList.toggle("attached", !ev.managed);
      { const busy = new Set((ev.jobs || []).map((j) => j.tab)); $$("#tabs button").forEach((b) => b.classList.toggle("busy", busy.has(b.dataset.tab))); }
      break;
    case "log": appendLog(ev.tab, ev.line, ev.kind); break;
    case "job":
      if (ev.state === "failed") { toast(`${ev.title} failed (exit ${ev.rc}): see the command output`, true); appendLog(ev.tab, `${ev.title} failed (exit ${ev.rc})`, "err"); }
      break;
    case "find": Disc.find(ev); break;
    case "directory": Disc.dir(ev); break;
    case "ui":
      if (ev.tab === "p2p") P2PPlayer.push(ev.event);
      else if (ev.tab === "offline") OffPlayer.push(ev.event);
      else if (ev.tab === "conflict") ConfPlayer.push(ev.event);
      break;
  }
}
let replaying = true;
function connect() {
  const es = new EventSource("/api/events");
  es.onopen = () => { $("#conn").classList.add("ok"); $("#connText").textContent = "live"; setTimeout(() => (replaying = false), 800); };
  es.onerror = () => { $("#conn").classList.remove("ok"); $("#connText").textContent = "reconnecting"; };
  es.onmessage = (m) => {
    const ev = JSON.parse(m.data);
    // Events from before this page loaded only refill the logs; they do not replay animations.
    if (replaying && ev.type === "ui") return;
    onEvent(ev);
  };
}
P2P.reset(); Off.reset(); Conf.reset();
fetch("/api/info").then((r) => r.json()).then((i) => document.body.classList.toggle("attached", !i.managed)).catch(() => {});
connect();
