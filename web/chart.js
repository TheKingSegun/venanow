// chart.js: a small SVG line chart with crosshair tooltip, direct end labels,
// keyboard stepping and a table view. One y axis, 2px lines, 8px markers.

const NS = "http://www.w3.org/2000/svg";
const el = (tag, attrs = {}) => {
  const n = document.createElementNS(NS, tag);
  for (const [k, v] of Object.entries(attrs)) n.setAttribute(k, v);
  return n;
};

function niceMax(v) {
  if (v <= 0) return 1;
  const p = Math.pow(10, Math.floor(Math.log10(v)));
  for (const m of [1, 1.2, 1.5, 2, 2.5, 3, 4, 5, 6, 8, 10]) if (m * p >= v) return m * p;
  return 10 * p;
}

/**
 * opts: { labels: [..], longLabels: [..], series: [{ name, color, values, dashed }], fmt, fmtAxis, height, title }
 * Colors are CSS custom property names (e.g. "var(--s1)") so dark mode swaps them.
 */
export function lineChart(host, opts) {
  host.innerHTML = "";
  host.classList.add("chart");
  const { labels, longLabels = labels, series, fmt, fmtAxis = fmt, title = "Chart" } = opts;
  const n = labels.length;

  if (series.length > 1) {
    const lg = document.createElement("ul");
    lg.className = "legend";
    for (const s of series) {
      const li = document.createElement("li");
      const k = document.createElement("i");
      k.className = "key" + (s.dashed ? " dash" : "");
      k.style.color = s.color;
      li.append(k, document.createTextNode(s.name));
      lg.append(li);
    }
    host.append(lg);
  }

  const W = Math.max(280, host.clientWidth || 600);
  const H = opts.height || (W < 520 ? 220 : 280);
  const labelled = series.length <= 4;
  const pad = { l: 58, r: labelled ? 92 : 16, t: 12, b: 30 };
  const iw = W - pad.l - pad.r, ih = H - pad.t - pad.b;
  const max = niceMax(Math.max(0, ...series.flatMap((s) => s.values)));
  const x = (i) => pad.l + (n === 1 ? iw / 2 : (i * iw) / (n - 1));
  const y = (v) => pad.t + ih - (v / max) * ih;

  const svg = el("svg", { viewBox: `0 0 ${W} ${H}`, height: H, role: "img", tabindex: "0",
    "aria-label": `${title}. Use the left and right arrow keys to read each month.` });

  // grid and y ticks
  const ticks = 4;
  for (let i = 0; i <= ticks; i++) {
    const v = (max / ticks) * i, yy = y(v);
    svg.append(el("line", { x1: pad.l, x2: W - pad.r, y1: yy, y2: yy, style: `stroke:${i === 0 ? "var(--axis)" : "var(--grid)"}`, "stroke-width": 1 }));
    const t = el("text", { x: pad.l - 8, y: yy + 4, "text-anchor": "end", "font-size": 12, style: "fill:var(--muted)" });
    t.textContent = fmtAxis(v);
    svg.append(t);
  }
  // x labels, thinned to fit
  const every = Math.max(1, Math.ceil(n / Math.floor(iw / 56)));
  labels.forEach((lab, i) => {
    if (i % every && i !== n - 1) return;
    const t = el("text", { x: x(i), y: H - 8, "text-anchor": n === 1 ? "middle" : i === 0 ? "start" : i === n - 1 ? "end" : "middle", "font-size": 12, style: "fill:var(--muted)" });
    t.textContent = lab;
    svg.append(t);
  });

  // lines and markers
  for (const s of series) {
    const d = s.values.map((v, i) => `${i ? "L" : "M"}${x(i).toFixed(1)},${y(v).toFixed(1)}`).join("");
    svg.append(el("path", { d, fill: "none", "stroke-width": 2, "stroke-linejoin": "round", "stroke-linecap": "round",
      style: `stroke:${s.color}`, ...(s.dashed ? { "stroke-dasharray": "6 5" } : {}) }));
    if (!s.dashed) s.values.forEach((v, i) => svg.append(el("circle", { cx: x(i), cy: y(v), r: 4, "stroke-width": 2, style: `fill:${s.color};stroke:var(--surface)` })));
  }

  // direct labels at the right end, pushed apart so they never overlap
  if (labelled && n) {
    const ends = series.map((s) => ({ s, yy: y(s.values[n - 1]) })).sort((a, b) => a.yy - b.yy);
    for (let i = 1; i < ends.length; i++) if (ends[i].yy - ends[i - 1].yy < 15) ends[i].yy = ends[i - 1].yy + 15;
    for (const e of ends) {
      const t = el("text", { x: x(n - 1) + 10, y: e.yy + 4, "font-size": 12, style: "fill:var(--text-2)" });
      t.textContent = e.s.name.length > 13 ? e.s.name.slice(0, 12) + "…" : e.s.name;
      svg.append(t);
    }
  }

  // crosshair and tooltip
  const cross = el("line", { y1: pad.t, y2: pad.t + ih, style: "stroke:var(--axis)", "stroke-width": 1, visibility: "hidden" });
  svg.append(cross);
  const hit = el("rect", { x: pad.l - 12, y: 0, width: iw + 24, height: H, fill: "transparent" });
  svg.append(hit);
  host.append(svg);

  const tip = document.createElement("div");
  tip.className = "tip hidden";
  host.append(tip);

  let idx = -1;
  const show = (i) => {
    idx = Math.max(0, Math.min(n - 1, i));
    const cx = x(idx);
    cross.setAttribute("x1", cx); cross.setAttribute("x2", cx); cross.setAttribute("visibility", "visible");
    tip.replaceChildren();
    const h = document.createElement("b"); h.className = "t"; h.textContent = longLabels[idx]; tip.append(h);
    for (const s of series) {
      const row = document.createElement("div"); row.className = "row";
      const left = document.createElement("span");
      const k = document.createElement("i"); k.className = "key" + (s.dashed ? " dash" : ""); k.style.color = s.color;
      left.append(k, document.createTextNode(s.name));
      const val = document.createElement("strong"); val.textContent = fmt(s.values[idx]);
      row.append(val, left);
      row.style.flexDirection = "row-reverse";
      tip.append(row);
    }
    tip.classList.remove("hidden");
    const sr = svg.getBoundingClientRect(), hr = host.getBoundingClientRect();
    const scale = sr.width / W || 1;
    const ox = sr.left - hr.left, oy = sr.top - hr.top;
    const top = oy + pad.t * scale;
    let left = ox + cx * scale + 14;
    if (left + tip.offsetWidth > hr.width) left = ox + cx * scale - tip.offsetWidth - 14;
    tip.style.left = Math.max(0, left) + "px";
    tip.style.top = top + "px";
  };
  const hide = () => { cross.setAttribute("visibility", "hidden"); tip.classList.add("hidden"); };
  const nearest = (ev) => {
    const r = svg.getBoundingClientRect();
    const px = ((ev.clientX - r.left) / r.width) * W;
    if (n === 1) return 0;
    return Math.round(((px - pad.l) / iw) * (n - 1));
  };
  hit.addEventListener("pointermove", (ev) => show(nearest(ev)));
  hit.addEventListener("pointerdown", (ev) => show(nearest(ev)));
  svg.addEventListener("pointerleave", hide);
  svg.addEventListener("blur", hide);
  svg.addEventListener("keydown", (ev) => {
    if (ev.key === "ArrowRight") { show(idx < 0 ? 0 : idx + 1); ev.preventDefault(); }
    else if (ev.key === "ArrowLeft") { show(idx < 0 ? n - 1 : idx - 1); ev.preventDefault(); }
    else if (ev.key === "Escape") hide();
  });
}

/** The same numbers as a table, for screen readers, print and anyone who prefers figures. */
export function chartTable(host, { longLabels, series, fmt }) {
  const wrap = document.createElement("div");
  wrap.className = "table-wrap";
  const t = document.createElement("table");
  const head = t.createTHead().insertRow();
  const th0 = document.createElement("th"); th0.textContent = "Month"; head.append(th0);
  for (const s of series) { const th = document.createElement("th"); th.className = "num"; th.textContent = s.name; head.append(th); }
  const body = t.createTBody();
  longLabels.forEach((lab, i) => {
    const r = body.insertRow();
    r.insertCell().textContent = lab;
    for (const s of series) { const c = r.insertCell(); c.className = "num"; c.textContent = fmt(s.values[i]); }
  });
  wrap.append(t);
  host.replaceChildren(wrap);
}
