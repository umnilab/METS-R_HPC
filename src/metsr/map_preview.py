"""Standalone page that overlays a map's GeoJSON roads and its SUMO edges."""

import html
import json
import math
from pathlib import Path

from .maps import _center_line, read_network

_MIN_STEP_M = 1.5


def _simplify(points):
    """Drop points closer than about a meter to the last one kept."""
    kept = [points[0]]
    scale = 111320 * math.cos(math.radians(points[0][1]))
    for point in points[1:-1]:
        if math.hypot((point[0] - kept[-1][0]) * scale, (point[1] - kept[-1][1]) * 111320) >= _MIN_STEP_M:
            kept.append(point)
    kept.append(points[-1])
    return [[round(point[0], 6), round(point[1], 6)] for point in kept]


def preview_data(item):
    """Collect the overlay and the validation report for a map."""
    report = item.validate()
    layers = {"geojson": [], "network": []}
    if item.geojson is not None and report["bounds"]:
        for feature in item.roads()["features"]:
            geometry = feature["geometry"]
            lines = geometry["coordinates"] if geometry["type"] == "MultiLineString" else [geometry["coordinates"]]
            layers["geojson"].append([feature["properties"]["id"], [_simplify(line) for line in lines]])
    if item.network is not None:
        try:
            network = read_network(item.network)
            for identifier, edge in network.edges.items():
                line = [network.to_wgs84(*point) for point in _center_line(edge)]
                if len(line) > 1:
                    layers["network"].append([identifier, [_simplify(line)]])
        except (ValueError, ImportError):
            pass  # The report already explains an unreadable network.
    return {"name": item.name, "title": item.title or item.name, "version": item.version,
            "report": report, "layers": layers, "view": item.view() if report["bounds"] else None}


def write_preview(item, path=None):
    """Write the page and return its path, or return the page when no path is given."""
    data = json.dumps(preview_data(item), separators=(",", ":")).replace("</", "<\\/")
    page = _PAGE.replace("__TITLE__", html.escape(item.title or item.name)).replace("__DATA__", data)
    if path is None:
        return page
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(page, encoding="utf-8")
    return path


_PAGE = """<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>__TITLE__ map preview</title>
<style>
:root{color-scheme:light;--surface:#fff;--page:#f9f9f9;--ink:#191919;--muted:#666;--line:#e7e7e7;--a:#257de0;--b:#f47230}
@media(prefers-color-scheme:dark){:root{color-scheme:dark;--surface:#191919;--page:#0b0b0b;--ink:#efefef;--muted:#9c9c9c;--line:#303030;--a:#338ced;--b:#e76624}}
*{box-sizing:border-box}body{margin:0;background:var(--page);color:var(--ink);font:14px/1.5 system-ui,sans-serif}
main{display:grid;grid-template-columns:minmax(0,1fr) 320px;height:100vh}
#map{position:relative;background:var(--surface);overflow:hidden}canvas{display:block;width:100%;height:100%;cursor:grab;touch-action:none}
aside{padding:16px;overflow:auto;border-left:1px solid var(--line)}h1{font-size:18px;margin:0 0 4px}h2{font-size:14px;margin:16px 0 4px}
dl{display:grid;grid-template-columns:auto auto;gap:2px 12px;margin:0}dt{color:var(--muted)}dd{margin:0;text-align:right;font-variant-numeric:tabular-nums}
ul{margin:4px 0;padding-left:18px}label{display:flex;gap:8px;align-items:center}i{width:18px;height:3px;border-radius:2px;display:inline-block}
#tip{position:absolute;left:12px;bottom:12px;background:var(--surface);border:1px solid var(--line);border-radius:6px;padding:4px 8px;font-variant-numeric:tabular-nums}
#tools{position:absolute;right:12px;top:12px;display:flex;gap:4px}button{font:inherit;color:inherit;background:var(--surface);border:1px solid var(--line);border-radius:6px;min-width:32px;height:32px;cursor:pointer}
.bad{font-weight:600}@media(max-width:760px){main{grid-template-columns:1fr;grid-template-rows:60vh auto;height:auto}aside{border-left:0;border-top:1px solid var(--line)}}
</style></head><body><main>
<div id="map"><canvas tabindex="0" role="img" aria-label="Road overlay. Use the arrow keys to pan, plus and minus to zoom."></canvas>
<div id="tools"><button data-z="1.5" aria-label="Zoom in">+</button><button data-z="0.667" aria-label="Zoom out">&minus;</button><button id="fit">Fit</button></div><div id="tip" role="status"></div></div>
<aside><h1></h1><div id="state"></div><h2>Layers</h2><div id="layers"></div><h2>Match</h2><dl id="facts"></dl><div id="notes"></div></aside>
</main><script>
const data = __DATA__, canvas = document.querySelector("canvas"), ctx = canvas.getContext("2d"), tip = document.getElementById("tip");
const report = data.report, layers = [["geojson", "GeoJSON roads", "--a", 4], ["network", "SUMO edges", "--b", 1.5]].filter(l => data.layers[l[0]].length);
const shown = Object.fromEntries(layers.map(l => [l[0], true])), bounds = report.bounds || [-1, -1, 1, 1];
const lat0 = (bounds[1] + bounds[3]) / 2, kx = 111320 * Math.cos(lat0 * Math.PI / 180), ky = 111320;
let view, drag;
const el = (tag, text, parent, cls) => { const e = document.createElement(tag); e.textContent = text; if (cls) e.className = cls; parent.append(e); return e; };
document.querySelector("h1").textContent = data.title;
el("div", (report.valid ? (report.launchable ? "Ready to run traffic" : "Display only: no SUMO network") : "Has errors") + ", version " + data.version, document.getElementById("state"), report.valid ? "" : "bad");
for (const [key, name, color] of layers) { const l = el("label", "", document.getElementById("layers")), box = document.createElement("input"); box.type = "checkbox"; box.checked = true;
  box.onchange = () => { shown[key] = box.checked; draw(); }; const swatch = document.createElement("i"); swatch.style.background = `var(${color})`; l.append(box, swatch, `${name} (${data.layers[key].length})`); }
const a = report.alignment, facts = document.getElementById("facts"), fact = (k, v) => { el("dt", k, facts); el("dd", v, facts); };
if (a) { fact("Matching IDs", a.matched); fact("Only in GeoJSON", a.only_in_geojson.length); fact("Only in SUMO", a.only_in_network.length);
  if (a.never_driven.length) fact("Drawn, never driven", a.never_driven.length);
  if (a.median_shift_m) { fact("Median shift east", a.median_shift_m[0] + " m"); fact("Median shift north", a.median_shift_m[1] + " m"); fact("Median distance", a.median_distance_m + " m"); } }
else el("div", "Nothing to compare: the map has one road source.", document.getElementById("notes"));
for (const [title, items] of [["Errors", report.errors], ["Warnings", report.warnings]]) if (items.length) { el("h2", title, document.getElementById("notes")); const ul = el("ul", "", document.getElementById("notes")); items.forEach(t => el("li", t, ul)); }
function fit() { const w = canvas.clientWidth, h = canvas.clientHeight, dx = (bounds[2] - bounds[0]) * kx || 100, dy = (bounds[3] - bounds[1]) * ky || 100;
  view = { x: (bounds[0] + bounds[2]) / 2, y: lat0, s: Math.min(w / dx, h / dy) * .92 }; draw(); }
const px = p => [(p[0] - view.x) * kx * view.s + canvas.clientWidth / 2, (view.y - p[1]) * ky * view.s + canvas.clientHeight / 2];
const geo = (x, y) => [view.x + (x - canvas.clientWidth / 2) / (kx * view.s), view.y - (y - canvas.clientHeight / 2) / (ky * view.s)];
function draw() { const r = devicePixelRatio || 1, w = canvas.clientWidth, h = canvas.clientHeight; if (canvas.width !== w * r || canvas.height !== h * r) { canvas.width = w * r; canvas.height = h * r; }
  ctx.setTransform(r, 0, 0, r, 0, 0); ctx.clearRect(0, 0, w, h); ctx.lineCap = ctx.lineJoin = "round"; const css = getComputedStyle(document.documentElement);
  for (const [key, , color, width] of layers) { if (!shown[key]) continue; ctx.strokeStyle = css.getPropertyValue(color); ctx.lineWidth = width; ctx.beginPath();
    for (const [, lines] of data.layers[key]) for (const line of lines) line.forEach((p, i) => { const q = px(p); i ? ctx.lineTo(...q) : ctx.moveTo(...q); }); ctx.stroke(); } }
function zoom(f, x = canvas.clientWidth / 2, y = canvas.clientHeight / 2) { const p = geo(x, y); view.s = Math.min(1e3, Math.max(1e-5, view.s * f)); const q = geo(x, y); view.x += p[0] - q[0]; view.y += p[1] - q[1]; draw(); }
function near(x, y) { let best = [12, ""]; for (const [key, name] of layers) { if (!shown[key]) continue; for (const [id, lines] of data.layers[key]) for (const line of lines) for (let i = 1; i < line.length; i++) {
  const p = px(line[i - 1]), q = px(line[i]), dx = q[0] - p[0], dy = q[1] - p[1], t = Math.max(0, Math.min(1, ((x - p[0]) * dx + (y - p[1]) * dy) / (dx * dx + dy * dy || 1))), d = Math.hypot(p[0] + t * dx - x, p[1] + t * dy - y);
  if (d < best[0]) best = [d, `${name} ${id}`]; } } return best[1]; }
canvas.onpointerdown = e => { drag = [e.offsetX, e.offsetY]; canvas.setPointerCapture(e.pointerId); };
canvas.onpointermove = e => { if (drag) { view.x -= (e.offsetX - drag[0]) / (kx * view.s); view.y += (e.offsetY - drag[1]) / (ky * view.s); drag = [e.offsetX, e.offsetY]; draw(); }
  const g = geo(e.offsetX, e.offsetY); tip.textContent = `${g[0].toFixed(6)}, ${g[1].toFixed(6)}  ${drag ? "" : near(e.offsetX, e.offsetY)}`; };
canvas.onpointerup = () => { drag = null; }; canvas.addEventListener("wheel", e => { e.preventDefault(); zoom(e.deltaY < 0 ? 1.2 : 1 / 1.2, e.offsetX, e.offsetY); }, { passive: false });
canvas.onkeydown = e => { const step = 40 / view.s; if (e.key === "ArrowLeft") view.x -= step / kx; else if (e.key === "ArrowRight") view.x += step / kx; else if (e.key === "ArrowUp") view.y += step / ky; else if (e.key === "ArrowDown") view.y -= step / ky;
  else if (e.key === "+" || e.key === "=") return zoom(1.3); else if (e.key === "-") return zoom(1 / 1.3); else return; e.preventDefault(); draw(); };
document.querySelectorAll("[data-z]").forEach(b => { b.onclick = () => zoom(+b.dataset.z); }); document.getElementById("fit").onclick = fit; new ResizeObserver(() => view ? draw() : fit()).observe(canvas); fit();
</script></body></html>
"""
