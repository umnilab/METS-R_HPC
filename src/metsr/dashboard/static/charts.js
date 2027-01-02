/* Line charts for the dashboard, the replay page and saved reports. No dependencies.
 *
 * const chart = MetsrCharts.line(element, {title: "Mean speed", unit: "m/s", x: "Simulation time", xUnit: "s"});
 * chart.update([{name: "Run 1", points: [[0, 12.1], [1, null], [2, 12.4]]}]);
 *
 * A null value leaves a gap. chart.cursor(x) marks a time, and onSeek receives the time that a reader clicks.
 */
const MetsrCharts = (() => {
  "use strict";
  const SVG = "http://www.w3.org/2000/svg";
  const SERIES_COLORS = 8;
  const TABLE_ROWS = 1000;
  const MARGIN = {top: 10, right: 14, bottom: 30, left: 52};

  const svg = (name, attributes, parent) => {
    const node = document.createElementNS(SVG, name);
    for (const [key, value] of Object.entries(attributes || {})) node.setAttribute(key, value);
    if (parent) parent.append(node);
    return node;
  };
  const html = (name, properties, parent) => {
    const node = Object.assign(document.createElement(name), properties || {});
    if (parent) parent.append(node);
    return node;
  };

  const format = (value, digits) => {
    if (value === null || value === undefined || !Number.isFinite(value)) return "no data";
    const size = Math.abs(value);
    const places = digits ?? (size >= 100 || Number.isInteger(value) ? 0 : size >= 1 ? 1 : 3);
    return value.toLocaleString("en-US", {minimumFractionDigits: 0, maximumFractionDigits: places});
  };

  const ticks = (low, high, count) => {
    const span = high - low || 1;
    const rough = span / Math.max(count, 1);
    const power = 10 ** Math.floor(Math.log10(rough));
    const step = [1, 2, 2.5, 5, 10].map(factor => factor * power).find(value => value >= rough);
    const values = [];
    for (let k = Math.ceil(low / step - 1e-9); k * step <= high + step * 1e-9; k++) values.push(k * step + 0);  // No "-0".
    return values;
  };

  // Keep the first, last, lowest and highest value of each pixel column.
  const thin = (points, left, right, width) => {
    if (points.length <= width * 2) return points;
    const columns = new Map();
    for (const point of points) {
      const column = Math.floor((point[0] - left) / (right - left || 1) * width);
      const kept = columns.get(column) || columns.set(column, []).get(column);
      if (point[1] === null || kept.length < 2) { kept.push(point); continue; }
      kept.last = point;
      if (!kept.low || point[1] < kept.low[1]) kept.low = point;
      if (!kept.high || point[1] > kept.high[1]) kept.high = point;
    }
    return [...columns.values()].flatMap(kept => [...new Set([...kept, kept.low, kept.high, kept.last])]
      .filter(Boolean).sort((a, b) => a[0] - b[0]));
  };

  const nearest = (points, x) => {
    let low = 0, high = points.length - 1;
    while (high - low > 1) {
      const middle = (low + high) >> 1;
      if (points[middle][0] < x) low = middle; else high = middle;
    }
    return points.length && Math.abs(points[low][0] - x) <= Math.abs(points[high][0] - x) ? points[low] : points[high];
  };

  const line = (container, options) => {
    const {title, unit = "", x = "Simulation time", xUnit = "s", digits, height = 200, zero = true, references = [],
           onSeek, empty = "No data yet"} = options;
    const figure = html("figure", {className: "chart"}, container);
    const head = html("figcaption", {}, figure);
    html("span", {className: "chart-title", textContent: unit ? `${title} (${unit})` : title}, head);
    const toggle = html("button", {type: "button", className: "chart-toggle", textContent: "Table"}, head);
    toggle.setAttribute("aria-pressed", "false");
    const legend = html("div", {className: "chart-legend"}, figure);
    const plot = html("div", {className: "chart-plot"}, figure);
    const tableBox = html("div", {className: "chart-table", hidden: true, tabIndex: 0}, figure);
    const tooltip = html("div", {className: "chart-tooltip", hidden: true}, plot);
    let series = [], canvas = null, scale = null, mark = null;

    toggle.addEventListener("click", () => {
      tableBox.hidden = !tableBox.hidden;
      plot.hidden = !tableBox.hidden;
      toggle.textContent = tableBox.hidden ? "Table" : "Chart";
      toggle.setAttribute("aria-pressed", String(!tableBox.hidden));
      if (tableBox.hidden) draw(); else drawTable();
    });

    const drawTable = () => {
      tableBox.replaceChildren();
      const times = [...new Set(series.flatMap(item => item.points.map(point => point[0])))].sort((a, b) => a - b);
      const shown = times.slice(-TABLE_ROWS);
      if (shown.length < times.length) {
        html("p", {textContent: `The last ${TABLE_ROWS} of ${times.length} rows. The CSV file has all of them.`}, tableBox);
      }
      const table = html("table", {}, tableBox);
      const header = html("tr", {}, html("thead", {}, table));
      for (const text of [xUnit ? `${x} (${xUnit})` : x, ...series.map(item => item.name)]) {
        html("th", {textContent: text, scope: "col"}, header);
      }
      const maps = series.map(item => new Map(item.points));
      const body = html("tbody", {}, table);
      for (const time of shown) {
        const row = html("tr", {}, body);
        html("td", {textContent: format(time, 3)}, row);
        for (const values of maps) html("td", {textContent: values.has(time) ? format(values.get(time), 4) : ""}, row);
      }
    };

    const draw = () => {
      if (canvas) canvas.remove();
      canvas = scale = null;
      tooltip.hidden = true;
      legend.replaceChildren();
      if (series.length > 1) {
        series.forEach((item, index) => {
          const entry = html("span", {className: "chart-key"}, legend);
          entry.style.setProperty("--key", `var(--series-${item.color ?? index + 1})`);
          entry.append(item.name);
        });
      }
      const points = series.flatMap(item => item.points).filter(point => point[1] !== null && Number.isFinite(point[1]));
      const width = Math.max(plot.clientWidth, 220);
      canvas = svg("svg", {viewBox: `0 0 ${width} ${height}`, width, height, role: "img"});
      canvas.setAttribute("aria-label", `${title}. Use the Table button for the values.`);
      plot.prepend(canvas);
      if (!points.length) {
        svg("text", {x: width / 2, y: height / 2, "text-anchor": "middle", class: "chart-note"}, canvas).textContent = empty;
        return;
      }
      const all = series.flatMap(item => item.points);
      let left = Infinity, right = -Infinity, low = zero ? 0 : Infinity, high = zero ? 0 : -Infinity;
      for (const point of all) { left = Math.min(left, point[0]); right = Math.max(right, point[0]); }
      for (const value of [...points.map(point => point[1]), ...references.map(item => item.value)]) {
        low = Math.min(low, value); high = Math.max(high, value);
      }
      if (left === right) right = left + 1;
      if (low === high) high = low + 1;
      const pad = (high - low) * 0.06;
      if (high > 0 || !zero) high += pad;
      if (low < 0 || !zero) low -= pad;
      const innerWidth = width - MARGIN.left - MARGIN.right, innerHeight = height - MARGIN.top - MARGIN.bottom;
      const px = value => MARGIN.left + (value - left) / (right - left) * innerWidth;
      const py = value => MARGIN.top + (high - value) / (high - low) * innerHeight;
      scale = {left, right, px, py, innerWidth, innerHeight, width};

      for (const value of ticks(low, high, 4)) {
        svg("line", {x1: MARGIN.left, x2: width - MARGIN.right, y1: py(value), y2: py(value),
                     class: value === 0 ? "chart-axis" : "chart-grid"}, canvas);
        svg("text", {x: MARGIN.left - 6, y: py(value) + 4, "text-anchor": "end", class: "chart-tick"}, canvas)
          .textContent = value.toLocaleString("en-US", {maximumFractionDigits: 6, notation: Math.abs(value) >= 1e5 ? "compact" : "standard"});
      }
      for (const value of ticks(left, right, Math.max(2, Math.floor(innerWidth / 90)))) {
        svg("text", {x: px(value), y: height - 14, "text-anchor": "middle", class: "chart-tick"}, canvas)
          .textContent = value.toLocaleString("en-US", {maximumFractionDigits: 6, notation: value >= 1e5 ? "compact" : "standard"});
      }
      svg("text", {x: MARGIN.left + innerWidth / 2, y: height - 1, "text-anchor": "middle", class: "chart-tick"}, canvas)
        .textContent = xUnit ? `${x} (${xUnit})` : x;

      references.forEach(item => {
        svg("line", {x1: MARGIN.left, x2: width - MARGIN.right, y1: py(item.value), y2: py(item.value), class: "chart-reference"}, canvas);
        svg("text", {x: width - MARGIN.right, y: py(item.value) - 4, "text-anchor": "end", class: "chart-tick"}, canvas)
          .textContent = `${item.name} ${format(item.value, digits)}`;
      });
      series.forEach((item, index) => {
        let path = "", pen = false;
        const drawn = thin(item.points, left, right, innerWidth);
        drawn.forEach((point, position) => {
          if (point[1] === null || !Number.isFinite(point[1])) { pen = false; return; }
          path += `${pen ? "L" : "M"}${px(point[0]).toFixed(1)} ${py(point[1]).toFixed(1)}`;
          const next = drawn[position + 1];
          if (!pen && (!next || next[1] === null)) { // One value between gaps has no line, so it gets a dot.
            svg("circle", {cx: px(point[0]), cy: py(point[1]), r: 3, class: "chart-single", style: `fill: var(--series-${item.color ?? index + 1})`}, canvas);
          }
          pen = true;
        });
        svg("path", {d: path, class: "chart-line", style: `stroke: var(--series-${item.color ?? index + 1})`}, canvas);
      });
      mark = svg("line", {y1: MARGIN.top, y2: MARGIN.top + innerHeight, class: "chart-cursor", visibility: "hidden"}, canvas);
      const crosshair = svg("line", {y1: MARGIN.top, y2: MARGIN.top + innerHeight, class: "chart-crosshair", visibility: "hidden"}, canvas);
      const dots = series.map((item, index) => svg("circle", {
        r: 4, class: "chart-dot", style: `fill: var(--series-${item.color ?? index + 1})`, visibility: "hidden"}, canvas));
      const area = svg("rect", {x: MARGIN.left, y: 0, width: innerWidth, height, fill: "transparent",
                                class: onSeek ? "chart-area chart-seek" : "chart-area"}, canvas);
      const timeAt = event => {
        const box = canvas.getBoundingClientRect();
        return left + ((event.clientX - box.left) * width / box.width - MARGIN.left) / innerWidth * (right - left);
      };
      area.addEventListener("pointermove", event => {
        const hits = series.map(item => nearest(item.points, timeAt(event)));
        const closest = hits.filter(Boolean).reduce((best, point) =>
          Math.abs(point[0] - timeAt(event)) < Math.abs(best[0] - timeAt(event)) ? point : best);
        crosshair.setAttribute("x1", px(closest[0])); crosshair.setAttribute("x2", px(closest[0]));
        crosshair.setAttribute("visibility", "visible");
        tooltip.replaceChildren();
        html("div", {className: "chart-tooltip-time", textContent: `${format(closest[0], 3)}${xUnit ? ` ${xUnit}` : ""}`}, tooltip);
        hits.forEach((point, index) => {
          const usable = point && Math.abs(point[0] - closest[0]) * innerWidth / (right - left) < 12;
          const row = html("div", {className: "chart-key"}, tooltip);
          row.style.setProperty("--key", `var(--series-${series[index].color ?? index + 1})`);
          html("strong", {textContent: usable ? format(point[1], digits) : "no data"}, row);
          if (series.length > 1) row.append(` ${series[index].name}`);
          const visible = usable && point[1] !== null && Number.isFinite(point[1]);
          dots[index].setAttribute("visibility", visible ? "visible" : "hidden");
          if (visible) { dots[index].setAttribute("cx", px(point[0])); dots[index].setAttribute("cy", py(point[1])); }
        });
        tooltip.hidden = false;
        const place = px(closest[0]) / width * plot.clientWidth;
        tooltip.style.left = place > plot.clientWidth / 2 ? "" : `${place + 12}px`;
        tooltip.style.right = place > plot.clientWidth / 2 ? `${plot.clientWidth - place + 12}px` : "";
      });
      area.addEventListener("pointerleave", () => {
        tooltip.hidden = true;
        [crosshair, ...dots].forEach(node => node.setAttribute("visibility", "hidden"));
      });
      if (onSeek) area.addEventListener("click", event => onSeek(Math.min(right, Math.max(left, timeAt(event)))));
    };

    let drawnWidth = 0;
    new ResizeObserver(() => {
      if (plot.clientWidth && plot.clientWidth !== drawnWidth) { drawnWidth = plot.clientWidth; draw(); }
    }).observe(plot);
    return {
      element: figure,
      update(next) {
        if (next.length > SERIES_COLORS) throw new Error(`A chart shows at most ${SERIES_COLORS} series`);
        series = next;
        if (tableBox.hidden) draw(); else drawTable();
      },
      cursor(time) {
        if (!scale || !mark) return;
        const inside = time !== null && time >= scale.left && time <= scale.right;
        mark.setAttribute("visibility", inside ? "visible" : "hidden");
        if (inside) { mark.setAttribute("x1", scale.px(time)); mark.setAttribute("x2", scale.px(time)); }
      },
    };
  };

  return {line, format};
})();
