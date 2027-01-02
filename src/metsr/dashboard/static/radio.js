/* The radio panel: counters, a map of the latest exchange, messages per vehicle and manual sending. */
"use strict";

const RADIO = {
  states: {received: ["Received", ""], pending: ["On the way", "2 5"], dropped: ["Lost", "8 5"]},
  vehicle: "",  // Whose messages the table shows.
  drawn: null,
};
const vehicleName = address => address.replace(":", " ");
const SVG = "http://www.w3.org/2000/svg";
const shape = (tag, attributes, text) => {
  const node = document.createElementNS(SVG, tag);
  for (const [name, value] of Object.entries(attributes)) node.setAttribute(name, value);
  if (text) node.textContent = text;
  return node;
};

function drawRadio(changed) {
  const run = page.run, radio = run.radio;
  if (!radio) return;
  const node = panel("radio", "Vehicle radio", buildRadio);
  if (!node.open || !radio.packets) return;
  const facts = [
    ["Backend", `${radio.title}${radio.modeled ? ", delivery from a formula" : ", simulated packets"}`],
    ["Exchange", `every ${number(radio.interval_s, 3)} s, ${plural(radio.exchanges, "exchange")} so far`],
    [radio.modeled ? "Transmissions (modeled)" : "Transmissions", number(radio.modeled_transmissions ?? radio.physical_transmissions)],
    ["Requested deliveries", number(radio.requested_deliveries)],
    ["Received, lost, on the way", `${number(radio.received)}, ${number(radio.dropped)}, ${number(radio.pending)}`],
    ["Delivery rate", radio.delivery_rate === null ? "not known yet" : `${number(radio.delivery_rate * 100, 2)} % of ${number(radio.received + radio.dropped)}`],
    ["Delay, median and 95 %", radio.latency_count ? `${number(radio.latency_p50_ms, 2)} ms, ${number(radio.latency_p95_ms, 2)} ms (last ${number(radio.latency_count)} packets)` : "not known yet"],
  ];
  if (radio.duplicates || radio.late || radio.unmatched) facts.push(["Duplicate, late, unknown", `${number(radio.duplicates)}, ${number(radio.late)}, ${number(radio.unmatched)}`]);
  for (const [reason, count] of Object.entries(radio.drop_reasons)) facts.push([`Lost: ${reason.replaceAll("_", " ")}`, number(count)]);
  node.querySelector(".radio-facts").replaceChildren(...facts.flatMap(([name, value]) => [make("dt", {textContent: name}), make("dd", {textContent: value})]));
  show(node.querySelector(".radio-error"), radio.error ? `The radio stopped: ${radio.error}` : "");
  if (!changed || changed.includes("radio")) {
    const rows = (store.feeds.radio || []).filter(row => row.epoch === run.epoch);
    charts.delivery_rate.update([{name: "Received", points: rows.map(row => [row.time_s, row.delivery_rate === null ? null : row.delivery_rate * 100])}]);
    charts.latency.update([["Median", "latency_p50_ms"], ["95th percentile", "latency_p95_ms"]].map(([name, key]) =>
      ({name, points: rows.map(row => [row.time_s, row[key]])})));
  }
  drawRadioMap(node.querySelector(".radio-map"), radio);
  updateRadioForm(node, radio, run);
  drawMessages(node, radio);
}

function buildRadio(body) {
  const select = (name, label) => make("label", {textContent: `${label} `}, make("select", {name}));
  const send = make("form", {className: "radio-send"}, select("sender", "From"), select("receiver", "To"),
    make("label", {textContent: "Text "}, make("input", {name: "text", maxLength: 200, placeholder: "optional"})),
    make("button", {type: "submit", textContent: "Send once"}), make("span", {role: "status"}));
  send.addEventListener("submit", event => { event.preventDefault(); sendMessage(send); });
  const traffic = make("label", {className: "radio-traffic", textContent: "Automatic messages "}, make("select", {name: "traffic",
    onchange: event => radioCommand({action: "traffic", value: event.target.value}, send.querySelector("[role=status]"))},
    ...[["broadcast", "Everybody broadcasts"], ["all-pairs", "Everybody to each neighbor"], ["ego-neighbors", "Ego vehicle and neighbors"],
      ["stations", "Everybody to the roadside"], ["none", "None"]]
      .map(([value, textContent]) => make("option", {value, textContent}))));
  const map = make("div", {className: "radio-map"});
  const legend = make("div", {className: "chart-legend"}, ...Object.values(RADIO.states).map(([label, dash]) => {
    const key = shape("svg", {width: 26, height: 8, "aria-hidden": "true"});
    key.append(shape("line", {x1: 1, x2: 25, y1: 4, y2: 4, class: `link link-${label === "Lost" ? "dropped" : label === "Received" ? "received" : "pending"}`, "stroke-dasharray": dash}));
    return make("span", null, key, ` ${label}`);
  }));
  body.append(make("p", {className: "message bad radio-error", role: "alert", hidden: true}), make("dl", {className: "facts radio-facts"}),
    make("h3", {textContent: "Latest exchange"}), map, legend);
  chartGrid(body, {delivery_rate: {title: "Delivery rate between updates", unit: "%"}, latency: {title: "Delay", unit: "ms"}});
  body.append(make("div", {className: "radio-controls"}, traffic, send),
    make("div", {className: "head"}, make("h3", {textContent: "Messages"}), make("label", {className: "radio-vehicle", textContent: "of "},
      make("select", {name: "vehicle", onchange: event => { RADIO.vehicle = event.target.value; RADIO.drawn = null; if (page.run) drawRadio([]); }}))),
    make("div", {className: "radio-messages"}),
    make("div", {className: "actions"}, make("a", {className: "button radio-trace", textContent: "Every packet as JSONL", download: ""})));
  Object.assign(RADIO, {vehicle: "", drawn: null});
}

function updateRadioForm(node, radio, run) {
  const names = radio.vehicles.map(vehicle => vehicle.address), options = names.map(name => [name, vehicleName(name)]);
  const refill = (select, items) => {
    const key = JSON.stringify(items);
    if (select.dataset.items === key || document.activeElement === select) return;
    select.dataset.items = key;
    setOptions(select, items);
  };
  const form = node.querySelector(".radio-send");
  refill(form.elements.sender, options.filter(([name]) => !name.startsWith("station:")));
  refill(form.elements.receiver, [["", "Everybody in range"], ...options]);
  refill(node.querySelector("[name=vehicle]"), [["", "all vehicles"], ...options]);
  const allowed = run.interactive && !FINISHED.includes(run.state) && radio.state === "running";
  node.querySelector(".radio-controls").hidden = !allowed;
  const traffic = node.querySelector("[name=traffic]");
  traffic.querySelector("[value=ego-neighbors]").disabled = !radio.ego;
  traffic.querySelector("[value=stations]").disabled = !(radio.stations || []).length;
  if (document.activeElement !== traffic) traffic.value = radio.traffic;
  const last = radio.commands[radio.commands.length - 1];
  const status = form.querySelector("[role=status]");
  if (last && !form.dataset.busy) status.textContent = last.message;
  const trace = node.querySelector(".radio-trace");
  trace.hidden = !run.recording && !run.run_dir;
  trace.href = `/runs/${encodeURIComponent(run.run_id)}/radio/trace.jsonl`;
}

async function radioCommand(fields, status) {
  const run = page.run;
  status.textContent = "Sending";
  try {
    const reply = await api(`/api/runs/${run.key}/messages`, {run_id: run.run_id, epoch: run.epoch, command_id: `${CLIENT}-${Date.now()}`, ...fields});
    status.textContent = reply.message || "Applied";
  } catch (error) {
    status.textContent = error.message;
  }
  wake();
}

async function sendMessage(form) {
  const button = form.querySelector("button"), text = form.elements.text.value.trim();
  form.dataset.busy = "1";
  button.disabled = true;
  await radioCommand({action: "send", sender: form.elements.sender.value, receiver: form.elements.receiver.value || null,
                      payload: text ? {text} : null}, form.querySelector("[role=status]"));
  button.disabled = false;
  delete form.dataset.busy;
}

function drawRadioMap(holder, radio) {
  // The newest packets are usually still on the way, so show the last exchange with a full result.
  const open = new Set(radio.packets.filter(packet => packet.status === "pending").map(packet => packet.sent_s));
  const times = radio.packets.map(packet => packet.sent_s), ended = times.filter(time => !open.has(time));
  const latest = Math.max(...(ended.length ? ended : times), -Infinity);
  const links = radio.packets.filter(packet => packet.sent_s === latest), places = Object.fromEntries(radio.vehicles.map(item => [item.address, item]));
  const width = Math.max(280, holder.clientWidth || 280), height = 240, margin = 34;
  const xs = radio.vehicles.map(item => item.x), ys = radio.vehicles.map(item => item.y);
  if (!xs.length) {
    holder.replaceChildren(make("p", {className: "hint", textContent: "No vehicle takes part yet."}));
    return;
  }
  const middle = [(Math.min(...xs) + Math.max(...xs)) / 2, (Math.min(...ys) + Math.max(...ys)) / 2];
  const scale = Math.min((width - 2 * margin) / Math.max(60, Math.max(...xs) - Math.min(...xs)), (height - 2 * margin) / Math.max(60, Math.max(...ys) - Math.min(...ys)));
  const at = place => [width / 2 + (place.x - middle[0]) * scale, height / 2 - (place.y - middle[1]) * scale];
  const count = state => links.filter(link => link.status === state).length;
  const svg = shape("svg", {viewBox: `0 0 ${width} ${height}`, width, height, role: "img",
    "aria-label": `${radio.vehicles.length} vehicles. Latest exchange: ${count("received")} received, ${count("pending")} on the way, ${count("dropped")} lost.`});
  for (const link of links) {
    if (!places[link.sender] || !places[link.receiver]) continue;
    const [x1, y1] = at(places[link.sender]), [x2, y2] = at(places[link.receiver]);
    svg.append(shape("line", {x1, y1, x2, y2, class: `link link-${link.status}`, "stroke-dasharray": RADIO.states[link.status][1]}));
  }
  const labels = [];
  for (const item of radio.vehicles) {
    const [x, y] = at(item), station = item.address.startsWith("station:");
    const mark = station ? shape("rect", {x: x - 5, y: y - 5, width: 10, height: 10, class: "radio-node"}) : shape("circle", {cx: x, cy: y, r: 5, class: "radio-node"});
    mark.append(shape("title", {}, vehicleName(item.address)));
    svg.append(mark);
    const right = x > width - 90;
    if (!labels.some(([a, b]) => Math.abs(a - x) < 70 && Math.abs(b - y) < 14)) {  // The others keep their tooltip.
      labels.push([x, y]);
      svg.append(shape("text", {x: right ? x - 9 : x + 9, y: y + 4, class: "chart-tick", "text-anchor": right ? "end" : "start"}, item.address.split(":")[1]));
    }
  }
  const meters = [10, 20, 50, 100, 200, 500, 1000, 2000, 5000].filter(value => value * scale <= width / 3).pop() || 10;
  svg.append(shape("line", {x1: 10, x2: 10 + meters * scale, y1: height - 8, y2: height - 8, class: "chart-axis"}),
             shape("text", {x: 10, y: height - 13, class: "chart-tick"}, `${meters} m`));
  holder.replaceChildren(svg);
}

function drawMessages(node, radio) {
  const holder = node.querySelector(".radio-messages");
  const rows = radio.packets.filter(packet => !RADIO.vehicle || packet.sender === RADIO.vehicle || packet.receiver === RADIO.vehicle).slice(-40).reverse();
  const key = JSON.stringify(rows.map(packet => [packet.id, packet.status]));
  if (key === RADIO.drawn || holder.contains(document.activeElement)) return;
  RADIO.drawn = key;
  holder.replaceChildren(table([
    {label: "Sent", number: true, value: packet => `${number(packet.sent_s, 2)} s`},
    {label: "From", value: packet => vehicleName(packet.sender)}, {label: "To", value: packet => vehicleName(packet.receiver)},
    {label: "Status", value: packet => packet.status === "dropped" ? `Lost: ${(packet.reason || "").replaceAll("_", " ")}` : RADIO.states[packet.status][0]},
    {label: "Delay", number: true, value: packet => packet.latency_ms === null || packet.status !== "received" ? "" : `${number(packet.latency_ms, 2)} ms`},
    {label: "Content", value: packet => {
      const own = packet.payload.application;
      return make("details", null, make("summary", {textContent: own?.text || (packet.manual ? "Manual message" : "Safety message")}),
        make("pre", {textContent: JSON.stringify(packet.received || packet.payload, null, 1)}));
    }},
  ], rows, "No messages yet."));
}
