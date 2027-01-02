/* The dashboard page. It polls the server, which holds all state. Closing or reloading the page changes nothing. */
"use strict";

const TOKEN = document.querySelector('meta[name="metsr-token"]').content;
const CLIENT = Math.random().toString(36).slice(2);
const PAGE_GAP_MS = 200;
const FINISHED = ["completed", "stopped", "failed", "recorded", "interrupted"];

const $ = selector => document.querySelector(selector);
const make = (tag, properties, ...children) => {
  const node = Object.assign(document.createElement(tag), properties || {});
  node.append(...children.filter(child => child !== null && child !== undefined));
  return node;
};
const number = (value, digits) => MetsrCharts.format(value, digits);
const sleep = milliseconds => new Promise(resolve => setTimeout(resolve, milliseconds));
const plural = (count, word) => `${number(count)} ${word}${count === 1 ? "" : "s"}`;

async function api(path, body, signal) {
  const options = {signal, headers: {"X-METSR-Token": TOKEN}};
  if (body !== undefined) Object.assign(options, {method: "POST", body: body instanceof Blob ? body : JSON.stringify(body)});
  const reply = await fetch(path, options);
  const value = await reply.json().catch(() => ({error: `The dashboard answered with status ${reply.status}`}));
  if (!reply.ok) throw new Error(value.error);
  return value;
}

function show(node, text) {
  node.textContent = text || "";
  node.hidden = !text;
}

function table(columns, rows, empty) {
  if (!rows.length) return make("p", {className: "hint", textContent: empty});
  const head = make("tr", null, ...columns.map(column =>
    make("th", {scope: "col", className: column.number ? "number" : "", textContent: column.label})));
  const body = rows.map(row => make("tr", null, ...columns.map(column => {
    const value = column.value(row);
    const cell = make("td", {className: column.number ? "number" : ""});
    cell.dataset.label = column.label;
    cell.append(value instanceof Node ? value : String(value ?? ""));
    return cell;
  })));
  return make("div", {className: "wide"}, make("table", null, make("thead", null, head), make("tbody", null, ...body)));
}

// Views
// -----

let catalog = null;
const page = {view: "runs", key: null, seen: -1, runs: [], run: null};

function route() {
  const [name, query] = (location.hash.slice(1) || "runs").split("?");
  const parameters = new URLSearchParams(query);
  page.view = document.getElementById(`view-${name}`) ? name : "runs";
  const key = page.view === "run" ? parameters.get("key") : null;
  if (key !== page.key) openRun(key);
  for (const section of document.querySelectorAll("main > section")) section.hidden = section.id !== `view-${page.view}`;
  const section = ["run", "compare"].includes(page.view) ? "runs" : page.view;
  for (const link of document.querySelectorAll("nav a")) {
    if (link.hash === `#${section}`) link.setAttribute("aria-current", "page"); else link.removeAttribute("aria-current");
  }
  if (page.view === "runs") loadRecorded();
  if (page.view === "maps") loadMaps();
  if (page.view === "compare") loadComparison(parameters.getAll("run"));
  wake();
}

// Runs
// ----

function stateLabel(state) {
  const words = {running: "Running", paused: "Paused", starting: "Starting", stopping: "Stopping", completed: "Completed", stopped: "Stopped",
                 failed: "Failed", recorded: "Replay", interrupted: "Interrupted"};
  const style = {running: "good", completed: "good", paused: "warning", stopped: "warning", interrupted: "warning", failed: "bad"};
  const symbol = {running: "▶", completed: "✓", paused: "❚❚", stopped: "■", failed: "✕", interrupted: "■", starting: "…", stopping: "…"};
  return {text: `${symbol[state] || ""} ${words[state] || state}`.trim(), style: style[state] || ""};
}

function simulatedTime(run) {
  if (run.time_s == null) return "";
  const elapsed = `${number(run.time_s, 1)} s`;
  if (!run.horizon_s) return elapsed;
  return make("div", {className: "elapsed"}, `${elapsed} of ${number(run.horizon_s)} s`,
    make("progress", {max: run.horizon_s, value: run.time_s, ariaLabel: "Simulation progress"}));
}

function drawRuns() {
  const holder = $("#open-runs");
  const focused = document.activeElement;
  // Keep the focused control in the tab order, unless its run was closed.
  if (holder.contains(focused) && page.runs.some(run => run.key === focused.closest("tr")?.dataset.key)) return;
  $("#open-count").textContent = number(page.runs.length);
  $("#open-empty").hidden = page.runs.length > 0;
  if (!page.runs.length) {
    holder.replaceChildren();
    return;
  }
  holder.replaceChildren(table([
    {label: "Run", value: run => make("a", {href: `#run?key=${run.key}`, textContent: run.title})},
    {label: "State", value: run => {
      const label = stateLabel(run.state);
      return make("span", {className: `status status-${label.style}`, textContent: label.text});
    }},
    {label: "Kind", value: run => run.kind === "training" ? "Training" : run.kind === "replay" ? "Replay"
      : run.task ? `${run.task}, ${run.policy || "random"}` : run.driver === "script" ? "Python script" : run.driver === "attached" ? "Attached" : "Simulation"},
    {label: "Seed", number: true, value: run => run.seed ?? ""},
    {label: "Simulated time", number: true, value: simulatedTime},
    {label: "", value: run => FINISHED.includes(run.state) ? make("button", {
      type: "button", textContent: "Close", ariaLabel: `Close ${run.title}`,
      onclick: () => api(`/api/runs/${run.key}/remove`, {}).catch(error => alert(error.message))}) : ""},
  ], page.runs));
  holder.querySelectorAll("tbody tr").forEach((row, index) => { row.dataset.key = page.runs[index].key; });
}

async function loadRecorded() {
  const holder = $("#recorded-runs");
  const search = $("#search-runs");
  holder.hidden = false;
  search.oninput = null;
  $("#compare-selected").disabled = true;
  $("#selected-count").textContent = $("#recorded-count").textContent = "";
  $("#no-results").hidden = $("#recorded-empty").hidden = search.parentElement.hidden = true;
  let reply;
  try { reply = await api("/api/runs"); } catch (error) {
    holder.replaceChildren(make("p", {className: "empty bad", textContent: error.message}));
    return;
  }
  $("#recorded-title").title = reply.folder;
  $("#recorded-count").textContent = number(reply.runs.length);
  if (!reply.runs.length) {
    holder.replaceChildren();
    $("#recorded-empty").hidden = false;
    return;
  }
  const chosen = new Set();
  const update = () => {
    $("#compare-selected").disabled = chosen.size < 2 || chosen.size > 8;
    $("#selected-count").textContent = chosen.size ? `(${chosen.size}/8)` : "";
  };
  $("#compare-selected").onclick = () => {
    location.hash = `compare?${[...chosen].map(id => `run=${encodeURIComponent(id)}`).join("&")}`;
  };
  update();
  const link = (run, format) => make("a", {
    href: `/api/report?format=${format}&run=${encodeURIComponent(run.run_id)}`, textContent: format.toUpperCase(),
    ariaLabel: `Download ${run.run_id} as ${format.toUpperCase()}`});
  holder.replaceChildren(table([
    {label: "Compare", value: run => make("input", {type: "checkbox", ariaLabel: `Select ${run.run_id}`, onchange: event => {
      if (event.target.checked) chosen.add(run.run_id); else chosen.delete(run.run_id);
      update();
    }})},
    {label: "Run", value: run => make("a", {href: "#", textContent: run.run_id, onclick: event => {
      event.preventDefault();
      api("/api/replays", {run: run.run_id}).then(opened => { location.hash = `run?key=${opened.key}`; })
        .catch(error => alert(error.message));
    }})},
    {label: "Scenario", value: run => run.scenario}, {label: "Seed", number: true, value: run => run.seed},
    {label: "Saved status", value: run => make("span", {className: `status status-${stateLabel(run.status).style}`, textContent: run.status})},
    {label: "Started", value: run => run.created_at ? new Date(run.created_at).toLocaleString() : ""},
    {label: "Download", value: run => make("span", {className: "actions"}, link(run, "html"), link(run, "csv"), link(run, "zip"))},
  ], reply.runs));
  // Filter in place so selections on other rows survive a search.
  const rows = holder.querySelectorAll("tbody tr");
  const terms = reply.runs.map(run => [run.run_id, run.scenario, run.seed, run.status].join(" ").toLowerCase());
  search.parentElement.hidden = false;
  search.oninput = () => {
    const query = search.value.trim().toLowerCase();
    let matches = 0;
    rows.forEach((row, index) => {
      row.hidden = !terms[index].includes(query);
      if (!row.hidden) matches++;
    });
    holder.hidden = !matches;
    $("#no-results").hidden = Boolean(matches);
    $("#recorded-count").textContent = query ? `${number(matches)} of ${number(rows.length)}` : number(rows.length);
  };
  search.oninput();
}

// New experiment
// --------------

const form = $("#experiment");
const field = name => form.elements[name];
let configuration = null;  // A loaded configuration file replaces the scenario.
let kept = {};  // Radio and telemetry options of a loaded file that the form does not show.

const scenario = () => catalog.scenarios.find(item => item.name === field("config").value);
const setOptions = (select, options) => {
  const before = select.value;
  select.replaceChildren(...options.map(([value, text, disabled]) => make("option", {value, textContent: text, disabled: Boolean(disabled)})));
  if (options.some(([value, , disabled]) => value === before && !disabled)) select.value = before;
};

function fillForm() {
  const ready = catalog.scenarios.filter(item => item.available), rest = catalog.scenarios.filter(item => !item.available);
  const maps = catalog.maps.filter(item => item.network && !item.bundled);
  const group = (label, items) => {
    const node = make("optgroup", {label});
    node.append(...items);
    return node;
  };
  const before = field("config").value;
  field("config").replaceChildren(...[
    group("Ready", ready.map(item => make("option", {value: item.name, textContent: item.name}))),
    maps.length ? group("Imported maps", maps.map(item => make("option", {value: item.name, textContent: item.title}))) : null,
    rest.length ? group("Needs data", rest.map(item => make("option", {value: item.name, textContent: item.name, disabled: true}))) : null,
  ].filter(Boolean));
  if (before) field("config").value = before;
  $("#output-dir").textContent = catalog.output_dir;
  setOptions(field("backend"), [["docker", "Docker"], ["java", "Local Java"], ["apptainer", "Apptainer"]]
    .map(([value, text]) => [value, catalog.backends[value] ? text : `${text} (not found)`, !catalog.backends[value]]));
  const kafka = catalog.features.kafka, docker = kafka && catalog.backends.docker;
  setOptions(field("telemetry_broker"), [["", "Off"], ["docker", docker ? "Start one for this run" : "Start one for this run (needs Docker)", !docker],
                                         ["servers", "Use one that is already running", !kafka]]);
  scenarioChanged();
  telemetryChanged();
}

function scenarioChanged() {
  const chosen = scenario();
  const features = chosen ? chosen.features : ["private_trips"];
  $("#scenario-text").textContent = configuration ? `Using ${configuration.name}.`
    : chosen ? chosen.description : "Imported map with its SUMO network";
  const defaults = chosen?.defaults || {};
  for (const name of ["sim_step_size", "num_etaxi", "num_ebus", "rh_demand_factor", "n_threads"]) {
    field(name).placeholder = defaults[name] ?? "";
  }
  for (const label of document.querySelectorAll("#demand [data-needs]")) {
    label.hidden = !features.includes(label.dataset.needs) || (label.dataset.needs === "ride_hailing" && features.includes("buses"));
  }
  $("#demand-text").textContent = features.includes("buses") ? "This scenario brings its own demand and fleet. Empty fields keep it."
    : "Random demand, repeatable by seed. Empty fields mean none.";
  const tasks = catalog.tasks.filter(task => chosen && task.scenarios.includes(chosen.name));
  setOptions(field("task"), [["", "None: the simulator decides"], ...tasks.map(task =>
    [task.id, task.missing_extras.length ? `${task.id} (needs metsr[${task.missing_extras.join(",")}])` : task.id, task.missing_extras.length > 0])]);
  taskChanged();
}

function taskChanged() {
  const task = catalog.tasks.find(item => item.id === field("task").value);
  $("#task-text").textContent = task ? task.description : "Signals, taxis and charging follow the simulator's own rules.";
  const fitting = task ? catalog.policies.filter(item => !item.tasks || item.tasks.includes(task.id)) : [];
  setOptions(field("policy"), task ? fitting.map(item => [item.name, item.name]) : [["", "None"]]);
  field("policy").disabled = !task;
  radioChanged();
  // A task brings its own demand and fleet.
  for (const name of ["trips_per_hour", "vehicles", "requests_per_hour", "taxis"]) field(name).disabled = Boolean(task);
  policyChanged();
}

function policyChanged() {
  $("#policy-text").textContent = catalog.policies.find(item => item.name === field("policy").value)?.description || "";
}

function radioChanged() {
  const task = catalog.tasks.find(entry => entry.id === field("task").value), own = Boolean(task?.controls.includes("v2x"));
  const radios = Array.isArray(catalog.radio) ? catalog.radio : [], external = field("v2x_external").checked;
  setOptions(field("v2x_backend"), [["", own ? "The task's own choice" : "Off"], ...radios.filter(entry => entry.bridge || !external)
    .map(entry => [entry.name, entry.ready || external ? entry.title : `${entry.title} (not ready)`, !entry.ready && !external])]);
  const item = radios.find(entry => entry.name === field("v2x_backend").value), missing = radios.filter(entry => !entry.ready);
  $("#radio-options").hidden = !item;
  $("#radio-bridge").hidden = !external;
  for (const label of document.querySelectorAll("[data-radio=free]")) label.hidden = own;  // The task decides these.
  $("#radio-text").textContent = catalog.radio?.error || (item
    ? `${item.description}${external ? " The bridge keeps running after this run." : item.bridge ? " Every run starts its own bridge and stops it at the end." : ""}`
    : external ? "Choose the backend that your bridge runs." : missing.length ? `Not ready here: ${missing.map(entry => entry.name).join(", ")}. ${missing[0].missing}` : "");
}

function telemetryChanged() {
  const broker = field("telemetry_broker").value;
  $("#telemetry-options").hidden = !broker;
  $("#telemetry-servers").hidden = broker !== "servers";
  $("#telemetry-text").textContent = !catalog.features.kafka ? 'Needs the kafka extra: python -m pip install "metsr[kafka]"'
    : broker === "docker" ? "The first start downloads the broker image. The broker is removed with the run."
    : broker ? "The broker keeps running. One run at a time can use it." : "Independent of the radio. The simulator publishes what vehicles report.";
}

function readForm() {
  const value = name => {
    const input = field(name);
    if (input.disabled || input.closest("[hidden]")) return undefined;
    if (!input.checkValidity()) throw new Error(`${input.closest("label").firstChild.textContent.trim()}: ${input.validationMessage}`);
    if (input.value.trim() === "") return undefined;
    return input.type === "number" ? Number(input.value) : input.value.trim();
  };
  const settings = {}, traffic = {};
  for (const name of ["sim_step_size", "num_etaxi", "num_ebus", "rh_demand_factor", "docker_cpus", "docker_memory", "n_threads"]) {
    if (value(name) !== undefined) settings[name] = value(name);
  }
  for (const name of ["trips_per_hour", "vehicles", "requests_per_hour", "taxis"]) if (value(name)) traffic[name] = value(name);
  if (Object.keys(traffic).length) settings.traffic = traffic;
  if (field("other").value.trim()) {
    let other;
    try { other = JSON.parse(field("other").value); } catch (error) { throw new Error(`Other settings: ${error.message}`); }
    if (typeof other !== "object" || other === null || Array.isArray(other)) throw new Error("Other settings have to be a JSON object");
    Object.assign(settings, other);
  }
  const request = {config: configuration ? configuration.value : value("config"), settings, seed: value("seed"), horizon_s: value("horizon_s"),
                   record_s: value("record_s") ?? null, task: value("task"), policy: value("policy"), backend: value("backend")};
  const radio = value("v2x_backend");
  if (radio) {
    request.v2x = {...kept.v2x, backend: radio};
    for (const name of ["interval_s", "radius_m", "max_vehicles", "max_pairs", "host", "port"]) {
      if (value(`v2x_${name}`) !== undefined) request.v2x[name] = value(`v2x_${name}`);
    }
    if (value("v2x_penetration") < 100) request.v2x.penetration = value("v2x_penetration") / 100;
  } else if (field("v2x_external").checked) {
    throw new Error("Vehicle radio: choose the backend that your bridge runs.");
  }
  const broker = value("telemetry_broker");
  if (broker) {
    request.telemetry = {...kept.telemetry, ...(broker === "docker" ? {service: "docker"} : {servers: value("telemetry_servers")}),
                         on_failure: value("telemetry_on_failure")};
    if (value("telemetry_sensor")) request.telemetry.sensor = value("telemetry_sensor");
  }
  return request;
}

/* Show what an exported file says. Fields then hold everything that they can hold. */
function fillFromFile(name, value) {
  const {experiment = {}, ...settings} = value;
  const {config, settings: changes = {}, v2x, telemetry, ...fields} = experiment;
  const known = [...field("config").options].some(option => option.value === config && !option.disabled);
  if (experiment.task && known) {  // A task needs its scenario, and the file lists the changes to it.
    configuration = null;
    field("config").value = config;
    field("other").value = Object.keys(changes).length ? JSON.stringify(changes, null, 1) : "";
  } else {
    configuration = {name, value: experiment.task ? {experiment: {task: experiment.task, policy: experiment.policy, config, settings: changes}} : settings};
  }
  for (const key of ["seed", "horizon_s", "record_s"]) if (fields[key] !== undefined) field(key).value = fields[key] ?? "";
  scenarioChanged();
  field("task").value = fields.task || "";
  field("v2x_external").checked = Boolean(v2x?.port);
  taskChanged();
  if (fields.policy) field("policy").value = fields.policy;
  policyChanged();
  const {backend = "", penetration = 1, ...radio} = v2x || {}, {service, servers, sensor = "", on_failure = "continue", ...rest} = telemetry || {};
  field("v2x_backend").value = backend;
  field("v2x_penetration").value = penetration * 100;
  kept = {v2x: {}, telemetry: rest};
  for (const [key, setting] of Object.entries(radio)) if (field(`v2x_${key}`)) field(`v2x_${key}`).value = setting; else kept.v2x[key] = setting;
  field("telemetry_broker").value = !telemetry ? "" : service || "servers";
  field("telemetry_servers").value = [servers || "localhost:29092"].flat().join(",");
  field("telemetry_sensor").value = sensor;
  field("telemetry_on_failure").value = on_failure;
  radioChanged();
  telemetryChanged();
}

async function withForm(node, errorNode, work) {
  const buttons = [...node.querySelectorAll("button")];
  show(errorNode, "");
  buttons.forEach(button => { button.disabled = true; });
  try { await work(); } catch (error) {
    show(errorNode, error.message);
    errorNode.scrollIntoView({block: "center"});
  } finally {
    buttons.forEach(button => { button.disabled = false; });
  }
}

form.addEventListener("submit", event => {
  event.preventDefault();
  withForm(form, $("#form-error"), async () => {
    const run = await api("/api/experiments", readForm());
    location.hash = `run?key=${run.key}`;
  });
});
field("config").addEventListener("change", scenarioChanged);
field("task").addEventListener("change", taskChanged);
field("policy").addEventListener("change", policyChanged);
field("v2x_backend").addEventListener("change", radioChanged);
field("v2x_external").addEventListener("change", radioChanged);
field("telemetry_broker").addEventListener("change", telemetryChanged);
field("file").addEventListener("change", event => withForm(form, $("#form-error"), async () => {
  const file = event.target.files[0];
  configuration = null;
  kept = {};
  if (file) {
    let value;
    try { value = JSON.parse(await file.text()); } catch (error) { event.target.value = ""; throw new Error(`${file.name} is not valid JSON: ${error.message}`); }
    if (typeof value !== "object" || value === null || Array.isArray(value)) throw new Error(`${file.name} has to contain a JSON object`);
    fillFromFile(file.name, value);
  } else {
    scenarioChanged();
  }
  field("config").disabled = Boolean(configuration);
}));
$("#show-python").addEventListener("click", () => withForm(form, $("#form-error"), async () => {
  const pre = $("#python");
  pre.hidden = true;
  pre.textContent = (await api("/api/check", readForm())).python;
  pre.hidden = false;
  pre.focus();
}));
$("#save-json").addEventListener("click", () => withForm(form, $("#form-error"), async () => {
  const text = JSON.stringify(await api("/api/export", readForm()), null, 2);
  const link = make("a", {href: URL.createObjectURL(new Blob([text], {type: "application/json"})), download: "experiment.json"});
  link.click();
  URL.revokeObjectURL(link.href);
}));
$("#attach").addEventListener("submit", event => {
  event.preventDefault();
  const attach = event.target;
  withForm(attach, $("#attach-error"), async () => {
    const step = attach.elements.step_size.value;
    const run = await api("/api/attach", {host: attach.elements.host.value.trim(), port: Number(attach.elements.port.value),
                                         step_size: step ? Number(step) : null, interactive: attach.elements.interactive.checked});
    location.hash = `run?key=${run.key}`;
  });
});

// Maps
// ----

async function loadMaps() {
  catalog = await api("/api/catalog");
  fillForm();
  $("#map-list").replaceChildren(table([
    {label: "Name", value: item => item.name}, {label: "Version", value: item => item.version},
    {label: "Traffic", value: item => make("span", {className: item.network ? "status status-good" : "status",
      textContent: item.network ? "Simulation" : "Display only"})},
    {label: "", value: item => make("button", {type: "button", textContent: "Preview", ariaLabel: `Preview ${item.name}`, onclick: () => previewMap(item.name)})},
  ], catalog.maps, "No maps are registered."));
}

function previewMap(name) {
  const box = $("#map-preview");
  box.hidden = false;
  box.querySelector("h2").textContent = name;
  box.querySelector("iframe").src = `/api/maps/${encodeURIComponent(name)}/preview`;
  box.scrollIntoView({behavior: matchMedia("(prefers-reduced-motion: reduce)").matches ? "instant" : "smooth"});
}

$("#map-import").addEventListener("submit", event => {
  event.preventDefault();
  const node = event.target;
  withForm(node, $("#map-error"), async () => {
    const upload = async input => input.files[0]
      ? (await api(`/api/uploads?name=${encodeURIComponent(input.files[0].name)}`, input.files[0])).id : null;
    if (!node.elements.file.files[0]) throw new Error("Choose a file first.");
    const center = node.elements.center.value.split(/[\s,]+/).filter(Boolean).map(Number), zoom = node.elements.zoom.value;
    if (center.length && (center.length !== 2 || center.some(Number.isNaN))) throw new Error("Give the center as longitude and latitude in degrees, for example -86.91, 40.42");
    const map = await api("/api/maps", {file: await upload(node.elements.file), network: await upload(node.elements.network),
      center: center.length ? center : null, zoom: zoom ? Number(zoom) : null,
      name: node.elements.name.value.trim(), id_field: node.elements.id_field.value.trim(), replace: node.elements.replace.checked});
    node.reset();
    await loadMaps();
    previewMap(map.name);
  });
});

// Run view: data
// --------------

const store = {positions: {}, feeds: {}, epoch: null};
let charts = {}, frame = null, pending = false;

function openRun(key) {
  page.key = key;
  page.run = null;
  Object.assign(store, {positions: {}, feeds: {}, epoch: null});
  charts = {};
  frame = null;
  pending = false;
  $("#panels").replaceChildren();
  $("#map-holder").replaceChildren();
  $("#video-holder").replaceChildren();
  for (const node of ["#run-error", "#run-title", "#run-facts", "#run-state", "#command-status"]) $(node).textContent = "";
  $("#run-error").hidden = $("#playback").hidden = $("#controls").hidden = true;
}

function openPanels() {
  if (page.view !== "run" || document.hidden) return [];
  return [...document.querySelectorAll("#view-run details[data-panel]")].filter(node => node.open).map(node => node.dataset.panel);
}

// The server answers when something changes. wake() asks again at once, because the page now wants something else.
let request = null, woken = false, turn = 0;
function wake() {
  woken = true;
  if (request) request.abort();
}
document.addEventListener("visibilitychange", wake);

async function follow() {
  for (;;) {
    request = new AbortController();
    if (woken) page.seen = -1;
    woken = false;
    try {
      const reply = await api("/api/poll", {client: CLIENT, turn: ++turn, key: page.key, panels: openPanels(), seen: page.seen,
                                            positions: store.positions}, request.signal);
      $("#connection").textContent = "";
      $("#connected").hidden = false;
      page.seen = reply.version;
      page.runs = reply.runs;
      if (page.view === "runs") drawRuns();
      if (page.view === "run" && page.key) receive(reply);
      await sleep(PAGE_GAP_MS);
    } catch (error) {
      if (error.name === "AbortError") continue;
      if (error instanceof TypeError || page.view === "runs") {
        $("#connection").textContent = "The dashboard does not answer. Trying again.";
      } else {
        $("#connection").textContent = error.message;
      }
      page.seen = -1;
      await sleep(1500);
    }
  }
}

function receive(reply) {
  if (!reply.run) {
    show($("#run-error"), "This run is not open any more. Go back to the list of runs.");
    return;
  }
  if (reply.run.key !== page.key) return;
  page.run = reply.run;
  for (const [name, feed] of Object.entries(reply.feeds)) {
    const items = store.feeds[name] = store.feeds[name] || [];
    items.push(...feed.items);
    if (items.length > 7200) items.splice(0, items.length - 7200);
    store.positions[name] = feed.next;
  }
  drawRun(Object.keys(reply.feeds).filter(name => reply.feeds[name].items.length));
}

// Run view: panels
// ----------------

const closedPanels = new Set(JSON.parse(localStorage.getItem("metsr-closed") || '["performance", "events"]'));

function panel(name, title, build) {
  let node = document.querySelector(`#panels [data-panel="${name}"]`);
  if (!node) {
    node = make("details", {className: "panel", open: !closedPanels.has(name)}, make("summary", {textContent: title}));
    node.dataset.panel = name;
    node.addEventListener("toggle", () => {
      if (node.open) closedPanels.delete(name); else closedPanels.add(name);
      localStorage.setItem("metsr-closed", JSON.stringify([...closedPanels]));
      wake();
      if (node.open && page.run) drawRun(null);
    });
    const body = make("div");
    node.append(body);
    build(body);
    $("#panels").append(node);
  }
  return node;
}

const chartGrid = (body, items) => {
  const grid = make("div", {className: "charts"});
  body.append(grid);
  for (const [name, options] of Object.entries(items)) {
    const chart = charts[name] = MetsrCharts.line(grid, {height: 170, onSeek: seekable() ? seekTo : undefined, ...options});
    if (options.latest) {
      chart.latest = make("span", {className: "reading"});
      chart.element.querySelector(".chart-title").after(chart.latest);
    }
  }
};
const seekable = () => page.run?.kind === "replay" && page.run.trajectory;

const METRIC_PANELS = {
  traffic: ["Traffic", {vehicles: "Vehicles on the road", mean_speed_mps: "Mean speed", completed_trips: "Completed private trips"}],
  ride_hailing: ["Ride-hailing", {waiting_requests: "Waiting requests", served: "Requests since the start"}],
  energy: ["Energy", {charging_vehicles: "Charging vehicles", energy_kwh: "Energy used"}],
};
const SERVED = [["picked_up", "Picked up"], ["dropped_off", "Dropped off"], ["abandoned", "Abandoned"]];

function metricRows() {
  const run = page.run, column = Object.fromEntries((run.columns || []).map((name, index) => [name, index]));
  const rows = (store.feeds.metrics || []).filter(row => row[column.epoch] === run.epoch);
  return {column, rows};
}

function drawMetrics(changed) {
  const data = metricRows();
  for (const [name, [title, items]] of Object.entries(METRIC_PANELS)) {
    const node = panel(name, title, body => chartGrid(body, Object.fromEntries(Object.entries(items).map(([metric, label]) =>
      [metric, {title: label, unit: metric === "served" ? "requests" : catalog.metrics[metric][1],
                latest: page.run.kind === "run" && metric !== "served"}]))));
    if (!node.open || (changed && !changed.includes("metrics"))) continue;
    for (const metric of Object.keys(items)) {
      const series = key => data.rows.map(row => [row[data.column.time_s], row[data.column[key]]]);
      const reading = charts[metric].latest, last = data.rows.at(-1);
      if (reading) {
        const value = last?.[data.column[metric]];
        reading.textContent = Number.isFinite(value) ? number(value, 2) : "";
        reading.title = last ? `Latest sample at ${number(last[data.column.time_s], 2)} s` : "";
      }
      charts[metric].update(metric === "served" ? SERVED.map(([key, label]) => ({name: label, points: series(key)}))
        : [{name: items[metric], points: series(metric)}]);
    }
  }
}

function drawPerformance(changed) {
  const node = panel("performance", "Performance", body => chartGrid(body, {
    speed: {title: "Speed", unit: "simulated s per s"}, requests_per_s: {title: "Requests to the simulator", unit: "per s"}}));
  if (!node.open || (changed && !changed.includes("performance"))) return;
  const rows = (store.feeds.performance || []).filter(row => row.epoch === page.run.epoch);
  for (const name of ["speed", "requests_per_s"]) charts[name].update([{name, points: rows.map(row => [row.time_s, row[name]])}]);
}

function drawDecisions(changed) {
  const run = page.run;
  if (!run.task) return;
  const node = panel("task", `${run.task}: ${run.policy || "random"}`, body => {
    chartGrid(body, {reward: {title: "Reward per decision"}});
    body.append(make("div", {id: "decision-details"}));
  });
  if (!node.open || (changed && !changed.includes("decisions"))) return;
  const rows = (store.feeds.decisions || []).filter(row => row.epoch === run.epoch);
  charts.reward.update([{name: "Reward", points: rows.map(row => [row.time_s, row.reward])}]);
  const last = rows[rows.length - 1];
  if (!last) return;
  const total = rows.reduce((sum, row) => sum + row.reward, 0);
  const list = make("dl", {className: "facts"});
  const add = (name, value) => list.append(make("dt", {textContent: name}), make("dd", {textContent: value}));
  add("Decisions", number(last.decision));
  add("Total reward", number(total, 2));
  for (const [name, value] of Object.entries(last.terms)) add(`${name.replaceAll("_", " ")} (last decision)`, number(value, 3));
  for (const [name, value] of Object.entries(last.metrics)) add(name.replaceAll("_", " "), value === null ? "undefined" : number(value, 3));
  $("#decision-details").replaceChildren(list);
}

function drawTraining(changed) {
  const run = page.run, updates = store.feeds.updates || [], evaluations = store.feeds.evaluations || [];
  const node = panel("training", "Learning", body => {
    chartGrid(body, {
      evaluation: {title: "Evaluation reward on held-out seeds", x: "Environment steps", xUnit: "", zero: false},
      recent: {title: "Training reward, last 20 episodes", x: "Environment steps", xUnit: "", zero: false},
      value_loss: {title: "Value loss", x: "Environment steps", xUnit: ""},
      entropy_loss: {title: "Entropy loss", x: "Environment steps", xUnit: "", zero: false},
      steps_per_wall_s: {title: "Throughput", unit: "environment steps per s", x: "Environment steps", xUnit: ""}});
    body.append(make("dl", {className: "facts", id: "training-facts"}));
  });
  if (node.open && (!changed || changed.includes("updates") || changed.includes("evaluations"))) {
    charts.evaluation.update([{name: "Mean", points: evaluations.map(row => [row.environment_steps, row.reward])}]);
    charts.recent.update([{name: "Mean", points: updates.map(row => [row.environment_steps, row.recent_reward ?? null])}]);
    for (const name of ["value_loss", "entropy_loss", "steps_per_wall_s"]) {
      charts[name].update([{name, points: updates.map(row => [row.environment_steps, row[name] ?? null])}]);
    }
    const last = updates[updates.length - 1];
    if (last) {
      const facts = [["Environment steps", number(last.environment_steps)], ["Optimizer updates", number(last.optimizer_updates)],
                     ["Simulated time", `${number(last.simulated_s / 3600, 1)} h`], ["Elapsed time", `${number(last.wall_s / 60, 1)} min`]];
      $("#training-facts").replaceChildren(...facts.flatMap(([name, value]) => [make("dt", {textContent: name}), make("dd", {textContent: value})]));
    }
  }
  const workers = panel("workers", "Workers", body => body.append(make("div", {id: "worker-list"})));
  if (!workers.open || $("#worker-list").contains(document.activeElement)) return;
  $("#worker-list").replaceChildren(
    make("p", {className: "hint", textContent: `${run.reporting_workers} of ${run.workers.length} workers report. Choose one to see its map.`}),
    table([
      {label: "Worker", value: worker => worker.worker}, {label: "Seed", number: true, value: worker => worker.episode_seed},
      {label: "Decision", number: true, value: worker => worker.decision}, {label: "Episode time", number: true, value: worker => `${number(worker.time_s)} s`},
      {label: "Reward so far", number: true, value: worker => number(worker.reward, 2)}, {label: "Problem", value: worker => worker.error || ""},
      {label: "", value: worker => make("button", {type: "button", textContent: run.selected === worker.worker ? "Hide map" : "Show map",
        ariaLabel: `${run.selected === worker.worker ? "Hide" : "Show"} the map of worker ${worker.worker}`,
        onclick: event => { event.target.blur(); send("worker", {value: run.selected === worker.worker ? null : worker.worker}); }})},
    ], run.workers, "No worker has reported yet."));
}

function drawExperiment() {
  const run = page.run;
  const node = panel("experiment", "Experiment", body => body.append(make("dl", {className: "facts"}), make("div", {className: "actions"})));
  if (!node.open || node.contains(document.activeElement)) return;
  const facts = [["Run", run.run_id], ["Scenario", run.scenario], ["Seed", run.seed], ["Tick length", run.step_s ? `${run.step_s} s` : null],
                 ["Simulator", run.backend], ["Folder", run.run_dir], ["Recording", run.recording === undefined ? null : run.recording ? "yes" : "no"],
                 ["Last valid tick", run.last_valid_tick]].filter(([, value]) => value !== null && value !== undefined);
  node.querySelector("dl").replaceChildren(...facts.flatMap(([name, value]) => [make("dt", {textContent: name}), make("dd", {textContent: value})]));
  const links = [];
  if (run.kind === "run" && run.driver !== "attached" && run.run_id) {
    links.push(make("a", {className: "button", href: `/api/runs/${run.key}/config.json`, textContent: "Configuration as JSON"}),
               make("a", {className: "button", href: `/api/runs/${run.key}/experiment.py`, textContent: "Python script"}));
  }
  if (run.kind === "replay" || (FINISHED.includes(run.state) && run.recording)) {
    for (const [format, text] of [["html", "Report as HTML"], ["csv", "Metrics as CSV"], ["zip", "Replay bundle"]]) {
      links.push(make("a", {className: "button", href: `/api/report?format=${format}&run=${encodeURIComponent(run.run_id)}`, textContent: text}));
    }
  }
  if (run.kind === "run" && FINISHED.includes(run.state) && run.recording) {
    links.push(make("button", {type: "button", textContent: "Replay", onclick: () => api("/api/replays", {run: run.run_id})
      .then(opened => { location.hash = `run?key=${opened.key}`; }).catch(error => alert(error.message))}));
  }
  if (run.kind === "run" && !FINISHED.includes(run.state)) {
    const select = make("select", {ariaLabel: "Update the page every", onchange: event => send("interval", {value: Number(event.target.value)})},
      ...[0.2, 1, 5, 30, 300].map(value => make("option", {value, textContent: `Update every ${value} simulated s`, selected: value === run.interval_s})));
    links.push(select);
  }
  node.querySelector(".actions").replaceChildren(...links);
}

const TOPICS = {bsm: "Safety messages", link_tt: "Travel time per road", link_energy: "Energy per road"};

function drawTelemetry() {
  const run = page.run, data = run.telemetry;
  if (!data) return;
  const node = panel("telemetry", "Kafka telemetry", body => body.append(make("p", {className: "message warn", hidden: true}),
    make("div", {className: "telemetry-topics"}), make("dl", {className: "facts"}), make("h3", {textContent: "Newest records"}),
    make("div", {className: "telemetry-recent"}),
    make("div", {className: "actions"}, make("a", {className: "button", textContent: "Every record as JSONL", download: ""}))));
  if (!node.open) return;
  const gaps = data.outages.map(gap => `Gap from tick ${number(gap.first_tick)} ${gap.last_tick === null ? "until now" : `to tick ${number(gap.last_tick)}`}: ${gap.reason}`);
  show(node.querySelector(".message"), gaps.join("\n"));
  node.querySelector(".telemetry-topics").replaceChildren(table([
    {label: "Topic", value: ([name]) => `${TOPICS[name]} (${name})`}, {label: "Received", number: true, value: ([, item]) => number(item.received)},
    {label: "Not delivered", number: true, value: ([, item]) => number(item.not_delivered)},
    {label: "First tick", number: true, value: ([, item]) => item.first_tick === null ? "" : number(item.first_tick)},
    {label: "Last tick", number: true, value: ([, item]) => item.last_tick === null ? "" : number(item.last_tick)},
  ], Object.entries(data.topics)));
  const facts = [["Broker", `${(data.servers || []).join(", ")}, ${data.service ? "started for this run" : "not owned by this run"}`],
                 ["Sensor in every vehicle", data.sensor ? data.sensor.replace("_", " ") : "none, the scenario decides"],
                 ["Records not read yet", number(data.waiting)], ["If the broker fails", data.on_failure === "stop" ? "the run stops" : "the run goes on"]];
  if (data.duplicates || data.unreadable) facts.push(["Duplicate, unreadable", `${number(data.duplicates)}, ${number(data.unreadable)}`]);
  node.querySelector("dl").replaceChildren(...facts.flatMap(([name, value]) => [make("dt", {textContent: name}), make("dd", {textContent: value})]));
  if (data.recent.length || !node.querySelector(".telemetry-recent table")) {
    node.querySelector(".telemetry-recent").replaceChildren(table([
      {label: "Time", number: true, value: row => `${number(row.time_s, 1)} s`}, {label: "Topic", value: row => row.topic},
      {label: "Vehicle", value: row => row.vehicle === null ? row.kind : `${row.kind} ${row.vehicle}`}, {label: "Road", value: row => row.road || ""},
      {label: "Value", number: true, value: row => row.topic === "bsm" ? `${number(row.speed_mps, 1)} m/s` : row.topic === "link_tt"
        ? `${number(row.travel_time_s, 1)} s` : `${number(row.energy_kwh, 4)} kWh`},
    ], data.recent, "No vehicle has reported yet."));
  }
  const link = node.querySelector(".actions a");
  link.hidden = !run.run_dir;
  link.href = `/runs/${encodeURIComponent(run.run_id)}/telemetry/records.jsonl`;
}

// Panels of extensions, such as another simulator. The server describes them, and this page knows nothing more about them.
function drawExtensions() {
  const run = page.run;
  for (const item of run.panels || []) {
    const node = panel(item.name, item.title, body => body.append(make("p", {className: "message warn", hidden: true}),
      make("div", {className: "controls"}), make("div", {className: "pictures"}), make("dl", {className: "facts"})));
    if (!node.open) continue;
    show(node.querySelector(".message"), item.problem);
    node.querySelector("dl").replaceChildren(...item.facts.flatMap(([name, value]) => [make("dt", {textContent: name}), make("dd", {textContent: value})]));
    const controls = node.querySelector(".controls"), choices = run.interactive && !FINISHED.includes(run.state) ? item.choices : [];
    if (!controls.contains(document.activeElement)) {
      controls.replaceChildren(...choices.map(choice => make("label", null, choice.label, make("select", {onchange: event => {
        const value = choice.options[event.target.selectedIndex - 1];
        event.target.blur();
        if (value !== undefined) api(`/api/runs/${run.key}/panels/${item.name}`, {choice: choice.name, value, run_id: run.run_id}).then(wake)
          .catch(error => show(node.querySelector(".message"), error.message));
      }}, make("option", {textContent: "Choose", selected: true}),
      ...choice.options.map(option => make("option", {textContent: option, selected: option === choice.value}))))));
    }
    const holder = node.querySelector(".pictures");
    for (const picture of item.pictures) {
      let image = holder.querySelector(`img[data-name="${picture.name}"]`);
      if (!image) {
        image = make("img", {alt: `Latest picture: ${picture.label}`});
        image.dataset.name = picture.name;
        holder.append(make("figure", null, image, make("figcaption", {textContent: picture.label})));
      }
      const address = `/api/runs/${run.key}/panels/${item.name}/${picture.name}.jpg?version=${picture.version}`;
      if (image.dataset.address !== address && image.complete) image.src = image.dataset.address = address;  // One download at a time.
    }
  }
}

let frozenEvents = null;
function drawEvents(changed) {
  const node = panel("events", "Events", body => {
    const freeze = make("button", {type: "button", textContent: "Freeze", onclick: () => {
      frozenEvents = frozenEvents ? null : [...(store.feeds.events || [])];
      freeze.textContent = frozenEvents ? "Continue" : "Freeze";
      drawEvents(null);
    }});
    body.append(freeze, make("ul", {className: "log", tabIndex: 0}));
    frozenEvents = null;
  });
  if (!node.open || (changed && (frozenEvents || !changed.includes("events")))) return;
  const events = (frozenEvents || store.feeds.events || []).slice(-200).reverse();
  node.querySelector("ul").replaceChildren(...events.map(event => make("li", null,
    make("time", {textContent: event.time_s !== undefined ? `${number(event.time_s, 1)} s` : new Date(event.wall * 1000).toLocaleTimeString()}),
    `${event.kind ? `${event.kind}: ` : ""}${event.text || ""}`)));
  if (!events.length) node.querySelector("ul").append(make("li", {textContent: "Nothing has happened yet."}));
}

function drawRun(changed) {
  const run = page.run, live = run.kind === "run", label = stateLabel(run.state);
  $("#run-title").textContent = run.title;
  const clock = run.time_s === undefined || run.time_s === null ? run.tick === undefined ? "" : `Tick ${number(run.tick)}`
    : `Tick ${number(run.tick)}, ${number(run.time_s, 1)} s${run.horizon_s ? ` of ${number(run.horizon_s)} s` : ""}`;
  $("#run-facts").textContent = [clock, run.seed === undefined || run.seed === null ? "" : `seed ${run.seed}`,
    run.kind === "replay" ? `ended as ${run.status}` : "", run.driver === "script" ? "driven by a Python script" : "",
    run.driver === "attached" ? "attached server" : ""].filter(Boolean).join(" · ");
  if ($("#run-state").textContent !== label.text) {
    $("#run-state").textContent = label.text;
    $("#run-state").className = `status status-${label.style}`;
  }
  show($("#run-error"), run.kind === "replay" && run.problems.length ? run.problems.join("\n") : run.error);
  $("#run-error").className = `message ${run.kind === "replay" ? "warn" : "bad"}`;
  drawControls();
  drawMap();
  if (run.kind === "training") drawTraining(changed);
  else {
    drawDecisions(changed);
    drawExtensions();
    drawMetrics(changed);
    if (typeof drawRadio === "function") drawRadio(changed);
    drawTelemetry();
    if (live) drawPerformance(changed);
    drawExperiment();
  }
  drawEvents(changed);
}

// Run view: clock
// ---------------

function drawControls() {
  const run = page.run, over = FINISHED.includes(run.state), started = Boolean(run.run_id);
  $("#controls").hidden = run.kind !== "run" || over || run.state === "stopping" || (!run.interactive && run.driver !== "attached" && started);
  const allowed = {pause: started && run.state === "running", resume: started && run.state === "paused", step: started && run.state === "paused",
                   reset: started && run.can_reset, stop: run.driver !== "attached", detach: run.driver === "attached"};
  for (const button of document.querySelectorAll("#controls [data-action]")) {
    const action = button.dataset.action;
    button.hidden = (action === "reset" && started && !run.can_reset) || (action === "stop" && run.driver === "attached")
      || (action === "detach" && run.driver !== "attached") || (!run.interactive && started && action !== "detach");
    button.disabled = pending || !allowed[action];
  }
  const speed = $("#speed");
  speed.disabled = !started || !run.interactive || pending;
  if (document.activeElement !== speed) speed.value = run.speed ? String(run.speed) : "";
  const last = (run.commands || [])[0];
  if (last && !pending) {
    $("#command-status").textContent = `${last.action[0].toUpperCase()}${last.action.slice(1)} ${last.status}`
      + (last.tick !== undefined ? ` at tick ${number(last.tick)}` : "");
  }
}

async function send(action, fields) {
  const run = page.run;
  pending = true;
  if (run.kind === "run") drawControls();
  try {
    await api(`/api/runs/${run.key}/commands`, {action, run_id: run.run_id, epoch: run.epoch,
                                               command_id: `${CLIENT}-${Date.now()}`, ...fields});
  } catch (error) {
    $("#command-status").textContent = error.message;
    if (run.kind !== "run") alert(error.message);
    await sleep(1200);
  } finally {
    pending = false;
    wake();
  }
}

for (const button of document.querySelectorAll("#controls [data-action]")) {
  button.addEventListener("click", () => {
    const action = button.dataset.action;
    if (action === "stop" && page.run.run_id && !confirm("Stop this run? The recorded part is kept.")) return;
    send(action, action === "step" ? {ticks: Math.max(1, Math.round(Number($("#step-ticks").value) || 1))} : {});
  });
}
$("#speed").addEventListener("change", event => send("speed", {speed: event.target.value ? Number(event.target.value) : null}));

// Run view: map, playback and video
// ---------------------------------

function viewerAddress(run) {
  const parameters = new URLSearchParams({Sidebar: "0"});
  if (run.kind === "replay") {
    if (!run.trajectory || !run.map?.roads) return null;
    parameters.set("MapConfig", `/runs/${encodeURIComponent(run.run_id)}/map.json`);
    parameters.set("Replay", `/runs/${encodeURIComponent(run.run_id)}/${run.trajectory}`);
  } else {
    if (!run.stream || !run.map) return null;
    const [x, y] = run.map.origin || [0, 0];
    parameters.set("MapConfig", `/maps/${encodeURIComponent(run.map.name)}/map.json?version=${encodeURIComponent(run.map.version)}&x=${x}&y=${y}`);
    const stream = new URL(run.stream);
    if (["0.0.0.0", "[::]"].includes(stream.hostname)) stream.hostname = location.hostname;
    parameters.set("StreamURL", stream.href);
  }
  return `/viewer/index.html?${parameters}`;
}

function drawMap() {
  const run = page.run, holder = $("#map-holder"), panelNode = document.querySelector(".map-panel");
  const address = panelNode.open ? viewerAddress(run) : null;
  if (address && address !== frame?.dataset.address) {
    frame = make("iframe", {src: address, title: `Map of ${run.title}`});
    frame.dataset.address = address;
    holder.replaceChildren(frame);
  } else if (!address && !(frame && panelNode.open && FINISHED.includes(run.state))) {
    // The last picture of a finished run stays until the panel is folded.
    frame = null;
    const text = run.kind === "replay" ? !run.trajectory ? "This run has no recorded trajectory." : !run.map ? "This scenario has no map for display."
      : `The map ${run.map.name}, version ${run.map.version}, is not registered on this computer. Import it, or open a bundle of this run. metsr report RUN --to run.zip makes one with the roads.`
      : run.kind === "training" ? "Choose a worker to see its map." : run.state === "starting" ? "The simulator is starting."
      : FINISHED.includes(run.state) ? "The run has ended. Open its replay to see the map." : "This scenario has no map for display.";
    if (holder.textContent !== text) holder.replaceChildren(make("p", {className: "hint", textContent: text}));
  }
  $("#playback").hidden = !(run.kind === "replay" && address);
  if (run.kind === "replay" && run.video.length && !$("#video-holder").firstChild) {
    $("#video-holder").append(...run.video.map(({file, start_s}) => {
      const video = make("video", {src: `/runs/${encodeURIComponent(run.run_id)}/${file}`, controls: true, preload: "metadata"});
      video.dataset.start = start_s;
      return make("figure", null, video, make("figcaption", {textContent: `Camera: ${file.replace(/^video\/|\.mp4$/g, "").replaceAll("_", " ")}`}));
    }));
  }
}
document.querySelector(".map-panel").addEventListener("toggle", () => { wake(); if (page.run) drawMap(); });

const viewer = () => { try { return frame?.contentWindow?.METSRVis; } catch { return null; } };

function seekTo(seconds) {
  if (page.run?.step_s) viewer()?.seek?.(Math.round(seconds / page.run.step_s));
}

$("#play").addEventListener("click", () => {
  const state = viewer()?.getPlayback?.();
  if (state) viewer().setPlaying(!state.playing);
});

setInterval(() => {
  if (page.view !== "run" || page.run?.kind !== "replay") return;
  const state = viewer()?.getPlayback?.();
  if (!state) return;
  const seconds = state.tick * (page.run.step_s || state.stepSize);
  $("#play").textContent = state.playing ? "Pause" : "Play";
  $("#playback-time").textContent = `Tick ${number(state.tick)}, ${number(seconds, 1)} s`;
  for (const [name, [, items]] of Object.entries(METRIC_PANELS)) {
    if (document.querySelector(`#panels [data-panel="${name}"]`)?.open) for (const metric of Object.keys(items)) charts[metric].cursor(seconds);
  }
  for (const video of document.querySelectorAll("#video-holder video")) {
    if (!Number.isFinite(video.duration)) continue;
    const wanted = Math.min(Math.max(seconds - Number(video.dataset.start), 0), video.duration);
    if (Math.abs(video.currentTime - wanted) > 0.3) video.currentTime = wanted;
  }
}, 200);

// Comparison
// ----------

async function loadComparison(runs) {
  const holder = $("#comparison"), query = runs.map(id => `run=${encodeURIComponent(id)}`).join("&");
  holder.replaceChildren();
  $("#compare-downloads").replaceChildren();
  let data;
  try { data = await api(`/api/compare?${query}`); } catch (error) {
    holder.append(make("p", {className: "message bad", textContent: error.message}));
    return;
  }
  $("#compare-downloads").append(...["html", "csv"].map(format =>
    make("a", {className: "button", href: `/api/report?format=${format}&${query}`, textContent: `Download ${format.toUpperCase()}`})));
  for (const [index, run] of data.runs.entries()) {
    if (run.problems.length) holder.append(make("p", {className: "message warn", textContent: `${data.names[index]}: ${run.problems.join("; ")}`}));
  }
  holder.append(make("h2", {textContent: "Final values"}), table([
    {label: "Metric", value: row => row.label},
    ...data.names.map((name, index) => ({label: name, number: true, value: row => number(row.values[index], 3)}))],
  [{label: "Simulated time (s)", values: data.runs.map(run => run.final.time_s)},
   ...data.metrics.map(metric => ({label: `${metric.label} (${metric.unit})`, values: data.runs.map(run => run.final[metric.name])}))],
  "These runs have no metrics."));
  const shown = value => value === null ? "not set" : typeof value === "object" ? JSON.stringify(value) : String(value);
  holder.append(make("h2", {textContent: "Settings that differ"}), table([
    {label: "Setting", value: row => row.name},
    ...data.names.map((name, index) => ({label: name, value: row => shown(row.values[index])}))],
  data.differences, "These runs have equal settings."));
  const grid = make("div", {className: "charts"});
  holder.append(make("h2", {textContent: "Over time"}), grid);
  for (const metric of data.metrics) {
    const box = grid.appendChild(make("div", {className: "panel"}));
    MetsrCharts.line(box, {title: metric.label, unit: metric.unit}).update(metric.series.map((points, index) => ({name: data.names[index], points})));
  }
}

// Start
// -----

$("#reload-recorded").addEventListener("click", loadRecorded);
$(".skip").addEventListener("click", event => {
  event.preventDefault(); // Moving focus should leave the current hash route intact.
  $("#main-start").focus();
});
window.addEventListener("hashchange", () => {
  route();
  window.scrollTo(0, 0);
  $("#main-start").focus({preventScroll: true});
});
(async () => {
  for (;;) {
    try { catalog = await api("/api/catalog"); break; } catch (error) {
      $("#connection").textContent = error instanceof TypeError ? "The dashboard does not answer. Trying again." : error.message;
      await sleep(1500);
    }
  }
  $("#version").textContent = `v${catalog.version}`;
  fillForm();
  route();
  follow();
})();
