"use strict";

/*
 * Transit dashboard browser entry point.
 *
 * This file owns plan editing, controls, and the two Canvas visualizations.
 * Requests go through server.py to utils.transit.TransitService, which calls
 * METS-R's control/query APIs in live mode. The browser draws returned snapshots;
 * the simulator owns vehicle movement and passenger service.
 */

// Shared UI state ------------------------------------------------------------
// state: latest server reply; plan: stops and lines used by the local editor.
// roads: network geometry loaded at startup; view: map center and pixels/meter.
// busy guards action() calls; running determines whether to request another step.
const $ = (id) => document.getElementById(id);
const palette = ["#176d82", "#d65b38", "#6c62a8", "#27805b", "#b47e24"];
let state,
  plan,
  roads = [],
  roadIndex = new Map(),
  view = { x: 0, y: 0, scale: 1 },
  busy = false,
  running = false;
// draftOrder is committed by Update line; dirty marks plan edits to send later.
let selectedStop = "",
  selectedLine = "",
  draftOrder = [],
  dirty = false,
  orderButtons = [];
const canvas = $("map"),
  ctx = canvas.getContext("2d");

// HTTP requests and shared UI helpers ----------------------------------------
// Report operation results in the page's accessible status banner.
function notice(message, error = false) {
  $("notice").textContent = message;
  $("notice").className = error ? "error" : "";
}

// Use GET without a body, or POST JSON to the dashboard's Python server.
async function api(path, body) {
  const response = await fetch(
    path,
    body === undefined
      ? {}
      : {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify(body),
        },
  );
  const result = await response.json();
  if (!response.ok) {
    // A failed deployment may have changed SIM; show its returned state first.
    if (result.state) {
      state = result.state;
      renderState();
    }
    throw Error(result.error || response.statusText);
  }
  return result;
}

// Guard operations against overlapping clicks and restore controls on failure.
async function action(callback) {
  if (busy) return;
  busy = true;
  renderControls();
  try {
    await callback();
  } catch (error) {
    running = false;
    notice(error.message, true);
  } finally {
    busy = false;
    renderControls();
  }
}

// Build option labels as text so user-entered names are never interpreted as HTML.
function option(value, label) {
  const node = document.createElement("option");
  node.value = value;
  node.textContent = label;
  return node;
}

// Save a browser-side JSON file; experiment/score exports use server endpoints.
function download(value, filename) {
  const a = document.createElement("a");
  a.href = URL.createObjectURL(
    new Blob([JSON.stringify(value, null, 2)], { type: "application/json" }),
  );
  a.download = filename;
  a.click();
  setTimeout(() => URL.revokeObjectURL(a.href), 1000);
}

// Plan editor ----------------------------------------------------------------
// Edits update the displayed plan; savePlan() sends it to the backend before use.
function setEditorTab(tab, focus = false) {
  for (const name of ["routes", "stops"]) {
    const active = name === tab;
    $(`${name}Tab`).setAttribute("aria-selected", String(active));
    $(`${name}Tab`).tabIndex = active ? 0 : -1;
    $(`${name}Panel`).hidden = !active;
  }
  if (focus) $(`${tab}Tab`).focus();
}

for (const name of ["routes", "stops"]) {
  $(`${name}Tab`).onclick = () => setEditorTab(name);
  $(`${name}Tab`).onkeydown = (event) => {
    if (!["ArrowLeft", "ArrowRight", "Home", "End"].includes(event.key)) return;
    event.preventDefault();
    const next =
      event.key === "Home"
        ? "routes"
        : event.key === "End"
          ? "stops"
          : name === "routes"
            ? "stops"
            : "routes";
    setEditorTab(next, true);
  };
}

function markDirty() {
  dirty = true;
  renderDemandEstimate();
  draw();
  notice("Plan changed. Apply the plan when your stops and lines are ready.");
}

// Rebuild selectors after edits, retaining selections when their IDs still exist.
function refreshEditors() {
  $("stopCount").textContent = plan.stops.length;
  $("lineCount").textContent = plan.lines.length;
  $("stopSelect").replaceChildren(
    ...plan.stops.map((s) => option(s.id, `${s.name} \u00b7 ${s.id}`)),
  );
  selectedStop = plan.stops.some((s) => s.id === selectedStop)
    ? selectedStop
    : plan.stops[0]?.id;
  $("stopSelect").value = selectedStop || "";
  fillStop();
  $("lineSelect").replaceChildren(
    ...plan.lines.map((l) => option(l.id, l.name)),
  );
  selectedLine = plan.lines.some((l) => l.id === selectedLine)
    ? selectedLine
    : plan.lines[0]?.id;
  $("lineSelect").value = selectedLine || "";
  fillLine();
  renderDemandEstimate();
  draw();
}

// Populate the stop form from the selected stop and highlight it on the map.
function fillStop() {
  const s = plan.stops.find((s) => s.id === selectedStop);
  if (!s) return;
  $("stopName").value = s.name;
  $("stopRoad").value = s.road_id;
  $("stopX").value = s.x;
  $("stopY").value = s.y;
  draw();
}

// Populate the line form and start a separate draft of its ordered stop IDs.
function fillLine() {
  const line = plan.lines.find((l) => l.id === selectedLine);
  $("lineName").value = line?.name || "";
  $("lineBuses").value = line?.buses || 2;
  $("lineHeadway").value = line?.headway_seconds || 600;
  $("lineRuns").value = line?.runs || 12;
  draftOrder = [...(line?.stops || [])];
  renderOrder();
}

// Render the draft stop order and offer only stops that are not already in it.
function renderOrder() {
  const scroll = $("lineStops").scrollTop;
  orderButtons = [];
  const stopName = (id) =>
    plan.stops.find((stop) => stop.id === id)?.name || id;
  $("lineOrderCount").textContent = `${draftOrder.length} stops`;
  $("lineEndpoints").textContent = draftOrder.length
    ? `${stopName(draftOrder[0])} \u2192 ${stopName(draftOrder[draftOrder.length - 1])}`
    : "Add stops in travel order";
  $("lineStopPicker").replaceChildren(
    option("", "Add a stop\u2026"),
    ...plan.stops
      .filter((s) => !draftOrder.includes(s.id))
      .map((s) => option(s.id, s.name)),
  );
  $("lineStops").replaceChildren(
    ...draftOrder.map((id, index) => {
      const li = document.createElement("li");
      const number = document.createElement("span");
      number.className = "order-number";
      number.textContent = index + 1;
      const name = document.createElement("button");
      name.id = `order-stop-${index}`;
      name.className = "order-stop-name";
      name.textContent = stopName(id);
      name.title = `View ${stopName(id)}`;
      name.onclick = () => {
        selectedStop = id;
        $("stopSelect").value = id;
        fillStop();
        setEditorTab("stops");
      };
      const actions = document.createElement("span");
      actions.className = "order-actions";
      for (const [symbol, label, delta] of [
        ["\u2191", "Move up", -1],
        ["\u2193", "Move down", 1],
        ["\u00d7", "Remove", 0],
      ]) {
        const button = document.createElement("button");
        button.textContent = symbol;
        button.title = `${label}: ${stopName(id)}`;
        button.setAttribute("aria-label", button.title);
        const boundary =
          delta !== 0 &&
          (index + delta < 0 || index + delta >= draftOrder.length);
        orderButtons.push({ button, boundary });
        button.onclick = () => {
          if (busy || state.deployment_started || boundary) return;
          if (delta) {
            [draftOrder[index], draftOrder[index + delta]] = [
              draftOrder[index + delta],
              draftOrder[index],
            ];
          } else {
            draftOrder.splice(index, 1);
          }
          renderOrder();
          const next = Math.min(
            Math.max(0, index + delta),
            draftOrder.length - 1,
          );
          if (next >= 0) $(`order-stop-${next}`).focus({ preventScroll: true });
        };
        actions.append(button);
      }
      li.append(number, name, actions);
      return li;
    }),
  );
  if (!draftOrder.length) {
    const empty = document.createElement("li");
    empty.className = "order-empty";
    empty.textContent = "No stops yet. Choose a stop above to begin.";
    $("lineStops").append(empty);
  }
  $("lineStops").scrollTop = scroll;
  updateOrderControls();
}

function updateOrderControls() {
  for (const { button, boundary } of orderButtons) {
    button.disabled = busy || state.deployment_started || boundary;
  }
}

// Selector changes choose what to edit; Update stop/line commits form changes.
$("stopSelect").onchange = () => {
  selectedStop = $("stopSelect").value;
  fillStop();
};
$("lineSelect").onchange = () => {
  selectedLine = $("lineSelect").value;
  fillLine();
};
$("lineStopPicker").onchange = () => {
  if (busy || state.deployment_started) return;
  if ($("lineStopPicker").value) draftOrder.push($("lineStopPicker").value);
  renderOrder();
};

// Manual additions/edits use the same road eligibility rule as map snapping.
function stopFromFields(id) {
  const road = roads.find((r) => r.id === $("stopRoad").value.trim());
  if (!road)
    throw Error("Choose an existing road on the map or enter a valid road ID.");
  if (!road.stop_eligible)
    throw Error("Choose a road with both incoming and outgoing connections.");
  const x = Number($("stopX").value),
    y = Number($("stopY").value);
  if (!Number.isFinite(x) || !Number.isFinite(y))
    throw Error("Enter finite stop coordinates.");
  return { id, name: $("stopName").value.trim() || id, road_id: road.id, x, y };
}

// Generate planner IDs locally; simulator zone/vehicle IDs arrive from the server.
function nextId(prefix, rows) {
  let i = 1;
  while (rows.some((s) => s.id === `${prefix}-${i}`)) i++;
  return `${prefix}-${i}`;
}

// Stop and line buttons change the local plan and refresh dependent editor lists.
// A reference route belongs to its original stop locations/order. Geometry edits
// drop that overlay; renaming stops or changing the schedule keeps it intact.
function clearReferencePaths(stopId) {
  for (const line of plan.lines) {
    if (line.stops.includes(stopId)) delete line.route_links;
  }
}

$("updateStop").onclick = () =>
  action(async () => {
    const i = plan.stops.findIndex((s) => s.id === selectedStop);
    if (i < 0) throw Error("Select a stop first");
    const previous = plan.stops[i];
    const updated = stopFromFields(selectedStop);
    if (["road_id", "x", "y"].some((key) => previous[key] !== updated[key]))
      clearReferencePaths(selectedStop);
    plan.stops[i] = updated;
    markDirty();
    refreshEditors();
  });
$("newStop").onclick = () =>
  action(async () => {
    selectedStop = nextId("stop", plan.stops);
    plan.stops.push(stopFromFields(selectedStop));
    markDirty();
    refreshEditors();
  });
$("removeStop").onclick = () => {
  if (state.deployment_started) return;
  clearReferencePaths(selectedStop);
  plan.stops = plan.stops.filter((s) => s.id !== selectedStop);
  plan.lines.forEach(
    (l) => (l.stops = l.stops.filter((id) => id !== selectedStop)),
  );
  markDirty();
  refreshEditors();
};
$("updateLine").onclick = () =>
  action(async () => {
    const line = plan.lines.find((l) => l.id === selectedLine);
    if (!line) throw Error("Create a line first");
    if (JSON.stringify(line.stops) !== JSON.stringify(draftOrder))
      delete line.route_links;
    Object.assign(line, {
      name: $("lineName").value || line.id,
      buses: Number($("lineBuses").value),
      headway_seconds: Number($("lineHeadway").value),
      runs: Number($("lineRuns").value),
      stops: [...draftOrder],
    });
    markDirty();
    refreshEditors();
  });
$("newLine").onclick = () => {
  selectedLine = nextId("line", plan.lines);
  plan.lines.push({
    id: selectedLine,
    name: "New line",
    stops: [],
    buses: 2,
    headway_seconds: 600,
    runs: 12,
  });
  markDirty();
  refreshEditors();
};
$("removeLine").onclick = () => {
  plan.lines = plan.lines.filter((l) => l.id !== selectedLine);
  markDirty();
  refreshEditors();
};

// Plan synchronization and JSON import/export --------------------------------
// /api/scenario validates the plan; /api/deploy creates its service in METS-R.
async function savePlan() {
  if (dirty || !state.deployment_started) {
    state = await api("/api/scenario", plan);
    dirty = false;
  }
}

// Saving downloads the current plan; loading replaces it with validated content.
$("savePlan").onclick = () => download(plan, "transit-plan.json");
$("planFile").onchange = (event) =>
  action(async () => {
    const file = event.target.files[0];
    if (!file) return;
    const value = JSON.parse(await file.text());
    state = await api("/api/scenario", value);
    plan = { stops: state.stops, lines: state.lines };
    dirty = false;
    refreshEditors();
    renderState();
    notice("Plan loaded. Review its stop positions before applying.");
    event.target.value = "";
  });

// Demand configuration -------------------------------------------------------
// The backend expands uniform OD demand or schedules uploaded passenger events.
// Count each forward bus OD only once, even when multiple lines serve it, just
// like TransitService._bus_pairs(). Fractional passenger counts are rounded
// stochastically by the backend using its private seeded generator. A positive
// sampled count creates one request, so sub-unit rates also reduce requests.
function uniformDemandTotals(demand, scenario) {
  const ids = new Set(scenario.stops.map((stop) => stop.id));
  const pairs = new Set();
  for (const line of scenario.lines) {
    const stops = line.stops.filter((id) => ids.has(id));
    stops.forEach((origin, index) => {
      for (const destination of stops.slice(index + 1)) {
        if (origin !== destination)
          pairs.add(JSON.stringify([origin, destination]));
      }
    });
  }
  const bus = Number(demand.bus_passengers_per_od);
  const taxi = Number(demand.taxi_passengers_per_od);
  const interval = Number(demand.interval_seconds);
  const seed = Number(demand.seed ?? 42);
  if (
    ![bus, taxi].every((n) => Number.isFinite(n) && n >= 0 && n <= 100) ||
    !Number.isFinite(interval) ||
    interval < (state?.step_size || 0.2) ||
    !Number.isInteger(seed) ||
    seed < 0 ||
    seed > 4294967295
  )
    return null;
  const taxiPairs = ids.size * (ids.size - 1);
  const busRequests = Math.min(bus, 1) * pairs.size;
  const taxiRequests = Math.min(taxi, 1) * taxiPairs;
  return {
    busPairs: pairs.size,
    taxiPairs,
    busRequests,
    taxiRequests,
    requests: busRequests + taxiRequests,
    passengers: pairs.size * bus + taxiPairs * taxi,
    interval,
    seed,
    sampled: !Number.isInteger(bus) || !Number.isInteger(taxi),
  };
}

// Keep small fractional rates visible without displaying floating-point noise.
const demandRate = (value) =>
  value.toLocaleString(undefined, { maximumSignificantDigits: 6 });

function uniformDemandFromFields() {
  const number = (id) => ($(id).value === "" ? NaN : Number($(id).value));
  return {
    mode: "uniform",
    interval_seconds: number("demandInterval"),
    bus_passengers_per_od: number("busDemand"),
    taxi_passengers_per_od: number("taxiDemand"),
    max_wait_seconds: number("maxWait"),
    seed: number("demandSeed"),
  };
}

// Load the actual experiment settings on startup/import, not on every snapshot:
// live refreshes must not overwrite a user's unapplied form edits.
function fillDemandFields() {
  const d = state.demand;
  if (d.mode !== "uniform") return;
  $("demandInterval").value = d.interval_seconds;
  $("busDemand").value = d.bus_passengers_per_od;
  $("taxiDemand").value = d.taxi_passengers_per_od;
  $("maxWait").value = d.max_wait_seconds;
  $("demandSeed").value = d.seed ?? 42;
}

function renderDemandEstimate() {
  if (!plan) return;
  const totals = uniformDemandTotals(uniformDemandFromFields(), plan);
  $("demandEstimateTitle").textContent = totals?.sampled
    ? "Expected demand per interval"
    : "Per-pair rate preview";
  $("demandRequests").textContent = totals
    ? demandRate(totals.requests)
    : "\u2014";
  $("demandPassengers").textContent = totals
    ? demandRate(totals.passengers)
    : "\u2014";
  $("demandEstimateInterval").textContent = totals
    ? `Every ${totals.interval}s`
    : "";
  $("demandBreakdown").textContent = totals
    ? `${totals.sampled ? "Expected: " : ""}${demandRate(totals.busRequests)} bus + ${demandRate(totals.taxiRequests)} taxi requests ` +
      `from ${totals.busPairs.toLocaleString()} forward bus pairs and ${totals.taxiPairs.toLocaleString()} taxi pairs.`
    : "Enter passenger rates from 0 to 100, a positive interval, and an integer seed from 0 to 4294967295.";
  $("demandHourly").textContent = totals
    ? `${totals.sampled ? "Expected hourly rate" : "Hourly rate"}: ${demandRate((totals.requests * 3600) / totals.interval)} requests / ` +
      `${demandRate((totals.passengers * 3600) / totals.interval)} passengers.`
    : "";
}

for (const id of ["busDemand", "taxiDemand", "demandInterval", "demandSeed"]) {
  $(id).oninput = renderDemandEstimate;
}

// Synchronize the plan first so demand references the current stop and line IDs.
$("uniform").onclick = () =>
  action(async () => {
    const demand = uniformDemandFromFields();
    if (
      !uniformDemandTotals(demand, plan) ||
      !Number.isFinite(demand.max_wait_seconds) ||
      demand.max_wait_seconds <= 0
    )
      throw Error(
        "Enter valid demand rates, interval, maximum wait, and sampling seed.",
      );
    await savePlan();
    state = await api("/api/demand", demand);
    fillDemandFields();
    renderState();
    notice("Uniform demand is ready.");
  });
$("demandFile").onchange = (event) =>
  action(async () => {
    const file = event.target.files[0];
    if (!file) return;
    await savePlan();
    state = await api("/api/demand", JSON.parse(await file.text()));
    fillDemandFields();
    renderState();
    notice(`Loaded demand from ${file.name}`);
    event.target.value = "";
  });

// CARLA view ----------------------------------------------------------------
// The camera endpoint reads the shared sensor's latest callback independently
// of long simulation advances. Scenic dashboard's preview.js keeps the old image visible
// until its replacement decodes. Opening this tab never ticks either simulator.
let workspaceTab = "network",
  carlaTimer = null,
  carlaInFlight = false,
  carlaFrame = null,
  carlaSelectionRevision = 0,
  busCameraGeneration = null;
const busCameraNodes = new Map();

// Like Scenic dashboard, each sensor gets a labeled card and uses preview.js for decoded
// image replacement. Rebuild on selection changes to discard pending decodes
// from the previous bus, even if that bus emitted the same CARLA frame number.
function renderBusCameras(preview) {
  const rig = preview.bus_cameras || {};
  const generation = `${rig.vehicle_id ?? ""}:${rig.generation ?? ""}`;
  const views = rig.views || [];
  if (generation !== busCameraGeneration) {
    $("busCameraGrid").replaceChildren();
    busCameraNodes.clear();
    busCameraGeneration = generation;
  }
  $("busCameraTitle").textContent =
    rig.vehicle_id == null
      ? "Bus surround cameras"
      : `Bus ${rig.vehicle_id} · Surround cameras`;
  $("busCameraMessage").textContent = rig.error
    ? `Cameras unavailable: ${rig.error}. Select Network overview and reselect the bus to retry.`
    : !preview.available
      ? "Six camera views require a live CARLA session."
      : preview.selected_vehicle == null
        ? "Select a bus in Follow bus to see its six camera views."
        : rig.vehicle_id == null
          ? "Waiting for the selected bus to appear in CARLA."
          : "Advance the simulation to refresh all views. Pausing keeps the last frames.";
  for (const view of views) {
    let nodes = busCameraNodes.get(view.id);
    if (!nodes) {
      const card = document.createElement("figure");
      card.className = "bus-camera-card";
      const screen = document.createElement("div");
      screen.className = "bus-camera-screen";
      const waiting = document.createElement("span");
      waiting.textContent = "Awaiting frame";
      const image = document.createElement("img");
      image.alt = `Bus ${rig.vehicle_id}: ${view.label}`;
      image.hidden = true;
      screen.append(waiting, image);
      const caption = document.createElement("figcaption");
      const label = document.createElement("strong");
      label.textContent = view.label;
      const frame = document.createElement("span");
      caption.append(label, frame);
      card.append(screen, caption);
      $("busCameraGrid").append(card);
      nodes = { image, frame, waiting };
      busCameraNodes.set(view.id, nodes);
    }
    nodes.frame.textContent = view.frame == null ? "Pending" : `Frame ${view.frame}`;
    if (view.image) {
      updatePreviewImage(nodes.image, view.image);
      nodes.image.hidden = false;
      nodes.waiting.hidden = true;
    }
  }
}

function hasCarlaView() {
  return (
    state?.city === "Town12" || Boolean(state?.visualization?.camera_enabled)
  );
}

function setWorkspaceTab(name) {
  workspaceTab = name === "carla" && hasCarlaView() ? "carla" : "network";
  for (const tab of ["network", "carla"]) {
    const selected = tab === workspaceTab;
    $(tab + "Tab").setAttribute("aria-selected", String(selected));
    $(tab + "Tab").tabIndex = selected ? 0 : -1;
    $(tab + "Panel").hidden = !selected;
  }
  $("networkFitControls").hidden = workspaceTab !== "network";
  clearTimeout(carlaTimer);
  if (workspaceTab === "carla") refreshCarlaPreview();
  else draw();
}

async function refreshCarlaPreview() {
  if (workspaceTab !== "carla" || document.hidden || carlaInFlight) return;
  carlaInFlight = true;
  const selectionRevision = carlaSelectionRevision;
  try {
    const suffix =
      carlaFrame === null ? "" : `?after=${encodeURIComponent(carlaFrame)}`;
    const preview = await api("/api/carla" + suffix);
    if (workspaceTab !== "carla" || selectionRevision !== carlaSelectionRevision) return;
    $("carlaMessage").textContent = preview.message;
    $("carlaFrame").textContent =
      preview.frame == null
        ? "CARLA camera"
        : `CARLA frame ${preview.frame} \u00b7 ${preview.camera_mode === "fixed" || preview.selected_vehicle == null ? "Route overview" : "Following bus " + preview.selected_vehicle}`;
    renderBusCameras(preview);
    if (preview.image) {
      updatePreviewImage($("carlaImage"), preview.image);
      $("carlaImage").hidden = false;
    }
    carlaFrame = preview.cursor ?? preview.frame ?? null;
  } catch (error) {
    $("carlaMessage").textContent = `Camera unavailable: ${error.message}`;
  } finally {
    carlaInFlight = false;
    if (workspaceTab === "carla" && !document.hidden)
      carlaTimer = setTimeout(refreshCarlaPreview, 5000);
  }
}

for (const [index, tab] of ["network", "carla"].entries()) {
  $(tab + "Tab").onclick = () => setWorkspaceTab(tab);
  $(tab + "Tab").onkeydown = (event) => {
    if (
      !["ArrowLeft", "ArrowRight", "Home", "End"].includes(event.key) ||
      !hasCarlaView()
    )
      return;
    event.preventDefault();
    const next =
      event.key === "Home"
        ? "network"
        : event.key === "End"
          ? "carla"
          : ["carla", "network"][index];
    setWorkspaceTab(next);
    $(next + "Tab").focus();
  };
}
document.addEventListener("visibilitychange", () => {
  clearTimeout(carlaTimer);
  if (!document.hidden && workspaceTab === "carla") refreshCarlaPreview();
});

// Simulation controls --------------------------------------------------------
// Apply creates zones, routes, bus runs, and taxis through TransitService.deploy.
$("deploy").onclick = () =>
  action(async () => {
    await savePlan();
    state = await api("/api/deploy", {
      taxi_count: Number($("taxiCount").value),
    });
    plan = { stops: state.stops, lines: state.lines };
    renderState();
    notice(
      state.mode === "preview"
        ? "Plan applied in preview. Advancing previews demand only; service scores require METS-R."
        : "Plan applied. Advance the simulator to generate demand and run service.",
    );
  });

// Advance requests simulation seconds; the backend converts them into SIM ticks.
async function advance() {
  state = await api("/api/step", {
    seconds: Number($("stepSeconds").value),
    auto_dispatch: $("autoDispatch").checked,
  });
  renderState();
  // Fetch the frame for this completed batch; the timer covers long advances.
  if (workspaceTab === "carla") {
    clearTimeout(carlaTimer);
    await refreshCarlaPreview();
  }
}

// Continuous mode awaits each step. Pause prevents the next request after the
// current step finishes; it does not cancel an in-flight simulator operation.
$("step").onclick = () => action(advance);
$("run").onclick = async () => {
  if (running) {
    running = false;
    renderControls();
    return;
  }
  if (busy) return;
  running = true;
  while (running) {
    await action(advance);
    if (running) await new Promise((resolve) => setTimeout(resolve, 250));
  }
  renderControls();
};

// Dispatch assigns pending taxi requests; refresh queries state without stepping.
$("dispatch").onclick = () =>
  action(async () => {
    state = await api("/api/dispatch", {});
    renderState();
  });
$("refresh").onclick = () =>
  action(async () => {
    state = await api("/api/refresh", {});
    renderState();
  });

// Selection can remain responsive during a step: the backend uses its cached
// fleet snapshot and forwards selection to an optional external visualizer.
$("vehicle").onchange = async () => {
  const revision = ++carlaSelectionRevision;
  const vehicleId = $("vehicle").value === "" ? null : Number($("vehicle").value);
  carlaFrame = null;
  renderBusCameras({available: true, selected_vehicle: vehicleId});
  try {
    const result = await api("/api/select_vehicle", {
      vehicle_id: vehicleId,
    });
    if (revision !== carlaSelectionRevision) return;
    ++carlaSelectionRevision;
    state.selected_vehicle = result.selected_vehicle;
    draw();
    clearTimeout(carlaTimer);
    if (workspaceTab === "carla") await refreshCarlaPreview();
  } catch (error) {
    notice(error.message, true);
  }
};

// Dashboard rendering --------------------------------------------------------
// Freeze plan editing once deployment starts, including partial deployments,
// since retrying creation commands could duplicate service in the simulator.
function renderControls() {
  if (!state) return;
  for (const id of [
    "updateStop",
    "removeStop",
    "newStop",
    "newLine",
    "updateLine",
    "removeLine",
    "addMode",
    "planFile",
    "lineStopPicker",
    "taxiCount",
    "lineName",
    "lineBuses",
    "lineHeadway",
    "lineRuns",
    "stopName",
    "stopRoad",
    "stopX",
    "stopY",
  ]) {
    $(id).disabled = busy || state.deployment_started;
  }
  for (const id of [
    "uniform",
    "demandFile",
    "demandInterval",
    "busDemand",
    "taxiDemand",
    "demandSeed",
    "maxWait",
  ]) {
    $(id).disabled = busy || state.demand_started;
  }
  $("deploy").disabled = busy || state.deployment_started;
  for (const id of ["step", "dispatch"]) {
    $(id).disabled = busy || !state.deployed;
  }
  $("run").disabled = !state.deployed || (busy && !running);
  $("run").textContent = running ? "Pause after this step" : "Run continuously";
  $("refresh").disabled = busy;
  $("vehicle").disabled = false;
  updateOrderControls();
}

// Keep unavailable metrics distinct from zero. Unicode escapes preserve the
// intended punctuation even when an editor uses a different source encoding.
const show = (value, digits = 0) =>
  value === null || value === undefined
    ? "\u2014"
    : Number(value).toLocaleString(undefined, {
        maximumFractionDigits: digits,
      });

// Paint a server snapshot into labels, metrics, selectors, and both canvases.
// Passenger outcomes and score history are calculated by the Python backend.
function renderState() {
  $("carlaTab").hidden = !hasCarlaView();
  $("city").textContent = state.city;
  document.title = `${state.city} Transit Studio \u00b7 METS-R`;
  $("mode").textContent =
    state.mode === "preview"
      ? "PREVIEW \u00b7 no service simulation"
      : "LIVE \u00b7 METS-R SIM";
  const time = Math.floor(state.seconds || 0);
  $("clock").textContent =
    `${String(Math.floor(time / 60)).padStart(2, "0")}:${String(time % 60).padStart(2, "0")}`;
  $("networkLabel").textContent = state.network_label;
  const d = state.demand;
  const totals = d.mode === "uniform" ? uniformDemandTotals(d, state) : null;
  $("demandLabel").textContent = totals
    ? `Active: ${totals.sampled ? "expected " : ""}${demandRate(totals.requests)} requests and ${demandRate(totals.passengers)} passengers every ${totals.interval}s.` +
      (totals.sampled ? ` Seed ${totals.seed}.` : "")
    : `Active: custom schedule with ${d.events?.length || 0} demand events.`;
  const m = state.metrics || {};
  if (totals && state.demand_started) {
    // Count processed intervals on the server: sampled requests cannot tell us
    // how many batches ran, and an entire low-demand batch can produce zero.
    const batches = state.demand_batches || 0;
    $("demandLabel").textContent += totals.sampled
      ? ` ${show(batches)} batches; sampled ${show(m.generated_requests || 0)} requests / ${show(m.generated_passengers || 0)} passengers.`
      : ` ${show(batches)} batches \u00d7 ${show(totals.requests)} = ${show(m.generated_requests || 0)} requests generated.`;
  }
  $("generatedRequests").textContent = show(m.generated_requests || 0);
  $("generated").textContent = show(m.generated_passengers || 0);
  $("completed").textContent = show(m.completed_passengers);
  $("waiting").textContent = show(m.pending_passengers || 0);
  $("abandoned").textContent = show(m.abandoned_passengers);
  $("score").textContent =
    m.service_percent == null ? "\u2014" : `${show(m.service_percent, 1)}%`;
  $("wait").textContent = show(m.mean_pending_wait_seconds, 1);
  const taxis = state.taxis?.taxis || [];
  const mappedTaxis = taxis.filter(
    (taxi) => Number.isFinite(taxi.x) && Number.isFinite(taxi.y),
  ).length;
  const availableTaxis = Object.values(
    state.taxis?.availableTaxiSummary || {},
  ).reduce((sum, count) => sum + count, 0);
  $("fleetSummary").textContent =
    state.mode === "preview"
      ? "Preview: vehicles appear when connected to a live simulator."
      : `${state.buses?.length || 0} buses \u00b7 ${taxis.length} taxis (${mappedTaxis} mapped) \u00b7 ` +
        `${availableTaxis} available \u00b7 ${taxis.filter((taxi) => taxi.state === 6).length} picking up \u00b7 ` +
        `${taxis.filter((taxi) => taxi.state === 1).length} carrying passengers`;
  $("metricNote").textContent =
    state.mode === "preview"
      ? "Preview counts demand only. Completed, abandoned and service scores remain unavailable until connected to METS-R."
      : "Passenger outcomes come from METS-R zone counters. Pending wait is averaged over waiting requests; unfinished trips are not counted as completed.";
  $("vehicle").replaceChildren(
    option("", "Network overview"),
    ...(state.buses || []).map((b) =>
      option(b.busId, `Bus ${b.busId} \u00b7 ${b.routeName || "idle"}`),
    ),
  );
  $("vehicle").value = state.selected_vehicle ?? "";
  if (state.visualization) {
    const v = state.visualization;
    $("visualizer").textContent = v.status || v.mode || "CARLA visualization";
    $("visualizerDetail").textContent = Object.entries(v)
      .filter(([k]) => !["status", "mode"].includes(k))
      .map(
        ([k, value]) =>
          `${k.replaceAll("_", " ")}: ${typeof value === "object" ? JSON.stringify(value) : value}`,
      )
      .join(" \u00b7 ");
  }
  // Adopt live stop counts while preserving any pending local plan edits.
  if (state.deployed && !dirty) {
    plan.stops = state.stops;
    plan.lines = state.lines;
  }
  if (state.deployment_started)
    $("runHint").textContent = state.deployed
      ? "Plan applied. Pause leaves the simulation at its current tick. Restart with a fresh simulator to compare a new plan."
      : "Plan application stopped after a simulator error. Restart with a fresh simulator before retrying.";
  renderControls();
  renderDemandEstimate();
  draw();
  drawChart();
}

// Map coordinates and viewport -----------------------------------------------
// Network/stop coordinates use projected SUMO meters with netOffset removed.
// Canvas positions use CSS pixels with Y pointing down; these transforms invert
// that axis and apply the viewport center and zoom in opposite directions.
function screen(point) {
  return [
    (point[0] - view.x) * view.scale + canvas.clientWidth / 2,
    canvas.clientHeight / 2 - (point[1] - view.y) * view.scale,
  ];
}

function world(x, y) {
  return [
    (x - canvas.clientWidth / 2) / view.scale + view.x,
    (canvas.clientHeight / 2 - y) / view.scale + view.y,
  ];
}

// Scale the backing buffer for sharp output while drawing in CSS pixel units.
function resizeCanvas(element) {
  const dpr = window.devicePixelRatio || 1;
  element.width = Math.round(element.clientWidth * dpr);
  element.height = Math.round(element.clientHeight * dpr);
  element.getContext("2d").setTransform(dpr, 0, 0, dpr, 0, 0);
}

// Fit all network geometry, leaving padding around the road bounds.
function fit() {
  const points = roads.flatMap((r) => r.shape);
  if (!points.length) return;
  let minX = Infinity,
    minY = Infinity,
    maxX = -Infinity,
    maxY = -Infinity;
  for (const [x, y] of points) {
    minX = Math.min(x, minX);
    maxX = Math.max(x, maxX);
    minY = Math.min(y, minY);
    maxY = Math.max(y, maxY);
  }
  view = {
    x: (minX + maxX) / 2,
    y: (minY + maxY) / 2,
    scale: Math.min(
      (canvas.clientWidth - 90) / Math.max(1, maxX - minX),
      (canvas.clientHeight - 100) / Math.max(1, maxY - minY),
    ),
  };
  draw();
}

// Focus on planned stops; a minimum span avoids excessive zoom for close stops.
function fitStops() {
  if (!plan.stops.length) {
    fit();
    return;
  }
  const xs = plan.stops.map((s) => s.x),
    ys = plan.stops.map((s) => s.y);
  view = {
    x: (Math.min(...xs) + Math.max(...xs)) / 2,
    y: (Math.min(...ys) + Math.max(...ys)) / 2,
    scale: Math.min(
      (canvas.clientWidth - 140) /
        Math.max(300, Math.max(...xs) - Math.min(...xs)),
      (canvas.clientHeight - 150) /
        Math.max(300, Math.max(...ys) - Math.min(...ys)),
    ),
  };
  draw();
}

// Network map renderer -------------------------------------------------------
// Draw layers in order: roads, planned routes, stops, live taxis, live buses.
// Rendering uses in-memory geometry/state and makes no simulator requests.
function draw() {
  if (!plan || $("networkPanel").hidden) return;
  resizeCanvas(canvas);
  ctx.clearRect(0, 0, canvas.clientWidth, canvas.clientHeight);
  ctx.strokeStyle = "#bacbd0";
  ctx.lineWidth = 1;
  ctx.beginPath();
  for (const road of roads) {
    road.shape.forEach((p, i) => {
      const q = screen(p);
      i ? ctx.lineTo(...q) : ctx.moveTo(...q);
    });
  }
  ctx.stroke();
  // Solid segments show imported reference links. Start a new subpath for each
  // road: the source links are not a continuous, directed driving itinerary.
  // Dashed lines show edited stop sequences. METS-R calculates driven paths.
  plan.lines.forEach((line, index) => {
    const stops = line.stops
      .map((id) => plan.stops.find((s) => s.id === id))
      .filter(Boolean);
    ctx.strokeStyle = palette[index % palette.length];
    ctx.lineWidth = 3;
    const referenceRoads = Array.isArray(line.route_links)
      ? line.route_links.map((id) => roadIndex.get(id)).filter(Boolean)
      : [];
    ctx.setLineDash(referenceRoads.length ? [] : [8, 5]);
    ctx.beginPath();
    if (referenceRoads.length) {
      referenceRoads.forEach((road) => {
        road.shape.forEach((point, i) => {
          const p = screen(point);
          i ? ctx.lineTo(...p) : ctx.moveTo(...p);
        });
      });
    } else {
      stops.forEach((s, i) => {
        const p = screen([s.x, s.y]);
        i ? ctx.lineTo(...p) : ctx.moveTo(...p);
      });
    }
    ctx.stroke();
    ctx.setLineDash([]);
  });
  for (const stop of plan.stops) {
    const [x, y] = screen([stop.x, stop.y]);
    ctx.beginPath();
    ctx.arc(x, y, selectedStop === stop.id ? 8 : 6, 0, Math.PI * 2);
    ctx.fillStyle = "white";
    ctx.fill();
    ctx.lineWidth = 3;
    ctx.strokeStyle = selectedStop === stop.id ? "#d65b38" : "#176d82";
    ctx.stroke();
  }
  // Draw taxis above stops so parked taxis remain visible. Real positions can
  // overlap; fleet counts report all vehicles without inventing map locations.
  for (const taxi of state?.taxis?.taxis || []) {
    if (!Number.isFinite(taxi.x) || !Number.isFinite(taxi.y)) continue;
    const [x, y] = screen([taxi.x, taxi.y]);
    ctx.beginPath();
    ctx.arc(x, y, 3.5, 0, Math.PI * 2);
    ctx.fillStyle = "#27805b";
    ctx.fill();
    ctx.lineWidth = 0.8;
    ctx.strokeStyle = "white";
    ctx.stroke();
  }
  // Bus coordinates come from the backend's transformed query_vehicle results.
  for (const bus of state?.buses || []) {
    if (!Number.isFinite(bus.x) || !Number.isFinite(bus.y)) continue;
    const [x, y] = screen([bus.x, bus.y]);
    ctx.fillStyle =
      bus.busId === state.selected_vehicle ? "#8c2e19" : "#d65b38";
    ctx.fillRect(x - 5, y - 5, 10, 10);
  }
  drawStopLabels();
}

// Keep all stop markers, but suppress colliding labels at small scales. The
// selected stop gets first priority; clicking any marker reveals its details.
function drawStopLabels() {
  const occupied = [];
  const ordered = [...plan.stops].sort(
    (a, b) => Number(b.id === selectedStop) - Number(a.id === selectedStop),
  );
  ctx.font = "600 13px Segoe UI";
  for (const stop of ordered) {
    const [x, y] = screen([stop.x, stop.y]);
    if (x < 0 || y < 0 || x > canvas.clientWidth || y > canvas.clientHeight)
      continue;
    const fullLabel = `${stop.name}${stop.waiting ? ` \u00b7 ${stop.waiting} waiting` : ""}`;
    let label = fullLabel;
    const maxWidth = Math.min(240, canvas.clientWidth - 32);
    while (
      label.length > 4 &&
      ctx.measureText(label + "\u2026").width > maxWidth
    ) {
      label = label.slice(0, -1);
    }
    if (label !== fullLabel) label += "\u2026";
    const width = ctx.measureText(label).width;
    const left = Math.max(
      8,
      x + 12 + width > canvas.clientWidth - 8 ? x - width - 12 : x + 12,
    );
    const baseline = y < 28 ? y + 24 : y - 10;
    const box = {
      left,
      right: left + width,
      top: baseline - 14,
      bottom: baseline + 4,
    };
    if (
      occupied.some(
        (other) =>
          box.left < other.right + 6 &&
          box.right + 6 > other.left &&
          box.top < other.bottom + 3 &&
          box.bottom + 3 > other.top,
      )
    )
      continue;
    occupied.push(box);
    ctx.lineWidth = 4;
    ctx.strokeStyle = "white";
    ctx.strokeText(label, left, baseline);
    ctx.fillStyle = "#17323d";
    ctx.fillText(label, left, baseline);
  }
}

// Performance chart renderer -------------------------------------------------
// Plot backend history against elapsed simulation seconds using shared axes.
// Missing outcomes (such as preview completions) are skipped instead of zeroed.
function drawChart() {
  const c = $("chart");
  resizeCanvas(c);
  const g = c.getContext("2d"),
    w = c.clientWidth,
    h = c.clientHeight;
  g.clearRect(0, 0, w, h);
  const rows = state.history || [];
  if (!rows.length) return;
  const maxX = Math.max(1, ...rows.map((r) => r.seconds)),
    maxY = Math.max(1, ...rows.map((r) => r.generated_passengers || 0));
  g.strokeStyle = "#d8e2e4";
  g.beginPath();
  g.moveTo(35, 15);
  g.lineTo(35, h - 25);
  g.lineTo(w - 15, h - 25);
  g.stroke();
  [
    ["generated_passengers", "#176d82"],
    ["pending_passengers", "#d65b38"],
    ["completed_passengers", "#27805b"],
  ].forEach(([key, color]) => {
    g.strokeStyle = color;
    g.lineWidth = 2;
    g.beginPath();
    let started = false;
    for (const row of rows) {
      if (row[key] == null) continue;
      const x = 35 + (row.seconds / maxX) * (w - 55),
        y = h - 25 - (row[key] / maxY) * (h - 45);
      started ? g.lineTo(x, y) : g.moveTo(x, y);
      started = true;
    }
    g.stroke();
  });
  g.fillStyle = "#617881";
  g.font = "12px Segoe UI";
  g.fillText(String(maxY), 3, 20);
  g.fillText("0", 15, h - 22);
  g.fillText(`${show(maxX)} seconds`, w - 110, h - 5);
}

// Map interaction ------------------------------------------------------------
// Capture pointer movement for panning; a small threshold distinguishes a drag
// from a click that selects a stop or adds one when Add stops mode is enabled.
let drag = null;
canvas.onpointerdown = (e) => {
  canvas.setPointerCapture(e.pointerId);
  drag = {
    x: e.offsetX,
    y: e.offsetY,
    startX: e.offsetX,
    startY: e.offsetY,
    moved: false,
  };
};
canvas.onpointermove = (e) => {
  if (!drag) return;
  if (Math.abs(e.offsetX - drag.startX) + Math.abs(e.offsetY - drag.startY) > 5)
    drag.moved = true;
  if (drag.moved) {
    view.x -= (e.offsetX - drag.x) / view.scale;
    view.y += (e.offsetY - drag.y) / view.scale;
    draw();
  }
  drag.x = e.offsetX;
  drag.y = e.offsetY;
};

// Prefer selecting an existing stop before treating a click as a new location.
canvas.onpointerup = (e) => {
  if (!drag) return;
  const moved = drag.moved;
  drag = null;
  if (moved) return;
  const found = plan.stops.find((s) => {
    const p = screen([s.x, s.y]);
    return Math.hypot(p[0] - e.offsetX, p[1] - e.offsetY) < 12;
  });
  if (found) {
    selectedStop = found.id;
    $("stopSelect").value = selectedStop;
    fillStop();
    setEditorTab("stops");
    return;
  }
  if (!$("addMode").checked || state.deployment_started) return;
  const point = world(e.offsetX, e.offsetY);
  let best = null,
    distance = Infinity;
  // Project onto each road segment, clamp to its endpoints, and keep the nearest
  // point among eligible roads. Boundary/dead-end roads remain visible, but the
  // backend marks them ineligible when incoming or outgoing connections are absent.
  for (const road of roads) {
    if (!road.stop_eligible) continue;
    for (let i = 1; i < road.shape.length; i++) {
      const a = road.shape[i - 1],
        b = road.shape[i],
        dx = b[0] - a[0],
        dy = b[1] - a[1];
      const t = Math.max(
        0,
        Math.min(
          1,
          ((point[0] - a[0]) * dx + (point[1] - a[1]) * dy) /
            (dx * dx + dy * dy || 1),
        ),
      );
      const q = [a[0] + t * dx, a[1] + t * dy],
        dist = Math.hypot(q[0] - point[0], q[1] - point[1]);
      if (dist < distance) {
        distance = dist;
        best = { road, q };
      }
    }
  }
  if (best) {
    selectedStop = nextId("stop", plan.stops);
    plan.stops.push({
      id: selectedStop,
      name: `Stop ${plan.stops.length + 1}`,
      road_id: best.road.id,
      x: best.q[0],
      y: best.q[1],
    });
    markDirty();
    refreshEditors();
    setEditorTab("stops");
  } else {
    notice(
      "No road with both incoming and outgoing connections is available.",
      true,
    );
  }
};

// Zoom around the cursor by keeping its world coordinate fixed as scale changes.
canvas.addEventListener(
  "wheel",
  (e) => {
    e.preventDefault();
    const before = world(e.offsetX, e.offsetY);
    view.scale = Math.max(
      0.00001,
      Math.min(50, view.scale * Math.exp(-e.deltaY * 0.001)),
    );
    const after = world(e.offsetX, e.offsetY);
    view.x += before[0] - after[0];
    view.y += before[1] - after[1];
    draw();
  },
  { passive: false },
);

// Fit buttons and browser resizing update the viewport/canvases locally.
$("fit").onclick = fit;
$("fitStops").onclick = fitStops;
window.addEventListener("resize", () => {
  draw();
  drawChart();
});

// Startup --------------------------------------------------------------------
// Fetch the initial state and static road geometry together, initialize editors,
// and frame the planned stops. Later simulation actions return updated state.
(async () => {
  try {
    [state, { roads }] = await Promise.all([
      api("/api/state"),
      api("/api/network"),
    ]);
    roadIndex = new Map(roads.map((road) => [road.id, road]));
    $("taxiCount").value = state.default_taxi_count ?? 300;
    $("stepSeconds").value = state.refresh_interval_seconds ?? 30;
    plan = { stops: state.stops, lines: state.lines };
    fillDemandFields();
    refreshEditors();
    renderState();
    fitStops();
    notice(
      state.mode === "preview"
        ? "Preview mode: edit your plan and inspect demand without starting a simulator. Service performance requires a live METS-R connection."
        : state.deployed
          ? "Connected to METS-R. Your applied experiment is loaded. Advance or run to continue the simulation."
          : "Connected to METS-R. Review the starter stops and line, then apply your plan.",
    );
  } catch (error) {
    notice(error.message, true);
  }
})();
