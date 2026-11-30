"use strict";

// Exercise the actual browser handlers with a minimal DOM, without a server.
const assert = require("node:assert/strict");
const fs = require("node:fs");
const test = require("node:test");
const vm = require("node:vm");

const source = fs.readFileSync("demo/transit_dashboard/web/app.js", "utf8");

function dashboard(roads, initialState) {
  const nodes = new Map();
  const drawing = new Proxy(
    { calls: [], measureText: (text) => ({ width: String(text).length * 7 }) },
    {
      get(target, key) {
        if (key in target) return target[key];
        return (...args) =>
          target.calls.push({
            method: key,
            args,
            color: target.strokeStyle,
          });
      },
    },
  );
  function element() {
    return {
      value: "",
      textContent: "",
      clientWidth: 100,
      clientHeight: 100,
      scrollTop: 0,
      children: [],
      attributes: {},
      getContext: () => drawing,
      replaceChildren(...children) {
        this.children = children;
      },
      append(...children) {
        this.children.push(...children);
      },
      setAttribute(name, value) {
        this.attributes[name] = value;
      },
      focus() {},
      addEventListener() {},
      setPointerCapture() {},
    };
  }
  const context = vm.createContext({
    document: {
      addEventListener() {},
      getElementById(id) {
        if (!nodes.has(id)) nodes.set(id, element());
        return nodes.get(id);
      },
      createElement: element,
      createTextNode: (text) => ({ textContent: text }),
    },
    window: { devicePixelRatio: 1, addEventListener() {} },
    setTimeout: () => 1,
    clearTimeout() {},
    updatePreviewImage: (image, source) => {
      image.src = source;
    },
    // Leave bootstrap pending; test fixtures supply state without network I/O.
    fetch: initialState
      ? async (path) => ({
          ok: true,
          json: async () => path === "/api/state" ? initialState : { roads },
        })
      : () => new Promise(() => {}),
    fixtureRoads: roads,
    fixtureDrawing: drawing,
  });
  vm.runInContext(source, context);
  vm.runInContext(
    `state = {deployment_started: false, buses: []};
     plan = {stops: [], lines: []};
     roads = fixtureRoads;
     roadIndex = new Map(roads.map((road) => [road.id, road]));
     $("addMode").checked = true;`,
    context,
  );
  return (code) => vm.runInContext(code, context);
}

function clickMap(run) {
  run(`canvas.onpointerdown({pointerId: 1, offsetX: 50, offsetY: 50});
       canvas.onpointerup({offsetX: 50, offsetY: 50});`);
}

const roads = [
  {
    id: "no-incoming",
    shape: [
      [0, -10],
      [0, 10],
    ],
    stop_eligible: false,
  },
  {
    id: "no-outgoing",
    shape: [
      [1, -10],
      [1, 10],
    ],
    stop_eligible: false,
  },
  {
    id: "connected",
    shape: [
      [4, -10],
      [4, 10],
    ],
    stop_eligible: true,
  },
];

test("map snapping skips closer ineligible roads", () => {
  const run = dashboard(roads);
  clickMap(run);
  assert.equal(run("plan.stops.length"), 1);
  assert.equal(run("plan.stops[0].road_id"), "connected");
  assert.equal(run("plan.stops[0].x"), 4);
  assert.equal(run("plan.stops[0].y"), 0);
  assert.equal(run("roads.length"), 3); // Other roads remain available for drawing.
});

test("no eligible road leaves the plan unchanged and explains why", () => {
  const run = dashboard(roads.slice(0, 2));
  clickMap(run);
  assert.equal(run("plan.stops.length"), 0);
  assert.match(run('$("notice").textContent'), /both incoming and outgoing/);
  assert.equal(run('$("notice").className'), "error");
});

test("manual road IDs follow the same eligibility rule", () => {
  const run = dashboard(roads);
  for (const road of roads.slice(0, 2)) {
    run(`$("stopRoad").value = ${JSON.stringify(road.id)};`);
    assert.throws(
      () => run('stopFromFields("stop-1")'),
      /both incoming and outgoing/,
    );
  }
  run(
    '$("stopRoad").value = "connected"; $("stopX").value = "4"; $("stopY").value = "0";',
  );
  assert.equal(run('stopFromFields("stop-1").road_id'), "connected");
});

function referencePlan(run) {
  run(`plan = {
    stops: [
      {id: "stop-1", name: "First", road_id: "connected", x: 4, y: 0},
      {id: "stop-2", name: "Second", road_id: "connected", x: 4, y: 5}
    ],
    lines: [{id: "source-route", name: "Reference", stops: ["stop-1", "stop-2"],
      buses: 2, headway_seconds: 600, runs: 12,
      route_links: ["connected", "no-incoming"]}]
  }; refreshEditors();`);
}

test("reference roads render as separate segments without invented connections", () => {
  const run = dashboard(roads);
  referencePlan(run);
  run("fixtureDrawing.calls.length = 0; draw();");
  const path = JSON.parse(
    run(`JSON.stringify(fixtureDrawing.calls.filter(
    (c) => c.color === palette[0] && ["moveTo", "lineTo"].includes(c.method)
  ))`),
  );
  assert.deepEqual(
    path.map((c) => c.method),
    ["moveTo", "lineTo", "moveTo", "lineTo"],
  );
  assert.deepEqual(
    path.map((c) => c.args),
    [
      [54, 60],
      [54, 40],
      [50, 60],
      [50, 40],
    ],
  );
});

test("renaming a stop preserves its reference route; moving it clears the route", async () => {
  const run = dashboard(roads);
  referencePlan(run);
  run('$("stopName").value = "Renamed";');
  await run('$("updateStop").onclick();');
  assert.equal(run("plan.stops[0].name"), "Renamed");
  assert.equal(run("plan.lines[0].route_links.length"), 2);
  run('$("stopY").value = "2";');
  await run('$("updateStop").onclick();');
  assert.equal(run("plan.stops[0].y"), 2);
  assert.equal(run("plan.lines[0].route_links"), undefined);
});

test("schedule edits keep the reference route; stop reordering clears it", async () => {
  const run = dashboard(roads);
  referencePlan(run);
  run('$("lineHeadway").value = "900";');
  await run('$("updateLine").onclick();');
  assert.equal(run("plan.lines[0].headway_seconds"), 900);
  assert.equal(run("plan.lines[0].route_links.length"), 2);
  run("draftOrder.reverse();");
  await run('$("updateLine").onclick();');
  assert.equal(run("plan.lines[0].stops[0]"), "stop-2");
  assert.equal(run("plan.lines[0].route_links"), undefined);
});

test("removing a route stop clears its reference path", () => {
  const run = dashboard(roads);
  referencePlan(run);
  run('$("removeStop").onclick();');
  assert.equal(run("plan.stops.length"), 1);
  assert.equal(run("plan.lines[0].route_links"), undefined);
});

test("hundreds of taxis draw at simulator positions and skip missing coordinates", () => {
  const run = dashboard(roads);
  run(`state.taxis = {taxis: Array.from({length: 300}, (_, i) =>
    ({taxiId: i, x: i, y: 2 * i, state: 6}))};
    state.taxis.taxis.push({taxiId: 999}, {taxiId: 998, x: null, y: null});
    state.buses = [{busId: 500, x: 10, y: 20}];
    fixtureDrawing.calls.length = 0; draw();`);
  const points = JSON.parse(
    run(`JSON.stringify(fixtureDrawing.calls.filter(
    (c) => c.method === "arc"
  ).map((c) => c.args))`),
  );
  assert.equal(points.length, 300);
  assert.deepEqual(points[0].slice(0, 3), [50, 50, 3.5]);
  assert.deepEqual(points[299].slice(0, 3), [349, -548, 3.5]);
  assert.equal(
    run('fixtureDrawing.calls.filter((c) => c.method === "fillRect").length'),
    1,
  );
});

test("fleet summary reports taxi availability and activity from the snapshot", () => {
  const run = dashboard(roads);
  run(`state = {mode: "live", demand: {mode: "events", events: []}, buses: [],
    taxis: {taxis: [{taxiId: 1, state: 6, x: 10, y: 10},
                   {taxiId: 2, state: 1, x: 20, y: 20},
                   {taxiId: 3, state: 0}], availableTaxiSummary: {"1": 1}}};
    renderState();`);
  assert.match(run('$("fleetSummary").textContent'), /3 taxis \(2 mapped\)/);
  assert.match(run('$("fleetSummary").textContent'), /1 available/);
  assert.match(run('$("fleetSummary").textContent'), /1 picking up/);
  assert.match(run('$("fleetSummary").textContent'), /1 carrying passengers/);
});

function eighteenStops(run) {
  run(`plan = {stops: Array.from({length: 18}, (_, i) =>
    ({id: "s" + i, name: "Stop " + (i + 1), road_id: "connected", x: i, y: i})), lines: []};
    plan.lines = [{id: "line-1", name: "Birmingham", stops: plan.stops.map((s) => s.id)}];
    state = {...state, stops: plan.stops, lines: plan.lines, step_size: 0.2,
      demand: {mode: "uniform", interval_seconds: 60, bus_passengers_per_od: 1,
        taxi_passengers_per_od: 1, max_wait_seconds: 600}};
    fillDemandFields(); refreshEditors();`);
}

test("18 stops show 459 requests per interval and explain the 9639 total", () => {
  const run = dashboard(roads);
  eighteenStops(run);
  assert.equal(run('$("demandRequests").textContent'), "459");
  assert.equal(run('$("demandPassengers").textContent'), "459");
  assert.match(
    run('$("demandBreakdown").textContent'),
    /153 bus \+ 306 taxi requests/,
  );
  assert.match(run('$("demandHourly").textContent'), /27,540 requests/);
  run(`state.seconds = 1230; state.demand_started = true; state.demand_batches = 21;
    state.metrics = {generated_requests: 9639, generated_passengers: 9639}; renderState();`);
  assert.match(run('$("demandLabel").textContent'), /21 batches.*459.*9,639/);
  assert.equal(run('$("generatedRequests").textContent'), "9,639");
  assert.equal(run('$("busDemand").disabled'), true);
});

test("larger parties change passenger totals without multiplying requests", () => {
  const run = dashboard(roads);
  eighteenStops(run);
  run(
    '$("busDemand").value = "2"; $("taxiDemand").value = "3"; renderDemandEstimate();',
  );
  assert.equal(run('$("demandRequests").textContent'), "459");
  assert.equal(run('$("demandPassengers").textContent'), "1,224");
  run('$("taxiDemand").value = "0"; renderDemandEstimate();');
  assert.equal(run('$("demandRequests").textContent'), "153");
  assert.equal(run('$("demandPassengers").textContent'), "306");
  run('$("demandInterval").value = ""; renderDemandEstimate();');
  assert.equal(run('$("demandRequests").textContent'), "\u2014");
});

test("shared forward pairs across lines count only once", () => {
  const run = dashboard(roads);
  eighteenStops(run);
  run(
    'plan.lines.push({...plan.lines[0], id: "line-2"}); renderDemandEstimate();',
  );
  assert.equal(run('$("demandRequests").textContent'), "459");
});

test("fractional rates show expectations and keep sampled totals separate", () => {
  const run = dashboard(roads);
  eighteenStops(run);
  run(`$("busDemand").value = "0.25"; $("taxiDemand").value = "0.1";
    $("demandSeed").value = "17"; renderDemandEstimate();`);
  assert.equal(run('$("demandRequests").textContent'), "68.85");
  assert.equal(run('$("demandPassengers").textContent'), "68.85");
  assert.match(run('$("demandEstimateTitle").textContent'), /Expected/);
  assert.match(
    run('$("demandBreakdown").textContent'),
    /Expected: 38.25 bus \+ 30.6 taxi/,
  );
  assert.match(
    run('$("demandHourly").textContent'),
    /Expected hourly rate: 4,131/,
  );
  run(`state.demand = uniformDemandFromFields(); state.demand_started = true;
    state.demand_batches = 3; state.metrics = {generated_requests: 201, generated_passengers: 201}; renderState();`);
  assert.match(run('$("demandLabel").textContent'), /expected 68.85/);
  assert.match(
    run('$("demandLabel").textContent'),
    /Seed 17.*3 batches; sampled 201 requests/,
  );
  assert.doesNotMatch(run('$("demandLabel").textContent'), /\u00d7/);
  assert.equal(run('$("demandSeed").disabled'), true);
});

test("fractional parties above one keep requests distinct from passengers", () => {
  const run = dashboard(roads);
  eighteenStops(run);
  run(
    '$("busDemand").value = "1.25"; $("taxiDemand").value = "0"; renderDemandEstimate();',
  );
  assert.equal(run('$("demandRequests").textContent'), "153");
  assert.equal(run('$("demandPassengers").textContent'), "191.25");
  assert.match(run('$("demandEstimateTitle").textContent'), /Expected/);
});

test("sampling seed loads, validates, and stays in the demand payload", () => {
  const run = dashboard(roads);
  eighteenStops(run);
  run(
    "state.demand.seed = 0; state.demand.bus_passengers_per_od = 0.000001; fillDemandFields();",
  );
  assert.equal(run("uniformDemandFromFields().seed"), 0);
  run('$("taxiDemand").value = "0"; renderDemandEstimate();');
  assert.equal(run('$("demandRequests").textContent'), "0.000153");
  for (const seed of ["", "-1", "0.5", "4294967296"]) {
    run(
      `$("demandSeed").value = ${JSON.stringify(seed)}; renderDemandEstimate();`,
    );
    assert.equal(run('$("demandRequests").textContent'), "\u2014");
  }
  run('$("demandSeed").value = "4294967295"; renderDemandEstimate();');
  assert.equal(run("uniformDemandFromFields().seed"), 4294967295);
  assert.equal(run('$("demandRequests").textContent'), "0.000153");
});

test("empty sampled batches still appear in the active summary", () => {
  const run = dashboard(roads);
  eighteenStops(run);
  run(`state.demand.bus_passengers_per_od = 0.001; state.demand.taxi_passengers_per_od = 0;
    state.demand_started = true; state.demand_batches = 2;
    state.metrics = {generated_requests: 0, generated_passengers: 0}; renderState();`);
  assert.match(
    run('$("demandLabel").textContent'),
    /2 batches; sampled 0 requests \/ 0 passengers/,
  );
});

test("CARLA tab uses read-only previews and keeps the network view accessible", async () => {
  const run = dashboard(roads);
  eighteenStops(run);
  run(`state.city = "Town12"; renderState();
    cameraCalls = []; previewDelays = [];
    setTimeout = (callback, delay) => { previewDelays.push(delay); return 1; };
    fetch = async (path, options) => {
      cameraCalls.push({path, options});
      return {ok:true, json:async()=>({available:true,frame:17,selected_vehicle:7,
        image:"data:image/jpeg;base64,test",message:"Live frame"})};
    }; setWorkspaceTab("carla");`);
  // Wait for the shared asynchronous handler to finish its mocked HTTP read.
  await run("Promise.resolve().then(()=>Promise.resolve())");
  assert.equal(run('$("carlaTab").hidden'), false);
  assert.equal(run('$("networkPanel").hidden'), true);
  assert.equal(run('$("carlaPanel").hidden'), false);
  assert.equal(run('$("networkFitControls").hidden'), true);
  assert.match(run('$("carlaFrame").textContent'), /17.*Following bus 7/);
  assert.equal(run('$("carlaImage").src'), "data:image/jpeg;base64,test");
  assert.equal(run("cameraCalls[0].path"), "/api/carla");
  assert.equal(run("cameraCalls[0].options.method"), undefined);
  assert.equal(run("previewDelays[0]"), 5000);
  run('$("carlaTab").onkeydown({key:"ArrowLeft",preventDefault(){}})');
  assert.equal(run('$("networkPanel").hidden'), false);
  assert.equal(run('$("networkTab").attributes["aria-selected"]'), "true");
});

test("startup uses the demo refresh interval without overwriting later step edits", async () => {
  for (const interval of [5, 30]) {
    const run = dashboard(roads, {
      city: interval === 5 ? "Town12" : "Birmingham",
      mode: "preview", stops: [], lines: [], buses: [],
      refresh_interval_seconds: interval,
      demand: {mode: "events", events: []},
    });
    await new Promise(setImmediate);
    assert.equal(run('$("stepSeconds").value'), interval);
    run('$("stepSeconds").value = 12; renderState();');
    assert.equal(run('$("stepSeconds").value'), 12);
  }
});

test("six bus cameras retain paused frames and discard images when selection changes", () => {
  const run = dashboard(roads);
  run(`preview = {available:true, selected_vehicle:7, bus_cameras:{vehicle_id:7, generation:1,
    views:["front_left", "front", "front_right", "rear_left", "rear", "rear_right"].map(id =>
      ({id, label:id.replaceAll("_", " "), frame:12, image:"data:image/jpeg;base64," + id}))}};
    renderBusCameras(preview);`);
  assert.equal(run('$("busCameraGrid").children.length'), 6);
  assert.equal(run('busCameraNodes.get("rear").image.alt'), "Bus 7: rear");
  run(`previousImage = busCameraNodes.get("front").image;
    preview.bus_cameras.views.forEach(view => delete view.image);
    renderBusCameras(preview);`);
  assert.equal(run('busCameraNodes.get("front").image === previousImage'), true);
  assert.equal(run('busCameraNodes.get("front").image.src'), "data:image/jpeg;base64,front");
  run(`preview.selected_vehicle = 9; preview.bus_cameras.vehicle_id = 9;
    preview.bus_cameras.generation = 2;
    preview.bus_cameras.views.forEach(view => view.frame = null);
    renderBusCameras(preview);`);
  assert.equal(run('busCameraNodes.get("front").image === previousImage'), false);
  assert.equal(run('busCameraNodes.get("front").image.hidden'), true);
  assert.match(run('$("busCameraTitle").textContent'), /Bus 9/);
  run('renderBusCameras({available:true, selected_vehicle:null})');
  assert.equal(run('$("busCameraGrid").children.length'), 0);
  assert.match(run('$("busCameraMessage").textContent'), /Select a bus/);
});

test("CARLA polling forwards the multi-camera cursor and ignores a retired selection", async () => {
  const run = dashboard(roads);
  run(`state.city="Town12"; workspaceTab="carla"; cameraCalls=[];
    api=async path => {cameraCalls.push(path); return {available:true,frame:12,
      cursor:"12|1|front:12,rear:11",bus_cameras:{vehicle_id:7,generation:1,views:[]}};};`);
  await run("refreshCarlaPreview()");
  await run("refreshCarlaPreview()");
  assert.equal(run("cameraCalls[1]"), "/api/carla?after=12%7C1%7Cfront%3A12%2Crear%3A11");
  run(`api=()=>new Promise(resolve=>finishCamera=resolve);
    pendingCamera=refreshCarlaPreview();
    ++carlaSelectionRevision;
    renderBusCameras({available:true, selected_vehicle:9});
    finishCamera({available:true,selected_vehicle:7,
      bus_cameras:{vehicle_id:7,generation:1,views:[{id:"front", label:"Front", frame:12,image:"old"}]}});`);
  await run("pendingCamera");
  assert.equal(run('$("busCameraGrid").children.length'), 0);
  assert.doesNotMatch(run('$("busCameraTitle").textContent'), /Bus 7/);
});

test("completed CARLA advances fetch a new frame immediately", async () => {
  const run = dashboard(roads);
  eighteenStops(run);
  run(`state.city = "Town12"; workspaceTab = "carla";
    $("stepSeconds").value = 5; stepCalls = [];
    fetch = async (path, options) => {
      stepCalls.push({path, options});
      return {ok:true, json:async()=>path === "/api/step"
        ? {...state, seconds:5} : {available:true,frame:18,message:"Live frame"}};
    };`);
  await run("advance()");
  assert.equal(run("JSON.parse(stepCalls[0].options.body).seconds"), 5);
  assert.equal(run("stepCalls[1].path"), "/api/carla");
  assert.match(run('$("carlaFrame").textContent'), /18/);
});

test("Birmingham does not expose a CARLA tab", () => {
  const run = dashboard(roads);
  eighteenStops(run);
  run('state.city="Birmingham"; renderState(); setWorkspaceTab("carla");');
  assert.equal(run('$("carlaTab").hidden'), true);
  assert.equal(run('$("networkPanel").hidden'), false);
});

test("reorder buttons update draft order and lock after deployment", () => {
  const run = dashboard(roads);
  referencePlan(run);
  assert.equal(run("orderButtons[0].button.disabled"), true); // First cannot move up.
  run('$("lineStops").scrollTop = 45; orderButtons[1].button.onclick();');
  assert.equal(run("draftOrder[0]"), "stop-2");
  assert.equal(run('$("lineStops").scrollTop'), 45);
  assert.equal(run("plan.lines[0].stops[0]"), "stop-1"); // Update line commits it.
  run("state.deployment_started = true; renderControls();");
  assert.equal(run("orderButtons.every(({button}) => button.disabled)"), true);
  run("orderButtons[1].button.onclick();");
  assert.equal(run("draftOrder[0]"), "stop-2");
});

test("route and stop tabs switch with mouse and keyboard", () => {
  const run = dashboard(roads);
  run('$("stopsTab").onclick();');
  assert.equal(run('$("stopsPanel").hidden'), false);
  assert.equal(run('$("routesPanel").hidden'), true);
  assert.equal(run('$("stopsTab").attributes["aria-selected"]'), "true");
  run('$("stopsTab").onkeydown({key: "ArrowLeft", preventDefault() {}});');
  assert.equal(run('$("routesPanel").hidden'), false);
  assert.equal(run('$("routesTab").tabIndex'), 0);
});

test("dense map labels keep the selected stop and preserve every marker", () => {
  const run = dashboard(roads);
  eighteenStops(run);
  run('selectedStop = "s5"; fixtureDrawing.calls.length = 0; draw();');
  const labels = JSON.parse(
    run(`JSON.stringify(fixtureDrawing.calls.filter(
    (c) => c.method === "fillText"
  ).map((c) => c.args[0]))`),
  );
  assert.equal(labels[0], "Stop 6");
  assert.ok(labels.length < 18);
  assert.equal(
    run('fixtureDrawing.calls.filter((c) => c.method === "arc").length'),
    18,
  );
});
