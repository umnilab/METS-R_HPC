"""Local viewer behavior without network access or a running simulation.

JavaScript checks execute the patched viewer against a small component fixture;
they require Node.js, and skip when it is unavailable.
"""
import io
from http.client import RemoteDisconnected
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import call, patch
from urllib.parse import parse_qs, urlsplit


ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
from demo.scenic_dashboard.support import experiment_runner as scenic_runner
from utils.cosim_support import _patch_metsr_vis_script_for_tracr, prepare_local_metsr_vis


VIEWER_SOURCE = r"""
class Viewer {
  constructor() {
    this.frameVehicles = {};
    this.state = {sidebarOpen:true,viewState:{longitude:0,latitude:0,zoom:19,pitch:35,bearing:12}};
    this.initialSelectedVehicleIdentity = {id:'42',typeKey:'private'};
    this.currentTick = 0;
    this.selections = [];
    this.renderCalls = [];
    this.defaultStream = 'ws://localhost:8765';
    this.initialMapId = 14;
  }
  register() {
    this.loadMap(this.initialMapId);
    window.METSRVis={connectStream:this.connectStream,disconnectStream:this.disconnectStream};
  }
  loadMap(mapId) {
    return Promise.resolve().then(() => {
      this.state.viewState = {longitude:0,latitude:0,zoom:19,pitch:35,bearing:12};
      return mapId;
    });
  }
  connectStream() {}
  disconnectStream() {}
  findVehicleIndexById(group,id) {
    return (this.frameVehicles[group] || []).findIndex(v => String(v.id) === String(id));
  }
  getVehicleAt(group,index) { return this.frameVehicles[group][index]; }
  getInitialViewState() { return {longitude:0,latitude:0,zoom:19,pitch:0,bearing:0}; }
  setState(update) { Object.assign(this.state, update); }
  createAgentSample(vehicle,tick) { return {id:vehicle.id,tick:tick}; }
  _onSelectVehicle(group,info) {
    this.selections.push({group:group,index:info.index});
    this.setState({selected_vehicle:this.getVehicleAt(group,info.index)});
  }
  renderCurrentFrame(frame, label) {
    this.renderCalls.push(label);
    this.currentTick += 1;
    this.frameVehicles = frame;
    return 'rendered:' + label;
  }
}
"""


@unittest.skipUnless(shutil.which("node"), "Node.js is needed to execute the viewer adapter")
class ViewerCameraBehaviorTests(unittest.TestCase):
    def execute(self, scenario, *, follow=True, zoom=15.5, smooth=False):
        script, streams, selections = _patch_metsr_vis_script_for_tracr(
            VIEWER_SOURCE, "ws://127.0.0.1:8769", follow_vehicle=follow, zoom=zoom,
            smooth_motion=smooth)
        self.assertEqual((streams, selections), (1, 1))
        harness = """
const assert = require('node:assert/strict');
const listeners = {};
globalThis.window = {parent:{},addEventListener:(name,handler) => listeners[name] = handler};
""" + script + """
function vehicle(id, group, lon, lat) { return {id:id,typeKey:group,lon:lon,lat:lat}; }
function select(id, type, source=window.parent) {
  listeners.message({source:source,data:{type:'tracr-select-vehicle',vehicleId:id,vehicleType:type}});
}
function center(enabled, source=window.parent) {
  listeners.message({source:source,data:{type:'tracr-set-ego-centered',enabled:enabled}});
}
async function run() {
  const app = new Viewer();
  app.register();
  await new Promise(resolve => setImmediate(resolve));
""" + scenario + "\n}\nrun().catch(error => { console.error(error); process.exitCode = 1; });"
        completed = subprocess.run(
            [shutil.which("node"), "-"], input=harness, text=True,
            capture_output=True, timeout=10, check=False,
        )
        self.assertEqual(completed.returncode, 0, completed.stderr or completed.stdout)

    def test_ego_arriving_after_selection_is_centered_and_keeps_user_zoom(self):
        self.execute("""
assert.equal(app.defaultStream, 'ws://127.0.0.1:8769');
assert.equal(app.state.sidebarOpen, false);
assert.equal(window.METSRVis.selectVehicleById(42, 1), false);
assert.equal(app.renderCurrentFrame({}, 'empty'), 'rendered:empty');
assert.equal(app.state.viewState.zoom, 15.5);
app.renderCurrentFrame({occupied:[vehicle(42,'occupied',1,2)]}, 'same-id-other-type');
assert.equal(app.state.selected_vehicle, undefined);
assert.equal(app.state.viewState.zoom, 15.5);
assert.equal(app.renderCurrentFrame({
  occupied:[vehicle(42,'occupied',1,2)],
  private:[vehicle(42,'private',-87.25,40.5)]
}, 'first'), 'rendered:first');
assert.deepEqual(app.state.viewState, {longitude:-87.25,latitude:40.5,zoom:15.5,pitch:35,bearing:12});
assert.deepEqual(app.selections, [{group:'private',index:0}]);
app.state.viewState.zoom = 14.25;
app.state.viewState.bearing = 20;
app.setState({sidebarOpen:true});
app.renderCurrentFrame({private:[vehicle(42,'private',-87.24,40.51)]}, 'moving');
select(42, 1);
assert.equal(app.state.sidebarOpen, true);
assert.deepEqual(app.state.viewState, {longitude:-87.24,latitude:40.51,zoom:14.25,pitch:35,bearing:20});
assert.equal(app.selections.length, 1);
assert.deepEqual(app.renderCalls, ['empty','same-id-other-type','first','moving']);
assert.deepEqual(window.METSRVis.getViewState(), app.state.viewState);
assert.equal(window.METSRVis.getSelectedVehicle().typeKey, 'private');
""")

    def test_initial_ego_follows_without_message_and_new_ego_gets_initial_zoom(self):
        self.execute("""
app.renderCurrentFrame({private:[vehicle('42','private',3,4),vehicle('43','private',5,6)]}, 'initial');
assert.equal(app.state.selected_vehicle.id, '42');
assert.equal(app.state.viewState.zoom, 15.5);
app.state.viewState.zoom = 13;
select('43', 1);
assert.equal(app.state.selected_vehicle.id, '43');
assert.equal(app.state.viewState.longitude, 5);
assert.equal(app.state.viewState.latitude, 6);
assert.equal(app.state.viewState.zoom, 15.5);
select('42', 1, {});
assert.equal(app.state.selected_vehicle.id, '43');
app.renderCurrentFrame({private:[vehicle('43','private',7,8)]}, 'moving-new-ego');
assert.equal(app.state.viewState.longitude, 7);
assert.equal(app.state.viewState.latitude, 8);
""")

    def test_non_finite_coordinates_do_not_corrupt_view_and_missing_ego_recovers(self):
        self.execute("""
const originalView = {...app.state.viewState};
app.renderCurrentFrame({private:[vehicle(42,'private',NaN,40)]}, 'invalid');
assert.deepEqual(app.state.viewState, originalView);
app.renderCurrentFrame({}, 'missing');
assert.deepEqual(app.state.viewState, originalView);
app.renderCurrentFrame({private:[vehicle(42,'private',-87,40)]}, 'valid');
assert.equal(app.state.viewState.longitude, -87);
assert.equal(app.state.viewState.latitude, 40);
assert.equal(app.state.viewState.zoom, 15.5);
""")

    def test_async_map_loading_uses_wide_zoom_before_any_ego_arrives(self):
        self.execute("""
assert.equal(app.state.selected_vehicle, undefined);
assert.equal(app.state.viewState.zoom, 15.5);
app.state.viewState.zoom = 12;
const loaded = await app.loadMap(14);
assert.equal(loaded, 14);
assert.equal(app.state.viewState.zoom, 15.5);
assert.equal(app.state.selected_vehicle, undefined);
""")

    def test_live_toggle_releases_camera_and_resumes_following_at_user_zoom(self):
        self.execute("""
app.renderCurrentFrame({private:[vehicle(42,'private',3,4)]}, 'initial');
assert.equal(window.METSRVis.getEgoCentered(), true);
center(false);
assert.equal(window.METSRVis.getEgoCentered(), false);
const manualView = {longitude:10,latitude:20,zoom:12,pitch:25,bearing:70};
app.state.viewState = {...manualView};
app.renderCurrentFrame({private:[vehicle(42,'private',5,6)]}, 'free-map');
select(42, 1);
assert.deepEqual(app.state.viewState, manualView);
center(true, {});
center('true');
assert.equal(window.METSRVis.getEgoCentered(), false);
center(true);
assert.equal(window.METSRVis.getEgoCentered(), true);
assert.deepEqual(app.state.viewState, {...manualView,longitude:5,latitude:6});
app.renderCurrentFrame({private:[vehicle(42,'private',7,8)]}, 'following');
assert.deepEqual(app.state.viewState, {...manualView,longitude:7,latitude:8});
center(false);
center(true);
app.renderCurrentFrame({private:[vehicle(42,'private',9,10)]}, 'following-again');
assert.deepEqual(app.state.viewState, {...manualView,longitude:9,latitude:10});
assert.deepEqual(app.renderCalls, ['initial','free-map','following','following-again']);
""")

    def test_enabling_before_ego_arrives_preserves_zoom_and_supports_initially_off_viewer(self):
        self.execute("""
assert.equal(window.METSRVis.getEgoCentered(), false);
app.state.viewState.zoom = 11;
center(true);
app.renderCurrentFrame({}, 'waiting');
app.renderCurrentFrame({private:[vehicle(42,'private',5,6)]}, 'arrived');
assert.deepEqual(app.state.viewState, {longitude:5,latitude:6,zoom:11,pitch:35,bearing:12});
center(false);
select(43, 1);
app.state.viewState.zoom = 10;
app.renderCurrentFrame({private:[vehicle(43,'private',7,8)]}, 'new-target');
assert.equal(app.state.viewState.longitude, 5);
center(true);
assert.deepEqual(app.state.viewState, {longitude:7,latitude:8,zoom:10,pitch:35,bearing:12});
""", follow=False)

    def test_default_adapter_selects_without_changing_camera_or_renderer(self):
        self.execute("""
assert.equal(app.renderCurrentFrame, Viewer.prototype.renderCurrentFrame);
assert.equal(app.state.sidebarOpen, true);
app.renderCurrentFrame({private:[vehicle(42,'private',-87,40)]}, 'manual');
assert.equal(window.METSRVis.selectVehicleById(42, 1), true);
assert.equal(app.state.selected_vehicle.id, 42);
assert.deepEqual(app.state.viewState, {longitude:0,latitude:0,zoom:19,pitch:35,bearing:12});
""", follow=False, zoom=None)

    def test_motion_injection_tolerates_viewer_without_live_binary_frames(self):
        self.execute("""
app.renderCurrentFrame({private:[vehicle(42,'private',3,4)]}, 'legacy');
assert.equal(app.state.viewState.longitude, 3);
assert.equal(app.state.viewState.latitude, 4);
assert.equal(app.renderCalls.length, 1);
""", smooth=True)


class ViewerAssetTests(unittest.TestCase):
    def setUp(self):
        self.binary = "a" * 32 + ".wasm"
        self.files = {
            "./": b'<script src="index.js"></script><link href="style.css">',
            "index.js": (VIEWER_SOURCE + "\n/*loader.e(2);loader.u(7)*/").encode(),
            "style.css": b"body { background: #111; }",
            "2.bundle.js": b"// main component chunk",
            "7.bundle.js": ('"' + self.binary + '"').encode(),
            self.binary: b"binary decoder",
            "index.js.LICENSE.txt": b"viewer license",
        }

    def response(self, request, timeout):
        filename = request.full_url.removeprefix("https://viz.invalid/") or "./"
        content = io.BytesIO(self.files[filename])
        content.headers = SimpleNamespace(get_content_charset=lambda: "utf-8")
        return content

    def test_changed_viewer_contract_fails_before_publishing_a_broken_adapter(self):
        for script in ("// bundle without registration", VIEWER_SOURCE.replace("getVehicleAt", "renamedMethod")):
            with self.subTest(script=script[:35]):
                with self.assertRaisesRegex(RuntimeError, "does not support.*ego-follow"):
                    _patch_metsr_vis_script_for_tracr(script, "ws://localhost:8769", follow_vehicle=True, zoom=15.5)

    def test_worker_chunk_is_mirrored_and_cached_source_can_be_reconfigured_offline(self):
        with tempfile.TemporaryDirectory() as directory:
            with patch("urllib.request.urlopen", side_effect=self.response):
                info = prepare_local_metsr_vis(
                    directory, "https://viz.invalid/", "ws://127.0.0.1:8769", follow_vehicle=True, zoom=15.5,
                    smooth_motion=True)
            local = Path(directory, "metsr_vis")
            self.assertEqual((local / "7.bundle.js").read_bytes(), self.files["7.bundle.js"])
            self.assertEqual((local / self.binary).read_bytes(), b"binary decoder")
            self.assertEqual(info["resource_info"], dict(chunks=2, assets=1, total=3, mirrored=3, missing=[]))
            with patch("urllib.request.urlopen", side_effect=OSError("offline")), \
                    patch("utils.cosim_support.time.sleep"):
                cached = prepare_local_metsr_vis(
                    directory, "https://viz.invalid/", "ws://127.0.0.1:9900", follow_vehicle=True, zoom=14.5,
                    smooth_motion=True)
            self.assertEqual(cached["resource_info"], info["resource_info"])
            patched = (local / "index.js").read_text()
            self.assertIn("ws://127.0.0.1:9900", patched)
            self.assertNotIn("ws://127.0.0.1:8769", patched)
            self.assertEqual(patched.count("/* TRACR viewer camera adapter */"), 1)
            self.assertEqual(patched.count("function installLiveVehicleMotion("), 1)
            raw = (local / "index.remote.js").read_text()
            self.assertEqual(raw, self.files["index.js"].decode())

    def test_shared_cache_supplies_a_new_session_offline_with_its_own_stream(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            first, second, shared = root / "session-one", root / "session-two", root / "cache"
            with patch("urllib.request.urlopen", side_effect=self.response):
                original = prepare_local_metsr_vis(
                    first, "https://viz.invalid/", "ws://127.0.0.1:8769",
                    follow_vehicle=True, zoom=15.5, cache_dir=shared)
            with patch("urllib.request.urlopen", side_effect=RemoteDisconnected("offline")) as download, \
                    patch("utils.cosim_support.time.sleep") as sleep:
                cached = prepare_local_metsr_vis(
                    second, "https://viz.invalid/", "ws://127.0.0.1:9900",
                    follow_vehicle=True, zoom=15.5, cache_dir=shared)
            download.assert_not_called()
            sleep.assert_not_called()
            self.assertEqual(cached["resource_info"], original["resource_info"])
            local = second / "metsr_vis"
            for name in ("style.css", "2.bundle.js", "7.bundle.js", self.binary, "index.js.LICENSE.txt"):
                self.assertEqual((local / name).read_bytes(), self.files[name])
            self.assertTrue((local / "index.html").is_file())
            second_script = (local / "index.js").read_text()
            self.assertIn("ws://127.0.0.1:9900", second_script)
            self.assertNotIn("ws://127.0.0.1:8769", second_script)
            self.assertEqual(second_script.count("/* TRACR viewer camera adapter */"), 1)
            self.assertEqual((local / "index.remote.js").read_bytes(), self.files["index.js"])
            self.assertIn("ws://127.0.0.1:8769", (first / "metsr_vis/index.js").read_text())

    def test_transient_stylesheet_disconnect_retries_then_completes_the_viewer(self):
        stylesheet_attempts = []

        def flaky_response(request, timeout):
            if request.full_url.endswith("style.css"):
                stylesheet_attempts.append(timeout)
                if len(stylesheet_attempts) < 3:
                    raise RemoteDisconnected("Remote end closed connection without response")
            return self.response(request, timeout)

        with tempfile.TemporaryDirectory() as directory, \
                patch("urllib.request.urlopen", side_effect=flaky_response), \
                patch("utils.cosim_support.time.sleep") as sleep:
            result = prepare_local_metsr_vis(
                directory, "https://viz.invalid/", "ws://127.0.0.1:8769",
                timeout_s=2, follow_vehicle=True, zoom=15.5)
            self.assertEqual(stylesheet_attempts, [2, 2, 2])
            self.assertEqual(sleep.call_args_list, [call(.25), call(.5)])
            self.assertEqual(result["resource_info"]["missing"], [])
            self.assertEqual(Path(directory, "metsr_vis/style.css").read_bytes(), self.files["style.css"])
            self.assertTrue(Path(directory, "metsr_vis/index.html").is_file())

    def test_missing_worker_has_bounded_retries_and_never_publishes_broken_viewer(self):
        worker_attempts = []

        def missing_worker(request, timeout):
            if request.full_url.endswith("7.bundle.js"):
                worker_attempts.append(request.full_url)
                raise RemoteDisconnected("binary worker unavailable")
            return self.response(request, timeout)

        with tempfile.TemporaryDirectory() as directory, \
                patch("urllib.request.urlopen", side_effect=missing_worker), \
                patch("utils.cosim_support.time.sleep") as sleep:
            with self.assertRaisesRegex(RuntimeError, r"missing required resources: 7\.bundle\.js"):
                prepare_local_metsr_vis(
                    directory, "https://viz.invalid/", "ws://127.0.0.1:8769",
                    follow_vehicle=True, zoom=15.5)
            self.assertEqual(len(worker_attempts), 3)
            self.assertEqual(sleep.call_args_list, [call(.25), call(.5)])
            self.assertFalse(Path(directory, "metsr_vis/index.html").exists())


class FileDashboardViewerTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        original_directory = Path.cwd()
        try:
            from demo.scenic_dashboard.support import cosim_runtime
        finally:
            os.chdir(original_directory)
        cls.cosim_runtime = cosim_runtime
        cls.FileDashboard, _ = scenic_runner._runtime_types(cosim_runtime)

    def test_live_state_excludes_run_network_and_scenario_metadata(self):
        with tempfile.TemporaryDirectory() as directory:
            dashboard = self.FileDashboard(Path(directory), 0, "https://viz.invalid/", "", False, "Town12")
            dashboard.publish(status="Running", telemetry={
                "run": 3, "network_delay_s": 15, "target_stop": 42,
                "applied_throttle": .75, "applied_brake": 0, "applied_steer": -.125,
                "generated_text": "Yield to the crossing vehicle.\nThen continue.",
                "generated_text_source": "SimLingo",
            })
            self.assertEqual(dashboard._external_state()["telemetry"], {
                "applied_throttle": .75, "applied_brake": 0, "applied_steer": -.125,
                "generated_text": "Yield to the crossing vehicle.\nThen continue.",
                "generated_text_source": "SimLingo",
            })
            dashboard.publish(status="Starting next trial", telemetry={"run": 4})
            self.assertEqual(dashboard._external_state()["telemetry"], {})

    def test_town12_and_town10_use_available_viewer_maps(self):
        for town, expected in (("Town12", 14), ("Town012", 14), ("Town10", 11), ("Town10HD", 11), ("Town05", 8)):
            with self.subTest(town=town):
                self.assertEqual(self.cosim_runtime.scenic_runtime.metsr_vis_map_for_town(town), expected)

    def test_local_viewer_survives_publishing_new_ego_and_manual_selection(self):
        with tempfile.TemporaryDirectory() as directory:
            dashboard = self.FileDashboard(Path(directory), 0, "https://viz.invalid/", "", False, "Town12")
            with patch.object(dashboard, "_runs_table_html_locked", side_effect=AssertionError("Unused table rendered")):
                dashboard.configure_runs([SimpleNamespace(run_number=1)])
                dashboard.begin_run(SimpleNamespace(run_number=1))
                dashboard.update_results([dict(run=1, status="finished")])
                dashboard.start()
                self.assertNotIn("runs_table_html", dashboard._external_state())
            self.assertEqual(dashboard._run_rows, [])
            self.assertNotIn('id="runs-table"', Path(directory, "index.html").read_text(encoding="utf-8"))
            with patch("utils.cosim_support.prepare_local_metsr_vis", return_value={
                "url": "metsr_vis/index.html", "status": "Local viewer ready",
                "resource_info": {"missing": []},
            }) as prepare:
                dashboard.configure_viewer("ws://127.0.0.1:8769")
            prepare.assert_called_once_with(
                directory, "https://viz.invalid/", "ws://127.0.0.1:8769", follow_vehicle=True, zoom=15.5, smooth_motion=True,
                cache_dir=str(Path(directory).parent.parent / "_viewer_cache"))
            for ego_id in (42, 43):
                dashboard.publish(status="Running", telemetry={"state": "running"}, ego_vehicle_id=ego_id)
                dashboard._refresh_external_state(force=True)
                state = json.loads(Path(directory, "state.json").read_text())
                self.assertNotIn("runs_table_html", state)
                url = urlsplit(state["metsr_vis_frame_url"])
                query = parse_qs(url.query)
                self.assertEqual(url.path, "metsr_vis/index.html")
                self.assertFalse(url.netloc)
                self.assertEqual(query["Map"], ["14"])
                self.assertEqual(query["VehicleID"], [str(ego_id)])
                self.assertEqual(query["VehicleType"], ["1"])
                self.assertEqual(state["ego_vehicle_id"], str(ego_id))
            dashboard.highlight_metsr_vis_vehicle(99, vehicle_type=1)
            state = json.loads(Path(directory, "state.json").read_text())
            self.assertEqual(parse_qs(urlsplit(state["metsr_vis_frame_url"]).query)["VehicleID"], ["99"])
            self.assertFalse(dashboard.metsr_vis_auto_highlight_ego)

    @unittest.skipUnless(shutil.which("node"), "Node.js is needed to execute dashboard messaging")
    def test_analysis_forwards_parent_camera_preference_after_refresh_and_viewer_reload(self):
        with tempfile.TemporaryDirectory() as directory:
            dashboard = self.FileDashboard(Path(directory), 0, "metsr_vis/index.html", "", False, "Town12")
            scripts = re.findall(r"<script>([\s\S]*?)</script>", dashboard._external_page_html())
        self.assertEqual(len(scripts), 1)
        harness = """
const assert = require('node:assert/strict');
const listeners = {};
const forwarded = [];
const ready = [];
const documentListeners = {};
let scheduledRefresh;
const nodes = {};
function node(id) {
  return nodes[id] ||= {
    attrs:{src:'metsr_vis/index.html'}, handlers:{}, classList:{toggle() {}},
    contentWindow:{postMessage:(message,origin) => forwarded.push({message,origin})},
    getAttribute(name) { return this.attrs[name]; },
    setAttribute(name,value) { this.attrs[name] = value; },
    replaceChildren() {},
    querySelectorAll() { return []; },
    addEventListener(name,handler) { this.handlers[name] = handler; }
  };
}
globalThis.document = {
  hidden:false, getElementById:node,
  addEventListener:(name,handler) => documentListeners[name] = handler
};
globalThis.Image = class {
  set src(value) { this.source = value; queueMicrotask(() => this.onload()); }
  decode() { return Promise.resolve(); }
};
globalThis.window = {
  parent:{postMessage:(message,origin) => ready.push({message,origin})},
  location:{origin:'http://localhost:8760',href:'http://localhost:8760/session/dashboard.html'},
  addEventListener:(name,handler) => listeners[name] = handler
};
let state = {metsr_vis_frame_url:'metsr_vis/index.html',ego_vehicle_id:'42',metsr_vis_selected_vehicle_type:'1',
             overhead_png:'data:image/jpeg;base64,preview-a'};
globalThis.fetch = async () => ({ok:true,json:async () => state});
globalThis.setTimeout = (handler,delay) => {
  assert.ok(delay >= 0 && delay <= 100);
  scheduledRefresh = handler;
  return 1;
};
globalThis.clearTimeout = () => { scheduledRefresh = null; };
function preference(enabled, source=window.parent, origin=window.location.origin) {
  listeners.message({source,origin,data:{type:'tracr-set-ego-centered',enabled}});
}
""" + scripts[0] + """
async function run() {
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(node('overhead-camera').src, state.overhead_png);
  assert.equal(typeof documentListeners.visibilitychange, 'function');
  assert.equal(typeof scheduledRefresh, 'function');
  assert.deepEqual(ready, [{message:{type:'tracr-analysis-ready'},origin:window.location.origin}]);
  assert.equal(forwarded.some(item => item.message.type === 'tracr-set-ego-centered'), false);
  forwarded.length = 0;
  preference(false, {});
  preference(false, window.parent, 'https://untrusted.invalid');
  preference('false');
  assert.equal(forwarded.length, 0);
  preference(false);
  assert.deepEqual(forwarded, [{message:{type:'tracr-set-ego-centered',enabled:false},origin:window.location.origin}]);
  assert.equal(node('metsr-viz-frame').getAttribute('src'), 'metsr_vis/index.html');
  forwarded.length = 0;
  await scheduledRefresh();
  assert.equal(forwarded[0].message.type, 'tracr-set-ego-centered');
  assert.equal(forwarded[0].message.enabled, false);
  assert.equal(forwarded[1].message.type, 'tracr-select-vehicle');
  forwarded.length = 0;
  state.metsr_vis_frame_url = 'metsr_vis/index.html?VehicleID=43';
  await scheduledRefresh();
  assert.equal(node('metsr-viz-frame').getAttribute('src'), state.metsr_vis_frame_url);
  node('metsr-viz-frame').handlers.load();
  assert.deepEqual(forwarded.at(-1), {message:{type:'tracr-set-ego-centered',enabled:false},origin:window.location.origin});
  preference(true);
  assert.equal(forwarded.at(-1).message.enabled, true);
}
run().catch(error => { console.error(error); process.exitCode = 1; });
"""
        completed = subprocess.run(
            [shutil.which("node"), "-"], input=harness, text=True,
            capture_output=True, timeout=10, check=False,
        )
        self.assertEqual(completed.returncode, 0, completed.stderr or completed.stdout)


if __name__ == "__main__":
    unittest.main()
