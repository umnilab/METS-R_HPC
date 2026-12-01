"""Latest-frame camera swaps and bounded browser polling, without CARLA."""
import shutil
import subprocess
import unittest

from demo.scenic_dashboard.support.ego_view import (
    PREVIEW_REFRESH_SCRIPT, PREVIEW_SCRIPT, ego_analysis_page,
)


@unittest.skipUnless(shutil.which("node"), "Node.js is needed to execute preview behavior")
class PreviewBehaviorTests(unittest.TestCase):
    def execute(self, script, scenario, fixture=""):
        harness = """
const assert = require('node:assert/strict');
async function flush() { for (let i=0; i<6; i++) await Promise.resolve(); }
async function run() {
""" + fixture + "\n" + script + "\n" + scenario + "\n}\nrun().catch(error => {console.error(error);process.exitCode=1;});"
        result = subprocess.run([shutil.which("node"), "-"], input=harness, text=True,
                                capture_output=True, timeout=10, check=False)
        self.assertEqual(result.returncode, 0, result.stderr or result.stdout)

    IMAGE_FIXTURE = """
const images = [], commits = [];
class Image {
  constructor() { images.push(this); }
  decode() { return Promise.resolve(); }
}
const displayed = {
  isConnected: true,
  getAttribute: () => 'initial',
  set src(value) { commits.push(value); },
};
"""

    def test_unchanged_and_empty_sources_keep_existing_image_without_decoding(self):
        self.execute(PREVIEW_SCRIPT, """
updatePreviewImage(displayed, 'initial');
updatePreviewImage(displayed, '');
assert.equal(images.length, 0);
updatePreviewImage(displayed, 'next');
updatePreviewImage(displayed, 'next');
assert.equal(images.length, 1);
assert.deepEqual(commits, []);
images[0].onload(); await flush();
assert.deepEqual(commits, ['next']);
updatePreviewImage(displayed, 'next');
updatePreviewImage(displayed, null);
assert.equal(images.length, 1);
""", self.IMAGE_FIXTURE)

    def test_decode_backlog_drops_intermediate_pending_frames_and_displays_completed_frame(self):
        self.execute(PREVIEW_SCRIPT, """
updatePreviewImage(displayed, 'one');
updatePreviewImage(displayed, 'two');
updatePreviewImage(displayed, 'three');
assert.equal(images.length, 1, 'one decode at a time');
images[0].onload(); await flush();
assert.deepEqual(commits, ['one'], 'display latest completed frame before decoding pending frame');
assert.equal(images.length, 2);
assert.equal(images[1].src, 'three', 'intermediate source discarded');
images[1].onload(); await flush();
assert.deepEqual(commits, ['one', 'three']);
""", self.IMAGE_FIXTURE)

    def test_sustained_faster_arrivals_do_not_starve_a_slow_decoder(self):
        self.execute(PREVIEW_SCRIPT, """
updatePreviewImage(displayed, 'frame-0');
for (let i=0; i<5; i++) {
  let resolveDecode;
  images[i].decode = () => new Promise(resolve => {resolveDecode=resolve;});
  images[i].onload();
  updatePreviewImage(displayed, 'frame-' + (2*i+1));
  updatePreviewImage(displayed, 'frame-' + (2*i+2));
  assert.equal(images.length, i+1, 'new arrivals do not start parallel decodes');
  resolveDecode(); await flush();
  assert.equal(commits.length, i+1, 'display progresses every completed decode');
  assert.equal(commits[i], 'frame-' + (2*i));
  assert.equal(images[i+1].src, 'frame-' + (2*i+2), 'only newest pending frame retained');
}
images[5].onload(); await flush();
assert.deepEqual(commits, ['frame-0','frame-2','frame-4','frame-6','frame-8','frame-10']);
""", self.IMAGE_FIXTURE)

    def test_failed_current_source_can_retry_on_next_poll_without_an_immediate_loop(self):
        self.execute(PREVIEW_SCRIPT, """
updatePreviewImage(displayed, 'retry');
images[0].onerror();
assert.equal(images.length, 1, 'failed image does not retry recursively');
assert.deepEqual(commits, []);
updatePreviewImage(displayed, 'retry');
assert.equal(images.length, 2, 'next poll retries unchanged failed source');
images[1].onload(); await flush();
assert.deepEqual(commits, ['retry']);
updatePreviewImage(displayed, 'retry');
assert.equal(images.length, 2, 'success stops redundant decoding');
""", self.IMAGE_FIXTURE)

    def test_load_decode_failure_and_removed_tile_preserve_displayed_frame(self):
        self.execute(PREVIEW_SCRIPT, """
updatePreviewImage(displayed, 'bad-load');
images[0].onerror();
updatePreviewImage(displayed, 'bad-decode');
images[1].decode = () => Promise.reject(new Error('bad pixels'));
images[1].onload(); await flush();
assert.deepEqual(commits, []);
updatePreviewImage(displayed, 'removed');
displayed.isConnected = false;
images[2].onload(); await flush();
assert.deepEqual(commits, []);
displayed.isConnected = true;
updatePreviewImage(displayed, 'good');
images[3].onload(); await flush();
assert.deepEqual(commits, ['good']);
""", self.IMAGE_FIXTURE)

    def test_polling_never_overlaps_resumes_visibility_and_recovers_after_failure(self):
        fixture = """
let now = 0, calls = 0, resolveFetch, rejectFetch, nextTimer = 0;
const timers = new Map(), listeners = {};
const performance = {now: () => now};
const document = {hidden:false, addEventListener:(type, callback) => {listeners[type]=callback;}};
const console = {debug() {}};
function setTimeout(callback, delay) { timers.set(++nextTimer, {callback,delay}); return nextTimer; }
function clearTimeout(timer) { timers.delete(timer); }
function refreshOnce() {
  calls++;
  return new Promise((resolve,reject) => {resolveFetch=resolve;rejectFetch=reject;});
}
"""
        self.execute(PREVIEW_REFRESH_SCRIPT, """
assert.equal(calls, 1);
await refresh(); await refresh();
assert.equal(calls, 1, 'slow fetch must not overlap');
now = 30; resolveFetch(); await flush();
assert.equal(timers.size, 1);
assert.equal([...timers.values()][0].delay, 70, '100ms start-to-start cadence');
document.hidden = true; listeners.visibilitychange();
assert.equal(timers.size, 0);
await refresh(); assert.equal(calls, 1);
document.hidden = false; listeners.visibilitychange();
assert.equal(calls, 2, 'resume immediately');
rejectFetch(new Error('temporary outage')); await flush();
assert.equal(timers.size, 1, 'retry after failure');
const retry = [...timers.values()][0]; timers.clear(); retry.callback();
assert.equal(calls, 3);
document.hidden = true; listeners.visibilitychange();
resolveFetch(); await flush();
assert.equal(timers.size, 0, 'finishing hidden fetch does not restart polling');
""", fixture)


class PreviewPageTests(unittest.TestCase):
    def test_generated_page_replaces_camera_and_polling_paths_without_changing_viewer(self):
        source = """<div id="metrics"></div>
<iframe id="metsr-viz-frame"></iframe>
<section class="panel pcla-sensors-panel"><h2>PCLA RGB sensor inputs</h2><div id="camera-grid"></div></section>
<script>
    function updateCameras(views) {
      if (view.png && nodes.image.src !== view.png) nodes.image.src = view.png;
    }
    async function refresh() {
      document.getElementById('overhead-camera').src = state.overhead_png || '';
      updateMetrics(state.telemetry || {});
    }
    refresh();
    setInterval(refresh, 250);
</script>"""
        result = ego_analysis_page(source)
        self.assertIn('id="ego-control-panel"', result)
        self.assertIn('id="vehicle-camera-inputs"', result)
        self.assertIn('<iframe id="metsr-viz-frame"></iframe>', result)
        self.assertIn("async function refreshOnce()", result)
        self.assertIn("updateEgoTelemetry(state.telemetry || {});", result)
        self.assertIn("updatePreviewImage(nodes.image, view.png);", result)
        self.assertIn("updatePreviewImage(document.getElementById('overhead-camera'), state.overhead_png);", result)
        self.assertNotIn("setInterval(refresh", result)
        self.assertEqual(result.count("const previewImages"), 1)


if __name__ == "__main__":
    unittest.main()
