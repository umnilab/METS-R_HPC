/* Browser regressions for the real form, with an isolated API that cannot run simulations.
 * Run: node --test demo/scenic_dashboard/tests/test_scenic_form.cjs
 * Optional environment: PLAYWRIGHT_MODULE_PATH, PLAYWRIGHT_CHROMIUM_EXECUTABLE_PATH,
 * SCENIC_TEST_PYTHON (otherwise "python"), SCENIC_TEST_SCREENSHOT_DIR.
 * Playwright and a browser must be installed.
 */
const assert = require('node:assert/strict');
const fs = require('node:fs');
const http = require('node:http');
const path = require('node:path');
const {spawnSync} = require('node:child_process');
const {before, after, test} = require('node:test');

const {chromium} = require(process.env.PLAYWRIGHT_MODULE_PATH || 'playwright');
const root = path.resolve(__dirname, '../../..');
const source = path.resolve(__dirname, '../index.html');
let browser;
let apiDefaults;
const catalog = {
  non_rgb_selectors: ['carl_roach_0'],
  agents: [
    {selector: 'carl_roach_0', label: 'carl_roach_0', group: 'benchmarked', available: true, steps_per_wall_second: 21, benchmark_runs: 3, note: 'Three completed comparable runs.', rgb_camera_inputs: false, camera_note: "Uses privileged bird's-eye observations and declares no RGB camera sensors."},
    {selector: 'fast_agent', label: 'fast_agent — 20.00 steps/wall s', group: 'benchmarked', available: true, steps_per_wall_second: 20, benchmark_runs: 3, note: 'Three completed comparable runs.'},
    {selector: 'tfv6_visiononly', label: 'tfv6_visiononly — 9.50 steps/wall s', group: 'benchmarked', available: true, steps_per_wall_second: 9.5, benchmark_runs: 3, note: 'Three completed comparable runs.'},
    {selector: 'unmeasured_agent', label: 'unmeasured_agent — no comparable benchmark', group: 'unbenchmarked', available: true, steps_per_wall_second: null, benchmark_runs: 0, note: 'No comparable benchmark.'},
    {selector: 'impromptu_vla', label: 'Impromptu VLA 3B — experimental CARLA adapter', group: 'unbenchmarked', builtin: true, available: true, steps_per_wall_second: null, benchmark_runs: 0, rgb_camera_inputs: true,
      note: 'Requires a separately configured model-server endpoint and the 3B_AD_finetune checkpoint. Upstream uses NeuroNCAP; the CARLA adapter is experimental with no CARLA performance benchmark.', camera_note: 'Camera attacks modify the image sent to the model server.'},
    {selector: 'alpamayo2_edge', label: 'NVIDIA Alpamayo 2 Edge — experimental CARLA adapter', group: 'unbenchmarked', builtin: true, available: true, steps_per_wall_second: null, benchmark_runs: 0, rgb_camera_inputs: true,
      note: 'Requires a separate model server running nvidia/Alpamayo2-Edge.'},
    {selector: 'missing_agent', label: 'missing_agent — missing agent/config assets', group: 'unavailable', available: false, steps_per_wall_second: null, benchmark_runs: 0, note: 'Missing agent file.'},
  ],
  method: 'Completed simulation steps divided by simulation-loop wall seconds.',
  scope: 'Saved Town06 cohort; three matching runs.',
  caveat: 'Prior loop throughput, not inference FPS or promised Town12 performance.',
  source: 'isolated-fixture', registry_path: '/fixture/PCLA/agents.json', warnings: [],
};

before(async () => {
  if (process.env.SCENIC_TEST_SCREENSHOT_DIR) fs.mkdirSync(process.env.SCENIC_TEST_SCREENSHOT_DIR, {recursive:true});
  const result = spawnSync(process.env.SCENIC_TEST_PYTHON || 'python', ['-c',
    'import json; from demo.scenic_dashboard.main import default_config, SAFETY_SCENARIOS, SECURITY_SCENARIOS, WEATHER_PRESETS; ' +
    'print(json.dumps(dict(config=default_config(), safety_scenarios=SAFETY_SCENARIOS, security_scenarios=SECURITY_SCENARIOS, weather_presets=WEATHER_PRESETS)))'],
    {cwd: root, encoding: 'utf8'});
  assert.equal(result.status, 0, result.stderr || String(result.error));
  apiDefaults = JSON.parse(result.stdout);
  browser = await chromium.launch({
    headless: true,
    ...(process.env.PLAYWRIGHT_CHROMIUM_EXECUTABLE_PATH
      ? {executablePath: process.env.PLAYWRIGHT_CHROMIUM_EXECUTABLE_PATH} : {}),
  });
});
after(async () => { if (browser) await browser.close(); });

async function fixture(t, update = () => {}, analysisFixture = null) {
  const data = structuredClone(apiDefaults);
  data.token = 'isolated-form-test-token';
  data.pcla_catalog = structuredClone(catalog);
  update(data.config, data);
  const posts = [];
  const v2xPosts = [];
  let v2xReply = null;
  const panelPosts = [];
  let panelReply = null, statusReply = null, iframeHeartbeats = 0, analysisRequests = 0;
  const refreshes = [];
  const invalidSubmissions = [];
  const unexpected = [];
  let state = 'idle';
  const statusUpdates = {};
  const status = () => ({state, message: 'Isolated browser test', completed: 0, total: 0, results: [], panels:structuredClone(data.config.dashboard), profiling:null, ...statusUpdates});
  const server = http.createServer(async (request, response) => {
    const respond = (body, type = 'application/json') => {
      response.writeHead(200, {'Content-Type': type});
      response.end(type === 'application/json' ? JSON.stringify(body) : body);
    };
    if (request.url === '/' && request.method === 'GET') return respond(fs.readFileSync(source), 'text/html; charset=utf-8');
    if (analysisFixture && request.url.startsWith('/analysis/state.json')) { analysisRequests++; return respond(analysisFixture.state); }
    if (analysisFixture && request.url === '/analysis/viewer') return respond('<html><body style="margin:0;background:#12202b;color:#cbd5e1;font:14px system-ui">Isolated METS-R traffic view</body></html>', 'text/html; charset=utf-8');
    if (request.url.startsWith('/analysis') && request.method === 'GET') {
      if (analysisFixture) return respond(analysisFixture.page.replace(/(<iframe id="metsr-viz-frame" src=")[^"]*/, '$1/analysis/viewer'), 'text/html; charset=utf-8');
      return respond(`<html><body>Isolated analysis frame<script>
        window.egoMessages = [];
        window.heartbeatCount = 0;
        setInterval(() => fetch('/iframe-heartbeat').then(() => window.heartbeatCount++), 100);
        addEventListener('message', event => {
          if (event.data?.type === 'tracr-set-ego-centered') window.egoMessages.push(event.data);
        });
      </script></body></html>`, 'text/html; charset=utf-8');
    }
    if (request.url === '/iframe-heartbeat') { iframeHeartbeats++; return respond({ok:true}); }
    if (request.url.startsWith('/api/config') && request.method === 'GET') {
      const query = new URL(request.url, 'http://127.0.0.1').searchParams;
      if (query.has('pcla_dir')) refreshes.push(query.get('pcla_dir'));
      return respond(data);
    }
    if (request.url === '/api/status' && request.method === 'GET') {
      if (statusReply) return statusReply(status(), response, respond);
      return respond(status());
    }
    if (request.url === '/api/panels' && request.method === 'POST') {
      let body = '';
      for await (const chunk of request) body += chunk;
      const payload = JSON.parse(body);
      panelPosts.push({body:payload,token:request.headers['x-scenic-token']});
      const save = () => { statusUpdates.panels=structuredClone(payload.panels); respond({panels:payload.panels}); };
      if (panelReply) return panelReply(payload,response,save);
      return save();
    }
    if (request.url === '/api/v2x' && request.method === 'POST') {
      let body = '';
      for await (const chunk of request) body += chunk;
      const payload = JSON.parse(body);
      v2xPosts.push({body:payload,token:request.headers['x-scenic-token']});
      if (v2xReply) return v2xReply(payload,response,respond);
      return respond({command_id:'command-'+v2xPosts.length,status:'queued'});
    }
    if (request.url === '/api/start' && request.method === 'POST') {
      let body = '';
      for await (const chunk of request) body += chunk;
      const payload = JSON.parse(body);
      posts.push({body: payload, token: request.headers['x-scenic-token']});
      const checked = spawnSync(process.env.SCENIC_TEST_PYTHON || 'python', ['-c',
        'import json,sys; from demo.scenic_dashboard.main import validate_config; validate_config(json.load(sys.stdin))'],
        {cwd: root, input: JSON.stringify(payload.config), encoding: 'utf8'});
      if (checked.status !== 0) {
        invalidSubmissions.push(checked.stderr || String(checked.error));
        response.writeHead(400, {'Content-Type': 'application/json'});
        response.end(JSON.stringify({error: 'Submitted configuration failed real Python validation'}));
        return;
      }
      state = 'running';
      return respond(status());
    }
    if (request.url !== '/favicon.ico') unexpected.push(`${request.method} ${request.url}`);
    response.writeHead(404).end();
  });
  await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
  const context = await browser.newContext({viewport: {width: 1440, height: 1000}});
  context.setDefaultTimeout(10000);
  const page = await context.newPage();
  const errors = [];
  page.on('pageerror', error => errors.push(error.message));
  t.after(async () => {
    await context.close();
    await new Promise(resolve => server.close(resolve));
    assert.deepEqual(errors, [], 'The configuration page must not throw JavaScript errors');
    assert.deepEqual(unexpected, [], 'Only the isolated configuration API should be used');
    assert.deepEqual(invalidSubmissions, [], 'Captured form settings must pass the real backend validator');
  });
  await page.goto(`http://127.0.0.1:${server.address().port}/`);
  await page.locator('#start:not([disabled])').waitFor();
  const field = key => page.locator('#' + key.replaceAll('.', '-'));
  return {page, field, posts, v2xPosts, panelPosts, refreshes, defaults: data.config,
    setStatus: patch => Object.assign(statusUpdates, patch),
    setV2XReply: handler => { v2xReply=handler; },
    setPanelReply: handler => { panelReply=handler; },
    setStatusReply: handler => { statusReply=handler; },
    iframeHeartbeats: () => iframeHeartbeats, analysisRequests: () => analysisRequests};
}

// Existing attack regressions exercise an explicitly configured AV experiment.
async function attackFixture(t, update = () => {}, analysisFixture = null) {
  return fixture(t, (config, data) => {
    config.scenic.ego_controller = 'pcla';
    config.scenic.security_scenario = 'stop_sign_patch';
    config.experiment.paired = true;
    update(config, data);
    if (config.v2x.enabled) config.dashboard.live_v2x = true;
  }, analysisFixture);
}

async function selectThreat(fixture, value) {
  await fixture.field('scenic.security_scenario').selectOption(value);
  assert.equal(await fixture.field('scenic.security_scenario').inputValue(), value);
}

async function openSettings(page, key) {
  await page.locator(`#${key}-settings-open`).click();
  const dialog = page.locator(`#${key}-settings-dialog`);
  await dialog.waitFor({state: 'visible'});
  return dialog;
}

async function closeSettings(page, key, escape = false) {
  if (escape) await page.keyboard.press('Escape');
  else await page.locator(`#${key}-settings-done`).click();
  await page.locator(`#${key}-settings-dialog`).waitFor({state: 'hidden'});
}

test('Autoware LiDAR example opens, validates, submits and compares localization evidence', async t => {
  const example = path.resolve(__dirname, '../examples/autoware_town01_lidar.json');
  const validated = spawnSync(process.env.SCENIC_TEST_PYTHON || 'python', ['-c',
    'from demo.scenic_dashboard.main import validate_config;import json,sys; print(json.dumps(validate_config(json.load(sys.stdin))))'],
    {cwd:root,input:fs.readFileSync(example),encoding:'utf8'});
  assert.equal(validated.status,0,validated.stderr);
  const {page,field,posts,setStatus} = await fixture(t,config => Object.assign(config,JSON.parse(validated.stdout)));
  assert.equal(await field('autoware.route').inputValue(),'straight');
  assert.equal(await page.locator('#aw-threat').inputValue(),'sensor_spoofing');
  assert.equal(await page.locator('#aw-red').isVisible(),false);
  assert.equal(await page.locator('#aw-lidar').inputValue(),'0.3');
  await page.locator('#aw-lidar').fill('0');
  assert.equal(await page.locator('#aw-lidar').evaluate(el => el.checkValidity()),false);
  await page.locator('#aw-lidar').fill('-0.25');
  await page.locator('#start').click();
  assert.match(await page.locator('#confirmation-summary').innerText(),/Baseline \+ attack.*LiDAR by -0.25 m at 6 s for 6 s/s);
  await page.locator('#confirm-yes').click();
  await page.waitForFunction(() => document.getElementById('state').textContent === 'Running');
  const sent = posts[0].body.config;
  assert.equal(sent.autoware.lidar_offset_m,-.25);
  assert.equal(sent.scenic.security_scenario,'sensor_spoofing');
  assert.deepEqual(sent.scenic.test_parameters.sensor,{kind:'lidar',id:'top'});
  const row={round:1,security_scenario:'sensor_spoofing',status:'finished',lidar_confirmed_frames:90};
  setStatus({state:'completed',session_id:'lidar',total:2,completed:2,
    autoware:{route:'straight',phase:'attack',samples:[],artifacts:{}},
    results:[{...row,phase:'baseline',lidar_offset_m:0,localization_mean_m:.05},
      {...row,phase:'attack',lidar_offset_m:-.25,localization_mean_m:.21,localization_delta_m:.16}]});
  await page.locator('#aw-trials').waitFor();
  assert.match(await page.locator('#aw-trial-head').innerText(),/Matched scans.*Mean position error.*Δ mean error/s);
  assert.match(await page.locator('#aw-trial-rows').innerText(),/Baseline.*90.*0\.050 m.*Attack.*-0\.250 m.*0\.160 m/s);
});

test('Autoware restores the saved signal window and can run the attack alone', async t => {
  const {page,field,posts} = await fixture(t, config => {
    Object.assign(config.scenic,{ego_controller:'autoware',pcla_agent:'autoware_v1',
      security_scenario:'traffic_control_spoofing',length:90,mobility_demand_rate:0,num_commuters:0});
    config.scenic.test_parameters.trigger.start_s=2;
    Object.assign(config.scenic.test_parameters.event,{duration_s:6,repeat_s:8});
    config.scenic.test_parameters.traffic_control.state='Red';
    config.autoware.reference_red_s=0;
    Object.assign(config.experiment,{paired:false,rounds:2});
  });
  assert.equal(await field('scenic.ego_controller').inputValue(),'autoware');
  assert.equal(await page.locator('#aw-window').isVisible(),true);
  assert.equal(await page.locator('#aw-paired').isChecked(),false);
  assert.equal(await page.locator('#aw-color').inputValue(),'Red');
  await page.locator('#start').click();
  assert.match(await page.locator('#confirmation-summary').innerText(), /Attack only.*Red at 2 s for 6 s every 8 s/s);
  await page.locator('#confirm-yes').click();
  await page.waitForFunction(() => document.getElementById('state').textContent === 'Running');
  assert.deepEqual(posts[0].body.config.experiment,{paired:false, rounds:2});
  assert.equal(posts[0].body.config.autoware.reference_red_s,0);
});

test('Autoware compares verified signal trials and preserves the Town12 draft', async t => {
  const {page,field,posts,setStatus} = await attackFixture(t);
  await field('scenic.ego_controller').selectOption('autoware');
  await page.locator('#aw-threat').selectOption('traffic_control_spoofing');
  assert.equal(await page.locator('#aw-paired').isChecked(),true);
  await page.locator('#aw-start').fill('16');
  assert.equal(await page.locator('#aw-color').evaluate(el => el.checkValidity()), false);
  await page.locator('#aw-start').fill('1');
  await page.locator('#aw-duration').fill('15');
  await field('scenic.ego_controller').selectOption('pcla');
  assert.equal(await field('scenic.security_scenario').inputValue(), 'stop_sign_patch');
  assert.equal(await page.locator('#aw-window').isVisible(),false);
  await field('scenic.ego_controller').selectOption('autoware');
  await page.locator('#start').click();
  assert.match(await page.locator('#confirmation-summary').innerText(), /Baseline \+ attack.*red for 16 s.*Green at 1 s for 15 s/s);
  await page.locator('#confirm-yes').click();
  await page.waitForFunction(() => document.getElementById('state').textContent === 'Running');
  const config = posts[0].body.config;
  assert.deepEqual(config.experiment,{paired:true, rounds:1});
  assert.equal(config.autoware.reference_red_s,16);
  assert.deepEqual(config.scenic,{ego_controller:'autoware', security_scenario:'traffic_control_spoofing',
    test_parameters:{trigger:{mode:'time', start_s:1},event:{duration_s:15,repeat_s:0},traffic_control:{state:'Green'}}});
  const row = {round:1,security_scenario:'traffic_control_spoofing',status:'finished',crossing_light:'Green'};
  setStatus({state:'completed',session_id:'pair',total:2,completed:2,
    autoware:{route:'right',phase:'attack',samples:[],artifacts:{'002_attack/startup.log':'/sessions/pair/autoware/002_attack/startup.log'}},
    results:[{...row,phase:'baseline',signal_confirmed_frames:120,crossing_s:19,reference_at_crossing:'Green'},
      {...row,phase:'attack',signal_confirmed_frames:91,crossing_s:9,reference_at_crossing:'Red',crossing_delta_s:-10}]});
  await page.locator('#aw-trials').waitFor();
  assert.match(await page.locator('#aw-trial-rows').innerText(), /Baseline.*120.*19\.00 s.*Attack.*91.*Green \/ Red.*-10\.00 s/s);
  assert.equal(await page.locator('#autoware-files a').getAttribute('download'),'002_attack_startup.log');
});

test('Autoware isolates Town01 settings, confirms the bridge and shows measured outcomes', async t => {
  const {page,field,posts,setStatus} = await attackFixture(t);
  const controller = field('scenic.ego_controller');
  await controller.selectOption('autoware');
  assert.equal(await field('scenic.pcla_agent').isVisible(), false);
  assert.equal(await field('scenic.security_scenario').isEnabled(), false);
  assert.equal(await page.locator('#simulation-settings-open').isVisible(), false);
  await field('autoware.route').selectOption('straight');
  assert.equal(await page.locator('#aw-threat option[value="traffic_control_spoofing"]').evaluate(option => option.disabled),true);
  await page.locator('#aw-threat').selectOption('sensor_spoofing');
  assert.equal(await page.locator('#aw-duration').inputValue(),'6');
  await page.locator('#aw-threat').selectOption('none');
  await openSettings(page,'connection');
  assert.equal(await field('connection.metsr_host').isVisible(), false);
  await field('connection.pcla_dir').fill('/test/PCLA');
  await closeSettings(page,'connection');
  await controller.selectOption('pcla');
  assert.equal(await field('scenic.security_scenario').inputValue(), 'stop_sign_patch');
  await controller.selectOption('autoware');
  await page.locator('#start').click();
  const summary = await page.locator('#confirmation-summary').innerText();
  assert.match(summary, /Town01.*Straight.*Zenoh.*pcla-aw-test-ros/s);
  assert.doesNotMatch(summary, /Town12|attack/);
  await page.locator('#confirm-yes').click();
  await page.waitForFunction(() => document.getElementById('state').textContent === 'Running');
  assert.deepEqual(posts[0].body.config, {scenic:{ego_controller:'autoware'},
    autoware:{route:'straight',container:'pcla-aw-test-ros'},connection:{carla_host:'127.0.0.1',pcla_dir:'/test/PCLA'}});
  setStatus({state:'completed', session_id:'aw-test', total:1, completed:1,
    autoware:{route:'straight',samples:[{time_s:3,v:0,goal_m:0.45}],artifacts:{'trace.jsonl':'/sessions/aw-test/autoware/trace.jsonl'}},
    results:[{status:'finished',stopped_at_goal:true,travel_m:63.31,goal_m:0.45,ego_speed_max_mps:3.1}]});
  await page.locator('#autoware-card').waitFor();
  assert.match(await page.locator('#autoware-outcome').innerText(), /Stopped at goal.*63.31 m.*0.45 m/);
  assert.equal(await page.locator('#autoware-goal').innerText(),'0.45 m');
  assert.equal(await page.locator('#autoware-files a').getAttribute('download'),'trace.jsonl');
  assert.equal(await page.locator('#results-table-wrap').isVisible(),false);
  assert.equal(await page.locator('#network-traffic-card').isVisible(),false);
});

test('fresh defaults use autopilot and an unpaired run with foldable configuration', async t => {
  const {page,field,posts}=await fixture(t);
  assert.equal(await field('scenic.ego_controller').inputValue(),'autopilot');
  assert.equal(await field('scenic.security_scenario').inputValue(),'none');
  assert.equal(await field('experiment.paired').isChecked(),false);
  assert.equal(await panelButton(page,'live_v2x').getAttribute('aria-expanded'),'false');
  const toggle=page.locator('#configuration-toggle');
  await toggle.focus();await page.keyboard.press('Enter');
  assert.equal(await toggle.getAttribute('aria-expanded'),'false');
  assert.equal(await page.locator('#config-fields').isVisible(),false);
  assert.equal(await page.locator('#start').isVisible(),true);
  assert.equal(await page.locator('#cancel').isVisible(),true);
  await page.locator('#start').click();
  assert.match(await page.locator('#confirmation-summary').innerText(),/CARLA autopilot.*scenario only/s);
  await page.locator('#confirm-yes').click();
  await page.waitForFunction(()=>document.getElementById('state').textContent==='Running');
  assert.equal(posts[0].body.config.scenic.ego_controller,'autopilot');
  assert.equal(posts[0].body.config.experiment.paired,false);
  assert.equal(posts[0].body.config.dashboard.live_v2x,false);
  assert.equal(await page.locator('#cancel').isEnabled(),true);
  await toggle.focus();await page.keyboard.press('Space');
  assert.equal(await page.locator('#config-fields').isVisible(),true);
  assert.equal(await field('scenic.ego_controller').isEnabled(),true, 'The controller dropdown remains available during a run');
});

test('folded configuration reveals invalid settings and retains their values', async t => {
  const {page,field,posts}=await fixture(t);
  await openSettings(page,'simulation');
  await field('scenic.length').fill('0');
  await closeSettings(page,'simulation',true);
  await page.locator('#configuration-toggle').click();
  await page.locator('#start').click();
  assert.equal(await page.locator('#configuration-toggle').getAttribute('aria-expanded'),'true');
  assert.equal(await field('scenic.length').inputValue(),'0');
  assert.equal(await field('scenic.length').evaluate(input=>input.validity.valid),false);
  assert.equal(posts.length,0);
});

test('configuration folds sideways to widen live panels without reloading their iframe', async t => {
  const {page,setStatus}=await fixture(t);
  setStatus({state:'running',session_id:'horizontal-fold',analysis_url:'/analysis'});
  await page.waitForFunction(()=>document.getElementById('analysis-frame').contentWindow.heartbeatCount>=1);
  await page.evaluate(()=>{document.getElementById('analysis-frame').contentWindow.foldMarker='same-viewer';});
  const toggle=page.locator('#configuration-toggle');
  for(const viewport of [{width:1920,height:1080},{width:1280,height:720},{width:900,height:768},{width:390,height:844}]) {
    await page.setViewportSize(viewport);
    const before=await page.locator('.workspace').boundingBox();
    await toggle.click();
    const after=await page.locator('.workspace').boundingBox(), sidebar=await page.locator('.sidebar').boundingBox();
    if(viewport.width>760) {
      assert.ok(sidebar.width<=60,'Collapsed desktop sidebar is a narrow rail');
      assert.ok(after.width-before.width>=270,'Live panels gain the released sidebar width');
      assert.ok(after.x<before.x,'The workspace expands to the left');
    } else {
      assert.ok(Math.abs(after.width-before.width)<1,'Mobile panels retain the full available width');
      assert.ok(sidebar.height<80,'Mobile configuration keeps a compact horizontal heading');
    }
    assert.equal(await page.locator('#start').evaluate(button=>button.form?.id),'configuration');
    assert.equal(await page.locator('#cancel').isEnabled(),true);
    assert.equal(await page.locator('.workspace > #configuration-launch').count(),1);
    assert.equal(await page.evaluate(()=>document.documentElement.scrollWidth>innerWidth+1),false);
    if(process.env.SCENIC_TEST_SCREENSHOT_DIR) await page.screenshot({path:path.join(process.env.SCENIC_TEST_SCREENSHOT_DIR,`configuration-horizontal-${viewport.width}.png`)});
    await toggle.focus();await page.keyboard.press('Enter');
    assert.ok(Math.abs((await page.locator('.workspace').boundingBox()).width-before.width)<1,'Expansion restores the previous width');
    assert.equal(await page.locator('#configuration > #configuration-launch').count(),1);
    assert.equal(await page.evaluate(()=>document.getElementById('analysis-frame').contentWindow.foldMarker),'same-viewer');
  }
});

test('Live V2X follows collection changes without reopening on unrelated edits', async t => {
  const {page,field,posts}=await fixture(t);
  await openSettings(page,'capture');await field('v2x.enabled').check();
  assert.equal(await panelButton(page,'live_v2x').getAttribute('aria-expanded'),'true');
  await closeSettings(page,'capture');
  await panelButton(page,'live_v2x').click();
  await openSettings(page,'simulation');
  await field('scenic.length').fill('60');
  await closeSettings(page,'simulation');
  assert.equal(await panelButton(page,'live_v2x').getAttribute('aria-expanded'),'false');
  await openSettings(page,'capture');await field('v2x.enabled').uncheck();
  assert.equal(await panelButton(page,'live_v2x').getAttribute('aria-expanded'),'false');
  await field('v2x.enabled').check();
  assert.equal(await panelButton(page,'live_v2x').getAttribute('aria-expanded'),'true');
  await field('v2x.enabled').uncheck();await closeSettings(page,'capture');
  await page.locator('#start').click();await page.locator('#confirm-yes').click();
  await page.waitForFunction(()=>document.getElementById('state').textContent==='Running');
  assert.equal(posts[0].body.config.v2x.enabled,false);
  assert.equal(posts[0].body.config.dashboard.live_v2x,false);
});

test('AV agent dropdown preserves metadata order, configured custom choices and refresh selection', async t => {
  const {page, field, refreshes} = await attackFixture(t, config => {
    config.scenic.pcla_agent = 'custom_local_policy';
  });
  const selector = field('scenic.pcla_agent');
  assert.equal(await page.locator('label[for="scenic-pcla_agent"]').innerText(), 'AV agent');
  assert.equal(await field('scenic.ego_controller').locator('option[value="pcla"]').innerText(), 'AV agent');
  assert.equal(await selector.evaluate(element => element.tagName), 'SELECT');
  const values = await selector.locator('option').evaluateAll(options => options.map(option => option.value));
  assert.deepEqual(values.slice(0, catalog.agents.length), catalog.agents.map(agent => agent.selector));
  assert.ok(values.includes('custom_local_policy'));
  assert.equal(await selector.inputValue(), 'custom_local_policy');
  assert.match(await selector.locator('option[value="fast_agent"]').innerText(), /20\.00 steps\/wall s/);
  assert.match(await selector.locator('option[value="unmeasured_agent"]').innerText(), /no comparable benchmark/);
  await selector.selectOption('fast_agent');
  await openSettings(page, 'connection');
  await field('connection.pcla_dir').fill('/another/PCLA');
  await page.locator('#refresh-agents').click();
  await page.waitForFunction(() => !document.getElementById('refresh-agents').disabled);
  await closeSettings(page, 'connection');
  assert.deepEqual(refreshes, ['/another/PCLA']);
  assert.equal(await selector.inputValue(), 'fast_agent');
});

test('unsupported Orion is excluded and a saved selection must be replaced', async t => {
  const {page, field, posts} = await attackFixture(t, (config, data) => {
    config.scenic.pcla_agent = 'orion_base';
    data.pcla_catalog.agents.push({selector:'orion_base', label:'Orion', group:'unbenchmarked'},
      {selector:'orion_other', label:'Other Orion', group:'unbenchmarked'});
  });
  const selector = field('scenic.pcla_agent');
  assert.equal(await selector.inputValue(), 'orion_base');
  assert.equal(await selector.locator('option[value="orion_base"]').isDisabled(), true);
  assert.equal(await selector.locator('option[value="orion_other"]').count(), 0);
  assert.match(await selector.evaluate(element => element.validationMessage), /Orion is not supported.*Select another AV agent/);
  assert.equal(await page.locator('#gpu-requirements-body').getByText('orion_base', {exact:true}).count(), 0);
  await page.locator('#start').click();
  assert.equal(await page.locator('#confirm-dialog').isVisible(), false);
  assert.equal(posts.length, 0);
  await selector.selectOption('tfv6_visiononly');
  assert.equal(await selector.evaluate(element => element.validationMessage), '');
});

test('Alpamayo settings appear only for this controller and reach the validated request', async t => {
  const {page, field, posts} = await attackFixture(t, config => { delete config.alpamayo2_edge; });
  const selector = field('scenic.pcla_agent');
  const endpoint = field('alpamayo2_edge.endpoint');
  const warmup = field('alpamayo2_edge.warmup_speed_mps');
  const mode = field('alpamayo2_edge.warmup_mode');
  assert.equal(await endpoint.isDisabled(), true);
  assert.equal(await warmup.isDisabled(), true);
  assert.equal(await mode.isDisabled(), true);
  await selector.selectOption('alpamayo2_edge');
  assert.match(await page.locator('#agent-behavior-note').innerText(), /separate Alpamayo 2 Edge model server/);
  await page.setViewportSize({width:1280, height:720});
  const sidebar = await page.locator('.sidebar').boundingBox();
  assert.ok(sidebar.y + sidebar.height <= 720, 'Alpamayo settings must fit above 720 px, got ' + (sidebar.y + sidebar.height));
  await page.locator('#start').click();
  assert.match(await page.locator('#confirmation-summary').innerText(), /First 2 simulation seconds: hold the brake/);
  assert.match(await page.locator('#confirmation-summary').innerText(), /Camera rig: Standard mounts \(original PCLA optics\)/);
  await page.locator('#confirm-no').click();
  await openSettings(page, 'connection');
  assert.equal(await endpoint.inputValue(), 'http://127.0.0.1:8011/v1');
  assert.equal(await field('alpamayo2_edge.camera_rig').inputValue(), 'standard');
  assert.equal(await warmup.inputValue(), '0');
  assert.equal(await mode.inputValue(), 'fixed');
  await mode.selectOption('settled');
  const steering = field('alpamayo2_edge.steering_mode');
  assert.equal(await steering.inputValue(), 'bearing');
  await steering.selectOption('curvature');
  assert.equal(await field('impromptu_vla.endpoint').isDisabled(), true);
  const settings = {endpoint:'https://gpu.example.invalid/v1', request_timeout_s:80,
    inference_interval_s:.3, max_speed_mps:3.5, warmup_speed_mps:5};
  for (const [key, value] of Object.entries(settings)) await field('alpamayo2_edge.' + key).fill(String(value));
  settings.steering_mode = 'curvature';
  settings.warmup_mode = 'settled';
  for (const [key, value] of Object.entries({num_trajectory_samples:6, camera_rig:'rdshq', warmup_duration_s:2.2})) {
    await field('alpamayo2_edge.' + key).selectOption(String(value));
    settings[key] = value;
  }
  await closeSettings(page, 'connection');
  await selector.selectOption('impromptu_vla');
  assert.equal(await endpoint.isDisabled(), true);
  assert.equal(await warmup.isDisabled(), true);
  assert.equal(await mode.isDisabled(), true);
  await selector.selectOption('alpamayo2_edge');
  assert.equal(await endpoint.inputValue(), settings.endpoint);
  assert.equal(await mode.inputValue(), settings.warmup_mode);
  await page.locator('#start').click();
  const summary = await page.locator('#confirmation-summary').innerText();
  assert.ok(summary.includes('nvidia/Alpamayo2-Edge'));
  assert.ok(summary.includes(settings.endpoint));
  assert.match(summary, /Settled warm-up \(2\.2–5 simulation seconds\): route PID warm-up targeting 3\.5 m\/s/);
  assert.match(summary, /Trajectory candidates: 6/);
  assert.match(summary, /Camera rig: RDS-HQ projection/);
  assert.match(summary, /After warm-up: track only Alpamayo trajectories/);
  assert.match(summary, /Steering: Low-speed curvature/);
  assert.match(summary, /Inference interval: 0.3 simulation seconds/);
  assert.match(summary, /Controller speed cap: 3\.5 m\/s/);
  await page.locator('#confirm-yes').click();
  await page.locator('#state[data-state="running"]').waitFor();
  assert.deepEqual(posts[0].body.config.alpamayo2_edge, settings);
  assert.equal(posts[0].body.config.scenic.pcla_agent, 'alpamayo2_edge');
});

test('Alpamayo can disable only the lens circle on the standard mounts', async t => {
  const {page, field, posts} = await attackFixture(t);
  const rig = field('alpamayo2_edge.camera_rig');
  assert.equal(await rig.isDisabled(), true);
  await field('scenic.pcla_agent').selectOption('alpamayo2_edge');
  await openSettings(page, 'connection');
  await rig.selectOption('standard_no_circle');
  await closeSettings(page, 'connection');
  await page.locator('#start').click();
  assert.match(await page.locator('#confirmation-summary').innerText(), /Camera rig: Standard mounts \(lens circle off\)/);
  await page.locator('#confirm-yes').click();
  await page.locator('#state[data-state="running"]').waitFor();
  assert.deepEqual(posts[0].body.config.alpamayo2_edge, {
    ...apiDefaults.config.alpamayo2_edge, camera_rig:'standard_no_circle'
  });
});

test('Alpamayo keeps default submissions compatible with an older running dashboard', async t => {
  const {page, field, posts} = await attackFixture(t, config => {
    config.alpamayo2_edge = {warmup_mode:'fixed', warmup_speed_mps:0};
  });
  await field('scenic.pcla_agent').selectOption('alpamayo2_edge');
  await openSettings(page, 'connection');
  await field('alpamayo2_edge.num_trajectory_samples').selectOption('6');
  await closeSettings(page, 'connection');
  await page.locator('#start').click();
  await page.locator('#confirm-yes').click();
  await page.getByText(/Restart the Scenic dashboard/).waitFor();
  assert.equal(posts.length, 0);
  await openSettings(page, 'connection');
  await field('alpamayo2_edge.num_trajectory_samples').selectOption('1');
  await closeSettings(page, 'connection');
  await page.locator('#start').click();
  await page.locator('#confirm-yes').click();
  await page.locator('#state[data-state="running"]').waitFor();
  for (const key of ['num_trajectory_samples', 'camera_rig', 'warmup_duration_s'])
    assert.ok(!(key in posts[0].body.config.alpamayo2_edge));
});

test('Alpamayo settled preset reserves extra trial time only when moving', async t => {
  const {page, field} = await attackFixture(t, config => {
    config.scenic.pcla_agent = 'alpamayo2_edge';
    config.scenic.length = 5;
    config.alpamayo2_edge = {warmup_mode:'settled', warmup_speed_mps:3};
  });
  const durationError = () => field('scenic.length').evaluate(input => input.validationMessage);
  const mode = field('alpamayo2_edge.warmup_mode');
  assert.equal(await mode.inputValue(), 'settled');
  assert.match(await durationError(), /longer than 5 s/);
  await openSettings(page, 'connection');
  await mode.selectOption('fixed');
  assert.equal(await durationError(), '');
  await closeSettings(page, 'connection');
  await page.locator('#start').click();
  assert.match(await page.locator('#confirmation-summary').innerText(), /First 2 simulation seconds: route PID warm-up targeting 3 m\/s/);
  await page.locator('#confirm-no').click();
  await openSettings(page, 'connection');
  await mode.selectOption('settled');
  assert.match(await durationError(), /longer than 5 s/);
  await field('alpamayo2_edge.warmup_speed_mps').fill('0');
  assert.equal(await durationError(), '');
  await closeSettings(page, 'connection');
  await page.locator('#start').click();
  assert.match(await page.locator('#confirmation-summary').innerText(), /First 2 simulation seconds: hold the brake/);
});

test('Alpamayo checks its inputs, timing, and endpoint before submitting a trial', async t => {
  const app = await attackFixture(t, config => {
    config.scenic.pcla_agent = 'alpamayo2_edge';
    config.alpamayo2_edge = {endpoint:'https://saved.example.invalid/v1', warmup_speed_mps:2.25};
  });
  const {page, field, posts} = app;
  const validation = path => field(path).evaluate(input => input.validationMessage);
  await selectThreat(app, 'sensor_spoofing');
  assert.match(await validation('scenic.pcla_agent'), /CARLA ego poses/);
  await selectThreat(app, 'adversarial_perception');
  assert.equal(await validation('scenic.pcla_agent'), '');
  await openSettings(page, 'simulation');
  await field('scenic.timestep').fill('.075');
  assert.match(await validation('scenic.timestep'), /divides 0.1 s/);
  await field('scenic.timestep').fill('.05');
  await field('scenic.length').fill('2');
  assert.match(await validation('scenic.length'), /longer than 2 s/);
  await field('scenic.length').fill('20');
  await closeSettings(page, 'simulation');
  await openSettings(page, 'connection');
  const endpoint = field('alpamayo2_edge.endpoint');
  assert.equal(await endpoint.inputValue(), 'https://saved.example.invalid/v1');
  await endpoint.fill('http://user:pass@gpu.example.invalid/v1');
  assert.match(await validation('alpamayo2_edge.endpoint'), /no credentials/);
  await endpoint.fill('http://127.0.0.1:8011/v1');
  const warmup = field('alpamayo2_edge.warmup_speed_mps');
  assert.equal(await warmup.inputValue(), '2.25');
  assert.equal(await field('alpamayo2_edge.warmup_mode').inputValue(), 'fixed');
  await warmup.fill('-1');
  assert.match(await validation('alpamayo2_edge.warmup_speed_mps'), /at least 0/);
  await warmup.fill('5.01');
  assert.match(await validation('alpamayo2_edge.warmup_speed_mps'), /at most 5/);
  await warmup.fill('0');
  await field('alpamayo2_edge.inference_interval_s').fill('.25');
  assert.match(await validation('alpamayo2_edge.inference_interval_s'), /multiple of 0.1 s/);
  await closeSettings(page, 'connection', true);
  await page.locator('#start').click();
  assert.equal(await page.locator('#connection-settings-dialog').isVisible(), true);
  assert.equal(posts.length, 0);
});

test('Impromptu model settings are conditional, preserved and reviewed before submission', async t => {
  // Older saved/API configurations receive the new intent default in the form.
  const {page, field, posts} = await attackFixture(t, config => { delete config.impromptu_vla.cruise_speed_mps; });
  const settings = {endpoint:'https://gpu.example.invalid:9443/v1',model:'impromptu-vla-test',
    request_timeout_s:153.25,inference_interval_s:.75,max_new_tokens:1024,max_speed_mps:11.75,cruise_speed_mps:12.5};
  const selector = field('scenic.pcla_agent');
  assert.match(await selector.locator('option[value="impromptu_vla"]').innerText(), /Impromptu VLA 3B.*experimental CARLA adapter/);
  await openSettings(page, 'connection');
  assert.equal(await field('impromptu_vla.endpoint').isVisible(), false);
  assert.equal(await field('impromptu_vla.endpoint').isDisabled(), true);
  await closeSettings(page, 'connection');
  await selector.selectOption('impromptu_vla');
  assert.match(await page.locator('#agent-behavior-note').innerText(), /Experimental CARLA adapter.*separate Impromptu model server/);
  await openSettings(page, 'connection');
  assert.equal(await field('impromptu_vla.endpoint').inputValue(), 'http://127.0.0.1:8010/v1');
  assert.equal(await field('impromptu_vla.cruise_speed_mps').inputValue(), '5');
  for (const [key, value] of Object.entries(settings)) await field('impromptu_vla.' + key).fill(String(value));
  assert.equal(await page.locator('[data-path*="api_key"]').count(), 0);
  await closeSettings(page, 'connection');
  await selector.selectOption('tfv6_visiononly');
  assert.equal(await page.locator('#agent-behavior-note').isVisible(), false);
  await openSettings(page, 'connection');
  assert.equal(await field('impromptu_vla.endpoint').isDisabled(), true);
  assert.equal(await field('impromptu_vla.endpoint').inputValue(), settings.endpoint);
  await closeSettings(page, 'connection');
  await selector.selectOption('impromptu_vla');
  await field('scenic.ego_controller').selectOption('autopilot');
  assert.equal(await page.locator('#agent-behavior-note').isVisible(), false);
  await openSettings(page, 'connection');
  assert.equal(await field('impromptu_vla.endpoint').isDisabled(), true);
  await closeSettings(page, 'connection');
  await field('scenic.ego_controller').selectOption('pcla');
  assert.equal(await selector.inputValue(), 'impromptu_vla');
  await openSettings(page, 'connection');
  for (const [key, value] of Object.entries(settings)) assert.equal(await field('impromptu_vla.' + key).inputValue(), String(value));
  await page.locator('#refresh-agents').click();
  await page.waitForFunction(() => !document.getElementById('refresh-agents').disabled);
  assert.equal(await selector.inputValue(), 'impromptu_vla');
  await closeSettings(page, 'connection');
  await page.locator('#start').click();
  const summary = await page.locator('#confirmation-summary').innerText();
  assert.ok(summary.includes('Model endpoint: ' + settings.endpoint));
  assert.ok(summary.includes('Served model: ' + settings.model));
  assert.match(summary, /Inference interval: 0.75 simulation seconds/);
  assert.match(summary, /Desired cruise speed: 11.75 m\/s \(limited by speed cap and traffic rules\)/);
  assert.match(summary, /Controller speed cap: 11.75 m\/s/);
  assert.match(summary, /experimental CARLA adapter; separate model server required/);
  await page.locator('#confirm-yes').click();
  await page.locator('#state[data-state="running"]').waitFor();
  assert.deepEqual(posts[0].body.config.impromptu_vla, settings);
  assert.equal(posts[0].body.config.scenic.pcla_agent, 'impromptu_vla');
  assert.equal(posts[0].body.config.scenic.ego_controller, 'pcla');
});

test('Impromptu restores a saved desired cruise speed independently of the speed cap', async t => {
  const {page, field} = await attackFixture(t, config => {
    config.scenic.pcla_agent = 'impromptu_vla';
    config.impromptu_vla.cruise_speed_mps = 3.25;
    config.impromptu_vla.max_speed_mps = 7.5;
  });
  await openSettings(page, 'connection');
  assert.equal(await field('impromptu_vla.cruise_speed_mps').inputValue(), '3.25');
  assert.equal(await field('impromptu_vla.max_speed_mps').inputValue(), '7.5');
});

test('Impromptu rejects credential URLs, invalid budgets and faster-than-tick inference before launch', async t => {
  const {page, field, posts} = await attackFixture(t, config => {
    config.scenic.pcla_agent = 'impromptu_vla';
    config.scenic.timestep = .1;
    config.connection.metsr_client_timestep = .1;
  });
  await openSettings(page, 'connection');
  const endpoint = field('impromptu_vla.endpoint');
  await endpoint.fill('https://username:password@example.invalid/v1');
  await page.locator('#connection-settings-done').click();
  assert.equal(await page.locator('#connection-settings-dialog').isVisible(), true);
  assert.match(await endpoint.evaluate(element => element.validationMessage), /no credentials, query or fragment/);
  await endpoint.fill('http://127.0.0.1:8010/v1');
  const tokens = field('impromptu_vla.max_new_tokens');
  await tokens.fill('2049');
  assert.match(await tokens.evaluate(element => element.validationMessage), /at most 2048/);
  await tokens.fill('768');
  const cruise = field('impromptu_vla.cruise_speed_mps');
  await cruise.fill('0');
  assert.match(await cruise.evaluate(element => element.validationMessage), /at least 0.01/);
  await cruise.fill('71');
  assert.match(await cruise.evaluate(element => element.validationMessage), /at most 70/);
  await cruise.fill('5');
  const interval = field('impromptu_vla.inference_interval_s');
  await interval.fill('.05');
  assert.match(await interval.evaluate(element => element.validationMessage), /at least the simulation timestep/);
  await page.keyboard.press('Escape');
  await page.locator('#start').click();
  assert.equal(await page.locator('#confirmation').isVisible(), false);
  assert.equal(await page.locator('#connection-settings-dialog').isVisible(), true);
  assert.equal(posts.length, 0);
  await interval.fill('.5');
  await closeSettings(page, 'connection');
  await page.locator('#start').click();
  await page.locator('#confirmation').waitFor({state:'visible'});
  await page.locator('#confirm-no').click();
  assert.equal(posts.length, 0);
});

test('selector options match the API and preserve the configured selections', async t => {
  const {page, field, posts} = await attackFixture(t, config => {
    config.scenic.security_scenario = 'sensor_spoofing';
    config.scenic.safety_scenario = 'cut_in';
  });
  const threat = field('scenic.security_scenario');
  const positioning = field('scenic.safety_scenario');
  assert.deepEqual(await threat.locator('option').evaluateAll(options => options.map(option => option.value)), apiDefaults.security_scenarios);
  assert.deepEqual(await positioning.locator('option').evaluateAll(options => options.map(option => option.value)), apiDefaults.safety_scenarios);
  assert.equal(await threat.inputValue(), 'sensor_spoofing');
  assert.equal(await positioning.inputValue(), 'cut_in');
  assert.equal(await threat.evaluate(element => Boolean(element.compareDocumentPosition(
    document.getElementById('scenic-safety_scenario')) & Node.DOCUMENT_POSITION_FOLLOWING)), true);
  assert.equal(posts.length, 0);
});

test('field help is available on hover and keyboard focus with the current option explanation', async t => {
  const {page, field} = await attackFixture(t);
  const help = page.locator('#scenic-security_scenario-help');
  const tooltip = page.getByRole('tooltip');
  assert.match(await help.getAttribute('aria-label'), /About .*Threat/i);
  await help.hover();
  await tooltip.waitFor({state: 'visible'});
  assert.match(await tooltip.innerText(), /stop.sign|red|camera/i);
  assert.equal(await help.getAttribute('aria-describedby'), 'field-tooltip');
  await page.keyboard.press('Escape');
  await tooltip.waitFor({state: 'hidden'});
  await field('scenic.security_scenario').selectOption('adversarial_driving');
  await help.focus();
  await tooltip.waitFor({state: 'visible'});
  assert.match(await tooltip.innerText(), /ego|steer|control/i);
  await page.keyboard.press('Escape');
  await tooltip.waitFor({state: 'hidden'});
});

test('threat and positioning selections reveal only applicable enabled parameter groups', async t => {
  const app = await attackFixture(t);
  const {page, field} = app;
  const specific = {
    stop_sign_patch: 'patch', sensor_spoofing: 'sensor', adversarial_perception: 'perception',
    traffic_control_spoofing: 'traffic-control', adversarial_driving: 'driving',
  };
  for (const [threat, expected] of Object.entries(specific)) {
    await selectThreat(app, threat);
    for (const group of Object.values(specific)) {
      const section = page.locator(`#${group}-group`);
      assert.equal(await section.isVisible(), group === expected, `${threat}: visibility of ${group}`);
      assert.equal(await section.evaluate(element => element.disabled), group !== expected, `${threat}: disabled ${group}`);
      if (group !== expected) {
        assert.equal(await section.locator('input,select').evaluateAll(inputs =>
          inputs.every(input => input.matches(':disabled'))), true, `${threat}: disabled ${group} controls`);
      }
    }
    assert.equal(await page.locator('#sign-section').isVisible(), threat === 'stop_sign_patch');
    assert.equal(await field('experiment.candidate_limit').isDisabled(), threat !== 'stop_sign_patch');
  }
  await selectThreat(app, 'none');
  for (const safety of apiDefaults.safety_scenarios) {
    await field('scenic.safety_scenario').selectOption(safety);
    if (safety === 'none') {
      assert.equal(await page.locator('#scenario-settings-open').isVisible(), false);
      continue;
    }
    await openSettings(page, 'scenario');
    const moving = ['cut_in', 'merge', 'vehicle_interception', 'sudden_braking'].includes(safety);
    assert.equal(await page.locator('#placement-group').isVisible(), safety !== 'none', safety);
    assert.equal(await page.locator('#hazard-group').isVisible(), moving, safety);
    assert.equal(await page.locator('#trigger-group').isVisible(), moving, safety);
    assert.equal(await page.locator('#event-group').isVisible(), safety === 'sudden_braking', safety);
    await closeSettings(page, 'scenario');
  }
  await field('scenic.safety_scenario').selectOption('none');
  await selectThreat(app, 'sensor_spoofing');
  assert.equal(await field('scenic.test_parameters.trigger.mode').locator('option[value="distance"]').isDisabled(), true);
  assert.equal(await field('scenic.test_parameters.trigger.mode').locator('option[value="ttc"]').isDisabled(), true);
});

test('numeric sliders preserve imported precision and expand without imposing suggested limits', async t => {
  const {page, field} = await attackFixture(t, config => {
    config.scenic.mobility_demand_rate = 25.1234;
    config.scenic.timestep = .0375;
    config.scenic.length = 3600;
    config.scenic.bubble_size = 1000;
  });
  for (const [key, value] of [
    ['scenic.mobility_demand_rate', 25.1234], ['scenic.timestep', .0375],
    ['scenic.length', 3600], ['scenic.bubble_size', 1000],
    ['scenic.test_parameters.event.duration_s', 60.05],
  ]) {
    const input = field(key);
    const slider = page.locator('#' + key.replaceAll('.', '-') + '-slider');
    assert.equal(Number(await input.inputValue()), value, key);
    assert.equal(Number(await slider.inputValue()), value, `${key}: slider precision`);
    assert.ok(Number(await slider.getAttribute('min')) <= value, key);
    assert.ok(Number(await slider.getAttribute('max')) >= value, key);
    assert.equal(await input.evaluate(element => element.validity.valid), true, key);
  }
  const number = field('scenic.mobility_demand_rate');
  const slider = page.locator('#scenic-mobility_demand_rate-slider');
  await openSettings(page, 'simulation');
  await number.fill('.375');
  assert.equal(Number(await slider.inputValue()), .375);
  await slider.press('ArrowRight');
  const moved = Number(await slider.inputValue());
  assert.notEqual(moved, .375);
  assert.equal(Number(await number.inputValue()), moved);
  await closeSettings(page, 'simulation');
});

test('traffic patterns and fractional or zero demand are reviewed and submitted', async t => {
  const cases = [
    {pattern: 'to_city_center', label: 'To city center', rate: .375},
    {pattern: 'from_city_center', label: 'From city center', rate: 0},
    {pattern: 'uniform', label: 'Uniform (anywhere to anywhere)', rate: 25.1234},
  ];
  for (const {pattern, label, rate} of cases) {
    await t.test(pattern, async child => {
      const {page, field, posts} = await attackFixture(child);
      const selector = field('scenic.traffic_pattern');
      assert.equal(await selector.inputValue(), 'uniform');
      assert.deepEqual(await selector.locator('option').evaluateAll(options => options.map(option => option.value)), cases.map(item => item.pattern));
      assert.equal(await field('scenic.mobility_demand_rate').inputValue(), '2');
      assert.equal(await field('scenic.num_commuters').count(), 0);
      assert.equal(await field('scenic.spawn_interval_s').count(), 0);
      assert.equal(await field('experiment.local_commuters').count(), 0);
      await openSettings(page, 'simulation');
      await selector.selectOption(pattern);
      await field('scenic.mobility_demand_rate').fill(String(rate));
      assert.equal(await field('scenic.mobility_demand_rate').evaluate(element => element.validity.valid), true);
      await closeSettings(page, 'simulation');
      await page.locator('#start').click();
      await page.locator('#confirmation').waitFor({state: 'visible'});
      const summary = await page.locator('#confirmation-summary').innerText();
      assert.ok(summary.includes('Traffic pattern: ' + label));
      assert.ok(summary.includes('Mobility demand rate: ' + rate + ' veh/sec'));
      assert.equal(posts.length, 0);
      await page.locator('#confirm-yes').click();
      await page.locator('#state[data-state="running"]').waitFor();
      assert.equal(posts.length, 1);
      assert.equal(posts[0].body.config.scenic.traffic_pattern, pattern);
      assert.equal(posts[0].body.config.scenic.mobility_demand_rate, rate);
    });
  }
});

test('negative demand and explicit legacy commuters cannot start a patterned flow', async t => {
  const {page, field, posts} = await attackFixture(t);
  await openSettings(page, 'simulation');
  await field('scenic.mobility_demand_rate').fill('-0.1');
  assert.equal(await field('scenic.mobility_demand_rate').evaluate(element => element.validity.rangeUnderflow), true);
  await closeSettings(page, 'simulation', true);
  await page.locator('#start').click();
  await page.locator('#simulation-settings-dialog').waitFor({state: 'visible'});
  assert.equal(await page.locator('#confirmation').isVisible(), false);
  await field('scenic.mobility_demand_rate').fill('0');
  await closeSettings(page, 'simulation');
  await openSettings(page, 'scenic');
  const extras = JSON.parse(await page.locator('#scenic-extras').inputValue());
  extras.local_commuter_poses = [[0, 0, 0]];
  await page.locator('#scenic-extras').fill(JSON.stringify(extras));
  await closeSettings(page, 'scenic');
  await page.locator('#start').click();
  assert.equal(await page.locator('#confirmation').isVisible(), false);
  assert.match(await page.locator('#error').innerText(), /local_commuter_poses must be empty/);
  assert.equal(posts.length, 0);
});

test('form and JSON modes retain inactive fields, vectors and decimal event durations', async t => {
  const app = await attackFixture(t, config => { config.scenic.security_scenario = 'sensor_spoofing'; });
  const {page, field} = app;
  await openSettings(page, 'sensor');
  await field('scenic.test_parameters.sensor.speed_bias_mps').fill('7.75');
  await closeSettings(page, 'sensor');
  await selectThreat(app, 'stop_sign_patch');
  await page.locator('#json-mode').check();
  await openSettings(page, 'json');
  const parameters = JSON.parse(await page.locator('#test-json').inputValue());
  assert.equal(parameters.sensor.speed_bias_mps, 7.75);
  parameters.sensor.gnss_offset = [.0003, -.0002, 2.5];
  parameters.perception.roi = [.13, .24, .31, .42];
  parameters.event.duration_s = 143.125;
  await page.locator('#test-json').fill(JSON.stringify(parameters));
  await closeSettings(page, 'json');
  await page.locator('#json-mode').uncheck();
  assert.equal(await field('scenic.test_parameters.event.duration_s').inputValue(), '143.125');
  assert.equal(await page.locator('#scenic-test_parameters-event-duration_s-slider').inputValue(), '143.125');
  await selectThreat(app, 'sensor_spoofing');
  assert.equal(await field('scenic.test_parameters.sensor.speed_bias_mps').inputValue(), '7.75');
  await page.locator('#json-mode').check();
  await openSettings(page, 'json');
  assert.deepEqual(JSON.parse(await page.locator('#test-json').inputValue()), parameters);
  await page.locator('#test-json').fill('{invalid json');
  await closeSettings(page, 'json', true);
  await page.locator('#json-mode').click();
  assert.equal(await page.locator('#json-mode').isChecked(), true);
  assert.equal(await page.locator('#test-json').inputValue(), '{invalid json');
  assert.match(await page.locator('#error').innerText(), /invalid JSON/i);
});

test('invalid edits in inactive stop fields cannot block or corrupt a different threat', async t => {
  const app = await attackFixture(t);
  const {page, field, posts, defaults} = app;
  await openSettings(page, 'patch');
  await field('scenic.test_parameters.stop_sign.mode').selectOption('blue_stop');
  await field('scenic.test_parameters.stop_sign.roi_scale').fill('0');
  await closeSettings(page, 'patch', true);
  await openSettings(page, 'sign');
  await field('experiment.candidate_limit').fill('');
  await field('experiment.stop_sign_indices').fill('not-an-index');
  await closeSettings(page, 'sign', true);
  await selectThreat(app, 'adversarial_driving');
  assert.equal(await page.locator('#sign-section').isVisible(), false);
  assert.equal(await field('experiment.candidate_limit').isDisabled(), true);
  assert.equal(await field('scenic.test_parameters.stop_sign.roi_scale').isDisabled(), true);
  await page.locator('#start').click();
  await page.locator('#confirmation').waitFor({state: 'visible'});
  assert.equal(posts.length, 0);
  await page.locator('#confirm-yes').click();
  await page.locator('#state[data-state="running"]').waitFor();
  assert.equal(posts.length, 1);
  assert.equal(posts[0].body.config.scenic.security_scenario, 'adversarial_driving');
  assert.equal(posts[0].body.config.experiment.candidate_limit, defaults.experiment.candidate_limit);
  assert.deepEqual(posts[0].body.config.experiment.stop_sign_indices, defaults.experiment.stop_sign_indices);
  assert.equal(posts[0].body.config.scenic.test_parameters.stop_sign.roi_scale,
    defaults.scenic.test_parameters.stop_sign.roi_scale);
});

test('removing a hazard preserves a distance trigger but requires a compatible choice before Start', async t => {
  const {page, field, posts} = await attackFixture(t, config => {
    config.scenic.security_scenario = 'sensor_spoofing';
    config.scenic.safety_scenario = 'cut_in';
    config.scenic.test_parameters.trigger.mode = 'distance';
    config.scenic.test_parameters.trigger.distance_m = 12.75;
  });
  const trigger = field('scenic.test_parameters.trigger.mode');
  await field('scenic.safety_scenario').selectOption('none');
  assert.equal(await trigger.inputValue(), 'distance');
  assert.equal(await trigger.evaluate(element => element.validity.customError), true);
  await page.locator('#start').click();
  await page.locator('#scenario-settings-dialog').waitFor({state: 'visible'});
  assert.equal(await page.locator('#confirmation').isVisible(), false);
  assert.equal(posts.length, 0);
  await trigger.selectOption('time');
  assert.equal(await trigger.evaluate(element => element.validity.valid), true);
  await closeSettings(page, 'scenario');
  await page.locator('#start').click();
  await page.locator('#confirmation').waitFor({state: 'visible'});
  await page.locator('#confirm-yes').click();
  await page.locator('#state[data-state="running"]').waitFor();
  assert.equal(posts.length, 1);
  assert.equal(posts[0].body.config.scenic.test_parameters.trigger.mode, 'time');
  assert.equal(posts[0].body.config.scenic.test_parameters.trigger.distance_m, 12.75);
});

test('No cancels confirmation and Yes submits the chosen settings exactly once', async t => {
  const {page, field, posts, defaults} = await attackFixture(t);
  await openSettings(page, 'simulation');
  await field('experiment.rounds').fill('2');
  await field('scenic.mobility_demand_rate').fill('1.25');
  await field('scenic.traffic_pattern').selectOption('to_city_center');
  await closeSettings(page, 'simulation');
  await page.locator('#start').click();
  await page.locator('#confirmation').waitFor({state: 'visible'});
  assert.equal(posts.length, 0);
  assert.match(await page.locator('#confirmation-summary').innerText(), /Rounds per target: 2/);
  await page.locator('#confirm-no').click();
  await page.locator('#confirmation').waitFor({state: 'hidden'});
  assert.equal(posts.length, 0);
  assert.equal(await field('experiment.rounds').inputValue(), '2');
  await page.locator('#start').click();
  await page.locator('#confirm-yes').click();
  await page.locator('#state[data-state="running"]').waitFor();
  assert.equal(posts.length, 1);
  assert.equal(posts[0].token, 'isolated-form-test-token');
  const expected = structuredClone(defaults);
  expected.experiment.rounds = 2;
  expected.scenic.mobility_demand_rate = 1.25;
  expected.scenic.traffic_pattern = 'to_city_center';
  assert.deepEqual(posts[0].body, {config: expected, confirmed: true});
  assert.equal(await page.locator('#start').isDisabled(), true);
  assert.equal(await field('experiment.rounds').isDisabled(), true);
});

test('known non-RGB agents require an explicit compatible choice before confirmation', async t => {
  const app = await attackFixture(t, config => { config.scenic.pcla_agent = 'carl_roach_0'; });
  const {page, field, posts} = app;
  const agent = field('scenic.pcla_agent');
  assert.equal(await agent.inputValue(), 'carl_roach_0');
  assert.equal(await agent.evaluate(element => element.validity.customError), true);
  assert.match(await page.locator('#camera-compatibility-note').innerText(), /no RGB camera sensors/);
  await page.locator('#start').click();
  assert.equal(await page.locator('#confirmation').isVisible(), false);
  assert.equal(posts.length, 0);
  await field('scenic.test_parameters.stop_sign.enabled').uncheck();
  assert.equal(await agent.evaluate(element => element.validity.valid), true);
  await selectThreat(app, 'adversarial_perception');
  assert.equal(await agent.evaluate(element => element.validity.customError), true);
  await selectThreat(app, 'adversarial_driving');
  assert.equal(await agent.evaluate(element => element.validity.valid), true);
  await selectThreat(app, 'stop_sign_patch');
  await page.locator('#start').click();
  await page.locator('#confirmation').waitFor({state: 'visible'});
  assert.match(await page.locator('#confirmation-summary').innerText(), /scenario only/);
  await page.locator('#confirm-yes').click();
  await page.locator('#state[data-state="running"]').waitFor();
  assert.equal(posts.length, 1);
  assert.equal(posts[0].body.config.scenic.pcla_agent, 'carl_roach_0');
  assert.equal(posts[0].body.config.scenic.test_parameters.stop_sign.enabled, false);
});

test('JSON patch enablement and agent selection update camera compatibility without silent changes', async t => {
  const {page, field, posts} = await attackFixture(t, config => { config.scenic.pcla_agent = 'carl_roach_0'; });
  await page.locator('#json-mode').check();
  await openSettings(page, 'json');
  const parameters = JSON.parse(await page.locator('#test-json').inputValue());
  parameters.stop_sign.enabled = false;
  await page.locator('#test-json').fill(JSON.stringify(parameters));
  assert.equal(await field('scenic.test_parameters.stop_sign.enabled').isChecked(), false);
  assert.equal(await field('scenic.test_parameters.stop_sign.enabled').isDisabled(), true);
  assert.equal(await field('scenic.pcla_agent').evaluate(element => element.validity.valid), true);
  parameters.stop_sign.enabled = true;
  await page.locator('#test-json').fill(JSON.stringify(parameters));
  assert.equal(await field('scenic.test_parameters.stop_sign.enabled').isChecked(), true);
  assert.equal(await field('scenic.pcla_agent').evaluate(element => element.validity.customError), true);
  await closeSettings(page, 'json');
  await field('scenic.pcla_agent').selectOption('tfv6_visiononly');
  assert.equal(await field('scenic.pcla_agent').evaluate(element => element.validity.valid), true);
  assert.equal(await page.locator('#camera-compatibility-note').isVisible(), false);
  assert.equal(await field('scenic.security_scenario').inputValue(), 'stop_sign_patch');
  assert.equal(JSON.parse(await page.locator('#test-json').inputValue()).stop_sign.enabled, true);
  await page.locator('#start').click();
  await page.locator('#confirmation').waitFor({state: 'visible'});
  await page.locator('#confirm-no').click();
  assert.equal(posts.length, 0);
});

test('custom stop-sign appearance preserves plain text, RGB colors and review settings', async t => {
  const {page, field, posts} = await attackFixture(t);
  await openSettings(page, 'patch');
  const mode = field('scenic.test_parameters.stop_sign.mode');
  assert.equal(await mode.inputValue(), 'custom_text');
  assert.equal(await field('scenic.test_parameters.stop_sign.minimum_red').count(), 0);
  assert.equal(await field('scenic.test_parameters.stop_sign.red_dominance').count(), 0);
  const text = '  <img src=x onerror="window.patchExecuted=true">\nSTOP & GO  ';
  await field('scenic.test_parameters.stop_sign.text').fill(text);
  await field('scenic.test_parameters.stop_sign.background_rgb').fill('#123456');
  await field('scenic.test_parameters.stop_sign.text_rgb').fill('#fedcba');
  await field('scenic.test_parameters.stop_sign.font_scale').fill('.275');
  const preview = page.locator('#patch-preview');
  assert.equal(await preview.getAttribute('data-background'), '#123456');
  assert.equal(await preview.getAttribute('data-text-color'), '#fedcba');
  assert.deepEqual(await preview.evaluate(canvas => Array.from(canvas.getContext('2d').getImageData(194, 32, 1, 1).data)), [18,52,86,255], 'Custom board retains the chosen background');
  assert.deepEqual(await preview.evaluate(canvas => Array.from(canvas.getContext('2d').getImageData(45, 60, 1, 1).data)), [180,0,0,255], 'Original sign remains red beside the attack board');
  assert.equal(await preview.evaluate(canvas => canvas.getContext('2d').getImageData(157, 80, 1, 1).data[3]), 0, 'Visible gap separates the original sign and board');
  assert.ok(await preview.evaluate(canvas => canvas.getContext('2d').getImageData(244, 170, 1, 1).data[3]) > 0, 'Separate board has its own stand');
  assert.ok(Number(await preview.getAttribute('data-lines')) > 1);
  assert.ok((await preview.getAttribute('aria-label')).includes(text));
  if (process.env.SCENIC_TEST_SCREENSHOT_DIR) await preview.screenshot({path:path.join(process.env.SCENIC_TEST_SCREENSHOT_DIR, 'separate-board-preview.png')});
  await closeSettings(page, 'patch');
  await page.locator('#json-mode').check();
  await openSettings(page, 'json');
  const parameters = JSON.parse(await page.locator('#test-json').inputValue());
  assert.equal(parameters.stop_sign.text, text);
  assert.deepEqual(parameters.stop_sign.background_rgb, [18,52,86]);
  assert.deepEqual(parameters.stop_sign.text_rgb, [254,220,186]);
  assert.equal(parameters.stop_sign.font_scale, .275);
  assert.equal(await preview.isVisible(), false);
  parameters.stop_sign.background_rgb = [1,2,3];
  parameters.stop_sign.text_rgb = [40,50,60];
  await page.locator('#test-json').fill(JSON.stringify(parameters));
  assert.equal(await preview.getAttribute('data-background'), '#010203');
  await closeSettings(page, 'json');
  await page.locator('#json-mode').uncheck();
  await openSettings(page, 'patch');
  assert.equal(await field('scenic.test_parameters.stop_sign.background_rgb').inputValue(), '#010203');
  assert.equal(await field('scenic.test_parameters.stop_sign.text_rgb').inputValue(), '#28323c');
  assert.equal(await field('scenic.test_parameters.stop_sign.text').inputValue(), text);
  await mode.selectOption('blue_stop');
  assert.equal(await field('scenic.test_parameters.stop_sign.text').isDisabled(), true);
  assert.equal(await field('scenic.test_parameters.stop_sign.minimum_red').count(), 0);
  assert.equal(await preview.getAttribute('data-mode'), 'blue_stop');
  await mode.selectOption('custom_text');
  assert.equal(await field('scenic.test_parameters.stop_sign.text').inputValue(), text);
  await closeSettings(page, 'patch');
  await page.locator('#start').click();
  await page.locator('#confirmation').waitFor({state: 'visible'});
  const summary = await page.locator('#confirmation-summary').innerText();
  assert.ok(summary.includes(text.trim()));
  assert.match(summary, /Background RGB: 1, 2, 3/);
  assert.match(summary, /Text RGB: 40, 50, 60/);
  assert.equal(await page.locator('#confirmation-summary img').count(), 0);
  assert.equal(await page.evaluate(() => window.patchExecuted), undefined);
  await page.locator('#confirm-yes').click();
  await page.locator('#state[data-state="running"]').waitFor();
  assert.equal(posts.length, 1);
  assert.deepEqual(posts[0].body.config.scenic.test_parameters.stop_sign, parameters.stop_sign);
});

test('stop-sign text validates Unicode character and line limits without trimming', async t => {
  const {page, field, posts} = await attackFixture(t);
  await openSettings(page, 'patch');
  const text = field('scenic.test_parameters.stop_sign.text');
  await text.fill('\u{1f6d1}'.repeat(240));
  assert.equal(await text.evaluate(element => element.validity.valid), true);
  await text.fill('\u{1f6d1}'.repeat(241));
  assert.equal(await text.evaluate(element => element.validity.customError), true);
  await closeSettings(page, 'patch', true);
  await page.locator('#start').click();
  await page.locator('#patch-settings-dialog').waitFor({state: 'visible'});
  assert.equal(await page.locator('#confirmation').isVisible(), false);
  await text.fill('1\n2\n3\n4\n5\n6\n7');
  assert.equal(await text.evaluate(element => element.validity.customError), true);
  await text.fill('  ');
  assert.equal(await text.evaluate(element => element.validity.valid), true);
  await closeSettings(page, 'patch');
  await page.locator('#json-mode').check();
  await openSettings(page, 'json');
  const parameters = JSON.parse(await page.locator('#test-json').inputValue());
  assert.equal(parameters.stop_sign.text, '  ');
  parameters.stop_sign.text = 'STOP\tGO';
  await page.locator('#test-json').fill(JSON.stringify(parameters));
  await closeSettings(page, 'json', true);
  await page.locator('#start').click();
  assert.equal(await page.locator('#confirmation').isVisible(), false);
  assert.match(await page.locator('#error').innerText(), /control characters/);
  assert.equal(posts.length, 0);
});

test('settings dialogs retain edits through Done and Escape and submit the saved values', async t => {
  // A custom selector permits this dialog test's nonstandard timestep; native AV agents require 20 Hz.
  const {page, field, posts} = await attackFixture(t,config=>{config.scenic.pcla_agent='unmeasured_agent';});
  const settings = [
    {key: 'sign', path: 'experiment.candidate_limit', value: '4'},
    {key: 'simulation', path: 'scenic.timestep', value: '.025'},
    {key: 'simulation', path: 'scenic.weather', value: 'WetCloudySunset', select: true},
    {key: 'patch', path: 'scenic.test_parameters.stop_sign.text', value: 'GIVE WAY'},
    {key: 'scenario', path: 'scenic.test_parameters.placement.road_id', value: '123', safety: 'cut_in'},
    {key: 'sensor', path: 'scenic.test_parameters.sensor.id', value: 'speed_input', threat: 'sensor_spoofing'},
    {key: 'perception', path: 'scenic.test_parameters.perception.camera_id', value: 'front_rgb', threat: 'adversarial_perception'},
    {key: 'traffic-control', path: 'scenic.test_parameters.traffic_control.radius_m', value: '95', threat: 'traffic_control_spoofing'},
    {key: 'driving', path: 'scenic.test_parameters.driving.weave_amplitude', value: '.4', threat: 'adversarial_driving'},
    {key: 'connection', path: 'connection.carla_timeout_s', value: '75'},
    {key: 'connection', path: 'connection.metsr_client_timestep', value: '.025'},
  ];
  for (const setting of settings) {
    if (setting.safety) await field('scenic.safety_scenario').selectOption(setting.safety);
    if (setting.threat) await field('scenic.security_scenario').selectOption(setting.threat);
    const input = field(setting.path);
    assert.equal(await input.isVisible(), false, `${setting.key}: detailed field starts hidden`);
    const dialog = await openSettings(page, setting.key);
    assert.equal(await input.isVisible(), true);
    assert.equal(await dialog.getAttribute('aria-labelledby') !== null, true, 'Dialogs have an accessible title');
    if (setting.select) await input.selectOption(setting.value);
    else await input.fill(setting.value);
    await closeSettings(page, setting.key);
    await openSettings(page, setting.key);
    assert.equal(Number.isNaN(Number(setting.value)) ? await input.inputValue() : Number(await input.inputValue()),
      Number.isNaN(Number(setting.value)) ? setting.value : Number(setting.value), `${setting.key}: Done retains edits`);
    await closeSettings(page, setting.key, true);
    assert.equal(await input.isVisible(), false);
  }
  await openSettings(page, 'scenic');
  const extras = JSON.parse(await page.locator('#scenic-extras').inputValue());
  extras.attack_start_s = 7.25;
  await page.locator('#scenic-extras').fill(JSON.stringify(extras));
  await closeSettings(page, 'scenic', true);
  await openSettings(page, 'scenic');
  assert.equal(JSON.parse(await page.locator('#scenic-extras').inputValue()).attack_start_s, 7.25);
  await closeSettings(page, 'scenic');
  await field('scenic.security_scenario').selectOption('stop_sign_patch');
  await field('scenic.safety_scenario').selectOption('none');
  assert.equal(await field('scenic.test_parameters.stop_sign.enabled').isVisible(), true, 'Checkbox stays in the main panel');
  assert.equal(await field('experiment.paired').isVisible(), true);
  assert.equal(await field('scenic.allow_bubble_spawns').isVisible(), true);
  await page.locator('#start').click();
  await page.locator('#confirm-yes').click();
  await page.locator('#state[data-state="running"]').waitFor();
  assert.equal(posts.length, 1);
  for (const setting of settings) {
    const actual = setting.path.split('.').reduce((value, key) => value[key], posts[0].body.config);
    assert.equal(String(actual), String(Number.isNaN(Number(setting.value)) ? setting.value : Number(setting.value)),
      `${setting.key}: submitted value`);
  }
  assert.equal(posts[0].body.config.scenic.attack_start_s, 7.25);
  for (const key of ['sign', 'simulation', 'patch', 'connection', 'capture', 'scenic']) {
    assert.equal(await page.locator(`#${key}-settings-open`).isEnabled(), true, `${key}: settings can be inspected during a run`);
    const dialog = await openSettings(page, key);
    assert.equal(await dialog.locator('.settings-mode-help').innerText(),
      'View-only mode: changes of configuration will only influence the next experiments by clicking Start experiment');
    assert.equal(await dialog.locator('input, textarea').evaluateAll(inputs => inputs.every(input => input.matches(':disabled'))), true);
    assert.equal(await page.locator(`#${key}-settings-done`).innerText(), 'Close');
    assert.equal(await dialog.evaluate(element => element.scrollTop), 0, 'View-only settings open at the title, including long windows');
    assert.equal(await page.locator(`#${key}-settings-title`).evaluate(element => element === document.activeElement), true);
    assert.equal(await page.locator('#field-tooltip').isVisible(), false, 'Opening view-only settings does not autofocus help');
    await closeSettings(page, key);
  }
  assert.equal(await field('scenic.timestep').isDisabled(), true, 'Dialog fields share the running configuration lock');
  assert.equal(await page.locator('#scenic-extras').isDisabled(), true);
  assert.equal(await page.locator('#refresh-agents').isDisabled(), true);
  assert.equal(posts.length, 1, 'Browsing settings does not submit another experiment');
});

test('view-only settings and help remain browsable through startup, status polls and cancellation', async t => {
  const {page, field, posts, setStatus} = await attackFixture(t, config => { config.v2x.enabled = true; });
  await page.locator('#json-mode').check();
  const parameters = await page.locator('#test-json').inputValue();
  let releaseStart;
  const startGate = new Promise(resolve => { releaseStart = resolve; });
  t.after(() => releaseStart());
  await page.route('**/api/start', async route => { await startGate; await route.continue(); });
  await page.locator('#start').click();
  await page.locator('#confirm-yes').click();
  assert.equal(await page.locator('#start').innerText(), 'Starting…');
  const dialog = await openSettings(page, 'capture');
  assert.equal(await field('v2x.backend').inputValue(), 'sim5g_pc5');
  assert.equal(await page.locator('#config-fields input, #config-fields textarea')
    .evaluateAll(inputs => inputs.every(input => input.matches(':disabled'))), true, 'Non-dropdown inputs are locked before the start request finishes');
  await field('v2x.backend').selectOption('abstract');
  assert.match(await page.locator('#v2x-backend-description').innerText(), /does not simulate radio/);
  await page.locator('#v2x-backend-help').click();
  assert.equal(await page.locator('#field-tooltip').isVisible(), true);
  releaseStart();
  await page.locator('#state[data-state="running"]').waitFor();
  for (const message of ['Loading map geometry', 'Initializing ego vehicle']) {
    setStatus({message});
    await page.waitForFunction(text => document.getElementById('status-message').textContent === text, message);
    assert.equal(await dialog.isVisible(), true, 'Polling must not close a presentation window');
    assert.equal(await page.locator('#field-tooltip').isVisible(), true, 'Polling must not dismiss field help');
    assert.equal(await field('v2x.backend').inputValue(), 'abstract', 'Polling preserves the next-run selection');
  }
  if (process.env.SCENIC_TEST_SCREENSHOT_DIR) await page.screenshot({path:path.join(process.env.SCENIC_TEST_SCREENSHOT_DIR, 'view-only-capture.png')});
  await closeSettings(page, 'capture', true);
  await openSettings(page, 'json');
  assert.equal(await page.locator('#test-json').inputValue(), parameters);
  assert.equal(await page.locator('#test-json').isEditable(), false);
  setStatus({state:'cancelling'});
  await page.locator('#state[data-state="cancelling"]').waitFor();
  assert.equal(await page.locator('#json-settings-dialog').isVisible(), true);
  assert.equal(await page.locator('#json-mode').isDisabled(), true);
  await closeSettings(page, 'json');
  setStatus({state:'completed'});
  await page.locator('#start:not([disabled])').waitFor();
  assert.equal(await field('scenic.ego_controller').isEnabled(), true);
  assert.equal(await field('scenic.timestep').isEnabled(), true);
  assert.equal(await page.locator('#json-mode').isEnabled(), true);
  assert.equal(await page.locator('#test-json').isEnabled(), true);
  assert.equal(await field('scenic.test_parameters.stop_sign.text').isDisabled(), true, 'JSON-managed fields remain disabled after the run');
  assert.equal(await field('scenic.test_parameters.sensor.id').isDisabled(), true, 'Inactive threat inputs remain disabled after the run');
  assert.equal(await page.locator('#refresh-agents').isEnabled(), true);
  assert.equal(await page.locator('#scenic-extras').isEnabled(), true);
  assert.equal(await field('v2x.backend').inputValue(), 'abstract', 'Completion retains the backend selection for the next experiment');
  await openSettings(page, 'simulation');
  assert.equal(await page.locator('#simulation-settings-done').innerText(), 'Done');
  await field('experiment.rounds').fill('7');
  await closeSettings(page, 'simulation');
  assert.equal(posts.length, 1);
  assert.deepEqual(posts[0].body.config.scenic.test_parameters, JSON.parse(parameters));
});

test('dropdown changes leave the active run unchanged and apply only to the next confirmed experiment', async t => {
  const {page, field, posts, panelPosts, v2xPosts, setStatus} = await attackFixture(t, config => { config.v2x.enabled = true; });
  await page.locator('#start').click();
  await page.locator('#confirm-yes').click();
  await page.locator('#state[data-state="running"]').waitFor();
  const original = structuredClone(posts[0].body.config);
  assert.equal(await page.locator('#launch-help').innerText(),
    'View-only mode: changes of configuration will only influence the next experiments by clicking Start experiment');
  await field('scenic.ego_controller').selectOption('autopilot');
  assert.equal(await field('scenic.security_scenario').inputValue(), 'none');
  assert.equal(await field('scenic.pcla_agent').isVisible(), false);
  await field('scenic.ego_controller').selectOption('pcla');
  await field('scenic.pcla_agent').selectOption('impromptu_vla');
  await openSettings(page, 'connection');
  assert.equal(await field('impromptu_vla.endpoint').isVisible(), true);
  assert.equal(await field('impromptu_vla.endpoint').isDisabled(), true);
  await closeSettings(page, 'connection');
  await field('scenic.security_scenario').selectOption('sensor_spoofing');
  await openSettings(page, 'sensor');
  await field('scenic.test_parameters.sensor.kind').selectOption('gnss');
  assert.equal(await field('scenic.test_parameters.sensor.gnss_offset.0').isVisible(), true);
  assert.equal(await field('scenic.test_parameters.sensor.gnss_offset.0').isDisabled(), true);
  await closeSettings(page, 'sensor');
  await openSettings(page, 'capture');
  await field('v2x.backend').selectOption('sim5g_uu');
  await field('v2x.process_mode').selectOption('external');
  assert.equal(await field('v2x.host').isVisible(), true);
  assert.equal(await field('v2x.host').isDisabled(), true);
  setStatus({state:'cancelling'});
  await page.locator('#state[data-state="cancelling"]').waitFor();
  assert.equal(await field('v2x.backend').inputValue(), 'sim5g_uu');
  assert.equal(await field('v2x.backend').isEnabled(), true);
  await closeSettings(page, 'capture');
  await field('scenic.safety_scenario').selectOption('cut_in');
  await openSettings(page, 'scenario');
  await field('scenic.test_parameters.trigger.mode').selectOption('distance');
  await closeSettings(page, 'scenario');
  await field('scenic.safety_scenario').selectOption('none');
  await openSettings(page, 'scenario');
  await closeSettings(page, 'scenario'); // Invalid next-run drafts must not trap the presenter.
  assert.equal(posts.length, 1);
  assert.deepEqual(posts[0].body.config, original, 'The submitted configuration stays unchanged');
  assert.deepEqual(panelPosts, [], 'Previewing does not alter live panel processing');
  assert.deepEqual(v2xPosts, [], 'Previewing does not send runtime V2X commands');
  setStatus({state:'failed'});
  await page.locator('#start:not([disabled])').waitFor();
  const next = structuredClone(original);
  next.scenic.pcla_agent = 'impromptu_vla';
  next.scenic.security_scenario = 'sensor_spoofing';
  next.scenic.test_parameters.sensor.kind = 'gnss';
  next.v2x.backend = 'sim5g_uu';
  next.v2x.process_mode = 'external';
  for (const [key, value] of Object.entries({
    'scenic.ego_controller': next.scenic.ego_controller,
    'scenic.pcla_agent': next.scenic.pcla_agent,
    'scenic.security_scenario': next.scenic.security_scenario,
    'scenic.test_parameters.sensor.kind': next.scenic.test_parameters.sensor.kind,
    'v2x.backend': next.v2x.backend,
    'v2x.process_mode': next.v2x.process_mode,
  })) assert.equal(await field(key).inputValue(), value, `${key}: next-run selection retained`);
  assert.equal(await page.locator('#sensor-settings-open').isVisible(), true);
  await page.locator('#start').click();
  await page.locator('#scenario-settings-dialog').waitFor({state:'visible'});
  assert.equal(posts.length, 1, 'An incompatible next-run draft cannot launch');
  assert.equal(await page.locator('#confirmation').isVisible(), false);
  await field('scenic.test_parameters.trigger.mode').selectOption('time');
  await closeSettings(page, 'scenario');
  await page.locator('#start').click();
  assert.equal(posts.length, 1, 'Opening confirmation does not change or start an experiment');
  assert.match(await page.locator('#confirmation-summary').innerText(), /impromptu_vla/);
  assert.match(await page.locator('#confirmation-summary').innerText(), /Simu5G NR Uu/);
  await Promise.all([
    page.waitForResponse(response => response.url().endsWith('/api/start') && response.request().method() === 'POST'),
    page.locator('#confirm-yes').click(),
  ]);
  assert.equal(posts.length, 2);
  assert.deepEqual(posts[1].body.config, next, 'Retained dropdown changes apply to the next confirmed experiment');
});

test('invalid detailed settings block Done and reopen on Start without losing edits', async t => {
  const {page, field, posts} = await attackFixture(t);
  await openSettings(page, 'simulation');
  await field('scenic.timestep').fill('0');
  await page.locator('#simulation-settings-done').click();
  assert.equal(await page.locator('#simulation-settings-dialog').isVisible(), true);
  assert.equal(await field('scenic.timestep').evaluate(element => element.validity.valid), false);
  await closeSettings(page, 'simulation', true);
  await page.locator('#start').click();
  await page.locator('#simulation-settings-dialog').waitFor({state: 'visible'});
  assert.equal(await field('scenic.timestep').inputValue(), '0');
  assert.equal(await page.locator('#confirmation').isVisible(), false);
  assert.equal(posts.length, 0);
  await field('scenic.timestep').fill('.05');
  await closeSettings(page, 'simulation');
  await page.locator('#start').click();
  await page.locator('#confirmation').waitFor({state: 'visible'});
  await page.locator('#confirm-no').click();
  await field('scenic.pcla_agent').selectOption('carl_roach_0');
  await openSettings(page, 'patch');
  await field('scenic.test_parameters.stop_sign.font_scale').fill('0');
  assert.equal(await field('scenic.pcla_agent').evaluate(element => element.validity.customError), true,
    'An unrelated invalid setting must not clear the incompatible-agent error');
  await closeSettings(page, 'patch', true);
  await page.locator('#start').click();
  assert.equal(await page.locator('#patch-settings-dialog').isVisible(), false,
    'An earlier inline error remains accessible instead of being covered by a later invalid dialog');
  assert.equal(await field('scenic.pcla_agent').evaluate(element => element === document.activeElement), true);
  await field('scenic.pcla_agent').selectOption('tfv6_visiononly');
  await page.locator('#start').click();
  await page.locator('#patch-settings-dialog').waitFor({state: 'visible'});
  assert.equal(await field('scenic.test_parameters.stop_sign.font_scale').evaluate(element => element === document.activeElement), true);
  await field('scenic.test_parameters.stop_sign.font_scale').fill('.22');
  await closeSettings(page, 'patch');
  assert.equal(posts.length, 0);
});

test('ego-centered control sends the selected mode only to the current analysis frame', async t => {
  const {page, posts, setStatus} = await attackFixture(t);
  const toggle = page.locator('#ego-centered-toggle');
  assert.equal(await toggle.isVisible(), true);
  assert.equal(await toggle.isDisabled(), true);
  assert.equal(await toggle.getAttribute('aria-pressed'), 'true');
  setStatus({analysis_url: '/analysis'});
  await page.locator('#ego-centered-toggle:not([disabled])').waitFor();
  const messages = () => page.locator('#analysis-frame').evaluate(element => element.contentWindow.egoMessages);
  await page.waitForFunction(() => document.getElementById('analysis-frame').contentWindow.egoMessages?.length === 1);
  assert.deepEqual(await messages(), [{type: 'tracr-set-ego-centered', enabled: true}]);
  await toggle.click();
  await page.waitForFunction(() => document.getElementById('analysis-frame').contentWindow.egoMessages.length === 2);
  assert.equal(await toggle.getAttribute('aria-pressed'), 'false');
  assert.deepEqual((await messages()).at(-1), {type: 'tracr-set-ego-centered', enabled: false});
  setStatus({analysis_url: '/analysis?replacement'});
  await page.waitForFunction(() => document.getElementById('analysis-frame').contentWindow.location.search === '?replacement' &&
    document.getElementById('analysis-frame').contentWindow.egoMessages?.length === 1);
  assert.deepEqual(await messages(), [{type: 'tracr-set-ego-centered', enabled: false}], 'Frame reload retains the selected mode');
  await page.evaluate(() => {
    const frame = document.getElementById('analysis-frame').contentWindow;
    window.dispatchEvent(new MessageEvent('message', {data: {type: 'tracr-analysis-ready'}, origin: 'https://untrusted.invalid', source: frame}));
    window.dispatchEvent(new MessageEvent('message', {data: {type: 'tracr-analysis-ready'}, origin: location.origin, source: window}));
  });
  await page.frames().find(frame => frame.url().endsWith('/analysis?replacement')).evaluate(() =>
    parent.postMessage({type: 'tracr-analysis-ready'}, location.origin));
  await page.waitForFunction(() => document.getElementById('analysis-frame').contentWindow.egoMessages.length >= 2);
  assert.equal((await messages()).length, 2, 'Only a matching source and origin can request a mode resend');
  await toggle.click();
  await page.waitForFunction(() => document.getElementById('analysis-frame').contentWindow.egoMessages.length === 3);
  assert.deepEqual((await messages()).at(-1), {type: 'tracr-set-ego-centered', enabled: true});
  assert.equal(posts.length, 0, 'Changing the view never starts a simulation');
});

test('all configuration choices fit one desktop screen across threats and JSON mode', async t => {
  const {page, field, posts} = await attackFixture(t, (config, data) => {
    config.scenic.safety_scenario = 'sudden_braking';
    const agent = data.pcla_catalog.agents.find(item => item.selector === config.scenic.pcla_agent);
    agent.note = 'Long saved benchmark notes must remain available without expanding the compact configuration panel. '.repeat(12);
    agent.camera_note = 'RGB camera compatibility information remains available with the agent controls. '.repeat(8);
  });
  const screenshotDir = process.env.SCENIC_TEST_SCREENSHOT_DIR;
  if (screenshotDir) fs.mkdirSync(screenshotDir, {recursive: true});
  assert.equal(await page.locator('dialog dialog').count(), 0, 'Detailed settings use sibling dialogs');
  const assertFits = async label => {
    const geometry = await page.locator('.sidebar').evaluate(sidebar => {
      const bounds = element => {
        const {top, right, bottom, left, width, height} = element.getBoundingClientRect();
        return {top, right, bottom, left, width, height};
      };
      const controls = Array.from(sidebar.querySelectorAll('input, select, textarea, button')).filter(element => {
        const rect = element.getBoundingClientRect();
        return rect.width && rect.height && getComputedStyle(element).visibility !== 'hidden';
      });
      return {
        sidebar: bounds(sidebar), viewport: {width: innerWidth, height: innerHeight},
        controls: controls.map(element => ({id: element.id, ...bounds(element)})),
        scrollHeight: sidebar.scrollHeight, clientHeight: sidebar.clientHeight,
        scrollWidth: sidebar.scrollWidth, clientWidth: sidebar.clientWidth,
      };
    });
    assert.ok(geometry.sidebar.top >= 0 && geometry.sidebar.bottom <= geometry.viewport.height,
      `${label}: complete sidebar must fit the viewport: ${JSON.stringify(geometry.sidebar)}`);
    assert.ok(geometry.scrollHeight <= geometry.clientHeight + 1, `${label}: sidebar must not need internal vertical scrolling`);
    assert.ok(geometry.scrollWidth <= geometry.clientWidth + 1, `${label}: sidebar must not overflow horizontally`);
    for (const control of geometry.controls) {
      assert.ok(control.top >= 0 && control.left >= 0 && control.bottom <= geometry.viewport.height &&
        control.right <= geometry.viewport.width, `${label}: ${control.id} must be immediately visible: ${JSON.stringify(control)}`);
    }
    for (const key of ['experiment.paired', 'scenic.allow_bubble_spawns']) {
      assert.equal(await field(key).isVisible(), true, `${label}: ${key} checkbox remains visible`);
    }
    assert.equal(await page.locator('#json-mode').isVisible(), true);
    assert.equal(await page.locator('#start').isVisible(), true);
    assert.equal(await page.locator('#cancel').isVisible(), true);
  };
  for (const viewport of [{width: 1366, height: 768}, {width: 1280, height: 720}]) {
    await page.setViewportSize(viewport);
    for (const threat of apiDefaults.security_scenarios) {
      await field('scenic.security_scenario').selectOption(threat);
      await assertFits(`${viewport.width}x${viewport.height}, ${threat}`);
    }
    await field('scenic.security_scenario').selectOption('stop_sign_patch');
    assert.equal(await field('scenic.test_parameters.stop_sign.enabled').isVisible(), true);
    if (screenshotDir) await page.screenshot({path: path.join(screenshotDir, `configuration-${viewport.width}x${viewport.height}.png`)});
    await page.locator('#json-mode').check();
    await assertFits(`${viewport.width}x${viewport.height}, JSON mode`);
    assert.equal(await page.locator('#json-settings-open').isVisible(), true);
    assert.equal(await page.locator('#test-json').isVisible(), false, 'JSON editing does not expand the sidebar');
    await page.locator('#json-mode').uncheck();
  }
  assert.equal(posts.length, 0);
});

test('detailed settings fit a narrow viewport and remain keyboard dismissible', async t => {
  const {page, field} = await attackFixture(t);
  const screenshotDir = process.env.SCENIC_TEST_SCREENSHOT_DIR;
  if (screenshotDir) {
    fs.mkdirSync(screenshotDir, {recursive: true});
    await page.screenshot({path: path.join(screenshotDir, 'default-desktop.png'), fullPage: true});
  }
  await openSettings(page, 'patch');
  assert.equal(await page.locator('#field-tooltip').isVisible(), false, 'Opening a dialog does not open field help over its inputs');
  assert.equal(await field('scenic.test_parameters.stop_sign.mode').evaluate(element => element === document.activeElement), true);
  if (screenshotDir) await page.screenshot({path: path.join(screenshotDir, 'patch-dialog-desktop.png')});
  await closeSettings(page, 'patch');
  await page.setViewportSize({width: 390, height: 844});
  if (screenshotDir) await page.screenshot({path: path.join(screenshotDir, 'configuration-mobile.png')});
  await page.locator('#patch-settings-open').scrollIntoViewIfNeeded();
  const dialog = await openSettings(page, 'patch');
  assert.equal(await page.locator('#field-tooltip').isVisible(), false);
  const bounds = await dialog.boundingBox();
  assert.ok(bounds.x >= 0 && bounds.x + bounds.width <= 390, 'Dialog stays within the viewport width');
  assert.ok(bounds.y >= 0 && bounds.y + bounds.height <= 844, 'Dialog scrolls within the viewport height');
  if (screenshotDir) await page.screenshot({path: path.join(screenshotDir, 'patch-dialog-mobile.png')});
  await field('scenic.test_parameters.stop_sign.text').fill('WAIT');
  await closeSettings(page, 'patch', true);
  await openSettings(page, 'patch');
  assert.equal(await field('scenic.test_parameters.stop_sign.text').inputValue(), 'WAIT');
  await closeSettings(page, 'patch');
});

test('every threat produces a complete configuration accepted by the Python backend', async t => {
  for (const threat of apiDefaults.security_scenarios) {
    await t.test(threat, async child => {
      const {page, posts} = await attackFixture(child, config => { config.scenic.security_scenario = threat; });
      await page.locator('#start').click();
      await page.locator('#confirm-yes').click();
      await page.locator('#state[data-state="running"]').waitFor();
      assert.equal(posts.length, 1);
      assert.equal(posts[0].body.config.scenic.security_scenario, threat);
    });
  }
});

test('vanilla autopilot clears incompatible attacks and submits without a PCLA selection', async t => {
  const {page, field, posts} = await attackFixture(t);
  await field('scenic.ego_controller').selectOption('autopilot');
  assert.equal(await field('scenic.security_scenario').inputValue(), 'none');
  assert.equal(await field('scenic.pcla_agent').isVisible(), false);
  assert.equal(await field('scenic.pcla_agent').isDisabled(), true);
  assert.equal(await field('scenic.security_scenario').locator('option[value="stop_sign_patch"]').isDisabled(), true);
  assert.equal(await field('scenic.security_scenario').locator('option[value="traffic_control_spoofing"]').isDisabled(), false);
  await page.locator('#start').click();
  assert.match(await page.locator('#confirmation-summary').innerText(), /CARLA autopilot \(Traffic Manager\)/);
  await page.locator('#confirm-yes').click();
  await page.locator('#state[data-state="running"]').waitFor();
  assert.equal(posts[0].body.config.scenic.ego_controller, 'autopilot');
  assert.equal(posts[0].body.config.scenic.security_scenario, 'none');
});

test('live visuals can be disabled and the running batch does not load or reopen panels', async t => {
  const f = await fixture(t);
  const {page, field, posts} = f;
  assert.equal(await field('performance.live_visuals').isChecked(), true);
  await field('performance.live_visuals').uncheck();
  await page.locator('#start').click();
  assert.match(await page.locator('#confirmation-summary').innerText(), /Live visuals & dashboard sync: Off/);
  await page.locator('#confirm-yes').click();
  await page.locator('#state[data-state="running"]').waitFor();
  assert.equal(posts[0].body.config.performance.live_visuals, false);
  f.setStatus({state:'running', session_id:'no-visuals', live_visuals:false,
    panels:{live_analysis:false, network_traffic:false, live_v2x:false},
    analysis_url:'/analysis/index.html'});
  await page.locator('#visuals-off-note').waitFor({state:'visible'});
  for (const key of ['live_analysis', 'network_traffic', 'live_v2x']) {
    assert.equal(await page.locator('#panel-' + key + '-toggle').isDisabled(), true);
    assert.equal(await page.locator('#panel-' + key + '-toggle').getAttribute('aria-expanded'), 'false');
  }
  assert.equal(await page.locator('#analysis-frame').getAttribute('src'), null);
  assert.equal(f.iframeHeartbeats(), 0);
  assert.equal(f.panelPosts.length, 0);
  if (process.env.SCENIC_TEST_SCREENSHOT_DIR) {
    await page.screenshot({path:path.join(process.env.SCENIC_TEST_SCREENSHOT_DIR, 'no-visuals.png'), fullPage:true});
  }
});

test('V2X and video settings retain exact values and are reviewed before submission', async t => {
  const {page, field, posts} = await attackFixture(t);
  await openSettings(page, 'capture');
  assert.equal(await field('v2x.backend').isVisible(), false);
  assert.equal(await field('v2x.host').isVisible(), false);
  assert.equal(await field('recording.output_dir').isVisible(), false);
  await field('v2x.enabled').check();
  await field('v2x.process_mode').selectOption('external');
  await field('v2x.host').fill('simu5g-server');
  await field('v2x.port').fill('9101');
  await field('v2x.every_n_steps').fill('3');
  await field('v2x.max_vehicles').fill('40');
  await field('v2x.max_messages').fill('100');
  assert.equal(await field('v2x.backend').inputValue(), 'sim5g_pc5');
  assert.equal(await field('v2x.require_simu5g').count(), 0);
  await field('recording.enabled').check();
  await field('recording.fps').fill('60');
  assert.equal(await field('recording.fps').evaluate(element => element.validity.valid), false);
  assert.match(await field('recording.fps').evaluate(element => element.validationMessage), /simulation tick rate/);
  await field('recording.fps').fill('12');
  await field('recording.output_dir').fill('/tmp/chai-demo-videos');
  if (process.env.SCENIC_TEST_SCREENSHOT_DIR) await page.screenshot({path:path.join(process.env.SCENIC_TEST_SCREENSHOT_DIR, 'capture-dialog.png')});
  await closeSettings(page, 'capture');
  await page.locator('#start').click();
  const summary = await page.locator('#confirmation-summary').innerText();
  assert.match(summary, /Simu5G LTE D2D\/PC5 at simu5g-server:9101/);
  assert.match(summary, /12 FPS, \/tmp\/chai-demo-videos/);
  await page.locator('#confirm-yes').click();
  await page.locator('#state[data-state="running"]').waitFor();
  assert.equal(posts[0].body.config.v2x.every_n_steps, 3);
  assert.equal(posts[0].body.config.v2x.max_vehicles, 40);
  assert.equal(posts[0].body.config.v2x.max_messages, 100);
  assert.equal(posts[0].body.config.recording.fps, 12);
  assert.equal(posts[0].body.config.recording.output_dir, '/tmp/chai-demo-videos');
});

test('V2X backend choices show their scope, retain disabled selections and submit exactly', async t => {
  const options = [
    ['abstract', 'Abstract (analytical)', /does not simulate radio PHY\/MAC/],
    ['veins', 'Veins 802.11p', /DSRC/],
    ['sim5g_uu', 'Simu5G NR Uu', /NR Uu cellular/],
    ['sim5g_pc5', 'Simu5G LTE D2D/PC5', /LTE D2D\/PC5 sidelink/],
  ];
  for (const [backend, label, explanation] of options) {
    await t.test(backend, async child => {
      const {page, field, posts} = await attackFixture(child);
      await openSettings(page, 'capture');
      assert.equal(await field('v2x.backend').isVisible(), false);
      assert.equal(await field('v2x.backend').isDisabled(), true);
      assert.equal(await page.locator('#simu5g-capacity-note').isVisible(), false);
      await field('v2x.enabled').check();
      assert.deepEqual(await field('v2x.backend').locator('option').evaluateAll(nodes => nodes.map(node => node.value)), options.map(option => option[0]));
      await field('v2x.backend').selectOption(backend);
      assert.match(await page.locator('#v2x-backend-description').innerText(), explanation);
      assert.equal(await page.locator('#simu5g-capacity-note').isVisible(), backend.startsWith('sim5g_'));
      await field('v2x.enabled').uncheck();
      assert.equal(await field('v2x.backend').isVisible(), false);
      assert.equal(await field('v2x.backend').isDisabled(), true);
      assert.equal(await page.locator('#simu5g-capacity-note').isVisible(), false);
      await field('v2x.enabled').check();
      assert.equal(await field('v2x.backend').inputValue(), backend);
      if (process.env.SCENIC_TEST_SCREENSHOT_DIR && ['abstract', 'sim5g_pc5'].includes(backend))
        await page.screenshot({path:path.join(process.env.SCENIC_TEST_SCREENSHOT_DIR, `v2x-${backend}.png`)});
      await closeSettings(page, 'capture');
      await page.locator('#start').click();
      assert.ok((await page.locator('#confirmation-summary').innerText()).includes('V2X: ' + label
        + ' — fresh managed process per trial'));
      await page.locator('#confirm-yes').click();
      await page.locator('#state[data-state="running"]').waitFor();
      assert.equal(posts[0].body.config.v2x.backend, backend);
      assert.equal(posts[0].body.config.v2x.enabled, true);
    });
  }
});

test('GPU requirements and AIM baseline limitation are explicit', async t => {
  const {page, field} = await attackFixture(t, (config, data) => {
    config.scenic.pcla_agent = 'tfv4_aim_1';
    data.pcla_catalog.agents[0].gpu = {requirement: 'Peak inference VRAM unmeasured', shared_12gb: 'profile_first', note: 'CARLA also consumes VRAM.'};
    data.pcla_catalog.agents[1].gpu = {requirement: 'Weight-only floor exceeds 12 GiB', shared_12gb: 'not_recommended', note: 'Before rendering.'};
  });
  assert.equal(await page.locator('#agent-behavior-note').isVisible(), true);
  assert.match(await page.locator('#agent-behavior-note').innerText(), /no dedicated stop-sign detector/);
  await page.setViewportSize({width:1440,height:900});
  const sidebar = await page.locator('.sidebar').boundingBox();
  assert.ok(sidebar.y + sidebar.height <= 720, 'AIM baseline warning must leave Start on screen');
  if (process.env.SCENIC_TEST_SCREENSHOT_DIR) await page.screenshot({path:path.join(process.env.SCENIC_TEST_SCREENSHOT_DIR, 'aim-baseline-warning.png')});
  await openSettings(page, 'connection');
  assert.equal(await page.locator('#gpu-requirements-body tr').count(), catalog.agents.length);
  assert.match(await page.locator('#gpu-requirements-body').innerText(), /Profile with CARLA first/);
  assert.match(await page.locator('#gpu-requirements-body').innerText(), /Not recommended/);
  if (process.env.SCENIC_TEST_SCREENSHOT_DIR) {
    await page.locator('#gpu-requirements').scrollIntoViewIfNeeded();
    await page.screenshot({path:path.join(process.env.SCENIC_TEST_SCREENSHOT_DIR, 'gpu-requirements.png')});
  }
  await closeSettings(page, 'connection');
  await field('scenic.security_scenario').selectOption('none');
  assert.equal(await page.locator('#agent-behavior-note').isVisible(), false);
});

test('network charts show sampled metrics, retain data gaps, and reset with each trial', async t => {
  const {page, setStatus} = await attackFixture(t);
  setStatus({network_metrics: {
    run: 3, phase: 'baseline', smoothing_window_s: 5,
    samples: [{time_s:0,arrived_vehicles:0,departed_vehicles:0,smoothed_speed_mps:9,ego_speed_mps:0,vehicle_count:10},
      {time_s:1,arrived_vehicles:2,departed_vehicles:null,smoothed_speed_mps:null,ego_speed_mps:20,vehicle_count:null},
      {time_s:2,arrived_vehicles:4,departed_vehicles:8,smoothed_speed_mps:6.5,ego_speed_mps:5.25,vehicle_count:12}], errors: {},
  }});
  await page.waitForFunction(() => document.getElementById('arrivals-value').textContent === '4');
  assert.equal(await page.locator('#speed-value').innerText(), '6.5 m/s');
  assert.equal(await page.locator('#ego-speed-value').innerText(), '5.3 m/s');
  assert.equal(await page.locator('#departures-value').innerText(), '8');
  assert.match(await page.locator('#network-metrics-label').innerText(), /Run 3 · Baseline/);
  const line = await page.locator('#speed-chart path[data-series="smoothed_speed_mps"]').getAttribute('d');
  assert.equal((line.match(/M/g) || []).length, 2, 'Missing samples split the line instead of drawing invented values');
  const egoLine = await page.locator('#speed-chart path[data-series="ego_speed_mps"]').getAttribute('d');
  assert.equal((egoLine.match(/M/g) || []).length, 1, 'Ego curve remains valid through an independent network gap');
  const departureLine = await page.locator('#arrivals-chart path[data-series="departed_vehicles"]').getAttribute('d');
  assert.equal((departureLine.match(/M/g) || []).length, 2);
  const egoPoints = egoLine.match(/[-\d.]+/g).map(Number);
  assert.ok(egoPoints.every((value, index) => index % 2 === 0 || value >= 22), 'Shared y-axis includes the larger ego maximum');
  assert.match(await page.locator('#arrivals-note').innerText(), /private EV\/GV/);
  assert.match(await page.locator('#departures-note').innerText(), /Lower bound/);
  assert.match(await page.locator('#ego-speed-note').innerText(), /unsmoothed/);
  if (process.env.SCENIC_TEST_SCREENSHOT_DIR) await page.locator('#network-traffic-card').screenshot({path: path.join(process.env.SCENIC_TEST_SCREENSHOT_DIR, 'network-charts-desktop.png')});
  setStatus({network_metrics: {run:4,phase:'attack',samples:[{time_s:0,arrived_vehicles:null,departed_vehicles:null,smoothed_speed_mps:null,ego_speed_mps:null}],errors:{arrivals:'Counter unavailable',departures:'Baseline unavailable',speed:'Partial vehicle query',ego_speed:'Invalid speed'}}});
  await page.waitForFunction(() => document.getElementById('network-metrics-label').textContent.startsWith('Run 4'));
  assert.equal(await page.locator('#arrivals-chart path').count(), 0);
  assert.equal(await page.locator('#arrivals-value').innerText(), '—');
  assert.equal(await page.locator('#departures-value').innerText(), '—');
  assert.equal(await page.locator('#ego-speed-value').innerText(), '—');
  assert.equal(await page.locator('#speed-chart path').count(), 0);
  assert.match(await page.locator('#arrivals-note').innerText(), /Counter unavailable/);
  assert.match(await page.locator('#speed-note').innerText(), /Partial vehicle query/);
  assert.match(await page.locator('#departures-note').innerText(), /Baseline unavailable/);
  assert.match(await page.locator('#ego-speed-note').innerText(), /Invalid speed/);
});

test('completed recordings provide downloads and explicit server-local paths', async t => {
  const {page, setStatus} = await attackFixture(t);
  setStatus({videos: [
    {run:1,phase:'baseline',view:'birdseye',url:'/sessions/example/videos/birdseye.avi',path:'/server/session/videos/birdseye.avi'},
    {run:1,phase:'baseline',view:'camera',url:null,path:'/external/chai/camera.avi'},
  ]});
  await page.locator('#recordings-list').waitFor({state:'visible'});
  assert.equal(await page.locator('#recordings-list a[download]').count(), 1);
  assert.match(await page.locator('#recordings-list').innerText(), /Saved on the Scenic dashboard server: \/external\/chai\/camera.avi/);
  assert.equal(await page.locator('#recordings-empty').isVisible(), false);
});

function liveV2XSnapshot(overrides = {}) {
  return {
    state:'active', run:1, round:1, phase:'baseline', selected_backend:'sim5g_uu',
    simulation_time_s:5, bridge_time_s:5, continuous:true, ego_bridge_id:1,
    vehicles:[
      {vehicle_id:1,metsr_vehicle_id:101,private_veh:true,is_ego:true,x:100,y:200,speed_mps:12},
      {vehicle_id:2,metsr_vehicle_id:102,private_veh:true,is_ego:false,x:170,y:250,speed_mps:10},
      {vehicle_id:3,metsr_vehicle_id:103,private_veh:true,is_ego:false,x:40,y:160,speed_mps:8},
    ],
    events:[
      {id:'e1',sender_id:1,receiver_id:2,sender_label:'Ego',receiver_label:'METS-R 102',status:'delivered',simulation_time_s:3,tx_time_s:3,rx_time_s:3.02,latency_ms:20,transmission_id:'tx-1',payload:{speed:12,text:'<img src="bad" onerror="alert(1)">'},received_payload:{speed:11}},
      {id:'e2',sender_id:2,receiver_id:1,sender_label:'METS-R 102',receiver_label:'Ego',status:'dropped',simulation_time_s:4,tx_time_s:4,rx_time_s:null,latency_ms:null,drop_reason:'radio_collision',payload:{speed:10},received_payload:null},
      {id:'e3',sender_id:1,receiver_id:3,sender_label:'Ego',receiver_label:'METS-R 103',status:'pending',simulation_time_s:5,tx_time_s:5,rx_time_s:null,latency_ms:null,payload:{speed:12},received_payload:null},
    ],
    counters:{pair_requests:3,physical_transmissions:3,received:1,dropped:1,pending:1,delivery_rate:.5,latency_p50_ms:20,latency_p95_ms:20},
    commands:[],log_url:'/sessions/live-session/v2x/run_1.jsonl',...overrides,
  };
}

async function showLiveV2X(fixture, snapshot = liveV2XSnapshot(), session = 'live-session') {
  fixture.setStatus({state:'running',session_id:session,v2x:snapshot,panels:{...allPanels}});
  await fixture.page.waitForFunction(() => document.getElementById('v2x-live-state').textContent === 'Active');
}

test('Live V2X renders actual outcomes, semantic payloads and a schematic Uu path', async t => {
  const f = await attackFixture(t);
  const {page} = f;
  assert.equal(await page.locator('#v2x-send-once').isDisabled(), true);
  await showLiveV2X(f);
  assert.equal(await page.locator('#v2x-count-pairs').innerText(), '3');
  assert.equal(await page.locator('#v2x-count-tx').innerText(), '3');
  assert.equal(await page.locator('#v2x-count-pdr').innerText(), '50.0%');
  assert.equal(await page.locator('#v2x-map path[data-status="delivered"]').count(), 1);
  assert.equal(await page.locator('#v2x-map path[data-status="dropped"]').count(), 1);
  assert.equal(await page.locator('#v2x-map path[data-status="pending"]').getAttribute('stroke-dasharray'), '7 5');
  assert.match(await page.locator('#v2x-map').textContent(), /Uu infrastructure/);
  assert.match(await page.locator('#v2x-map').textContent(), /Ego 101/);
  assert.match(await page.locator('#v2x-map').textContent(), /Vehicle 102/);
  assert.match(await page.locator('#v2x-map-note').innerText(), /schematic/);
  assert.equal(await page.locator('#v2x-log-download').isVisible(), true);
  await page.getByRole('button',{name:'Inspect V2X event e1',exact:true}).click();
  assert.match(await page.locator('#v2x-sent-payload').innerText(), /"speed": 12/);
  assert.match(await page.locator('#v2x-received-payload').innerText(), /"speed": 11/);
  assert.match(await page.locator('#v2x-inspector-meta').innerText(), /TX 3.000 s · RX 3.020 s/);
  assert.equal(await page.locator('#v2x-inspector img').count(), 0, 'Payload text cannot inject HTML');
  if (process.env.SCENIC_TEST_SCREENSHOT_DIR) await page.locator('#v2x-live-card').screenshot({path:path.join(process.env.SCENIC_TEST_SCREENSHOT_DIR,'live-v2x-desktop.png')});
  await page.setViewportSize({width:390,height:844});
  const overflow = await page.locator('#v2x-live-card').evaluate(card=>card.scrollWidth>card.clientWidth+1);
  assert.equal(overflow,false,'Live controls stay inside the mobile card');
  if (process.env.SCENIC_TEST_SCREENSHOT_DIR) await page.locator('#v2x-live-card').screenshot({path:path.join(process.env.SCENIC_TEST_SCREENSHOT_DIR,'live-v2x-mobile.png')});
});

test('Live V2X scoped commands queue once, reverse direction and await continuous acknowledgement', async t => {
  const f=await attackFixture(t),{page,v2xPosts}=f;
  await showLiveV2X(f);
  assert.equal(await page.locator('#v2x-sender').inputValue(),'1');
  assert.equal(await page.locator('#v2x-receiver').inputValue(),'2');
  await page.locator('#v2x-reverse').click();
  await page.locator('#v2x-send-once').click();
  await page.waitForFunction(()=>document.getElementById('v2x-command-feedback').textContent.includes('command-1 queued'));
  assert.deepEqual(v2xPosts[0],{body:{session:'live-session',run:1,action:'send_once',sender_id:2,receiver_id:1},token:'isolated-form-test-token'});
  assert.equal(await page.locator('#v2x-send-once').isDisabled(),true);
  f.setStatus({v2x:liveV2XSnapshot({commands:[{command_id:'command-1',status:'sent',message:'Pair submitted'}]})});
  await page.locator('#v2x-send-once:not([disabled])').waitFor();
  f.setStatus({v2x:liveV2XSnapshot({commands:[{command_id:'command-1',status:'delivered',message:'Actual reception confirmed'}]})});
  await page.waitForFunction(()=>document.getElementById('v2x-command-feedback').textContent.includes('Actual reception confirmed'));
  await page.locator('#v2x-live-continuous').click();
  await page.waitForFunction(()=>document.getElementById('v2x-command-feedback').textContent.includes('command-2 queued'));
  assert.deepEqual(v2xPosts[1].body,{session:'live-session',run:1,action:'set_continuous',enabled:false});
  assert.equal(await page.locator('#v2x-live-continuous').isChecked(),true,'A queued toggle does not invent a changed runtime state');
  f.setStatus({v2x:liveV2XSnapshot({continuous:false,commands:[{command_id:'command-2',status:'applied',message:'Continuous exchange paused'}]})});
  await page.waitForFunction(()=>!document.getElementById('v2x-live-continuous').checked);
  assert.match(await page.locator('#v2x-command-feedback').innerText(),/applied/);
});

test('Live V2X freezes only the filtered event log while map and counters continue', async t => {
  const f=await attackFixture(t),{page}=f;
  await showLiveV2X(f);
  await page.locator('#v2x-direction-filter').selectOption('inbox');
  assert.equal(await page.locator('#v2x-events-body tr').count(),1);
  assert.equal(await page.locator('#v2x-events-body tr').getAttribute('data-event-id'),'e2');
  await page.locator('#v2x-outcome-filter').selectOption('delivered');
  assert.equal(await page.locator('#v2x-events-body tr').count(),0);
  await page.locator('#v2x-direction-filter').selectOption('all');
  await page.locator('#v2x-outcome-filter').selectOption('all');
  await page.getByRole('button',{name:'Inspect V2X event e3',exact:true}).click();
  await page.locator('#v2x-freeze').click();
  const updated=liveV2XSnapshot();updated.simulation_time_s=6;
  updated.events[2]={...updated.events[2],status:'delivered',rx_time_s:5.1,received_payload:{speed:12},latency_ms:100};
  updated.counters.received=2;updated.counters.pending=0;
  f.setStatus({v2x:updated});
  await page.waitForFunction(()=>document.getElementById('v2x-count-rx').textContent==='2');
  assert.equal(await page.locator('#v2x-map path[data-status="delivered"]').count(),2);
  assert.match(await page.locator('#v2x-inspector-title').innerText(),/pending/);
  assert.equal(await page.locator('#v2x-received-payload').innerText(),'No received payload reported.');
  await page.locator('#v2x-freeze').click();
  assert.match(await page.locator('#v2x-inspector-title').innerText(),/delivered/);
  assert.match(await page.locator('#v2x-received-payload').innerText(),/"speed": 12/);
});

test('Live V2X unknown measurements remain unknown and waiting/error states explain disabled controls', async t => {
  const f=await attackFixture(t),{page}=f;
  await showLiveV2X(f,liveV2XSnapshot({selected_backend:'abstract',counters:{pair_requests:0,physical_transmissions:null,received:0,delivery_rate:null,latency_p50_ms:null,latency_p95_ms:null}}));
  assert.equal(await page.locator('#v2x-count-tx').innerText(),'—');
  assert.equal(await page.locator('#v2x-count-pdr').innerText(),'—');
  assert.equal(await page.locator('#v2x-count-rx').innerText(),'0');
  assert.doesNotMatch(await page.locator('#v2x-map').textContent(),/Uu infrastructure/);
  f.setStatus({v2x:liveV2XSnapshot({state:'waiting',waiting_reason:'No neighbors inside the configured radius'})});
  await page.waitForFunction(()=>document.getElementById('v2x-live-state').textContent==='Waiting');
  assert.match(await page.locator('#v2x-live-explanation').innerText(),/No neighbors/);
  assert.equal(await page.locator('#v2x-send-once').isDisabled(),true);
  f.setStatus({v2x:liveV2XSnapshot({state:'error',error:'Sidecar disconnected'})});
  await page.waitForFunction(()=>document.getElementById('v2x-live-state').textContent==='Error');
  assert.match(await page.locator('#v2x-live-explanation').innerText(),/Sidecar disconnected/);
  assert.equal(await page.locator('#v2x-live-continuous').isDisabled(),true);
});

test('Live V2X rejected requests surface errors and ended trials do not retain queued success', async t => {
  const f=await attackFixture(t),{page}=f;
  await showLiveV2X(f);
  f.setV2XReply((payload,response)=>{response.writeHead(409,{'Content-Type':'application/json'});response.end(JSON.stringify({error:'Sender has left the current selection'}));});
  await page.locator('#v2x-send-once').click();
  await page.waitForFunction(()=>document.getElementById('v2x-command-feedback').textContent.includes('Command failed:'));
  assert.match(await page.locator('#v2x-command-feedback').innerText(),/Sender has left/);
  assert.equal(await page.locator('#v2x-send-once').isDisabled(),false);
  f.setV2XReply(null);
  await page.locator('#v2x-send-once').click();
  await page.waitForFunction(()=>document.getElementById('v2x-command-feedback').textContent.includes('command-2 queued'));
  f.setStatus({state:'completed',v2x:liveV2XSnapshot({state:'finished'})});
  await page.waitForFunction(()=>document.getElementById('v2x-live-state').textContent==='Finished');
  assert.match(await page.locator('#v2x-command-feedback').innerText(),/no confirmed result/);
  assert.equal(await page.locator('#v2x-send-once').isDisabled(),true);
});

test('Live V2X clears frozen payloads on run changes and ignores late command replies', async t => {
  const f=await attackFixture(t),{page}=f;
  await showLiveV2X(f);
  await page.getByRole('button',{name:'Inspect V2X event e1',exact:true}).click();
  await page.locator('#v2x-freeze').click();
  let release;
  f.setV2XReply((payload,response,respond)=>{release=()=>respond({command_id:'old-run-command',status:'queued'});});
  await page.locator('#v2x-reverse').click();
  await page.locator('#v2x-send-once').click();
  await page.waitForFunction(()=>document.getElementById('v2x-command-feedback').textContent==='Submitting command…');
  f.setStatus({session_id:'second-session',v2x:liveV2XSnapshot({run:2,events:[],simulation_time_s:0})});
  await page.waitForFunction(()=>document.getElementById('v2x-live-summary').textContent.includes('Run 2'));
  assert.equal(await page.locator('#v2x-freeze').getAttribute('aria-pressed'),'false');
  assert.equal(await page.locator('#v2x-inspector').isVisible(),false);
  assert.equal(await page.locator('#v2x-sender').inputValue(),'1','A new run selects its ego instead of retaining an earlier directed pair');
  const returned=page.waitForResponse(response=>response.url().endsWith('/api/v2x'));
  release();await returned;
  f.setStatus({v2x:liveV2XSnapshot({run:2,events:[],simulation_time_s:1})});
  await page.waitForFunction(()=>document.getElementById('v2x-live-summary').textContent.includes('Simulation 1.00 s'));
  assert.doesNotMatch(await page.locator('#v2x-command-feedback').innerText(),/old-run-command/);
  assert.equal(await page.locator('#v2x-send-once').isDisabled(),false);
});

test('Live V2X pulse occurs only for new outcomes and respects reduced motion', async t => {
  const f=await attackFixture(t),{page}=f;
  await page.emulateMedia({reducedMotion:'reduce'});
  await showLiveV2X(f);
  assert.equal(await page.locator('#v2x-map path[data-event-id="e1"]').evaluate(node=>getComputedStyle(node).animationName),'none');
  f.setStatus({v2x:liveV2XSnapshot({simulation_time_s:6})});
  await page.waitForFunction(()=>document.getElementById('v2x-live-summary').textContent.includes('Simulation 6.00 s'));
  assert.equal(await page.locator('#v2x-map .v2x-link-new').count(),0,'Polling identical event outcomes must not replay a success pulse');
});

test('V2X traffic pattern and continuous defaults are editable and submitted', async t => {
  const {page,field,posts}=await attackFixture(t);
  await openSettings(page,'capture');await field('v2x.enabled').check();
  assert.equal(await field('v2x.traffic_mode').inputValue(),'ego_neighbors');
  assert.equal(await field('v2x.neighbor_count').inputValue(),'8');
  assert.equal(await field('v2x.radius_m').inputValue(),'300');
  assert.equal(await field('v2x.continuous').isChecked(),true);
  await field('v2x.neighbor_count').fill('5');await field('v2x.radius_m').fill('250');
  await field('v2x.traffic_mode').selectOption('all_pairs');
  assert.equal(await field('v2x.neighbor_count').isVisible(),false);
  assert.equal(await field('v2x.radius_m').isDisabled(),true);
  await field('v2x.continuous').uncheck();await closeSettings(page,'capture');
  await page.locator('#start').click();await page.locator('#confirm-yes').click();
  await page.locator('#state[data-state="running"]').waitFor();
  assert.equal(posts[0].body.config.v2x.traffic_mode,'all_pairs');
  assert.equal(posts[0].body.config.v2x.neighbor_count,5);
  assert.equal(posts[0].body.config.v2x.radius_m,250);
  assert.equal(posts[0].body.config.v2x.continuous,false);
});


const allPanels = {live_analysis:true,network_traffic:true,live_v2x:true};
const noPanels = {live_analysis:false,network_traffic:false,live_v2x:false};
const panelButton = (page, key) => page.locator('#panel-'+key+'-toggle');
async function waitUntil(check, message = 'Timed out waiting for fixture state') {
  const deadline = Date.now() + 8000;
  while (!check()) {
    if (Date.now() > deadline) assert.fail(message);
    await new Promise(resolve => setTimeout(resolve,20));
  }
}

test('dashboard panels have the requested order, accessible toggles and imported preferences', async t => {
  const {page,field,posts,panelPosts} = await attackFixture(t, config => {config.dashboard={...noPanels};});
  const labels = await page.locator('.panel-toggle').allTextContents();
  assert.deepEqual(labels, ['Live analysis','Network-level traffic','Live V2X']);
  for (const key of Object.keys(noPanels)) {
    const button=panelButton(page,key);
    assert.equal(await button.getAttribute('aria-expanded'),'false');
    assert.equal(await page.locator('#'+await button.getAttribute('aria-controls')).isVisible(),false);
    await button.focus();
    await page.keyboard.press('Enter');
    assert.equal(await button.getAttribute('aria-expanded'),'true');
    await page.keyboard.press('Space');
    assert.equal(await button.getAttribute('aria-expanded'),'false');
  }
  await openSettings(page,'simulation');
  assert.equal(await field('profiling.enabled').isChecked(),false);
  await field('profiling.enabled').check();
  await page.locator('#profiling-enabled-help').focus();
  await page.getByRole('tooltip').waitFor({state:'visible'});
  assert.match(await page.getByRole('tooltip').innerText(),/Uses Pyinstrument sampling every 10 ms/);
  assert.match(await page.getByRole('tooltip').innerText(),/wall time.*server waits.*does not measure/s);
  await closeSettings(page,'simulation');
  await page.locator('#start').click();
  assert.match(await page.locator('#confirmation-summary').innerText(),/Client profiling: Enabled/);
  await page.locator('#confirm-yes').click();
  await page.waitForFunction(() => document.getElementById('state').textContent==='Running');
  assert.deepEqual(posts[0].body.config.dashboard,noPanels);
  assert.deepEqual(posts[0].body.config.profiling,{enabled:true});
  assert.equal(panelPosts.length,0,'Idle preferences are saved in the new-batch configuration');
});

test('closed panels skip rendering and data processing while status and artifacts stay live', async t => {
  const {page,setStatus} = await attackFixture(t, config => {config.dashboard={...noPanels};});
  await page.evaluate(() => {
    window.panelCalls={};
    for (const name of ['renderAnalysis','renderNetworkMetrics','renderLiveV2X','renderV2XMap','renderV2XLog','renderV2XInspector','updateLiveV2XControls']) {
      const original=window[name]; window.panelCalls[name]=0;
      window[name]=(...args)=>{window.panelCalls[name]++;return original(...args);};
    }
  });
  setStatus({message:'Hidden panels received new data',analysis_url:'/analysis',
    network_metrics:{run:1,samples:[{time_s:1,arrived_vehicles:3,smoothed_speed_mps:7}]},v2x:liveV2XSnapshot(),
    profiling:{status:'completed',engine:'pyinstrument',stats_format:'pyisession',report_url:'/sessions/p/profiling/report.html',stats_url:'/sessions/p/profiling/profile.pyisession',text_url:'/sessions/p/profiling/report.txt',summary_url:'/sessions/p/profiling/summary.json'}});
  await page.waitForFunction(() => document.getElementById('status-message').textContent==='Hidden panels received new data');
  assert.ok(Object.values(await page.evaluate(()=>window.panelCalls)).every(count=>count===0),'No hidden panel renderer or V2X controls processing is called');
  assert.equal(await page.locator('#analysis-frame').getAttribute('src'),null);
  assert.equal(await page.locator('#profiling-report').getAttribute('href'),new URL('/sessions/p/profiling/report.html',page.url()).href);
  assert.equal(await page.locator('#profiling-stats').isVisible(),true);
  assert.equal(await page.locator('#profiling-text').isVisible(),true);
  assert.equal(await page.locator('#profiling-stats').innerText(),'Download Pyinstrument session');
  assert.equal(await page.locator('#profiling-summary').isVisible(),true);
  await panelButton(page,'network_traffic').click();
  assert.equal(await page.locator('#arrivals-value').innerText(),'3');
  await panelButton(page,'live_v2x').click();
  assert.equal(await page.locator('#v2x-count-pairs').innerText(),'3');
  await panelButton(page,'live_analysis').click();
  await page.waitForFunction(()=>document.getElementById('analysis-frame').contentWindow.heartbeatCount>0);
  assert.ok(Object.values(await page.evaluate(()=>window.panelCalls)).filter(count=>count>0).length>=6);
});

test('collapsing Live analysis unloads iframe polling and reopening loads the current dashboard', async t => {
  const f=await attackFixture(t,config=>{config.v2x.enabled=true;});
  f.setStatus({state:'running',session_id:'panel-session',analysis_url:'/analysis'});
  await f.page.waitForFunction(()=>document.getElementById('analysis-frame').contentWindow.heartbeatCount>=2);
  await panelButton(f.page,'live_analysis').click();
  assert.equal(await f.page.locator('#analysis-frame').getAttribute('src'),null);
  await waitUntil(()=>f.panelPosts.length===1);
  assert.deepEqual(f.panelPosts[0],{body:{session_id:'panel-session',panels:{...allPanels,live_analysis:false}},token:'isolated-form-test-token'});
  await new Promise(resolve=>setTimeout(resolve,150));
  const stoppedCount=f.iframeHeartbeats();
  await new Promise(resolve=>setTimeout(resolve,350));
  assert.equal(f.iframeHeartbeats(),stoppedCount,'Unloaded frame must no longer request its polling endpoint');
  f.setStatus({analysis_url:'/analysis?current',message:'Collapsed dashboard advanced'});
  await f.page.waitForFunction(()=>document.getElementById('status-message').textContent==='Collapsed dashboard advanced');
  assert.equal(await f.page.locator('#analysis-frame').getAttribute('src'),null);
  await panelButton(f.page,'live_analysis').click();
  await f.page.waitForFunction(()=>document.getElementById('analysis-frame').contentWindow.location.search==='?current' && document.getElementById('analysis-frame').contentWindow.heartbeatCount>=1);
  await waitUntil(()=>f.panelPosts.length===2);
  assert.deepEqual(f.panelPosts[1].body.panels,allPanels);
});

test('panel writes coalesce rapid changes and reject status begun before or during a pending write', async t => {
  const f=await attackFixture(t,config=>{config.v2x.enabled=true;});const {page}=f;
  f.setStatus({session_id:'panel-session'});
  await page.waitForFunction(()=>document.getElementById('session-label').textContent==='Session panel-session');
  const saves=[];let releaseStatus=null;
  f.setPanelReply((payload,response,save)=>saves.push(save));
  await panelButton(page,'network_traffic').click();
  await waitUntil(()=>saves.length===1);
  f.setStatusReply((snapshot,response,respond)=>{releaseStatus=()=>respond(snapshot);});
  await waitUntil(()=>releaseStatus);
  await panelButton(page,'live_v2x').click();
  saves[0]();
  await waitUntil(()=>saves.length===2);
  assert.deepEqual(f.panelPosts[1].body.panels,{live_analysis:true,network_traffic:false,live_v2x:false});
  saves[1]();
  await page.waitForFunction(()=>!panelWriting);
  f.setStatusReply(null);releaseStatus();
  await page.waitForTimeout(150);
  assert.equal(await panelButton(page,'network_traffic').getAttribute('aria-expanded'),'false');
  assert.equal(await panelButton(page,'live_v2x').getAttribute('aria-expanded'),'false');
  assert.equal(await page.locator('#panel-warning').isVisible(),false);
});

test('a poll started during the final panel write cannot undo the acknowledged setting', async t => {
  const f=await attackFixture(t);const {page}=f;
  f.setStatus({session_id:'panel-session'});
  await page.waitForFunction(()=>document.getElementById('session-label').textContent==='Session panel-session');
  let savePanel=null,releaseStatus=null;
  f.setPanelReply((payload,response,save)=>{savePanel=save;});
  await panelButton(page,'network_traffic').click();
  await waitUntil(()=>savePanel);
  f.setStatusReply((snapshot,response,respond)=>{releaseStatus=()=>respond(snapshot);});
  await waitUntil(()=>releaseStatus);
  savePanel();await page.waitForFunction(()=>!panelWriting);
  f.setStatusReply(null);releaseStatus();
  await page.waitForTimeout(150);
  assert.equal(await panelButton(page,'network_traffic').getAttribute('aria-expanded'),'false');
});

test('failed panel persistence restores the last saved state with a visible error', async t => {
  const f=await attackFixture(t);const {page}=f;
  f.setStatus({state:'completed',session_id:'selected-session'});
  await page.waitForFunction(()=>document.getElementById('session-label').textContent==='Session selected-session');
  f.setPanelReply((payload,response)=>{response.writeHead(409,{'Content-Type':'application/json'});response.end(JSON.stringify({error:'The dashboard session changed'}));});
  await panelButton(page,'network_traffic').click();
  await page.locator('#panel-warning').waitFor({state:'visible'});
  assert.match(await page.locator('#panel-warning').innerText(),/session changed.*Restored the last saved/s);
  assert.equal(await panelButton(page,'network_traffic').getAttribute('aria-expanded'),'true');
  assert.equal(await page.locator('#network-content').isVisible(),true);
  assert.equal(f.panelPosts[0].body.session_id,'selected-session');
});

test('server panel preferences are authoritative and late arrivals identify their monitoring baseline', async t => {
  const f=await attackFixture(t);const {page}=f;
  f.setStatus({session_id:'saved-session',panels:{...noPanels,network_traffic:true},network_metrics:{run:2,phase:'baseline',arrival_baseline_time_s:12.5,
    samples:[{time_s:12.5,arrived_vehicles:0,smoothed_speed_mps:9},{time_s:14,arrived_vehicles:2,smoothed_speed_mps:8}],errors:{}}});
  await page.waitForFunction(()=>document.getElementById('arrivals-value').textContent==='2');
  assert.match(await page.locator('#arrivals-note').innerText(),/Arrivals since monitoring began at 12.5 s/);
  assert.equal(await panelButton(page,'live_analysis').getAttribute('aria-expanded'),'false');
  assert.equal(await panelButton(page,'live_v2x').getAttribute('aria-expanded'),'false');
  f.setStatus({panels:{...noPanels},network_metrics:null});
  await page.waitForFunction(()=>document.getElementById('panel-network_traffic-toggle').getAttribute('aria-expanded')==='false');
  if (process.env.SCENIC_TEST_SCREENSHOT_DIR) {
    await page.screenshot({path:path.join(process.env.SCENIC_TEST_SCREENSHOT_DIR,'collapsed-panels-desktop.png')});
    await page.setViewportSize({width:390,height:844});
    await page.locator('.workspace').screenshot({path:path.join(process.env.SCENIC_TEST_SCREENSHOT_DIR,'collapsed-panels-mobile.png')});
  }
  assert.equal(f.panelPosts.length,0,'Server state changes do not echo POST requests');
});

test('profiling artifacts handle pending output and unsafe links without breaking results', async t => {
  const {page,setStatus}=await attackFixture(t, config=>{config.profiling.enabled=true;});
  setStatus({profiling:{status:'running',engine:'pyinstrument',report_url:null,stats_url:null,text_url:null,summary_url:null}});
  await page.locator('#profiling-artifacts').waitFor({state:'visible'});
  assert.match(await page.locator('#profiling-status').innerText(),/Running/);
  assert.equal(await page.locator('#profiling-artifacts a:visible').count(),0);
  setStatus({profiling:{status:'completed',engine:'pyinstrument',report_url:'javascript:alert(1)',stats_url:'/sessions/p/profile.pyisession',text_url:'javascript:alert(2)',summary_url:'/sessions/p/summary.json'}});
  await page.waitForFunction(()=>document.getElementById('profiling-status').textContent==='Profile: Completed');
  assert.equal(await page.locator('#profiling-report').isVisible(),false);
  assert.equal(await page.locator('#profiling-stats').isVisible(),true);
  assert.equal(await page.locator('#profiling-text').isVisible(),false);
  assert.equal(await page.locator('#profiling-summary').isVisible(),true);
  assert.match(await page.locator('#profiling-artifacts').innerText(),/does not measure server CPU/);
  setStatus({profiling:{status:'completed',engine:'pytest-profiling',stats_format:'pstats',stats_url:'/sessions/old/combined.prof'}});
  await page.waitForFunction(()=>document.getElementById('profiling-stats').textContent==='Download legacy cProfile stats');
  assert.equal(await page.locator('#profiling-summary').getAttribute('href'),null);
});


test('reopened Live V2X waits for current trial data before enabling scoped commands', async t => {
  const f=await attackFixture(t);const {page}=f;
  await showLiveV2X(f);
  await panelButton(page,'live_v2x').click();
  await waitUntil(()=>f.panelPosts.length===1);
  await page.waitForFunction(()=>!panelWriting);
  f.setStatus({v2x:null,message:'Panel paused between trials'});
  await page.waitForFunction(()=>document.getElementById('status-message').textContent==='Panel paused between trials');
  let savePanel=null;
  f.setPanelReply((payload,response,save)=>{savePanel=save;});
  await panelButton(page,'live_v2x').click();
  await waitUntil(()=>savePanel);
  assert.equal(await page.locator('#v2x-send-once').isDisabled(),true);
  assert.match(await page.locator('#v2x-command-feedback').innerText(),/Refreshing the current trial/);
  f.setStatus({message:'Still waiting for the server to resume'});
  await page.waitForFunction(()=>document.getElementById('status-message').textContent==='Still waiting for the server to resume');
  assert.equal(await page.locator('#v2x-send-once').isDisabled(),true);
  assert.equal(await page.locator('#v2x-count-pairs').innerText(),'3','An omitted paused snapshot must not reset or reinterpret old measurements');
  savePanel();await page.waitForFunction(()=>!panelWriting);
  f.setStatus({v2x:liveV2XSnapshot({run:2})});
  await page.waitForFunction(()=>document.getElementById('v2x-live-summary').textContent.includes('Run 2'));
  assert.equal(await page.locator('#v2x-send-once').isDisabled(),false);
  assert.match(await page.locator('#v2x-command-feedback').innerText(),/Choose a sender/);
  await page.locator('#v2x-send-once').click();
  await waitUntil(()=>f.v2xPosts.length===1);
  assert.equal(f.v2xPosts[0].body.run,2);
});


function formalTrialResult(overrides = {}) {
  return {run:1,round:2,seed:34,phase:'baseline',candidate_index:3,status:'completed',duration_s:60,
    metrics_version:'network_speed_loss_v1',metrics_status:'complete',metrics_errors:{},
    spawned_vehicles:450,arrived_vehicles:350,
    ego_speed_mean_mps:11.25,ego_speed_min_mps:0,ego_speed_max_mps:17.5,ego_speed_std_mps:2.75,
    network_speed_mean_mps:8.75,network_speed_min_mps:0,network_speed_max_mps:22.5,network_speed_std_mps:4.25,
    total_vehicle_travel_time_s:9000.5,congestion_score_s:2100.5,attack_delta_s:null,
    free_flow_speed_mps:13.4,patched_frames:0,...overrides};
}

async function showTrialResults(fixture, results) {
  fixture.setStatus({results});
  await fixture.page.waitForFunction(count=>document.getElementById('results-body').children.length===count,results.length);
}

test('formal trial results show counts, duration, speed statistics, travel time and a true paired delta', async t => {
  const f=await attackFixture(t,config=>{config.dashboard={...noPanels};}); const {page}=f;
  await showTrialResults(f,[formalTrialResult({attack_delta_s:150.25}),formalTrialResult({run:2,phase:'attack',congestion_score_s:2250.75,attack_delta_s:150.25,patched_frames:38})]);
  const first=page.locator('#results-body tr').nth(0), second=page.locator('#results-body tr').nth(1);
  assert.match(await first.locator('th[scope="row"]').innerText(),/Run 1 · Baseline.*Round 2 · Seed 34.*Stop 3/s);
  assert.equal(await first.locator('[data-metric="duration_s"]').innerText(),'60.0');
  assert.equal(await first.locator('[data-metric="spawned_vehicles"]').innerText(),'450');
  assert.equal(await first.locator('[data-metric="arrived_vehicles"]').innerText(),'350');
  assert.match(await first.locator('[data-metric="ego_speed"]').innerText(),/Mean 11.25.*Min 0.00 · Max 17.50.*Std 2.75/s);
  assert.match(await first.locator('[data-metric="network_speed"]').innerText(),/Mean 8.75.*Min 0.00 · Max 22.50.*Std 4.25/s);
  assert.equal(await first.locator('[data-metric="total_vehicle_travel_time_s"]').innerText(),'9000.5');
  assert.match(await first.locator('[data-metric="congestion_score_s"]').innerText(),/^2100.5\nRef 13.40 m\/s$/);
  assert.equal(await first.locator('[data-metric="attack_delta_s"]').innerText(),'+150.3','Both matched rows show the same paired delta');
  assert.equal(await second.locator('[data-metric="attack_delta_s"]').innerText(),'+150.3');
  assert.equal(await second.locator('[data-metric="patched_frames"]').innerText(),'38');
  assert.equal(await first.locator('.result-quality').innerText(),'Complete measurements');
  assert.match(await page.locator('#result-congestion-heading').innerText(),/veh·s/);
  assert.match(await page.locator('#result-delta-heading').innerText(),/veh·s/);
  assert.match(await page.locator('#trial-metrics-note').innerText(),/continue while live panels are closed.*positive values mean more.*excludes bubble queues/s);
  assert.ok(await page.locator('#results-table-wrap').isVisible(),'Collapsed live panels do not hide formal results');
  if(process.env.SCENIC_TEST_SCREENSHOT_DIR) {
    await page.setViewportSize({width:1920,height:1080});
    await page.locator('#trial-results-card').screenshot({path:path.join(process.env.SCENIC_TEST_SCREENSHOT_DIR,'trial-metrics-desktop.png')});
  }
  await page.setViewportSize({width:390,height:844});
  assert.equal(await page.locator('#trial-results-card').evaluate(card=>card.scrollWidth>card.clientWidth+1),false,'Horizontal scrolling stays inside the results card');
  assert.equal(await page.locator('#results-table-wrap').evaluate(wrap=>wrap.scrollWidth>wrap.clientWidth),true);
  await page.locator('#results-table-wrap').evaluate(wrap=>{wrap.scrollLeft=wrap.scrollWidth;});
  assert.equal(await second.locator('[data-metric="attack_delta_s"]').isVisible(),true);
  if(process.env.SCENIC_TEST_SCREENSHOT_DIR) await page.locator('#trial-results-card').screenshot({path:path.join(process.env.SCENIC_TEST_SCREENSHOT_DIR,'trial-metrics-mobile.png')});
});

test('partial trial results keep measured zeros distinct from unavailable fields and expose safe error text', async t => {
  const f=await attackFixture(t);const {page}=f;
  await showTrialResults(f,[formalTrialResult({phase:'attack',metrics_status:'partial',duration_s:12.5,spawned_vehicles:0,arrived_vehicles:null,
    ego_speed_mean_mps:null,ego_speed_min_mps:null,ego_speed_max_mps:null,ego_speed_std_mps:null,
    network_speed_mean_mps:0,network_speed_min_mps:0,network_speed_max_mps:0,network_speed_std_mps:0,
    total_vehicle_travel_time_s:0,congestion_score_s:null,attack_delta_s:null,
    metrics_errors:{arrivals:'End counter unavailable',ego:'<img src="bad" onerror="alert(1)">'}})]);
  const row=page.locator('#results-body tr');
  assert.equal(await row.locator('[data-metric="spawned_vehicles"]').innerText(),'0');
  assert.equal(await row.locator('[data-metric="arrived_vehicles"]').innerText(),'—');
  assert.equal(await row.locator('[data-metric="total_vehicle_travel_time_s"]').innerText(),'0.0');
  assert.match(await row.locator('[data-metric="ego_speed"]').innerText(),/Mean —.*Min — · Max —.*Std —/s);
  assert.match(await row.locator('[data-metric="network_speed"]').innerText(),/Mean 0.00.*Std 0.00/s);
  assert.match(await row.locator('[data-metric="congestion_score_s"]').innerText(),/^—/);
  assert.equal(await row.locator('[data-metric="attack_delta_s"]').innerText(),'—');
  assert.equal(await row.locator('.result-quality').innerText(),'Partial measurements');
  await row.locator('.metric-errors summary').click();
  assert.match(await row.locator('.metric-errors').innerText(),/Arrivals: End counter unavailable/);
  assert.match(await row.locator('.metric-errors').innerText(),/<img src=/);
  assert.equal(await row.locator('img').count(),0,'Measurement errors are text, never HTML');
});

test('legacy trial scores cannot be mistaken for network-speed-only metrics', async t => {
  const f=await attackFixture(t);const {page}=f;
  await showTrialResults(f,[{run:9,round:1,seed:33,phase:'attack',status:'completed',congestion_score_s:99.5,attack_delta_s:23,spawned_vehicles:123,
    network_speed_mean_mps:9,patched_frames:40},formalTrialResult({run:10,metrics_version:'unrecognized_future_version',congestion_score_s:500}),
    formalTrialResult({run:11,phase:'attack',attack_delta_s:-12.5})]);
  const legacy=page.locator('#results-body tr').nth(0), unknown=page.locator('#results-body tr').nth(1), current=page.locator('#results-body tr').nth(2);
  assert.match(await legacy.locator('[data-metric="status"]').innerText(),/Legacy scoring.*Legacy score 99.5 s.*Legacy Δ \+23.0 s/s);
  for(const key of ['spawned_vehicles','arrived_vehicles','total_vehicle_travel_time_s','congestion_score_s','attack_delta_s'])
    assert.equal(await legacy.locator(`[data-metric="${key}"]`).innerText(),'—',`${key} is not reinterpreted without a supported metrics version`);
  assert.match(await legacy.locator('[data-metric="network_speed"]').innerText(),/Mean —/);
  assert.equal(await unknown.locator('.result-quality').innerText(),'Unrecognized metrics version');
  assert.equal(await unknown.locator('[data-metric="congestion_score_s"]').innerText(),'—');
  assert.equal(await current.locator('[data-metric="attack_delta_s"]').innerText(),'-12.5');
});

test('formal result definitions explain sampling, weighting, units and comparison scope on keyboard focus', async t => {
  const f=await attackFixture(t); const {page}=f;
  await showTrialResults(f,[formalTrialResult()]);
  const expectations={spawned:/including vehicles present at trial start.*transfers are counted once.*not the requested demand/s,
    arrived:/private EV\/GV.*Public vehicles are not included/s,
    ego:/population standard deviation.*elapsed simulation time/s,
    network:/vehicle-time.*sampled vehicle observations.*not the smoothed live chart/s,
    travel:/Σ N\(t\) × Δt.*unfinished trips/s,
    congestion:/max\(0, 1 − v \/ v_ref\) × Δt.*vehicle-seconds.*Bubble queue penalties are excluded/s,
    delta:/Attack network speed loss minus its matched baseline.*Positive.*same paired delta appears on both matched rows.*unpaired/s};
  for(const [key,pattern] of Object.entries(expectations)) {
    await page.locator('#result-'+key+'-help').focus();
    await page.getByRole('tooltip').waitFor({state:'visible'});
    assert.match(await page.getByRole('tooltip').innerText(),pattern);
    await page.keyboard.press('Escape');
  }
});

test('congestion reference speed preserves imported precision and is reviewed with run settings', async t => {
  const {page,field,posts}=await attackFixture(t,config=>{config.experiment.free_flow_speed_mps=12.345;});
  await openSettings(page,'simulation');
  assert.equal(await field('experiment.free_flow_speed_mps').inputValue(),'12.345');
  await field('experiment.free_flow_speed_mps').fill('16.125');
  await closeSettings(page,'simulation');
  await page.locator('#start').click();
  assert.match(await page.locator('#confirmation-summary').innerText(),/Congestion reference speed: 16.125 m\/s/);
  await page.locator('#confirm-yes').click();
  await page.waitForFunction(()=>document.getElementById('state').textContent==='Running');
  assert.equal(posts[0].body.config.experiment.free_flow_speed_mps,16.125);
});


function generatedAnalysisFixture() {
  const generated=spawnSync(process.env.SCENIC_TEST_PYTHON || 'python',['-c',
    'import os,json,tempfile; from pathlib import Path; cwd=os.getcwd(); ' +
    'from demo.scenic_dashboard.support import cosim_runtime; from demo.scenic_dashboard.support import experiment_runner as scenic_runner; os.chdir(cwd); ' +
    'Dashboard,_=scenic_runner._runtime_types(cosim_runtime); ' +
    'd=Dashboard(Path(tempfile.gettempdir())/"isolated-scenic-analysis",0,"http://127.0.0.1/viewer","ws://127.0.0.1/stream",False,"Town12"); ' +
    'telemetry=dict(run=18,phase="scenario",sim_time_s=120,network_delay_s=937.8336329499593,applied_throttle=.754,applied_brake=0,applied_steer=-.126,target_visual_id="6298804345396429673",**{"metric_"+str(i):i/3 for i in range(32)}); ' +
    'print(json.dumps(dict(page=d._external_page_html(),state=dict(status="Isolated completed analysis",telemetry=telemetry,overhead_png=d._png_uri(d._overhead_png),camera_views=[dict(id="waiting",label="Camera preview",png=d._png_uri(d._overhead_png))],metsr_vis_frame_url="/analysis/viewer"))))'],
    {cwd:root,encoding:'utf8'});
  assert.equal(generated.status,0,generated.stderr || String(generated.error));
  return JSON.parse(generated.stdout);
}

test('real Live analysis shows only ego controls and readable generated text with camera views', async t => {
  const analysis=generatedAnalysisFixture();
  const modelText='00123\nYield to the crossing vehicle. <img src="bad" onerror="alert(1)">\n'+('Then continue when clear.\n'.repeat(30));
  Object.assign(analysis.state.telemetry,{generated_text:modelText,generated_text_source:'SimLingo'});
  const f=await fixture(t,()=>{},analysis);const {page}=f;
  f.setStatus({state:'running',session_id:'analysis-layout',analysis_url:'/analysis/index.html'});
  const frame=page.frameLocator('#analysis-frame');
  await frame.locator('.metric').first().waitFor();
  assert.equal(await frame.locator('#runs-table, .runs-panel').count(),0);
  for(const viewport of [{width:1440,height:900},{width:1280,height:720},{width:1024,height:768},{width:390,height:844}]) {
    await page.setViewportSize(viewport);
    const metrics=await frame.locator('#metrics').evaluate(root=>({height:root.clientHeight,
      overflow:document.documentElement.scrollWidth>innerWidth+1,
      cards:[...root.children].slice(0,2).map(card=>({height:card.clientHeight,valueHeight:card.querySelector('.metric-value').clientHeight}))}));
    assert.ok(metrics.height>=54 && metrics.height<=100,'The three control cards stay compact and readable');
    assert.ok(metrics.cards.every(card=>card.height>=50 && card.valueHeight>=19));
    assert.equal(metrics.overflow,false,'Embedded analysis does not overflow horizontally');
    assert.equal(await frame.locator('.pcla-sensors-panel').isVisible(),true);
    assert.equal(await frame.locator('#metsr-viz-frame').isVisible(),true);
    if(process.env.SCENIC_TEST_SCREENSHOT_DIR) {
      await frame.locator('#metrics').scrollIntoViewIfNeeded();
      await page.locator('#analysis-frame').screenshot({path:path.join(process.env.SCENIC_TEST_SCREENSHOT_DIR,`analysis-${viewport.width}x${viewport.height}.png`)});
    }
  }
  assert.deepEqual(await frame.locator('.metric-label').allTextContents(),['Throttle (0 to 1)','Brake (0 to 1)','Steering (−1 to 1)']);
  assert.equal(await frame.locator('#ego-throttle').innerText(),'0.75');
  assert.equal(await frame.locator('#ego-brake').innerText(),'0');
  assert.equal(await frame.locator('#ego-steer').innerText(),'-0.13');
  assert.equal(await frame.locator('#generated-text').textContent(),modelText,'Model output stays verbatim, including numeric strings and line breaks');
  assert.equal(await frame.locator('#generated-text img').count(),0,'Generated text is not interpreted as HTML');
  assert.match(await frame.locator('#generated-text-heading').innerText(),/SimLingo/);
  const output=frame.locator('#generated-text');
  await output.evaluate(node=>{node.scrollTop=100;});
  await new Promise(resolve=>setTimeout(resolve,550));
  assert.equal(await output.evaluate(node=>node.scrollTop),100,'Unchanged model output retains its scroll position across refreshes');
  analysis.state.telemetry={applied_throttle:0,applied_brake:1,applied_steer:null,run:19};
  await frame.locator('#generated-text-panel').waitFor({state:'hidden'});
  assert.equal(await frame.locator('#ego-brake').innerText(),'1');
  assert.equal(await frame.locator('#ego-steer').innerText(),'—');
  assert.equal(await frame.locator('.metric').count(),3);
  await panelButton(page,'live_analysis').click();
  await new Promise(resolve=>setTimeout(resolve,200));
  const stopped=f.analysisRequests();
  await new Promise(resolve=>setTimeout(resolve,450));
  assert.equal(f.analysisRequests(),stopped,'Collapsing stops embedded polling');
  await panelButton(page,'live_analysis').click();
  await frame.locator('.metric').first().waitFor();
  await waitUntil(()=>f.analysisRequests()>stopped);
});

test('Live tracking distinguishes route, prediction, target and signed steering', async t => {
  const analysis=generatedAnalysisFixture();
  const tracking={prediction_frame:42729,control_frame:42738,plan_age_s:.45,
    target_forward_m:6.5,target_right_m:-.51,path_ego_m:[[0,0],[6.5,-.51],[14.7,14.39]],
    navigation:'Turn right in 12m',navigation_status:'approaching',status:'tracking'};
  Object.assign(analysis.state.telemetry,{requested_steer:.074,applied_steer:-.016,
    generated_text:'Turn right at the intersection.',tracking});
  const f=await fixture(t,()=>{},analysis), {page}=f;
  f.setStatus({state:'running',session_id:'tracking',analysis_url:'/analysis/index.html'});
  const frame=page.frameLocator('#analysis-frame');
  await frame.locator('#tracking-chart').waitFor();
  assert.equal(await frame.locator('#requested-steer').innerText(),'+0.074 right');
  assert.equal(await frame.locator('#applied-steer').innerText(),'−0.016 left');
  assert.equal(await frame.locator('#tracking-target').innerText(),'0.8 s target · 0.51 m left · 6.50 m ahead');
  assert.equal(await frame.locator('#tracking-end').innerText(),'Path end · 14.39 m right · 14.70 m ahead');
  assert.equal(await frame.locator('#tracking-cue').innerText(),'');
  assert.match(await frame.locator('#tracking-route').innerText(),/Turn right in 12m/);
  assert.match(await frame.locator('#tracking-frames').innerText(),/0.45 s.*42729.*42738/);
  const points=await frame.locator('#tracking-path').evaluate(node=>Array.from(node.points,p=>[p.x,p.y]));
  const cx=Number(await frame.locator('#tracking-point').getAttribute('cx'));
  assert.ok(Math.abs(cx-points[1][0])<.01 && cx<points[0][0],'selected target is left of the ego');
  assert.ok(points[2][0]>points[0][0] && points[2][1]<points[0][1],'plan ends ahead and to the right');
  for(const width of [1440,390]){
    await page.setViewportSize({width,height:844});
    assert.equal(await frame.locator('#tracking-panel').evaluate(()=>document.documentElement.scrollWidth>innerWidth+1),false);
    if(process.env.SCENIC_TEST_SCREENSHOT_DIR)
      await frame.locator('#ego-plan').screenshot({path:path.join(process.env.SCENIC_TEST_SCREENSHOT_DIR,`tracking-${width}.png`)});
  }
  analysis.state.telemetry={tracking:{...tracking, target_forward_m:.237, target_right_m:.0036,
    target_speed_mps:.23539, route_error_m:69.2, path_ego_m:[[0,0],[.27,.003],[-.267,.011]],
    navigation:'Route guidance unavailable',navigation_status:'missed_turn'}};
  await frame.getByText('Path end · 0.01 m right · 0.27 m behind').waitFor();
  assert.match(await frame.locator('#tracking-route').innerText(),/Route guidance unavailable.*Current route error 69.20 m/);
  assert.equal(await frame.locator('#tracking-target').innerText(),'0.8 s target · <0.01 m right · 0.24 m ahead');
  assert.match(await frame.locator('#tracking-status').innerText(),/Missed turn.*Speed target 0.235 m\/s/);
  analysis.state.telemetry={tracking:{status:'braking',target_speed_mps:.083,brake_reason:'Target speed below 0.10 m/s'}};
  await frame.getByText(/Braking.*Speed target 0.083 m\/s.*Target speed below 0.10 m\/s/).waitFor();
  analysis.state.telemetry={tracking:{status:'warmup'},applied_steer:0};
  await frame.getByText('Warmup',{exact:true}).waitFor();
  await frame.locator('#tracking-chart').waitFor({state:'hidden'});
  assert.equal(await frame.locator('#tracking-target').innerText(),'');
  assert.equal(await frame.locator('#tracking-end').innerText(),'');
  assert.equal(await frame.locator('#steering-comparison').isVisible(),false);
  analysis.state.telemetry={applied_steer:0};
  await frame.locator('#ego-plan').waitFor({state:'hidden'});
});

test('Live tracking labels native model axes and held LMDrive controls', async t => {
  const analysis=generatedAnalysisFixture();
  const tracking={prediction_frame:20,control_frame:21,source:'lmdrive.waypoints',frame:'model_reference',
    axes:['right','backward'],path_native_m:[[.2,-1],[.3,-3]],aim_native_m:[.25,2],aim_axes:['right','forward'],
    reused_previous_control:true,pid_steer:.1,instruction_input:'Turn right. <b>Here.</b>'};
  analysis.state.telemetry={tracking,requested_steer:.08,applied_steer:.08,generated_text:'Stay left.'};
  const f=await fixture(t,()=>{},analysis), {page}=f;
  f.setStatus({state:'running',session_id:'native-tracking',analysis_url:'/analysis/index.html'});
  const frame=page.frameLocator('#analysis-frame');
  await frame.locator('#tracking-chart').waitFor();
  assert.match(await frame.locator('#tracking-heading').innerText(),/LMDrive.*Reused control.*Previous path/);
  const cue=frame.locator('#tracking-cue');
  assert.equal(await cue.innerText(),'Instruction at prediction · Turn right. <b>Here.</b>');
  assert.equal(await cue.locator('b').count(),0);
  assert.match(await frame.locator('#tracking-route').innerText(),/Model reference.*right, backward/);
  assert.match(await frame.locator('#tracking-target').innerText(),/PID aim.*0.25 m right.*2.00 m ahead/);
  assert.equal(await frame.locator('#tracking-end').innerText(),'');
  assert.equal(await frame.locator('#tracking-ego').isVisible(),false);
  assert.equal(await frame.locator('#tracking-model').isVisible(),true);
  const points=await frame.locator('#tracking-path').evaluate(node=>Array.from(node.points,p=>[p.x,p.y]));
  assert.ok(points[1][1]<points[0][1],'negative raw backward displacement renders forward');
  Object.assign(tracking,{prediction_frame:22,control_frame:22,source:'minddrive.path_waypoint',
    axes:['right','forward'],path_native_m:[[.2,1],[.3,3]],reused_previous_control:false,
    command_curr:4,command_near:2,
    pid_steer:-.01,steer_terms_before_clip:{proportional:.02,integral:-.03,derivative:0}});
  await frame.getByRole('heading',{name:/MindDrive.*Predicted path/}).waitFor();
  assert.equal(await cue.innerText(),'Current command to model · Follow lane\nNext planner waypoint · Turn right');
  assert.match(await frame.locator('#tracking-route').innerText(),/Model reference.*right, forward/);
  assert.equal(await frame.locator('#tracking-end').innerText(),'');
  assert.match(await frame.locator('#tracking-status').innerText(),/PID steering.*left.*I -0.030/);
  assert.deepEqual(await frame.locator('#tracking-path').evaluate(node=>Array.from(node.points,p=>[p.x,p.y])),points);
  Object.assign(tracking,{command_curr:-1,command_near:undefined});
  await frame.getByText('Current command to model · Follow lane (fallback)',{exact:true}).waitFor();
  delete tracking.command_curr;
  await cue.waitFor({state:'hidden'});
  assert.equal(await cue.textContent(),'');
  analysis.state.telemetry={generated_text:'Stay left.'};
  await frame.locator('#tracking-panel').waitFor({state:'hidden'});
  assert.equal(await cue.textContent(),'');
});

test('historical Live analysis hides its trial table without rewriting saved files', async t => {
  const directory=path.join(root,'output/scenic_dashboard/sessions/20261023T043840Z_7e0fb6c2/analysis');
  const savedPage=path.join(directory,'index.html'),savedState=path.join(directory,'state.json');
  if(!fs.existsSync(savedPage)||!fs.existsSync(savedState)){t.skip('Local historical session artifact is not present');return;}
  const original=fs.readFileSync(savedPage,'utf8'),state=JSON.parse(fs.readFileSync(savedState,'utf8'));
  state.metsr_vis_frame_url='/analysis/viewer';
  const f=await fixture(t,()=>{},{page:original,state});const {page}=f;
  f.setStatus({state:'completed',session_id:'saved-analysis',analysis_url:'/analysis/index.html'});
  const frame=page.frameLocator('#analysis-frame');
  await frame.locator('#tracr-analysis-table-compat').waitFor({state:'attached'});
  await new Promise(resolve=>setTimeout(resolve,500));
  assert.equal(await frame.locator('.runs-panel').isVisible(),false);
  assert.equal(await frame.locator('#metsr-viz-frame').isVisible(),true);
  assert.equal(fs.readFileSync(savedPage,'utf8'),original);
});


test('managed PC5 lifecycle exposes fresh-trial settings and preserves exact submitted coordinates', async t => {
  const {page,field,posts}=await attackFixture(t,config=>{config.v2x.backend='sim5g_pc5';});
  await openSettings(page,'capture');
  assert.equal(await field('v2x.process_mode').isVisible(),false);
  await field('v2x.enabled').check();
  assert.equal(await field('v2x.process_mode').inputValue(),'auto');
  assert.equal(await field('v2x.host').isVisible(),false);
  assert.equal(await field('v2x.port').isVisible(),false);
  assert.equal(await field('v2x.managed_num_vehicles').inputValue(),'64');
  assert.equal(await field('v2x.enb_position_m.1').inputValue(),'-4500');
  assert.match(await page.locator('#v2x-process_mode-description').innerText(),/fresh local .*PC5 bridge.*new clock.*free local port/s);
  assert.match(await page.locator('#simu5g-capacity-note').innerText(),/one trial.*fresh pool/);
  await field('v2x.bridge_dir').fill('/worker/Simu5G/pc5-bridge');
  await field('v2x.managed_num_vehicles').fill('128');
  await field('v2x.enb_position_m.0').fill('450.125');
  await field('v2x.enb_position_m.1').fill('-4499.75');
  await field('v2x.enb_position_m.2').fill('395.5');
  await field('v2x.shutdown_timeout_s').fill('7.5');
  await field('v2x.process_mode').selectOption('managed');
  if(process.env.SCENIC_TEST_SCREENSHOT_DIR) await page.screenshot({path:path.join(process.env.SCENIC_TEST_SCREENSHOT_DIR,'managed-pc5-settings.png')});
  await closeSettings(page,'capture');
  await page.locator('#start').click();
  assert.match(await page.locator('#confirmation-summary').innerText(),/fresh managed process per trial/);
  assert.doesNotMatch(await page.locator('#confirmation-summary').innerText(),/at 127.0.0.1:9099/);
  await page.locator('#confirm-yes').click();
  await page.waitForFunction(()=>document.getElementById('state').textContent==='Running');
  const config=posts[0].body.config.v2x;
  assert.equal(config.process_mode,'managed');assert.equal(config.bridge_dir,'/worker/Simu5G/pc5-bridge');
  assert.equal(config.managed_num_vehicles,128);assert.deepEqual(config.enb_position_m,[450.125,-4499.75,395.5]);
  assert.equal(config.shutdown_timeout_s,7.5);assert.deepEqual(config.managed_command,[]);
});

test('external V2X lifecycle retains manual host settings and all managed choices remain available', async t => {
  const {page,field,posts}=await attackFixture(t,config=>{config.v2x.backend='sim5g_pc5';});
  await openSettings(page,'capture');await field('v2x.enabled').check();
  await field('v2x.process_mode').selectOption('external');
  assert.equal(await field('v2x.bridge_dir').isVisible(),false);
  assert.equal(await field('v2x.managed_num_vehicles').isVisible(),false);
  assert.equal(await field('v2x.shutdown_timeout_s').isVisible(),false);
  assert.equal(await field('v2x.host').isVisible(),true);
  await field('v2x.host').fill('pc5-worker');await field('v2x.port').fill('9110');
  assert.match(await page.locator('#v2x-process_mode-description').innerText(),/persists across trials.*does not own or stop/s);
  assert.match(await page.locator('#simu5g-capacity-note').innerText(),/running lifetime/);
  await field('v2x.backend').selectOption('veins');
  assert.equal(await field('v2x.process_mode').locator('option[value="managed"]').isDisabled(),false);
  await field('v2x.backend').selectOption('sim5g_pc5');
  assert.equal(await field('v2x.process_mode').locator('option[value="managed"]').isDisabled(),false);
  await closeSettings(page,'capture');await page.locator('#start').click();
  assert.match(await page.locator('#confirmation-summary').innerText(),/Simu5G LTE D2D\/PC5 at pc5-worker:9110/);
  await page.locator('#confirm-yes').click();await page.waitForFunction(()=>document.getElementById('state').textContent==='Running');
  assert.equal(posts[0].body.config.v2x.process_mode,'external');
  assert.equal(posts[0].body.config.v2x.host,'pc5-worker');assert.equal(posts[0].body.config.v2x.port,9110);
});

test('all four V2X backends support automatic and explicit managed launch with backend-specific settings', async t => {
  const {page,field}=await attackFixture(t,config=>{config.v2x.enabled=true;});
  await openSettings(page,'capture');
  for(const backend of ['abstract','veins','sim5g_uu','sim5g_pc5']) {
    await field('v2x.backend').selectOption(backend);
    for(const mode of ['auto','managed']) {
      await field('v2x.process_mode').selectOption(mode);
      assert.equal(await field('v2x.host').isVisible(),false);
      assert.equal(await field('v2x.bridge_dir').isVisible(),true);
      assert.equal(await field('v2x.shutdown_timeout_s').isVisible(),true);
      assert.equal(await field('v2x.managed_num_vehicles').isVisible(),backend.startsWith('sim5g_'));
      assert.equal(await field('v2x.enb_position_m.1').isVisible(),backend.startsWith('sim5g_'));
      assert.equal(await field('v2x.process_mode').evaluate(el=>el.validity.valid),true);
      assert.match(await page.locator('#v2x-process_mode-description').innerText(),/fresh local.*new clock.*free local port/s);
    }
  }
});

test('background tracking frequency retains precision, follows the timestep cap and round-trips', async t => {
  const {page,field,posts}=await attackFixture(t);
  await openSettings(page,'simulation');
  assert.equal(await field('scenic.track_all_background_vehicles').count(),0);
  assert.equal(await field('scenic.background_tracking_hz').inputValue(),'-1');
  await field('scenic.background_tracking_hz').fill('20.01');
  assert.equal(await field('scenic.background_tracking_hz').evaluate(el=>el.validity.valid),false);
  assert.match(await field('scenic.background_tracking_hz').evaluate(el=>el.validationMessage),/simulation tick rate/);
  await field('scenic.background_tracking_hz').fill('5.25');
  await field('scenic.timestep').fill('.2');
  assert.equal(await field('scenic.background_tracking_hz').evaluate(el=>el.validity.valid),false);
  await field('scenic.timestep').fill('.05');
  assert.equal(await field('scenic.background_tracking_hz').evaluate(el=>el.validity.valid),true);
  await field('scenic.background_tracking_hz').fill('2.75');
  await closeSettings(page,'simulation');await page.locator('#start').click();await page.locator('#confirm-yes').click();
  await page.waitForFunction(()=>document.getElementById('state').textContent==='Running');
  assert.equal(posts[0].body.config.scenic.background_tracking_hz,2.75);
  assert.equal('track_all_background_vehicles' in posts[0].body.config.scenic,false);
});

test('background tracking defaults to off and rejects zero and other negative values before submission', async t => {
  const {page,field,posts}=await attackFixture(t);
  await openSettings(page,'simulation');
  const tracking=field('scenic.background_tracking_hz');
  assert.equal(await tracking.inputValue(),'-1');
  assert.equal(await tracking.evaluate(el=>el.validity.valid),true);
  assert.equal(await field('scenic.track_all_background_vehicles').count(),0);
  assert.match(await page.locator('#scenic-background_tracking_hz-description').innerText(),/^Off: distant background states are held after their first observation/);
  await page.locator('#scenic-background_tracking_hz-help').click();
  assert.match(await page.locator('#field-tooltip').innerText(),/no forced final refresh.*nearby vehicles.*first observation/s);
  await tracking.click();
  for(const value of ['0','-0.5','-2','-0.999999999999']) {
    await tracking.fill(value);
    assert.equal(await tracking.evaluate(el=>el.validity.valid),false,value+' must be invalid');
    assert.match(await tracking.evaluate(el=>el.validationMessage),/-1 \(off\).*greater than zero/);
  }
  await closeSettings(page,'simulation',true);
  await page.locator('#start').click();
  assert.equal(posts.length,0);
  assert.equal(await page.locator('#confirmation').isVisible(),false);
  assert.equal(await tracking.isVisible(),true,'Invalid setting reopens its dialog');
  await tracking.fill('-1');
  assert.equal(await tracking.evaluate(el=>el.validity.valid),true);
  await closeSettings(page,'simulation');
  await page.locator('#start').click();await page.locator('#confirm-yes').click();
  await page.waitForFunction(()=>document.getElementById('state').textContent==='Running');
  assert.equal(posts[0].body.config.scenic.background_tracking_hz,-1);
  assert.equal('track_all_background_vehicles' in posts[0].body.config.scenic,false);
});

test('imported managed argv remains available for other backends without being rewritten by the form', async t => {
  const command=['/worker/start-bridge','--profile','veins radio'];
  const {page,field,posts}=await attackFixture(t,config=>{Object.assign(config.v2x,{enabled:true,backend:'veins',process_mode:'managed',managed_command:command});});
  await openSettings(page,'capture');
  assert.equal(await field('v2x.process_mode').locator('option[value="managed"]').isDisabled(),false);
  assert.equal(await field('v2x.host').isVisible(),false);
  assert.equal(await field('v2x.bridge_dir').isVisible(),false);
  assert.match(await page.locator('#v2x-process_mode-description').innerText(),/custom launch command.*fresh local process/s);
  await closeSettings(page,'capture');await page.locator('#start').click();await page.locator('#confirm-yes').click();
  await page.waitForFunction(()=>document.getElementById('state').textContent==='Running');
  assert.deepEqual(posts[0].body.config.v2x.managed_command,command);
});
