/* Playback-buffer acceptance tests: packet arrival must not retarget motion. */
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const test = require('node:test');
const vm = require('node:vm');
const source = fs.readFileSync(path.resolve(__dirname, '../../../utils/visualization/live_motion.js'), 'utf8');

function fixture(options = {bufferMs:750, maxSnapshots:32}) {
  let clock = 0, nextId = 0, renderCalls = 0, motionCalls = 0;
  const callbacks = new Map(), listeners = new Map();
  const document = {hidden:false, addEventListener:(name, handler) => listeners.set(name, handler),
    removeEventListener:name => listeners.delete(name)};
  const context = vm.createContext({Float32Array, Float64Array, Map, Set, Math, Number, Array, Object,
    performance:{now:() => clock}, document,
    requestAnimationFrame:callback => { callbacks.set(++nextId, callback); return nextId; },
    cancelAnimationFrame:id => callbacks.delete(id)});
  vm.runInContext(source, context);
  const app = {
    state:{frameVersion:0}, streamMode:true, frameVehicles:{}, currentTick:0,
    manifest:{stepSize:.1, coordScale:1e7, initialX:0, initialY:0},
    setState(update) { Object.assign(this.state, typeof update === 'function' ? update(this.state) : update); },
    buildVehicleFrame() {},
    renderCurrentFrame(alpha) {
      renderCalls++;
      this.currentTick = this.currentChunk.ticks[0];
      this.frameVehicles = {};
      for (const [key, data] of Object.entries(this.currentChunk.vehicles)) {
        const positions = new Float32Array(data.id.length * 2);
        for (let i=0; i<data.id.length; i++) {
          positions[2*i] = (data.x0[i] + alpha * (data.x1[i] - data.x0[i])) / 1e7;
          positions[2*i+1] = data.y1[i] / 1e7;
        }
        this.frameVehicles[key] = {length:data.id.length, start:0, end:data.id.length,
          positions, bearings:new Float32Array(data.bearing), chunk:this.currentChunk};
      }
      this.setState({frameVersion:this.state.frameVersion+1});
      return 'native-result';
    },
    resetRuntimeData() { this.frameVehicles = {}; this.currentChunk = null; },
    loadMap() {}, disconnectStream() { this.streamMode = false; }, componentWillUnmount() {}
  };
  const control = context.installLiveVehicleMotion(app, () => motionCalls++, options);
  function send(tick, groups = {private:[[1, tick * .00001, 0, 0]]}) {
    const vehicles = {};
    for (const [key, rows] of Object.entries(groups)) {
      vehicles[key] = {id:rows.map(row => row[0]),
        x0:rows.map(row => Math.round(row[1] * 1e7)),
        x1:rows.map(row => Math.round(row[1] * 1e7)),
        y1:rows.map(row => Math.round((row[2] || 0) * 1e7)),
        bearing:rows.map(row => row[3] || 0)};
    }
    app.currentChunk = {ticks:[tick], vehicles, coordScale:1e7, initialX:0, initialY:0};
    return app.renderCurrentFrame(0);
  }
  function at(time, animate = true) {
    assert.ok(time >= clock, 'fixture clock must be monotonic');
    clock = time;
    if (animate) {
      const pending = [...callbacks.values()];
      callbacks.clear();
      pending.forEach(callback => callback(clock));
    }
  }
  function sample(group = 'private', id = 1) {
    const frame = app.frameVehicles[group];
    if (!frame) return null;
    const data = frame.chunk.vehicles[group];
    for (let i=0; i<frame.length; i++) {
      if (String(data.id[frame.start+i]) === String(id)) {
        return {x:frame.positions[2*i], y:frame.positions[2*i+1], bearing:frame.bearings[i]};
      }
    }
    return null;
  }
  return {app, send, at, sample, control, callbacks, document, listeners,
    counts:() => ({renderCalls, motionCalls})};
}

function close(actual, expected, message) {
  assert.ok(Math.abs(actual-expected) < 1e-10, `${message}: expected ${expected}, got ${actual}`);
}

test('750ms buffer produces steady motion through jittered 500ms packet arrivals', () => {
  const f = fixture(), arrivals = new Map([[0,0], [500,5], [1080,10], [1430,15]]), samples = [];
  for (let wall=0; wall<=1900; wall+=10) {
    f.at(wall, wall % 50 === 0 || arrivals.has(wall));
    if (arrivals.has(wall)) {
      const before = f.sample();
      f.send(arrivals.get(wall));
      if (wall >= 750) close(f.sample().x, before.x, 'packet arrival must not jump displayed pose');
    }
    if (wall >= 800 && wall % 50 === 0) samples.push(f.sample().x);
  }
  for (let i=1; i<samples.length; i++) close(samples[i]-samples[i-1], .000005,
    'constant source speed must not pulse with arrival jitter');
  assert.equal(f.app.currentTick, 15, 'authoritative tick remains newest, not playback tick');
  assert.equal(f.app.currentChunk.ticks[0], 15);
  assert.equal(f.app.state.frameVersion, 4, 'only received packets invalidate road metrics');
  assert.equal(f.counts().renderCalls, 4, 'animation must not rebuild native frames');
  assert.ok(f.control.getState().playbackTick < f.app.currentTick);
});

test('packet bursts preserve the intermediate turn instead of cutting toward newest position', () => {
  const f = fixture();
  f.send(0, {private:[[1,0,0]]});
  f.at(500); f.send(5, {private:[[1,.00005,0]]});
  f.at(1000); f.send(10, {private:[[1,.00005,.00005]]});
  f.send(15, {private:[[1,.0001,.00005]]});
  assert.ok(f.control.getState().bufferedSnapshots >= 3, 'retain known intermediate snapshots');
  for (let wall=1050; wall<=1500; wall+=50) f.at(wall);
  close(f.control.getState().playbackTick, 7.5, 'source-time clock advances steadily');
  close(f.sample().x, .00005, 'the vertical segment must keep its x coordinate');
  close(f.sample().y, .000025, 'playback must traverse the intermediate vertical turn');
});

test('births, deaths and ownership namespaces follow buffered source time', () => {
  const f = fixture();
  f.send(0, {private:[[1,0,0], [2,.0002,0]], bus:[[1,.001,0]]});
  f.at(500); f.send(5, {private:[[3,.0003,0], [1,.00005,0]], bus:[[1,.00105,0]]});
  f.at(1000); f.send(10, {private:[[1,.0001,0], [3,.00035,0]], bus:[[1,.0011,0]]});
  assert.ok(f.sample('private', 2), 'departed vehicle remains visible before its buffered removal');
  assert.equal(f.sample('private', 3), null, 'new vehicle must not appear ahead of playback time');
  close(f.sample('private', 1).x, .000025, 'reordered private ID stays matched');
  close(f.sample('bus', 1).x, .001025, 'same numeric ID in another group stays independent');
  for (let wall=1050; wall<=1250; wall+=50) f.at(wall);
  assert.equal(f.sample('private', 2), null);
  assert.ok(f.sample('private', 3));
  close(f.sample('private', 1).x, .00005, 'membership crosses at exact buffered boundary');
});

test('buffer drains only to newest authoritative sample and releases animation on a stall', () => {
  const f = fixture();
  f.send(0); f.at(500); f.send(5); f.at(1000); f.send(10);
  for (let wall=1050; wall<=3000; wall+=50) f.at(wall);
  close(f.sample().x, .0001, 'no extrapolation after last source tick');
  close(f.control.getState().playbackTick, 10, 'playhead clamps to last sample');
  assert.equal(f.callbacks.size, 0, 'stalled stream must release RAF work');
  const calls = f.counts();
  f.at(20000);
  assert.deepEqual(f.counts(), calls);
  close(f.sample().x, .0001, 'long silence does not invent motion');
});

test('burst backlog remains bounded and reset discards old run snapshots', () => {
  const f = fixture({bufferMs:750, maxSnapshots:8});
  f.send(0); f.at(500); f.send(5);
  for (let tick=10; tick<=200; tick+=5) {
    f.send(tick);
    assert.ok(f.control.getState().bufferedSnapshots <= 8, 'unlimited bursts must not grow playback memory');
  }
  f.app.resetRuntimeData();
  assert.equal(f.callbacks.size, 0);
  assert.equal(f.control.getState().bufferedSnapshots, 0);
  f.send(0, {private:[[1,2,3]]});
  close(f.sample().x, 2, 'new run begins at its own position');
  close(f.sample().y, 3, 'new run never interpolates across old world coordinates');
});

test('hidden tabs and disconnects discard queued animation safely', () => {
  const f = fixture();
  f.send(0); f.at(500); f.send(5); f.at(1000); f.send(10);
  assert.equal(f.callbacks.size, 1);
  f.document.hidden = true;
  f.listeners.get('visibilitychange')();
  assert.equal(f.callbacks.size, 0);
  assert.equal(f.control.getState().bufferedSnapshots, 0);
  f.document.hidden = false;
  f.listeners.get('visibilitychange')();
  f.at(1500); f.send(15);
  f.at(2000); f.send(20);
  f.app.disconnectStream();
  assert.equal(f.callbacks.size, 0);
  assert.equal(f.control.getState().bufferedSnapshots, 0);
  f.app.componentWillUnmount();
  assert.equal(f.listeners.size, 0);
});

test('sustained throughput increase adapts the playback clock without rewinding or unbounded lag', () => {
  const f = fixture(), arrivals = new Map();
  for (let wall=0; wall<=2000; wall+=500) arrivals.set(wall, wall/100);
  for (let wall=2250, tick=25; wall<=10000; wall+=250, tick+=5) arrivals.set(wall, tick);
  let previousTick = 0;
  for (let wall=0; wall<=10000; wall+=50) {
    f.at(wall);
    if (arrivals.has(wall)) f.send(arrivals.get(wall));
    const state = f.control.getState();
    assert.ok(state.playbackTick >= previousTick, 'adaptive clock must never rewind');
    assert.ok(state.playbackTick <= f.app.currentTick, 'adaptive clock never extrapolates');
    assert.ok(state.bufferedSnapshots <= 32);
    previousTick = state.playbackTick;
  }
  const state = f.control.getState();
  assert.ok(state.playbackRateTicksPerMs > .015 && state.playbackRateTicksPerMs <= .025,
    `clock should follow sustained throughput with only bounded catch-up: ${state.playbackRateTicksPerMs}`);
  assert.ok(f.app.currentTick-state.playbackTick < 40,
    `longer running streams should not build a multi-second playback backlog: ${JSON.stringify(state)}`);
});

test('duplicate future tick replaces its queued sample and backward tick starts a new timeline', () => {
  const f = fixture();
  f.send(0); f.at(500); f.send(5); f.at(1000); f.send(10);
  const buffered = f.control.getState().bufferedSnapshots, position = f.sample().x;
  f.send(10, {private:[[1,.0002,0]]});
  assert.equal(f.control.getState().bufferedSnapshots, buffered, 'duplicate must not append a new time slot');
  close(f.sample().x, position, 'future correction must not change current displayed interval');
  for (let wall=1050; wall<=1750; wall+=50) f.at(wall);
  close(f.sample().x, .0002, 'corrected source is used when playback reaches it');
  f.send(1, {private:[[1,2,3]]});
  assert.equal(f.control.getState().bufferedSnapshots, 1);
  close(f.control.getState().playbackTick, 1, 'backward stream tick resets the timeline');
  close(f.sample().x, 2, 'new source pose does not interpolate across runs');
  assert.equal(f.callbacks.size, 0);
});

test('simultaneous initial packets use a bounded provisional rate before measuring wall cadence', () => {
  const f = fixture();
  f.send(0); f.send(5);
  const provisional = f.control.getState().playbackRateTicksPerMs;
  assert.ok(Number.isFinite(provisional) && provisional > 0 && provisional <= .1,
    'same-time burst must not derive an infinite/extreme rate');
  assert.equal(f.callbacks.size, 1, 'known burst can drain even without a later packet');
  f.at(500); f.send(10);
  const rate = f.control.getState().playbackRateTicksPerMs;
  assert.ok(Number.isFinite(rate) && rate > 0, 'first positive wall interval initializes a finite rate');
  for (let wall=550; wall<=1100; wall+=50) f.at(wall);
  const state = f.control.getState();
  assert.ok(state.playbackTick > 0 && state.playbackTick <= 10);
  assert.ok(Number.isFinite(f.sample().x));
});

test('zero and near-zero startup bursts drain their known endpoint without needing a third packet', () => {
  for (const gap of [0,1]) {
    const f = fixture();
    f.send(0); f.at(gap); f.send(5);
    const provisional = f.control.getState().playbackRateTicksPerMs;
    assert.ok(Number.isFinite(provisional) && provisional > 0 && provisional <= .1,
      `startup gap ${gap}ms must not turn into an extreme rate`);
    for (let wall=50; wall<=2000; wall+=50) f.at(wall);
    close(f.sample().x, .00005, 'known last sample is eventually displayed');
    close(f.control.getState().playbackTick, 5, 'burst playback does not extrapolate');
    assert.equal(f.callbacks.size, 0, 'fully drained burst releases animation');
  }
});

test('buffered picking metadata comes from the displayed source and source buffers stay unchanged', () => {
  const f = fixture();
  f.send(0, {private:[[1,0,0,359], [2,.0002,0,90]]});
  const a = f.app.currentChunk, originalA = JSON.stringify(a);
  f.at(500); f.send(5, {private:[[2,.00025,0,100], [1,.00005,0,1]]});
  const b = f.app.currentChunk, originalB = JSON.stringify(b);
  f.at(1000); f.send(10, {private:[[1,.0001,0,3]]});
  const newest = f.app.currentChunk, originalNewest = JSON.stringify(newest);
  assert.equal(f.app.frameVehicles.private.chunk, a, 'picking metadata must match delayed IDs/order');
  assert.deepEqual(f.app.frameVehicles.private.chunk.vehicles.private.id, [1,2]);
  close(f.sample('private', 1).x, .000025, 'interpolated position is mapped to A identity');
  close(f.sample('private', 2).x, .000225, 'reordered next frame maps by ID, not array index');
  for (let wall=1050; wall<=1300; wall+=50) f.at(wall);
  assert.equal(f.app.frameVehicles.private.chunk, b, 'metadata advances only when playback crosses B');
  assert.equal(f.app.currentChunk, newest, 'authoritative newest chunk is not replaced by playback chunk');
  assert.equal(JSON.stringify(a), originalA);
  assert.equal(JSON.stringify(b), originalB);
  assert.equal(JSON.stringify(newest), originalNewest);
});
