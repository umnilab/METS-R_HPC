/* Five-second playback and sliding moving-average acceptance tests. */
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const test = require('node:test');
const vm = require('node:vm');
const source = fs.readFileSync(path.resolve(__dirname, '../../../utils/visualization/live_motion.js'), 'utf8');

function fixture(options = {}) {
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


test('default holds five seconds of data before beginning steady map playback', () => {
  const f=fixture();
  assert.equal(f.control.getState().bufferMs,5000);
  assert.equal(f.control.getState().rateWindowMs,5000);
  for(let wall=0;wall<=5500;wall+=50) {
    f.at(wall);
    if(wall%500===0) f.send(wall/100);
    if(wall<=5000) close(f.sample().x,0,'five-second initial cushion must not drain early');
    else close(f.sample().x,(wall-5000)/100*.00001,'steady playback follows the buffered source clock');
  }
  close(f.control.getState().playbackTick,5,'playhead trails the source by five seconds');
  assert.equal(f.app.currentTick,55);
  assert.equal(f.app.currentChunk.ticks[0],55);
  assert.equal(f.app.state.frameVersion,12);
  assert.equal(f.counts().renderCalls,12,'animation adds no native frame/metric updates');
});

test('normal stream rates retain a full five-second queue without count-cap catchup', () => {
  for(const interval of [100,50]) {
    const f=fixture();
    let tick=0;
    for(let wall=0;wall<=5000;wall+=50) {
      f.at(wall);
      if(wall%interval===0) f.send(tick++);
      close(f.sample().x,0,'buffering must not trim the initial sample early');
    }
    assert.ok(f.control.getState().bufferedSnapshots>=5000/interval+1,
      '10/20Hz stream needs more than the old 32 snapshots');
    f.at(5050);
    assert.ok(f.sample().x>0,'playback starts after the five-second cushion');
    assert.ok(f.control.getState().playbackTick<f.app.currentTick);
  }
});

test('five-second moving average weights elapsed time and clips the oldest interval', () => {
  const f=fixture();
  for(let wall=0;wall<=5000;wall+=500) {
    f.at(wall); f.send(wall/100);
  }
  close(f.control.getState().targetRateTicksPerMs,.01,'steady source rate');
  close(f.control.getState().movingAverageFrameHz,2,'steady packet rate');
  f.at(6000); f.send(70); // Last window: four seconds at10ticks/s, one at20ticks/s.
  close(f.control.getState().targetRateTicksPerMs,.012,'time weighting differs from average of per-packet rates');
  close(f.control.getState().movingAverageFrameHz,1.8,'packet rate accounts for the longer interval');
  f.at(6250); f.send(75); // Window begins halfway through the1.0?1.5s interval.
  close(f.control.getState().targetRateTicksPerMs,.0125,'clip the partial oldest interval');
  close(f.control.getState().movingAverageFrameHz,1.9,'clip packet weight consistently');
  assert.ok(f.control.getState().playbackRateTicksPerMs<.0125,
    'the live clock eases toward its moving-average target instead of abruptly retargeting');
});

test('five-second moving average forgets the previous throughput after the window expires', () => {
  const f=fixture();
  for(let wall=0;wall<=5000;wall+=500) { f.at(wall); f.send(wall/100); }
  for(let wall=5500;wall<=10000;wall+=500) { f.at(wall); f.send(50+(wall-5000)/50); }
  close(f.control.getState().targetRateTicksPerMs,.02,'old ten-tick/s intervals leave the five-second window');
  close(f.control.getState().movingAverageFrameHz,2,'packet cadence stays2Hz while source throughput doubles');
});

test('same-timestamp packet bursts contribute their full advance without infinite rate', () => {
  const f=fixture();
  for(let wall=0;wall<=5000;wall+=500) { f.at(wall); f.send(wall/100); }
  f.at(6000); f.send(70); f.send(80);
  close(f.control.getState().targetRateTicksPerMs,.014,'all source advance in the burst belongs in the window');
  close(f.control.getState().movingAverageFrameHz,2,'both same-time packets contribute to window count');
  assert.ok(Number.isFinite(f.control.getState().playbackRateTicksPerMs));
  assert.equal(f.control.getState().bufferMs,5000);
});

test('buffered playback remains smooth across jittered packets after warmup', () => {
  const f=fixture(), packets=new Map(), samples=[];
  for(let index=0;index<=25;index++) {
    const jitter=index<2?0:[80,-70,40,0,-30,60][index%6];
    packets.set(index*500+jitter,index*5);
  }
  for(let wall=0;wall<=12000;wall+=10) {
    f.at(wall,wall%50===0);
    if(packets.has(wall)) {
      const before=f.sample(); f.send(packets.get(wall));
      if(before&&wall>=5000) close(f.sample().x,before.x,'packet receipt cannot jump the displayed pose');
    }
    if(wall>5000&&wall%50===0) samples.push(f.sample().x);
  }
  for(let i=1;i<samples.length;i++) {
    const delta=samples[i]-samples[i-1];
    assert.ok(delta>.0000045&&delta<.0000055,
      `moving average should produce smooth positive progress, got ${delta}`);
  }
  assert.equal(f.control.getState().bufferMs,5000,'jitter must not shrink the requested buffer');
});

test('five-second cushion plays through a short delivery pause without extrapolation', () => {
  const f=fixture();
  for(let wall=0;wall<=5000;wall+=500) { f.at(wall); f.send(wall/100); }
  for(let wall=5050;wall<=6500;wall+=50) {
    f.at(wall);
    close(f.sample().x,(wall-5000)/100*.00001,'known queued frames cover the delivery pause');
  }
  for(let wall=6550;wall<=11000;wall+=50) f.at(wall);
  close(f.sample().x,.0005,'an exhausted queue holds the newest real sample');
  assert.equal(f.callbacks.size,0,'no stale animation loop after buffer exhaustion');
});
