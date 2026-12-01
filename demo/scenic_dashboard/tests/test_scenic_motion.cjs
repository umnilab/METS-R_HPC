/* Deterministic tests of presentation-only live vehicle interpolation. */
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const test = require('node:test');
const vm = require('node:vm');
const source = fs.readFileSync(path.resolve(__dirname, '../../../utils/visualization/live_motion.js'), 'utf8');

function fixture(options = {bufferMs:100}) {
  let clock = 0, nextId = 0, renders = 0, follows = 0;
  const callbacks = new Map(), listeners = new Map();
  const document = {hidden:false,addEventListener:(n,f) => listeners.set(n,f),removeEventListener:n => listeners.delete(n)};
  const context = vm.createContext({Float32Array,Float64Array,Map,Math,Number,Array,Object,
    performance:{now:() => clock},document,
    requestAnimationFrame:f => { callbacks.set(++nextId,f); return nextId; },
    cancelAnimationFrame:id => callbacks.delete(id)});
  vm.runInContext(source, context);
  const app = {
    state:{frameVersion:0},streamMode:true,frameVehicles:{},currentTick:0,
    manifest:{stepSize:0.1,coordScale:1e7,initialX:0,initialY:0},
    commits:[],
    setState(update) {
      this.commits.push(this.frameVehicles.private ? this.frameVehicles.private.positions[0] : null);
      Object.assign(this.state, typeof update === 'function' ? update(this.state) : update);
    },
    buildVehicleFrame() {},
    renderCurrentFrame(alpha) {
      renders++; this.lastAlpha = alpha; this.currentTick = this.currentChunk.ticks[0];
      this.frameVehicles = {};
      for (const [key,data] of Object.entries(this.currentChunk.vehicles)) {
        const positions = new Float32Array(data.id.length * 2);
        for (let i=0;i<data.id.length;i++) {
          positions[2*i] = (data.x0[i]+alpha*(data.x1[i]-data.x0[i]))/1e7;
          positions[2*i+1] = data.y1[i]/1e7;
        }
        this.frameVehicles[key] = {length:data.id.length,start:0,end:data.id.length,
          positions,bearings:new Float32Array(data.bearing),chunk:this.currentChunk};
      }
      this.setState({frameVersion:this.state.frameVersion+1});
      return 'rendered';
    },
    resetRuntimeData() { this.frameVehicles = {}; this.currentChunk = null; },
    disconnectStream() { this.streamMode = false; },
    loadMap() {},componentWillUnmount() {}
  };
  const diagnostics = context.installLiveVehicleMotion(app, () => follows++, options);
  function send(tick, groups) {
    const vehicles = {};
    for (const [key,rows] of Object.entries(groups)) {
      vehicles[key] = {id:rows.map(r=>r[0]),x0:rows.map(r=>Math.round((r[1]-0.00001)*1e7)),
        x1:rows.map(r=>Math.round(r[1]*1e7)),y1:rows.map(r=>Math.round((r[3]||0)*1e7)),bearing:rows.map(r=>r[2]||0)};
    }
    app.currentChunk = {ticks:[tick],vehicles,coordScale:1e7,initialX:0,initialY:0};
    return app.renderCurrentFrame(0);
  }
  function advance(ms) { clock += ms; const pending=[...callbacks.values()]; callbacks.clear(); pending.forEach(f=>f(clock)); }
  function time(ms) { clock += ms; }
  return {app,send,advance,time,diagnostics,document,listeners,callbacks,
    counts:() => ({renders,follows}), x:(group='private',i=0) => app.frameVehicles[group].positions[2*i]};
}

test('first frame is current position, buffered updates interpolate and stop without extrapolation', () => {
  const f=fixture(); assert.equal(f.send(1,{private:[[1,0]]}),'rendered');
  assert.equal(f.app.lastAlpha,1); assert.equal(f.x(),0); assert.equal(f.callbacks.size,0);
  f.time(100); f.send(2,{private:[[1,0.0001]]}); assert.equal(f.x(),0);
  assert.equal(f.app.commits.at(-1),0, 'native React commit must not flash the newest target');
  f.advance(50); assert.ok(Math.abs(f.x()-0.00005)<1e-12);
  assert.equal(f.counts().renders,2); assert.equal(f.counts().follows,1);
  assert.equal(f.app.state.frameVersion,2, 'playback must not invalidate road metrics');
  f.advance(50); assert.equal(f.x(),0.0001); assert.equal(f.callbacks.size,0);
  f.advance(5000); assert.equal(f.x(),0.0001); assert.equal(f.counts().renders,2);
});

test('vehicle identity and membership follow the buffered source-time boundary', () => {
  const f=fixture(); f.send(1,{private:[[1,0],[2,0.001],[3,0.003]],bus:[[1,0.002]]});
  f.time(100); f.send(2,{private:[[2,0.0011],[1,0.0001],[4,0.004]],bus:[[1,0.0021]]});
  assert.equal(f.x('private',0),0); assert.equal(f.x('private',1),0.001);
  assert.equal(f.x('private',2),0.003); assert.equal(f.x('bus'),0.002);
  f.advance(50); assert.ok(Math.abs(f.x('private',0)-0.00005)<1e-12);
  assert.ok(Math.abs(f.x('bus')-0.00205)<1e-12);
  f.advance(50);
  assert.deepEqual(f.app.frameVehicles.private.chunk.vehicles.private.id,[2,1,4]);
  assert.equal(f.x('private',2),0.004);
});

test('headings cross 360 degrees by the shortest path', () => {
  const f=fixture(); f.send(1,{private:[[1,0,359]]}); f.time(100); f.send(2,{private:[[1,0,1]]});
  f.advance(50); assert.equal(f.app.frameVehicles.private.bearings[0],360);
  f.advance(50); assert.equal(f.app.frameVehicles.private.bearings[0],1);
});

test('new packets preserve the displayed position and playback allocates fresh attributes', () => {
  const f=fixture(); f.send(1,{private:[[1,0]]}); f.time(100); f.send(2,{private:[[1,0.0001]]});
  const initial=f.app.frameVehicles.private.positions;
  f.advance(50); assert.notEqual(f.app.frameVehicles.private.positions,initial);
  const displayed=f.x(); f.send(3,{private:[[1,0.0002]]}); assert.equal(f.x(),displayed);
  f.advance(1000); assert.equal(f.x(),0.0002); assert.equal(f.callbacks.size,0);
});

test('reset and backwards ticks clear the timeline; replay remains native', () => {
  const f=fixture(); f.send(10,{private:[[1,0]]}); f.time(100); f.send(11,{private:[[1,0.0001]]});
  f.app.resetRuntimeData(); assert.equal(f.callbacks.size,0);
  f.send(1,{private:[[1,0.01]]}); assert.equal(f.x(),0.01); assert.equal(f.callbacks.size,0);
  f.time(100); f.send(0,{private:[[1,0.0101]]}); assert.equal(f.x(),0.0101); assert.equal(f.callbacks.size,0);
  f.app.streamMode=false; f.send(1,{private:[[1,0.02]]}); assert.equal(f.app.lastAlpha,0);
});

test('teleports snap at their boundary, hidden pages and disconnects release playback', () => {
  const f=fixture(); f.send(1,{private:[[1,0]]}); f.time(100); f.send(2,{private:[[1,0.01]]});
  f.advance(50); assert.equal(f.x(),0, 'never interpolate across a teleport');
  f.advance(50); assert.equal(f.x(),0.01); assert.equal(f.callbacks.size,0);
  f.time(100); f.send(3,{private:[[1,0.0101]]}); f.advance(100);
  f.time(100); f.send(4,{private:[[1,0.0102]]}); assert.equal(f.callbacks.size,1);
  f.document.hidden=true; f.listeners.get('visibilitychange')();
  assert.equal(f.x(),0.0102); assert.equal(f.callbacks.size,0);
  f.document.hidden=false; f.listeners.get('visibilitychange')();
  f.time(100); f.send(5,{private:[[1,0.0103]]}); assert.equal(f.x(),0.0103);
  f.time(100); f.send(6,{private:[[1,0.0104]]}); f.app.disconnectStream();
  assert.equal(f.x(),0.0104); assert.equal(f.callbacks.size,0);
  f.app.componentWillUnmount(); assert.equal(f.listeners.size,0);
});

test('long connection stalls resume at the current sample rather than replaying stale history', () => {
  const f=fixture({}); f.send(1,{private:[[1,0]]});
  f.time(12000); f.send(2,{private:[[1,0.0001]]});
  assert.equal(f.x(),0.0001); assert.equal(f.callbacks.size,0);
  assert.equal(f.diagnostics.getState().bufferedSnapshots,1);
  f.time(500); f.send(3,{private:[[1,0.0002]]});
  assert.equal(f.diagnostics.getState().bufferMs,5000);
  assert.equal(f.x(),0.0001);
  f.advance(5000); assert.equal(f.x(),0.0002); assert.equal(f.callbacks.size,0);
});

test('five-second cushion remains fixed with slower arrivals and leaves native state current', () => {
  const f=fixture({}); f.send(1,{private:[[1,0]]});
  f.time(1667); f.send(6,{private:[[1,0.0001]]});
  assert.equal(f.diagnostics.getState().bufferMs,5000);
  f.advance(1200); assert.equal(f.x(),0);
  assert.equal(f.callbacks.size,1);
  f.advance(467); const shown=f.x(); f.send(11,{private:[[1,0.0002]]});
  assert.equal(f.x(),shown);
  f.advance(1666); assert.equal(f.x(),0);
  f.advance(833.5); assert.ok(Math.abs(f.x()-0.00005)<1e-12);
  f.advance(833.5); assert.ok(Math.abs(f.x()-0.0001)<1e-12);
  f.advance(1667); assert.ok(Math.abs(f.x()-0.0002)<1e-12); assert.equal(f.callbacks.size,0);
  assert.equal(f.app.currentTick,11);
  assert.equal(f.app.currentChunk.vehicles.private.x1[0],2000);
  assert.equal(f.app.state.frameVersion,3);
});

test('new runs reset rate estimates but retain five-second delay and final duplicate corrections', () => {
  const f=fixture({}); f.send(1,{private:[[1,0]]});
  f.time(500); f.send(2,{private:[[1,0.0001]]}); f.advance(5000);
  f.send(2,{private:[[1,0.00015]]}); assert.equal(f.x(),0.00015);
  assert.equal(f.callbacks.size,0);
  f.app.resetRuntimeData(); f.send(1,{private:[[1,0]]});
  f.time(100); f.send(2,{private:[[1,0.0001]]});
  assert.equal(f.diagnostics.getState().bufferMs,5000);
  assert.equal(f.diagnostics.getState().targetRateTicksPerMs,.01);
});

test('map changes cancel pending work and animation paints remain capped at 30 fps', () => {
  const f=fixture(); f.send(1,{private:[[1,0]]}); f.time(100); f.send(2,{private:[[1,0.0001]]});
  f.advance(40); const painted=f.counts().follows;
  f.advance(10); f.advance(10); f.advance(10); assert.equal(f.counts().follows,painted);
  f.advance(10); assert.equal(f.counts().follows,painted+1);
  f.app.loadMap(); assert.equal(f.callbacks.size,0);
});

test('selection highlights refresh when a buffered source becomes visible', () => {
  const f=fixture(); let refreshes=0;
  f.app.refreshVehicleFrameColors=()=> {
    refreshes++;
    for (const frame of Object.values(f.app.frameVehicles)) frame.selected=f.app.state.selected;
  };
  f.app.state.selected=1;
  f.send(1,{private:[[1,0],[2,.001]]});
  f.time(100); f.send(2,{private:[[1,.0001],[2,.0011]]});
  f.app.state.selected=2;
  f.advance(50); const before=refreshes;
  f.advance(50);
  assert.equal(refreshes,before+1);
  assert.equal(f.app.frameVehicles.private.selected,2);
});

test('a large forward source-time discontinuity cannot leave unbounded playback lag', () => {
  const f=fixture(); f.send(1,{private:[[1,0]]});
  f.time(100); f.send(2,{private:[[1,.0001]]}); f.advance(100);
  f.time(100); f.send(10000,{private:[[1,.0002]]});
  assert.equal(f.x(),.0002);
  assert.equal(f.diagnostics.getState().bufferedSnapshots,1);
  assert.equal(f.callbacks.size,0);
});
