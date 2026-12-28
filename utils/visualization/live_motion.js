/* Buffered, presentation-only playback for the locally mirrored METS-R viewer. */
function installLiveVehicleMotion(app, onFrame, options) {
  if (!app || typeof app.renderCurrentFrame !== 'function' ||
      typeof app.buildVehicleFrame !== 'function' || typeof app.setState !== 'function' ||
      typeof requestAnimationFrame !== 'function' || typeof cancelAnimationFrame !== 'function') return null;

  options = options || {};
  var bufferMs = Number.isFinite(options.bufferMs) ? Math.max(0, Math.min(30000, options.bufferMs)) : 5000;
  var rateWindowMs = Number.isFinite(options.rateWindowMs) ? Math.max(100, Math.min(30000, options.rateWindowMs)) : 5000;
  // A five-second window needs 101 snapshots at 20 Hz, or 301 at 60 Hz.
  var maxSnapshots = Number.isInteger(options.maxSnapshots) ? Math.max(3, Math.min(2048, options.maxSnapshots)) : 512;
  var frameInterval = 1000 / 30;

  // Packets advance lastTick. The viewer follows behind at playbackTick.
  var queue = [], newest = null, lastTick = null;
  var segment = null, playbackTick = null, clockWall = null;

  // Rates are simulation ticks per wall millisecond. Arrival frequency is in Hz.
  var arrivals = [], lastReceipt = null, arrivalCount = -1, movingAverageFrameHz = null;
  var rate = null, targetRate = null, measuredRate = false, calibrated = false, catchup = 0;

  var requestId = null, lastPaint = -Infinity, motionVersion = 0, disposed = false;
  var hidden = function() { return typeof document !== 'undefined' && document.hidden; };
  var now = function() { return performance.now(); };
  var finite = function(value) { return typeof value === 'number' && Number.isFinite(value); };

  function capture(tick, received) {
    var groups = {}, frames = app.frameVehicles || {}, manifest = app.manifest || {};
    for (var key of Object.keys(frames)) {
      var frame = frames[key], chunk = frame && frame.chunk;
      var data = chunk && chunk.vehicles && chunk.vehicles[key];
      if (!frame || !Number.isInteger(frame.length) || frame.length < 0 ||
          !Number.isInteger(frame.start) || !frame.positions || !frame.bearings ||
          frame.positions.length !== 2 * frame.length || frame.bearings.length !== frame.length ||
          (frame.length && (!data || !data.id || data.id.length < frame.start + frame.length))) return null;
      var positions = new Float64Array(frame.positions), bearings = new Float32Array(frame.bearings);
      var ids = frame.length ? Array.from(data.id).slice(frame.start, frame.start + frame.length) : [];
      var scale = finite(chunk && chunk.coordScale) ? chunk.coordScale : manifest.coordScale;
      var originX = finite(chunk && chunk.initialX) ? chunk.initialX : manifest.initialX;
      var originY = finite(chunk && chunk.initialY) ? chunk.initialY : manifest.initialY;
      // Avoid the hosted viewer's Float32 lon/lat quantization. Retain each
      // complete frame's chunk/start/end: picking and labels use that metadata.
      if (data && data.x1 && data.y1 && finite(scale) && scale > 0 && finite(originX) && finite(originY)) {
        for (var i = 0; i < frame.length; i++) {
          var index = frame.start + i;
          if (finite(data.x1[index]) && finite(data.y1[index])) {
            positions[2 * i] = originX + data.x1[index] / scale;
            positions[2 * i + 1] = originY + data.y1[index] / scale;
          }
        }
      }
      groups[key] = {frame:Object.assign({}, frame), ids:ids, positions:positions, bearings:bearings};
    }
    return {tick:tick, received:received, groups:groups, stepSize:Number(manifest.stepSize)};
  }

  function buildSegment(a, b) {
    var groups = {};
    var seconds = finite(a.stepSize) && a.stepSize > 0 ? (b.tick - a.tick) * a.stepSize : 0;
    var maxDistance = Math.max(20, 100 * seconds);
    for (var key of Object.keys(a.groups)) {
      var first = a.groups[key], second = b.groups[key];
      var positions = new Float64Array(first.positions), deltas = new Float32Array(first.bearings.length);
      if (second && a !== b) {
        var byId = new Map();
        for (var j = 0; j < second.ids.length; j++) byId.set(String(second.ids[j]), j);
        for (var i = 0; i < first.ids.length; i++) {
          var next = byId.get(String(first.ids[i]));
          if (next === undefined) continue;
          var x = first.positions[2 * i], y = first.positions[2 * i + 1];
          var tx = second.positions[2 * next], ty = second.positions[2 * next + 1];
          if (![x,y,tx,ty].every(finite)) continue;
          var dx = (tx - x) * 111320 * Math.cos((y + ty) * Math.PI / 360);
          var dy = (ty - y) * 111320;
          // Teleports, births and departures take effect at their source-time
          // boundary, rather than travelling across unrelated roads or IDs.
          if (Math.hypot(dx, dy) > maxDistance) continue;
          positions[2 * i] = tx;
          positions[2 * i + 1] = ty;
          var bearing = first.bearings[i], target = second.bearings[next];
          if (finite(bearing) && finite(target)) deltas[i] = ((target - bearing + 540) % 360 + 360) % 360 - 180;
        }
      }
      groups[key] = {first:first, targetPositions:positions, bearingDeltas:deltas};
    }
    return {a:a, b:b, groups:groups};
  }

  function notify() {
    // Only native packets invalidate road metrics. New attribute arrays update
    // deck.gl vehicles, and ego follow reads the same buffered frame objects.
    var update = {_tracrMotionVersion:++motionVersion};
    if (typeof onFrame === 'function') onFrame(update);
    app.setState(update);
  }

  function paint(emit) {
    if (!queue.length) return;
    while (queue.length > 1 && queue[1].tick <= playbackTick) queue.shift();
    var a = queue[0], b = queue[1] || a;
    var sourceChanged = !segment || segment.a !== a;
    if (!segment || segment.a !== a || segment.b !== b) segment = buildSegment(a, b);
    var alpha = a === b ? 0 : Math.max(0, Math.min(1, (playbackTick - a.tick) / (b.tick - a.tick)));
    var frames = {};
    for (var key of Object.keys(segment.groups)) {
      var item = segment.groups[key], first = item.first;
      var positions = new Float64Array(first.positions.length), bearings = new Float32Array(first.bearings.length);
      for (var p = 0; p < positions.length; p++) {
        positions[p] = first.positions[p] + alpha * (item.targetPositions[p] - first.positions[p]);
      }
      for (var i = 0; i < bearings.length; i++) bearings[i] = first.bearings[i] + alpha * item.bearingDeltas[i];
      frames[key] = Object.assign({}, first.frame, {positions:positions, bearings:bearings});
    }
    app.frameVehicles = frames;
    // A user can change selection after a future frame was buffered. Reapply
    // the viewer's current selection when that frame becomes visible.
    if (sourceChanged && typeof app.refreshVehicleFrameColors === 'function') app.refreshVehicleFrameColors();
    if (emit) notify();
  }

  function stopRequest() {
    if (requestId !== null) cancelAnimationFrame(requestId);
    requestId = null;
  }

  function clear(snap) {
    stopRequest();
    if (snap && newest) {
      queue = [newest]; playbackTick = newest.tick; segment = null; paint(true);
    }
    queue = []; arrivals = []; lastReceipt = null; segment = newest = null;
    lastTick = playbackTick = clockWall = rate = targetRate = null;
    measuredRate = calibrated = false; catchup = 0;
    movingAverageFrameHz = null; arrivalCount = -1;
    lastPaint = -Infinity;
  }

  function animate(timestamp) {
    requestId = null;
    if (disposed || !queue.length || rate === null) return;
    if (!app.streamMode || hidden()) { clear(true); return; }
    if (timestamp < clockWall) {
      // The first pose is already visible. Filling the buffer does not require
      // rebuilding every vehicle's arrays or triggering identical React paints.
      requestId = requestAnimationFrame(animate);
      return;
    }
    if (timestamp >= clockWall) {
      var elapsed = timestamp - clockWall;
      // Adapt to sustained throughput changes, not individual packet jitter.
      var previousRate = rate;
      if (calibrated) rate += (targetRate - rate) * (1 - Math.exp(-elapsed / 2000));
      // A persistent throughput change can leave extra backlog after the rate
      // converges. Gently consume it, with a deadband for ordinary packet jitter.
      var packetInterval = movingAverageFrameHz > 0 ? 1000 / movingAverageFrameHz : 500;
      var excess = (newest.tick - playbackTick) / rate - bufferMs - Math.max(100, packetInterval);
      var wantedCatchup = calibrated ? Math.max(0, Math.min(.2, .2 * excess / Math.max(100, bufferMs))) : 0;
      var previousCatchup = catchup;
      catchup += (wantedCatchup - catchup) * (1 - Math.exp(-elapsed / 1000));
      playbackTick = Math.min(newest.tick,
        playbackTick + elapsed * (previousRate + rate) / 2 * (1 + (previousCatchup + catchup) / 2));
      clockWall = timestamp;
    }
    var atEnd = playbackTick >= newest.tick;
    if (atEnd || timestamp - lastPaint >= frameInterval - 0.01) {
      paint(true); lastPaint = timestamp;
    }
    if (atEnd) clockWall = null; // Hold, never extrapolate past the newest sample.
    else requestId = requestAnimationFrame(animate);
  }

  function learnClock(snapshot) {
    var previous = lastReceipt;
    lastReceipt = {tick:snapshot.tick, received:snapshot.received, count:++arrivalCount};
    // Coalesce equal-time bursts. Cumulative tick/count endpoints include all
    // their data without an infinite instantaneous FPS or per-packet bias.
    if (arrivals.length && snapshot.received === arrivals[arrivals.length - 1].received) {
      arrivals[arrivals.length - 1] = lastReceipt;
    } else arrivals.push(lastReceipt);
    var cutoff = snapshot.received - rateWindowMs;
    while (arrivals.length > 2 && arrivals[1].received <= cutoff) arrivals.shift();
    if (arrivals.length > 2048) {
      // Bounded clock metadata even for an unusually fast producer. Keep the
      // window endpoints and cumulative counts while thinning interior points.
      arrivals = arrivals.filter(function(_, index) { return index % 2 === 0 || index === arrivals.length - 1; });
    }
    var gap = previous ? snapshot.received - previous.received : 0;
    if (previous && rate === null) {
      rate = targetRate = gap >= 20 ? (snapshot.tick - previous.tick) / gap
        : finite(snapshot.stepSize) && snapshot.stepSize > 0 ? 1 / (1000 * snapshot.stepSize)
          : (snapshot.tick - previous.tick) / 500;
      // Fill the requested window from the first sample. New arrivals update
      // the estimate, never restart or shorten this initial deadline.
      clockWall = queue[0].received + bufferMs;
    }
    var first = arrivals[0], start = Math.max(cutoff, first.received);
    var startTick = first.tick, startCount = first.count;
    if (arrivals.length > 1 && start > first.received) {
      var second = arrivals[1], fraction = (start - first.received) / (second.received - first.received);
      startTick += fraction * (second.tick - first.tick);
      startCount += fraction * (second.count - first.count);
    }
    var span = snapshot.received - start;
    if (rate !== null && span >= 20) {
      // Elapsed-time-weighted moving averages over the latest five seconds.
      // Clip a partially overlapping oldest interval instead of averaging FPS.
      targetRate = (snapshot.tick - startTick) / span;
      movingAverageFrameHz = 1000 * (lastReceipt.count - startCount) / span;
      calibrated = span >= Math.min(2000, rateWindowMs);
      if (!measuredRate || (clockWall !== null && snapshot.received < clockWall)) rate = targetRate;
      measuredRate = true;
    }
  }

  function enqueue(snapshot) {
    if (lastTick !== null && snapshot.tick < lastTick) clear(false);
    // Resume a genuinely stalled connection at its current state, then build a
    // new cushion. Do not replay seconds of stale movement with an old clock.
    if (newest && snapshot.received - newest.received > Math.max(4000, 2 * bufferMs)) clear(false);
    if (newest && rate !== null && snapshot.tick - newest.tick > rate * Math.max(4000, 4 * bufferMs)) {
      // A source-time discontinuity must not leave a two-snapshot queue playing
      // minutes of history, even when no later packet arrives to trim it.
      clear(false);
    }
    var duplicate = snapshot.tick === lastTick;
    if (duplicate && queue.length) queue[queue.length - 1] = snapshot;
    else queue.push(snapshot);
    newest = snapshot;
    if (playbackTick === null) playbackTick = snapshot.tick;
    if (!duplicate) learnClock(snapshot);
    lastTick = snapshot.tick;
    // Bound memory and excessive live-edge lag after a burst or suspended RAF.
    while (queue.length > maxSnapshots) queue.shift();
    if (rate !== null) {
      var maxSpan = rate * Math.max(4000, 4 * bufferMs);
      while (queue.length > 2 && snapshot.tick - queue[0].tick > maxSpan) queue.shift();
    }
    if (playbackTick < queue[0].tick) {
      playbackTick = Math.max(queue[0].tick, snapshot.tick - rate * bufferMs);
      clockWall = snapshot.received;
    }
    if (rate !== null && snapshot.tick > playbackTick && requestId === null) {
      if (clockWall === null) {
        // After an underrun, rebuild the short cushion before resuming.
        clockWall = snapshot.received + Math.max(0, bufferMs - (snapshot.tick - playbackTick) / rate);
      }
      requestId = requestAnimationFrame(animate);
    }
  }

  // Keep the viewer's native packet handling and replace only the displayed poses.
  var render = app.renderCurrentFrame;
  app.renderCurrentFrame = function() {
    if (disposed || !this.streamMode || !this.currentChunk || !this.currentChunk.vehicles) {
      clear(false); return render.apply(this, arguments);
    }
    var args = Array.prototype.slice.call(arguments);
    var displayedFrames = this.frameVehicles, displayedTick = playbackTick, previousTick = lastTick;
    args[0] = 1;
    // Run authoritative metrics/history once per packet, but hold React commits
    // until the buffered presentation is restored, avoiding a live-edge flash.
    var setState = this.setState, updates = [], result;
    this.setState = function() { updates.push(Array.prototype.slice.call(arguments)); };
    try { result = render.apply(this, args); }
    catch (error) { clear(false); throw error; }
    finally { this.setState = setState; }
    var tick = Number(this.currentTick), snapshot = finite(tick) ? capture(tick, now()) : null;
    if (!snapshot) clear(false);
    else if (hidden()) {
      clear(false); queue = [snapshot]; newest = snapshot; playbackTick = snapshot.tick; paint(false); clear(false);
    } else {
      enqueue(snapshot);
      // A packet must not move the displayed pose, even if the RAF clock has
      // advanced since the last throttled paint. Only the playback RAF moves it.
      if (previousTick !== null && snapshot.tick >= previousTick && playbackTick === displayedTick &&
          !(snapshot.tick === previousTick && playbackTick === snapshot.tick)) {
        this.frameVehicles = displayedFrames;
      } else paint(false);
    }
    for (var u = 0; u < updates.length; u++) setState.apply(app, updates[u]);
    return result;
  };

  function wrapReset(name, snap) {
    var original = app[name];
    if (typeof original === 'function') app[name] = function() { clear(snap); return original.apply(this, arguments); };
  }
  wrapReset('resetRuntimeData', false);
  wrapReset('loadMap', false);
  wrapReset('closeStreamSocket', true);
  wrapReset('disconnectStream', true);
  var visibilityChanged = function() { clear(true); };
  if (typeof document !== 'undefined' && typeof document.addEventListener === 'function') {
    document.addEventListener('visibilitychange', visibilityChanged);
  }
  var unmount = app.componentWillUnmount;
  app.componentWillUnmount = function() {
    disposed = true; clear(false);
    if (typeof document !== 'undefined' && typeof document.removeEventListener === 'function') {
      document.removeEventListener('visibilitychange', visibilityChanged);
    }
    if (typeof unmount === 'function') return unmount.apply(this, arguments);
  };
  return {stop:function() { clear(true); }, getState:function() {
    return {active:requestId !== null, lastTick:lastTick, playbackTick:playbackTick,
      bufferedSnapshots:queue.length, bufferMs:bufferMs, rateWindowMs:rateWindowMs,
      playbackRateTicksPerMs:rate, targetRateTicksPerMs:targetRate, movingAverageFrameHz:movingAverageFrameHz};
  }};
}
