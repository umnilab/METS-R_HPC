"""Compact ego-control and generated-text presentation for Scenic dashboard analysis."""

import re

from metsr.utils.dashboard.preview import PREVIEW_SCRIPT, PREVIEW_REFRESH_SCRIPT

EGO_CSS = """
  #ego-heading {display: flex; align-items: baseline; flex-wrap: wrap; gap: 4px 14px; margin-bottom: 6px;}
  #ego-control-heading {margin: 0; font-size: 12px; color: #dbeafe;}
  #steering-comparison {font-size: 12px; font-variant-numeric: tabular-nums; color: #cbd5e1;}
  #steering-comparison strong {color: #f8fafc; white-space: nowrap;}
  #metrics {grid-template-columns: repeat(3, minmax(0, 1fr)); max-height: none; overflow: visible;}
  #metrics .metric-label {white-space: normal;}
  #ego-plan {display: flex; flex-wrap: wrap; gap: 7px;}
  #ego-plan[hidden], #ego-plan [hidden] {display: none;}
  #ego-plan section {min-width: 0; flex: 1 1 400px; padding: 10px 12px; border: 1px solid #303641; border-radius: 6px; background: #151920;}
  #tracking-panel {display: flex; gap: 12px; align-items: center; flex-wrap: wrap; font-size: 12px; line-height: 1.5;}
  #tracking-chart {width: 168px; max-width: 100%; background: #0b111a; border-radius: 4px;}
  #tracking-info {flex: 1 1 190px; min-width: 0; color: #cbd5e1; font-variant-numeric: tabular-nums; overflow-wrap: anywhere;}
  #tracking-target {color: #ffd275; font-weight: 600;}
  #tracking-end {color: #65d9ef; font-weight: 600;}
  #tracking-cue {white-space: pre-line; color: #f8fafc;}
  #tracking-frames {font-size: 11px; color: #a1b2c9;}
  #tracking-heading {margin: 0; font-size: 12px; color: #65d9ef;}
  #generated-text-heading {margin: 0 0 7px; font-size: 12px; color: #dbeafe;}
  #generated-text {margin: 0; max-height: 180px; overflow: auto; white-space: pre-wrap; overflow-wrap: anywhere; font: 13px/1.5 ui-monospace, SFMono-Regular, Consolas, monospace;}
  .dashboard-grid {grid-template-rows: minmax(280px, 36vh) auto;}
  #vehicle-camera-inputs {display: block; min-height: 0;}
  #vehicle-camera-inputs > summary {padding: 9px 10px; cursor: pointer; font-size: 12px; font-weight: 600; color: #dbeafe; background: #171b22;}
  #vehicle-camera-inputs > summary:focus-visible {outline: 2px solid #60a5fa; outline-offset: -2px;}
  #vehicle-camera-inputs[open] > summary {border-bottom: 1px solid #2b3039;}
  #vehicle-camera-inputs:not([open]) > #camera-grid {display: none;}
"""

EGO_HTML = """<section id="ego-control-panel" aria-labelledby="ego-control-heading">
      <div id="ego-heading">
        <h2 id="ego-control-heading">Applied ego controls</h2>
        <span id="steering-comparison" hidden>Steering · Requested <strong id="requested-steer"></strong>
          → Applied <strong id="applied-steer"></strong></span>
      </div>
      <div id="metrics" data-ego-controls-version="2">
        <div class="metric"><span class="metric-label">Throttle (0 to 1)</span><span id="ego-throttle" class="metric-value">—</span></div>
        <div class="metric"><span class="metric-label">Brake (0 to 1)</span><span id="ego-brake" class="metric-value">—</span></div>
        <div class="metric" title="CARLA normalized steering command. Negative turns left, positive turns right."><span class="metric-label">Steering (−1 to 1)</span><span id="ego-steer" class="metric-value">—</span></div>
      </div>
    </section>
    <div id="ego-plan" hidden>
      <section id="tracking-panel" aria-labelledby="tracking-heading" hidden>
        <svg id="tracking-chart" viewBox="0 0 168 128" role="img" aria-labelledby="tracking-title">
          <title id="tracking-title">Predicted path in blue, tracking target in gold. The chart faces forward.</title>
          <path d="M84 0V128" stroke="#51647d" stroke-dasharray="3 4"/>
          <polyline id="tracking-path" fill="none" stroke="#65d9ef" stroke-width="2.5" stroke-linejoin="round"/>
          <g id="tracking-origin">
            <path id="tracking-ego" d="M0 -7L5 5L0 3L-5 5Z" fill="#f8fafc" stroke="#0b111a"/>
            <path id="tracking-model" d="M-5 0H5M0 -5V5" stroke="#f8fafc" stroke-width="2" visibility="hidden"/>
          </g>
          <circle id="tracking-point" r="4" fill="#ffd275" stroke="#0b111a" stroke-width="1.5"/>
        </svg>
        <div id="tracking-info">
          <h2 id="tracking-heading">Path tracking</h2>
          <div id="tracking-target"></div>
          <div id="tracking-end"></div>
          <div id="tracking-cue"></div>
          <div id="tracking-route"></div>
          <div id="tracking-status"></div>
          <div id="tracking-frames"></div>
        </div>
      </section>
      <section id="generated-text-panel" aria-labelledby="generated-text-heading" hidden>
        <h2 id="generated-text-heading">Generated text</h2>
        <pre id="generated-text" tabindex="0" aria-label="Latest generated text"></pre>
      </section>
    </div>"""

EGO_SCRIPT = r"""
    function steeringLabel(value) {
      if (!Number.isFinite(value)) return '—';
      if (value === 0) return '0 straight';
      const magnitude = Math.abs(value);
      const number = magnitude < .0005 ? '<0.001' : (value < 0 ? '\u2212' : '+') + magnitude.toFixed(3);
      return number + (value < 0 ? ' left' : ' right');
    }

    function lateralLabel(right) {
      if (right === 0) return 'centered';
      const offset = Math.abs(right) < .005 ? '<0.01' : Math.abs(right).toFixed(2);
      return offset + (right < 0 ? ' m left' : ' m right');
    }

    function positionLabel(forward, right) {
      return lateralLabel(right) + ' · ' + Math.abs(forward).toFixed(2)
        + (forward < 0 ? ' m behind' : ' m ahead');
    }

    function navigationCue(plan) {
      if (plan?.frame !== 'model_reference') return '';
      if (plan.source === 'lmdrive.waypoints' && typeof plan.instruction_input === 'string')
        return 'Instruction at prediction · ' + plan.instruction_input;
      if (plan.source !== 'minddrive.path_waypoint') return '';
      const options = [null, 'Turn left', 'Turn right', 'Go straight', 'Follow lane',
                       'Change lane left', 'Change lane right'];
      // MindDrive encodes a negative current command as lane following.
      const current = plan.command_curr === -1 ? 'Follow lane (fallback)' : options[plan.command_curr];
      const next = plan.command_near === -1 ? 'No command' : options[plan.command_near];
      return [current && 'Current command to model · ' + current,
              next && 'Next planner waypoint · ' + next].filter(Boolean).join('\n');
    }

    function updateTracking(plan) {
      const panel = document.getElementById('tracking-panel');
      panel.hidden = !plan;
      document.getElementById('tracking-cue').textContent = navigationCue(plan);
      const end = plan?.path_ego_m?.at(-1);
      document.getElementById('tracking-end').textContent = Number.isFinite(end?.[0]) && Number.isFinite(end?.[1])
        ? 'Path end · ' + positionLabel(end[0], end[1]) : '';
      if (!plan) return;
      const native = plan.frame === 'model_reference';
      // Plot forward up and right across, without moving the origin. LMDrive
      // reflects its raw backward axis before computing the PID aim.
      const path = native ? plan.path_native_m.map(([x, y]) => [plan.axes[1] === 'backward' ? -y : y, x])
                          : plan.path_ego_m;
      const [right, forward] = native ? (plan.aim_native_m || []) : [plan.target_right_m, plan.target_forward_m];
      const target = Number.isFinite(forward) && Number.isFinite(right);
      const targetLabel = document.getElementById('tracking-target');
      if (target) {
        targetLabel.textContent = (native ? 'PID aim · ' : '0.8 s target · ') + positionLabel(forward, right);
      } else targetLabel.textContent = '';
      const route = document.getElementById('tracking-route');
      const status = document.getElementById('tracking-status');
      if (native) {
        route.textContent = 'Model reference (+) · Raw axes ' + plan.axes.join(', ') + ' (m)';
        const terms = plan.steer_terms_before_clip;
        status.textContent = 'PID steering ' + steeringLabel(plan.pid_steer) + (terms
          ? ' · P ' + terms.proportional.toFixed(3) + ' · I ' + terms.integral.toFixed(3)
            + ' · D ' + terms.derivative.toFixed(3) : '');
      } else {
        route.textContent = [
          plan.navigation && 'Route at prediction · ' + plan.navigation,
          Number.isFinite(plan.route_error_m) && 'Current route error ' + plan.route_error_m.toFixed(2) + ' m',
        ].filter(Boolean).join(' · ');
        const labels = [plan.status, plan.navigation_status]
          .filter(Boolean).map(value => value[0].toUpperCase() + value.slice(1).replaceAll('_', ' '));
        if (Number.isFinite(plan.target_speed_mps)) labels.push('Speed target ' + plan.target_speed_mps.toFixed(3) + ' m/s');
        if (plan.brake_reason) labels.push(plan.brake_reason);
        status.textContent = labels.join(' · ');
      }
      document.getElementById('tracking-frames').textContent = [
        Number.isFinite(plan.plan_age_s) && 'Plan age ' + plan.plan_age_s.toFixed(2) + ' s',
        Number.isInteger(plan.prediction_frame) && 'Prediction frame\u00a0' + plan.prediction_frame,
        Number.isInteger(plan.control_frame) && 'Control frame\u00a0' + plan.control_frame,
      ].filter(Boolean).join(' · ');

      const chart = document.getElementById('tracking-chart');
      const hasPath = Array.isArray(path) && path.length >= 2;
      const agent = native ? (plan.source === 'lmdrive.waypoints' ? 'LMDrive · ' : 'MindDrive · ') : '';
      const kind = plan.reused_previous_control ? 'Reused control · Previous path' : 'Predicted path';
      document.getElementById('tracking-heading').textContent = hasPath ? agent + kind + ' · Forward \u2191' : 'Path tracking';
      chart.toggleAttribute('hidden', !hasPath);
      if (!hasPath) return;
      // Equal scale on both axes, with the reference centered horizontally.
      let ahead = 2, behind = 0, side = 1;
      for (const [x, y] of target ? [...path, [forward, right]] : path) {
        ahead = Math.max(ahead, x);
        behind = Math.max(behind, -x);
        side = Math.max(side, Math.abs(y));
      }
      const scale = Math.min(74 / side, 108 / (ahead + behind));
      const base = 118 - behind * scale;
      document.getElementById('tracking-origin').setAttribute('transform', 'translate(84 ' + base + ')');
      document.getElementById('tracking-ego').setAttribute('visibility', native ? 'hidden' : 'visible');
      document.getElementById('tracking-model').setAttribute('visibility', native ? 'visible' : 'hidden');
      document.getElementById('tracking-path').setAttribute('points',
        path.map(([x, y]) => (84 + scale * y).toFixed(2) + ',' + (base - scale * x).toFixed(2)).join(' '));
      const point = document.getElementById('tracking-point');
      point.setAttribute('visibility', target ? 'visible' : 'hidden');
      if (target) {
        point.setAttribute('cx', 84 + scale * right);
        point.setAttribute('cy', base - scale * forward);
      }
    }

    function updateEgoTelemetry(values) {
      for (const name of ['throttle', 'brake', 'steer']) {
        const value = values['applied_' + name];
        const text = typeof value === 'number' && Number.isFinite(value)
          ? value.toFixed(2).replace(/\.?0+$/, '') : '—';
        document.getElementById('ego-' + name).textContent = text === '-0' ? '0' : text;
      }
      document.getElementById('steering-comparison').hidden = !Number.isFinite(values.requested_steer);
      document.getElementById('requested-steer').textContent = steeringLabel(values.requested_steer);
      document.getElementById('applied-steer').textContent = steeringLabel(values.applied_steer);
      updateTracking(values.tracking);
      const text = typeof values.generated_text === 'string' ? values.generated_text : '';
      const source = typeof values.generated_text_source === 'string' ? values.generated_text_source : '';
      const output = document.getElementById('generated-text');
      // Preserve selection and scroll position while the last model output is unchanged.
      if (output.textContent !== text) output.textContent = text;
      document.getElementById('generated-text-panel').hidden = !text.trim();
      document.getElementById('ego-plan').hidden = !text.trim() && !values.tracking;
      document.getElementById('generated-text-heading').textContent = 'Generated text' + (source ? ' · ' + source : '');
    }
"""








def ego_analysis_page(page: str) -> str:
    """Present ego telemetry and smoothly replace the latest decoded preview."""
    page = re.sub(
        r'<section class="panel pcla-sensors-panel">\s*<h2>PCLA RGB sensor inputs</h2>(.*?)</section>',
        r'<details id="vehicle-camera-inputs" class="panel pcla-sensors-panel">'
        r'<summary>Vehicle camera inputs</summary>\1</details>',
        page, count=1, flags=re.DOTALL,
    ).replace("Waiting for AV agent camera frames...", "Waiting for vehicle camera frames...")
    return (page.replace('<div id="metrics"></div>', EGO_HTML)
            .replace("    async function refresh() {",
                     EGO_SCRIPT + PREVIEW_SCRIPT + "\n    async function refreshOnce() {")
            .replace("updateMetrics(state.telemetry || {});", "updateEgoTelemetry(state.telemetry || {});")
            .replace("document.getElementById('overhead-camera').src = state.overhead_png || '';",
                     "updatePreviewImage(document.getElementById('overhead-camera'), state.overhead_png);")
            .replace("if (view.png && nodes.image.src !== view.png) nodes.image.src = view.png;",
                     "updatePreviewImage(nodes.image, view.png);")
            .replace("    refresh();\n    setInterval(refresh, 250);", PREVIEW_REFRESH_SCRIPT))
