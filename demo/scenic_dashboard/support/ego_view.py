"""Compact ego-control and generated-text presentation for Scenic dashboard analysis."""

import re

from utils.dashboard.preview import PREVIEW_SCRIPT, PREVIEW_REFRESH_SCRIPT

EGO_CSS = """
  #ego-control-panel > h2 {margin: 0 0 6px; font-size: 12px; color: #dbeafe;}
  #metrics {grid-template-columns: repeat(3, minmax(0, 1fr)); max-height: none; overflow: visible;}
  #metrics .metric-label {white-space: normal;}
  #generated-text-panel {flex: 0 0 auto; padding: 10px 12px; border: 1px solid #303641; border-radius: 6px; background: #151920;}
  #generated-text-panel[hidden] {display: none;}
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
      <h2 id="ego-control-heading">Applied ego controls</h2>
      <div id="metrics" data-ego-controls-version="1">
        <div class="metric"><span class="metric-label">Throttle (0 to 1)</span><span id="ego-throttle" class="metric-value">—</span></div>
        <div class="metric"><span class="metric-label">Brake (0 to 1)</span><span id="ego-brake" class="metric-value">—</span></div>
        <div class="metric" title="CARLA normalized steering command, not a wheel angle in degrees"><span class="metric-label">Steering (−1 to 1)</span><span id="ego-steer" class="metric-value">—</span></div>
      </div>
    </section>
    <section id="generated-text-panel" aria-labelledby="generated-text-heading" hidden>
      <h2 id="generated-text-heading">Generated text</h2>
      <pre id="generated-text" tabindex="0" aria-label="Latest generated text"></pre>
    </section>"""

EGO_SCRIPT = r"""
    function updateEgoTelemetry(values) {
      for (const name of ['throttle', 'brake', 'steer']) {
        const value = values['applied_' + name];
        const text = typeof value === 'number' && Number.isFinite(value)
          ? value.toFixed(2).replace(/\.?0+$/, '') : '—';
        document.getElementById('ego-' + name).textContent = text === '-0' ? '0' : text;
      }
      const text = typeof values.generated_text === 'string' ? values.generated_text : '';
      const source = typeof values.generated_text_source === 'string' ? values.generated_text_source : '';
      const output = document.getElementById('generated-text');
      // Preserve selection and scroll position while the last model output is unchanged.
      if (output.textContent !== text) output.textContent = text;
      document.getElementById('generated-text-panel').hidden = !text.trim();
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
