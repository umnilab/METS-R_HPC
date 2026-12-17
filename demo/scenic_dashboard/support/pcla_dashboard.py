"""Dashboard views for PCLA camera inputs and ego telemetry."""
from __future__ import annotations

from html import escape
import math
from pathlib import Path
import threading
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

from utils.cosim_support import TRACRDashboard, blank_png
from utils.util import METS_R_VIS_PRIVATE_VEHICLE_TYPE, stop_visualization_server


def _camera_label(spec: Mapping[str, Any], index: int) -> str:
    yaw = float(spec.get("yaw", 0.0) or 0.0)
    if abs(abs(yaw) - 180.0) <= 30.0:
        direction = "Rear"
    elif abs(yaw) > 90.0:
        direction = "Rear left" if yaw < 0 else "Rear right"
    elif yaw < -8.0:
        direction = "Front left"
    elif yaw > 8.0:
        direction = "Front right"
    else:
        direction = "Front center"
    return f"PCLA {direction} · {spec.get('id', f'camera_{index + 1}')} · yaw {yaw:g}°"


class PCLADashboard(TRACRDashboard):
    """External dashboard specialized for PCLA's multiple RGB inputs."""

    def __init__(
        self,
        directory: Path,
        port: int,
        viz_url: str,
        stream_url: str,
        open_browser: bool,
    ) -> None:
        super().__init__(
            viz_url=viz_url,
            stream_url=stream_url,
            fullscreen=True,
            local_viz_patch=False,
            metsr_viz_map=9,
            metsr_viz_vehicle_type=METS_R_VIS_PRIVATE_VEHICLE_TYPE,
        )
        self.directory = Path(directory)
        self.port = int(port)
        self.open_browser_flag = bool(open_browser)
        self._pcla_lock = threading.RLock()
        self._camera_views: List[Dict[str, Any]] = [
            {
                "id": "waiting",
                "label": "Waiting for PCLA RGB sensors",
                "png": blank_png("Waiting for the PCLA ego vehicle"),
                "frame": None,
            }
        ]
        self._overhead_png = blank_png("Waiting for CARLA Town06 traffic")
        self._telemetry: Dict[str, Any] = {
            "state": "starting",
            "agent": "tfv6_visiononly",
            "tick": 0,
            "ego_vehicle": "waiting",
        }

    def start(self) -> str:
        return self.display_external(
            directory=str(self.directory),
            port=self.port,
            open_browser=self.open_browser_flag,
        )

    def configure_camera_views(self, specs: Sequence[Mapping[str, Any]]) -> None:
        views = []
        for index, spec in enumerate(specs):
            sensor_id = str(spec.get("id", f"camera_{index + 1}"))
            views.append(
                {
                    "id": sensor_id,
                    "label": _camera_label(spec, index),
                    "png": blank_png(f"Waiting for {sensor_id}"),
                    "frame": None,
                }
            )
        if not views:
            views = [
                {
                    "id": "unavailable",
                    "label": "PCLA RGB inputs unavailable",
                    "png": blank_png("PCLA did not expose an RGB camera sensor"),
                    "frame": None,
                }
            ]
        with self._pcla_lock:
            self._camera_views = views
        self._refresh_external_state(force=True)

    def publish(
        self,
        *,
        status: str,
        telemetry: Mapping[str, Any],
        ego_vehicle_id: Optional[Any] = None,
        overhead_png: Optional[bytes] = None,
        camera_views: Optional[Mapping[str, Tuple[str, bytes, Any]]] = None,
    ) -> None:
        sync_frame = False
        with self._pcla_lock:
            if ego_vehicle_id is not None and str(ego_vehicle_id) != str(self.ego_vehicle_id):
                self.ego_vehicle_id = ego_vehicle_id
                sync_frame = True
            self._status_text = str(status)
            self._telemetry = dict(telemetry)
            if overhead_png:
                self._overhead_png = overhead_png
            if camera_views:
                by_id = {str(row["id"]): row for row in self._camera_views}
                for sensor_id, (label, png, frame) in camera_views.items():
                    row = by_id.get(str(sensor_id))
                    if row is None:
                        row = {"id": str(sensor_id)}
                        self._camera_views.append(row)
                    row.update({"label": str(label), "png": png, "frame": frame})
        if sync_frame:
            self.viz_frame_url = self._metsr_vis_frame_url()
        self._refresh_external_state(force=sync_frame)

    def _external_css(self) -> str:
        return """
          :root {color-scheme: dark;}
          * {box-sizing: border-box;}
          html, body {margin: 0; width: 100%; height: 100%; overflow: hidden; background: #0b0d10;}
          body {font-family: Inter, system-ui, -apple-system, Segoe UI, sans-serif; color: #f8fafc;}
          .shell {height: 100vh; padding: 10px 12px 12px; display: flex; flex-direction: column; gap: 7px;}
          .title-row {display: flex; align-items: baseline; justify-content: space-between; gap: 14px;}
          h1 {font-size: 18px; line-height: 1.1; margin: 0;}
          #status {font-size: 11px; color: #cbd5e1; overflow: hidden; text-overflow: ellipsis; white-space: nowrap;}
          #metrics {display: flex; gap: 6px; min-height: 31px; overflow-x: auto;}
          .metric {min-width: 92px; padding: 4px 7px; border: 1px solid #303641; border-radius: 5px; background: #151920;}
          .metric-label {display: block; color: #94a3b8; font-size: 9px; text-transform: uppercase; letter-spacing: .06em;}
          .metric-value {display: block; color: #f8fafc; font: 600 11px ui-monospace, SFMono-Regular, Consolas, monospace; white-space: nowrap;}
          .dashboard-grid {flex: 1 1 auto; min-height: 0; display: grid; grid-template-columns: repeat(12, minmax(0, 1fr)); grid-template-rows: minmax(0, 3fr) minmax(0, 2fr); gap: 8px;}
          .panel {min-width: 0; min-height: 0; overflow: hidden; border: 1px solid #343a46; border-radius: 6px; background: #11151b; display: flex; flex-direction: column;}
          .panel h2 {flex: 0 0 auto; margin: 0; padding: 5px 7px; font-size: 11px; color: #dbeafe; border-bottom: 1px solid #2b3039; background: #171b22;}
          .panel img {display: block; width: 100%; height: 100%; min-height: 0; object-fit: cover; background: #090b0e;}
          .viz-panel, .overhead-panel {grid-column: span 6;}
          .viz-frame {flex: 1 1 auto; min-height: 0; position: relative;}
          .viz-frame iframe {display: block; width: 100%; height: 100%; border: 0; background: #090b0e;}
          .viz-link {position: absolute; right: 5px; bottom: 4px; padding: 2px 5px; border-radius: 3px; background: rgba(3,7,18,.82); color: #93c5fd; font-size: 9px; text-decoration: none;}
          #camera-grid {grid-column: 1 / -1; min-width: 0; min-height: 0; display: grid; grid-template-columns: repeat(auto-fit, minmax(240px, 1fr)); gap: 8px;}
          .camera-panel {height: 100%;}
          @media (max-width: 900px) {
            html, body {overflow: auto;}
            .shell {height: auto; min-height: 100vh;}
            .dashboard-grid {display: flex; flex-direction: column;}
            .panel {min-height: 42vh;}
            #camera-grid {display: flex; flex-direction: column;}
          }
        """

    def _external_page_html(self) -> str:
        self.viz_frame_url = self._metsr_vis_frame_url()
        frame_url = escape(self.viz_frame_url or self.viz_url)
        return f"""<!doctype html>
<html>
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>TRACR Town06 PCLA Dashboard</title>
  <style>{self._external_css()}</style>
</head>
<body>
  <main class="shell">
    <div class="title-row">
      <h1>TRACR Town06 · PCLA vision-only driving</h1>
      <div id="status">Starting services…</div>
    </div>
    <div id="metrics"></div>
    <div class="dashboard-grid">
      <section class="panel viz-panel">
        <h2>METS-R Viz live traffic</h2>
        <div class="viz-frame">
          <iframe id="metsr-viz-frame" src="{frame_url}" allow="local-network-access; clipboard-read; clipboard-write" referrerpolicy="no-referrer-when-downgrade"></iframe>
          <a id="viz-popout" class="viz-link" href="{frame_url}" target="_blank" rel="noopener">open METS-R Viz</a>
        </div>
      </section>
      <section class="panel overhead-panel">
        <h2>CARLA ego tracking camera</h2>
        <img id="overhead-camera" alt="CARLA ego tracking camera">
      </section>
      <div id="camera-grid"></div>
    </div>
  </main>
  <script>
    const cameraNodes = new Map();
    let egoCenteredPreference = null;

    function applyEgoCenteredPreference() {{
      const frame = document.getElementById('metsr-viz-frame');
      if (egoCenteredPreference === null || !frame || !frame.contentWindow) return;
      const targetOrigin = new URL(frame.getAttribute('src'), window.location.href).origin;
      frame.contentWindow.postMessage({{type: 'tracr-set-ego-centered', enabled: egoCenteredPreference}}, targetOrigin);
    }}
    window.addEventListener('message', function(event) {{
      if (event.source !== window.parent || event.origin !== window.location.origin) return;
      const message = event.data || {{}};
      if (message.type !== 'tracr-set-ego-centered' || typeof message.enabled !== 'boolean') return;
      egoCenteredPreference = message.enabled;
      applyEgoCenteredPreference();
    }});
    document.getElementById('metsr-viz-frame').addEventListener('load', applyEgoCenteredPreference);
    if (window.parent !== window) window.parent.postMessage({{type: 'tracr-analysis-ready'}}, window.location.origin);

    function updateMetrics(values) {{
      const root = document.getElementById('metrics');
      root.replaceChildren();
      for (const [label, value] of Object.entries(values || {{}})) {{
        const card = document.createElement('div');
        card.className = 'metric';
        const labelNode = document.createElement('span');
        labelNode.className = 'metric-label';
        labelNode.textContent = label.replaceAll('_', ' ');
        const valueNode = document.createElement('span');
        valueNode.className = 'metric-value';
        valueNode.textContent = value === null || value === '' ? '—' : String(value);
        card.append(labelNode, valueNode);
        root.appendChild(card);
      }}
    }}

    function updateCameras(views) {{
      const root = document.getElementById('camera-grid');
      const live = new Set();
      for (const view of views || []) {{
        const key = String(view.id || view.label || 'camera');
        live.add(key);
        let nodes = cameraNodes.get(key);
        if (!nodes) {{
          const panel = document.createElement('section');
          panel.className = 'panel camera-panel';
          const heading = document.createElement('h2');
          const image = document.createElement('img');
          image.alt = view.label || key;
          panel.append(heading, image);
          root.appendChild(panel);
          nodes = {{panel, heading, image}};
          cameraNodes.set(key, nodes);
        }}
        nodes.heading.textContent = view.label || key;
        nodes.image.alt = view.label || key;
        if (view.png && nodes.image.src !== view.png) nodes.image.src = view.png;
      }}
      for (const [key, nodes] of cameraNodes.entries()) {{
        if (!live.has(key)) {{
          nodes.panel.remove();
          cameraNodes.delete(key);
        }}
      }}
    }}

    async function refresh() {{
      try {{
        const response = await fetch('state.json?ts=' + Date.now(), {{cache: 'no-store'}});
        if (!response.ok) return;
        const state = await response.json();
        document.getElementById('status').textContent = state.status || 'Running';
        document.getElementById('overhead-camera').src = state.overhead_png || '';
        updateMetrics(state.telemetry || {{}});
        updateCameras(state.camera_views || []);

        const frameUrl = state.metsr_vis_frame_url || state.viz_url || '';
        const frame = document.getElementById('metsr-viz-frame');
        if (frameUrl && frame.getAttribute('src') !== frameUrl) frame.setAttribute('src', frameUrl);
        const popout = document.getElementById('viz-popout');
        if (frameUrl && popout.getAttribute('href') !== frameUrl) popout.setAttribute('href', frameUrl);
        // Restore the parent control before selection can recenter a newly loaded viewer.
        applyEgoCenteredPreference();
        if (state.ego_vehicle_id && frame.contentWindow) {{
          frame.contentWindow.postMessage({{
            type: 'tracr-select-vehicle',
            vehicleId: state.ego_vehicle_id,
            vehicleType: state.metsr_vis_vehicle_type,
            map: state.metsr_vis_map,
            streamURL: state.stream_url,
            VehicleID: state.ego_vehicle_id,
            VehicleType: state.metsr_vis_vehicle_type,
            Map: state.metsr_vis_map,
            StreamURL: state.stream_url,
          }}, '*');
        }}
      }} catch (error) {{
        console.debug('TRACR PCLA dashboard refresh failed', error);
      }}
    }}
    refresh();
    setInterval(refresh, 250);
  </script>
</body>
</html>
"""

    def _external_state(self) -> Dict[str, Any]:
        with self._pcla_lock:
            camera_views = [
                {
                    "id": str(row.get("id", "camera")),
                    "label": str(row.get("label", "PCLA camera")),
                    "png": self._png_uri(row.get("png") or b""),
                    "frame": row.get("frame"),
                }
                for row in self._camera_views
            ]
            return {
                "status": str(self._status_text),
                "telemetry": dict(self._telemetry),
                "overhead_png": self._png_uri(self._overhead_png),
                "camera_views": camera_views,
                "stream_url": self.stream_url,
                "ego_vehicle_id": None if self.ego_vehicle_id is None else str(self.ego_vehicle_id),
                "metsr_vis_vehicle_type": str(self._metsr_vis_selected_vehicle_type()),
                "metsr_vis_map": str(self.metsr_viz_map),
                "metsr_vis_frame_url": self._metsr_vis_frame_url(),
                "viz_url": self.viz_url,
            }

    def stop_external(self) -> None:
        # Do not dynamically import a generic "utils" package here: PCLA agent
        # loading also uses that common top-level module name.
        if self.external_server_thread is None:
            return
        stop_visualization_server(
            self.external_stop_event,
            self.external_server_thread,
            port=self.external_port or self.port,
        )
        self.external_stop_event = None
        self.external_server_thread = None


def _speed_kmh(actor: Optional[Any]) -> float:
    if actor is None:
        return 0.0
    velocity = actor.get_velocity()
    return 3.6 * math.sqrt(velocity.x ** 2 + velocity.y ** 2 + velocity.z ** 2)
