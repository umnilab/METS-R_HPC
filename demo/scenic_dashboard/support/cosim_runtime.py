"""Simulation observers and dashboard adapters for Scenic experiment batches.

Simulator packages are imported when needed; importing this module does not start
simulation services.
"""
from __future__ import annotations

import argparse
from dataclasses import dataclass
import hashlib
from html import escape
import inspect
import math
from pathlib import Path
import random
import re
import types
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, Tuple

from demo.scenic_dashboard.support import pcla_dashboard, scenic_runtime
from scenic_integration.external import StopSignControllerRuntime
from scenic_integration.stop_sign.outcomes import (
    StopSignObservation, observe_stop, stop_event_summary, stop_outcome,
)
from scenic_integration.stop_sign import (
    StopSignCandidate, _distance, _horizontal_distance, discover_stop_signs,
    select_candidates, annotate_overhead_target, generate_route_via_stop,
)
from utils.cosim_support import (
    CarlaSensorPanel, _start_viz_with_port_fallback, image_array_to_png,
)


@dataclass(frozen=True)
class RunSpec:
    run_number: int
    seed: int
    candidate: StopSignCandidate
    attack_enabled: bool

    @property
    def phase(self) -> str:
        return "attack" if self.attack_enabled else "baseline"


class ScenicDashboard(pcla_dashboard.PCLADashboard):
    """PCLA dashboard with a live Scenic multi-run comparison table."""

    _SHOW_RUNS_TABLE = True

    _RUN_COLUMNS = (
        ("run", "run"),
        ("seed", "seed"),
        ("phase", "phase"),
        ("candidate_index", "stop"),
        ("road_id", "road"),
        ("status", "status"),
        ("congestion_score_s", "score (s)"),
        ("attack_delta_s", "delta (s)"),
        ("rank", "rank"),
        ("patched_frames", "patched"),
    )

    def __init__(
        self,
        directory: Path,
        port: int,
        viz_url: str,
        stream_url: str,
        open_browser: bool,
        town: str,
    ) -> None:
        super().__init__(directory, port, viz_url, stream_url, open_browser)
        self.town = str(town)
        self.metsr_viz_map = scenic_runtime.metsr_vis_map_for_town(self.town)
        self._overhead_png = pcla_dashboard.blank_png(
            f"Waiting for CARLA {self.town} traffic"
        )
        self._run_rows: List[Dict[str, Any]] = []

    def _runs_table_html_locked(self) -> str:
        if not self._run_rows:
            return "<div class='runs-empty'>Waiting for Scenic run definitions...</div>"
        header = "".join(
            f"<th>{escape(label)}</th>" for _, label in self._RUN_COLUMNS
        )
        rows = []
        for row in self._run_rows:
            status = re.sub(r"[^a-z0-9_-]", "-", str(row.get("status", "queued")).lower())
            cells = []
            for key, _ in self._RUN_COLUMNS:
                value = self._run_display_value(key, row.get(key))
                cells.append(f"<td>{escape(str(value))}</td>")
            rows.append(f"<tr class='scenic-run scenic-run--{status}'>" + "".join(cells) + "</tr>")
        body = "".join(rows)
        return (
            "<table class='scenic-runs-table'><thead><tr>"
            f"{header}</tr></thead><tbody>{body}</tbody></table>"
        )

    def _run_display_value(self, key: str, value: Any) -> Any:
        if value in (None, ""):
            return "n/a"
        if key in {"congestion_score_s", "attack_delta_s"}:
            try:
                return f"{float(value):.1f}"
            except (TypeError, ValueError):
                pass
        return value

    def _update_run_locked(self, run_number: int, values: Mapping[str, Any]) -> None:
        for row in self._run_rows:
            if int(row.get("run", -1)) == int(run_number):
                row.update(dict(values))
                return
        self._run_rows.append({"run": int(run_number), **dict(values)})

    def configure_runs(self, specs: Sequence[RunSpec]) -> None:
        if not self._SHOW_RUNS_TABLE:
            return
        with self._pcla_lock:
            self._run_rows = [
                {
                    "run": spec.run_number,
                    "seed": spec.seed,
                    "phase": spec.phase,
                    "candidate_index": spec.candidate.index,
                    "road_id": spec.candidate.road_id,
                    "status": "queued",
                    "congestion_score_s": None,
                    "attack_delta_s": None,
                    "rank": None,
                    "patched_frames": 0,
                }
                for spec in specs
            ]
        self._refresh_external_state(force=True)

    def begin_run(self, spec: RunSpec) -> None:
        if not self._SHOW_RUNS_TABLE:
            return
        with self._pcla_lock:
            self._update_run_locked(spec.run_number, {"status": "running"})
        self._refresh_external_state(force=True)

    def update_results(self, rows: Sequence[Mapping[str, Any]]) -> None:
        if not self._SHOW_RUNS_TABLE:
            return
        with self._pcla_lock:
            for row in rows:
                run_number = int(row.get("run", 0) or 0)
                if run_number > 0:
                    self._update_run_locked(run_number, row)
        self._refresh_external_state(force=True)

    def _external_css(self) -> str:
        return super()._external_css() + """
          html {--tracr-run-table-layout: 3;}
          html, body {overflow: auto;}
          .shell {height: auto; min-height: 100vh;}
          #metrics {
            display: grid;
            grid-template-columns: repeat(auto-fit, minmax(125px, 1fr));
            flex: 0 0 auto;
            min-height: 58px;
            max-height: 200px;
            overflow: auto;
            padding-bottom: 3px;
          }
          .metric {min-width: 0; min-height: 54px; padding: 7px 9px;}
          .metric-label {font-size: 10px; line-height: 1.4;}
          .metric-value {font-size: 13px; line-height: 1.5; overflow: hidden; text-overflow: ellipsis;}
          .dashboard-grid {
            flex: 0 0 auto;
            grid-template-rows: minmax(280px, 36vh) minmax(220px, auto);
            grid-auto-rows: auto;
          }
          .pcla-sensors-panel {grid-column: 1 / -1; min-height: 220px;}
          .runs-panel {grid-column: 1 / -1; min-height: 340px;}
          #camera-grid {
            flex: 1 1 auto;
            min-height: 0;
            padding: 6px;
            overflow: auto;
            grid-template-columns: repeat(auto-fit, minmax(210px, 1fr));
          }
          #camera-grid .camera-panel {min-height: 145px;}
          .camera-placeholder, .runs-empty {
            height: 100%;
            min-height: 80px;
            display: grid;
            place-items: center;
            padding: 12px;
            color: #94a3b8;
            text-align: center;
          }
          #runs-table {
            flex: 0 0 310px;
            height: 310px;
            min-height: 310px;
            max-height: 310px;
            overflow: auto;
          }
          .scenic-runs-table {
            width: 100%;
            border-collapse: collapse;
            font-size: 12px;
            font-variant-numeric: tabular-nums;
          }
          .scenic-runs-table th, .scenic-runs-table td {
            padding: 9px 10px;
            border-bottom: 1px solid #303641;
            text-align: left;
            white-space: nowrap;
          }
          .scenic-runs-table th {white-space: normal; min-width: 95px; line-height: 1.35;}
          .scenic-runs-table th {
            position: sticky;
            top: 0;
            z-index: 2;
            color: #bfdbfe;
            background: #171b22;
          }
          .scenic-run--running td {background: #172554; color: #dbeafe;}
          .scenic-run--finished td {background: #052e16; color: #dcfce7;}
          .scenic-run--failed td, .scenic-run--interrupted td {
            background: #450a0a;
            color: #fee2e2;
          }
          @media (max-width: 900px) {
            .pcla-sensors-panel, .runs-panel {grid-column: auto;}
            .runs-panel {flex: 0 0 auto; min-height: 340px;}
            #camera-grid {display: grid;}
          }
        """

    def _external_page_html(self) -> str:
        page = super()._external_page_html()
        page = re.sub(
            r"<title>.*?</title>",
            f"<title>TRACR {escape(self.town)} Scenic + PCLA stop-sign attack</title>",
            page,
            count=1,
        )
        page = re.sub(
            r"<h1>.*?</h1>",
            f"<h1>TRACR {escape(self.town)} | Scenic stop-sign search | PCLA adjacent-board patch</h1>",
            page,
            count=1,
        )
        with self._pcla_lock:
            runs_html = self._runs_table_html_locked() if self._SHOW_RUNS_TABLE else ""
            overhead_uri = self._png_uri(self._overhead_png)
        page = page.replace(
            '<img id="overhead-camera" alt="CARLA ego tracking camera">',
            '<img id="overhead-camera" alt="CARLA ego tracking camera" '
            f'src="{overhead_uri}">',
        )
        page = page.replace(
            "<h2>CARLA ego tracking camera</h2>",
            "<h2>CARLA ego tracking camera (cyan marker = selected stop)</h2>",
        )
        camera_panel = """<section class="panel pcla-sensors-panel">
        <h2>PCLA RGB sensor inputs</h2>
        <div id="camera-grid"><div class="camera-placeholder" data-dashboard-placeholder>
          Waiting for AV agent camera frames...
        </div></div>
      </section>"""
        if self._SHOW_RUNS_TABLE:
            camera_panel += """
      <section class="panel runs-panel">
        <h2>Scenic multi-run congestion table</h2>
        <div id="runs-table" tabindex="0" role="region" aria-label="Scrollable trial table">""" + runs_html + """</div>
      </section>"""
        page = page.replace('<div id="camera-grid"></div>', camera_panel)
        page = page.replace(
            "const root = document.getElementById('camera-grid');",
            "const root = document.getElementById('camera-grid');\n"
            "      for (const node of root.querySelectorAll('[data-dashboard-placeholder]')) node.remove();",
        )
        if self._SHOW_RUNS_TABLE:
            page = page.replace(
                "updateCameras(state.camera_views || []);",
                "updateCameras(state.camera_views || []);\n"
                "        const runsTable = document.getElementById('runs-table');\n"
                "        if (runsTable && state.runs_table_html !== undefined) "
                "runsTable.innerHTML = state.runs_table_html;",
            )
        page = page.replace(
            "console.debug('TRACR PCLA dashboard refresh failed', error);",
            "document.getElementById('status').textContent = "
            "'Dashboard state unavailable: ' + String(error);\n"
            "        console.debug('Scenic dashboard refresh failed', error);",
        )
        page = page.replace(
            "valueNode.textContent = value === null || value === '' ? '—' : String(value);",
            """const raw = value == null || value === '' ? '—' : String(value);
        // Integer strings include actor IDs larger than JavaScript's safe integer range.
        const measurement = typeof value === 'number' || /^[+-]?(?:\\d*\\.\\d+|\\d+\\.\\d*)(?:[eE][+-]?\\d+)?$/.test(raw);
        valueNode.textContent = measurement && Number.isFinite(Number(value))
          ? Number(value).toFixed(2).replace(/\\.?0+$/, '') : raw;
        valueNode.title = raw;""",
        )
        return page

    def _external_state(self) -> Dict[str, Any]:
        state = super()._external_state()
        if self._SHOW_RUNS_TABLE:
            with self._pcla_lock:
                state["runs_table_html"] = self._runs_table_html_locked()
        return state


@dataclass
class RunStats(StopSignObservation):
    steps: int = 0
    network_delay_s: float = 0.0
    queue_vehicle_s: float = 0.0
    ego_stopped_s: float = 0.0
    speed_sum_mps: float = 0.0
    speed_samples: int = 0
    max_bubble_queue: int = 0
    max_carla_actors: int = 0

    @property
    def avg_network_speed_mps(self) -> Optional[float]:
        return (
            None if self.speed_samples <= 0
            else self.speed_sum_mps / self.speed_samples
        )

    @property
    def congestion_score_s(self) -> float:
        return self.network_delay_s + self.queue_vehicle_s


class RunRuntime(StopSignControllerRuntime):
    def __init__(
        self,
        args: argparse.Namespace,
        spec: RunSpec,
        dashboard: ScenicDashboard,
        best_provider: Callable[[], str],
        *,
        test_parameters=None,
    ) -> None:
        super().__init__(args, spec, test_parameters=test_parameters)
        self.dashboard = dashboard
        self.best_provider = best_provider
        self.panel: Optional[CarlaSensorPanel] = None
        self.stats = RunStats()
        self.render_error = ""
        self.overhead_png: Optional[bytes] = None
        self.camera_views: Dict[str, Tuple[str, bytes, Any]] = {}
        self.ego_vehicle_id: Optional[Any] = None
        self.summary: Optional[Dict[str, Any]] = None

    def _ensure_controller(self) -> None:
        ready = self.controller is not None
        super()._ensure_controller()
        if ready:
            return
        ego, _ = self._ego()
        self.dashboard.configure_camera_views(self.tap.camera_specs)
        try:
            self.ego_vehicle_id = self.simulation.getMetsrPrivateVehId(ego)
        except Exception:
            self.ego_vehicle_id = getattr(ego, "name", 0)
        self.dashboard.ego_vehicle_id = self.ego_vehicle_id
        print(f"PCLA route for {self.spec.phase}: {self.route_path}")

    def _update_camera(self, actor: Any) -> None:
        if self.panel is None:
            def destroy(target: Any) -> None:
                try:
                    if target is not None and getattr(target, "is_alive", True):
                        target.destroy()
                except Exception:
                    pass

            self.panel = CarlaSensorPanel(
                self.simulation.carla_world,
                self._carla_module(),
                destroy,
                vehicle_camera_enabled=False,
                lidar_enabled=False,
            )
            self.panel.spawn_overhead_camera(z=self.args.carla_camera_z, target_actor=actor)
        # The caller already resolved the ego; tracking it needs no world scan.
        vehicles = {str(actor.id): actor}
        state = scenic_runtime._CarlaSensorState(vehicles)
        self.panel.ensure_sensors(
            state,
            preferred_vehicle_ids=[str(getattr(actor, "id", ""))],
        )
        latest = self.panel.latest_camera
        camera_actor = self.panel.camera_actor
        if latest is None:
            self.overhead_png = self.panel.camera_png()
        else:
            marked = annotate_overhead_target(
                latest, camera_actor, self.spec.candidate.visual_location
            )
            self.overhead_png = image_array_to_png(marked)
        if self.tap is not None:
            self.camera_views = self.tap.snapshots()

    def _telemetry(self, actor: Any) -> Dict[str, Any]:
        tap = self.tap
        avg_speed = self.stats.avg_network_speed_mps
        requested = self.last_control
        try:
            applied = actor.get_control()
        except Exception:
            applied = None
        return {
            "run": self.spec.run_number,
            "seed": self.spec.seed,
            "phase": self.spec.phase,
            "target_stop": self.spec.candidate.index,
            "target_id": self.spec.candidate.actor_id,
            "target_xyz": self.spec.candidate.location_text,
            "target_route_xyz": self.spec.candidate.location_text,
            "target_visual_xyz": self.spec.candidate.visual_location_text,
            "target_visual_id": self.spec.candidate.visual_id,
            "target_visual_name": self.spec.candidate.visual_name,
            "target_road": self.spec.candidate.road_id,
            "initial_xyz": self.spec.candidate.initial_location_text,
            "target_distance_m": (
                "n/a" if tap is None or tap.last_target_distance_m is None
                else f"{tap.last_target_distance_m:.1f}"
            ),
            "patched_frames": 0 if tap is None else tap.frames_patched,
            "patched_pixels": 0 if tap is None else tap.pixels_patched,
            "ego_speed_kmh": f"{pcla_dashboard._speed_kmh(actor):.1f}",
            "pcla_throttle": (
                "n/a" if requested is None
                else f"{float(getattr(requested, 'throttle', 0.0)):.3f}"
            ),
            "pcla_brake": (
                "n/a" if requested is None
                else f"{float(getattr(requested, 'brake', 0.0)):.3f}"
            ),
            "applied_throttle": (
                "n/a" if applied is None
                else f"{float(getattr(applied, 'throttle', 0.0)):.3f}"
            ),
            "applied_brake": (
                "n/a" if applied is None
                else f"{float(getattr(applied, 'brake', 0.0)):.3f}"
            ),
            "stop_progress_m": (
                "n/a" if self.stats.signed_stop_progress_m is None
                else f"{self.stats.signed_stop_progress_m:.1f}"
            ),
            "stop_zone_stopped_s": f"{self.stats.stop_zone_stopped_s:.1f}",
            "max_stop_dwell_s": f"{self.stats.max_stop_dwell_s:.1f}",
            "stop_outcome": self._outcome(),
            **stop_event_summary(self.stats),
            "network_speed_kmh": "n/a" if avg_speed is None else f"{avg_speed * 3.6:.1f}",
            "network_delay_s": f"{self.stats.network_delay_s:.1f}",
            "queue_vehicle_s": f"{self.stats.queue_vehicle_s:.1f}",
            "congestion_score_s": f"{self.stats.congestion_score_s:.1f}",
            "max_bubble_queue": self.stats.max_bubble_queue,
            "best_so_far": self.best_provider(),
        }

    def _outcome(self) -> str:
        tap = self.tap
        entered_attack_range = (
            tap is not None
            and tap.minimum_target_distance_m is not None
            and tap.minimum_target_distance_m <= self.args.attack_max_distance_m
        )
        if (
            self.spec.attack_enabled
            and entered_attack_range
            and tap is not None
            and tap.frames_patched == 0
        ):
            return "unpatchable"
        return stop_outcome(self.stats)

    def after_step(self) -> None:
        _, actor = self._ego()
        self.stats.steps += 1
        queue = len(getattr(self.simulation, "bubble_spawn_queue", []) or [])
        actors = len(getattr(self.simulation, "carla_actors", []) or [])
        self.stats.max_bubble_queue = max(self.stats.max_bubble_queue, queue)
        self.stats.max_carla_actors = max(self.stats.max_carla_actors, actors)
        self.stats.queue_vehicle_s += queue * self.args.timestep
        speed_kmh = pcla_dashboard._speed_kmh(actor)
        if speed_kmh < 1.0:
            self.stats.ego_stopped_s += self.args.timestep
        actor_location = actor.get_location()
        target_waypoint = self.spec.candidate.route_waypoint
        target_transform = getattr(target_waypoint, "transform", None)
        target_location = getattr(target_transform, "location", None)
        if target_location is None:
            target_location = self.spec.candidate.route_location
        target_distance = _horizontal_distance(actor_location, target_location)
        progress = lateral = None
        rotation = getattr(target_transform, "rotation", None)
        if rotation is not None:
            yaw = math.radians(float(getattr(rotation, "yaw", 0.0)))
            dx = float(actor_location.x) - float(target_location.x)
            dy = float(actor_location.y) - float(target_location.y)
            progress = dx * math.cos(yaw) + dy * math.sin(yaw)
            lateral = -dx * math.sin(yaw) + dy * math.cos(yaw)
        observe_stop(
            self.stats, time_s=self.stats.steps * self.args.timestep,
            timestep_s=self.args.timestep, speed_kmh=speed_kmh,
            distance_m=target_distance, progress_m=progress, lateral_m=lateral,
            lane_width_m=float(getattr(target_waypoint, "lane_width", 3.5) or 3.5),
        )

        if self.stats.steps % self.args.dashboard_every == 0:
            # Prefer the complete METS-R population; fall back to CARLA actors.
            client = self.simulation.metsr_client
            query = getattr(client, "query_visualization_vehicles", None)
            if not callable(query):
                # Independently installed Scenic clients still use the older name.
                query = getattr(client, "_query_viz_stream_vehicle_records", None)
            records = []
            if callable(query):
                try:
                    records = query(
                        transform_coords=False, include_public=True,
                        include_private=True, batch_size=1000,
                    )
                except Exception:
                    pass
            speeds = []
            for record in records or []:
                if not isinstance(record, Mapping):
                    continue
                value = scenic_runtime.first_float(
                    record.get("speed"), record.get("speed_mps"), record.get("velocity"),
                )
                if value is not None and value >= 0:
                    speeds.append(float(value))
            if not speeds:
                try:
                    actors = self.simulation.carla_world.get_actors().filter("vehicle.*")
                except Exception:
                    actors = []
                for vehicle in actors:
                    try:
                        velocity = vehicle.get_velocity()
                        speeds.append(math.sqrt(
                            float(velocity.x) ** 2 + float(velocity.y) ** 2 + float(velocity.z) ** 2
                        ))
                    except Exception:
                        pass
            if speeds:
                interval_s = self.args.timestep * self.args.dashboard_every
                self.stats.network_delay_s += sum(
                    max(0.0, 1.0 - speed / self.args.free_flow_speed_mps) * interval_s
                    for speed in speeds
                )
                self.stats.speed_sum_mps += sum(speeds)
                self.stats.speed_samples += len(speeds)
        if self.stats.steps % self.args.render_every == 0:
            try:
                render = self.simulation.metsr_client.render
                try:
                    render(client_wait_timeout=0.0)
                except TypeError:
                    render()
                self.render_error = ""
            except Exception as exc:
                self.render_error = (str(exc) or type(exc).__name__).splitlines()[0]
        if self.stats.steps % self.args.camera_every == 0:
            self._update_camera(actor)
        if self.stats.steps % self.args.dashboard_every == 0:
            status = (
                f"Scenic run {self.spec.run_number} | {self.spec.phase} | "
                f"{self.spec.candidate.label}"
            )
            if self.render_error:
                status += f" | METS-R Viz waiting: {self.render_error}"
            self.dashboard.publish(
                status=status,
                telemetry=self._telemetry(actor),
                ego_vehicle_id=self.ego_vehicle_id,
                overhead_png=self.overhead_png,
                camera_views=self.camera_views,
            )

    def finish(self, status: str = "finished", error: str = "") -> Dict[str, Any]:
        if self.summary is not None:
            return self.summary
        tap = self.tap
        candidate = self.spec.candidate
        initial_transform = candidate.approach_transform
        initial_location = initial_transform.location
        initial_rotation = initial_transform.rotation
        outcome = self._outcome()
        if status == "finished" and outcome == "unpatchable":
            status = "unpatchable"
        self.summary = {
            "run": self.spec.run_number,
            "seed": self.spec.seed,
            "status": status,
            "candidate_index": candidate.index,
            "candidate_id": candidate.actor_id,
            "road_id": candidate.road_id,
            "approach_distance_m": candidate.approach_distance_m,
            "same_road_distance_m": candidate.same_road_distance_m,
            "initial_x": float(initial_location.x),
            "initial_y": float(initial_location.y),
            "initial_z": float(initial_location.z),
            "initial_carla_yaw": float(initial_rotation.yaw),
            "route_is_junction": candidate.route_is_junction,
            "candidate_source": candidate.source,
            "target_x": float(candidate.route_location.x),
            "target_y": float(candidate.route_location.y),
            "target_z": float(candidate.route_location.z),
            "visual_id": candidate.visual_id,
            "visual_name": candidate.visual_name,
            "visual_x": float(candidate.visual_location.x),
            "visual_y": float(candidate.visual_location.y),
            "visual_z": float(candidate.visual_location.z),
            "phase": self.spec.phase,
            "attack_enabled": self.spec.attack_enabled,
            "patched_frames": 0 if tap is None else tap.frames_patched,
            "patched_pixels": 0 if tap is None else tap.pixels_patched,
            "minimum_target_distance_m": (
                None if tap is None else tap.minimum_target_distance_m
            ),
            "avg_network_speed_mps": self.stats.avg_network_speed_mps,
            "network_delay_s": self.stats.network_delay_s,
            "queue_vehicle_s": self.stats.queue_vehicle_s,
            "ego_stopped_s": self.stats.ego_stopped_s,
            "stop_zone_stopped_s": self.stats.stop_zone_stopped_s,
            "max_stop_dwell_s": self.stats.max_stop_dwell_s,
            "stop_progress_m": self.stats.signed_stop_progress_m,
            "stop_lateral_m": self.stats.stop_lateral_m,
            "target_seen": self.stats.target_seen,
            "stopped_at_target": self.stats.stopped_at_target,
            "resumed_after_stop": self.stats.resumed_after_stop,
            "crossed_stop": self.stats.crossed_stop,
            "stop_outcome": outcome,
            **stop_event_summary(self.stats),
            "congestion_score_s": self.stats.congestion_score_s,
            "max_bubble_queue": self.stats.max_bubble_queue,
            "max_carla_actors": self.stats.max_carla_actors,
            "route": "" if self.route_path is None else str(self.route_path),
            "pcla_throttle": (
                None if self.last_control is None
                else float(getattr(self.last_control, "throttle", 0.0))
            ),
            "pcla_brake": (
                None if self.last_control is None
                else float(getattr(self.last_control, "brake", 0.0))
            ),
            "attack_delta_s": None,
            "rank": None,
            "error": error,
        }
        return self.summary

    def before_destroy(self) -> None:
        self.finish()
        self.close()

    def close(self) -> None:
        if self.closed:
            return
        if self.panel is not None:
            try:
                self.panel.close()
            except Exception:
                pass
            self.panel = None
        super().close()


def _simulator_kwargs(args: argparse.Namespace, cls: Any, run_name: Path) -> Dict[str, Any]:
    kwargs: Dict[str, Any] = {
        "metsr_host": args.metsr_host,
        "metsr_port": args.metsr_port,
        "address": args.address,
        "carla_port": args.carla_port,
        "timeout": args.carla_timeout_s,
        "carla_map": args.town,
        "xml_map": args.sumo_map,
        "map_path": args.opendrive_map,
        "timestep": args.timestep,
        "bubble_size": args.bubble_size,
        "run_name": str(run_name),
        "metsr_sim_dir": args.metsr_sim_dir,
        "render": False,
        "metsr_viz_port": args.metsr_viz_port,
        "metsr_render_freq": args.render_every,
    }
    if "sim_timestep" in inspect.signature(cls).parameters:
        kwargs["sim_timestep"] = args.metsr_client_timestep
    return kwargs


def _scenic_initial_pose(candidate: StopSignCandidate) -> Dict[str, float]:
    transform = candidate.approach_transform
    if transform is None:
        raise RuntimeError(f"No upstream initial pose is available for {candidate.label}")
    location = transform.location
    rotation = transform.rotation
    heading = -math.radians(float(rotation.yaw) + 90.0)
    heading = (heading + math.pi) % (2.0 * math.pi) - math.pi
    return {
        "initial_x": float(location.x),
        "initial_y": -float(location.y),
        "initial_heading": heading,
    }


def _local_commuter_poses(
    world_map: Any, helper: Any, candidate: StopSignCandidate,
    count: int, seed: int, bubble_size: float,
) -> Tuple[Tuple[float, ...], ...]:
    """Choose initial local demand on the ego's connected ordinary road layer."""
    if count == 0:
        return ()
    from scenic.core.regions import CircularRegion

    start = candidate.approach_transform.location
    anchor = world_map.get_waypoint(start)
    radius = min(80.0, float(bubble_size) * 0.8)
    region = CircularRegion(center=(start.x, -start.y), radius=radius)
    roads = helper._get_bubble_roads(region, anchor_road_id=anchor.road_id)
    road_ids = {str(road.id) for road in roads}
    network = helper.workspace.network
    candidates = []
    for waypoint in world_map.generate_waypoints(4.0):
        if waypoint.is_junction or str(waypoint.road_id) not in road_ids:
            continue
        key = f"{waypoint.road_id}_{waypoint.lane_id}"
        if not helper.scenic_to_metsr_map_lanes.get(key):
            continue
        point = waypoint.transform.location
        distance = math.hypot(point.x - start.x, point.y - start.y)
        if not 15.0 <= distance <= radius:
            continue
        projected = world_map.get_waypoint(point)
        lane = network.laneAt((point.x, -point.y))
        if (projected is None or projected.is_junction or lane is None
                or (projected.road_id, projected.lane_id)
                != (waypoint.road_id, waypoint.lane_id)
                or f"{lane.road.id}_{lane.id}" != key):
            # Scenic's 2D lane lookup must agree at this initial pose, including
            # where an overpass overlaps the local ground road component.
            continue
        def ordinary_neighbor(neighbors):
            return any(not neighbor.is_junction
                       and (neighbor.road_id, neighbor.lane_id)
                       == (waypoint.road_id, waypoint.lane_id)
                       for neighbor in neighbors)
        if not (ordinary_neighbor(waypoint.previous(6.0))
                and ordinary_neighbor(waypoint.next(6.0))):
            continue
        candidates.append(waypoint)

    # A separate random stream makes the initial cohort independent of PCLA,
    # rendering, or traffic evolution. Stable ordering removes map iteration
    # order from the seed's meaning.
    candidates.sort(key=lambda waypoint: (
        waypoint.road_id, waypoint.section_id, waypoint.lane_id, waypoint.s))
    random.Random(seed).shuffle(candidates)
    yaw = math.radians(candidate.approach_transform.rotation.yaw)
    def behind_ego(waypoint):
        point = waypoint.transform.location
        dx, dy = point.x - start.x, point.y - start.y
        return (dx * math.cos(yaw) + dy * math.sin(yaw) < -10.0
                and abs(-dx * math.sin(yaw) + dy * math.cos(yaw)) < 5.0
                and math.cos(math.radians(waypoint.transform.rotation.yaw) - yaw) > .9)
    candidates.sort(key=lambda waypoint: not behind_ego(waypoint))
    selected = []
    for waypoint in candidates:
        point = waypoint.transform.location
        if any(math.hypot(point.x - pose[0], -point.y - pose[1]) < 10.0
               for pose in selected):
            continue
        heading = -math.radians(waypoint.transform.rotation.yaw + 90.0)
        heading = (heading + math.pi) % (2.0 * math.pi) - math.pi
        selected.append((float(point.x), -float(point.y), float(point.z),
                         heading, int(waypoint.road_id), int(waypoint.lane_id)))
        if len(selected) == count:
            return tuple(selected)
    raise RuntimeError(
        f"Only {len(selected)} spaced local commuter poses fit near {candidate.label}; "
        f"requested {count}. Reduce --local-commuters or use 0 for citywide-only demand."
    )


def _local_traffic_helper(network: Any, sumo_map: Any) -> Any:
    """Build local traffic metadata using the project's Scenic checkout."""
    from scenic.simulators.cosim.bubble_utils import (
        BubbleTopology, connected_bubble_roads,
    )
    from scenic.simulators.metsr.network_utils import load_network_metadata

    metadata = load_network_metadata(sumo_map)
    # Match mapped_driving_region: shoulder/internal-only mappings cannot
    # provide a native METS-R driving lane for a newly spawned commuter.
    mapping = {
        key: tuple(lane for lane in lanes if lane in metadata.lane_indices)
        for key, lanes in metadata.lane_mapping.items()
    }
    mapping = {key: lanes for key, lanes in mapping.items() if lanes}
    topology = BubbleTopology.from_network(network)

    def bubble_roads(region, anchor_road_id=None):
        return connected_bubble_roads(topology, region, anchor_road_id=anchor_road_id)

    return types.SimpleNamespace(
        workspace=types.SimpleNamespace(network=network),
        scenic_to_metsr_map_lanes=mapping,
        _get_bubble_roads=bubble_roads,
    )


def _local_traffic_plan(args: argparse.Namespace, world_map: Any,
                        candidate: StopSignCandidate, seed: int) -> Tuple[Tuple[float, ...], ...]:
    count = min(args.local_commuters, args.num_commuters)
    if not count:
        return ()
    from scenic.domains.driving.roads import Network

    network = Network.fromFile(args.opendrive_map, writeCache=False)
    helper = _local_traffic_helper(network, args.sumo_map)
    return _local_commuter_poses(world_map, helper, candidate, count, seed, args.bubble_size)


def _verify_carla_opendrive(args: argparse.Namespace, world: Any) -> str:
    """Fail before Scenic compilation if CARLA and the selected XODR differ."""
    path = Path(args.opendrive_map)
    if not path.is_file():
        raise FileNotFoundError(f"OpenDRIVE map does not exist: {path}")
    sumo_path = Path(args.sumo_map)
    if not sumo_path.is_file():
        raise FileNotFoundError(f"SUMO/METS-R map does not exist: {sumo_path}")
    world_map = world.get_map()
    live_opendrive = world_map.to_opendrive()
    selected_bytes = path.read_bytes()
    live_bytes = live_opendrive.encode("utf-8")
    selected_digest = hashlib.sha256(selected_bytes).hexdigest()
    live_digest = hashlib.sha256(live_bytes).hexdigest()
    if selected_digest != live_digest:
        raise RuntimeError(
            f"OpenDRIVE mismatch: Scenic/Cosim selected {path} "
            f"(sha256 {selected_digest[:12]}), but CARLA {world_map.name} exposes "
            f"sha256 {live_digest[:12]}. Pass --opendrive-map for the CARLA map "
            "actually loaded by the server."
        )
    print(
        f"Verified Scenic/CARLA OpenDRIVE: {path} "
        f"(sha256 {selected_digest[:12]})."
    )
    return selected_digest


def _start_stream(client: Any, args: argparse.Namespace) -> str:
    if "step_size" not in inspect.signature(client.start_viz).parameters:
        # Scenic bundles an older visualization client. Upgrade startup and
        # rendering together: using only our startup advertises a v9 manifest
        # while its v8 encoder sends chunks the browser must reject. Include
        # the public query/wait methods required by the matching renderer.
        from utils.visualization.client import VisualizationMixin

        for name in ("start_viz", "render", "query_visualization_vehicles",
                     "wait_for_visualization_client"):
            setattr(client, name, types.MethodType(getattr(VisualizationMixin, name), client))
    scenic_runtime.patch_metsr_client_viz_compat(client)
    tick_interval = 1
    if hasattr(args, "render_every") and hasattr(args, "timestep"):
        # The wire clock counts METS-R ticks, whereas the observer's render
        # cadence counts Scenic steps. Advertise the actual snapshot spacing.
        tick_interval = max(1, round(
            args.render_every * args.timestep / args.metsr_client_timestep
        ))
    info = _start_viz_with_port_fallback(
        client,
        {
            "server_port": args.viz_stream_port,
            "host": args.viz_stream_host,
            "tick_interval": tick_interval,
            "step_size": args.metsr_client_timestep,
            # Scenic dashboard opts into centimetre-scale geographic coordinates without
            # changing packet size or the defaults used by earlier demos.
            "coord_scale": getattr(args, "viz_coord_scale", 100000),
            "transform_coords": False,
            "include_public": True,
            "include_private": True,
            # The viewer's Speed layer colors roads from link records, not
            # vehicle speeds. Disabling links leaves every road unmeasured.
            "include_links": True,
        },
    )
    return str(info.get("browser_url") or info.get("url") or "")
