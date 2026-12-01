"""METS-R-authoritative transit rendering and an optional Scenic step driver.

Unlike the two-way co-simulation utility, this adapter never registers co-sim
roads or writes CARLA transforms back to METS-R. CARLA actors are display-only.
Imports of CARLA and Scenic stay inside live setup so preview/tests need neither.
"""
from __future__ import annotations

import math
import base64
import queue
import threading
from pathlib import Path


def _records(response):
    if not isinstance(response, dict) or response.get("status", "ok") != "ok":
        raise RuntimeError(f"METS-R rejected the visualization query: {response}")
    records = response.get("data", [])
    if not isinstance(records, list):
        raise RuntimeError("METS-R visualization query did not return a data list")
    return records


class TransitMirror:
    """Mirror buses and bounded waiting queues without acquiring vehicle control."""

    def __init__(self, client, world, *, carla_module=None, helpers=None,
                 timestep=0.1, waiting_passengers=False, max_passengers_per_stop=12,
                 max_passengers=120, bus_blueprint=None, refresh_interval_seconds=5,
                 camera_mode="follow"):
        if not math.isfinite(timestep) or not 0 < timestep <= 0.1:
            raise ValueError("CARLA rendering timestep must be positive and at most 0.1 s")
        if not math.isfinite(refresh_interval_seconds) or refresh_interval_seconds < timestep:
            raise ValueError("Refresh interval must be finite and at least one simulator tick")
        if max_passengers_per_stop < 0 or max_passengers < 0:
            raise ValueError("Passenger display limits must be nonnegative")
        if camera_mode not in {"follow", "fixed"}:
            raise ValueError("Camera mode must be 'follow' or 'fixed'")
        if carla_module is None:
            import carla as carla_module
        if helpers is None:
            from utils import carla_util as helpers
        self.client, self.world = client, world
        self.carla, self.helpers = carla_module, helpers
        self.timestep = timestep
        self.refresh_ticks = max(1, round(refresh_interval_seconds / timestep))
        self.refresh_interval_seconds = self.refresh_ticks * timestep
        self.waiting_passengers = waiting_passengers
        self.max_per_stop, self.max_passengers = max_passengers_per_stop, max_passengers
        self.bus_blueprint = self._choose_blueprint(bus_blueprint)
        self.actors, self.passengers = {}, {}
        self.available_bus_ids = set()
        self.selected_vehicle = None
        self.camera_mode = camera_mode
        self.queue_spacing = 0.8
        self.bus_records, self.stops = [], []
        self.warnings = []
        self._closed = False
        self._overview_initialized = False
        self._overview_transform = None
        self._lock = threading.RLock()
        self.sensor_panel = None
        self.bus_cameras = None
        self._preview_lock = threading.Lock()
        self._preview_cache = None
        self._bus_preview_cache = {}
        # CARLA returns a value object on each call; Boost WorldSettings objects
        # need not support Python copy/pickle protocols.
        self._old_settings = world.get_settings()
        settings = world.get_settings()
        settings.synchronous_mode = True
        settings.fixed_delta_seconds = timestep
        settings.no_rendering_mode = False
        # A mirror has no physical integration, but match CARLA's substep bound.
        if hasattr(settings, "max_substep_delta_time"):
            settings.max_substeps = max(1, math.ceil(timestep / settings.max_substep_delta_time))
        world.apply_settings(settings)

    def enable_camera(self):
        """Use the same RGB sensor owner as TRACR Demo4/Scenic dashboard, without LiDAR."""
        from utils.cosim_support import CarlaSensorPanel, CarlaSurroundCameras
        self.sensor_panel = CarlaSensorPanel(
            self.world, self.carla,
            lambda actor: self.helpers.destroy_carla_actor(actor, disable_autopilot=False),
            vehicle_camera_enabled=False, lidar_enabled=False, camera_sensor_tick=self.timestep,
        )
        self.bus_cameras = CarlaSurroundCameras(
            self.world, self.carla,
            lambda actor: self.helpers.destroy_carla_actor(actor, disable_autopilot=False),
            camera_sensor_tick=self.timestep,
        )

    def camera_preview(self, after=None):
        """Read the latest immutable callback; never tick or wait on service.lock.

        JPEG encoding and decoded-image replacement use Scenic dashboard's preview helpers.
        Cache one encoded frame per view. The cursor also includes bus selection
        and each sensor's frame, since GPU callbacks can arrive independently.
        """
        panel = self.sensor_panel
        snapshot = panel.latest_camera_snapshot if panel is not None else None
        result = {"available": panel is not None and not self._closed, "frame": None,
                  "selected_vehicle": self.selected_vehicle,
                  "camera_mode": self.camera_mode,
                  "bus_cameras": {"generation": 0, "vehicle_id": None, "views": []},
                  "message": "Apply the plan and advance the simulation to receive CARLA frames."}
        if self._closed:
            return result
        generation, vehicle_id, frames, error = (
            self.bus_cameras.snapshot() if self.bus_cameras else (0, None, {}, None)
        )
        views = [{"id": key, "label": label, "frame": frames[key].frame if key in frames else None}
                 for key, label, *_ in self.bus_cameras.VIEWS] if vehicle_id is not None else []
        cursor = (f"{snapshot.frame if snapshot else ''}|{generation}|" +
                  ",".join(f"{view['id']}:{view['frame']}" for view in views))
        result["cursor"] = cursor
        result["bus_cameras"] = {"generation": generation, "vehicle_id": vehicle_id,
                                 "views": views, "error": error}
        from utils.dashboard.preview import encode_preview
        with self._preview_lock:
            if not views:
                self._bus_preview_cache.clear()
            if cursor != after:
                for view in views:
                    frame = frames.get(view["id"])
                    if frame is None:
                        continue
                    cached = self._bus_preview_cache.get(view["id"])
                    if cached is None or cached[0] is not frame:
                        jpeg = encode_preview(frame.pixels)
                        cached = (frame, "data:image/jpeg;base64," + base64.b64encode(jpeg).decode("ascii"))
                        self._bus_preview_cache[view["id"]] = cached
                    view["image"] = cached[1]
        if snapshot is None:
            return result
        result.update(frame=snapshot.frame, timestamp=snapshot.timestamp,
                      message=("CARLA fixed overview; bus selection does not move this camera."
                               if self.camera_mode == "fixed" else
                               "CARLA camera; paused simulation keeps the last frame."))
        if after is not None and str(snapshot.frame) == str(after).split("|", 1)[0]:
            return result
        with self._preview_lock:
            if self._preview_cache is None or self._preview_cache[0] is not snapshot:
                jpeg = encode_preview(snapshot.pixels)
                self._preview_cache = (snapshot, "data:image/jpeg;base64," + base64.b64encode(jpeg).decode("ascii"))
            result["image"] = self._preview_cache[1]
        return result

    def _choose_blueprint(self, requested):
        library = self.world.get_blueprint_library()
        available = {item.id for item in library.filter("vehicle.*")}
        if requested:
            if requested not in available:
                raise ValueError(f"CARLA vehicle blueprint is unavailable: {requested}")
            return requested
        for candidate in ("vehicle.mitsubishi.fusorosa", "vehicle.mercedes.sprinter"):
            if candidate in available:
                return candidate
        if not available:
            raise RuntimeError("CARLA has no vehicle blueprints")
        return sorted(available)[0]

    def _warn(self, message):
        if message not in self.warnings:
            self.warnings.append(message)
        self.warnings = self.warnings[-8:]

    def _display_only(self, actor, *, vehicle=True):
        if vehicle:
            actor.set_autopilot(False)
        actor.set_simulate_physics(False)
        actor.set_target_velocity(self.carla.Vector3D())

    def refresh_buses(self):
        """Query projected poses at a refresh; retire off-road and removed buses."""
        response = self.client.query_bus()
        if response.get("status", "ok") != "ok" or not isinstance(response.get("busIds"), list):
            raise RuntimeError(f"METS-R rejected bus fleet query: {response}")
        identifiers = response.get("busIds", [])
        poses = _records(self.client.query_vehicle(
            id=list(identifiers), private_veh=False, transform_coords=True,
        )) if identifiers else []
        current = {}
        for pose in poses:
            if pose.get("status", "ok") != "ok" or pose.get("onRoad") is False:
                continue
            identifier = pose.get("vehicleId")
            if identifier is None or any(not math.isfinite(float(pose.get(k, float("nan")))) for k in ("x", "y")):
                continue
            current[int(identifier)] = pose
        with self._lock:
            self.available_bus_ids = {int(identifier) for identifier in identifiers}
            for identifier in set(self.actors) - set(current):
                if identifier == self.selected_vehicle and self.bus_cameras:
                    self.bus_cameras.set_vehicle(None)
                self.helpers.destroy_carla_actor(self.actors.pop(identifier))
            for identifier, pose in current.items():
                actor = self.actors.get(identifier)
                if actor is None:
                    actor = self.helpers.spawn_carla_vehicle(
                        self.world, None, identifier, False, pose,
                        public_blueprint=self.bus_blueprint, autopilot=False,
                        ignore_lights_percentage=None,
                    )
                    if actor is None:
                        self._warn(f"Bus {identifier} could not be drawn at its current location")
                        continue
                    self._display_only(actor)
                    self.actors[identifier] = actor
                else:
                    self.helpers.update_carla_vehicle_from_metsr(self.world, actor, pose)
            self.bus_records = list(current.values())
            self._follow_selected()

    def _follow_selected(self):
        actor = self.actors.get(self.selected_vehicle)
        if self.bus_cameras:
            self.bus_cameras.set_vehicle(actor, self.selected_vehicle)
        # Five seconds of native travel arrive in one CARLA display frame.
        # Keep the spectator (a large-map streaming source) at the service area
        # instead of teleporting it along with the selected bus at every batch.
        if self._overview_transform is None:
            positions = ([self.helpers.metsr_to_carla_location(self.world, s["x"], s["y"])
                          for s in self.stops] if self.stops else
                         [a.get_transform().location for a in self.actors.values()])
            if not positions:
                return
            x = sum(p.x for p in positions) / len(positions)
            y = sum(p.y for p in positions) / len(positions)
            span = max(max(p.x for p in positions) - min(p.x for p in positions),
                       max(p.y for p in positions) - min(p.y for p in positions))
            height = max(p.z for p in positions) + max(150, span * 1.2)
            self._overview_transform = self.helpers.set_custom_camera(
                self.world, x=x, y=y, z=height, yaw=-90, pitch=-90,
            )
        if self.sensor_panel is None:
            return
        if actor is not None and self.camera_mode == "follow":
            self.sensor_panel.spawn_overhead_camera(z=90, target_actor=actor)
            self.sensor_panel.overhead_camera_z = 90
            self.sensor_panel.track_target_actor(actor, move_spectator=False)
            self._overview_initialized = False
        elif (self.selected_vehicle is None or self.camera_mode == "fixed") and not self._overview_initialized:
            transform = self._overview_transform
            location = transform.location
            camera = self.sensor_panel.spawn_overhead_camera(x=location.x, y=location.y, z=location.z)
            camera.set_transform(transform)
            self._overview_initialized = True

    def select_vehicle(self, identifier):
        with self._lock:
            if identifier is not None:
                identifier = int(identifier)
                if identifier not in self.available_bus_ids:
                    raise ValueError(f"No METS-R transit bus with ID {identifier}")
            self.selected_vehicle = identifier
            if self.camera_mode == "follow":
                self._overview_initialized = False
            self._follow_selected()

    def _passenger_transform(self, stop, index):
        # Local SUMO coordinates follow the existing CARLA y-axis conversion.
        x = float(stop.get("local_x", stop["x"]))
        y = float(stop.get("local_y", stop["y"]))
        location = self.helpers.metsr_to_carla_location(self.world, x, y, snap=False)
        waypoint = self.world.get_map().get_waypoint(
            location, project_to_road=True, lane_type=self.carla.LaneType.Sidewalk,
        )
        if waypoint is None:
            self._warn(f"Stop {stop['id']} has no CARLA sidewalk; waiting people are hidden there")
            return None
        # Do not silently display a queue on a distant, unrelated sidewalk.
        origin = waypoint.transform.location
        if math.hypot(origin.x - location.x, origin.y - location.y) > 35:
            self._warn(f"Stop {stop['id']} is too far from a CARLA sidewalk")
            return None
        yaw = math.radians(waypoint.transform.rotation.yaw)
        along = (index // 2) * self.queue_spacing
        lateral = (index % 2) * self.queue_spacing
        return self.carla.Transform(
            self.carla.Location(origin.x + along * math.cos(yaw) - lateral * math.sin(yaw),
                                origin.y + along * math.sin(yaw) + lateral * math.cos(yaw),
                                origin.z + 0.8),
            self.carla.Rotation(yaw=waypoint.transform.rotation.yaw + 90),
        )

    def _refresh_passengers(self):
        desired = {}
        budget = self.max_passengers if self.waiting_passengers else 0
        for stop in self.stops:
            count = min(max(0, int(stop.get("bus_waiting", stop.get("waiting", 0)))),
                        self.max_per_stop, budget)
            for index in range(count):
                desired[(str(stop["id"]), index)] = stop
            budget -= count
        for key in set(self.passengers) - set(desired):
            self.helpers.destroy_carla_actor(self.passengers.pop(key), disable_autopilot=False)
        library = self.world.get_blueprint_library()
        blueprints = sorted(library.filter("walker.pedestrian.*"), key=lambda item: item.id)
        if desired and not blueprints:
            self._warn("This CARLA installation has no pedestrian blueprints")
            return
        for key, stop in desired.items():
            transform = self._passenger_transform(stop, key[1])
            if transform is None:
                self.helpers.destroy_carla_actor(self.passengers.pop(key, None), disable_autopilot=False)
                continue
            actor = self.passengers.get(key)
            if actor is not None:
                actor.set_transform(transform)
                continue
            blueprint = blueprints[key[1] % len(blueprints)]
            if blueprint.has_attribute("is_invincible"):
                blueprint.set_attribute("is_invincible", "true")
            actor = self.world.try_spawn_actor(blueprint, transform)
            if actor is not None:
                try:
                    self._display_only(actor, vehicle=False)
                    self.passengers[key] = actor
                except (AttributeError, RuntimeError) as exc:
                    self.helpers.destroy_carla_actor(actor, disable_autopilot=False)
                    self._warn(f"Waiting passenger rendering is unavailable: {exc}")
            else:
                self._warn(f"Some waiting passengers at stop {stop['id']} could not be drawn")

    def on_snapshot(self, state):
        with self._lock:
            stops = list(state.get("stops", []))
            if [(s["x"], s["y"]) for s in stops] != [(s["x"], s["y"]) for s in self.stops]:
                self._overview_initialized = False
                self._overview_transform = None
            self.stops = stops
            if "buses" in state:
                self.available_bus_ids = {int(bus["busId"]) for bus in state["buses"]
                                          if bus.get("busId") is not None}
            self._refresh_passengers()
            self._follow_selected()

    def advance_one(self):
        self.advance_ticks(1)

    def advance_ticks(self, count):
        """Advance a METS-R batch, then render one display-only CARLA frame.

        METS-R retains its 0.1-second integration. CARLA's frame clock is only a
        rendering clock: a five-second refresh must not become a physics timestep.
        """
        if self._closed:
            raise RuntimeError("CARLA transit renderer is closed")
        if isinstance(count, bool) or int(count) != count or not 1 <= count <= self.refresh_ticks:
            raise ValueError("Tick batch must be a positive integer within the refresh interval")
        self.client.tick(int(count), max_wait_seconds=30)
        self.refresh_buses()
        self.world.tick(30.0)

    def state(self):
        with self._lock:
            return {"backend": "Scenic + CARLA", "authority": "METS-R",
                    "selected_vehicle": self.selected_vehicle,
                    "visible_buses": sorted(self.actors), "waiting_people": len(self.passengers),
                    "passenger_limit": self.max_passengers, "bus_blueprint": self.bus_blueprint,
                    "camera_enabled": self.sensor_panel is not None,
                    "camera_mode": self.camera_mode,
                    "refresh_interval_seconds": self.refresh_interval_seconds,
                    "warnings": list(self.warnings)}

    def close(self):
        with self._lock:
            if self._closed:
                return
            self._closed = True
            if self.bus_cameras:
                self.bus_cameras.close()
                self._bus_preview_cache.clear()
            if self.sensor_panel:
                self.sensor_panel.close()
                self._preview_cache = None
            for actor in self.actors.values():
                self.helpers.destroy_carla_actor(actor)
            for actor in self.passengers.values():
                self.helpers.destroy_carla_actor(actor, disable_autopilot=False)
            self.actors.clear()
            self.passengers.clear()
            try:
                self.world.apply_settings(self._old_settings)
            except RuntimeError as exc:
                # A disconnected CARLA server must not block closing METS-R or
                # cleaning up the scoped launch owned by the dashboard.
                self._warn(f"CARLA settings could not be restored: {exc}")


class _StopScenic(Exception):
    pass


class ScenicTransitDriver:
    """Keep one Scenic simulation alive and admit dashboard steps one at a time.

    Scenic's public Simulator/Simulation interface owns the clock. Dashboard
    polling never advances either simulator. Only explicit advance_ticks does.
    """

    def __init__(self, mirror, scenario_file, *, seed=42, startup_timeout=30):
        self.mirror, self.scenario_file, self.seed = mirror, str(scenario_file), seed
        self._requests = queue.Queue()
        self._ready, self._stop = threading.Event(), threading.Event()
        self._error = None
        self._pending = None
        self._remaining_ticks = self._batch_ticks = 0
        self._ticks = 0
        self._thread = threading.Thread(target=self._run, name="transit-scenic", daemon=True)
        self._thread.start()
        if not self._ready.wait(startup_timeout):
            self.close()
            raise TimeoutError("Scenic transit scenario initialization timed out")
        if self._error:
            self.close()
            raise RuntimeError(f"Scenic transit initialization failed: {self._error}") from self._error

    def _run(self):
        simulator = None
        try:
            import scenic
            from scenic.core.simulators import Simulator, Simulation
            from scenic_integration.lifecycle import register_pre_actor_teardown

            driver = self

            class MirrorSimulation(Simulation):
                def setup(self):
                    super().setup()
                    register_pre_actor_teardown(self, driver.mirror.close)
                    driver._ready.set()

                def createObjectInSimulator(self, obj):
                    # The Scenic ego is a scheduling marker, not an extra road vehicle.
                    pass

                def getProperties(self, obj, properties):
                    return {name: getattr(obj, name) for name in properties}

                def executeActions(self, allActions):
                    if any(actions for actions in allActions.values()):
                        raise ValueError("Transit visualization scenarios cannot control vehicle dynamics")

                def step(self):
                    driver._step()

            class MirrorSimulator(Simulator):
                def createSimulation(self, scene, **kwargs):
                    return MirrorSimulation(scene, **kwargs)

            scenic.setDebuggingOptions(verbosity=0)
            # Scenic's documented seed controls Python/NumPy samplers together.
            import random
            import numpy as np
            random.seed(self.seed)
            np.random.seed(self.seed)
            scenario = scenic.scenarioFromFile(self.scenario_file)
            scene, _ = scenario.generate(maxIterations=100)
            if str(scene.params.get("town", "Town12")) != "Town12":
                raise ValueError("The transit visualization scenario must use Town12")
            self.mirror.queue_spacing = float(scene.params.get("queue_spacing", 0.8))
            if not 0.3 <= self.mirror.queue_spacing <= 3:
                raise ValueError("Scenic queue_spacing must be between 0.3 and 3 meters")
            simulator = MirrorSimulator()
            simulator.simulate(scene, maxSteps=None, timestep=self.mirror.timestep,
                               maxIterations=1, enableReplay=False)
            if not self._stop.is_set():
                raise RuntimeError("Scenic scenario ended; start a new dashboard session to continue")
        except _StopScenic:
            pass
        except BaseException as exc:
            self._error = exc
        finally:
            self._ready.set()
            if self._pending:
                self._pending.set()
            if simulator is not None:
                simulator.destroy()
            self.mirror.close()

    def _step(self):
        # Completion is sent upon entry to the NEXT Scenic step: requirements,
        # property updates, and records for the prior step have then all run.
        if self._pending and self._remaining_ticks == 0:
            self._pending.set()
            self._pending = None
        if self._pending is None:
            request = self._requests.get()
            if request is None:
                raise _StopScenic()
            self._batch_ticks, self._pending = request
            self._remaining_ticks = self._batch_ticks
        if self._stop.is_set():
            raise _StopScenic()
        # Scenic keeps its original tick/record resolution. Only the batch end
        # crosses into METS-R/CARLA, avoiding a websocket round trip per tick.
        self._remaining_ticks -= 1
        if self._remaining_ticks == 0:
            self.mirror.advance_ticks(self._batch_ticks)
        self._ticks += 1

    def advance_ticks(self, count):
        if isinstance(count, bool) or int(count) != count or count < 1:
            raise ValueError("Tick count must be a positive integer")
        remaining = int(count)
        while remaining:
            if self._stop.is_set() or self._error or not self._thread.is_alive():
                raise RuntimeError(f"Scenic transit driver stopped: {self._error}")
            completion = threading.Event()
            batch = min(remaining, self.mirror.refresh_ticks)
            self._requests.put((batch, completion))
            if not completion.wait(60):
                self._stop.set()
                self._requests.put(None)
                raise TimeoutError("Scenic/METS-R/CARLA did not complete a synchronized step")
            if self._error:
                raise RuntimeError(f"Scenic transit step failed: {self._error}") from self._error
            remaining -= batch

    def on_snapshot(self, state):
        self.mirror.on_snapshot(state)

    def select_vehicle(self, identifier):
        self.mirror.select_vehicle(identifier)

    def camera_preview(self, after=None):
        return self.mirror.camera_preview(after)

    def state(self):
        return {**self.mirror.state(), "scenic_ticks": self._ticks,
                "scenario": Path(self.scenario_file).name,
                "error": str(self._error) if self._error else None}

    def close(self):
        self._stop.set()
        self._requests.put(None)
        self._thread.join(timeout=35)
        if not self._thread.is_alive():
            self.mirror.close()


def connect_town12(client, *, host="127.0.0.1", port=2000, load_world=False,
                   timestep=0.1, waiting_passengers=False, bus_blueprint=None,
                   max_passengers=120, refresh_interval_seconds=5, camera_mode="follow",
                   load_timeout=300, log=print):
    """Connect to an existing CARLA server; never launches or kills a process."""
    if not math.isfinite(load_timeout) or load_timeout <= 0:
        raise ValueError("CARLA load timeout must be finite and positive")
    try:
        import carla
    except ImportError as exc:
        raise RuntimeError("Install the CARLA Python package matching your CARLA server") from exc
    connection = carla.Client(host, int(port))
    connection.set_timeout(30.0)
    endpoint = f"{host}:{port}"
    # The earlier "Connection established!" message belongs to METS-R. Probe
    # CARLA separately so a network failure is distinct from a slow map reload.
    try:
        version = connection.get_server_version()
    except RuntimeError as exc:
        raise RuntimeError(
            f"CARLA connection check failed at {endpoint} (30 s RPC timeout). "
            f"Check that CARLA is running and this host/port is reachable. {exc}"
        ) from exc
    log(f"CARLA {version} responded at {endpoint}.")
    stage = "loading Town12" if load_world else "reading the existing world"
    try:
        if load_world:
            log(f"Reloading Town12; allowing {load_timeout:g} seconds. "
                "Omit --load-world to reuse an already loaded Town12.")
            # Large map loads need more time than normal RPCs. Never retry a
            # reload automatically: the first request can still be loading.
            connection.set_timeout(float(load_timeout))
            try:
                world = connection.load_world("Town12")
            finally:
                connection.set_timeout(30.0)
        else:
            log("Reading the existing CARLA world without reloading it.")
            world = connection.get_world()
        stage = "reading the map metadata"
        town = world.get_map().name.rsplit("/", 1)[-1]
    except RuntimeError as exc:
        hint = (f"The map-load timeout is {load_timeout:g} s; increase --carla-load-timeout "
                "if needed. If Town12 has finished loading, retry without --load-world."
                if stage == "loading Town12" else
                "CARLA answered the version query, but its world is not ready; "
                "check the CARLA window/log and its streaming connection.")
        raise RuntimeError(f"CARLA at {endpoint} failed while {stage}. {hint} {exc}") from exc
    if town not in {"Town12", "Town12_Opt"}:
        raise ValueError(f"CARLA is running {town}; load Town12 or pass --load-world")
    log(f"CARLA map {town} is ready; configuring the transit renderer.")
    try:
        mirror = TransitMirror(client, world, carla_module=carla, timestep=timestep,
                             refresh_interval_seconds=refresh_interval_seconds,
                             waiting_passengers=waiting_passengers, bus_blueprint=bus_blueprint,
                             max_passengers=max_passengers, camera_mode=camera_mode)
    except RuntimeError as exc:
        raise RuntimeError(f"CARLA at {endpoint} failed while configuring the transit renderer: {exc}") from exc
    try:
        mirror.enable_camera()
        return mirror
    except Exception:
        mirror.close()
        raise
