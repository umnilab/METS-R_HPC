"""Let CARLA drive the vehicles on selected METS-R roads.

    import metsr
    from metsr.carla import Carla

    with metsr.launch("town05", cosimulator=Carla(record=["front"]), traffic={"vehicles": 6, "trips_per_hour": 600},
                      record=1, dashboard=True) as session:
        session.advance_seconds(60)

Start the CARLA server first, and install the ``carla`` package of the same
version. CARLA takes one step for each METS-R tick. Vehicles that enter a
shared road become CARLA actors, and METS-R follows their front bumpers.

If a program such as Scenic steps CARLA itself, :class:`CarlaWorld` compares
the two simulators without controlling either.
"""

import hashlib
import math
from pathlib import Path
import queue
import re

from .cosim import CoSimulator
from .errors import CoSimulationError, ConfigurationError, MissingDependencyError
from .panels import Choice, Picture
from .video import Video, find_ffmpeg

# Camera positions from the center of the vehicle, in meters and degrees: forward, up and pitch.
VIEWS = {"front": ("Front camera", 0.6, 1.7, -4.0), "chase": ("Behind the vehicle", -7.0, 3.5, -15.0), "overhead": ("From above", 0.0, 45.0, -90.0)}
WEATHER = ("ClearNoon", "CloudyNoon", "WetNoon", "HardRainNoon", "ClearSunset", "HardRainSunset", "ClearNight", "HardRainNight")
_LIDAR_M, _LIDAR_PIXELS = 50.0, 480
_FRAME_WAIT_S, _LONGEST_STEP_S, _MAP_WAIT_S = 5.0, 0.1, 120.0
_OTHER_NAMES = {"Town10": "Town10HD"}
_LARGE_MAPS = {"Town11", "Town12", "Town13"}  # Vehicles far from the loaded part sleep, and a sensor on one of them ends CARLA 0.9.15.


def _import_carla():
    """Return the carla package and the helpers of METS-R that need it."""
    try:
        import carla
    except ImportError as exc:
        raise MissingDependencyError("The CARLA co-simulation needs the carla package in the version of your server, for example: pip install carla==0.9.15") from exc
    from .utils import carla_util
    return carla, carla_util


class CarlaWorld(CoSimulator):
    """Read a CARLA world that another program steps, see :func:`metsr.cosim.follow`.

    ``vehicles()`` returns the CARLA actors that METS-R knows too, by
    ``(number, private)``. ``opendrive`` is the map file to compare with. By
    default, that is the one beside the SUMO network.
    """

    name = "CARLA"
    telemetry_columns = ("carla_speed_mps", "throttle", "brake", "steer")

    def __init__(self, world, vehicles, *, opendrive=None):
        self._world, self.vehicles, self._opendrive, self._ego = world, vehicles, opendrive, None

    def start(self, link):
        self._carla, self._tools = _import_carla()
        self._session = link.session
        self._map = self._world.get_map()
        self.town = self._map.name.rsplit("/", 1)[-1]

    def step(self, move):
        raise CoSimulationError("CarlaWorld only reads CARLA. Use metsr.carla.Carla to let METS-R step it")

    def clock(self):
        settings, snapshot = self._world.get_settings(), self._world.get_snapshot()
        return {"step_s": settings.fixed_delta_seconds, "waits": bool(settings.synchronous_mode), "time_s": snapshot.timestamp.elapsed_seconds}

    def compare_map(self, network):
        source = Path(self._opendrive or network.with_name(network.name.removesuffix(".net.xml") + ".xodr"))
        if not source.exists():
            source = network.with_name(self.town + ".xodr")
        if not source.exists():
            return None, f"{network.name} has no OpenDRIVE file beside it"
        ours, theirs = source.read_text(encoding="utf-8"), self._map.to_opendrive()
        if ours == theirs or "".join(ours.split()) == "".join(theirs.split()):
            return True, f"{source.name} is the map of {self.town} in CARLA ({hashlib.sha256(source.read_bytes()).hexdigest()[:12]})"
        before, now = _road_lengths(ours), _road_lengths(theirs)
        changed = sum(abs(before[road] - now[road]) > 0.01 for road in before.keys() & now.keys())
        if before and before.keys() == now.keys() and not changed:
            return True, f"{source.name} and {self.town} in CARLA have the same {len(now)} roads. Other parts of the files differ"
        return False, (f"{source.name} is not the map of {self.town} in CARLA: {len(before.keys() ^ now.keys())} roads exist in only one of them, "
                       f"and {changed} have another length. Convert the map of your CARLA version, see docs/carla.md")

    def locate(self, points):
        found = []
        for x, y in points:
            place = self._map.get_waypoint(self._carla.Location(float(x), -float(y), 0.0), project_to_road=True, lane_type=self._carla.LaneType.Driving)
            found.append((place.transform.location.x, -place.transform.location.y))
        return found

    def actors(self):
        places = {}
        for vehicle, actor in self.vehicles().items():
            if actor.is_alive:
                front = self._tools.carla_front_location(actor)
                places[vehicle] = front.x, -front.y
        return places

    def watch(self, vehicle):
        self._ego = vehicle

    def telemetry(self, vehicle):
        actor = self.vehicles()[vehicle]
        control, velocity = actor.get_control(), actor.get_velocity()
        return {"carla_speed_mps": round(velocity.length(), 3), "throttle": round(control.throttle, 3), "brake": round(control.brake, 3), "steer": round(control.steer, 3)}

    def facts(self):
        actor = self.vehicles().get(self._ego) if self._ego else None
        if actor is None or not actor.is_alive:
            return [("CARLA map", self.town)]
        now = self.telemetry(self._ego)
        return [("CARLA map", self.town), ("Speed", f"{now['carla_speed_mps']:.1f} m/s"),
                ("Throttle, brake, steering", f"{now['throttle']:.2f}, {now['brake']:.2f}, {now['steer']:+.2f}")]

    def outcome(self):
        return {"town": self.town}


class Carla(CarlaWorld):
    """A CARLA server as co-simulator, see :meth:`metsr.Simulation.attach_cosimulator`.

    ``roads`` are the METS-R roads that CARLA controls, or ``"all"``. ``town``
    is loaded unless the server shows it already. By default it comes from the
    scenario. ``cameras`` follow the ego vehicle and appear on the dashboard,
    and ``lidar`` adds a view from above of its laser scanner. ``record`` names
    the cameras, or ``"lidar"``, to keep as videos in the run directory.
    ``mirror_all`` also shows the private vehicles that METS-R drives.
    """

    def __init__(self, host="localhost", port=2000, *, town=None, roads="all", cameras=("front", "overhead"), lidar=False, record=(),
                 picture_size=(640, 360), mirror_all=False, traffic_manager_port=8000, seed=0, timeout_s=30.0):
        unknown = set(cameras) - set(VIEWS)
        if unknown:
            raise ConfigurationError(f"Unknown cameras: {', '.join(sorted(unknown))}. Use {', '.join(VIEWS)}")
        missing = set(record) - set(cameras) - ({"lidar"} if lidar else set())
        if missing:
            raise ConfigurationError(f"record= names views that are switched off: {', '.join(sorted(missing))}")
        if record:
            find_ffmpeg()  # Better now than at the first picture.
        self.host, self.port, self.town, self.roads, self.record = host, int(port), town, roads, tuple(record)
        self.picture_size, self.mirror_all, self.traffic_manager_port, self.seed, self.timeout_s = picture_size, mirror_all, traffic_manager_port, seed, timeout_s
        self.pictures = [Picture(name, VIEWS[name][0]) for name in cameras] + ([Picture("lidar", f"LiDAR, {_LIDAR_M:g} m around the vehicle")] if lidar else [])
        self.choices = [Choice("weather", "Weather", WEATHER, self._set_weather)]
        self._client = self._world = self._traffic = self._before = self._ego = self._opendrive = None
        self._sensors, self._videos, self._collisions, self._touching = {}, {}, queue.SimpleQueue(), {}
        self._counts = {"arrived": 0, "returned": 0, "failed": 0, "collisions": 0, "replanned": 0}

    # Connection
    # ----------

    def start(self, link):
        self._carla, self._tools = _import_carla()
        self._session = link.session
        self._client = self._carla.Client(self.host, self.port)
        self._client.set_timeout(self.timeout_s)
        try:
            versions = self._client.get_client_version(), self._client.get_server_version()
        except RuntimeError as exc:
            raise CoSimulationError(f"No CARLA server answered at {self.host}:{self.port}. Start CARLA first. ({exc})") from exc
        if versions[0].split("-")[0] != versions[1].split("-")[0]:
            raise CoSimulationError(f"The carla package is version {versions[0]} and the server {versions[1]}. Install carla=={versions[1]}")
        self.version = versions[1]
        if self._session.step_size > _LONGEST_STEP_S:
            raise ConfigurationError(f"CARLA's physics needs steps of at most {_LONGEST_STEP_S:g} s. Launch with sim_step_size={_LONGEST_STEP_S:g}")
        if self.town is None:
            network = self._session.config.input_files().get("network_file") if self._session.config else None
            if network is None:
                raise ConfigurationError("Give town=, because this session does not know its road network")
            name = Path(network).name.removesuffix(".net.xml")
            self.town = _OTHER_NAMES.get(name, name)
        if self.town in _LARGE_MAPS:
            raise ConfigurationError(f"{self.town} is one of CARLA's large maps, where only vehicles near a hero vehicle move. Let a program that has one, "
                                     "such as Scenic, keep the clock. See metsr.cosim.follow")
        self._world = self._client.get_world()
        if self._world.get_map().name.rsplit("/", 1)[-1] != self.town:
            self._client.set_timeout(max(self.timeout_s, _MAP_WAIT_S))
            self._world = self._client.load_world(self.town)
            self._client.set_timeout(self.timeout_s)
        self._before = self._world.get_settings()
        settings = self._world.get_settings()
        settings.synchronous_mode, settings.fixed_delta_seconds = True, self._session.step_size
        self._world.apply_settings(settings)
        self._traffic = self._client.get_trafficmanager(self.traffic_manager_port)
        self._traffic.set_synchronous_mode(True)
        self._traffic.set_random_device_seed(self.seed)
        self._map = self._world.get_map()
        self._existing = [actor.type_id for actor in self._world.get_actors().filter("vehicle.*")]
        self._claim_roads()

    def _claim_roads(self):
        client = self._session.client
        try:
            self._smooth_handoff = client.query_capabilities().get("smoothCoSimHandoff") is True
        except NotImplementedError:  # Older servers have no capabilities query.
            self._smooth_handoff = False
        every = client.query_road()["roadIds"]
        self._shared = list(every) if self.roads == "all" else list(self.roads)
        unknown = set(self._shared) - set(every)
        if unknown:
            raise ConfigurationError(f"METS-R has no road {', '.join(sorted(unknown)[:5])}")
        self._physical, self._state = set(every), self._tools.CarlaCosimState()
        self._numbers, self._lost = {}, {}
        for road in every:  # The networks keep OpenDRIVE's road numbers. A minus sign stands for lanes with negative numbers.
            if match := re.fullmatch(r"(-?)(\d+)(#\d+)?", road):
                self._numbers.setdefault((int(match[2]), match[1] == "-"), []).append(road)
        refused = self._tools.configure_metsr_cosim_roads(client, self._shared)
        if refused:
            raise CoSimulationError(f"METS-R did not hand over {len(refused)} of {len(self._shared)} roads: {refused[0].get('message')}")

    def restart(self):
        self._client.get_server_version()  # Raises if the server is gone. Otherwise every vehicle would wait for it.
        self.watch(None)
        self._remove_vehicles()
        self._finish_videos()
        self._claim_roads()

    def _finish_videos(self):
        videos, self._videos = self._videos, {}
        for video in videos.values():
            video.close()

    def _remove_vehicles(self):
        state = self._state
        for store in (state.active_vehicles, state.display_vehicles, state.boundary_vehicles):
            for actor in list(store.values()):
                self._tools.destroy_carla_actor(actor)
            store.clear()

    def close(self):
        if self._client is None:
            return
        problems, actions = [], (lambda: self.watch(None), self._remove_vehicles, self._finish_videos, self._stop_traffic_manager,
                                 lambda: self._world.apply_settings(self._before))
        self._client.set_timeout(min(5.0, self.timeout_s))
        try:
            self._client.get_server_version()
        except RuntimeError as exc:  # The vehicles went with the server. Removing them would wait for an answer each time.
            problems, actions = [exc], (self._stop_sensors, self._finish_videos)
        for action in actions:
            try:
                action()
            except AttributeError:
                pass  # The start did not get that far.
            except Exception as exc:
                problems.append(exc)
        self._client = self._world = self._traffic = None
        if problems:
            raise CoSimulationError(f"CARLA was not cleaned up completely: {problems[0]}")

    def _stop_traffic_manager(self):
        """End the thread that steers the vehicles. It ends the process if the world changes under it."""
        traffic = self._traffic.shut_down
        self._client.get_server_version()  # Raises if the server is gone. The shutdown would then end the process, too.
        traffic()

    # Description
    # -----------

    def leftovers(self):
        return self._existing

    def vehicles(self):
        """Return the CARLA actors of the shared vehicles by ``(number, private)``."""
        spaces = self._state.id_spaces
        return {key if isinstance(key, tuple) else (key, spaces.get(key, True)): actor for key, actor in self._state.active_vehicles.items()}

    def facts(self):
        return [("CARLA version", self.version), ("Roads that CARLA controls", len(self._shared)), *super().facts(), ("Trips that ended in CARLA", self._counts["arrived"]),
                ("Smooth handoff to METS-R", "Supported" if self._smooth_handoff else "Not advertised"),
                ("Handed back to METS-R", self._counts["returned"]), ("Trips planned again after another turn", self._counts["replanned"]),
                ("Collisions of the ego vehicle", self._counts["collisions"])]

    def outcome(self):
        return {"version": self.version, "town": self.town, "shared_roads": len(self._shared), "arrived_vehicles": self._counts["arrived"],
                "returned_vehicles": self._counts["returned"], "failed_vehicles": self._counts["failed"], "replanned_trips": self._counts["replanned"],
                "ego_collisions": self._counts["collisions"], "smooth_cosim_handoff": self._smooth_handoff}

    # Steps
    # -----

    def step(self, move):
        client = _Shared(self._session.client, move)
        result = self._tools.step_carla_metsr_cosim(client, self._world, self._traffic, state=self._state, metsr_roads=self._shared, display_all=self.mirror_all)
        self._tools.guide_carla_autopilot(client, self._traffic, self._state, self._physical)
        names, lost = {"REACHED_DEST": "arrived", "RELEASED_TO_METS_R": "returned", "FAILED_TO_ENTER": "failed", "METS_R_MIRROR_FAILED": "failed"}, {}
        for item in result["vehicles"]:
            name = names.get(item["STATUS"])
            if name == "failed":
                self._report_failure(item)
            elif name:
                self._counts[name] += 1
            elif item["STATUS"] == "UNMATCHED":
                lost[item["vehID"]] = self._replan(client, item, self._lost.get(item["vehID"]))
        self._lost = lost  # The vehicles off their METS-R route, with the last road for which this side planned a new one.
        self._look()

    def _replan(self, client, item, tried):
        """Plan the rest of a trip again when CARLA took a turn that is not on the METS-R route.

        The traffic manager keeps to its lane, wherever that leads. Without a
        new route, METS-R would keep the vehicle on the road that it has left.
        Returns the road of the last attempt, because each road gets one.
        """
        number, state = item["vehID"], self._state
        keys = [key for key in (number, (number, True), (number, False)) if key in state.active_vehicles]
        if len(keys) != 1:
            return tried
        actor, destination = state.active_vehicles[keys[0]], state.dest_roads.get(keys[0])
        road = self._road_under(client, actor)
        if road is None or destination is None or road in (item["segmentId"], tried):
            return tried
        private = keys[0][1] if isinstance(keys[0], tuple) else state.id_spaces.get(number, True)
        ahead = [road] if road == destination else client.query_route_between_roads(road, destination)["data"][0].get("segmentIds") or []
        route = [segment for segment in ahead if segment in self._physical]
        if item["segmentId"] in self._physical:
            route = route and [item["segmentId"], *route]
        elif route and road in self._shared:  # METS-R has the vehicle on a connector, which allows one next road only.
            self._tools.teleport_metsr_vehicle_from_carla(client, number, private, actor, segment_id=road)
        if route and client.update_vehicle_route(number, route, private)["data"][0].get("status") == "ok":
            self._counts["replanned"] += 1
        else:
            self._report_failure({**item, "message": f"CARLA drove to road {road}, and METS-R has no route from there to {destination}"})
        return road

    def _road_under(self, client, actor):
        """Return the METS-R road that a CARLA vehicle is on, or None inside junctions."""
        front = self._tools.carla_front_location(actor)
        waypoint = self._map.get_waypoint(front)
        if waypoint is None or waypoint.is_junction:
            return None
        found = self._numbers.get((waypoint.road_id, waypoint.lane_id < 0), [])
        if len(found) > 1:  # METS-R has long roads in parts.
            parts = client.query_centerline(found, lane_index=0, transform_coords=True)["data"]
            found = [min(parts, key=lambda part: min(math.dist((front.x, -front.y), point[:2]) for point in part["centerline"]))["segmentId"]]
        return found[0] if found else None

    def _report_failure(self, item):
        if item["vehID"] not in self._touching:  # A failed vehicle stays in the list. Count it once.
            self._touching[item["vehID"]] = item["STATUS"]
            self._counts["failed"] += 1
            self._session.log("vehicle problem", vehicle=item["vehID"], status=item["STATUS"], reason=item.get("message"))

    # Sensors
    # -------

    def _stop_sensors(self):
        """Stop to listen and return the sensors that still exist. This works without the server."""
        # A sensor attached on the final tick can already be listening before
        # the next world snapshot reports it as alive.
        sensors, self._sensors = [sensor for sensor, _ in self._sensors.values() if sensor.is_alive or sensor.is_listening], {}
        for sensor in sensors:
            sensor.stop()
        return sensors

    def watch(self, vehicle):
        """Move the cameras to a vehicle."""
        super().watch(vehicle)
        for sensor in self._stop_sensors():
            sensor.destroy()
        if vehicle is None:
            return
        actor = self.vehicles()[vehicle]
        for picture in self.pictures:
            self._sensors[picture.name] = self._lidar(actor) if picture.name == "lidar" else self._camera(actor, *VIEWS[picture.name][1:])
        blueprint = self._world.get_blueprint_library().find("sensor.other.collision")
        sensor = self._world.spawn_actor(blueprint, self._carla.Transform(), attach_to=actor)
        sensor.listen(lambda event: self._collisions.put((event.frame, event.other_actor.type_id)))
        self._sensors["collision"] = sensor, None

    def _spawn(self, kind, transform, actor, **attributes):
        blueprint = self._world.get_blueprint_library().find(kind)
        for name, value in attributes.items():
            blueprint.set_attribute(name, str(value))
        sensor, data = self._world.spawn_actor(blueprint, transform, attach_to=actor), queue.Queue()
        sensor.listen(data.put)
        return sensor, data

    def _camera(self, actor, forward, up, pitch):
        carla, (width, height) = self._carla, self.picture_size
        place = carla.Transform(carla.Location(x=forward, z=up), carla.Rotation(pitch=pitch))
        return self._spawn("sensor.camera.rgb", place, actor, image_size_x=width, image_size_y=height, fov=90)

    def _lidar(self, actor):
        turns = 1 / self._session.step_size  # One full turn per step.
        return self._spawn("sensor.lidar.ray_cast", self._carla.Transform(self._carla.Location(z=2.0)), actor, range=_LIDAR_M, channels=32, points_per_second=320_000,
                           rotation_frequency=turns, upper_fov=10, lower_fov=-30)

    def _look(self):
        """Take the newest pictures. Recorded views wait for the picture of this very step."""
        frame, session = self._world.get_snapshot().frame, self._session
        for picture in self.pictures:
            sensor, data = self._sensors.get(picture.name, (None, None))
            if sensor is None:
                continue
            newest = None
            while newest is None or newest.frame < frame:
                try:
                    newest = data.get(timeout=_FRAME_WAIT_S) if picture.name in self.record else data.get_nowait()
                except queue.Empty:
                    break
            if newest is None:
                continue
            pixels = _lidar_pixels(newest) if picture.name == "lidar" else _camera_pixels(newest)
            picture.show(pixels)
            if picture.name in self.record and session.record:
                self._film(picture.name).add(pixels, session.current_tick, session.time, newest.frame)
        while not self._collisions.empty():
            when, other = self._collisions.get()
            if when > self._touching.get(other, -100) + 10:  # One contact reports every frame.
                self._counts["collisions"] += 1
                session.log("collision", vehicle=f"{'private' if self._ego[1] else 'public'} {self._ego[0]}" if self._ego else None, other=other)
            self._touching[other] = when

    def _film(self, name):
        session = self._session
        if name not in self._videos:
            file = f"{name}.mp4" if session.epoch == 0 else f"{name}_epoch_{session.epoch}.mp4"
            self._videos[name] = Video(session.run_dir / "video" / file, session.step_size)
            known = session.record.manifest.get("clocks", {}).get("videos", {})
            session.record.update(clocks={"videos": {**known, file: {"epoch": session.epoch, "start_s": session.time}}})
        return self._videos[name]

    def _set_weather(self, name):
        self._world.set_weather(getattr(self._carla.WeatherParameters, name))
        self._session.log("weather", name=name)


class _Shared:
    """The METS-R client whose tick belongs to the coupled step."""

    def __init__(self, client, move):
        self._client, self._move = client, move

    def __getattr__(self, name):
        return getattr(self._client, name)

    def tick(self, **_):
        self._move()


def _road_lengths(opendrive):
    """Return the length of each road in an OpenDRIVE text."""
    found = {}
    for tag in re.findall(r"<road\s[^>]*>", opendrive):
        values = dict(re.findall(r'(\w+)="([^"]*)"', tag))
        found[values.get("id")] = float(values.get("length", 0))
    return found


def _camera_pixels(image):
    import numpy as np
    return np.frombuffer(image.raw_data, np.uint8).reshape(image.height, image.width, 4)[:, :, 2::-1].copy()


def _lidar_pixels(scan):
    """Draw the points from above, with the vehicle in the middle and driving upwards. Brighter points are higher."""
    import numpy as np
    points = np.frombuffer(scan.raw_data, np.float32).reshape(-1, 4)
    column, row = ((side * _LIDAR_PIXELS / 2).astype(int) for side in (1 + points[:, 1] / _LIDAR_M, 1 - points[:, 0] / _LIDAR_M))
    inside = (column >= 0) & (column < _LIDAR_PIXELS) & (row >= 0) & (row < _LIDAR_PIXELS)
    height = np.clip((points[inside, 2] + 2.0) / 4.0, 0, 1)  # The scanner is 2 m above the road.
    pixels = np.full((_LIDAR_PIXELS, _LIDAR_PIXELS, 3), 18, np.uint8)
    order = np.argsort(height)
    pixels[row[inside][order], column[inside][order]] = (np.array([[40, 90, 150]]) + height[order, None] * np.array([[200, 150, 90]])).astype(np.uint8)
    middle = _LIDAR_PIXELS // 2
    pixels[middle - 4:middle + 5, middle - 2:middle + 3] = 255
    return pixels
