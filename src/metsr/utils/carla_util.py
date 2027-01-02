"""Synchronize vehicle poses and road handoffs between METS-R and CARLA."""

import math
import subprocess
import platform
import time
from dataclasses import dataclass, field

try:
      import carla
except ModuleNotFoundError as exc:
      if exc.name != "carla":
            raise
      carla = None  # Keep command help and geometry-independent helpers usable.


PRIVATE_BLUEPRINT = "vehicle.audi.tt"
# Actor geometry is shared by vehicles spawned from the same blueprint.
_BLUEPRINT_GEOMETRY = {}
# Traffic manager ports by actor ID, for traffic managers that are not on port 8000.
_AUTOPILOT_PORTS = {}


@dataclass
class _ClearingVehicle:
      """Last CARLA attitude and distance driven since the front changed owners."""
      x: float
      y: float
      length: float
      pitch: float
      roll: float
      travelled: float = 0.0

      def advance(self, x, y):
            self.travelled += math.hypot(x - self.x, y - self.y)
            self.x, self.y = x, y
            if self.travelled >= self.length:
                  return None
            # The native pose carries height and yaw, but no pitch or roll.
            t = self.travelled / self.length
            left = 1.0 - t * t * (3.0 - 2.0 * t)
            return self.pitch * left, self.roll * left


@dataclass
class CarlaCosimState:
      # These stores are keyed by visible vehicle ID. If a private and a public
      # vehicle share an ID, the later one uses (ID, isPrivate); see _vehicle_key.
      active_vehicles: dict = field(default_factory=dict)
      display_vehicles: dict = field(default_factory=dict)
      coord_maps: dict = field(default_factory=dict)
      routes: dict = field(default_factory=dict)
      dest_roads: dict = field(default_factory=dict)
      entered: dict = field(default_factory=dict)
      waiting_vehicles: set = field(default_factory=set)
      transition_failures: dict = field(default_factory=dict)
      # Native mirrors are keyed by (visible ID, isPrivate): the two ID spaces
      # can overlap. These actors never send authoritative poses back to METS-R.
      boundary_vehicles: dict = field(default_factory=dict)
      # Last native front and clearance still needed after each handoff.
      clearing: dict = field(default_factory=dict)
      route_points: dict = field(default_factory=dict)
      guided_routes: dict = field(default_factory=dict)
      # isPrivate of the vehicle which holds each visible ID as its key.
      id_spaces: dict = field(default_factory=dict)
      # Queued vehicles which do not fit any lane of their origin road.
      refused_entries: set = field(default_factory=set)
      release_generation: int = 0
      # The initial road configuration precedes the first coupled step.
      takeover_generation: int | None = None


def _vehicle_key(state, veh_id, private_veh):
      """Return the store key of a vehicle, keeping equal private and public IDs apart."""
      qualified = (veh_id, private_veh)
      if qualified in state.active_vehicles or qualified in state.display_vehicles \
                  or state.id_spaces.get(veh_id, private_veh) != private_veh:
            return qualified
      return veh_id


def _track_vehicle(state, store, key, private_veh, actor):
      store[key] = actor
      if not isinstance(key, tuple):
            state.id_spaces[key] = private_veh


def open_carla(config):
      if carla is None:
            raise RuntimeError("Install the carla Python client matching your CARLA server.")
      try:
            client = carla.Client(config.carla_host, config.carla_port)
            client.set_timeout(20.0)
            world = client.load_world(config.carla_map)
      except RuntimeError as exc:
            executable = getattr(config, "carla_dir", None)
            if not executable:
                  raise RuntimeError(
                        f"Could not load {config.carla_map} at {config.carla_host}:{config.carla_port}. "
                        "Start CARLA first or set carla_dir to its executable."
                  ) from exc
            command = [executable, "-carla-server", f"-carla-rpc-port={config.carla_port}",
                       "-windowed", "-ResX=800", "-ResY=600"]
            if platform.system() != "Windows":
                  command.insert(0, "bash")
            subprocess.Popen(command)
            time.sleep(10)
            client = carla.Client(config.carla_host, config.carla_port)
            client.set_timeout(20.0)
            world = client.load_world(config.carla_map)
            time.sleep(5)
      time.sleep(5)

      tm = client.get_trafficmanager(8000)

      settings = world.get_settings()
      settings.synchronous_mode = True
      settings.fixed_delta_seconds = config.sim_step_size
      settings.no_rendering_mode = False
      world.apply_settings(settings)
      tm.set_synchronous_mode(True)

      time.sleep(1)

      return client, tm


def release_carla(client, traffic_manager=None):
      """Leave synchronous mode, or the CARLA server waits for ticks which never come."""
      if traffic_manager is not None:
            traffic_manager.set_synchronous_mode(False)
      world = client.get_world()
      settings = world.get_settings()
      settings.synchronous_mode = False
      settings.fixed_delta_seconds = None
      world.apply_settings(settings)


def set_overlook_camera(world, x=0.0, y=0.0, z=300.0, yaw=-90.0, pitch=-90.0):
      return set_custom_camera(world, x=x, y=y, z=z, yaw=yaw, pitch=pitch)


def set_custom_camera(world, x, y, z, yaw=-90.0, pitch=-90.0, roll=0.0):
      spectator = world.get_spectator()
      transform = carla.Transform()
      transform.location.x = x
      transform.location.y = y
      transform.location.z = z
      transform.rotation.yaw = yaw
      transform.rotation.pitch = pitch
      transform.rotation.roll = roll
      spectator.set_transform(transform)
      return transform


def snap_to_ground(world, location, z_offset=0.5):
      waypoint = world.get_map().get_waypoint(location)
      location.z = waypoint.transform.location.z + z_offset
      return location


def metsr_to_carla_location(world, metsr_x, metsr_y, z=0.0, invert_y=True, snap=True, z_offset=0.5):
      x = float(metsr_x)
      y = -float(metsr_y) if invert_y else float(metsr_y)
      location = carla.Location(x, y, float(z or 0.0))
      if snap:
            location = snap_to_ground(world, location, z_offset=z_offset)
      return location


# METS-R measures bearings from north. CARLA yaw starts on the positive x axis.
def metsr_bearing_to_carla_yaw(bearing):
      return (float(bearing) - 90.0) % 360.0


def metsr_bearing_to_carla_rotation(bearing):
      yaw = metsr_bearing_to_carla_yaw(bearing)
      return carla.Rotation(pitch=0.0, yaw=yaw, roll=0.0), yaw


def get_carla_rotation(vehicle_state):
      return metsr_bearing_to_carla_rotation(vehicle_state.get("bearing", 0.0))


def carla_yaw_to_metsr_bearing(carla_yaw):
      return (float(carla_yaw) + 90.0) % 360.0


def carla_velocity_vector(speed, yaw_degrees):
      speed = float(speed or 0.0)
      yaw_radians = math.radians(float(yaw_degrees))
      return carla.Vector3D(
            x=speed * math.cos(yaw_radians),
            y=speed * math.sin(yaw_radians),
            z=0.0,
      )


# METS-R reports the front bumper, while CARLA transforms refer to the actor origin.
@dataclass(frozen=True)
class VehicleGeometry:
      """Actor-local front at road level and the vehicle's actual length."""
      x: float
      y: float
      length: float

      @classmethod
      def from_actor(cls, actor):
            box = actor.bounding_box
            direction = box.rotation.get_forward_vector()
            return cls(box.location.x + direction.x * box.extent.x,
                       box.location.y + direction.y * box.extent.x,
                       2.0 * box.extent.x)

      def local_front(self):
            # Keep the base elevation, not the vertical centre of the box.
            return carla.Location(self.x, self.y, 0.0)


def blueprint_geometry(world, blueprint_id=PRIVATE_BLUEPRINT):
      """Measure a blueprint once before seeding trips in a synchronous world."""
      if blueprint_id not in _BLUEPRINT_GEOMETRY:
            actor = next(iter(world.get_actors().filter(blueprint_id)), None)
            if actor is not None:
                  _BLUEPRINT_GEOMETRY[blueprint_id] = VehicleGeometry.from_actor(actor)
            else:
                  # CARLA exposes the bounding box on an actor, not its blueprint.
                  # Use an isolated probe, removed before the next physics tick.
                  blueprint = world.get_blueprint_library().find(blueprint_id)
                  probe = world.try_spawn_actor(blueprint, carla.Transform(carla.Location(z=500.0)))
                  if probe is None:
                        raise RuntimeError(f"Cannot measure CARLA blueprint {blueprint_id}")
                  try:
                        _BLUEPRINT_GEOMETRY[blueprint_id] = VehicleGeometry.from_actor(probe)
                  finally:
                        probe.destroy()
      return _BLUEPRINT_GEOMETRY[blueprint_id]


def carla_front_location(actor, transform=None):
      transform = actor.get_transform() if transform is None else transform
      point = VehicleGeometry.from_actor(actor).local_front()
      transform.transform(point)
      return point


def carla_transform_from_front(front, rotation, geometry):
      """Invert the same full rotation, including grade, used for observations."""
      offset = geometry.local_front()
      carla.Transform(carla.Location(), rotation).transform(offset)
      origin = carla.Location(front.x - offset.x, front.y - offset.y, front.z - offset.z)
      return carla.Transform(origin, rotation)


def carla_observation(actor, speed=None):
      transform = actor.get_transform()
      front = carla_front_location(actor, transform)
      if speed is None:
            velocity = actor.get_velocity()
            speed = math.sqrt(velocity.x ** 2 + velocity.y ** 2 + velocity.z ** 2)
      return dict(x=front.x, y=-front.y, z=front.z,
                  bearing=carla_yaw_to_metsr_bearing(transform.rotation.yaw),
                  speed=speed, pos_ref="frontBumper")


def initialize_metsr_vehicle_from_carla(metsr, veh_id, actor, destination_road_id,
                                        segment_id=None, connector_path_id=None):
      """Create a METS-R trip from an existing CARLA vehicle in local metres."""
      return metsr.initialize_cosim_vehicle(
            vehID=veh_id, private_veh=True, destination_road_id=destination_road_id,
            length=VehicleGeometry.from_actor(actor).length, transform_coords=True,
            segment_id=segment_id, connector_path_id=connector_path_id,
            **carla_observation(actor),
      )


def _transition_result(veh_id, status, record=None):
      result = {"vehID": veh_id, "STATUS": status}
      if isinstance(record, dict):
            for key in (
                  "errorCode",
                  "message",
                  "segmentId",
                  "segmentType",
                  "observedSegmentId",
                  "connectorId",
                  "connectorPathId",
                  "internalEdgeIds",
                  "laneIndex",
                  "pos_ref",
                  "segmentResolution",
                  "segmentRetained",
                  "segmentAuthoritative",
                  "segmentInferred",
                  "laneInferred",
                  "lateralError",
                  "headingError",
                  "endpointOvershoot",
                  "distanceToSegmentEnd",
                  "controlMode",
                  "releasedFromCoSim",
                  "warnings",
            ):
                  if key in record:
                        result[key] = record[key]
      return result


def _road_id_matches(road_id, road_ids):
      road_values = set(road_ids or [])
      return road_id in road_values or str(road_id) in road_values


def is_location_on_carla_roads(world, x, y, road_ids, lane_type=None):
      lane_type = lane_type or carla.LaneType.Driving
      waypoint = world.get_map().get_waypoint(
            carla.Location(float(x), float(y)),
            project_to_road=True,
            lane_type=lane_type,
      )
      if not road_ids:
            return waypoint is not None
      return waypoint is not None and _road_id_matches(waypoint.road_id, road_ids)


def is_in_carla_submap(world, x, y, carla_roads):
      return is_location_on_carla_roads(world, x, y, carla_roads)


def get_distance(x1, y1, x2, y2):
      return math.hypot(float(x1) - float(x2), float(y1) - float(y2))


def _remember_autopilot_port(actor, traffic_manager):
      """Note a traffic manager that does not listen on CARLA's default port 8000."""
      get_port = getattr(traffic_manager, "get_port", None)
      port = get_port() if get_port else None
      if isinstance(port, int) and port != 8000:
            _AUTOPILOT_PORTS[actor.id] = port


def _set_autopilot(actor, enabled):
      """Switch the autopilot in the traffic manager that the actor was spawned with.

      Without a port, CARLA starts one more traffic manager on port 8000. It
      runs on its own clock and ignores the settings of the first one.
      """
      port = _AUTOPILOT_PORTS.get(getattr(actor, "id", None))
      if port is None:
            actor.set_autopilot(enabled)
      else:
            actor.set_autopilot(enabled, port)


def spawn_carla_vehicle(
      world,
      traffic_manager,
      veh_id,
      private_veh,
      vehicle_state,
      actor_store=None,
      private_blueprint=PRIVATE_BLUEPRINT,
      public_blueprint="vehicle.tesla.model3",
      autopilot=True,
      ignore_lights_percentage=100,
      verbose=False,
      *,
      handoff=False,
):
      rotation, yaw = get_carla_rotation(vehicle_state)
      z = vehicle_state.get("z")
      has_height = z is not None and math.isfinite(z)
      location = metsr_to_carla_location(world, vehicle_state["x"], vehicle_state["y"], z=z if has_height else 0.0)
      blueprint_id = private_blueprint if private_veh else public_blueprint
      blueprint = world.get_blueprint_library().find(blueprint_id)
      geometry = _BLUEPRINT_GEOMETRY.get(blueprint_id)
      if geometry is None:
            length = float(vehicle_state.get("vehicleLength") or 0.0)
            geometry = VehicleGeometry(length / 2, 0.0, length)
      spawn_point = carla_transform_from_front(location, rotation, geometry)
      actor = world.try_spawn_actor(blueprint, spawn_point)
      if actor is None:
            if verbose:
                  print(
                        f"CARLA failed to spawn vehicle {veh_id} at "
                        f"({location.x:.2f}, {location.y:.2f}, {location.z:.2f}) "
                        f"with blueprint {blueprint_id}."
                  )
            return None

      actual = VehicleGeometry.from_actor(actor)
      _BLUEPRINT_GEOMETRY[blueprint_id] = actual
      # CARLA can reject a spawn in contact with the road. Use normal clearance
      # for the overlap check, then restore the native front before physics runs.
      if handoff and has_height:
            location.z = z
      if actual != geometry or (handoff and has_height):
            actor.set_transform(carla_transform_from_front(location, rotation, actual))
      if verbose and vehicle_state.get("vehicleLength") and abs(
                  actual.length - float(vehicle_state["vehicleLength"])) > 0.05:
            print(f"Vehicle {veh_id} length differs between CARLA ({actual.length:.2f} m) "
                  f"and METS-R ({vehicle_state['vehicleLength']} m). Front bumpers aligned.")
      _remember_autopilot_port(actor, traffic_manager)
      if autopilot:
            _set_autopilot(actor, True)
      if traffic_manager is not None and ignore_lights_percentage is not None:
            traffic_manager.ignore_lights_percentage(actor, ignore_lights_percentage)
      if autopilot:
            actor.set_target_velocity(carla_velocity_vector(vehicle_state.get("speed", 0.0), yaw))
      else:
            actor.set_simulate_physics(False)

      if actor_store is not None:
            actor_store[veh_id] = actor
      return actor


def destroy_carla_actor(actor, disable_autopilot=True):
      if actor is None:
            return False
      if disable_autopilot:
            try:
                  _set_autopilot(actor, False)
            except Exception:
                  pass
      _AUTOPILOT_PORTS.pop(getattr(actor, "id", None), None)
      try:
            return bool(actor.destroy())
      except Exception:
            return False


def destroy_tracked_carla_vehicle(state, veh_id):
      destroyed = 0
      for store in (state.active_vehicles, state.display_vehicles):
            actor = store.pop(veh_id, None)
            if actor is not None:
                  destroyed += int(destroy_carla_actor(actor))

      _forget_vehicle(state, veh_id)
      return destroyed


def _forget_vehicle(state, veh_id):
      """Drop per-key state after destruction or transfer to a boundary mirror."""
      state.coord_maps.pop(veh_id, None)
      state.routes.pop(veh_id, None)
      state.guided_routes.pop(veh_id, None)
      state.dest_roads.pop(veh_id, None)
      state.entered.pop(veh_id, None)
      state.waiting_vehicles.discard(veh_id)
      state.transition_failures.pop(veh_id, None)
      state.id_spaces.pop(veh_id, None)


def update_carla_vehicle_from_metsr(world, actor, vehicle_state, *, tilt=None):
      if actor is None:
            return False
      rotation, _ = get_carla_rotation(vehicle_state)
      if tilt is not None:
            rotation.pitch, rotation.roll = tilt
      x, y, z = vehicle_state["x"], vehicle_state["y"], vehicle_state.get("z")
      if (tilt is not None or vehicle_state.get("controlMode") == "native") and z is not None and math.isfinite(z):
            # The returned front already has a base elevation. Spawn clearance
            # would lift a passive actor by half a metre at the handoff.
            location = metsr_to_carla_location(world, x, y, z=z, snap=False)
      else:
            location = metsr_to_carla_location(world, x, y, z=z or 0.0)
      actor.set_transform(carla_transform_from_front(
            location, rotation, VehicleGeometry.from_actor(actor)))
      return True


def teleport_metsr_vehicle_from_carla(
      metsr,
      veh_id,
      private_veh,
      actor,
      transform_coords=True,
      speed=None,
      segment_id=None,
      lane_index=None,
      connector_path_id=None,
):
      request = dict(vehID=veh_id, private_veh=private_veh, transform_coords=transform_coords,
                     segment_resolution="explicit" if segment_id is not None else "routeProjection",
                     **carla_observation(actor, speed))
      if segment_id is not None:
            request["segment_id"] = segment_id
      if lane_index is not None:
            request["lane_index"] = lane_index
      if connector_path_id is not None:
            request["connector_path_id"] = connector_path_id
      return metsr.teleport_cosim_vehicle(
            **request,
      )


def drive_actor_toward_metsr_waypoints(
      world,
      actor,
      coord_map,
      vehicle_state,
      waypoint_tolerance=3.0,
      min_speed=0.1,
):
      if actor is None or coord_map is None:
            return False

      loc = carla_front_location(actor)
      if coord_map:
            next_pos = coord_map[0]
            dist = get_distance(loc.x, loc.y, next_pos[0], -next_pos[1])
            if dist < waypoint_tolerance:
                  coord_map.pop(0)

      if not coord_map:
            return False

      target = coord_map[0]
      dx = target[0] - loc.x
      dy = -target[1] - loc.y
      yaw = math.degrees(math.atan2(dy, dx))
      rotation = carla.Rotation(pitch=0.0, yaw=yaw, roll=0.0)
      target_z = target[2] if len(target) > 2 else vehicle_state.get("z", 0.0)
      actor.set_transform(
            carla_transform_from_front(
                  metsr_to_carla_location(world, target[0], target[1], z=target_z),
                  rotation, VehicleGeometry.from_actor(actor),
            )
      )
      speed = max(float(vehicle_state.get("speed", 0.0)), min_speed)
      actor.set_target_velocity(carla_velocity_vector(speed, yaw))
      return True


def stop_carla_vehicle(actor):
      if actor is None:
            return
      _set_autopilot(actor, False)
      actor.set_target_velocity(carla.Vector3D(x=0.0, y=0.0, z=0.0))
      actor.apply_control(carla.VehicleControl(throttle=0.0, brake=1.0))
      actor.enable_constant_velocity(carla.Vector3D(x=0.0, y=0.0, z=0.0))


def resume_carla_vehicle(actor):
      if actor is None:
            return
      try:
            actor.disable_constant_velocity()
      except (AttributeError, RuntimeError):
            pass
      try:
            actor.apply_control(carla.VehicleControl(throttle=0.0, brake=0.0))
      except (AttributeError, RuntimeError):
            pass
      _set_autopilot(actor, True)


def configure_metsr_cosim_roads(metsr, metsr_roads):
      """Hand roads to co-simulation. Report and return the ones METS-R refused."""
      refused = []
      for road in metsr_roads or []:
            for record in metsr.set_cosim_road(road).get("data", []):
                  if str(record.get("status")).lower() != "ok":
                        refused.append(record)
                        print(f"METS-R kept control of road {road}: "
                              f"{record.get('message') or 'road not found'}")
      return refused


def release_ready_cosim_vehicles_from_queue(metsr, verbose=False, refused=None):
      """Admit queued vehicles whose departure tick has come.

      ``refused`` is a set shared by repeated calls. Vehicles which no lane of
      their road can take (``retryable=False``) are added and not sent again.
      """
      if not hasattr(metsr, "query_cosim_entering_vehicle_queue"):
            return []

      response = metsr.query_cosim_entering_vehicle_queue()
      tick = response.get("tick")
      queues = response.get("data", [])
      requests = []
      keys = []
      for road_queue in queues:
            road_id = road_queue.get("segmentId")
            entries = road_queue.get("queue", [])
            for entry in entries:
                  departure = entry.get("departureTick")
                  if tick is None or departure is None or departure > tick:
                        continue
                  request = {}
                  veh_id = entry.get("vehicleId")
                  internal_id = entry.get("internalVehicleId")
                  private_veh = entry.get("isPrivate")

                  if veh_id is not None:
                        request["vehicleId"] = veh_id
                  if internal_id is not None:
                        request["internalVehicleId"] = internal_id
                  if private_veh is not None:
                        request["isPrivate"] = private_veh
                  if road_id is not None:
                        request["roadId"] = road_id
                  key = (veh_id, internal_id, private_veh, road_id, departure)
                  if request and key not in (refused or ()):
                        requests.append(request)
                        keys.append(key)

      if not requests:
            return []

      response = metsr.enter_road_from_queue(requests=requests)
      records = response.get("data", requests)
      if verbose:
            released = sum(str(record.get("status")).lower() == "ok" for record in records)
            print(f"Released {released} of {len(requests)} ready vehicle(s) from co-sim entering queues.")
      for key, record in zip(keys, records):
            if refused is not None and record.get("retryable") is False:
                  refused.add(key)
                  print(f"Vehicle {key[0]} cannot enter road {key[3]}: {record.get('message')}")
      return records


def _replace_active_actor(world, traffic_manager, state, key, veh_id, private_veh, vehicle_state, verbose):
      """Replace a lost actor without resetting the vehicle's route or failure history."""
      print(f"Vehicle {veh_id} removed by CARLA, re-adding it.")
      destroy_carla_actor(state.active_vehicles.pop(key))
      actor = None
      try:
            actor = spawn_carla_vehicle(
                  world, traffic_manager, veh_id, private_veh, vehicle_state, verbose=verbose,
            )
      finally:
            if actor is None:
                  _forget_vehicle(state, key)
      if actor is not None:
            _track_vehicle(state, state.active_vehicles, key, private_veh, actor)
            state.guided_routes.pop(key, None)
            state.waiting_vehicles.discard(key)
            state.entered.setdefault(key, False)
      return actor


def _teleport_record(response):
      records = response.get("data") if isinstance(response, dict) else None
      if isinstance(records, list) and records and isinstance(records[0], dict) and records[0]:
            return records[0]
      return {
            "status": "error",
            "errorCode": "INVALID_RESPONSE",
            "message": "teleportCoSimVeh returned no per-vehicle record",
      }


def _release_to_native(state, key, identity, actor, loc, vehicle_state):
      """Retain a passive mirror until the rear clears, even on short roads."""
      rotation = actor.get_transform().rotation
      _set_autopilot(actor, False)
      actor.set_target_velocity(carla.Vector3D())
      actor.set_simulate_physics(False)
      state.active_vehicles.pop(key)
      _forget_vehicle(state, key)
      state.boundary_vehicles[identity] = actor
      length = max(VehicleGeometry.from_actor(actor).length,
                   float(vehicle_state.get("vehicleLength") or 0.0))
      state.clearing[identity] = _ClearingVehicle(loc.x, -loc.y, length, rotation.pitch, rotation.roll)


def _sync_road_releases(metsr, state, transform_coords):
      """Stop actors transferred by releaseCoSimRoad before the next physics step."""
      generation = getattr(metsr, "_cosim_release_generation", 0)
      if generation == state.release_generation:
            return []
      if not state.active_vehicles:
            state.release_generation = generation
            return []

      keys = list(state.active_vehicles)
      identities = [key if isinstance(key, tuple) else (key, state.id_spaces.get(key, True)) for key in keys]
      poses = metsr.query_vehicle(
            id=[number for number, _ in identities],
            private_veh=[private for _, private in identities],
            transform_coords=transform_coords,
      ).get("data", [])
      if len(poses) != len(keys):
            raise RuntimeError("Incomplete vehicle response after a road release")
      released = []
      for key, identity, pose in zip(keys, identities, poses):
            if pose.get("status", "ok") == "ok" and pose.get("controlMode") == "native":
                  actor = state.active_vehicles[key]
                  if not actor.is_alive:
                        destroy_tracked_carla_vehicle(state, key)
                        continue
                  _release_to_native(state, key, identity, actor, carla_front_location(actor), pose)
                  released.append(_transition_result(identity[0], "RELEASED_TO_METS_R", pose))
      state.release_generation = generation
      return released


def _sync_projected_segment(metsr, state, key, veh_id, private_veh, vehicle_state, record):
      if not record.get("segmentInferred"):
            # A map miss is recoverable. Never infer a handoff from a local road ID.
            return _transition_result(veh_id, "UNMATCHED", record)
      state.entered[key] = True
      destination = vehicle_state.get("destinationRoadId")
      if (destination is not None and record.get("segmentId") == destination
                  and record.get("distanceToSegmentEnd") == 0.0):
            response = metsr.reach_dest(vehID=veh_id, private_veh=private_veh)
            if str(response["data"][0].get("status")).lower() == "ok":
                  destroy_tracked_carla_vehicle(state, key)
                  return _transition_result(veh_id, "REACHED_DEST", record)
      return _transition_result(veh_id, "ACTIVE", record)


def _sync_active_carla_vehicle(
      metsr,
      world,
      traffic_manager,
      state,
      veh_id,
      private_veh,
      vehicle_state,
      carla_roads,
      metsr_roads,
      transform_coords=True,
      waypoint_tolerance=3.0,
      min_waypoint_speed=0.1,
      verbose=False,
      cosim_vehicle=None,
      key=None,
):
      if key is None:
            key = _vehicle_key(state, veh_id, private_veh)
      actor = state.active_vehicles[key]
      try:
            loc = carla_front_location(actor)
      except RuntimeError:
            actor = _replace_active_actor(
                  world, traffic_manager, state, key, veh_id, private_veh, vehicle_state, verbose,
            )
            if actor is None:
                  return {"vehID": veh_id, "STATUS": "SPAWN_FAILED"}
            loc = carla_front_location(actor)

      failure = state.transition_failures.get(key)
      if failure is not None:
            return _transition_result(veh_id, "METS_R_MIRROR_FAILED", failure)

      response = teleport_metsr_vehicle_from_carla(
            metsr, veh_id, private_veh, actor, transform_coords=transform_coords,
      )
      record = _teleport_record(response)
      if str(record.get("status")).lower() != "ok":
            stop_carla_vehicle(actor)
            state.transition_failures[key] = dict(record)
            return _transition_result(veh_id, "METS_R_MIRROR_FAILED", record)

      if key in state.waiting_vehicles:
            state.waiting_vehicles.discard(key)
            resume_carla_vehicle(actor)

      if record.get("releasedFromCoSim") is True or str(record.get("controlMode")).lower() == "native":
            if verbose:
                  print(f"Vehicle {veh_id} released from CARLA control to METS-R.")
            _release_to_native(state, key, (veh_id, private_veh), actor, loc, vehicle_state)
            return _transition_result(veh_id, "RELEASED_TO_METS_R", record)

      if record.get("segmentResolution") == "routeProjection":
            return _sync_projected_segment(metsr, state, key, veh_id, private_veh, vehicle_state, record)

      if is_location_on_carla_roads(world, loc.x, loc.y, carla_roads):
            state.entered[key] = True
            return _transition_result(veh_id, "ACTIVE", record)

      if not state.entered.get(key, False):
            if drive_actor_toward_metsr_waypoints(
                  world, actor, state.coord_maps.get(key, []), vehicle_state,
                  waypoint_tolerance=waypoint_tolerance, min_speed=min_waypoint_speed,
            ):
                  return _transition_result(veh_id, "APPROACHING_CARLA_ROAD", record)
            outcome = "FAILED_TO_ENTER"
      elif _road_id_matches(state.dest_roads.get(key), metsr_roads):
            outcome = "REACHED_DEST"
      else:
            # Only an explicit acknowledgement can transfer ownership to METS-R.
            return _transition_result(veh_id, "AWAITING_NATIVE_RELEASE", record)

      response = metsr.reach_dest(vehID=veh_id, private_veh=private_veh)
      assert str(response["data"][0].get("status")).lower() == "ok", (
            f"Vehicle {veh_id} failed to reach destination."
      )
      if outcome == "FAILED_TO_ENTER":
            print(f"Vehicle {veh_id} failed to enter co-sim area; remove it.")
      else:
            print(f"Vehicle {veh_id} reached destination.")
      destroy_tracked_carla_vehicle(state, key)
      return _transition_result(veh_id, outcome, record)


def sync_carla_boundary_vehicles(
      metsr,
      world,
      traffic_manager,
      state,
      transform_coords=True,
      display_all=False,
      verbose=False,
):
      """Mirror native downstream blockers before CARLA advances.

      The simulator determines boundary membership. Actors follow METS-R poses
      with autopilot and physics disabled, so they cannot drive independently
      or acquire co-simulation ownership. Re-query on every step to retire
      mirrors as soon as their native vehicles clear the boundary.
      """
      response = metsr.query_boundary_vehicle()
      vehicles_by_key = {
            (record["vehicleId"], record["isPrivate"]): record
            for record in response.get("data", [])
      }
      # The regular boundary query can omit connectors and very short
      # downstream links. Continue following these actors across such links.
      regular = set(vehicles_by_key)
      for key in state.clearing:
            vehicles_by_key.setdefault(key, {"vehicleId": key[0], "isPrivate": key[1]})
      for key in list(state.boundary_vehicles):
            if key not in vehicles_by_key:
                  actor = state.boundary_vehicles.pop(key)
                  veh_id, private_veh = key
                  display_key = _vehicle_key(state, veh_id, private_veh)
                  if display_all and private_veh and display_key not in state.display_vehicles:
                        _track_vehicle(state, state.display_vehicles, display_key, True, actor)
                  else:
                        destroy_carla_actor(actor)

      if not vehicles_by_key:
            return {"boundary_vehicles": [], "boundary_vehicle_states": []}

      keys = list(vehicles_by_key)
      vehicle_response = metsr.query_vehicle(
            id=[key[0] for key in keys],
            private_veh=[key[1] for key in keys],
            transform_coords=transform_coords,
      )
      vehicle_states = vehicle_response.get("data", [])
      if len(vehicle_states) != len(keys):
            raise RuntimeError("Incomplete vehicle response for native boundary mirrors")
      mirrored_states = []
      for key, vehicle_state in zip(keys, vehicle_states):
            veh_id, private_veh = key
            controlled = vehicle_state.get("controlMode") == "cosim"
            actor = state.boundary_vehicles.get(key)
            if (vehicle_state.get("status", "ok") != "ok" or vehicle_state.get("onRoad") is False
                        or (controlled and (key not in state.clearing or actor is None or not actor.is_alive))):
                  state.clearing.pop(key, None)
                  vehicles_by_key.pop(key)
                  destroy_carla_actor(state.boundary_vehicles.pop(key, None))
                  continue
            tilt = None
            if key in state.clearing:
                  tilt = state.clearing[key].advance(vehicle_state["x"], vehicle_state["y"])
                  if controlled:
                        # Align the mirror with the final native pose before restoring physics.
                        update_carla_vehicle_from_metsr(world, actor, vehicle_state, tilt=tilt or (0.0, 0.0))
                        vehicles_by_key.pop(key)
                        continue
                  if tilt is None:
                        state.clearing.pop(key)
                        if key not in regular:
                              vehicles_by_key.pop(key)
                              destroy_carla_actor(state.boundary_vehicles.pop(key, None))
                              continue
            mirrored_states.append(vehicle_state)
            if actor is None and private_veh:
                  display_key = _vehicle_key(state, veh_id, True)
                  actor = state.display_vehicles.pop(display_key, None)
                  if actor is not None:
                        _forget_vehicle(state, display_key)
            if actor is not None:
                  try:
                        update_carla_vehicle_from_metsr(world, actor, vehicle_state, tilt=tilt)
                  except RuntimeError:
                        destroy_carla_actor(actor)
                        state.boundary_vehicles.pop(key, None)
                        actor = None
            if actor is None:
                  actor = spawn_carla_vehicle(
                        world,
                        traffic_manager,
                        veh_id,
                        private_veh,
                        vehicle_state,
                        autopilot=False,
                        ignore_lights_percentage=None,
                        verbose=verbose,
                  )
            if actor is not None:
                  _set_autopilot(actor, False)
                  actor.set_target_velocity(carla.Vector3D(x=0.0, y=0.0, z=0.0))
                  actor.set_simulate_physics(False)
                  state.boundary_vehicles[key] = actor

      return {
            "boundary_vehicles": list(vehicles_by_key.values()),
            "boundary_vehicle_states": mirrored_states,
      }


def guide_carla_autopilot(metsr, traffic_manager, state, physical_roads):
      """Give demo autopilot the assigned turns, avoiding random junction choices."""
      pending = {}
      missing = set()
      for veh_id, actor in state.active_vehicles.items():
            route = tuple(state.routes.get(veh_id, ()))
            previous = state.guided_routes.get(veh_id, ())
            if not route or previous[-len(route):] == route:
                  continue
            # Skip the occupied segment and guide by downstream physical
            # roads. CARLA remains responsible for steering and lane choice.
            targets = [segment for segment in route[1:] if segment in physical_roads]
            if targets:
                  pending[veh_id] = (actor, route, targets)
                  missing.update(r for r in targets if r not in state.route_points)
      ids = sorted(missing)
      for start in range(0, len(ids), 50):
            response = metsr.query_centerline(id=ids[start:start+50], lane_index=0, transform_coords=True)
            for row in response.get("data", []):
                  line = row.get("centerline", [])
                  if len(line) < 2:
                        continue
                  a, b = line[0], line[1]
                  # Aim inside the receiving lane even on two-point shapes.
                  fraction = min(0.5, 4.0 / max(0.01, math.dist(a, b)))
                  x, y, z = [a[i] + fraction * (b[i]-a[i]) for i in range(3)]
                  state.route_points[row["segmentId"]] = carla.Location(x, -y, z)
      for veh_id, (actor, route, targets) in pending.items():
            if all(r in state.route_points for r in targets):
                  traffic_manager.set_path(actor, [state.route_points[r] for r in targets])
                  state.guided_routes[veh_id] = route


def _query_cosim_vehicles(metsr, transform_coords, verbose):
      """Query poses in request order and join independently ordered routes by identity."""
      vehicles = metsr.query_cosim_vehicle().get("data", [])
      if not vehicles:
            if verbose:
                  print("No vehicles reported by coSimVehicle after this tick.")
            return vehicles, []

      ids = [row.get("vehicleId") for row in vehicles]
      flags = [row.get("isPrivate") for row in vehicles]
      poses = metsr.query_vehicle(id=ids, private_veh=flags, transform_coords=transform_coords)
      response = metsr.query_vehicle_route(id=ids, private_veh=flags)
      routes = {
            (row.get("vehicleId"), row.get("isPrivate")): row.get("segmentIds", [])
            for row in response.get("data", []) if isinstance(row, dict)
      }
      vehicles = [
            dict(row, segmentIds=routes.get((veh_id, private), []))
            for row, veh_id, private in zip(vehicles, ids, flags)
      ]
      return vehicles, poses.get("data", [])


def _spawn_active_vehicle(world, traffic_manager, state, key, vehicle, pose, verbose, *, handoff=False):
      if key in state.display_vehicles:
            destroy_tracked_carla_vehicle(state, key)
      veh_id, private = vehicle.get("vehicleId"), vehicle.get("isPrivate")
      identity = (veh_id, private)
      actor = state.boundary_vehicles.pop(identity, None)
      clearing = state.clearing.pop(identity, None)
      if clearing is not None and actor is not None and actor.is_alive:
            actor.set_simulate_physics(True)
            actor.set_target_velocity(carla_velocity_vector(pose["speed"], metsr_bearing_to_carla_yaw(pose["bearing"])))
            resume_carla_vehicle(actor)
      else:
            destroy_carla_actor(actor)
            actor = spawn_carla_vehicle(world, traffic_manager, veh_id, private, pose, verbose=verbose, handoff=handoff)
      if actor is None:
            return None

      _track_vehicle(state, state.active_vehicles, key, private, actor)
      route = vehicle.get("segmentIds", [])
      state.coord_maps[key] = vehicle.get("coordinateTrail", [])
      state.routes[key] = route
      state.dest_roads[key] = route[-1] if route else None
      state.entered[key] = False
      return {"vehID": veh_id, "STATUS": "SPAWNED"}


def _road_takeovers(metsr, state):
      """Identify newly controlled vehicles before admitting ordinary queued departures."""
      generation = getattr(metsr, "_cosim_takeover_generation", 0)
      if state.takeover_generation is None or generation == state.takeover_generation:
            state.takeover_generation = generation
            return set()
      # Include incident connectors and vehicles whose passive mirrors have expired.
      new = set()
      for vehicle in metsr.query_cosim_vehicle()["data"]:
            identity = vehicle["vehicleId"], vehicle["isPrivate"]
            if _vehicle_key(state, *identity) not in state.active_vehicles:
                  new.add(identity)
      state.takeover_generation = generation
      return new


def _sync_display_vehicles(metsr, world, traffic_manager, state, batch_size, transform_coords, verbose):
      """Mirror the private fleet without duplicating active or boundary actors."""
      fleet = metsr.query_vehicle()
      if "privateVehicleIds" not in fleet or str(fleet.get("status", "ok")).lower() != "ok":
            return
      ids = fleet["privateVehicleIds"]
      # Retire vehicles that disappeared entirely, even without a final state=0.
      # Use the fleet list here, since an individual pose batch can be incomplete.
      present = set(ids)
      for key in list(state.display_vehicles):
            veh_id, private = key if isinstance(key, tuple) else (key, state.id_spaces.get(key, True))
            if private and veh_id not in present:
                  destroy_tracked_carla_vehicle(state, key)

      batch_size = max(1, int(batch_size))
      for start in range(0, len(ids), batch_size):
            batch = ids[start:start + batch_size]
            response = metsr.query_vehicle(id=batch, private_veh=True, transform_coords=transform_coords)
            for veh_id, pose in zip(batch, response.get("data", [])):
                  if (veh_id, True) in state.boundary_vehicles:
                        continue
                  key = _vehicle_key(state, veh_id, True)
                  if key in state.active_vehicles:
                        continue
                  if pose.get("state", 0) <= 0:
                        if key in state.display_vehicles:
                              destroy_tracked_carla_vehicle(state, key)
                  elif key in state.display_vehicles:
                        update_carla_vehicle_from_metsr(world, state.display_vehicles[key], pose)
                  else:
                        actor = spawn_carla_vehicle(
                              world, traffic_manager, veh_id, True, pose, autopilot=False, verbose=verbose,
                        )
                        if actor is not None:
                              _track_vehicle(state, state.display_vehicles, key, True, actor)


def step_carla_metsr_cosim(
      metsr,
      world,
      traffic_manager,
      state=None,
      carla_roads=None,
      metsr_roads=None,
      display_all=False,
      transform_coords=True,
      display_batch_size=10,
      waypoint_tolerance=3.0,
      min_waypoint_speed=0.1,
      release_ready_queue=True,
      metsr_wait_forever=True,
      metsr_retry_interval=None,
      metsr_max_stalled_seconds=None,
      metsr_poll_timeout=5,
      verbose=False,
):
      """Advance both simulators with native boundary blockers visible in CARLA.

      The returned ``boundary_vehicles`` and ``boundary_vehicle_states`` are
      the native snapshot used before this CARLA tick. ``cosim_vehicles`` and
      ``vehicle_states`` retain their existing post-METS-R-tick semantics.
      """
      state = state or CarlaCosimState()
      results = _sync_road_releases(metsr, state, transform_coords)
      takeovers = _road_takeovers(metsr, state)

      if release_ready_queue:
            release_ready_cosim_vehicles_from_queue(
                  metsr, verbose=verbose, refused=state.refused_entries)

      metsr.tick(
            wait_forever=metsr_wait_forever,
            retry_interval=metsr_retry_interval,
            max_stalled_seconds=metsr_max_stalled_seconds,
            poll_timeout=metsr_poll_timeout,
      )

      if release_ready_queue:
            release_ready_cosim_vehicles_from_queue(
                  metsr, verbose=verbose, refused=state.refused_entries)

      # Sample native traffic at the end of this step. Otherwise a passive mirror
      # trails its car by one frame and has to cover two steps when reclaimed.
      boundary_result = sync_carla_boundary_vehicles(
            metsr, world, traffic_manager, state, transform_coords=transform_coords,
            display_all=display_all, verbose=verbose,
      )
      cosim_vehicles, vehicle_states = _query_cosim_vehicles(metsr, transform_coords, verbose)
      if takeovers:
            for vehicle, pose in zip(cosim_vehicles, vehicle_states):
                  identity = vehicle["vehicleId"], vehicle["isPrivate"]
                  # A stopped car holds its exact pose through the first frame.
                  if identity in takeovers and pose.get("state", 0) > 0 and pose["speed"] > 0:
                        key = _vehicle_key(state, *identity)
                        _spawn_active_vehicle(world, traffic_manager, state, key, vehicle, pose, verbose, handoff=True)
      world.tick()

      for vehicle, pose in zip(cosim_vehicles, vehicle_states):
            veh_id, private = vehicle.get("vehicleId"), vehicle.get("isPrivate")
            key = _vehicle_key(state, veh_id, private)
            if key in state.active_vehicles:
                  if vehicle.get("segmentIds") is not None:
                        state.routes[key] = vehicle["segmentIds"]
                  results.append(_sync_active_carla_vehicle(
                        metsr, world, traffic_manager, state, veh_id, private, pose,
                        carla_roads or [], metsr_roads or [], transform_coords=transform_coords,
                        waypoint_tolerance=waypoint_tolerance, min_waypoint_speed=min_waypoint_speed,
                        verbose=verbose, cosim_vehicle=vehicle, key=key,
                  ))
            elif pose.get("state", 0) > 0:
                  spawned = _spawn_active_vehicle(world, traffic_manager, state, key, vehicle, pose, verbose,
                                                  handoff=(veh_id, private) in takeovers)
                  if spawned is not None:
                        results.append(spawned)

      if display_all:
            _sync_display_vehicles(
                  metsr, world, traffic_manager, state, display_batch_size, transform_coords, verbose,
            )

      return {
            "state": state,
            "vehicles": results,
            "cosim_vehicles": cosim_vehicles,
            "vehicle_states": vehicle_states,
            **boundary_result,
      }
