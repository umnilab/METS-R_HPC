"""A stand-in for the ``carla`` package: just enough geometry and world to test the adapters without CARLA."""

import contextlib
import math
import sys
import types
from unittest import mock

import metsr.utils
from metsr.tests.fake_modules import fake_modules


class Location:
    def __init__(self, x=0.0, y=0.0, z=0.0):
        self.x, self.y, self.z = float(x), float(y), float(z)

    def length(self):
        return math.hypot(self.x, self.y, self.z)


class Rotation:
    def __init__(self, pitch=0.0, yaw=0.0, roll=0.0):
        self.pitch, self.yaw, self.roll = pitch, yaw, roll

    def get_forward_vector(self):
        return Location(math.cos(math.radians(self.yaw)), math.sin(math.radians(self.yaw)))


class Transform:
    def __init__(self, location=None, rotation=None):
        self.location, self.rotation = location or Location(), rotation or Rotation()

    def transform(self, point):
        ahead = self.rotation.get_forward_vector()
        x, y = point.x, point.y
        point.x, point.y = self.location.x + x * ahead.x - y * ahead.y, self.location.y + x * ahead.y + y * ahead.x
        point.z += self.location.z


class Car:
    """A vehicle whose front bumper is at network position (``x``, ``y``). CARLA's Y axis points the other way."""

    type_id, is_alive, extent = "vehicle.audi.tt", True, 2.1

    def __init__(self, place, speed=10.0):
        self.place, self.speed = place, speed  # place() returns the front bumper in network meters.
        self.bounding_box = types.SimpleNamespace(location=Location(), rotation=Rotation(), extent=Location(self.extent, 1.0, 0.7))

    def get_transform(self):
        x, y = self.place()
        return Transform(Location(x - self.extent, -y))

    def get_velocity(self):
        return Location(self.speed)

    def get_control(self):
        return types.SimpleNamespace(throttle=0.5, brake=0.0, steer=-0.1)

    def destroy(self):
        self.is_alive = False


class World:
    """Shows ``town`` with the OpenDRIVE text ``opendrive``. Roads lie wherever they are asked for, ``shift`` meters beside it."""

    def __init__(self, town="Town05", opendrive="", shift=0.0):
        self.town, self.opendrive, self.shift = town, opendrive, shift
        self.settings, self.frame, self.time_s, self.cars = types.SimpleNamespace(synchronous_mode=False, fixed_delta_seconds=None), 500, 25.0, []

    def get_map(self):
        def nearest(point, **_):
            return types.SimpleNamespace(transform=Transform(Location(point.x, point.y + self.shift)))
        return types.SimpleNamespace(name=f"Carla/Maps/{self.town}", to_opendrive=lambda: self.opendrive, get_waypoint=nearest)

    def get_settings(self):
        return types.SimpleNamespace(**vars(self.settings))

    def apply_settings(self, settings):
        self.settings = types.SimpleNamespace(**vars(settings))

    def get_snapshot(self):
        return types.SimpleNamespace(frame=self.frame, timestamp=types.SimpleNamespace(elapsed_seconds=self.time_s))

    def get_actors(self):
        return types.SimpleNamespace(filter=lambda pattern: [car for car in self.cars if car.is_alive and pattern == "vehicle.*"])

    def tick(self):
        self.frame += 1
        self.time_s += self.settings.fixed_delta_seconds or 0.05
        return self.frame


def _forget_carla_util():
    """This module keeps a reference to the package that it was imported with."""
    sys.modules.pop("metsr.utils.carla_util", None)
    vars(metsr.utils).pop("carla_util", None)


@contextlib.contextmanager
def fake_carla(world=None, package="0.9.15", server="0.9.15"):
    """Let ``import carla`` find this module. ``server=None`` is a server that does not answer."""
    module = types.ModuleType("carla")
    world = world or World()

    class Client:
        def __init__(self, host, port):
            self.traffic = mock.Mock()

        def set_timeout(self, seconds):
            pass

        def get_client_version(self):
            return package

        def get_server_version(self):
            if server is None:
                raise RuntimeError("time-out of 1000ms while waiting for the simulator")
            return server

        def get_world(self):
            return world

        def load_world(self, town):
            world.town = town
            return world

        def get_trafficmanager(self, port):
            return self.traffic
    module.__dict__.update(Client=Client, Location=Location, Vector3D=Location, Rotation=Rotation, Transform=Transform,
                           LaneType=types.SimpleNamespace(Driving=2), WeatherParameters=types.SimpleNamespace(ClearNoon="clear"), world=world)
    _forget_carla_util()
    try:
        with fake_modules(carla=module):
            yield module
    finally:
        _forget_carla_util()
