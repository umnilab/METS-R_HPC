"""Initial stop approaches preserve their CARLA road height and orientation."""

from dataclasses import dataclass
import math
from types import SimpleNamespace
import unittest
from unittest.mock import Mock

from demo.scenic_dashboard.support import experiment_runner as scenic_runner
from demo.scenic_dashboard.tests._module_overrides import override_modules


@dataclass
class Location:
    x: float = 0.0
    y: float = 0.0
    z: float = 0.0


@dataclass
class Rotation:
    pitch: float = 0.0
    yaw: float = 0.0
    roll: float = 0.0


@dataclass
class Transform:
    location: Location
    rotation: Rotation


class InitialStopSpawnTests(unittest.TestCase):
    def setUp(self):
        self.carla = SimpleNamespace(Location=Location, Rotation=Rotation, Transform=Transform)
        self.modules = override_modules({"carla": self.carla})
        self.modules.__enter__()
        self.addCleanup(self.modules.__exit__, None, None, None)
        # Saved candidate 108 from the failing run. The Scenic scenario is 2D,
        # but discovery already found this road layer at roughly 360 metres.
        self.approach = Transform(
            Location(-981.0108642578125, 3791.1044921875, 360.1368103027344),
            Rotation(pitch=1.88997, yaw=-27.86859703063965, roll=-0.12),
        )
        self.ego = self.object_at_approach()
        self.simulation = SimpleNamespace(ego=self.ego, blueprintLib=object())
        self.runtime = SimpleNamespace(initial_carla_transform=self.approach)
        self.holder = SimpleNamespace(current=self.runtime)
        self.native_result = (
            object(),
            Transform(Location(self.approach.location.x, self.approach.location.y, 360.159302),
                      Rotation(yaw=self.approach.rotation.yaw)),
            object(),
        )
        self.native_prepare = Mock(return_value=self.native_result)
        self.blueprint = object()
        self.prepare_blueprint = Mock(return_value=self.blueprint)
        self.spawn_utils = SimpleNamespace(
            prepare_carla_spawn=self.native_prepare,
            actor_utils=SimpleNamespace(prepare_actor_blueprint=self.prepare_blueprint),
            carla=self.carla,
            utils=SimpleNamespace(scenicToCarlaRotation=self.to_carla_rotation),
        )
        self.simulation_class = type("Simulation", (), {"step": lambda self: None})
        self.original_step = self.simulation_class.step
        self.factory = Mock()
        self.controllers = SimpleNamespace(create_scenic_pcla=self.factory)
        self.restore = scenic_runner._install_native_hooks(
            self.simulation_class, self.controllers, self.holder,
            SimpleNamespace(), SimpleNamespace(), spawn_utils=self.spawn_utils,
        )
        self.addCleanup(self.restore)

    def object_at_approach(self):
        location, rotation = self.approach.location, self.approach.rotation
        heading = math.radians(-rotation.yaw - 90)
        return SimpleNamespace(
            position=Location(location.x, -location.y, 0),
            orientation=SimpleNamespace(yaw=heading, pitch=0.0, roll=0.0),
            heading=heading, carlaActor=None, snapToGround=True,
        )

    @staticmethod
    def to_carla_rotation(orientation):
        return Rotation(
            yaw=-math.degrees(orientation.yaw) - 90,
            pitch=math.degrees(orientation.pitch),
            roll=math.degrees(orientation.roll),
        )

    def prepare(self, obj=None, native_state=None):
        return self.spawn_utils.prepare_carla_spawn(
            self.simulation, self.ego if obj is None else obj, native_state=native_state
        )

    def test_candidate_108_uses_known_road_height_and_full_rotation(self):
        # Native z=0 map lookup selects the opposite lane 13.29 m away, leaving
        # only .021 m clearance over the intended lane at z=360.138092.
        intended_road_z = 360.138092
        self.assertLess(self.native_result[1].location.z - intended_road_z, .03)
        blueprint, transform, velocity = self.prepare()
        self.assertIs(blueprint, self.blueprint)
        self.assertIsNone(velocity)
        self.assertEqual(transform.location.x, self.approach.location.x)
        self.assertEqual(transform.location.y, self.approach.location.y)
        self.assertAlmostEqual(transform.location.z, self.approach.location.z + .5)
        self.assertGreater(transform.location.z - intended_road_z, .49)
        self.assertEqual(transform.rotation, self.approach.rotation)
        self.prepare_blueprint.assert_called_once_with(self.ego, self.simulation.blueprintLib)
        self.native_prepare.assert_not_called()

    def test_paired_preparations_copy_candidate_without_accumulating_height(self):
        original_location = Location(**vars(self.approach.location))
        original_rotation = Rotation(**vars(self.approach.rotation))
        first, second = self.prepare()[1], self.prepare()[1]
        self.assertIsNot(first, second)
        self.assertIsNot(first.location, self.approach.location)
        self.assertIsNot(first.rotation, self.approach.rotation)
        self.assertEqual(first, second)
        self.assertEqual(self.approach.location, original_location)
        self.assertEqual(self.approach.rotation, original_rotation)
        first.location.z = -1000
        first.rotation.pitch = 90
        self.assertEqual(second.location.z, original_location.z + .5)
        self.assertEqual(second.rotation, original_rotation)

    def test_missing_runtime_or_automatic_pose_marker_delegates(self):
        for runtime in (None, SimpleNamespace(), SimpleNamespace(initial_carla_transform=None)):
            with self.subTest(runtime=runtime):
                self.holder.current = runtime
                self.assertIs(self.prepare(), self.native_result)
        self.assertEqual(self.native_prepare.call_count, 3)
        self.prepare_blueprint.assert_not_called()

    def test_other_actors_native_admissions_and_changed_poses_delegate(self):
        cases = (
            ("NPC", lambda: self.object_at_approach(), None),
            ("already spawned", lambda: self.set_ego(carlaActor=object()), None),
            ("explicit height", lambda: self.set_ego(snapToGround=False), None),
            ("moved position", lambda: self.set_ego(
                position=Location(self.approach.location.x + 2, -self.approach.location.y, 0)), None),
            ("changed heading", lambda: self.rotate_ego(.5), None),
            ("native admission", lambda: self.ego, {"x": 10, "y": 20, "bearing": 0}),
        )
        for label, arrange, native_state in cases:
            with self.subTest(case=label):
                self.ego = self.object_at_approach()
                self.simulation.ego = self.ego
                obj = arrange()
                self.native_prepare.reset_mock()
                self.assertIs(self.prepare(obj, native_state), self.native_result)
                self.native_prepare.assert_called_once()
                called = self.native_prepare.call_args
                self.assertEqual(called.args[:2], (self.simulation, obj))
                forwarded_state = called.kwargs.get("native_state", called.args[2] if len(called.args) > 2 else None)
                self.assertIs(forwarded_state, native_state)
        self.prepare_blueprint.assert_not_called()

    def set_ego(self, **changes):
        for name, value in changes.items():
            setattr(self.ego, name, value)
        return self.ego

    def rotate_ego(self, delta):
        self.ego.heading += delta
        self.ego.orientation.yaw += delta
        return self.ego

    def test_equivalent_wrapped_heading_keeps_known_approach(self):
        self.rotate_ego(2 * math.pi)
        self.assertEqual(self.prepare()[1].rotation, self.approach.rotation)
        self.native_prepare.assert_not_called()

    def test_native_and_blueprint_errors_propagate_and_hooks_restore(self):
        failure = RuntimeError("Blueprint unavailable")
        self.prepare_blueprint.side_effect = failure
        with self.assertRaises(RuntimeError) as raised:
            self.prepare()
        self.assertIs(raised.exception, failure)
        self.holder.current = None
        native_failure = ValueError("Native placement rejected")
        self.native_prepare.side_effect = native_failure
        with self.assertRaises(ValueError) as raised:
            self.prepare()
        self.assertIs(raised.exception, native_failure)
        self.restore()
        self.assertIs(self.spawn_utils.prepare_carla_spawn, self.native_prepare)
        self.assertIs(self.simulation_class.step, self.original_step)
        self.assertIs(self.controllers.create_scenic_pcla, self.factory)
        self.restore()
        self.assertIs(self.spawn_utils.prepare_carla_spawn, self.native_prepare)

    def test_restore_does_not_replace_a_later_installed_spawn_helper(self):
        replacement = Mock()
        self.spawn_utils.prepare_carla_spawn = replacement
        self.restore()
        self.assertIs(self.spawn_utils.prepare_carla_spawn, replacement)


if __name__ == "__main__":
    unittest.main()
