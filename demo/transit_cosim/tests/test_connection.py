"""CARLA startup diagnostics and map-load timeouts without live simulators."""
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, call, patch

from utils.transit_cosim import connect_town12


class CarlaConnectionTests(unittest.TestCase):
    def setUp(self):
        self.world = Mock()
        self.world.get_map.return_value.name = "/Game/Carla/Maps/Town12/Town12"
        self.connection = Mock()
        self.connection.get_server_version.return_value = "0.9.16"
        self.connection.get_world.return_value = self.world
        self.connection.load_world.return_value = self.world
        self.carla = SimpleNamespace(Client=Mock(return_value=self.connection))
        modules = patch.dict(sys.modules, {"carla": self.carla})
        modules.start()
        self.addCleanup(modules.stop)
        mirror = patch("utils.transit_cosim.TransitMirror")
        self.mirror = mirror.start()
        self.addCleanup(mirror.stop)
        self.log = Mock()

    def connect(self, **options):
        return connect_town12(Mock(), host="192.168.176.1", port=2000, log=self.log, **options)

    def test_reuse_checks_endpoint_and_map_without_reloading_or_ticking(self):
        self.assertIs(self.connect(), self.mirror.return_value)
        self.carla.Client.assert_called_once_with("192.168.176.1", 2000)
        self.connection.get_server_version.assert_called_once()
        self.connection.get_world.assert_called_once()
        self.connection.load_world.assert_not_called()
        self.connection.set_timeout.assert_called_once_with(30.0)
        self.world.tick.assert_not_called()
        self.mirror.return_value.enable_camera.assert_called_once()

    def test_reload_uses_longer_budget_then_restores_normal_rpc_timeout(self):
        for options, expected in (({}, 300.0), ({"load_timeout": 600}, 600.0)):
            with self.subTest(options=options):
                self.connection.reset_mock()
                self.connect(load_world=True, **options)
                self.connection.load_world.assert_called_once_with("Town12")
                self.connection.get_world.assert_not_called()
                self.assertEqual(self.connection.set_timeout.call_args_list,
                                 [call(30.0), call(expected), call(30.0)])

    def test_rpc_failure_is_distinct_from_a_map_load_failure(self):
        self.connection.get_server_version.side_effect = RuntimeError("time-out of 30000ms")
        with self.assertRaisesRegex(RuntimeError, "connection check failed at 192.168.176.1:2000"):
            self.connect(load_world=True)
        self.connection.load_world.assert_not_called()
        self.mirror.assert_not_called()

    def test_load_failure_restores_timeout_and_does_not_repeat_reload(self):
        self.connection.load_world.side_effect = RuntimeError("time-out of 300000ms")
        with self.assertRaises(RuntimeError) as error:
            self.connect(load_world=True)
        message = str(error.exception)
        self.assertIn("failed while loading Town12", message)
        self.assertIn("--carla-load-timeout", message)
        self.assertIn("retry without --load-world", message)
        self.assertIn("time-out of 300000ms", message)
        self.connection.load_world.assert_called_once()
        self.assertEqual(self.connection.set_timeout.call_args_list[-1], call(30.0))
        self.mirror.assert_not_called()

    def test_world_and_metadata_failures_identify_the_failing_stage(self):
        for method, stage in ((self.connection.get_world, "reading the existing world"),
                              (self.world.get_map, "reading the map metadata")):
            with self.subTest(stage=stage):
                method.side_effect = RuntimeError("server busy")
                with self.assertRaisesRegex(RuntimeError, "failed while " + stage):
                    self.connect()
                method.side_effect = None
        self.mirror.assert_not_called()

    def test_other_town_requires_an_explicit_reload(self):
        self.world.get_map.return_value.name = "/Game/Carla/Maps/Town10HD_Opt"
        with self.assertRaisesRegex(ValueError, "load Town12 or pass --load-world"):
            self.connect()
        self.connection.load_world.assert_not_called()
        self.mirror.assert_not_called()

    def test_invalid_timeout_fails_before_connecting(self):
        for value in (0, -1, float("inf"), float("nan")):
            with self.subTest(value=value), self.assertRaisesRegex(ValueError, "finite and positive"):
                self.connect(load_timeout=value)
        self.carla.Client.assert_not_called()

    def test_renderer_failure_is_identified_after_successful_map_read(self):
        self.mirror.side_effect = RuntimeError("settings timed out")
        with self.assertRaisesRegex(RuntimeError, "failed while configuring the transit renderer"):
            self.connect()


if __name__ == "__main__":
    unittest.main()
