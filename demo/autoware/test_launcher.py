"""Exercise ownership and cleanup rules without launching Docker or CARLA."""
from pathlib import Path
import unittest
from unittest.mock import Mock, call, patch

from demo.autoware import launch_dashboard as launcher


class LauncherTests(unittest.TestCase):
    @patch.object(launcher, "check_idle")
    @patch.object(launcher.socket, "socket")
    @patch.object(launcher, "docker")
    def test_running_container_and_occupied_port_are_left_alone(self, docker, socket, idle):
        docker.return_value = "running pcla-aw-test"
        with self.assertRaisesRegex(RuntimeError, "stopped"):
            launcher.check_stack()
        self.assertEqual(docker.call_args.args[0], "inspect")
        docker.reset_mock()
        socket.return_value.__enter__.return_value.bind.side_effect = OSError("in use")
        with self.assertRaisesRegex(RuntimeError, "port 2000"):
            launcher.check_stack()
        docker.assert_not_called()

    def test_unavailable_clock_does_not_start_a_dashboard(self):
        world = Mock()
        world.get_settings.return_value.synchronous_mode = True
        world.get_settings.return_value.fixed_delta_seconds = .05
        world.wait_for_tick.side_effect = RuntimeError("no tick")
        services = "/api/localization/initialize\n/api/routing/set_route_points\n/api/operation_mode/change_to_autonomous"
        with patch.object(launcher, "docker", return_value=services), self.assertRaisesRegex(RuntimeError, "no tick"):
            launcher.wait_for_services(world)
        world.tick.assert_not_called()

    def test_partial_start_unwinds_only_our_resources(self):
        process = Mock()
        process.poll.return_value = None

        def start(name, *args):
            if name == "start" and args[0] == launcher.DEFAULT_CONTAINER:
                raise RuntimeError("ROS unavailable")

        with (patch.dict("sys.modules", carla=Mock()),
              patch.object(Path, "is_file", return_value=True),
              patch.object(launcher, "check_stack"), patch.object(launcher, "town01", return_value=(Mock(), Mock())),
              patch.object(launcher.subprocess, "CREATE_NO_WINDOW", 0, create=True),
              patch.object(launcher.subprocess, "Popen", return_value=process),
              patch.object(launcher, "docker", side_effect=start) as docker,
              self.assertRaisesRegex(RuntimeError, "ROS unavailable"),
              launcher.start_stack(Path("."))):
            self.fail("Startup should have failed")
        self.assertEqual(docker.call_args_list, [
            call("start", launcher.BRIDGE), call("start", launcher.DEFAULT_CONTAINER),
            call("stop", "-t", "6", launcher.BRIDGE)])
        process.terminate.assert_called_once()
