"""Exercise ownership and cleanup rules without launching Docker or CARLA."""
from pathlib import Path
import re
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

    @patch.object(launcher, "check_idle")
    @patch.object(launcher.socket, "socket")
    @patch.object(launcher, "docker")
    def test_missing_mounts_are_named_before_anything_starts(self, docker, socket, idle):
        mounts = "/mnt/c/repo/town01\n/mnt/d/PCLA/kit\n/home/user/cache"
        docker.side_effect = lambda *args: mounts if ".Mounts" in args[4] else "exited pcla-aw-test"
        with patch.object(Path, "exists", return_value=True):
            launcher.check_stack()
        with (patch.object(Path, "exists", lambda path: "PCLA" in path.parts),
              self.assertRaisesRegex(RuntimeError, "mounts: C:/repo/town01. Restore")):
            launcher.check_stack()
        self.assertEqual({entry.args[0] for entry in docker.call_args_list}, {"inspect"})

    @patch.object(launcher, "docker")
    def test_desktop_mounts_include_files_in_the_demo(self, docker):
        for prefix in ("C:/", "C:\\", "/run/desktop/mnt/host/c/", "/host_mnt/c/"):
            with self.subTest(prefix=prefix):
                file = "my repo/demo/autoware/runtime/zenoh_carla_bridge"
                docker.return_value = prefix + (file.replace("/", "\\") if "\\" in prefix else file)
                with patch.object(Path, "exists", return_value=False), self.assertRaisesRegex(
                        RuntimeError, "C:/" + file):
                    launcher.check_mounts(launcher.BRIDGE)

    @patch.object(launcher.socket, "create_connection")
    def test_slow_first_start_gets_fresh_clients(self, connection):
        carla, process, loading, ready = Mock(), Mock(), Mock(), Mock()
        loading.get_world.side_effect = RuntimeError("time-out of 20000ms while waiting for the simulator")
        ready.get_world.return_value.get_map.return_value.name = "Carla/Maps/Town01"
        carla.Client.side_effect = [loading, loading, ready]
        process.poll.return_value = None
        self.assertEqual(launcher.town01(carla, process), (ready, ready.get_world.return_value))

        carla.Client.side_effect = [loading]
        process.poll.side_effect = [None, 3]
        process.returncode = 3
        with self.assertRaisesRegex(RuntimeError, "CARLA exited with code 3"):
            launcher.town01(carla, process)

    def test_bridge_restarts_only_after_a_query_for_the_removed_car(self):
        pattern = re.search(r"grep -qE '(.+?)'", launcher.BRIDGE_COMMAND)[1]
        abort = "  what():  Responding error from function {}: Actor could not be found in the registry.  Actor Id: 197"
        for query in ("get_wheel_steer_angle", "get_physics_control"):
            self.assertRegex(abort.format(query), pattern)
        self.assertNotRegex(abort.format("spawn_actor"), pattern)
        self.assertNotRegex("  what():  time-out of 5000ms while waiting for the simulator", pattern)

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
