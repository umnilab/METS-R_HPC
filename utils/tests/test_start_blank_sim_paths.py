"""Startup must explain a stale shell directory before touching Docker."""

from contextlib import ExitStack
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest import mock

from utils import start_blank_sim


class StartBlankSimPathTests(unittest.TestCase):
    def test_town_config_lookup_loads_relocated_configs_and_inheritance(self):
        from utils.configuration import _load_raw_config

        cases = {
            "Town05": "run_cosim_CARLAT5.json",
            "Town06": "run_cosim_CARLAT6.json",
            "Town10": "run_cosim_CARLAT10.json",
            "Town12": "run_cosim_CARLAT12.json",
        }
        for town, filename in cases.items():
            with self.subTest(town=town):
                config_path = start_blank_sim.config_for_town(town)
                self.assertEqual(config_path.name, filename)
                config = _load_raw_config(config_path)
                self.assertIn("random_seeds", config)
                self.assertIn("num_simulations", config)
                self.assertNotIn("parent_config", config)

    def test_custom_maps_need_an_explicit_config(self):
        with self.assertRaisesRegex(ValueError, "--config"):
            start_blank_sim.config_for_town("custom")

    def test_absolute_script_path_does_not_need_cwd(self):
        script_path = Path(start_blank_sim.__file__).resolve()
        with ExitStack() as patches:
            patches.enter_context(mock.patch.object(Path, "cwd", side_effect=FileNotFoundError))
            if os.name == "posix":
                patches.enter_context(mock.patch.object(os, "getcwd", side_effect=FileNotFoundError))
            self.assertEqual(
                start_blank_sim.script_directory(str(script_path)), script_path.parent
            )

    @unittest.skipUnless(os.name == "posix", "Windows symlinks require additional permissions")
    def test_absolute_symlink_uses_real_script_directory(self):
        script_path = Path(start_blank_sim.__file__).resolve()
        with tempfile.TemporaryDirectory() as directory:
            link = Path(directory) / "launcher.py"
            link.symlink_to(script_path)
            self.assertEqual(start_blank_sim.script_directory(str(link)), script_path.parent)

    def test_relative_script_path_uses_actual_cwd(self):
        with mock.patch.dict(os.environ, {"PWD": "/unrelated/stale/path"}):
            self.assertEqual(
                start_blank_sim.script_directory("utils/start_blank_sim.py"),
                Path.cwd().joinpath("utils").resolve(),
            )

    def test_relative_script_path_reports_unavailable_cwd_without_chdir(self):
        with (
            mock.patch.object(Path, "cwd", side_effect=FileNotFoundError),
            mock.patch.object(os, "chdir") as chdir,
            mock.patch.dict(os.environ, {"PWD": str(Path(__file__).resolve().parents[2])}),
        ):
            with self.assertRaisesRegex(
                start_blank_sim.WorkingDirectoryUnavailable,
                "Change to a writable folder",
            ):
                start_blank_sim.script_directory("start_blank_sim.py")
            chdir.assert_not_called()

    def test_main_checks_cwd_before_container_or_network_operations(self):
        effect_names = (
            "check_docker_ready", "port_reachable", "prepare_blank_config",
            "start_metsr_docker_container", "stop_metsr_docker_container",
            "maintain_launcher", "wait_for_port", "wait_for_port_release",
        )
        fake_util = SimpleNamespace(clear_all=mock.Mock())
        with (
            ExitStack() as patches,
            mock.patch.object(sys, "argv", ["start_blank_sim.py", "--town", "Town12"]),
            mock.patch.object(Path, "cwd", side_effect=FileNotFoundError),
            mock.patch.dict(sys.modules, {"metsr.utils.util": fake_util}),
        ):
            effects = [
                patches.enter_context(mock.patch.object(start_blank_sim, name))
                for name in effect_names
            ]
            with self.assertRaises(start_blank_sim.WorkingDirectoryUnavailable):
                start_blank_sim.main()
            for effect in effects:
                effect.assert_not_called()
            fake_util.clear_all.assert_not_called()

    def test_container_is_started_by_the_shared_launcher(self):
        from utils import simulation_launch

        for image, expected in ((None, "from-config"), ("custom:image", "custom:image")):
            config = SimpleNamespace(docker_image="from-config", sim_dirs=["run"])
            with (
                self.subTest(image=image),
                mock.patch.object(simulation_launch, "run_simulation_in_docker",
                                  return_value=[SimpleNamespace(container_id="abc")]) as run,
                mock.patch.object(subprocess, "run", side_effect=AssertionError("Docker called directly")),
            ):
                self.assertEqual(start_blank_sim.start_metsr_docker_container(config, image), "abc")
                run.assert_called_once_with(config)
                self.assertEqual(config.docker_image, expected)

    def test_startup_timeout_shows_the_simulator_error(self):
        from utils import simulation_diagnostics

        with (
            mock.patch.object(sys, "argv", ["start_blank_sim.py", "--town", "Town05"]),
            mock.patch("builtins.print"),
            mock.patch.multiple(
                start_blank_sim, check_docker_ready=mock.DEFAULT,
                port_reachable=mock.Mock(return_value=False),
                prepare_blank_config=mock.Mock(return_value=(SimpleNamespace(), "run-folder")),
                start_metsr_docker_container=mock.Mock(return_value="abc"),
                wait_for_port=mock.Mock(return_value=False),
                stop_metsr_docker_container=mock.DEFAULT) as effects,
            mock.patch.object(simulation_diagnostics, "read_fatal_simulator_error",
                              return_value="Unknown CAR_FOLLOWING_MODEL 'KRAUS'") as read,
        ):
            with self.assertRaisesRegex(RuntimeError, "KRAUS"):
                start_blank_sim.main()
            read.assert_called_once_with("run-folder")
            start_blank_sim.start_metsr_docker_container.assert_called_once_with(mock.ANY, None)
            effects["stop_metsr_docker_container"].assert_called_once_with("abc")

    def test_port_wait_stops_when_the_launched_container_exits(self):
        with (
            mock.patch.object(start_blank_sim, "port_reachable", return_value=False),
            mock.patch("utils.simulation_diagnostics.read_fatal_simulator_error",
                       return_value="container exited with code 1") as read,
            mock.patch.object(start_blank_sim.time, "sleep", side_effect=AssertionError("unexpected retry")),
        ):
            with self.assertRaisesRegex(RuntimeError, "exited with code 1"):
                start_blank_sim.wait_for_port("localhost", 4000, 300, 0.5, sim_folder="run")
            read.assert_called_once_with("run")

    def test_cli_reports_unavailable_cwd_without_traceback_for_both_file_forms(self):
        source = Path(start_blank_sim.__file__).read_text(encoding="utf-8")
        for script_file in (start_blank_sim.__file__, "start_blank_sim.py"):
            with (
                self.subTest(script_file=script_file),
                mock.patch.object(Path, "cwd", side_effect=FileNotFoundError),
                mock.patch.object(sys, "argv", [script_file, "--town", "Town12"]),
                mock.patch.object(socket, "create_connection", side_effect=OSError) as connect,
                mock.patch.object(subprocess, "run", side_effect=AssertionError) as run,
                mock.patch.object(subprocess, "Popen", side_effect=AssertionError) as popen,
            ):
                with self.assertRaises(SystemExit) as raised:
                    exec(
                        compile(source, script_file, "exec"),
                        {"__name__": "__main__", "__file__": script_file},
                    )
                self.assertIn("current working directory is unavailable", str(raised.exception))
                self.assertIn("python -m metsr.utils.start_blank_sim", str(raised.exception))
                connect.assert_not_called()
                run.assert_not_called()
                popen.assert_not_called()

    @unittest.skipUnless(os.name == "posix", "POSIX allows deleting an active cwd")
    def test_cli_with_actually_deleted_cwd(self):
        script = str(Path(start_blank_sim.__file__).resolve())
        child = """
import os
from pathlib import Path
import sys
import tempfile
import socket
import subprocess

def forbidden(*args, **kwargs):
    raise AssertionError('No network or process action is allowed in this regression test')

socket.create_connection = forbidden
subprocess.run = forbidden
subprocess.Popen = forbidden

script = sys.argv[1]
source = Path(script).read_text(encoding='utf-8')
directory = tempfile.mkdtemp()
os.chdir(directory)
os.rmdir(directory)
sys.argv = [script, '--town', 'Town12']
exec(compile(source, script, 'exec'), {'__name__': '__main__', '__file__': script})
"""
        result = subprocess.run(
            [sys.executable, "-c", child, script],
            capture_output=True,
            text=True,
            timeout=10,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("current working directory is unavailable", result.stderr)
        self.assertNotIn("Traceback", result.stderr)


if __name__ == "__main__":
    unittest.main()
