"""Launcher regression contracts migrated from the legacy utility test suite.

Every container call is mocked. Only the crash guard tests start processes, and
those run Python. Tests exercise the owning modules so mocking helper functions
does not depend on the public util facade internals.
"""
import json
import os
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

from utils import simulation_commands, simulation_handles, simulation_launch, simulation_setup
from metsr.tests.live import end_tree


def _launcher_options(sim_dir):
    return SimpleNamespace(
        num_simulations=1,
        sim_dirs=[str(sim_dir)],
        sim_dir="/opt/METS-R_SIM/METS_R/",
        repast_plugin_dir="/opt/Eclipse/plugins/",
        java_path="/opt/jdk/bin/",
        java_options="-Xms1G -Xmx3G",
        verbose=False,
        preparation_timings=[{"preparation": 0.25}],
    )


class _FakeProcess:
    def __init__(self, pid=4321):
        self.pid = pid
        self._returncode = None
        self.terminate_calls = 0
        self.kill_calls = 0
        self.wait_calls = []

    def poll(self):
        return self._returncode

    def terminate(self):
        self.terminate_calls += 1

    def kill(self):
        self.kill_calls += 1

    def wait(self, timeout=None):
        self.wait_calls.append(timeout)
        self._returncode = 0
        return 0


class OptimizedLauncherTests(unittest.TestCase):
    def test_package_and_training_default_to_the_rolling_java25_image(self):
        from metsr.simulation import TESTED_IMAGE

        root = Path(__file__).resolve().parents[2]
        self.assertEqual(TESTED_IMAGE, "ghcr.io/umnilab/mets-r_sim:java25")
        self.assertEqual(TESTED_IMAGE, simulation_commands.DEFAULT_METSR_SIM_IMAGE)
        self.assertIn("ARG SIMULATOR=" + TESTED_IMAGE, (root / "docker/training/Dockerfile").read_text())

    def test_docker_pull_overrides_and_digest_defaults(self):
        digest = "ghcr.io/umnilab/mets-r_sim@sha256:" + "b" * 64
        for image, policy, expected in (("sim:local", "never", "never"), (digest, None, "missing"),
                                        (digest, "always", "always")):
            with (
                self.subTest(image=image, policy=policy),
                tempfile.TemporaryDirectory() as directory,
                mock.patch.dict(os.environ, {"METSR_DOCKER_IMAGE": image}, clear=True),
                mock.patch.object(simulation_launch.subprocess, "run",
                                  return_value=subprocess.CompletedProcess([], 0, "container-id\n")),
            ):
                options = _launcher_options(directory)
                options.docker_pull = policy
                handles = simulation_launch.run_simulation_in_docker(options)
                self.assertEqual(handles[0].image, image)
                self.assertIn("--pull=" + expected, handles[0].command)
                handles.cleanup()

    def test_standalone_container_needs_no_repast_paths(self):
        options = SimpleNamespace(java_executable="/custom/java", jvm_options="-Xmx2G")
        with mock.patch.dict(os.environ, {}, clear=True):
            command, _ = simulation_commands._build_batch_java_command(
                options, 0, ".", container=True
            )
        self.assertEqual(command, ["/custom/java", "-Xmx2G", "-jar", "/opt/metsr/mets-r.jar"])

    def test_legacy_container_uses_local_repast_command(self):
        options = _launcher_options(".")
        options.container_use_repast = True
        with mock.patch.dict(os.environ, {}, clear=True):
            build = simulation_commands._build_batch_java_command
            command, _ = build(options, 0, ".", container=True)
            self.assertEqual(command, build(options, 0, ".")[0])
        self.assertEqual(command[0], "/opt/jdk/bin/java")
        self.assertIn("repast.simphony.batch.BatchMain", command)

    def test_docker_uses_java25_image_resources_jvm_jfr_and_scoped_cleanup(self):
        with tempfile.TemporaryDirectory() as directory:
            sim_dir = Path(directory)
            options = _launcher_options(sim_dir)
            options.docker_executable = "docker-test"
            options.docker_cpus = 3.5
            options.docker_memory = "6g"
            options.docker_cpuset_cpus = "2-5"
            options.docker_args = ["--security-opt", "no-new-privileges"]
            options.n_threads = 8
            options.n_partition = 4
            options.enable_jfr = True
            options.jfr_filename = "profiles/run_{index}.jfr"
            launch_result = subprocess.CompletedProcess(
                args=[],
                returncode=0,
                stdout="container-123\n",
                stderr="",
            )
            stop_result = subprocess.CompletedProcess(
                args=[],
                returncode=0,
                stdout="container-123\n",
                stderr="",
            )

            with (
                mock.patch.dict(os.environ, {}, clear=True),
                mock.patch.object(
                    simulation_launch.subprocess,
                    "run",
                    side_effect=[launch_result, stop_result],
                ) as run,
            ):
                handles = simulation_launch.run_simulation_in_docker(options)
                handle = handles[0]

                command = run.call_args_list[0].args[0]
                self.assertIsInstance(command, list)
                self.assertNotIn("shell", run.call_args_list[0].kwargs)
                self.assertEqual(command, handle.command)
                self.assertEqual(
                    command[:4],
                    ["docker-test", "run", "--pull=always", "-d"],
                )
                self.assertIn("--cpus", command)
                self.assertEqual(command[command.index("--cpus") + 1], "3.5")
                self.assertEqual(command[command.index("--memory") + 1], "6g")
                self.assertEqual(command[command.index("--cpuset-cpus") + 1], "2-5")
                self.assertIn("-Xms1G", command)
                self.assertIn("-Xmx3G", command)
                self.assertNotIn("-Xmx16G", command)
                self.assertTrue(
                    any(
                        item.startswith("-XX:StartFlightRecording=")
                        for item in command
                    )
                )
                self.assertEqual(
                    simulation_commands.DEFAULT_METSR_SIM_IMAGE,
                    "ghcr.io/umnilab/mets-r_sim:java25",
                )
                self.assertEqual(handle.image, simulation_commands.DEFAULT_METSR_SIM_IMAGE)
                self.assertEqual(command[command.index(handle.image) + 1], "java")
                self.assertEqual(command[-2:], ["-jar", "/opt/metsr/mets-r.jar"])
                self.assertNotIn("-cp", command)
                self.assertNotIn("@sha256:", handle.image)
                self.assertLess(
                    command.index("--pull=always"),
                    command.index(handle.image),
                )
                self.assertEqual(handle.container_id, "container-123")
                self.assertIsNone(handle.process)
                self.assertEqual(handle.identifier, "container-123")
                self.assertEqual(handle.resources["threads"], 8)
                self.assertEqual(handle.resources["partitions"], 4)
                self.assertEqual(handle.timings["preparation"], 0.25)
                self.assertIsNotNone(handle.timings["launch"])
                self.assertIs(handles, options.launch_handles)
                self.assertIs(options.launch_timings[0], handle._timings)

                handles.cleanup(timeout=7)
                handles.cleanup(timeout=7)

            self.assertEqual(run.call_count, 2)
            self.assertEqual(
                run.call_args_list[1].args[0],
                ["docker-test", "stop", "--time", "7", "container-123"],
            )

    def test_docker_uses_linux_callers_ids_for_the_writable_run_mount(self):
        with (
            tempfile.TemporaryDirectory() as directory,
            mock.patch.dict(os.environ, {}, clear=True),
            mock.patch.object(simulation_commands.platform, "system", return_value="Linux"),
            mock.patch.object(os, "geteuid", return_value=1000, create=True),
            mock.patch.object(os, "getegid", return_value=1234, create=True),
            mock.patch.object(simulation_launch.subprocess, "run",
                              return_value=subprocess.CompletedProcess([], 0, "container-id\n")),
        ):
            options = _launcher_options(directory)
            options.docker_args = ["--userns=host"]
            handle = simulation_launch.run_simulation_in_docker(options)[0]
            flags = handle.command[:handle.command.index(handle.image)]
            self.assertEqual(flags.count("--user"), 1)
            self.assertEqual(flags[flags.index("--user") + 1], "1000:1234")
            self.assertIn("--userns=host", flags)

    def test_docker_preserves_explicit_user_and_other_platform_defaults(self):
        cases = (
            ("Linux", 1000, False, ["--user", "2000:2001"]),
            ("Linux", 1000, False, ["--user=2000"]),
            ("Linux", 1000, False, ["-u", "alice"]),
            ("Linux", 1000, False, ["-u2000"]),
            ("Linux", 0, False, []),
            ("Linux", 1000, True, []),
            ("Windows", 1000, False, []),
            ("Darwin", 1000, False, []),
        )
        for system, uid, repast, args in cases:
            with (
                self.subTest(system=system, uid=uid, repast=repast, args=args),
                mock.patch.object(simulation_commands.platform, "system", return_value=system),
                mock.patch.object(os, "geteuid", return_value=uid, create=True),
                mock.patch.object(os, "getegid", return_value=1000, create=True),
            ):
                options = SimpleNamespace(container_use_repast=repast)
                self.assertEqual(simulation_commands._docker_user_args(options, args), [])

    def test_docker_rejects_pull_policy_override(self):
        with tempfile.TemporaryDirectory() as directory:
            sim_dir = Path(directory)
            options = _launcher_options(sim_dir)
            options.docker_executable = "docker-test"
            for docker_args in (["--pull", "never"], ["--pull=never"]):
                with self.subTest(docker_args=docker_args):
                    options.docker_args = docker_args
                    with mock.patch.object(simulation_launch.subprocess, "run") as run:
                        with self.assertRaisesRegex(
                            ValueError,
                            "docker_pull",
                        ):
                            simulation_launch.run_simulation_in_docker(options)
                    run.assert_not_called()

    def test_docker_cleanup_failure_can_be_retried(self):
        with tempfile.TemporaryDirectory() as directory:
            handle = simulation_handles.SimulationLaunchHandle(
                "docker",
                ["docker-test", "run"],
                directory,
                container_id="retry-container",
                docker_executable="docker-test",
            )
            failed = subprocess.CompletedProcess(
                args=[],
                returncode=1,
                stdout="",
                stderr="daemon unavailable",
            )
            succeeded = subprocess.CompletedProcess(
                args=[],
                returncode=0,
                stdout="retry-container\n",
                stderr="",
            )

            with mock.patch.object(
                simulation_launch.subprocess,
                "run",
                side_effect=[failed, succeeded],
            ) as run:
                with self.assertRaisesRegex(
                    RuntimeError,
                    "daemon unavailable",
                ):
                    handle.cleanup(timeout=2)
                self.assertFalse(handle.cleaned_up)

                handle.cleanup(timeout=2)
                self.assertTrue(handle.cleaned_up)

            self.assertEqual(run.call_count, 2)

    def test_launch_group_cleanup_attempts_all_handles(self):
        succeeds = mock.Mock()
        succeeds.identifier = "success"
        succeeds.cleanup.return_value = "stopped"
        fails = mock.Mock()
        fails.identifier = "failure"
        fails.cleanup.side_effect = RuntimeError("cannot stop")
        handles = simulation_handles.SimulationLaunchGroup([succeeds, fails])

        with self.assertRaisesRegex(
            RuntimeError,
            "Failed to clean up 1 METS-R launch resource",
        ):
            handles.cleanup(timeout=4)

        fails.cleanup.assert_called_once_with(timeout=4)
        succeeds.cleanup.assert_called_once_with(timeout=4)

    def test_crash_guard_stops_containers_only_without_a_cleanup(self):
        program = (
            "import os, sys, time\n"
            "from utils.simulation_handles import SimulationLaunchGroup, SimulationLaunchHandle\n"
            "handle = SimulationLaunchHandle('docker', [], '.', container_id='sim-1',\n"
            "                                docker_executable=sys.executable)\n"
            "group = SimulationLaunchGroup([handle]).stop_on_crash()\n"
            "if sys.argv[1] == 'cleanup':\n"
            "    group.cleanup(timeout=2)\n"
            "print('ready', flush=True)\n"
            "if sys.argv[1] == 'tree':\n"
            "    time.sleep(60)\n"
            # Like a native abort, this skips finally blocks and exit handlers.
            "os._exit(3)\n"
        )
        environment = dict(os.environ, PYTHONPATH=str(Path(__file__).resolve().parents[2]))
        for ending, expected in (("crash", "sim-1\n"), ("tree", "sim-1\n"), ("cleanup", "--time 2 sim-1\n")):
            with (
                self.subTest(ending=ending),
                # Windows keeps the directory of a process that is still ending.
                tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as directory,
            ):
                # Python stands in for Docker, so "stop" is the script that it runs.
                Path(directory, "stop").write_text(
                    "import sys\nopen('calls', 'a').write(' '.join(sys.argv[1:]) + '\\n')\n",
                    encoding="utf-8",
                )
                calls = Path(directory, "calls")
                with subprocess.Popen([sys.executable, "-c", program, ending], cwd=directory,
                                      env=environment, stdout=subprocess.PIPE) as process:
                    self.assertEqual(process.stdout.readline().strip(), b"ready")
                    if ending == "tree":
                        end_tree(process.pid)
                    code = process.wait(timeout=30)
                self.assertTrue(code if ending == "tree" else code == 3, code)
                deadline = time.monotonic() + 20
                while not (calls.exists() and calls.stat().st_size) and time.monotonic() < deadline:
                    time.sleep(0.05)
                self.assertEqual(calls.read_text(encoding="utf-8"), expected)

    def test_crash_guard_stops_processes_only_without_a_cleanup(self):
        program = (
            "import os, subprocess, sys, time\n"
            "from utils.simulation_handles import SimulationLaunchGroup, SimulationLaunchHandle\n"
            "child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)'],\n"
            "                         stdout=subprocess.PIPE)\n"
            "other = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(4)'],\n"
            "                         stdout=int(sys.argv[2]))\n"
            "group = SimulationLaunchGroup([SimulationLaunchHandle('java', [], '.', process=child)]).stop_on_crash()\n"
            "time.sleep(1)\n"
            "if sys.argv[1] == 'cleanup':\n"
            "    group.cleanup(timeout=5)\n"
            "print(child.pid, flush=True)\n"
            "os._exit(3)\n"
        )
        environment = dict(os.environ, PYTHONPATH=str(Path(__file__).resolve().parents[2]))
        for ending in ("crash", "cleanup"):
            with self.subTest(ending=ending):
                started = time.monotonic()
                result = subprocess.run([sys.executable, "-c", program, ending, "1"], capture_output=True,
                                        text=True, env=environment, timeout=60)
                self.assertEqual(result.returncode, 3, result.stderr)
                # The output ends with the other child, which the guard must leave alone.
                self.assertGreater(time.monotonic() - started, 4)
                deadline = time.monotonic() + 20
                while self._is_running(int(result.stdout)) and time.monotonic() < deadline:
                    time.sleep(0.05)
                self.assertFalse(self._is_running(int(result.stdout)))

    @staticmethod
    def _is_running(pid):
        if os.name == "nt":
            reply = subprocess.run(["tasklist", "/FI", f"PID eq {pid}", "/NH"], capture_output=True, text=True)
            return str(pid) in reply.stdout
        try:
            os.kill(pid, 0)
            return "\nState:\tZ" not in Path(f"/proc/{pid}/status").read_text(encoding="utf-8")
        except ProcessLookupError:
            return False
        except OSError:  # No /proc, or the process has just ended.
            return True

    def test_windows_shell_args_preserve_legacy_option_paths(self):
        with mock.patch.object(simulation_commands.platform, "system", return_value="Windows"):
            args = simulation_commands._shell_args(
                r'-Dconfig="C:\Program Files\METS R\config.properties" -Xmx4G'
            )

        self.assertEqual(
            args,
            [r"-Dconfig=C:\Program Files\METS R\config.properties", "-Xmx4G"],
        )

    def test_absolute_jfr_filename_inside_run_is_container_relative(self):
        with tempfile.TemporaryDirectory() as directory:
            sim_dir = Path(directory) / "run"
            sim_dir.mkdir()
            absolute_jfr = sim_dir / "profiles" / "absolute.jfr"
            options = _launcher_options(sim_dir)
            options.enable_jfr = True
            options.jfr_filename = str(absolute_jfr)
            launch_result = subprocess.CompletedProcess(
                args=[],
                returncode=0,
                stdout="container-jfr\n",
                stderr="",
            )

            with mock.patch.object(
                simulation_launch.subprocess,
                "run",
                return_value=launch_result,
            ) as run:
                handles = simulation_launch.run_simulation_in_docker(options)

            command = run.call_args.args[0]
            recording_argument = next(
                item
                for item in command
                if item.startswith("-XX:StartFlightRecording=")
            )
            self.assertIn("filename=profiles/absolute.jfr", recording_argument)
            self.assertNotIn(str(sim_dir.resolve()), recording_argument)
            self.assertEqual(
                handles[0].resources["jfr"]["filename"],
                "profiles/absolute.jfr",
            )
            self.assertTrue(absolute_jfr.parent.is_dir())

    def test_jfr_filename_outside_run_is_rejected_before_launch(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            sim_dir = root / "run"
            sim_dir.mkdir()
            outside_jfr = root / "outside.jfr"
            options = _launcher_options(sim_dir)
            options.enable_jfr = True
            options.jfr_filename = str(outside_jfr)

            with mock.patch.object(simulation_launch.subprocess, "run") as run:
                with self.assertRaisesRegex(
                    ValueError,
                    "jfr_filename must resolve inside simulation run directory",
                ):
                    simulation_launch.run_simulation_in_docker(options)

            run.assert_not_called()
            self.assertFalse(outside_jfr.exists())

    def test_relative_jfr_filename_traversal_is_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            sim_dir = root / "run"
            sim_dir.mkdir()
            options = _launcher_options(sim_dir)
            options.enable_jfr = True
            options.jfr_filename = "../outside.jfr"

            with mock.patch.object(simulation_launch.subprocess, "run") as run:
                with self.assertRaisesRegex(
                    ValueError,
                    "jfr_filename must resolve inside simulation run directory",
                ):
                    simulation_launch.run_simulation_in_docker(options)

            run.assert_not_called()

    def test_jfr_options_cannot_override_scoped_filename(self):
        unsafe_options = (
            "-XX:StartFlightRecording=filename=../raw.jfr",
            "settings=profile,filename=../fragment.jfr",
            {"filename": "../dict.jfr", "settings": "profile"},
            ["settings=profile", "filename=../list.jfr"],
        )
        with tempfile.TemporaryDirectory() as directory:
            sim_dir = Path(directory)
            for unsafe in unsafe_options:
                with self.subTest(jfr_options=unsafe):
                    options = _launcher_options(sim_dir)
                    options.enable_jfr = True
                    options.jfr_options = unsafe
                    with mock.patch.object(simulation_launch.subprocess, "run") as run:
                        with self.assertRaisesRegex(
                            ValueError,
                            "use jfr_filename",
                        ):
                            simulation_launch.run_simulation_in_docker(options)
                    run.assert_not_called()

    def test_standalone_jfr_ignores_the_java_8_unlock_flag(self):
        with tempfile.TemporaryDirectory() as directory, mock.patch.dict(os.environ, {}, clear=True):
            options = _launcher_options(directory)
            options.enable_jfr = options.jfr_unlock_commercial_features = True
            options.simulator_jar = str(Path(directory) / "mets-r.jar")
            for container in (False, True):
                with self.subTest(container=container):
                    command, _ = simulation_commands._build_batch_java_command(
                        options, 0, directory, container=container
                    )
                    self.assertNotIn("-XX:+UnlockCommercialFeatures", command)
                    self.assertIn("-XX:StartFlightRecording=filename=profiles/metsr_0.jfr,dumponexit=true", command)
                    self.assertEqual(command[-1], "/opt/metsr/mets-r.jar" if container else options.simulator_jar)

    def test_jfr_option_formats_preserve_fragments_and_recording_controls(self):
        formats = (
            " ,settings=profile,disk=true, ",
            ["settings=profile", "disk=true"],
            {"settings": "profile", "disk": True, "unused": None},
        )
        with tempfile.TemporaryDirectory() as directory:
            for fragments in formats:
                with self.subTest(fragments=fragments):
                    options = _launcher_options(directory)
                    options.jfr_options = fragments
                    options.jfr_duration = "30s"
                    options.jfr_unlock_commercial_features = True
                    with mock.patch.dict(os.environ, {}, clear=True):
                        command, recording = simulation_commands._build_batch_java_command(
                            options, 0, directory
                        )
                    self.assertIn("-XX:+UnlockCommercialFeatures", command)
                    self.assertIn(
                        "-XX:StartFlightRecording=filename=profiles/metsr_0.jfr,"
                        "dumponexit=true,duration=30s,settings=profile,disk=true",
                        command,
                    )
                    self.assertEqual(recording, {
                        "enabled": True, "filename": "profiles/metsr_0.jfr",
                    })

    def test_appcontainer_uses_argv_returns_process_handle_and_terminates_once(self):
        with tempfile.TemporaryDirectory() as directory:
            sim_dir = Path(directory)
            options = _launcher_options(sim_dir)
            options.verbose = True
            options.appcontainer_executable = "apptainer-test"
            options.appcontainer_image = "docker://example/sim@sha256:abc"
            options.appcontainer_args = ["--containall"]
            options.appcontainer_cpus = 2
            options.appcontainer_memory = "4g"
            process = _FakeProcess()

            with (
                mock.patch.object(simulation_launch.subprocess, "Popen", return_value=process) as popen,
                mock.patch("builtins.print"),
            ):
                handles = simulation_launch.run_simulation_in_appcontainer(options)
                handle = handles[0]
                command = popen.call_args.args[0]

                self.assertIsInstance(command, list)
                self.assertNotIn("shell", popen.call_args.kwargs)
                self.assertEqual(command[:3], ["apptainer-test", "exec", "--containall"])
                self.assertEqual(command[command.index("--cpus") + 1], "2")
                self.assertEqual(command[command.index("--memory") + 1], "4g")
                self.assertIn("docker://example/sim@sha256:abc", command)
                self.assertIs(handle.process, process)
                self.assertEqual(handle.identifier, 4321)
                self.assertEqual(handle.pid, 4321)
                self.assertEqual(handle.backend, "appcontainer")

                handle.cleanup(timeout=3)
                handle.cleanup(timeout=3)

            self.assertEqual(process.terminate_calls, 1)
            self.assertEqual(process.kill_calls, 0)
            self.assertEqual(process.wait_calls, [3])

    def test_appcontainer_defaults_to_java25_docker_image(self):
        with tempfile.TemporaryDirectory() as directory:
            sim_dir = Path(directory)
            options = _launcher_options(sim_dir)
            options.verbose = True
            options.appcontainer_executable = "apptainer-test"
            process = _FakeProcess()

            with (
                mock.patch.dict(os.environ, {}, clear=True),
                mock.patch.object(simulation_launch.subprocess, "Popen", return_value=process) as popen,
                mock.patch("builtins.print"),
            ):
                handles = simulation_launch.run_simulation_in_appcontainer(options)

            handle = handles[0]
            command = popen.call_args.args[0]
            self.assertEqual(
                simulation_commands.DEFAULT_METSR_SIM_APPCONTAINER_IMAGE,
                "docker://ghcr.io/umnilab/mets-r_sim:java25",
            )
            self.assertEqual(handle.image, simulation_commands.DEFAULT_METSR_SIM_APPCONTAINER_IMAGE)
            self.assertEqual(command[command.index(handle.image) + 1:],
                             ["java", "-Xms1G", "-Xmx3G", "-jar", "/opt/metsr/mets-r.jar"])
            self.assertIn(handle.image, command)
            self.assertNotIn("@sha256:", handle.image)

            handles.cleanup()

    def test_thin_preparation_writes_only_mutable_files_and_retargets_data_paths(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "data"
            source.mkdir()
            (source / "log4j.properties").write_text("log=true\n", encoding="utf-8")
            (source / "Data.properties.Template").write_text(
                "NETWORK_LISTEN_PORT = 1\n"
                "NETWORK_FILE = data/NYC/facility/road/nyc.net.xml\n"
                "N_THREADS = 1\n"
                "N_PARTITION = 1\n",
                encoding="utf-8",
            )
            immutable_file = source / "large-immutable-input.bin"
            immutable_file.write_bytes(b"immutable")
            run_dir = root / "run"
            options = SimpleNamespace(
                name="thin",
                random_seeds=[42],
                num_simulations=1,
                metsr_port=[61279],
                template="Template",
                thin_run=True,
                thin_run_data_source=str(source),
                thin_run_data_target="/opt/metsr-inputs",
                n_threads=12,
                n_partition=4,
            )

            old_cwd = os.getcwd()
            try:
                os.chdir(root)
                with mock.patch.object(simulation_setup, "get_sim_dir", return_value=str(run_dir)):
                    roots = simulation_setup.prepare_sim_dirs(options)
            finally:
                os.chdir(old_cwd)

            generated = run_dir / "data" / "Data.properties"
            properties = generated.read_text(encoding="utf-8")
            manifest = json.loads(
                (run_dir / "data" / ".metsr_hpc_inputs.json").read_text(
                    encoding="utf-8"
                )
            )
            self.assertEqual(roots, [str(run_dir)])
            self.assertTrue(generated.is_file())
            self.assertTrue((run_dir / "logs").is_dir())
            self.assertEqual(
                manifest,
                {
                    "schema_version": 1,
                    "host_data_source": str(source.resolve()),
                    "container_data_target": "/opt/metsr-inputs",
                },
            )
            self.assertFalse((run_dir / "data" / immutable_file.name).exists())
            self.assertIn(
                "NETWORK_FILE = /opt/metsr-inputs/NYC/facility/road/nyc.net.xml",
                properties,
            )
            self.assertIn("N_THREADS = 12", properties)
            self.assertIn("N_PARTITION = 4", properties)
            self.assertEqual(options.thin_run_data_source, str(source.resolve()))
            self.assertEqual(options.thin_run_data_target, "/opt/metsr-inputs")
            self.assertTrue(options.preparation_timings[0]["thin_run"])
            self.assertGreaterEqual(options.preparation_time, 0.0)

    def test_thin_preparation_rejects_stale_nonempty_data_directory(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "data"
            source.mkdir()
            (source / "log4j.properties").write_text("log=true\n", encoding="utf-8")
            (source / "Data.properties.Template").write_text(
                "NETWORK_LISTEN_PORT = 1\n",
                encoding="utf-8",
            )
            run_dir = root / "run"
            run_data = run_dir / "data"
            run_data.mkdir(parents=True)
            run_log4j = run_dir / "log4j.properties"
            run_log4j.write_text("keep=true\n", encoding="utf-8")
            stale_file = run_data / "immutable-stale.bin"
            stale_file.write_bytes(b"do-not-delete")
            options = SimpleNamespace(
                name="thin-stale",
                random_seeds=[42],
                num_simulations=1,
                metsr_port=[61280],
                template="Template",
                thin_run=True,
                thin_run_data_source=str(source),
                thin_run_data_target="/opt/metsr-inputs",
            )

            old_cwd = os.getcwd()
            try:
                os.chdir(root)
                with mock.patch.object(
                    simulation_setup,
                    "get_sim_dir",
                    return_value=str(run_dir),
                ):
                    with self.assertRaisesRegex(
                        FileExistsError,
                        "Refusing to reuse thin-run data directory",
                    ):
                        simulation_setup.prepare_sim_dirs(options)
            finally:
                os.chdir(old_cwd)

            self.assertEqual(stale_file.read_bytes(), b"do-not-delete")
            self.assertEqual(
                run_log4j.read_text(encoding="utf-8"),
                "keep=true\n",
            )
            self.assertFalse((run_dir / "logs").exists())
            self.assertFalse(
                (run_data / ".metsr_hpc_inputs.json").exists()
            )

    def test_thread_and_partition_lists_are_indexed_per_instance(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "data"
            source.mkdir()
            (source / "log4j.properties").write_text("log=true\n", encoding="utf-8")
            (source / "Data.properties.Template").write_text(
                "NETWORK_LISTEN_PORT = 1\n"
                "N_THREADS = 1\n"
                "N_PARTITION = 1\n",
                encoding="utf-8",
            )
            run_dirs = [root / "run-0", root / "run-1"]
            options = SimpleNamespace(
                name="thin-multi",
                random_seeds=[41, 42],
                num_simulations=2,
                metsr_port=[61281, 61282],
                template="Template",
                thin_run=True,
                thin_run_data_source=str(source),
                thin_run_data_target="/opt/metsr-inputs",
                n_threads=[4, 8],
                n_partition=[2, 4],
            )

            old_cwd = os.getcwd()
            try:
                os.chdir(root)
                with mock.patch.object(
                    simulation_setup,
                    "get_sim_dir",
                    side_effect=[str(run_dir) for run_dir in run_dirs],
                ):
                    simulation_setup.prepare_sim_dirs(options)
            finally:
                os.chdir(old_cwd)

            properties = [
                (run_dir / "data" / "Data.properties").read_text(
                    encoding="utf-8"
                )
                for run_dir in run_dirs
            ]
            self.assertIn("N_THREADS = 4", properties[0])
            self.assertIn("N_PARTITION = 2", properties[0])
            self.assertIn("N_THREADS = 8", properties[1])
            self.assertIn("N_PARTITION = 4", properties[1])

    def test_charging_defaults_and_overrides_with_current_and_legacy_templates(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "Data.properties.Legacy").write_text("RANDOM_SEED = 1", encoding="utf-8")
            for source, template in ((Path(__file__).resolve().parents[2] / "data", "Template"),
                                     (root, "Legacy")):
                with self.subTest(template=template):
                    simulation_setup.modify_property_file(
                        {}, str(source), directory, 61200, 0, template
                    )
                    output = (root / "Data.properties").read_text().splitlines()
                    self.assertIn("CHARGING_TAPER_START_SOC = 0.8", output)
                    self.assertIn("CHARGING_TARGET_SOC = 0.9", output)

                    options = SimpleNamespace(
                        charging_taper_start_soc=[0.7, 1.0], charging_target_soc=0.85
                    )
                    for index, taper in enumerate(options.charging_taper_start_soc):
                        simulation_setup.modify_property_file(
                            options, str(source), directory, 61200, index, template
                        )
                        output = (root / "Data.properties").read_text().splitlines()
                        self.assertEqual(
                            [s for s in output if s.startswith("CHARGING_TAPER_START_SOC")],
                            [f"CHARGING_TAPER_START_SOC = {taper}"],
                        )
                        self.assertEqual(
                            [s for s in output if s.startswith("CHARGING_TARGET_SOC")],
                            ["CHARGING_TARGET_SOC = 0.85"],
                        )

    def test_charging_soc_ranges(self):
        for key in ("CHARGING_TAPER_START_SOC", "CHARGING_TARGET_SOC"):
            invalid = [-0.1, 1.1, True, "80%", float("nan"), float("inf")]
            if key == "CHARGING_TARGET_SOC":
                invalid.append(0)
            for value in invalid:
                with self.subTest(key=key, value=value), self.assertRaisesRegex(ValueError, key.lower()):
                    simulation_setup._property_override_value(key, {key.lower(): value}, 61200, 0)
            self.assertEqual(
                simulation_setup._property_override_value(key, {key.lower(): [0.8, 1.0]}, 61200, 1),
                (True, 1.0),
            )
        self.assertEqual(
            simulation_setup._property_override_value(
                "CHARGING_TAPER_START_SOC", {"charging_taper_start_soc": 0}, 61200, 0
            ),
            (True, 0),
        )

    def test_property_file_aliases_preserve_extensions_and_explicit_overrides(self):
        template = (
            "ZONES_SHAPEFILE = original\n"
            "ZONES_CSV = original\n"
            "CHARGER_SHAPEFILE = original\n"
            "CHARGER_CSV = original\n"
            "RH_DEMAND_SHARABLE = false\n"
            "MixedCaseProperty = original\n"
        )
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "source"
            source.mkdir()
            (source / "Data.properties.Template").write_text(template, encoding="utf-8")
            destination = Path(directory) / "run"
            destination.mkdir()
            options = {
                "zone_file": "zones.SHP",
                "zones_csv": "explicit.csv",
                "charging_station_file": "chargers",
                "rh_wait_file": "wait.csv",
                "mixed_case_property": 7,
            }
            for configured in (options, SimpleNamespace(**options)):
                with self.subTest(options_type=type(configured).__name__):
                    simulation_setup.modify_property_file(
                        configured, str(source), str(destination), 61200, 0, "Template"
                    )
                    generated = (destination / "Data.properties").read_text(encoding="utf-8")
                    self.assertTrue(generated.startswith(
                        "ZONES_SHAPEFILE = zones.SHP\n"
                        "ZONES_CSV = explicit.csv\n"
                        "CHARGER_SHAPEFILE = chargers.shp\n"
                        "CHARGER_CSV = chargers.csv\n"
                        "RH_DEMAND_SHARABLE = true\n"
                        "MixedCaseProperty = 7\n"
                    ))

    def test_sharing_or_waiting_inputs_enable_shared_rides(self):
        key = "RH_DEMAND_SHARABLE"
        for name in ("rh_share_file", "rh_share_percentage", "rh_wait_file", "rh_waiting_time"):
            with self.subTest(name=name):
                self.assertEqual(
                    simulation_setup._property_override_value(key, {name: "input"}, 61200, 0), (True, True))
        self.assertFalse(simulation_setup._property_override_value(key, {}, 61200, 0)[0])
        self.assertEqual(simulation_setup._property_override_value(
            key, {"rh_demand_sharable": False, "rh_share_file": "input"}, 61200, 0), (True, False))

    def test_template_lists_each_key_once_and_names_existing_inputs(self):
        root = Path(__file__).resolve().parents[2]
        lines = (root / "data/Data.properties.Template").read_text(encoding="utf-8").splitlines()
        entries = [[part.strip() for part in line.split("=", 1)]
                   for line in lines if "=" in line and not line.lstrip().startswith("#")]
        keys = [key for key, _ in entries]
        self.assertEqual(sorted(keys), sorted(set(keys)))
        for key, value in entries:
            # The shapefile network is not part of this repository. Run
            # configurations replace it with a SUMO network.
            if value.startswith("data/") and not key.startswith(("ROADS_", "LANES_")):
                with self.subTest(key=key):
                    self.assertTrue((root / value).is_file(), value)

    def test_docker_thin_run_adds_read_only_static_input_mount(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            sim_dir = root / "run"
            (sim_dir / "data").mkdir(parents=True)
            (sim_dir / "data" / "Data.properties").write_text(
                "NETWORK_FILE = /opt/static/network.xml\n",
                encoding="utf-8",
            )
            static_data = root / "static"
            static_data.mkdir()
            options = _launcher_options(sim_dir)
            options.thin_run = True
            options.thin_run_data_source = str(static_data)
            options.thin_run_data_target = "/opt/static"
            result = subprocess.CompletedProcess(
                args=[],
                returncode=0,
                stdout="thin-container\n",
                stderr="",
            )

            with mock.patch.object(simulation_launch.subprocess, "run", return_value=result) as run:
                simulation_launch.run_simulation_in_docker(options)

            command = run.call_args.args[0]
            mounts = [
                command[index + 1]
                for index, value in enumerate(command)
                if value == "--mount"
            ]
            self.assertEqual(len(mounts), 2)
            self.assertIn(
                (
                    f"type=bind,source={static_data.resolve()},target=/opt/static,"
                    "readonly"
                ),
                mounts,
            )

    def test_handle_extracts_connection_network_and_fleet_timings_from_log(self):
        with tempfile.TemporaryDirectory() as directory:
            log_path = Path(directory) / "mets_r.log"
            log_path.write_text(
                "100 Connection object created.\n"
                "600 Connected to controller\n"
                "800 Building subcontexts\n"
                "2800 City initialized!\n"
                "3000 VehicleContext creation\n"
                "4500 Total EV buses generated\n",
                encoding="utf-8",
            )
            handle = simulation_handles.SimulationLaunchHandle(
                "process",
                ["java"],
                directory,
                process=_FakeProcess(),
                log_path=str(log_path),
            )

            timings = handle.timings

            self.assertEqual(timings["connection"], 0.5)
            self.assertEqual(timings["network_load"], 2.2)
            self.assertEqual(timings["fleet_spawn"], 1.5)


if __name__ == "__main__":
    unittest.main()
