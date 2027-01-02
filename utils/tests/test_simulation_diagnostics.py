"""Startup diagnostics work even after Docker removes a failed simulator."""

import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from utils import simulation_diagnostics as diagnostics
from utils.simulation_handles import _write_metsr_container_id


class StartupDiagnosticTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.folder = Path(directory.name)
        self.container = "1ab2" * 16
        _write_metsr_container_id(self.folder, self.container)
        self.startup = Path(diagnostics._startup_log(self.folder, self.container))
        docker = patch.object(diagnostics.subprocess, "run")
        self.run = docker.start()
        self.addCleanup(docker.stop)

    def test_log_tail_reads_only_the_last_bytes(self):
        tail = b"x" * diagnostics.LOG_TAIL_BYTES
        self.startup.write_bytes(b"discarded prefix\n" + tail)
        self.assertEqual(diagnostics._log_tail(self.startup), tail.decode())

    def test_saved_jvm_exception_survives_container_removal(self):
        self.startup.write_text(
            'Exception in thread "main" java.lang.ExceptionInInitializerError\n'
            "Caused by: java.lang.IllegalArgumentException: invalid input\n"
        )
        self.run.return_value = subprocess.CompletedProcess([], 1, "", "Error: No such object")
        error = diagnostics.read_fatal_simulator_error(self.folder)
        self.assertIn("invalid input", error)
        self.assertEqual(self.run.call_args.args[0][-1], self.container)

    def test_retained_container_reports_exit_code_and_oom(self):
        state = dict(Status="exited", Running=False, ExitCode=137, OOMKilled=True)
        self.run.side_effect = [
            subprocess.CompletedProcess([], 0, json.dumps(state), ""),
            subprocess.CompletedProcess([], 0, "Loading roads", ""),
        ]
        error = diagnostics.read_fatal_simulator_error(self.folder)
        self.assertIn("exited with code 137 (out of memory)", error)
        self.assertIn("Loading roads", error)
        self.assertEqual([call.kwargs["timeout"] for call in self.run.call_args_list],
                         [diagnostics.DOCKER_PROBE_TIMEOUT_S] * 2)

    def test_slow_start_and_unavailable_docker_are_not_fatal(self):
        self.startup.write_text("Building subcontexts\n")
        self.run.return_value = subprocess.CompletedProcess([], 0, '{"Running":true}', "")
        self.assertIsNone(diagnostics.read_fatal_simulator_error(self.folder))
        self.run.assert_called_once()
        self.run.return_value = subprocess.CompletedProcess([], 1, "", "permission denied")
        self.assertIsNone(diagnostics.read_fatal_simulator_error(self.folder))
        self.run.side_effect = subprocess.TimeoutExpired("docker", diagnostics.DOCKER_PROBE_TIMEOUT_S)
        self.assertIsNone(diagnostics.read_fatal_simulator_error(self.folder))

    def test_invalid_or_missing_id_never_probes_docker(self):
        _write_metsr_container_id(self.folder, "--help")
        self.assertIsNone(diagnostics.read_fatal_simulator_error(self.folder))
        self.assertIsNone(diagnostics.read_fatal_simulator_error(self.folder / "missing"))
        self.run.assert_not_called()
