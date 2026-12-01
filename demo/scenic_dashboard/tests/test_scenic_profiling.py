"""Sampling attribution and lifecycle checks without simulator connections."""
import importlib.util
from contextlib import redirect_stderr, redirect_stdout
import io
import json
import os
from pathlib import Path
import tempfile
import time
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from utils.dashboard import profiling


def frame(file, name, seconds, children=(), synthetic=False):
    return SimpleNamespace(file_path=file, line_no=1, function=name,
                           total_self_time=seconds, children=children,
                           is_synthetic=synthetic)


def sampled_session(root, count=10, duration=23.0):
    return SimpleNamespace(root_frame=Mock(return_value=root),
                           sample_count=count, duration=duration)


class ProfilingUnitTests(unittest.TestCase):
    def test_carla_wrappers_preserve_calls_restore_on_error_and_do_not_clobber_new_patch(self):
        received = []

        class World:
            def tick(self, *args, **kwargs):
                received.append((self, args, kwargs))
                return "native result"

        original = World.tick
        state = {}
        with patch.object(profiling, "_CARLA_METHODS", {"World": ("tick", "missing")}), \
                patch.object(profiling.importlib, "import_module", return_value=SimpleNamespace(World=World)):
            with self.assertRaisesRegex(ValueError, "cancel"), profiling._instrument_carla(state):
                instance = World()
                self.assertEqual(instance.tick(7, wait=True), "native result")
                self.assertEqual(received, [(instance, (7,), {"wait": True})])
                raise ValueError("cancel")
            self.assertIs(World.tick, original)
            self.assertEqual(state["carla_instrumentation"]["instrumented_methods"], ["World.tick"])
            self.assertIn("World.missing", state["carla_instrumentation"]["unavailable_methods"])
            replacement = lambda self: "new patch"
            with profiling._instrument_carla({}):
                World.tick = replacement
            self.assertIs(World.tick, replacement)

    def test_disabled_calls_once_without_importing_dependencies_or_writing_files(self):
        with tempfile.TemporaryDirectory() as temporary:
            callback = Mock(return_value=130)
            with patch.object(profiling, "_dependencies", side_effect=AssertionError("unexpected import")):
                self.assertEqual(profiling.run_profiled_batch({}, temporary, callback), 130)
            callback.assert_called_once_with()
            self.assertEqual(list(Path(temporary).iterdir()), [])

    def test_missing_dependency_fails_before_callback_with_actionable_manifest(self):
        with tempfile.TemporaryDirectory() as temporary:
            callback = Mock()
            with patch.object(profiling.importlib, "import_module", side_effect=ImportError("missing")):
                with self.assertRaisesRegex(RuntimeError, "pip install -r"):
                    profiling.run_profiled_batch({"profiling": {"enabled": True}}, temporary, callback)
            callback.assert_not_called()
            status = json.loads((Path(temporary) / "profiling/status.json").read_text())
            self.assertEqual(status["status"], "failed")
            self.assertEqual(status["engine"], "pyinstrument")
            self.assertIn("experiment was not started", status["error"])
            self.assertIsNone(profiling._ACTIVE_RUN)
            self.assertFalse((Path(temporary) / "profiling/profile.pyisession").exists())

    def test_disjoint_sampled_stacks_attribute_shared_io_to_the_actual_caller(self):
        # The same recv code occurs on two different sampled stacks. Its two
        # weights are assigned directly, not divided using global call counts.
        metsr = frame("/repo/clients/METSRClient.py", "request", 1., [
            frame("/site/websockets/client.py", "recv", 6.)])
        pcla = frame("/agents/pcla_agents/model.py", "infer", 2., [
            frame("/site/websockets/client.py", "recv", 2.),
            frame("<built-in>", "torch.conv2d", 4.)])
        scenic = frame("/site/scenic/core/simulators.py", "step", 3., [
            frame("/repo/utils/dashboard/profiling.py", "_carla_native_call", 5.)])
        session = sampled_session(frame("unknown.py", "run", 0., [metsr, pcla, scenic]))
        summary = profiling.summarize_session(session)
        totals = {row["name"]: row["seconds"] for row in summary["categories"]}
        self.assertEqual(totals["METS-R"], 7.)
        self.assertEqual(totals["PCLA"], 8.)
        self.assertEqual(totals["CARLA"], 5.)
        self.assertEqual(totals["Scenic"], 3.)
        self.assertEqual(summary["profiled_elapsed_s"], 23.)
        self.assertAlmostEqual(sum(row["percent"] for row in summary["categories"]), 100.)
        session.root_frame.assert_called_once_with(trim_stem=False)
        self.assertEqual(summary["method"], "sampled_stack_wall_time")

    def test_synthetic_self_time_is_not_counted_twice_and_unknown_paths_remain_other(self):
        root = frame("unknown.py", "run", 2., [
            frame("", "[self]", 2., synthetic=True),
            frame("unknown.py", "recursive_run", 3.)])
        summary = profiling.summarize_session(sampled_session(root))
        self.assertEqual(summary["profiled_elapsed_s"], 5.)
        self.assertEqual(summary["categories"][-1]["seconds"], 5.)

    def test_empty_session_is_valid_without_inventing_samples(self):
        summary = profiling.summarize_session(sampled_session(None, count=0, duration=.001))
        self.assertEqual(summary["sample_count"], 0)
        self.assertEqual(summary["profiled_elapsed_s"], 0.)
        self.assertTrue(all(row["seconds"] == row["percent"] == 0 for row in summary["categories"]))

    def test_configured_agent_root_and_v2x_are_recognized(self):
        root = frame("unknown.py", "run", 0., [
            frame("D:/models/custom_agent/network.py", "forward", 2.),
            frame("/repo/utils/dashboard/v2x.py", "sample", 3.)])
        summary = profiling.summarize_session(sampled_session(root),
                    config={"connection": {"pcla_dir": "D:/models/custom_agent"}})
        totals = {row["name"]: row["seconds"] for row in summary["categories"]}
        self.assertEqual(totals["PCLA"], 2.)
        self.assertEqual(totals["V2X"], 3.)

    def test_profiler_startup_failure_does_not_run_batch_or_claim_a_profile(self):
        with tempfile.TemporaryDirectory() as temporary:
            callback = Mock()
            engine = SimpleNamespace(__version__="test", Profiler=Mock())
            engine.Profiler.return_value.start.side_effect = RuntimeError("could not start sampler")
            with patch.object(profiling, "_dependencies", return_value=engine):
                with self.assertRaisesRegex(RuntimeError, "could not start"):
                    profiling.run_profiled_batch({"profiling": {"enabled": True}}, temporary, callback)
            callback.assert_not_called()
            engine.Profiler.assert_called_once_with(interval=.01, async_mode="disabled")
            self.assertIsNone(profiling._ACTIVE_RUN)
            status = json.loads((Path(temporary) / "profiling/status.json").read_text())
            self.assertEqual(status["status"], "failed")
            self.assertFalse((Path(temporary) / "profiling/profile.pyisession").exists())


HAS_PROFILER = importlib.util.find_spec("pyinstrument") is not None


@unittest.skipUnless(HAS_PROFILER, "Optional Pyinstrument is not installed")
class ActualProfilerTests(unittest.TestCase):
    def load_session(self, directory):
        from pyinstrument.session import Session
        return Session.load(directory / "profile.pyisession")

    def test_carla_boundary_exposes_otherwise_unattributed_elapsed_time(self):
        class World:
            def tick(self):
                time.sleep(.05)
                return 17

        original = World.tick
        with tempfile.TemporaryDirectory() as temporary, \
                patch.dict("sys.modules", {"carla": SimpleNamespace(World=World)}), \
                patch.object(profiling, "_CARLA_METHODS", {"World": ("tick",)}), \
                redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
            def run():
                self.assertEqual(World().tick(), 17)
                return 0
            profiling.run_profiled_batch({"profiling": {"enabled": True}}, temporary, run)
            summary = json.loads((Path(temporary) / "profiling/summary.json").read_text())
            carla = next(row for row in summary["categories"] if row["name"] == "CARLA")
            self.assertGreater(carla["seconds"], .03)
            self.assertEqual(summary["carla_instrumentation"]["instrumented_methods"], ["World.tick"])
        self.assertIs(World.tick, original)

    def test_actual_profiler_success_failure_and_cancellation_are_reloadable(self):
        for code in (0, 1, 130):
            with self.subTest(code=code), tempfile.TemporaryDirectory() as temporary:
                calls = []

                def run():
                    calls.append("startup")
                    try:
                        time.sleep(.03)
                        return code
                    finally:
                        calls.append("cleanup")

                # Ambient pytest options are irrelevant: no pytest harness runs.
                with patch.dict(os.environ, {"PYTEST_ADDOPTS": "--invalid-option",
                                             "PYTEST_PLUGINS": "nonexistent_plugin"}):
                    result = profiling.run_profiled_batch({"profiling": {"enabled": True}}, temporary, run)
                    self.assertEqual(os.environ["PYTEST_ADDOPTS"], "--invalid-option")
                self.assertEqual(result, code)
                self.assertEqual(calls, ["startup", "cleanup"])
                directory = Path(temporary) / "profiling"
                session = self.load_session(directory)
                self.assertGreater(session.sample_count, 0)
                self.assertTrue(any("run\x00" in entry for stack, _ in session.frame_records for entry in stack))
                status = json.loads((directory / "status.json").read_text())
                self.assertEqual(status["status"], "completed")
                self.assertEqual(status["batch_exit_code"], code)
                summary = json.loads((directory / "summary.json").read_text())
                self.assertAlmostEqual(sum(row["seconds"] for row in summary["categories"]),
                                       sum(seconds for _, seconds in session.frame_records))
                self.assertGreaterEqual(summary["elapsed_s"], .02)
                self.assertIn("pyinstrumentHTMLRenderer", (directory / "report.html").read_text(encoding="utf-8"))
                self.assertIn("remote", (directory / "report.txt").read_text(encoding="utf-8"))
                self.assertFalse((directory / "combined.prof").exists())
                self.assertIsNone(profiling._ACTIVE_RUN)

    def test_exception_and_keyboard_interrupt_keep_native_session_and_original_exception(self):
        for error in (ValueError("specific batch error"), KeyboardInterrupt("cancelled")):
            with self.subTest(error=type(error).__name__), tempfile.TemporaryDirectory() as temporary:
                def run():
                    time.sleep(.02)
                    raise error

                with self.assertRaises(type(error)) as failure:
                    profiling.run_profiled_batch({"profiling": {"enabled": True}}, temporary, run)
                self.assertIs(failure.exception, error)
                directory = Path(temporary) / "profiling"
                self.assertGreater(self.load_session(directory).sample_count, 0)
                self.assertEqual(json.loads((directory / "status.json").read_text())["status"], "completed")
                self.assertIsNone(profiling._ACTIVE_RUN)

    def test_instant_callback_still_saves_a_valid_session_and_reports(self):
        with tempfile.TemporaryDirectory() as temporary:
            callback = Mock(return_value=0)
            self.assertEqual(profiling.run_profiled_batch({"profiling": {"enabled": True}}, temporary, callback), 0)
            callback.assert_called_once_with()
            directory = Path(temporary) / "profiling"
            self.assertIsNotNone(self.load_session(directory))
            self.assertTrue((directory / "report.html").is_file())
            self.assertTrue((directory / "report.txt").is_file())

    def test_unavailable_carla_native_timing_is_not_reported_as_a_measured_zero(self):
        with tempfile.TemporaryDirectory() as temporary, \
                patch.dict("sys.modules", {"carla": SimpleNamespace()}):
            profiling.run_profiled_batch({"profiling": {"enabled": True}}, temporary, lambda: time.sleep(.02))
            directory = Path(temporary) / "profiling"
            summary = json.loads((directory / "summary.json").read_text())
            row = next(row for row in summary["categories"] if row["name"] == "CARLA")
            self.assertEqual(row["measurement_status"], "unavailable")
            self.assertIn("CARLA        Native timing unavailable", (directory / "report.txt").read_text())

    def test_report_error_is_visible_preserves_raw_session_and_batch_cancellation(self):
        for code in (0, 130):
            with self.subTest(code=code), tempfile.TemporaryDirectory() as temporary:
                with patch.object(profiling, "_write_reports", side_effect=OSError("report disk error")), \
                        redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
                    if code:
                        self.assertEqual(profiling.run_profiled_batch(
                            {"profiling": {"enabled": True}}, temporary, lambda: code), code)
                    else:
                        with self.assertRaisesRegex(OSError, "report disk error"):
                            profiling.run_profiled_batch({"profiling": {"enabled": True}}, temporary, lambda: code)
                directory = Path(temporary) / "profiling"
                status = json.loads((directory / "status.json").read_text())
                self.assertEqual(status["status"], "failed")
                self.assertEqual(status["error"], "report disk error")
                self.assertIsNotNone(self.load_session(directory))
                self.assertIsNone(profiling._ACTIVE_RUN)

    def test_report_error_never_replaces_the_original_batch_exception(self):
        error = ValueError("original batch exception")
        with tempfile.TemporaryDirectory() as temporary, \
                patch.object(profiling, "_write_reports", side_effect=OSError("report disk error")):
            def run():
                raise error
            with self.assertRaises(ValueError) as failure:
                profiling.run_profiled_batch({"profiling": {"enabled": True}}, temporary, run)
            self.assertIs(failure.exception, error)
            self.assertIsInstance(error.__cause__, OSError)
            self.assertIsNone(profiling._ACTIVE_RUN)

    def test_failure_status_write_error_preserves_primary_error_or_cancellation(self):
        for error, code in ((ValueError("batch error"), None), (KeyboardInterrupt("cancel"), None),
                            (None, 130), (None, 0)):
            with self.subTest(error=type(error).__name__, code=code), tempfile.TemporaryDirectory() as temporary:
                report_error = OSError("report disk full")
                def run():
                    if error is not None:
                        raise error
                    return code
                with patch.object(profiling, "_write_reports", side_effect=report_error), \
                        patch.object(profiling, "_atomic_json", side_effect=[None, None, OSError("status disk full")]), \
                        redirect_stderr(io.StringIO()):
                    if error is not None or not code:
                        expected = error if error is not None else report_error
                        with self.assertRaises(type(expected)) as failure:
                            profiling.run_profiled_batch({"profiling": {"enabled": True}}, temporary, run)
                        self.assertIs(failure.exception, expected)
                    else:
                        self.assertEqual(profiling.run_profiled_batch(
                            {"profiling": {"enabled": True}}, temporary, run), 130)
                self.assertIsNone(profiling._ACTIVE_RUN)
                self.assertIsNotNone(self.load_session(Path(temporary) / "profiling"))


if __name__ == "__main__":
    unittest.main()
