import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock

from utils.dashboard.startup import StartupTimings


class StartupTimingsTests(unittest.TestCase):
    def test_separates_initialization_from_simulation_and_later_trial(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "startup_timings.json"
            clock = Mock(side_effect=[10, 10, 12, 17, 50, 53])
            timer = StartupTimings(path, clock=clock)
            timer.update("initializing", "Loading dependencies")
            timer.update("initializing", "Loading dependencies")  # Polls do not split a stage.
            timer.update("initializing", "Connecting simulators")
            timer.update("running", "Preparing run 1")
            first_bytes = path.read_bytes()
            timer.update("running", "Simulated 1 s")
            self.assertEqual(path.read_bytes(), first_bytes)
            timer.update("initializing", "Compiling run 2", run=2, round_number=1)
            timer.update("running", "Simulated .1 s")
            result = json.loads(path.read_text())
            self.assertEqual([phase["elapsed_s"] for phase in result["phases"]], [2, 5, 3])
            self.assertEqual(result["measured_startup_s"], 10)
            self.assertEqual(result["phases"][-1]["run"], 2)
            self.assertIsNone(result["active_stage"])
            self.assertEqual(clock.call_count, 6)

    def test_cancelled_stage_is_timed_and_unfinished_stage_is_identified(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "startup_timings.json"
            timer = StartupTimings(path, clock=Mock(side_effect=[0, 1, 6]))
            timer.update("initializing", "Loading map")
            active = json.loads(path.read_text())
            self.assertEqual(active["active_stage"]["message"], "Loading map")
            self.assertNotIn("elapsed_s", active["active_stage"])
            timer.update("cancelled", "Cancelled during startup")
            result = json.loads(path.read_text())
            self.assertEqual(result["phases"][0]["elapsed_s"], 5)
            self.assertEqual(result["phases"][0]["ended_by"], "cancelled")
            self.assertIsNone(result["active_stage"])


if __name__ == "__main__":
    unittest.main()
