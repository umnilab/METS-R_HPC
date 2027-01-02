"""A trial can also be kept as a METS-R run. Scenic keeps the clock."""
import csv
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from demo.scenic_dashboard import main as scenic_dashboard
from demo.scenic_dashboard.support import experiment_runner as scenic_runner
from demo.scenic_dashboard.tests import test_scenic_trial_results as result_fixtures

# After the demo, because its imports make the package of this checkout available.
from metsr import load_run
from metsr.clients.METSRClient import METSRClient
from metsr.errors import CoSimulationError
from metsr.tests.fake_carla import Car, World, fake_carla
from metsr.tests.fake_server import METERS_PER_TICK, FakeSimulator

ROADS = '<OpenDRIVE><road name="" length="100" id="1"/></OpenDRIVE>'


class MetsrRunTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.folder = Path(directory.name)
        self.server = FakeSimulator()
        self.addCleanup(self.server.close)
        self.client = METSRClient("127.0.0.1", self.server.port, max_connection_wait=10)
        self.addCleanup(self.client.close)
        self.world = World("Town12", opendrive=ROADS)
        self.world.settings = SimpleNamespace(synchronous_mode=True, fixed_delta_seconds=.05)
        (self.folder / "Town12.xodr").write_text(ROADS, encoding="utf-8")

    def trial(self, number=1, *, enabled=True):
        """Return an attached observer. Vehicle 10 is the ego, and vehicle 11 is background traffic in CARLA."""
        for vehicle in (10, 11):
            self.server.place(20 * vehicle, vehicle)
            self.server.shared.add((vehicle, True))
        start, items = self.server.tick, [SimpleNamespace(number=vehicle, carlaActor=Car(
            lambda vehicle=vehicle: (20 * vehicle + METERS_PER_TICK * (self.server.tick - start), 0.))) for vehicle in (10, 11)]
        runtime = result_fixtures.TrialResultsTests.runtime(None)
        config = scenic_dashboard.validate_config({"recording": {"metsr_run": enabled}, "connection": {
            "opendrive_map": str(self.folder / "Town12.xodr")}})
        runtime.args = scenic_runner._arguments(config, self.folder)
        runtime.spec.run_number, runtime.spec.seed = number, 32 + number
        runtime.trial_metrics = Mock()
        runtime.trial_metrics.summary.return_value = dict(duration_s=.5, spawned_vehicles=2, arrived_vehicles=0)
        runtime._sample_trial_network, runtime._ego = Mock(), lambda: (items[0], items[0].carlaActor)
        runtime._attached = False
        runtime.attach(SimpleNamespace(metsr_client=self.client, carla_world=self.world, carla_actors=items, bubble_spawn_queue=[],
                                       getMetsrPrivateVehId=lambda item: item.number,
                                       destroy=lambda: [item.carlaActor.destroy() for item in items]))
        return runtime

    def drive(self, ticks):
        for _ in range(ticks):
            self.world.tick()
            self.client.tick()

    def test_each_trial_becomes_a_run_with_its_outcome(self):
        original = self.client.tick
        with fake_carla(self.world):
            rows = []
            for number in (1, 2):
                self.client.reset()  # Scenic does this when it creates a simulation.
                runtime = self.trial(number)
                self.drive(20)
                runtime.simulation.destroy()
                self.client.reset()  # And this when it removes one.
                rows.append(runtime.finish())
        self.assertEqual(self.client.tick, original)
        self.assertFalse(self.server.ended)
        self.assertEqual(len({row["metsr_run"] for row in rows}), 2)
        run = load_run(rows[1]["metsr_run"])
        self.assertEqual(run.path.parent, self.folder / "metsr")
        self.assertEqual((run.status, run.problems(), run.manifest["ticks"], run.manifest["seeds"]), ("completed", [], {"first": 0, "last": 20}, {"simulator": None, "scenic": 34}))
        found = run.manifest["cosimulation"]
        self.assertTrue(all(item["ok"] for item in found["checks"]), found["checks"])
        self.assertEqual((found["clock_owner"], found["most_shared_vehicles"], found["largest_distance_m"], found["status"], found["spawned_vehicles"]),
                         ("Scenic", 2, 0.0, "finished", 2))
        with open(run.path / "cosimulation" / "ego.csv", newline="", encoding="utf-8") as stream:
            self.assertEqual([(row["tick"], row["vehicle"], row["x_m"]) for row in csv.DictReader(stream)], [("10", "private 10", "220.0"), ("20", "private 10", "240.0")])

    def test_how_a_trial_ended(self):
        with fake_carla(self.world):
            for status, error, wanted in (("failed", "CARLA is gone", "failed"), ("cancelled", "Cancelled from the dashboard", "stopped"), ("offroad", "left the road", "completed")):
                self.client.reset()
                runtime = self.trial()
                self.drive(3)
                row = runtime.finish(status, error)
                manifest = json.loads((Path(row["metsr_run"]) / "run.json").read_text(encoding="utf-8"))
                self.assertEqual((manifest["status"], manifest["error"], manifest["cosimulation"]["status"]), (wanted, error, status))

    def test_a_map_that_differs_stops_the_trial(self):
        self.world.opendrive = ROADS.replace("100", "90")
        with fake_carla(self.world), self.assertRaisesRegex(CoSimulationError, "Town12.xodr is not the map of Town12 in CARLA"):
            self.trial()
        self.drive(1)  # The client is Scenic's again.

    def test_it_is_off_unless_chosen(self):
        self.assertFalse(scenic_dashboard.validate_config({})["recording"]["metsr_run"])
        with patch.object(scenic_runner, "_follow_trial") as follow:
            row = self.trial(enabled=False).finish()
        follow.assert_not_called()
        self.assertNotIn("metsr_run", row)
        with self.assertRaisesRegex(ValueError, "metsr_run must be a boolean"):
            scenic_dashboard.validate_config({"recording": {"metsr_run": "yes"}})


if __name__ == "__main__":
    unittest.main()
