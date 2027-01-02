"""The ``metsr`` command, against fake simulators."""

import contextlib
import io
import json
from pathlib import Path
import re
import subprocess
import sys
import time
from types import SimpleNamespace
from unittest import mock

import metsr
from metsr import cli
from metsr.tests import recorded
from metsr.tests.test_maps import MapCase, network_text, roads


class CommandCase(MapCase):
    def run_command(self, *arguments, code=0):
        """Run a command in this process and return what it prints."""
        text, errors = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(text), contextlib.redirect_stderr(errors):
            found = cli.main([str(item) for item in arguments])
        self.assertEqual(found, code, text.getvalue() + errors.getvalue())
        self.assertNotIn("Traceback", errors.getvalue())
        return text.getvalue() + errors.getvalue()

    def serving(self, check):
        """Replace the wait for Ctrl+C with ``check(dashboard)``."""
        def wait(dashboard):
            try:
                check(dashboard)
            finally:
                dashboard.close()
        return mock.patch("metsr.dashboard.server.Dashboard.serve_forever", autospec=True, side_effect=wait)


class HelpTest(CommandCase):
    def test_every_command_explains_itself(self):
        done = subprocess.run([sys.executable, "-m", "metsr", "--version"], cwd=self.folder, capture_output=True, text=True, timeout=30)
        self.assertEqual((done.returncode, done.stdout.strip()), (0, f"metsr {metsr.__version__}"))
        commands = next(action for action in cli.parser()._actions if action.dest == "command").choices
        self.assertEqual(set(commands), {"check", "list", "datasets", "maps", "run", "dashboard", "replay", "report", "evaluate", "train"})
        for name, parser in commands.items():
            for words in [(name, "--help")] + [(name, item, "--help") for action in parser._actions if action.dest == "action" and action.choices for item in action.choices]:
                with self.subTest(words), contextlib.redirect_stdout(io.StringIO()) as text, self.assertRaises(SystemExit) as ended:
                    cli.main(list(words))
                self.assertEqual(ended.exception.code, 0)
                self.assertIn("usage: metsr", text.getvalue())

    def test_lists(self):
        for kind, name in (("scenarios", "four-zone"), ("tasks", "TaxiDispatch-v0"), ("policies", "matching"), ("maps", "Grid4x4"), ("datasets", "nyc")):
            with self.subTest(kind):
                self.assertIn(name, self.run_command("list", kind))
                rows = json.loads(self.run_command("list", kind, "--json"))
                self.assertIn(name, [row.get("name", row.get("id")) for row in rows])
        report = json.loads(self.run_command("check", "--json"))
        self.assertEqual(set(report["features"]), {"core", "dashboard", "viz", "kafka", "v2x", "rl", "sb3", "carla"})
        self.assertIn("ffmpeg", report["programs"])
        with mock.patch("metsr.installation.find_spec", side_effect=lambda name: None if name == "kafka" else object()):
            text = self.run_command("check")
        self.assertRegex(text, r"kafka +missing +Telemetry through Kafka\n +needs kafka-python: python -m pip install .*\[kafka\]")
        self.assertRegex(text, r"core +ready +Simulations")


class MapCommandTest(CommandCase):
    def test_a_file_is_checked_before_anyone_registers_it(self):
        source, network = self.write("village.geojson", roads(shift=(0, 12), key="road")), self.write("village.net.xml", network_text())
        text = self.run_command("maps", "check", source, "--network", network, "--id-field", "road")
        self.assertIn("village is ready to run traffic\n  3 roads match their SUMO edges, 12.0 m apart", text)
        self.assertIn("Warning: The GeoJSON roads sit 12.0 m from the SUMO edges", text)
        self.assertIn("village is not usable\n  Error: roads feature 0 has no 'id' property", self.run_command("maps", "check", source, code=1))
        page = self.run_command("maps", "preview", network, "--to", self.folder / "page.html").strip()
        self.assertIn("SUMO edges", Path(page).read_text(encoding="utf-8"))
        self.assertIn("Unknown map 'village'", self.run_command("maps", "check", "village", code=1))

    def test_import_export_and_remove(self):
        source = self.write("village.geojson", roads(key="road"))
        text = self.run_command("maps", "import", source, "--name", "hamlet", "--id-field", "road", "--center", -86.9, 40.4, "--zoom", 15, "--origin", 0, 0)
        self.assertIn("Registered hamlet version 1\nhamlet is display only", text)
        item = metsr.maps.get_map("hamlet")
        self.assertEqual((item.center, item.zoom, item.origin), ((-86.9, 40.4), 15, (0, 0)))
        self.assertIn("already exists", self.run_command("maps", "import", source, "--name", "hamlet", "--id-field", "road", code=1))
        self.run_command("maps", "import", source, "--name", "hamlet", "--id-field", "road", "--map-version", "2")
        package = self.run_command("maps", "export", "hamlet", "--to", self.folder / "hamlet.zip").strip()
        self.assertIn("hamlet", self.run_command("maps", "check", "hamlet"))
        self.assertIn("Removed", self.run_command("maps", "remove", "hamlet"))
        self.assertIn("version 2", self.run_command("maps", "import", package))


class RunCommandTest(CommandCase):
    def run_dir(self, text):
        return Path(text.strip().splitlines()[-1])

    def test_run_save_and_repeat(self):
        self.simulators()
        arguments = ("four-zone", "--seconds", 4, "--seed", 5, "--record", 2, "--set", 'traffic={"vehicles": 2}', "--output", self.folder / "runs")
        text = self.run_command("run", *arguments)
        first = metsr.load_run(self.run_dir(text))
        self.assertIn("Running four-zone for 4 simulated seconds with seed 5\n", text)
        self.assertRegex(text, r"Vehicles on the road: 2 vehicles\n")
        self.assertEqual((first.status, first.manifest["seeds"]["simulator"], [row["time_s"] for row in first.metrics]), ("completed", 5, [0, 2, 4]))
        saved = self.run_command("run", *arguments, "--save", self.folder / "experiment.json").strip()
        second = metsr.load_run(self.run_dir(self.run_command("run", saved, "--output", self.folder / "again")))
        self.assertEqual((second.metrics, second.manifest["config_fingerprint"]), (first.metrics, first.manifest["config_fingerprint"]))
        third = metsr.load_run(self.run_dir(self.run_command("run", saved, "--seconds", 1, "--no-record", "--output", self.folder / "short")))
        self.assertEqual((third.manifest["ticks"]["last"], third.metrics), (5, []))
        self.assertEqual(Path(self.run_command("report", first.path).strip()), first.path / "report.html")
        self.assertTrue((first.path / "report.html").is_file())
        with mock.patch("metsr.reports.save_report", side_effect=lambda runs, to: to):
            self.assertEqual(self.run_command("report", first.path, second.path), "report.html\n")
        self.run_command("report", first.path, "--to", self.folder / "metrics.csv")
        self.assertEqual(len((self.folder / "metrics.csv").read_text().splitlines()), 4)

    def test_dotted_names_set_entries_of_a_mapping(self):
        from metsr.cli import _overrides
        self.assertEqual(_overrides(["traffic.vehicles=2", "num_taxis=3", "traffic.taxis=4", "name=A.b=c"]),
                         {"traffic": {"vehicles": 2, "taxis": 4}, "num_taxis": 3, "name": "A.b=c"})
        self.assertEqual(_overrides(['traffic={"vehicles": 2}', "traffic.vehicles=5"]), {"traffic": {"vehicles": 5}})

    def test_mistakes_are_one_line(self):
        started = self.simulators()
        for arguments, message in ((("four-zones",), "Error: Unknown scenario 'four-zones'. Did you mean four-zone"), (("gone.json",), "Error: Run configuration not found"),
                                   (("four-zone", "--set", "num_taxi=3"), "Error: Unknown setting 'num_taxi'"), (("four-zone", "--set", "x"), "look like name=value"),
                                   (("four-zone", "--seconds", 0.05), "horizon_s"), (("four-zone", "--v2x", "wifi"), "wifi"),
                                   (("four-zone", "--set", "traffic={vehicles: 2}"), "traffic must be a mapping"),
                                   (("four-zone", "--set", "facilities.zones=[{\"x\": 1}]"), "zones needs x and y"),
                                   (("four-zone", "--set", "facilities.parks=1"), "facilities must be a mapping with zones and charging_stations"),
                                   (("town05", "--task", "TaxiDispatch-v0"), "needs zones"), (("four-zone", "--policy", "matching"), "A policy needs a task")):
            with self.subTest(arguments):
                self.assertIn(message, self.run_command("run", *arguments, "--output", self.folder / "runs", code=1))
        self.assertEqual(started, [])
        self.assertIn("Error: ", self.run_command("report", self.folder / "nothing", code=1))
        self.assertIn("Error: ", self.run_command("replay", self.folder / "nothing", "--no-browser", code=1))

    def test_ctrl_c(self):
        started = self.simulators()
        with mock.patch("metsr.simulation.Simulation.advance", side_effect=KeyboardInterrupt):
            self.assertIn("Interrupted", self.run_command("run", "four-zone", "--output", self.folder / "runs", code=130))
        self.assertEqual(started[0].handles.stopped, 1)

    def test_radio_and_telemetry_reach_the_run(self):
        with mock.patch("metsr.experiments.Experiment.resolve"), mock.patch("metsr.experiments.Experiment.run", autospec=True, return_value={
                "totals": {"vehicles": 3, "abandoned": None}, "episode": SimpleNamespace(reward=1.5), "run_dir": "there"}) as run:
            text = self.run_command("run", "four-zone", "--v2x", "veins", "--telemetry", "localhost:29092", "--task", "TaxiDispatch-v0", "--policy", "matching")
            self.run_command("run", "four-zone", "--telemetry", "docker")
        experiment = run.call_args_list[0].args[0]
        self.assertEqual((experiment.v2x, experiment.telemetry, experiment.task, experiment.policy),
                         ({"backend": "veins"}, {"servers": "localhost:29092"}, "TaxiDispatch-v0", "matching"))
        self.assertEqual(run.call_args_list[1].args[0].telemetry, {"service": "docker"})
        self.assertIn("  Vehicles on the road: 3 vehicles\n  Reward: 1.5\nthere\n", text)


class PageCommandTest(CommandCase):
    def test_a_run_in_the_dashboard(self):
        self.simulators()
        seen = []
        def check(dashboard):
            monitor = next(iter(dashboard.monitors.values()))
            deadline = time.monotonic() + 20
            while monitor.state != "completed" and time.monotonic() < deadline:
                time.sleep(0.02)
            seen.append((monitor.state, monitor.key))
        with self.serving(check), mock.patch("webbrowser.open") as opened:
            text = self.run_command("run", "four-zone", "--seconds", 2, "--dashboard", "--output", self.folder / "runs")
        self.assertEqual(seen[0][0], "completed")
        page = re.search(r"Open (\S+)", text)[1]
        self.assertRegex(page, rf"^http://127.0.0.1:\d+/#run\?key={seen[0][1]}$")
        opened.assert_called_once_with(page)

    def test_the_dashboard_and_replays(self):
        first, second = recorded.write_two_runs(self.folder / "runs")
        with self.serving(lambda dashboard: None), mock.patch("webbrowser.open") as opened:
            self.assertRegex(self.run_command("dashboard", "--no-browser"), r"Open http://127.0.0.1:\d+/\nPress Ctrl\+C")
            self.assertRegex(self.run_command("replay", first, "--no-browser"), r"/#run\?key=r1\n")
            self.assertRegex(self.run_command("replay", first, second, "--no-browser"), r"/#compare\?run=\S+&run=\S+\n")
        opened.assert_not_called()


class LearningCommandTest(CommandCase):
    def test_arguments_reach_the_functions(self):
        results = SimpleNamespace(failures=[], to_csv=lambda path: path, plot=lambda path: None)
        with mock.patch("metsr.evaluation.benchmark", return_value=results) as benchmark:
            text = self.run_command("evaluate", "TaxiDispatch-v0", "matching", "no-op", "--seeds", 3, "--first-seed", 7, "--workers", 2, "--csv", "a.csv", "--plot", "a.png",
                                    "--set", "taxis=5", "--set", "launch_options.timeout=60", "--scenario", "four-zone", "--backend", "apptainer")
        self.assertEqual((benchmark.call_args.args, list(benchmark.call_args.kwargs["seeds"]), benchmark.call_args.kwargs["workers"], benchmark.call_args.kwargs["taxis"]),
                         ((["matching", "no-op"], "TaxiDispatch-v0", "four-zone"), [7, 8, 9], 2, 5))
        self.assertEqual(benchmark.call_args.kwargs["launch_options"], {"backend": "apptainer", "timeout": 60})
        self.assertIn("a.csv\na.png\n", text)
        results.failures = [1]
        with mock.patch("metsr.evaluation.benchmark", return_value=results):
            self.run_command("evaluate", "TaxiDispatch-v0", "matching", code=1)
        try:
            import stable_baselines3  # noqa: F401
        except ImportError:
            self.skipTest("needs metsr[sb3]")
        with mock.patch("metsr.training.train", return_value=Path("there")) as train:
            self.run_command("train", "TaxiDispatch-v0", "--steps", 100, "--workers", 1, "--evaluate-every", 50, "--dashboard", "--resume", "old.zip")
        self.assertEqual({key: train.call_args.kwargs[key] for key in ("total_steps", "n_envs", "evaluate_every", "dashboard", "resume", "output_dir", "launch_options")},
                         {"total_steps": 100, "n_envs": 1, "evaluate_every": 50, "dashboard": True, "resume": "old.zip", "output_dir": "output",
                          "launch_options": {"backend": "docker"}})
