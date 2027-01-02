"""Run configurations: layers, names, paths and the files that a run gets."""

import importlib.util
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import unittest
from unittest import mock

import metsr
from metsr import resources
from metsr.config import RunConfig, resolve_config
from metsr.errors import ConfigurationError, IncompatibleTaskError, LaunchError
from metsr.tests.test_simulation import FakeCase
from metsr.utils.configuration import _read_property_values, config_layers


class ConfigCase(FakeCase):
    def write(self, name, content):
        path = self.folder / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content if isinstance(content, str) else json.dumps(content), encoding="utf-8")
        return path

    def properties(self, config, name="run", backend="docker"):
        """Generate the simulator's properties the way ``launch`` does, without starting anything."""
        from metsr.utils.simulation_setup import prepare_sim_dirs
        run_dir = self.folder / name
        run_dir.mkdir()
        options = config.launch_options(run_dir, backend)
        options.metsr_port = [4000]
        prepare_sim_dirs(options)
        return _read_property_values(run_dir / "data" / "Data.properties"), run_dir


class LayerTest(ConfigCase):
    def test_carla_executable_is_an_explicit_override(self):
        config = resolve_config("town05")
        self.assertNotIn("carla_dir", config.settings)
        executable = str(self.folder / "CarlaUE4.exe")
        self.assertEqual(config.updated(carla_dir=executable)["carla_dir"], executable)

    def test_later_layers_win_and_say_where_a_value_is_from(self):
        self.write("base/parent.json", {"num_etaxi": 5, "rh_demand_factor": 0.5, "sim_step_size": 0.3, "random_seeds": [9]})
        child = self.write("child.json", {"parent_config": "base/parent.json", "demand_factor": 0.7, "n_threads": 3})
        config = resolve_config(child, overrides={"num_taxis": 11, "seed": 4})
        self.assertEqual([config[name] for name in ("num_etaxi", "rh_demand_factor", "sim_step_size", "n_threads")], [11, 0.7, 0.3, 3])
        self.assertEqual((config.seed, config["demand_factor"], config["num_taxis"]), (4, 0.7, 11))
        self.assertEqual({name: Path(config.origins[name]).name for name in ("num_etaxi", "rh_demand_factor", "sim_step_size", "random_seeds")},
                         {"num_etaxi": "override", "rh_demand_factor": "child.json", "sim_step_size": "parent.json", "random_seeds": "override"})
        self.assertEqual(Path(config.origins["template"]).name, "run_interactive_Template.json")

    def test_two_names_for_one_setting(self):
        for fields in ({"demand_factor": 1, "rh_demand_factor": 2}, {"step_size": 0.1, "sim_step_size": 0.2}, {"seed": 1, "random_seeds": [2]}):
            with self.subTest(fields), self.assertRaisesRegex(ConfigurationError, "set the same option to different values.*Keep one of them"):
                resolve_config(self.write("both.json", fields))
        self.assertEqual(resolve_config("four-zone", overrides={"demand_factor": 2, "rh_demand_factor": 2})["rh_demand_factor"], 2)

    def test_misspelled_settings(self):
        with self.assertRaisesRegex(ConfigurationError, r"Unknown setting 'num_taxi'.* Did you mean .*num_taxis"):
            resolve_config("four-zone", overrides={"num_taxi": 3})
        with self.assertRaisesRegex(ConfigurationError, "Unknown scenario 'four-zones'. Did you mean four-zone"):
            resolve_config("four-zones")

    def test_files_that_do_not_work(self):
        self.write("a.json", {"parent_config": "b.json"})
        self.write("b.json", {"parent_config": "sub/../a.json"})
        for name, content, message in (("a.json", None, r"cycle: a.json -> b.json -> a.json"),
                                       ("self.json", {"parent_config": "self.json"}, "cycle: self.json -> self.json"),
                                       ("orphan.json", {"parent_config": "gone.json"}, r"Missing parent_config .*gone.json \(chain: orphan.json -> gone.json\)"),
                                       ("broken.json", "{", "broken.json is not valid JSON"), ("list.json", [], "list.json must contain a JSON object")):
            if content is not None:
                self.write(name, content)
            with self.subTest(name), self.assertRaisesRegex(ConfigurationError, message):
                resolve_config(self.folder / name)
        with self.assertRaisesRegex(ConfigurationError, "Run configuration not found: .*nowhere.json"):
            resolve_config("nowhere.json")

    def test_values_that_cannot_start(self):
        for overrides, message in (({"sim_step_size": 0}, "between 0 and 10 seconds, got 0"), ({"sim_step_size": -0.1}, "between 0 and 10"),
                                   ({"sim_step_size": "0.1"}, "between 0 and 10"), ({"sim_step_size": True}, "between 0 and 10"),
                                   ({"random_seeds": [1, 2]}, r"starts one simulation, but this configuration lists \[1, 2\].*make_vec_env"),
                                   ({"random_seeds": []}, "starts one simulation"), ({"random_seeds": ["7"]}, "must be an integer, got '7'"),
                                   ({"random_seeds": [1], "num_simulations": 2}, "starts one simulation"),
                                   ({"traffic": {"vehicles": -1}}, "vehicles"), ({"traffic": {"cars": 1}}, "cars")):
            started = self.simulators()
            with self.subTest(overrides):
                with self.assertRaisesRegex(ConfigurationError, message):
                    resolve_config("four-zone", overrides=overrides).validate()
                with self.assertRaises(ConfigurationError):
                    metsr.launch("four-zone", output_dir=self.folder, **overrides)
                self.assertEqual(started, [])
        self.assertEqual(list(self.folder.iterdir()), [], "a refused configuration left files")

    def test_an_occupied_port(self):
        started = self.simulators()
        with socket.create_server(("127.0.0.1", 0)) as busy, self.assertRaisesRegex(LaunchError, "already in use. Choose another port, or omit port="):
            self.launch(port=busy.getsockname()[1])
        self.assertEqual(started, [])


class FileTest(ConfigCase):
    def test_paths_belong_to_the_file_that_names_them(self):
        """A configuration outside the package names inputs next to itself, in its data root or in the package."""
        source = resolve_config("four-zone").input_files()
        for name, folder in (("network_file", "project/roads"), ("ev_demand_file", "project"), ("gv_demand_file", "project/other")):
            (self.folder / folder).mkdir(parents=True, exist_ok=True)
            (self.folder / folder / ("mine.csv" if name != "network_file" else "mine.net.xml")).write_bytes(source[name].read_bytes())
        path = self.write("project/configs/run.json", {"sim_step_size": 0.2, "network_file": "roads/mine.net.xml", "ev_demand_file": "../mine.csv",
                                                       "gv_demand_file": "../other/mine.csv", "map": None})
        elsewhere = self.folder / "elsewhere"
        elsewhere.mkdir()
        before = os.getcwd()
        self.addCleanup(os.chdir, before)
        os.chdir(elsewhere)
        config = resolve_config(path).validate()
        files = config.input_files()
        self.assertEqual(files["network_file"], (self.folder / "project/roads/mine.net.xml").resolve())
        self.assertTrue(files["rh_demand_file"].is_relative_to(resources.data_root()))
        with self.subTest("two inputs with one name"):
            (self.folder / "project/other/mine.csv").write_text("different", encoding="utf-8")
            properties, run_dir = self.properties(config)
            self.assertEqual((properties["EV_DEMAND_FILE"], properties["GV_DEMAND_FILE"]), ("inputs/ev_demand_file/mine.csv", "inputs/gv_demand_file/mine.csv"))
            self.assertEqual((run_dir / properties["GV_DEMAND_FILE"]).read_text(encoding="utf-8"), "different")
            self.assertEqual(properties["NETWORK_FILE"], "/opt/metsr-inputs/mine.net.xml")
        with self.subTest("a data root of the user"):
            root = self.folder / "my data"
            (root / "roads").mkdir(parents=True)
            (root / "roads" / "mine.net.xml").write_bytes(source["network_file"].read_bytes())
            own = resolve_config({"network_file": "data/roads/mine.net.xml", "map": None}, data_root=root)
            self.assertEqual(own.input_files()["network_file"], (root / "roads" / "mine.net.xml").resolve())
        with self.subTest("a missing input"), self.assertRaisesRegex(ConfigurationError, r"(?s)network_file: cannot find 'roads/gone.net.xml'. Looked in:\n.*project"):
            resolve_config(path, overrides={"network_file": "roads/gone.net.xml"}).input_files()
        self.assertEqual(list(elsewhere.iterdir()), [])

    def test_shapefiles_keep_their_companions(self):
        """The simulator reads .shp, .shx and .dbf together."""
        empty = resources.data_root() / "Empty" / "facility" / "zone"
        for item in empty.glob("empty_zone.*"):
            (self.folder / item.name.replace("empty_zone", "blocks")).write_bytes(item.read_bytes())
        config = resolve_config("four-zone", overrides={"zone_file": str(self.folder / "blocks")})
        properties, run_dir = self.properties(config)
        staged = run_dir / properties["ZONES_SHAPEFILE"]
        self.assertEqual({item.suffix for item in staged.parent.iterdir()}, {item.suffix for item in empty.glob("empty_zone.*")} - {".csv"})
        self.assertEqual((run_dir / properties["ZONES_CSV"]).name, "blocks.csv")

    def test_every_setting_reaches_the_simulator(self):
        """Compare the generated file with a plain reading of the JSON files."""
        for scenario, file in (("town05", "run_cosim_CARLAT5.json"), ("nyc", "run_interactive_NYC.json"), ("nyc-rl", "run_interactive_NYC_RL.json")):
            if not metsr.get_scenario(scenario).available():
                continue
            wanted = {}
            for _, fields in config_layers(resources.config_dir() / file):
                wanted.update(fields)
            properties, _ = self.properties(resolve_config(scenario), name=scenario)
            compared = 0
            for name, value in wanted.items():
                if name.upper() in properties and isinstance(value, (int, float, bool)) and name != "v2x":  # Telemetry starts only on request.
                    self.assertEqual(properties[name.upper()].lower(), str(value).lower(), f"{scenario}: {name}")
                    compared += 1
            self.assertGreater(compared, 10, scenario)
            self.assertEqual(properties["SIMULATION_STEP_SIZE"], str(wanted["sim_step_size"]))
            self.assertEqual(properties["NETWORK_FILE"], wanted["network_file"].replace("data/", "/opt/metsr-inputs/", 1))
            self.assertEqual((properties["RANDOM_SEED"], properties["SYNCHRONIZED"], properties["V2X"]), (str(wanted["random_seeds"][0]), "true", "false"))

    def test_shared_inputs_are_only_read(self):
        config = resolve_config("town05")
        before = {path: path.stat().st_mtime_ns for path in config.input_files().values()}
        properties, run_dir = self.properties(config)
        self.assertEqual({path.relative_to(run_dir).as_posix() for path in run_dir.rglob("*") if path.is_file()},
                         {"log4j.properties", "data/Data.properties", "data/.metsr_hpc_inputs.json"}, "a small run copies no inputs")
        self.assertEqual({path: path.stat().st_mtime_ns for path in before}, before)
        local, _ = self.properties(config, name="local", backend="java")
        self.assertEqual(local["NETWORK_FILE"], config.input_files()["network_file"].as_posix())
        for name in set(local) - {"NETWORK_FILE"}:
            self.assertEqual(local[name].split("/")[-1], properties[name].split("/")[-1], name)

    def test_any_working_directory(self):
        code = ("import metsr, json; print(json.dumps({s.name: [str(p) for p in metsr.resolve_config(s).input_files().values()]"
                " for s in metsr.list_scenarios(available_only=True)}))")
        done = subprocess.run([sys.executable, "-c", code], cwd=self.folder, capture_output=True, text=True, timeout=60)
        self.assertEqual(done.returncode, 0, done.stderr)
        found = json.loads(done.stdout)
        self.assertTrue({"four-zone", "town05"} <= found.keys())
        for name, paths in found.items():
            self.assertTrue(paths and all(Path(path).is_absolute() and Path(path).is_file() for path in paths), name)


class SavedConfigurationTest(ConfigCase):
    def test_python_and_a_saved_file_agree(self):
        config = resolve_config("town05", overrides={"seed": 8, "num_etaxi": 3})
        again = resolve_config(config.save(self.folder / "saved" / "run.json"))
        self.assertEqual({**again.settings, "metsr_port": None}, {**config.settings, "metsr_port": None})
        self.assertEqual(again.fingerprint(), config.fingerprint())
        self.assertNotEqual(config.updated(num_etaxi=4).fingerprint(), config.fingerprint())
        self.assertEqual(config.updated(docker_cpus=2, port=4321).fingerprint(), config.fingerprint(), "where a run happens is not part of it")
        first, second = (self.properties(item, name)[0] for item, name in ((config, "a"), (again, "b")))
        self.assertEqual(first, second)

    def test_how_to_run_it_is_not_part_of_the_configuration(self):
        """An exported file also says how long to run. A run that starts from it saves the same settings as the original."""
        self.simulators()
        experiment = metsr.Experiment("four-zone", {"traffic": {"vehicles": 2}}, seed=3, horizon_s=2)
        path = experiment.save(self.folder / "experiment.json")
        self.assertEqual(json.loads(path.read_text(encoding="utf-8"))["experiment"]["horizon_s"], 2)
        self.assertIsInstance(resolve_config(path), RunConfig)
        self.assertNotIn("experiment", resolve_config(path).settings)
        saved = [json.loads((Path(item.run(output_dir=self.folder / name)["run_dir"]) / "config.json").read_text(encoding="utf-8"))
                 for name, item in (("first", experiment), ("second", metsr.Experiment.load(path)))]
        self.assertEqual(saved[0], saved[1])

    def test_an_incompatible_task_starts_nothing(self):
        started = self.simulators()
        with mock.patch("metsr.simulation._start_server", side_effect=AssertionError("a process was started")):
            with self.assertRaisesRegex(IncompatibleTaskError, "TaxiDispatch-v0 needs zones.*town05"):
                metsr.make("TaxiDispatch-v0", "town05")
            with self.assertRaisesRegex(IncompatibleTaskError, "needs charging stations"):
                metsr.Experiment("four-zone", task="EVCharging-v0").run(output_dir=self.folder)
        self.assertEqual((started, list(self.folder.iterdir())), ([], []))


class PartTest(ConfigCase):
    """A radio or a broker is an object, its options or only a name."""

    def test_three_ways_to_name_a_radio(self):
        self.simulators()
        for radio, radius_m in (("builtin", 300), ({"backend": "builtin", "radius_m": 50.0}, 50), (metsr.V2X(radius_m=80.0), 80)):
            with self.subTest(radio), self.launch(v2x=radio) as session:
                session.tick(2)
                self.assertEqual((session.radio.backend, session.radio.radius_m, session.radio.state), ("builtin", radius_m, "running"))

    def test_mistakes_start_nothing(self):
        started = self.simulators()
        for options, message in (({"v2x": True}, "v2x= takes a radio"), ({"v2x": "wifi"}, "The radio backend must be one of"),
                                 ({"v2x": {"radius": 50}}, "V2X has no option 'radius'. It has backend, "), ({"v2x": 5}, "Expected a metsr.V2X or its options, got 5"),
                                 ({"telemetry": {"server": "a:1"}}, "Telemetry has no option 'server'. It has servers, "), ({"telemetry": 5}, "Expected a metsr.Telemetry")):
            with self.subTest(options), self.assertRaisesRegex(ConfigurationError, message):
                self.launch(**options)
        self.assertEqual((started, list(self.folder.iterdir())), ([], []))


class ExitTest(ConfigCase):
    def test_the_library_never_ends_the_program(self):
        from metsr.utils.configuration import find_free_ports, read_run_config
        wrong = self.write("wrong.json", {"random_seeds": [1], "num_simulations": 3})
        with self.assertRaisesRegex(ConfigurationError, "one seed for each of the 3 simulations"):
            read_run_config(wrong)
        with mock.patch("socket.socket.bind", side_effect=OSError("in use")), self.assertRaises((ConfigurationError, OSError, RuntimeError)):
            find_free_ports(mock.Mock(), 1, max_attempts=2)
        package = Path(metsr.__file__).parent
        found = [str(path.relative_to(package)) for path in package.rglob("*.py") if "tests" not in path.parts and "sys.exit(" in path.read_text(encoding="utf-8")]
        self.assertLessEqual(set(found), {"__main__.py", "cli.py"}, found)


class ChoiceTest(FakeCase):
    """What a learning task uses is settled before a simulator starts."""

    @unittest.skipUnless(importlib.util.find_spec("gymnasium"), 'needs python -m pip install "metsr[rl]"')
    def test_options_with_a_name_of_their_own(self):
        with self.assertRaisesRegex(ConfigurationError, "cannot contain seed, record. Give simulator_seed, record to the environment itself"):
            metsr.make("TaxiDispatch-v0", launch_options={"record": 1, "seed": 3, "timeout": 10})

    def test_zones_and_stations_of_a_task(self):
        try:
            from metsr.envs.ride_hailing import count_choices
        except ImportError as exc:
            self.skipTest(str(exc))
        four, city = (metsr.resolve_config(name) for name in ("four-zone-charging", "nyc-rl"))
        self.assertEqual((count_choices(four, "zones", None, 4), count_choices(four, "charging_stations", None),
                          count_choices(city, "zones", [99, 225], 2)), (4, 2, 2))
        for arguments, message in (((city, "zones", None), r"'nyc-rl' brings its own zones. Choose the ones to use with zones=\[...\]"),
                                   ((city, "charging_stations", None), "with stations="),
                                   ((city, "zones", [99, "99"]), "lists an entry twice"),
                                   ((four, "zones", None, 3), "taxis_per_zone has 3 entries for 4 zones")):
            with self.subTest(message), self.assertRaisesRegex(ConfigurationError, message):
                count_choices(*arguments)
