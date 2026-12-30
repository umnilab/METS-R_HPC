"""Driver settings written by the launcher for METS-R SIM d9e6ed7."""

import json
from pathlib import Path
import tempfile
import unittest

from utils.configuration import _read_property_values, read_run_config
from utils.simulation_setup import _property_override_value, modify_property_file


ROOT = Path(__file__).resolve().parents[2]
TOWN05 = ROOT / "configs/metsr_config/run_cosim_CARLAT5.json"


class DriverPropertyTests(unittest.TestCase):
    def test_template_and_inherited_run_use_sim_defaults(self):
        expected = {
            "CAR_FOLLOWING_MODEL": "IDM",
            "LANE_CHANGING_MODEL": "AHMED",
            "DESIRED_SPEED_STD": "0.5",
            "HERMAN_MIN_GAP": "2.5",
            "KRAUSS_ACTION_STEP_LENGTH": "0.0",
            "WIEDEMANN74_TAU": "0.0",
            "WIEDEMANN_JERK_LIMIT": "0.0",
            "MIN_LEAD": "0.9144",
            "MIN_LAG": "1.524",
            "minLeadDLC": "0.9144",
            "minLagDLC": "1.524",
            "MLCgamma": "2.691e-4",
            "LC2013_KEEP_RIGHT_PARAM": "1.0",
            "LC2013_SPEED_GAIN_THRESHOLD": "0.2",
            "LC2013_SPEED_GAIN_LOOKAHEAD": "0.0",
            "LC2013_KEEP_RIGHT_ACCEPTANCE_TIME": "-1.0",
        }
        with tempfile.TemporaryDirectory() as directory:
            config = read_run_config(TOWN05)
            modify_property_file(config, str(ROOT / "data"), directory, 4100, 0, config.template)
            for filename in (ROOT / "data/Data.properties.Template", Path(directory) / "Data.properties"):
                with self.subTest(filename=filename):
                    properties = _read_property_values(filename)
                    self.assertEqual({key: properties[key] for key in expected}, expected)

    def test_child_options_select_each_instance_and_preserve_java_key_spelling(self):
        with tempfile.TemporaryDirectory() as directory:
            child = Path(directory) / "pair.json"
            child.write_text(json.dumps({
                "parent_config": str(TOWN05),
                "num_simulations": 2, "random_seeds": [42, 43], "metsr_port": [4100, 4101],
                "car_following_model": ["IDM", "HERMAN"],
                "lane_changing_model": ["AHMED", "LC2013"],
                "desired_speed_std": [0, 0.25], "herman_min_gap": [2.5, 0],
                "mlc_gamma": 0.001, "min_lead_dlc": 1.1, "min_lag_dlc": 1.8,
            }), encoding="utf-8")
            config = read_run_config(child)
            for index, port in enumerate(config.metsr_port):
                modify_property_file(config, str(ROOT / "data"), directory, port, index, config.template)
                properties = _read_property_values(Path(directory) / "Data.properties")
                for name in ("car_following_model", "lane_changing_model", "desired_speed_std", "herman_min_gap"):
                    self.assertEqual(properties[name.upper()], str(getattr(config, name)[index]))
                self.assertEqual(properties["MLCgamma"], "0.001")
                self.assertEqual(properties["minLeadDLC"], "1.1")
                self.assertEqual(properties["minLagDLC"], "1.8")

    def test_legacy_template_gets_missing_settings_once_and_keeps_custom_values(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            template = root / "Data.properties.Legacy"
            template.write_text("CAR_FOLLOWING_MODEL = HERMAN", encoding="utf-8")
            modify_property_file({}, directory, directory, 4100, 0, "Legacy")
            output = root / "Data.properties"
            self.assertIn("CAR_FOLLOWING_MODEL = HERMAN", output.read_text().splitlines())
            self.assertEqual(_read_property_values(output)["DESIRED_SPEED_STD"], "0.5")
            self.assertEqual(_read_property_values(output)["HERMAN_MIN_GAP"], "2.5")

            template.write_text("DESIRED_SPEED_STD = 0.75", encoding="utf-8")
            modify_property_file({"herman_min_gap": 1.5}, directory, directory, 4100, 0, "Legacy")
            lines = output.read_text().splitlines()
            self.assertEqual([s for s in lines if s.startswith("DESIRED_SPEED_STD")],
                             ["DESIRED_SPEED_STD = 0.75"])
            self.assertEqual([s for s in lines if s.startswith("HERMAN_MIN_GAP")],
                             ["HERMAN_MIN_GAP = 1.5"])

    def test_driver_settings_reject_invalid_values_before_launch(self):
        for name in ("desired_speed_std", "herman_min_gap"):
            for value in (-0.1, False, "fast", float("nan"), float("inf"), float("-inf")):
                with self.subTest(name=name, value=value), self.assertRaisesRegex(ValueError, name):
                    _property_override_value(name.upper(), {name: [0, value]}, 4101, 1)
