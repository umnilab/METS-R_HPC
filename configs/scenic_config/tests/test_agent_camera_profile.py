"""Reference camera comparisons change only scoped MindDrive RGB effects."""
import copy
import os
from pathlib import Path
from types import ModuleType
import unittest
from unittest.mock import Mock, patch

from scenic_integration.agent_camera_profile import (
    PROFILE_ENV, REFERENCE_EFFECTS, camera_profile_name, minddrive_camera_profile,
)


class Blueprint:
    def __init__(self):
        self.attributes = dict(REFERENCE_EFFECTS, image_size_x="800", image_size_y="600",
                               fov="90", lens_k="-1", gamma="2.2", sensor_tick="0",
                               enable_postprocess_effects="true")

    def set_attribute(self, name, value):
        self.attributes[name] = value

    def get_attribute(self, name):
        return float(self.attributes[name])

    def has_attribute(self, name):
        return name in self.attributes


def native_setup(blueprint, spec):
    if spec["type"].startswith("sensor.camera"):
        for target, source in (("image_size_x", "width"), ("image_size_y", "height"), ("fov", "fov")):
            blueprint.set_attribute(target, str(spec[source]))
        for name, value in zip(REFERENCE_EFFECTS, ("3.0", "3.0", "0.5", "0")):
            blueprint.set_attribute(name, value)
    elif spec["type"] == "sensor.other.gnss":
        blueprint.set_attribute("noise_lat_stddev", "0.000005")
    return blueprint


SPEC = dict(type="sensor.camera.rgb", id="CAM_FRONT", width=1600, height=900,
            fov=70, x=1.5, y=0, z=2.4, yaw=0, pitch=-3, roll=0)


class CameraProfileTests(unittest.TestCase):
    def setUp(self):
        self.module = ModuleType("test_camera_profile_host")
        self.original = Mock(side_effect=native_setup)
        self.module.setup_sensor_attributes = self.original
        self.host = type("PCLA", (), {"__module__": self.module.__name__})
        self.modules = patch.dict("sys.modules", {self.module.__name__: self.module})
        self.modules.start()
        self.addCleanup(self.modules.stop)

    def test_reference_changes_only_rgb_effects_and_preserves_native_identity(self):
        spec = copy.deepcopy(SPEC)
        expected_native = native_setup(Blueprint(), spec).attributes
        blueprint = Blueprint()
        with minddrive_camera_profile(self.host, "minddrive_3b", profile="bench2drive") as audit:
            self.assertIs(self.module.setup_sensor_attributes(blueprint, spec), blueprint)
            self.assertEqual(blueprint.attributes, dict(expected_native, **REFERENCE_EFFECTS))
            self.assertEqual(spec, SPEC)
            self.original.assert_called_once_with(blueprint, spec)
        self.assertIs(self.module.setup_sensor_attributes, self.original)
        self.assertEqual(audit["status"], "applied")
        self.assertEqual(audit["rgb_sensor_count"], 1)
        self.assertEqual(audit["rgb_sensors"][0]["native_effects"],
                         dict(zip(REFERENCE_EFFECTS, (3., 3., .5, 0.))))
        self.assertEqual(audit["rgb_sensors"][0]["effective_effects"],
                         {name: float(value) for name, value in REFERENCE_EFFECTS.items()})

    def test_native_profile_is_identical_and_explicit_profile_overrides_environment(self):
        previous = os.environ.get(PROFILE_ENV)
        with patch.dict(os.environ, {PROFILE_ENV: "bench2drive"}):
            with minddrive_camera_profile(self.host, "minddrive_05b", profile="native_pcla") as audit:
                blueprint = self.module.setup_sensor_attributes(Blueprint(), SPEC)
        self.assertEqual(blueprint.attributes, native_setup(Blueprint(), SPEC).attributes)
        self.assertEqual(audit["status"], "native_observed")
        self.assertEqual(os.environ.get(PROFILE_ENV), previous)

    def test_reference_does_not_change_depth_semantics_or_gnss(self):
        with minddrive_camera_profile(self.host, "minddrive_3b", profile="bench2drive") as audit:
            for kind in ("sensor.camera.depth", "sensor.camera.semantic_segmentation", "sensor.other.gnss"):
                spec = dict(SPEC, type=kind)
                blueprint = self.module.setup_sensor_attributes(Blueprint(), spec)
                self.assertEqual(blueprint.attributes, native_setup(Blueprint(), spec).attributes)
        self.assertEqual(audit["rgb_sensor_count"], 0)

    def test_other_family_ignores_environment_and_does_not_wrap_native_builder(self):
        with patch.dict(os.environ, {PROFILE_ENV: "bad_profile"}):
            with minddrive_camera_profile(self.host, "tfv6_visiononly") as audit:
                self.assertIs(self.module.setup_sensor_attributes, self.original)
        self.assertEqual(audit["status"], "not_applicable")

    def test_reference_failure_restores_binding_and_preserves_exception(self):
        failure = RuntimeError("native failed")
        self.original.side_effect = failure
        with self.assertRaises(RuntimeError) as caught:
            with minddrive_camera_profile(self.host, "minddrive_3b", profile="bench2drive") as audit:
                self.module.setup_sensor_attributes(Blueprint(), SPEC)
        self.assertIs(caught.exception, failure)
        self.assertIs(self.module.setup_sensor_attributes, self.original)
        self.assertEqual(audit["status"], "construction_failed")

    def test_inactive_wrapper_cannot_change_later_sensors_or_erase_third_party_binding(self):
        with minddrive_camera_profile(self.host, "minddrive_3b", profile="bench2drive") as audit:
            wrapper = self.module.setup_sensor_attributes
            third_party = lambda *args: wrapper(*args)
            self.module.setup_sensor_attributes = third_party
        blueprint = self.module.setup_sensor_attributes(Blueprint(), SPEC)
        self.assertEqual(blueprint.attributes, native_setup(Blueprint(), SPEC).attributes)
        self.assertIs(self.module.setup_sensor_attributes, third_party)
        self.assertEqual(audit["rgb_sensor_count"], 0)

    def test_missing_reference_attribute_fails_explicitly_but_native_audit_is_best_effort(self):
        blueprint = Blueprint()
        blueprint.has_attribute = lambda name: name != "lens_circle_multiplier"
        with minddrive_camera_profile(self.host, "minddrive_3b", profile="bench2drive"):
            with self.assertRaisesRegex(RuntimeError, "lacks reference attributes"):
                self.module.setup_sensor_attributes(blueprint, SPEC)
        blueprint.get_attribute = Mock(side_effect=KeyError("not exposed"))
        with minddrive_camera_profile(self.host, "minddrive_3b", profile="native_pcla") as audit:
            self.assertIs(self.module.setup_sensor_attributes(blueprint, SPEC), blueprint)
        self.assertTrue(all(value is None for value in audit["rgb_sensors"][0]["effective_effects"].values()))

    def test_missing_native_binding_is_nonintrusive_only_for_native_profile(self):
        del self.module.setup_sensor_attributes
        with minddrive_camera_profile(self.host, "minddrive_3b", profile="native_pcla") as audit:
            self.assertEqual(audit["status"], "native_helper_not_exposed")
        with self.assertRaisesRegex(RuntimeError, "does not expose"):
            with minddrive_camera_profile(self.host, "minddrive_3b", profile="bench2drive"):
                self.fail("unsupported reference profile entered")

    def test_profile_selector_rejects_typos_and_defaults_without_environment_mutation(self):
        with patch.dict(os.environ, {}, clear=True):
            self.assertEqual(camera_profile_name(), "bench2drive")
            self.assertNotIn(PROFILE_ENV, os.environ)
        with patch.dict(os.environ, {PROFILE_ENV: "bench2drive"}):
            self.assertEqual(camera_profile_name(), "bench2drive")
        with patch.dict(os.environ, {PROFILE_ENV: "native_pcla"}):
            self.assertEqual(camera_profile_name(), "native_pcla")
        for value in ("reference", "", True, []):
            with self.subTest(value=value), self.assertRaises(ValueError):
                camera_profile_name(value)


_ROOTS = [Path(value) for value in (os.environ.get("PCLA_HOME"), "D:/git/PCLA", "/mnt/d/git/PCLA") if value]
_NATIVE = next((root / "pcla_functions/setup_sensor_attributes.py" for root in _ROOTS
                if (root / "pcla_functions/setup_sensor_attributes.py").is_file()), Path("missing_pcla_sensor_setup"))


@unittest.skipUnless(_NATIVE.is_file(), "Installed PCLA sensor helper needed")
class InstalledCameraProfileTests(unittest.TestCase):
    setUp = CameraProfileTests.setUp

    def test_actual_native_helper_only_reference_effects_differ(self):
        namespace = {}
        exec(compile(_NATIVE.read_text(encoding="utf-8"), str(_NATIVE), "exec"), namespace)
        original = namespace["setup_sensor_attributes"]
        self.module.setup_sensor_attributes = original
        baseline = original(Blueprint(), SPEC)
        with minddrive_camera_profile(self.host, "minddrive_3b", profile="bench2drive") as audit:
            configured = self.module.setup_sensor_attributes(Blueprint(), SPEC)
        self.assertEqual(configured.attributes, dict(baseline.attributes, **REFERENCE_EFFECTS))
        self.assertEqual(audit["status"], "applied")
        self.assertIs(self.module.setup_sensor_attributes, original)


if __name__ == "__main__":
    unittest.main()
