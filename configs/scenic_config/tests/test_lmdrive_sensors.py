"""Scoped LMDrive sensor setup without CARLA, models, or simulator ticks."""

from types import ModuleType, SimpleNamespace
import sys
import unittest
from unittest.mock import Mock, patch

from scenic_integration.agent_setup import lmdrive_sensor_attributes


class Blueprint:
    def __init__(self):
        self.attributes = {}

    def set_attribute(self, name, value):
        self.attributes[name] = value


class LMDriveSensorProfileTests(unittest.TestCase):
    def setUp(self):
        self.module = ModuleType("sensor_profile_test_pcla")
        self.pcla_class = type("PCLA", (), {"__module__": self.module.__name__})
        # Keep restoration local to each test, including exceptions.
        context = patch.dict(sys.modules, {self.module.__name__: self.module})
        context.start()
        self.addCleanup(context.stop)

    def test_original_runs_first_and_its_returned_blueprint_is_preserved(self):
        source, configured = Blueprint(), Blueprint()
        specification = {"type": "sensor.other.gnss", "id": "GPS"}
        sentinel = object()

        def original(bp, spec, *args, **kwargs):
            self.assertIs(bp, source)
            self.assertIs(spec, specification)
            self.assertEqual(args, (sentinel,))
            self.assertEqual(kwargs, {"extra": sentinel})
            for axis in ("alt", "lat", "lon"):
                configured.set_attribute(f"noise_{axis}_stddev", "0.000005")
                configured.set_attribute(f"noise_{axis}_bias", "1.25")
            configured.set_attribute("sensor_tick", "0.01")
            return configured

        self.module.setup_sensor_attributes = Mock(side_effect=original)
        native_setup = self.module.setup_sensor_attributes
        shared_package = SimpleNamespace(setup_sensor_attributes=native_setup)
        with lmdrive_sensor_attributes(self.pcla_class, "lmdrive_llava"):
            result = self.module.setup_sensor_attributes(
                source, specification, sentinel, extra=sentinel
            )
            self.assertIs(shared_package.setup_sensor_attributes, native_setup)
        self.assertIs(result, configured)
        self.assertIs(self.module.setup_sensor_attributes, native_setup)
        native_setup.assert_called_once()
        self.assertEqual(source.attributes, {})
        self.assertEqual(configured.attributes, {
            **{f"noise_{axis}_stddev": "0.0" for axis in ("alt", "lat", "lon")},
            **{f"noise_{axis}_bias": "1.25" for axis in ("alt", "lat", "lon")},
            "sensor_tick": "0.01",
        })

    def test_other_sensors_keep_native_return_and_attributes(self):
        returned = object()
        native_setup = Mock(return_value=returned)
        self.module.setup_sensor_attributes = native_setup
        with lmdrive_sensor_attributes(self.pcla_class, "lmdrive_llama"):
            for kind in ("sensor.camera.rgb", "sensor.lidar.ray_cast",
                         "sensor.other.imu", "sensor.other.radar"):
                with self.subTest(kind=kind):
                    bp, spec = Blueprint(), {"type": kind}
                    self.assertIs(self.module.setup_sensor_attributes(bp, spec), returned)
                    native_setup.assert_called_with(bp, spec)
                    self.assertEqual(bp.attributes, {})
        self.assertIs(self.module.setup_sensor_attributes, native_setup)

    def test_other_agent_families_do_not_inspect_or_patch_pcla(self):
        class Opaque:
            def __getattribute__(self, name):
                raise AssertionError(f"Unexpected inspection: {name}")

        for selector in ("simlingo_simlingo", "minddrive_05b", "orion_base",
                         "carl_roach_0", "lmdriveother_llava"):
            with self.subTest(selector=selector):
                with lmdrive_sensor_attributes(Opaque(), selector):
                    pass

    def test_original_failure_propagates_and_restores_binding(self):
        failure = ValueError("native sensor setup failed")
        original = Mock(side_effect=failure)
        self.module.setup_sensor_attributes = original
        with self.assertRaises(ValueError) as raised:
            with lmdrive_sensor_attributes(self.pcla_class, "lmdrive_vicuna"):
                self.module.setup_sensor_attributes(Blueprint(), {"type": "sensor.other.gnss"})
        self.assertIs(raised.exception, failure)
        self.assertIs(self.module.setup_sensor_attributes, original)

    def test_changed_contracts_fail_explicitly_and_restore_binding(self):
        for invalid in (None, object()):
            self.module.setup_sensor_attributes = invalid
            with self.subTest(invalid=invalid):
                with self.assertRaisesRegex(RuntimeError, "expected callable"):
                    with lmdrive_sensor_attributes(self.pcla_class, "lmdrive_llava"):
                        self.fail("Unsupported sensor setup reached construction")
                self.assertIs(self.module.setup_sensor_attributes, invalid)

        original = Mock(return_value=None)
        self.module.setup_sensor_attributes = original
        with self.assertRaisesRegex(RuntimeError, "did not return a sensor blueprint"):
            with lmdrive_sensor_attributes(self.pcla_class, "lmdrive_llava"):
                self.module.setup_sensor_attributes(Blueprint(), {"type": "sensor.other.gnss"})
        self.assertIs(self.module.setup_sensor_attributes, original)

    def test_blueprint_configuration_failure_restores_binding(self):
        failure = RuntimeError("Blueprint rejected attribute")
        blueprint = SimpleNamespace(set_attribute=Mock(side_effect=failure))
        original = Mock(return_value=blueprint)
        self.module.setup_sensor_attributes = original
        with self.assertRaises(RuntimeError) as raised:
            with lmdrive_sensor_attributes(self.pcla_class, "lmdrive_llava"):
                self.module.setup_sensor_attributes(Blueprint(), {"type": "sensor.other.gnss"})
        self.assertIs(raised.exception, failure)
        self.assertIs(self.module.setup_sensor_attributes, original)


if __name__ == "__main__":
    unittest.main()
