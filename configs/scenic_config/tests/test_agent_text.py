"""Passive language output capture must not run or alter native inference."""
import gc
from types import SimpleNamespace as NS
import unittest
from unittest.mock import Mock
import weakref

from scenic_integration.agent_text import install_generated_text_hook, _MAX_TEXT, _TRUNCATED


class FakeModel:
    def __init__(self):
        self.hooks = []
        self.calls = 0

    def register_forward_hook(self, callback):
        self.hooks.append(callback)
        return NS(remove=lambda: self.hooks.remove(callback) if callback in self.hooks else None)

    def __call__(self, output):
        self.calls += 1
        for callback in list(self.hooks):
            replacement = callback(self, ("private input prompt",), output)
            if replacement is not None:
                output = replacement
        return output


class Agent:
    def __init__(self):
        self.model = FakeModel()


class AgentTextTests(unittest.TestCase):
    def host(self):
        return NS(agent_instance=Agent(), cleanup=Mock())

    def test_simlingo_passively_captures_only_language_and_does_not_duplicate_hook(self):
        host = self.host()
        model = host.agent_instance.model
        self.assertTrue(install_generated_text_hook(host, "simlingo"))
        self.assertTrue(install_generated_text_hook(host, "simlingo_1"))
        self.assertEqual(len(model.hooks), 1)
        self.assertEqual(model.calls, 0)
        output = (object(), object(), ["Yield to the crossing vehicle."])
        self.assertIs(model(output), output)
        self.assertEqual(model.calls, 1)
        self.assertEqual(host.agent_instance.latest_generated_text, "Yield to the crossing vehicle.")
        self.assertEqual(host.agent_instance.latest_generated_text_source, "SimLingo response")
        model((object(), object(), None))
        model((object(), object(), []))
        model((object(), object(), [""]))
        self.assertEqual(host.agent_instance.latest_generated_text, "Yield to the crossing vehicle.")
        model((object(), object(), ["Proceed through the intersection."]))
        self.assertEqual(host.agent_instance.latest_generated_text, "Proceed through the intersection.")

    def test_minddrive_captures_only_answer_strings_and_bounds_the_payload(self):
        host = self.host()
        self.assertTrue(install_generated_text_hook(host, "minddrive"))
        output = [{"text_out": [{"Q": "private prompt", "A": "Wait."},
                                {"Q": "other input", "A": "Then continue."},
                                {"Q": "tensor answer", "A": object()}],
                   "pts_bbox": object()}]
        self.assertIs(host.agent_instance.model(output), output)
        self.assertEqual(host.agent_instance.latest_generated_text, "Wait.\n\nThen continue.")
        host.agent_instance.model([{"text_out": [{"A": "x" * (_MAX_TEXT * 2)}]}])
        self.assertEqual(len(host.agent_instance.latest_generated_text), _MAX_TEXT)
        self.assertTrue(host.agent_instance.latest_generated_text.endswith(_TRUNCATED))
        previous = host.agent_instance.latest_generated_text
        host.agent_instance.model([{"text_out": []}])
        self.assertEqual(host.agent_instance.latest_generated_text, previous)
        host.agent_instance.model([{"text_out": [{"A": "The crossing is now clear."}]}])
        self.assertEqual(host.agent_instance.latest_generated_text, "The crossing is now clear.")

    def test_cleanup_releases_hook_before_native_cleanup_and_does_not_retain_agent(self):
        host = self.host()
        model = host.agent_instance.model
        native_cleanup = host.cleanup
        native_cleanup.side_effect = lambda **kwargs: self.assertEqual(model.hooks, [])
        self.assertTrue(install_generated_text_hook(host, "simlingo"))
        model((None, None, ["Wait."]))
        host.cleanup(destroy_vehicle=False)
        self.assertIsNone(host.agent_instance.latest_generated_text)
        host.cleanup(destroy_vehicle=False)
        self.assertEqual(native_cleanup.call_count, 2)
        native_cleanup.assert_called_with(destroy_vehicle=False)
        ref = weakref.ref(host.agent_instance)
        del host.agent_instance
        gc.collect()
        self.assertIsNone(ref())

    def test_unsupported_or_missing_model_hook_is_a_noop(self):
        for selector in ("lmdrive", "tfv6_visiononly", "impromptu_vla"):
            host = self.host()
            self.assertFalse(install_generated_text_hook(host, selector))
            self.assertEqual(host.agent_instance.model.hooks, [])
            self.assertFalse(hasattr(host.agent_instance, "latest_generated_text"))
        self.assertFalse(install_generated_text_hook(NS(), "simlingo"))

    def test_cleanup_removes_class_method_shadow_before_native_cleanup(self):
        calls = []
        owner = self

        class Host:
            def __init__(self):
                self.agent_instance = Agent()

            def cleanup(self, *, destroy_vehicle=True):
                owner.assertNotIn("cleanup", vars(self))
                calls.append(destroy_vehicle)

        host = Host()
        self.assertTrue(install_generated_text_hook(host, "simlingo"))
        host.cleanup(destroy_vehicle=False)
        host.cleanup(destroy_vehicle=False)
        self.assertEqual(calls, [False, False])

    def test_registration_failure_does_not_affect_policy_cleanup(self):
        host = self.host()
        native_cleanup = host.cleanup
        host.agent_instance.model.register_forward_hook = Mock(side_effect=RuntimeError("unsupported"))
        self.assertFalse(install_generated_text_hook(host, "simlingo"))
        self.assertIs(host.cleanup, native_cleanup)

    def test_custom_attribute_read_failures_are_nonfatal(self):
        def unavailable(_instance):
            raise RuntimeError("custom handle unavailable")

        for attribute in ("agent_instance", "cleanup", "_demo5_generated_text_hook"):
            host_type = type("CustomHost", (), {attribute: property(unavailable)})
            host = host_type()
            if attribute != "agent_instance":
                host.agent_instance = Agent()
            if attribute != "cleanup":
                host.cleanup = Mock()
            with self.subTest(attribute=attribute):
                self.assertFalse(install_generated_text_hook(host, "simlingo"))
        for attribute in ("model", "register_forward_hook"):
            custom = type("CustomModelAccess", (), {attribute: property(unavailable)})()
            agent = custom if attribute == "model" else NS(model=custom)
            self.assertFalse(install_generated_text_hook(NS(agent_instance=agent, cleanup=Mock()), "simlingo"))


if __name__ == "__main__":
    unittest.main()
