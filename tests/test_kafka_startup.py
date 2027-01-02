import ast
import json
from pathlib import Path
import sys
import types
import unittest
from types import SimpleNamespace
from unittest import mock

from metsr.clients.KafkaDataProcessor import KafkaDataProcessor
from metsr.utils import util


class KafkaStartupTests(unittest.TestCase):
    def test_start_kafka_starts_required_services_then_waits(self):
        config = SimpleNamespace(kafka_bootstrap_servers="broker.example:9092")
        with (
            mock.patch.object(util, "run_docker_compose") as run_compose,
            mock.patch.object(util, "wait_for_kafka", return_value="broker.example:9092") as wait,
        ):
            result = util.start_kafka(config, timeout_s=17, compose_dir="compose-dir")

        run_compose.assert_called_once_with(
            "up",
            "-d",
            "zookeeper",
            "kafka",
            "init-kafka",
            compose_dir="compose-dir",
        )
        wait.assert_called_once_with("broker.example:9092", timeout_s=17)
        self.assertEqual(result, "broker.example:9092")

    def test_bootstrap_server_resolution_supports_dict_and_namespace(self):
        self.assertEqual(
            util.kafka_bootstrap_servers({"kafka_bootstrap_servers": "dict:9092"}),
            "dict:9092",
        )
        self.assertEqual(
            util.kafka_bootstrap_servers(
                SimpleNamespace(kafka_bootstrap_servers="namespace:9092")
            ),
            "namespace:9092",
        )

    def test_processor_translates_missing_broker_to_actionable_error(self):
        class NoBrokersAvailable(Exception):
            pass

        def unavailable_consumer(**kwargs):
            raise NoBrokersAvailable()

        kafka_module = types.ModuleType("kafka")
        kafka_module.KafkaConsumer = unavailable_consumer
        errors_module = types.ModuleType("kafka.errors")
        errors_module.NoBrokersAvailable = NoBrokersAvailable

        with mock.patch.dict(
            sys.modules,
            {"kafka": kafka_module, "kafka.errors": errors_module},
        ):
            with self.assertRaisesRegex(ConnectionError, "start_kafka"):
                KafkaDataProcessor(
                    {"kafka_bootstrap_servers": "missing-broker:9092"},
                    topics=("bsm",),
                )

    def test_advanced_client_tutorial_uses_checked_kafka_startup(self):
        path = Path(__file__).resolve().parents[1] / "tutorials/client_commands/advanced_commands.ipynb"
        notebook = json.loads(path.read_text(encoding="utf-8"))
        calls = [
            node for cell in notebook["cells"] if cell["cell_type"] == "code"
            for node in ast.walk(ast.parse("".join(cell["source"]))) if isinstance(node, ast.Call)
        ]
        self.assertTrue(any(isinstance(call.func, ast.Name) and call.func.id == "start_kafka"
                            for call in calls), f"{path.name} must call start_kafka")
        for call in calls:
            if ast.unparse(call.func) == "os.system":
                self.assertNotRegex(ast.unparse(call), r"docker[ -]compose\s+up\b")


if __name__ == "__main__":
    unittest.main()
