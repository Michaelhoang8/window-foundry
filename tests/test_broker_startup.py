import unittest
from types import SimpleNamespace
from unittest.mock import patch

from confluent_kafka import KafkaError, KafkaException

from scripts import broker


class BrokerReadinessTests(unittest.TestCase):
    def test_running_container_requires_actual_metadata_before_success(self):
        with (
            patch.object(broker, "inspect", return_value={"State": {"Running": True}}),
            patch.object(broker, "AdminClient") as factory,
            patch.object(broker.time, "sleep"),
        ):
            factory.return_value.list_topics.side_effect = [
                KafkaException(KafkaError(KafkaError._TRANSPORT)),
                SimpleNamespace(cluster_id=None, brokers={}),
                SimpleNamespace(cluster_id="owned-cluster", brokers={1: object()}),
            ]
            self.assertEqual(broker.wait_ready(), "owned-cluster")
            self.assertEqual(factory.return_value.list_topics.call_count, 3)

    def test_exited_container_reports_actual_state_and_stderr(self):
        with (
            patch.object(
                broker, "inspect", return_value={"State": {"Running": False, "ExitCode": 1}}
            ),
            patch.object(broker, "AdminClient") as factory,
            patch.object(
                broker, "docker", return_value=SimpleNamespace(stdout="", stderr="startup failed")
            ),
        ):
            with self.assertRaisesRegex(RuntimeError, "startup failed"):
                broker.wait_ready()
            factory.return_value.list_topics.assert_not_called()

    def test_readiness_deadline_is_bounded(self):
        with (
            patch.object(broker, "inspect", return_value={"State": {"Running": True}}),
            patch.object(broker, "AdminClient") as factory,
            patch.object(broker.time, "monotonic", side_effect=[0, 46]),
            patch.object(
                broker, "docker", return_value=SimpleNamespace(stdout="still booting", stderr="")
            ),
        ):
            with self.assertRaisesRegex(RuntimeError, "deadline exceeded"):
                broker.wait_ready()
            factory.return_value.list_topics.assert_not_called()

    def test_nontransient_failure_is_not_retried(self):
        with (
            patch.object(broker, "inspect", return_value={"State": {"Running": True}}),
            patch.object(broker, "AdminClient") as factory,
            patch.object(broker, "docker", return_value=SimpleNamespace(stdout="", stderr="")),
        ):
            factory.return_value.list_topics.side_effect = KafkaException(
                KafkaError(KafkaError.CLUSTER_AUTHORIZATION_FAILED)
            )
            with self.assertRaisesRegex(RuntimeError, "readiness failed"):
                broker.wait_ready()
            self.assertEqual(factory.return_value.list_topics.call_count, 1)


if __name__ == "__main__":
    unittest.main()
