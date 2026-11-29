import unittest

from confluent_kafka import KafkaError, KafkaException, TopicPartition

from foundry.kafka import watermarks


class ReadinessTests(unittest.TestCase):
    def test_create_ack_can_precede_partition_leader_readiness(self):
        class Client:
            calls = 0
            refreshes = 0

            def get_watermark_offsets(self, partition, timeout):
                self.calls += 1
                if self.calls < 3:
                    raise KafkaException(KafkaError(KafkaError.NOT_LEADER_FOR_PARTITION))
                return 0, 0

            def list_topics(self, topic, timeout):
                self.refreshes += 1

        client = Client()
        self.assertEqual(watermarks(client, TopicPartition("fixture", 0), timeout=1), (0, 0))
        self.assertEqual(client.refreshes, 2)

    def test_nontransient_authorization_failure_is_not_retried(self):
        class Client:
            calls = 0

            def get_watermark_offsets(self, partition, timeout):
                self.calls += 1
                raise KafkaException(KafkaError(KafkaError.TOPIC_AUTHORIZATION_FAILED))

        client = Client()
        with self.assertRaises(KafkaException):
            watermarks(client, TopicPartition("fixture", 0), timeout=1)
        self.assertEqual(client.calls, 1)


if __name__ == "__main__":
    unittest.main()
