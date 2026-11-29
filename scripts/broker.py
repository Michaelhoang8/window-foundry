"""Own one isolated development broker. Never manipulate other containers."""

import argparse
import json
import subprocess
import time
from pathlib import Path

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient

ROOT = Path(__file__).resolve().parents[1]
IMAGE = (
    "apache/kafka-native@sha256:7a360bbdfe201159c0e8834363197cda39bee5ed18afcc76bda4f98c74606e1e"
)
NAME = "window-foundry-kafka"
LABEL = "window-foundry-owned=2026-11-29"
VOLUME = "window-foundry-kafka-data"
PORT = 19110


def docker(*args, check=True, timeout=120):
    return subprocess.run(
        ["docker", *args], check=check, capture_output=True, text=True, timeout=timeout
    )


def inspect():
    result = docker("inspect", NAME, check=False, timeout=5)
    if result.returncode:
        return None
    value = json.loads(result.stdout)[0]
    if value["Config"]["Labels"].get("window-foundry-owned") != "2026-11-29":
        raise RuntimeError("Refusing container without this project's ownership label")
    return value


def startup_failure(message, current):
    logs = docker("logs", "--tail", "60", NAME, check=False, timeout=5)
    state = current.get("State", {}) if current else {"missing": True}
    return RuntimeError(
        message
        + "\nOwned container state: "
        + json.dumps(state)
        + "\nOwned broker log tail:\n"
        + (logs.stdout + logs.stderr)[-12000:]
    )


def wait_ready(timeout=45):
    """Docker Running is not protocol readiness; fail with owned startup diagnostics."""
    admin = AdminClient({"bootstrap.servers": f"127.0.0.1:{PORT}", "log_level": 0})
    deadline = time.monotonic() + timeout
    transient = {
        KafkaError._TRANSPORT,
        KafkaError._TIMED_OUT,
        KafkaError._ALL_BROKERS_DOWN,
        KafkaError.BROKER_NOT_AVAILABLE,
        KafkaError.LEADER_NOT_AVAILABLE,
    }
    while True:
        current = inspect()
        if current is None or not current["State"]["Running"]:
            raise startup_failure("Owned Kafka container exited before readiness", current)
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise startup_failure("Kafka protocol readiness deadline exceeded", current)
        try:
            metadata = admin.list_topics(timeout=min(1.5, remaining))
            if metadata.cluster_id and metadata.brokers:
                return metadata.cluster_id
        except KafkaException as error:
            if error.args[0].code() not in transient:
                raise startup_failure("Kafka readiness failed: " + str(error), current) from error
        time.sleep(min(0.1, max(0, deadline - time.monotonic())))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=["start", "stop", "status", "kill", "logs"])
    args = parser.parse_args()
    current = inspect()
    if args.action == "start":
        # The official image runs as UID 1000. An empty Docker-managed volume
        # starts root-owned; initialise only this exact project volume.
        volume = docker("volume", "inspect", VOLUME, check=False)
        if volume.returncode:
            docker("volume", "create", "--label", LABEL, VOLUME)
        elif (json.loads(volume.stdout)[0].get("Labels") or {}).get(
            "window-foundry-owned"
        ) != "2026-11-29":
            if not current or not any(m.get("Name") == VOLUME for m in current["Mounts"]):
                raise RuntimeError("Refusing unowned volume")
        if current is None or not current["State"]["Running"]:
            docker(
                "run",
                "--rm",
                "--network",
                "none",
                "--user",
                "0",
                "--memory",
                "64m",
                "--cpus",
                "0.25",
                "--cap-drop",
                "ALL",
                "--cap-add",
                "CHOWN",
                "--mount",
                f"type=volume,source={VOLUME},target=/owned-data",
                "--entrypoint",
                "chown",
                IMAGE,
                "1000:1000",
                "/owned-data",
            )
        if current is not None:
            if current["Config"]["Image"] != IMAGE:
                raise RuntimeError("Existing owned broker uses a different image")
            if not current["State"]["Running"]:
                print(docker("start", NAME).stdout)
        else:
            env = {
                "KAFKA_NODE_ID": "1",
                "KAFKA_PROCESS_ROLES": "broker,controller",
                "KAFKA_LISTENERS": "PLAINTEXT://:9092,CONTROLLER://:9093",
                "KAFKA_ADVERTISED_LISTENERS": f"PLAINTEXT://127.0.0.1:{PORT}",
                "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP": "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT",
                "KAFKA_CONTROLLER_LISTENER_NAMES": "CONTROLLER",
                "KAFKA_CONTROLLER_QUORUM_VOTERS": "1@127.0.0.1:9093",
                "KAFKA_INTER_BROKER_LISTENER_NAME": "PLAINTEXT",
                "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR": "1",
                "KAFKA_OFFSETS_TOPIC_NUM_PARTITIONS": "1",
                "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR": "1",
                "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR": "1",
                "KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS": "0",
                "KAFKA_AUTO_CREATE_TOPICS_ENABLE": "false",
                "KAFKA_NUM_PARTITIONS": "2",
                "KAFKA_LOG_DIRS": "/tmp/window-foundry-data",
                "KAFKA_NUM_NETWORK_THREADS": "2",
                "KAFKA_NUM_IO_THREADS": "2",
                "KAFKA_LOG_SEGMENT_BYTES": "16777216",
                "KAFKA_LOG_RETENTION_HOURS": "-1",
                "KAFKA_OPTS": "-Xmx256m -Xms64m",
                "CLUSTER_ID": "bWF0ZXJpYWxLZm91bmRyeQ",
            }
            command = [
                "run",
                "-d",
                "--name",
                NAME,
                "--label",
                LABEL,
                "--memory",
                "768m",
                "--memory-swap",
                "768m",
                "--cpus",
                "1",
                "--pids-limit",
                "128",
                "--restart",
                "no",
                "--cap-drop",
                "ALL",
                "--security-opt",
                "no-new-privileges",
                "-p",
                f"127.0.0.1:{PORT}:9092",
                "--mount",
                f"type=volume,source={VOLUME},target=/tmp/window-foundry-data",
            ]
            for key, value in env.items():
                command.extend(["-e", f"{key}={value}"])
            command.append(IMAGE)
            print(docker(*command).stdout)
        cluster_id = wait_ready()
        print(json.dumps({"kafka_ready": True, "cluster_id": cluster_id}))
        current = inspect()
    elif args.action in {"stop", "kill"}:
        if current is None:
            raise RuntimeError("Owned broker does not exist")
        print(docker(args.action, NAME).stdout)
        current = inspect()
    elif args.action == "logs":
        if current is None:
            raise RuntimeError("Owned broker does not exist")
        logs = docker("logs", "--tail", "60", NAME)
        print(logs.stdout + logs.stderr)
    if current:
        print(
            json.dumps(
                {
                    "name": NAME,
                    "id": current["Id"],
                    "image": current["Image"],
                    "running": current["State"]["Running"],
                    "oom_killed": current["State"]["OOMKilled"],
                    "memory_limit_bytes": current["HostConfig"]["Memory"],
                    "cpu_limit": current["HostConfig"]["NanoCpus"] / 1e9,
                    "ports": current["NetworkSettings"]["Ports"],
                },
                indent=2,
            )
        )


if __name__ == "__main__":
    main()
