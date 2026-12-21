"""Validate CSV parsing and numeric next offsets on one disposable local Kafka."""

import os
import shutil
import subprocess  # nosec B404
import time
from pathlib import Path

from harbor.commands import collect
from harbor.engine import analyze, reset_csv

IMAGE = "apache/kafka:4.2.2@sha256:1213eb3943d551e5ed1fca7a4e109001cee35770b66a02a0c37a8964efe09b69"


def docker(*args: str, stream: str | None = None, timeout: int = 130) -> str:
    executable = shutil.which("docker")
    if not executable:
        raise ValueError("Docker not found")
    return subprocess.run(  # nosec B603
        [executable, *args],
        input=stream,
        text=True,
        check=True,
        stdout=subprocess.PIPE,
        timeout=timeout,
    ).stdout.strip()


def main() -> None:
    if not os.environ.get("COMPOSE_PROJECT_NAME", "").startswith("harbor-check-"):
        raise SystemExit("Use a disposable harbor-check- project")
    packet = collect(Path("fixtures/before"))
    file = reset_csv(packet, analyze(packet))
    container = docker(
        "run",
        "--rm",
        "-d",
        "--network",
        "none",
        "--memory=980m",
        "-e",
        "KAFKA_HEAP_OPTS=-Xms64m -Xmx270m",
        "-e",
        "JAVA_TOOL_OPTIONS=-XX:ActiveProcessorCount=2",
        "-e",
        "KAFKA_NODE_ID=1",
        "-e",
        "KAFKA_PROCESS_ROLES=broker,controller",
        "-e",
        "KAFKA_LISTENERS=PLAINTEXT://127.0.0.1:9092,CONTROLLER://127.0.0.1:9093",
        "-e",
        "KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://127.0.0.1:9092",
        "-e",
        "KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER",
        "-e",
        "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT",
        "-e",
        "KAFKA_CONTROLLER_QUORUM_VOTERS=1@127.0.0.1:9093",
        "-e",
        "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1",
        "-e",
        "KAFKA_OFFSETS_TOPIC_NUM_PARTITIONS=1",
        "-e",
        "KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0",
        "--hostname",
        "localhost",
        IMAGE,
        timeout=300,
    )

    def run(tool: str, *args: str, stream: str | None = None) -> str:
        return docker(
            "exec",
            "-i",
            container,
            f"/opt/kafka/bin/kafka-{tool}.sh",
            "--bootstrap-server",
            "127.0.0.1:9092",
            *args,
            stream=stream,
        )

    try:
        for _ in range(55):
            logs = docker("logs", "--tail", "50", container)
            if "Kafka Server started" in logs or "Transition from STARTING to STARTED" in logs:
                break
            time.sleep(2)
        else:
            raise RuntimeError(logs[-1200:])
        run(
            "topics",
            "--create",
            "--topic",
            "checkout",
            "--partitions",
            "2",
            "--replication-factor",
            "1",
        )
        run(
            "console-producer",
            "--topic",
            "checkout",
            "--property",
            "parse.key=true",
            "--property",
            "key.separator=:",
            stream="".join(f"key-{i}:synthetic\n" for i in range(100)),
        )
        path = docker("exec", container, "mktemp")
        docker("exec", "-i", container, "tee", path, stream=file)
        out = run(
            "consumer-groups",
            "--group",
            "orders",
            "--reset-offsets",
            "--from-file",
            path,
            "--dry-run",
        )
        actual = [line.split()[-3:] for line in out.splitlines() if "checkout" in line.split()]
        if sorted(actual) != sorted(line.split(",") for line in file.splitlines()):
            raise RuntimeError("Broker changed the proposed offsets: " + out)
        print(out)
    finally:
        docker("stop", "-t", "10", container)


if __name__ == "__main__":
    main()
