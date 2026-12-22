# Copyright 2026 Confluent Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""The Kafka test server (``tools/kafka-test-server``) for the Python tests: one
Java process that runs Kafka clusters and tools, reached over gRPC.

`KafkaTestServer` starts it. The server exits, closing its clusters, when its
standard input closes, so it goes away with the test process however that ends.
``KAFKA_TEST_SERVER_ADDRESS`` (``host:port``) makes the tests use a server that
already runs instead.

It needs a JDK, the built server (``make test-server`` in the repository root)
and the gRPC stubs (``make -C python test-server-stubs``).
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import IO, Any

from confluent_kafka import ExecutionError
from confluent_kafka.admin import Admin, NewPartitions, NewTopic, OffsetSpec
from confluent_kafka.common import TopicPartition
from confluent_kafka.common.errors import UnknownTopicOrPartitionError

_REPOSITORY = Path(__file__).resolve().parents[2]
_INSTALL = _REPOSITORY / "tools/kafka-test-server/build/install/kafka-test-server"
_STUBS = _REPOSITORY / "rust/target/grpc-native/python"
# On a disk: the system's temporary directory can be a small one in memory.
_DATA = _REPOSITORY / "rust/target/kafka-test-server"

# What the server prints, followed by its address, once it accepts calls.
_LISTENING = "Kafka test server listening on "

# How long the server may take to start, and then each cluster, in seconds: a
# hang fails the tests with a message instead of holding them.
_START_TIMEOUT = 120.0
# How long the server may take to close its clusters and exit.
_EXIT_TIMEOUT = 60.0

# What a single-node cluster needs besides the server's own defaults.
_SINGLE_NODE = {
    "transaction.state.log.replication.factor": "1",
    "transaction.state.log.min.isr": "1",
    "share.coordinator.state.topic.replication.factor": "1",
    "share.coordinator.state.topic.min.isr": "1",
    "group.initial.rebalance.delay.ms": "0",
}


class KafkaTestServer:
    """The connection to the test server, and the server process when this
    object started it."""

    def __init__(self) -> None:
        if not (_STUBS / "kafka_test_server_pb2_grpc.py").is_file():
            raise RuntimeError(
                "the test server's gRPC stubs are not generated: run "
                f"`make -C python test-server-stubs` in the repository root ({_STUBS})")
        # Last, so that nothing in that directory hides an installed module.
        sys.path.append(str(_STUBS))
        import grpc
        import kafka_test_server_pb2 as messages
        import kafka_test_server_pb2_grpc as services

        self._messages = messages
        self._process: subprocess.Popen[str] | None = None
        address = os.environ.get("KAFKA_TEST_SERVER_ADDRESS")
        if not address:
            self._process, address = _start_server()
        self._channel = grpc.insecure_channel(address)
        self._clusters = services.KafkaClusterServiceStub(self._channel)
        self._tools = services.KafkaToolServiceStub(self._channel)

    def create_broker(self) -> TestBroker:
        """A new cluster of one node, broker and controller."""
        cluster = self._clusters.CreateCluster(self._messages.CreateClusterRequest(
            brokers=1, controllers=1, combined=True, disks_per_broker=1,
            server_properties=_SINGLE_NODE), timeout=_START_TIMEOUT)
        return TestBroker(self, cluster)

    def destroy_cluster(self, cluster_id: str) -> None:
        self._clusters.DestroyCluster(self._messages.DestroyClusterRequest(id=cluster_id))

    def start_tool(self, main_class: str, args: list[str]) -> TestTool:
        """Start the Kafka tool ``main_class`` in a JVM of its own."""
        started = self._tools.StartTool(
            self._messages.RunToolRequest(main_class=main_class, args=args))
        return TestTool(self, started.id)

    def stop_tool(self, tool_id: str) -> Any:
        return self._tools.StopTool(self._messages.StopToolRequest(id=tool_id))

    def close(self) -> None:
        """Disconnect, and stop the server if this object started it."""
        self._channel.close()
        if self._process is not None:
            assert self._process.stdin is not None
            self._process.stdin.close()
            try:
                self._process.wait(timeout=_EXIT_TIMEOUT)
            except subprocess.TimeoutExpired:
                self._process.kill()
                self._process.wait()
                raise


class TestTool:
    """A Kafka tool that runs in the test server's care."""

    __test__ = False

    def __init__(self, server: KafkaTestServer, tool_id: str) -> None:
        self._server = server
        self._id = tool_id

    def stop(self) -> Any:
        """Kill the tool if it still runs; its exit code and output."""
        return self._server.stop_tool(self._id)


class TestBroker:
    """A single-node cluster of the test server."""

    __test__ = False

    def __init__(self, server: KafkaTestServer, cluster: Any) -> None:
        self._server = server
        self._id = cluster.id
        plaintext = server._messages.SECURITY_PROTOCOL_PLAINTEXT
        listener = next(each for each in cluster.brokers[0].listeners
                        if each.protocol == plaintext)
        self.bootstrap_servers = f"{listener.host}:{listener.port}"
        self._admin = Admin.create(configs={"bootstrap.servers": self.bootstrap_servers})

    def create_topic(self, topic: str, partitions: int = 1,
                     configs: dict[str, str] | None = None) -> None:
        """Create ``topic`` with the topic ``configs``, its leaders ready."""
        new_topic = NewTopic(name=topic, num_partitions=partitions, replication_factor=1)
        if configs:
            new_topic.configs(configs=configs)
        self._admin.create_topics(new_topics=[new_topic]).all().get(timeout=30.0)
        self._wait_for_partition_leaders(topic, partitions)

    def add_partitions(self, topic: str, partitions: int) -> None:
        """Grow ``topic`` to ``partitions`` partitions, their leaders ready."""
        self._admin.create_partitions(
            new_partitions={topic: NewPartitions.increase_to(total_count=partitions)},
        ).all().get(timeout=30.0)
        self._wait_for_partition_leaders(topic, partitions)

    def _wait_for_partition_leaders(self, topic: str, partitions: int) -> None:
        """Wait until the leader of each partition serves it.

        The controller answers before the broker has applied its leadership. An
        idempotent producer that sends in between can have its first batch
        refused with NOT_LEADER_OR_FOLLOWER and the next one accepted; the
        broker then answers every retry of the first with
        OUT_OF_ORDER_SEQUENCE_NUMBER, until it expires. ListOffsets meets the
        same leader check as a produce and writes nothing. It retries while a
        partition has no leader, but not while the broker does not know the
        topic yet."""
        latest = {TopicPartition(topic=topic, partition=partition): OffsetSpec.latest()
                  for partition in range(partitions)}
        deadline = time.monotonic() + 30.0
        while True:
            try:
                self._admin.list_offsets(topic_partition_offsets=latest).all().get(timeout=30.0)
                return
            except ExecutionError as error:
                if (not isinstance(error.__cause__, UnknownTopicOrPartitionError)
                        or time.monotonic() > deadline):
                    raise
            time.sleep(0.05)

    def start_producer_performance(self, topic: str, num_records: int, record_size: int,
                                   throughput: int) -> TestTool:
        """Start Kafka's ``ProducerPerformance``, which writes records stamped
        with their creation time, and return without waiting for it."""
        return self._server.start_tool("org.apache.kafka.tools.ProducerPerformance", [
            "--topic", topic, "--num-records", str(num_records),
            "--record-size", str(record_size), "--throughput", str(throughput),
            "--producer-props", f"bootstrap.servers={self.bootstrap_servers}", "acks=1"])

    def close(self) -> None:
        """Destroy the cluster."""
        self._admin.close()
        self._server.destroy_cluster(self._id)


def _start_server() -> tuple[subprocess.Popen[str], str]:
    """Start the server; its process and its address, once it accepts calls."""
    if not (_INSTALL / "lib").is_dir():
        raise RuntimeError("the Kafka test server is not built: run `make test-server` in "
                           f"the repository root ({_INSTALL} is missing)")
    home = os.environ.get("JAVA_HOME")
    java = str(Path(home, "bin", "java")) if home else shutil.which("java")
    if java is None:
        raise RuntimeError("the Kafka test server needs a JDK: set JAVA_HOME, or put java on PATH")
    _DATA.mkdir(parents=True, exist_ok=True)
    log = _DATA / "python.log"
    with log.open("w") as log_file:
        process = subprocess.Popen(
            [java, f"@{_INSTALL / 'server.args'}", "-cp", str(_INSTALL / "lib" / "*"),
             "io.confluent.kafka.testserver.TestServer", "--data-dir", str(_DATA)],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=log_file, text=True)
    assert process.stdout is not None
    # Killing the server ends its output, and so the loop.
    start_timeout = threading.Timer(_START_TIMEOUT, process.kill)
    start_timeout.daemon = True
    start_timeout.start()
    try:
        for line in process.stdout:
            if line.startswith(_LISTENING):
                # Nothing else is expected there, but a full pipe would block the server.
                threading.Thread(target=_drain, args=(process.stdout,), daemon=True).start()
                return process, line[len(_LISTENING):].strip()
    finally:
        start_timeout.cancel()
    raise RuntimeError(
        f"the Kafka test server did not start within {_START_TIMEOUT:g} s, or exited; see {log}")


def _drain(stream: IO[str]) -> None:
    for _ in stream:
        pass
