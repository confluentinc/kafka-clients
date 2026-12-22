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

"""Fixtures of the Python tests that need a broker."""

import pytest


@pytest.fixture(scope="session")
def kafka_broker():
    """A single-node KRaft cluster, one for the test session, as a
    ``kafka_test_server.TestBroker``."""
    # Imported here: the other tests run without the gRPC packages.
    from .kafka_test_server import KafkaTestServer

    server = KafkaTestServer()
    try:
        broker = server.create_broker()
        yield broker
        broker.close()
    finally:
        server.close()
