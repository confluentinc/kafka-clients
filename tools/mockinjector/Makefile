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

# MockInjector: the javaagent and the apache/kafka image that preloads it.
# Every target runs through Docker; no host JDK or Gradle is needed.
#
#   make -C tools/mockinjector test               unit tests
#   make -C tools/mockinjector image              broker image with the agent
#   make -C tools/mockinjector integration-test   Testcontainers test against the image

MOCKINJECTOR_DIR := $(abspath $(dir $(lastword $(MAKEFILE_LIST))))
REPO_ROOT := $(abspath $(MOCKINJECTOR_DIR)/../..)

# The Apache Kafka version of the base image. INTEGRATION_TEST_BROKER_TAG, the
# variable that picks the broker version of the Rust integration tests
# (rust/tests/common/kafka_cluster.rs), overrides it when set, so one variable
# drives both the harness and this build. The image is tagged
# <KAFKA_VERSION>-<MULTILANG_IMAGE_TAG>, the tag the harness runs.
KAFKA_VERSION ?= 4.4.0
ifneq ($(strip $(INTEGRATION_TEST_BROKER_TAG)),)
KAFKA_VERSION := $(strip $(INTEGRATION_TEST_BROKER_TAG))
endif
MULTILANG_IMAGE_TAG ?= dev
IMAGE ?= confluent-kafka-rust/kafka-mockinjector:$(KAFKA_VERSION)-$(MULTILANG_IMAGE_TAG)
GRADLE_IMAGE ?= gradle:9-jdk25
DOCKER_SOCKET ?= /var/run/docker.sock

USER_ID := $(shell id -u)
GROUP_ID := $(shell id -g)

# Gradle runs as the calling user so build/ stays owned by it; its caches live
# in the git-ignored .gradle-home next to this file.
GRADLE_ENV = -u $(USER_ID):$(GROUP_ID) \
	-e GRADLE_USER_HOME=/src/.gradle-home \
	-e HOME=/src/.gradle-home \
	-v $(MOCKINJECTOR_DIR):/src -w /src

.PHONY: test image integration-test clean

test:
	docker run --rm $(GRADLE_ENV) $(GRADLE_IMAGE) gradle --no-daemon test

image:
	DOCKER_BUILDKIT=1 docker build \
		-f $(MOCKINJECTOR_DIR)/Dockerfile \
		--build-arg KAFKA_VERSION=$(KAFKA_VERSION) \
		-t $(IMAGE) \
		$(REPO_ROOT)

# Testcontainers talks to the host daemon through the mounted socket. The
# Gradle container shares the host network, so the ports it maps are on
# localhost.
integration-test: image
	docker run --rm $(GRADLE_ENV) \
		--group-add $(shell stat -c %g $(DOCKER_SOCKET)) \
		--network host \
		-v $(DOCKER_SOCKET):/var/run/docker.sock \
		-e TESTCONTAINERS_HOST_OVERRIDE=localhost \
		$(GRADLE_IMAGE) gradle --no-daemon integrationTest -PmockinjectorImage=$(IMAGE)

clean:
	docker run --rm $(GRADLE_ENV) $(GRADLE_IMAGE) gradle --no-daemon clean
