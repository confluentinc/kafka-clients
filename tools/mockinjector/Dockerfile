# syntax=docker/dockerfile:1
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

# Apache Kafka broker with the MockInjector javaagent preinstalled: a gRPC
# server inside the broker JVM that compiles uploaded interceptors and installs
# them with ByteBuddy. For local tests only: the endpoint runs arbitrary code in
# the broker. See tools/mockinjector/README.md.
#
# Build from the repository root (tools/mockinjector/Makefile `image`):
#   docker build -f tools/mockinjector/Dockerfile \
#       --build-arg KAFKA_VERSION=4.4.0 -t confluent-kafka-rust/kafka-mockinjector:4.4.0-dev .

ARG KAFKA_VERSION=4.4.0

# Builds and unit-tests the shaded agent jar.
FROM gradle:9-jdk25 AS build
WORKDIR /src
COPY tools/mockinjector/ .
RUN --mount=type=cache,target=/home/gradle/.gradle \
    gradle --no-daemon --gradle-user-home /home/gradle/.gradle shadowJar test

# The apache/kafka image ships a JRE; the agent compiles uploads with javax.tools.
FROM eclipse-temurin:25-jdk-alpine AS jdk

FROM apache/kafka:${KAFKA_VERSION}
USER root
# ByteBuddy is not relocated in the agent jar (uploads import it), so the broker
# must not bring its own copy.
RUN if ls /opt/kafka/libs | grep -i byte-buddy; then \
        echo "/opt/kafka/libs contains ByteBuddy, which conflicts with the agent's" >&2; exit 1; \
    fi
COPY --from=jdk /opt/java/openjdk /opt/mockinjector/jdk
COPY --from=build /src/build/libs/mockinjector-agent-all.jar /opt/mockinjector/mockinjector-agent.jar
USER appuser
# kafka-run-class.sh runs $JAVA_HOME/bin/java. JAVA_TOOL_OPTIONS rather than
# KAFKA_OPTS, which test harnesses set for JAAS and would overwrite.
ENV JAVA_HOME=/opt/mockinjector/jdk \
    JAVA_TOOL_OPTIONS="-javaagent:/opt/mockinjector/mockinjector-agent.jar=port=50051"
EXPOSE 50051
