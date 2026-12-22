// Copyright 2026 Confluent Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package io.confluent.kafka.testserver.grpc;

import java.io.IOException;
import java.time.Duration;
import java.util.Map;
import java.util.stream.Collectors;

import com.google.protobuf.ByteString;
import io.confluent.kafka.testserver.proto.KafkaToolServiceGrpc;
import io.confluent.kafka.testserver.proto.RunToolRequest;
import io.confluent.kafka.testserver.proto.StartToolResponse;
import io.confluent.kafka.testserver.proto.StopToolRequest;
import io.confluent.kafka.testserver.proto.ToolResult;
import io.confluent.kafka.testserver.tool.ToolRunner;
import io.grpc.Status;
import io.grpc.StatusException;
import io.grpc.stub.StreamObserver;

/** The {@code KafkaToolService} implementation, over a {@link ToolRunner}. */
public final class ToolService extends KafkaToolServiceGrpc.KafkaToolServiceImplBase {

    private final ToolRunner tools;

    /**
     * Creates the service.
     *
     * @param tools the runner
     */
    public ToolService(ToolRunner tools) {
        this.tools = tools;
    }

    @Override
    public void runTool(RunToolRequest request, StreamObserver<ToolResult> response) {
        answer(response, () -> toProto(tools.run(command(request), Duration.ofMillis(request.getTimeoutMs()))));
    }

    @Override
    public void startTool(RunToolRequest request, StreamObserver<StartToolResponse> response) {
        answer(response, () -> StartToolResponse.newBuilder().setId(tools.start(command(request))).build());
    }

    @Override
    public void stopTool(StopToolRequest request, StreamObserver<ToolResult> response) {
        answer(response, () -> {
            ToolRunner.Result result = tools.stop(request.getId());
            if (result == null) {
                throw Status.NOT_FOUND.withDescription("No tool " + request.getId()).asException();
            }
            return toProto(result);
        });
    }

    private static ToolRunner.Command command(RunToolRequest request) {
        return new ToolRunner.Command(request.getMainClass(), request.getArgsList(),
                request.getStdin().toByteArray(),
                request.getFilesMap().entrySet().stream()
                        .collect(Collectors.toMap(Map.Entry::getKey, file -> file.getValue().toByteArray())));
    }

    private static ToolResult toProto(ToolRunner.Result result) {
        return ToolResult.newBuilder()
                .setExitCode(result.exitCode())
                .setStdout(ByteString.copyFrom(result.stdout()))
                .setStderr(ByteString.copyFrom(result.stderr()))
                .build();
    }

    private interface Operation<T> {
        T run() throws IOException, InterruptedException, StatusException, ToolRunner.ToolTimeoutException;
    }

    private static <T> void answer(StreamObserver<T> response, Operation<T> operation) {
        T value;
        try {
            value = operation.run();
        } catch (StatusException e) {
            response.onError(e);
            return;
        } catch (IllegalArgumentException e) {
            fail(response, Status.INVALID_ARGUMENT, e);
            return;
        } catch (ToolRunner.ToolTimeoutException e) {
            fail(response, Status.DEADLINE_EXCEEDED, e);
            return;
        } catch (IOException e) {
            fail(response, Status.INTERNAL, e);
            return;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            fail(response, Status.INTERNAL, e);
            return;
        }
        response.onNext(value);
        response.onCompleted();
    }

    private static void fail(StreamObserver<?> response, Status status, Exception e) {
        response.onError(status.withDescription(e.getMessage()).withCause(e).asRuntimeException());
    }
}
