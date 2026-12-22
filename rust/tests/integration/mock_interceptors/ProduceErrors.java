/*
 * Copyright 2026 Confluent Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package mockinterceptors;

import static net.bytebuddy.matcher.ElementMatchers.named;

import io.confluent.kafka.mockinjector.api.Interceptors;
import io.confluent.kafka.mockinjector.api.MockInterceptor;
import io.confluent.kafka.mockinjector.api.RegistrationId;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;
import net.bytebuddy.agent.builder.AgentBuilder;
import net.bytebuddy.asm.Advice;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.network.Request;

/**
 * Answers the next {@code COUNT} Produce requests the brokers receive from the client
 * {@code CLIENT_ID} with {@code ERROR}, the mocked behaviour of librdkafka's
 * {@code rd_kafka_mock_push_request_errors}.
 *
 * <p>The test substitutes {@code CLIENT_ID}, {@code COUNT} and {@code ERROR} before uploading.
 * The brokers share the one instance of a registration, and so its count, as the brokers of
 * librdkafka's mock cluster share one queue of errors. Requests from every other client, such as those of the other
 * tests sharing a pooled cluster, are answered as usual.
 *
 * <p>The advice throws the error's exception, which {@code KafkaApis#handle} catches and
 * answers through {@code RequestHandlerHelper#handleError}: an error response for every
 * partition of the request, with the error's code.
 */
public class ProduceErrors implements MockInterceptor, Predicate<String> {
    /** The {@code client.id} whose requests fail; substituted by the test. */
    private static final String CLIENT_ID = "mocked-client";
    /** How many Produce requests fail; substituted by the test. */
    private static final int COUNT = 3;

    private final String clientId;
    private final AtomicInteger remaining;

    /** The instance the agent creates for an upload: {@code CLIENT_ID} and {@code COUNT}. */
    public ProduceErrors() {
        this(CLIENT_ID, COUNT);
    }

    /**
     * An instance for a caller that installs the compiled class itself.
     *
     * @param clientId the {@code client.id} whose Produce requests fail
     * @param count how many of them fail
     */
    public ProduceErrors(String clientId, int count) {
        this.clientId = clientId;
        this.remaining = new AtomicInteger(count);
    }

    @Override
    public AgentBuilder configure(AgentBuilder builder, String registrationId) {
        return builder.type(named("kafka.server.KafkaApis"))
                .transform(Interceptors.advice(registrationId)
                        .advice(named("handleProduceRequest"), Enter.class.getName()));
    }

    /**
     * Whether a Produce request from {@code requestClientId} fails: true for the first
     * {@code COUNT} requests from the mocked client, false for every other client.
     */
    @Override
    public boolean test(String requestClientId) {
        return clientId.equals(requestClientId) && remaining.getAndDecrement() > 0;
    }

    /**
     * Inlined into {@code KafkaApis#handleProduceRequest(Request, RequestLocal)}.
     *
     * <p>{@code Interceptors.get} is {@code null} once the registration is deleted: a request
     * already running the rewritten method may still get here, and must then be answered as
     * usual, whichever client sent it.
     */
    public static class Enter {
        @Advice.OnMethodEnter
        @SuppressWarnings("unchecked")
        static void enter(@RegistrationId String id, @Advice.Argument(0) Request request) {
            Predicate<String> fails = (Predicate<String>) Interceptors.get(id);
            if (fails != null && fails.test(request.context().clientId())) {
                throw Errors.KAFKA_STORAGE_ERROR.exception();
            }
        }
    }
}
