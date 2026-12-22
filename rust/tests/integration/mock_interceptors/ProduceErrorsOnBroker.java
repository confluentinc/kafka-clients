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
import java.util.function.BiPredicate;
import net.bytebuddy.agent.builder.AgentBuilder;
import net.bytebuddy.asm.Advice;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.network.Request;

/**
 * As {@code ProduceErrors}, on one broker only: answers the next {@code COUNT} Produce requests
 * the broker {@code BROKER_ID} receives from the client {@code CLIENT_ID} with
 * {@code KAFKA_STORAGE_ERROR}.
 *
 * <p>A registration acts on every broker of the test server, so an interceptor that must act on
 * one of them finds out by itself which broker it runs in. The test substitutes the constants
 * before uploading.
 */
public class ProduceErrorsOnBroker implements MockInterceptor, BiPredicate<Integer, String> {
    /** The node id of the broker whose requests fail; substituted by the test. */
    private static final int BROKER_ID = 0;
    /** The {@code client.id} whose requests fail; substituted by the test. */
    private static final String CLIENT_ID = "mocked-client";
    /** How many Produce requests fail; substituted by the test. */
    private static final int COUNT = 3;

    private final AtomicInteger remaining = new AtomicInteger(COUNT);

    @Override
    public AgentBuilder configure(AgentBuilder builder, String registrationId) {
        return builder.type(named("kafka.server.KafkaApis"))
                .transform(Interceptors.advice(registrationId)
                        .advice(named("handleProduceRequest"), Enter.class.getName()));
    }

    /**
     * Whether a Produce request to {@code brokerId} from {@code clientId} fails: true for the
     * first {@code COUNT} requests from the mocked client to the mocked broker.
     */
    @Override
    public boolean test(Integer brokerId, String clientId) {
        return brokerId == BROKER_ID && CLIENT_ID.equals(clientId) && remaining.getAndDecrement() > 0;
    }

    /** Inlined into {@code KafkaApis#handleProduceRequest(Request, RequestLocal)}. */
    public static class Enter {
        @Advice.OnMethodEnter
        @SuppressWarnings("unchecked")
        static void enter(
                @RegistrationId String id,
                @Advice.This kafka.server.KafkaApis apis,
                @Advice.Argument(0) Request request) {
            // Null once the registration is deleted, see ProduceErrors.
            BiPredicate<Integer, String> fails = (BiPredicate<Integer, String>) Interceptors.get(id);
            if (fails != null && fails.test(apis.brokerId(), request.context().clientId())) {
                throw Errors.KAFKA_STORAGE_ERROR.exception();
            }
        }
    }
}
