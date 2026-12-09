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
import java.util.function.BooleanSupplier;
import net.bytebuddy.agent.builder.AgentBuilder;
import net.bytebuddy.asm.Advice;
import org.apache.kafka.common.protocol.Errors;

/**
 * Answers the next {@code COUNT} Produce requests a broker receives with {@code ERROR}, the
 * mocked behaviour of librdkafka's {@code rd_kafka_mock_push_request_errors}.
 *
 * <p>The test substitutes {@code COUNT} and {@code ERROR} before uploading. Each broker runs
 * its own instance, so each broker fails its own next {@code COUNT} Produce requests.
 *
 * <p>The advice throws the error's exception, which {@code KafkaApis#handle} catches and
 * answers through {@code RequestHandlerHelper#handleError}: an error response for every
 * partition of the request, with the error's code.
 */
public class ProduceErrors implements MockInterceptor, BooleanSupplier {
    /** How many Produce requests fail; substituted by the test. */
    private static final int COUNT = 3;

    private final AtomicInteger remaining = new AtomicInteger(COUNT);

    @Override
    public AgentBuilder configure(AgentBuilder builder, String registrationId) {
        return builder.type(named("kafka.server.KafkaApis"))
                .transform(Interceptors.advice(registrationId)
                        .advice(named("handleProduceRequest"), Enter.class.getName()));
    }

    /** Whether the current Produce request fails: true for the first {@code COUNT} calls. */
    @Override
    public boolean getAsBoolean() {
        return remaining.getAndDecrement() > 0;
    }

    /** Inlined into {@code KafkaApis#handleProduceRequest(Request, RequestLocal)}. */
    public static class Enter {
        @Advice.OnMethodEnter
        static void enter(@RegistrationId String id) {
            if (((BooleanSupplier) Interceptors.get(id)).getAsBoolean()) {
                throw Errors.KAFKA_STORAGE_ERROR.exception();
            }
        }
    }
}
