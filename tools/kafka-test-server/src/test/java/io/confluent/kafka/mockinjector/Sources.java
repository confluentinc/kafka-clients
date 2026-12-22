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

package io.confluent.kafka.mockinjector;

/** Interceptor sources shared by the unit tests. */
public final class Sources {

    private Sources() {
    }

    /**
     * An interceptor that makes {@code target.value()} return {@code value}.
     *
     * @param pkg the package of the interceptor, or {@code null} for the default package
     * @param simpleName the interceptor class name
     * @param target the binary name of the class to transform
     * @param value the value to return
     * @return the source
     */
    public static String returning(String pkg, String simpleName, String target, int value) {
        return (pkg == null ? "" : "package " + pkg + ";\n\n")
                + """
                import static net.bytebuddy.matcher.ElementMatchers.named;

                import io.confluent.kafka.mockinjector.api.Interceptors;
                import io.confluent.kafka.mockinjector.api.MockInterceptor;
                import net.bytebuddy.agent.builder.AgentBuilder;
                import net.bytebuddy.asm.Advice;

                public class %1$s implements MockInterceptor {
                    @Override
                    public AgentBuilder configure(AgentBuilder builder, String id) {
                        return builder.type(named("%2$s"))
                                .transform(Interceptors.advice(id)
                                        .advice(named("value"), Exit.class.getName()));
                    }

                    public static class Exit {
                        @Advice.OnMethodExit
                        static void exit(@Advice.Return(readOnly = false) int value) {
                            value = %3$d;
                        }
                    }
                }
                """.formatted(simpleName, target, value);
    }
}
