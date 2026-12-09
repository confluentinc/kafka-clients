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

package io.confluent.kafka.mockinjector.registry;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.instrument.Instrumentation;
import java.lang.ref.WeakReference;
import java.util.List;

import io.confluent.kafka.mockinjector.Sources;
import io.confluent.kafka.mockinjector.Target;
import io.confluent.kafka.mockinjector.api.Interceptors;
import io.confluent.kafka.mockinjector.compiler.InMemoryJavaCompiler;
import net.bytebuddy.agent.ByteBuddyAgent;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class RegistrationStoreTest {

    private static final String TARGET = Target.class.getName();

    private static Instrumentation instrumentation;

    private RegistrationStore store;

    @BeforeAll
    static void installAgent() {
        instrumentation = ByteBuddyAgent.install();
    }

    @BeforeEach
    void createStore() {
        store = new RegistrationStore(InMemoryJavaCompiler.forCurrentJvm(),
                new ByteBuddyInterceptorRegistrar(instrumentation), ClassLoader.getSystemClassLoader());
        assertEquals(1, Target.value());
    }

    @AfterEach
    void deleteAll() throws RegistrationException {
        for (RegistrationStore.Info info : store.list()) {
            store.delete(info.id());
        }
        assertEquals(1, Target.value());
    }

    private String uploadReturning(int value) throws RegistrationException {
        return store.upload(Sources.returning("uploaded", "Returns" + value, TARGET, value), null).id();
    }

    @Test
    void uploadInstallsTheInterceptor() throws RegistrationException {
        String id = uploadReturning(2);
        assertEquals(2, Target.value());
        assertEquals(List.of(new RegistrationStore.Info(id, "uploaded.Returns2", Registration.State.REGISTERED)),
                store.list());
        assertNotNull(Interceptors.get(id));
    }

    @Test
    void unregisterRegisterAndDelete() throws RegistrationException {
        String id = uploadReturning(2);
        assertEquals(2, Target.value());

        store.unregister(id);
        assertEquals(1, Target.value());
        assertEquals(Registration.State.UNREGISTERED, store.list().get(0).state());
        assertNotNull(Interceptors.get(id));

        store.register(id);
        assertEquals(2, Target.value());
        assertEquals(Registration.State.REGISTERED, store.list().get(0).state());

        store.unregister(id);
        store.delete(id);
        assertEquals(1, Target.value());
        assertEquals(List.of(), store.list());
        assertNull(Interceptors.get(id));
        assertKind(RegistrationException.Kind.NOT_FOUND, "Unknown registration id " + id,
                () -> store.register(id));
    }

    @Test
    void deleteResetsARegisteredRegistration() throws RegistrationException {
        String id = uploadReturning(2);
        assertEquals(2, Target.value());
        store.delete(id);
        assertEquals(1, Target.value());
        assertEquals(List.of(), store.list());
    }

    @Test
    void unknownIdsAreNotFound() {
        assertKind(RegistrationException.Kind.NOT_FOUND, "Unknown registration id nope", () -> store.register("nope"));
        assertKind(RegistrationException.Kind.NOT_FOUND, "Unknown registration id nope", () -> store.unregister("nope"));
        assertKind(RegistrationException.Kind.NOT_FOUND, "Unknown registration id nope", () -> store.delete("nope"));
    }

    @Test
    void lifecycleViolationsAreFailedPreconditions() throws RegistrationException {
        String id = uploadReturning(2);
        assertKind(RegistrationException.Kind.FAILED_PRECONDITION,
                "Registration " + id + " is already registered", () -> store.register(id));
        store.unregister(id);
        assertKind(RegistrationException.Kind.FAILED_PRECONDITION,
                "Registration " + id + " is not registered", () -> store.unregister(id));
        assertEquals(1, Target.value());
    }

    @Test
    void aCompileErrorIsAnInvalidArgumentWithTheDiagnostic() {
        RegistrationException e = assertKind(RegistrationException.Kind.INVALID_ARGUMENT,
                "Compilation of Broken failed",
                () -> store.upload("public class Broken { int x = \"s\"; }", null));
        assertEquals(1, e.diagnostics().size());
        assertTrue(e.diagnostics().get(0).startsWith(
                "error: 1:31: incompatible types: java.lang.String cannot be converted to int"), e.diagnostics().get(0));
        assertEquals(List.of(), store.list());
    }

    @Test
    void aClassThatIsNotAMockInterceptorIsRejected() {
        assertKind(RegistrationException.Kind.INVALID_ARGUMENT,
                "p.Plain does not implement io.confluent.kafka.mockinjector.api.MockInterceptor",
                () -> store.upload("package p; public class Plain {}", null));
        assertEquals(List.of(), store.list());
    }

    @Test
    void aClassWithoutANoArgumentConstructorIsRejected() {
        assertKind(RegistrationException.Kind.INVALID_ARGUMENT, "p.NoCtor has no no-argument constructor",
                () -> store.upload("""
                        package p;
                        public class NoCtor implements io.confluent.kafka.mockinjector.api.MockInterceptor {
                            public NoCtor(int x) {}
                            public net.bytebuddy.agent.builder.AgentBuilder configure(
                                    net.bytebuddy.agent.builder.AgentBuilder b, String id) {
                                return b;
                            }
                        }
                        """, null));
    }

    @Test
    void aFailingInstallIsInternalAndLeavesNothingBehind() {
        RegistrationException e = assertKind(RegistrationException.Kind.INTERNAL,
                "Installing p.Throws failed: java.lang.IllegalStateException: boom",
                () -> store.upload("""
                        package p;
                        public class Throws implements io.confluent.kafka.mockinjector.api.MockInterceptor {
                            public net.bytebuddy.agent.builder.AgentBuilder configure(
                                    net.bytebuddy.agent.builder.AgentBuilder b, String id) {
                                throw new IllegalStateException("boom");
                            }
                        }
                        """, null));
        assertEquals(List.of("java.lang.IllegalStateException: boom"), e.diagnostics());
        assertEquals(List.of(), store.list());
    }

    @Test
    void aTransformationErrorIsInternalAndIsRolledBack() {
        // The advice class name does not exist, so transforming Target fails.
        RegistrationException e = assertKind(RegistrationException.Kind.INTERNAL, "Installing p.BadAdvice failed",
                () -> store.upload("""
                        package p;
                        import static net.bytebuddy.matcher.ElementMatchers.named;
                        import io.confluent.kafka.mockinjector.api.Interceptors;
                        import io.confluent.kafka.mockinjector.api.MockInterceptor;
                        import net.bytebuddy.agent.builder.AgentBuilder;
                        public class BadAdvice implements MockInterceptor {
                            public AgentBuilder configure(AgentBuilder b, String id) {
                                return b.type(named("%s"))
                                        .transform(Interceptors.advice(id).advice(named("value"), "p.Missing"));
                            }
                        }
                        """.formatted(TARGET), null));
        assertEquals(1, e.diagnostics().size(), e.diagnostics().toString());
        assertTrue(e.diagnostics().get(0).startsWith("transforming " + TARGET + " failed: "),
                e.diagnostics().get(0));
        assertEquals(List.of(), store.list());
        assertEquals(1, Target.value());
    }

    @Test
    void registrationIdIsBoundInsideInlinedAdvice() throws RegistrationException {
        String id = store.upload("""
                package p;
                import static net.bytebuddy.matcher.ElementMatchers.named;
                import java.util.function.IntSupplier;
                import io.confluent.kafka.mockinjector.api.Interceptors;
                import io.confluent.kafka.mockinjector.api.MockInterceptor;
                import io.confluent.kafka.mockinjector.api.RegistrationId;
                import net.bytebuddy.agent.builder.AgentBuilder;
                import net.bytebuddy.asm.Advice;
                public class Stateful implements MockInterceptor, IntSupplier {
                    public AgentBuilder configure(AgentBuilder b, String id) {
                        return b.type(named("%s"))
                                .transform(Interceptors.advice(id).advice(named("value"), Exit.class.getName()));
                    }
                    public int getAsInt() {
                        return 42;
                    }
                    public static class Exit {
                        @Advice.OnMethodExit
                        static void exit(@RegistrationId String id, @Advice.Return(readOnly = false) int value) {
                            value = ((IntSupplier) Interceptors.get(id)).getAsInt();
                        }
                    }
                }
                """.formatted(TARGET), null).id();
        assertEquals(42, Target.value());
        assertTrue(Interceptors.get(id) instanceof java.util.function.IntSupplier);
    }

    @Test
    void deleteLetsTheRegistrationClassLoaderBeCollected() throws Exception {
        WeakReference<ClassLoader> loader = uploadAndDelete();
        long deadline = System.nanoTime() + 30_000_000_000L;
        while (loader.get() != null && System.nanoTime() < deadline) {
            System.gc();
            Thread.sleep(50);
        }
        assertNull(loader.get(), "the registration class loader is still reachable");
    }

    // Keeps every strong reference to the upload inside this frame.
    private WeakReference<ClassLoader> uploadAndDelete() throws RegistrationException {
        String id = uploadReturning(3);
        assertEquals(3, Target.value());
        WeakReference<ClassLoader> loader = new WeakReference<>(Interceptors.get(id).getClass().getClassLoader());
        store.delete(id);
        assertEquals(1, Target.value());
        return loader;
    }

    private static RegistrationException assertKind(RegistrationException.Kind kind, String message,
            org.junit.jupiter.api.function.Executable call) {
        RegistrationException e = assertThrows(RegistrationException.class, call);
        assertEquals(kind, e.kind());
        assertEquals(message, e.getMessage());
        return e;
    }
}
