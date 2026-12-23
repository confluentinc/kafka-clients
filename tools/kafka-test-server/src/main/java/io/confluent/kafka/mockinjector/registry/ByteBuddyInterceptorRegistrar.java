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

import java.lang.instrument.Instrumentation;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import net.bytebuddy.agent.builder.AgentBuilder;
import net.bytebuddy.agent.builder.AgentBuilder.RedefinitionStrategy;
import net.bytebuddy.agent.builder.ResettableClassFileTransformer;
import net.bytebuddy.dynamic.ClassFileLocator;
import net.bytebuddy.utility.JavaModule;

/**
 * Installs registrations with ByteBuddy on the server's {@link Instrumentation}.
 *
 * <p>{@link #register} hands the interceptor a base builder (no class format changes,
 * retransformation, the decorate type strategy, the registration's class loader as a class file
 * fallback and an error-collecting listener), installs what it returns and keeps the
 * {@link ResettableClassFileTransformer}. {@link #unregister} resets that transformer with
 * retransformation, which restores the original bytecode.
 */
public final class ByteBuddyInterceptorRegistrar implements InterceptorRegistrar {

    private final Instrumentation instrumentation;

    /**
     * Creates the registrar.
     *
     * @param instrumentation the instrumentation of the JVM, from {@code premain}
     */
    public ByteBuddyInterceptorRegistrar(Instrumentation instrumentation) {
        this.instrumentation = instrumentation;
    }

    @Override
    public void register(Registration registration) throws RegistrationException {
        ErrorCollector errors = new ErrorCollector(registration.id());
        AgentBuilder base = new AgentBuilder.Default()
                .disableClassFormatChanges()
                .with(RedefinitionStrategy.RETRANSFORMATION)
                .with((RedefinitionStrategy.Listener) errors)
                .with(AgentBuilder.TypeStrategy.Default.DECORATE)
                .with(AgentBuilder.LocationStrategy.ForClassLoader.STRONG
                        .withFallbackTo(ClassFileLocator.ForClassLoader.of(registration.loader())))
                .with((AgentBuilder.Listener) errors);
        ResettableClassFileTransformer transformer;
        try {
            AgentBuilder configured = registration.interceptor().configure(base, registration.id());
            if (configured == null) {
                throw new RegistrationException(RegistrationException.Kind.INTERNAL,
                        registration.className() + ".configure returned null");
            }
            transformer = configured.installOn(instrumentation);
        } catch (RuntimeException | LinkageError e) {
            throw new RegistrationException(RegistrationException.Kind.INTERNAL,
                    "Installing " + registration.className() + " failed: " + e,
                    List.of(e.toString()), e);
        }
        List<String> failures = errors.drain();
        if (!failures.isEmpty()) {
            transformer.reset(instrumentation, RedefinitionStrategy.RETRANSFORMATION);
            throw new RegistrationException(RegistrationException.Kind.INTERNAL,
                    "Installing " + registration.className() + " failed", failures, null);
        }
        errors.installed();
        registration.transformer(transformer);
    }

    @Override
    public void unregister(Registration registration) throws RegistrationException {
        ResettableClassFileTransformer transformer = registration.transformer();
        if (transformer == null) {
            return;
        }
        ErrorCollector errors = new ErrorCollector(registration.id());
        try {
            transformer.reset(instrumentation, RedefinitionStrategy.RETRANSFORMATION,
                    RedefinitionStrategy.BatchAllocator.ForTotal.INSTANCE, errors);
        } catch (RuntimeException e) {
            throw new RegistrationException(RegistrationException.Kind.INTERNAL,
                    "Resetting " + registration.className() + " failed: " + e,
                    List.of(e.toString()), e);
        } finally {
            // reset removes the transformer before retransforming: it is gone either way.
            registration.transformer(null);
        }
        List<String> failures = errors.drain();
        if (!failures.isEmpty()) {
            throw new RegistrationException(RegistrationException.Kind.INTERNAL,
                    "Resetting " + registration.className() + " failed", failures, null);
        }
    }

    /**
     * Logs every transformation error to stderr and, until the installation completes, collects
     * it for the caller. Errors on classes loaded later can only be logged.
     */
    private static final class ErrorCollector extends AgentBuilder.Listener.Adapter
            implements RedefinitionStrategy.Listener {

        private final String registrationId;
        private final List<String> collected = new ArrayList<>();
        private boolean installed;

        ErrorCollector(String registrationId) {
            this.registrationId = registrationId;
        }

        @Override
        public synchronized void onError(String typeName, ClassLoader classLoader, JavaModule module,
                boolean loaded, Throwable throwable) {
            record("transforming " + typeName + " failed: " + throwable);
        }

        @Override
        public void onBatch(int index, List<Class<?>> batch, List<Class<?>> types) {
        }

        @Override
        public synchronized Iterable<? extends List<Class<?>>> onError(int index, List<Class<?>> batch,
                Throwable throwable, List<Class<?>> types) {
            record("retransforming " + batch + " failed: " + throwable);
            return List.of();
        }

        @Override
        public void onComplete(int amount, List<Class<?>> types,
                Map<List<Class<?>>, Throwable> failures) {
        }

        private void record(String message) {
            System.err.println("[mockinjector] registration " + registrationId + ": " + message);
            if (!installed) {
                collected.add(message);
            }
        }

        synchronized List<String> drain() {
            List<String> copy = List.copyOf(collected);
            collected.clear();
            return copy;
        }

        synchronized void installed() {
            installed = true;
        }
    }
}
