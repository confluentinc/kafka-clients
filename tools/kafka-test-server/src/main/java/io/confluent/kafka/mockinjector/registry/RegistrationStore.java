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

import java.lang.reflect.InvocationTargetException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import io.confluent.kafka.mockinjector.api.Interceptors;
import io.confluent.kafka.mockinjector.api.MockInterceptor;
import io.confluent.kafka.mockinjector.compiler.CompilationException;
import io.confluent.kafka.mockinjector.compiler.InMemoryJavaCompiler;
import io.confluent.kafka.mockinjector.compiler.RegistrationClassLoader;

/**
 * The registrations, by id, and their lifecycle: upload, register, unregister, delete.
 *
 * <p>Every operation is {@code synchronized} on the store. A deleted registration is removed
 * and its class loader, instance and transformer are dropped, so the JVM can unload its classes
 * at a later GC.
 */
public final class RegistrationStore {

    private final InMemoryJavaCompiler compiler;
    private final InterceptorRegistrar registrar;
    private final ClassLoader parent;
    private final Map<String, Registration> registrations = new LinkedHashMap<>();

    /**
     * Creates the store.
     *
     * @param compiler compiles uploaded sources
     * @param registrar installs and resets registrations
     * @param parent the parent of every registration class loader, normally the system loader
     */
    public RegistrationStore(InMemoryJavaCompiler compiler, InterceptorRegistrar registrar, ClassLoader parent) {
        this.compiler = compiler;
        this.registrar = registrar;
        this.parent = parent;
    }

    /**
     * The result of an upload.
     *
     * @param id the new registration id
     * @param warnings compiler warnings
     */
    public record UploadResult(String id, List<String> warnings) {
    }

    /**
     * A snapshot of one registration.
     *
     * @param id the registration id
     * @param className the binary name of the uploaded class
     * @param state the lifecycle state
     */
    public record Info(String id, String className, Registration.State state) {
    }

    /**
     * Compiles, loads, instantiates and registers an interceptor.
     *
     * @param source the source of one compilation unit
     * @param className the binary name of the class to instantiate, or {@code null} to derive it
     * @return the new registration id and the compiler warnings
     * @throws RegistrationException {@code INVALID_ARGUMENT} on a compile error or when the class
     *     is not an instantiable {@link MockInterceptor}; {@code INTERNAL} when installing fails
     */
    public synchronized UploadResult upload(String source, String className) throws RegistrationException {
        InMemoryJavaCompiler.Result compiled;
        try {
            compiled = compiler.compile(source, className);
        } catch (CompilationException e) {
            throw new RegistrationException(RegistrationException.Kind.INVALID_ARGUMENT,
                    e.getMessage(), e.diagnostics(), e);
        } catch (IllegalStateException e) {
            throw new RegistrationException(RegistrationException.Kind.INTERNAL,
                    e.getMessage(), List.of(), e);
        }
        String id = UUID.randomUUID().toString();
        RegistrationClassLoader loader =
                new RegistrationClassLoader("mockinjector-" + id, compiled.classes(), parent);
        MockInterceptor interceptor = instantiate(loader, compiled.className());
        Registration registration = new Registration(id, compiled.className(), loader, interceptor);
        Interceptors.bind(id, interceptor);
        try {
            registrar.register(registration);
        } catch (RegistrationException e) {
            Interceptors.unbind(id);
            registration.release();
            throw e;
        }
        registration.state(Registration.State.REGISTERED);
        registrations.put(id, registration);
        return new UploadResult(id, compiled.warnings());
    }

    private static MockInterceptor instantiate(ClassLoader loader, String className)
            throws RegistrationException {
        Class<?> type;
        try {
            type = Class.forName(className, true, loader);
        } catch (ClassNotFoundException | LinkageError e) {
            throw invalid("Cannot load " + className + ": " + e, e);
        }
        if (!MockInterceptor.class.isAssignableFrom(type)) {
            throw invalid(className + " does not implement " + MockInterceptor.class.getName(), null);
        }
        try {
            return (MockInterceptor) type.getDeclaredConstructor().newInstance();
        } catch (NoSuchMethodException e) {
            throw invalid(className + " has no no-argument constructor", e);
        } catch (InvocationTargetException e) {
            throw invalid("The constructor of " + className + " failed: " + e.getCause(), e.getCause());
        } catch (ReflectiveOperationException | RuntimeException | LinkageError e) {
            throw invalid("Cannot instantiate " + className + ": " + e, e);
        }
    }

    private static RegistrationException invalid(String message, Throwable cause) {
        return new RegistrationException(RegistrationException.Kind.INVALID_ARGUMENT, message,
                List.of(), cause);
    }

    /**
     * Installs an unregistered registration again.
     *
     * @param id the registration id
     * @throws RegistrationException {@code NOT_FOUND}, {@code FAILED_PRECONDITION} if already
     *     registered, {@code INTERNAL} if installing fails
     */
    public synchronized void register(String id) throws RegistrationException {
        Registration registration = find(id);
        if (registration.state() == Registration.State.REGISTERED) {
            throw new RegistrationException(RegistrationException.Kind.FAILED_PRECONDITION,
                    "Registration " + id + " is already registered");
        }
        registrar.register(registration);
        registration.state(Registration.State.REGISTERED);
    }

    /**
     * Restores the original bytecode changed by a registration.
     *
     * @param id the registration id
     * @throws RegistrationException {@code NOT_FOUND}, {@code FAILED_PRECONDITION} if not
     *     registered, {@code INTERNAL} if resetting fails
     */
    public synchronized void unregister(String id) throws RegistrationException {
        Registration registration = find(id);
        if (registration.state() != Registration.State.REGISTERED) {
            throw new RegistrationException(RegistrationException.Kind.FAILED_PRECONDITION,
                    "Registration " + id + " is not registered");
        }
        // The transformer is gone even when the reset reports an error.
        registration.state(Registration.State.UNREGISTERED);
        registrar.unregister(registration);
    }

    /**
     * Unregisters a registration if needed and removes it, dropping its class loader, instance
     * and transformer. Its classes are unloaded at a later GC, not by this call.
     *
     * @param id the registration id
     * @throws RegistrationException {@code NOT_FOUND}, or {@code INTERNAL} if resetting fails;
     *     the registration is removed either way
     */
    public synchronized void delete(String id) throws RegistrationException {
        Registration registration = find(id);
        registrations.remove(id);
        Interceptors.unbind(id);
        try {
            if (registration.state() == Registration.State.REGISTERED) {
                registration.state(Registration.State.UNREGISTERED);
                registrar.unregister(registration);
            }
        } finally {
            registration.release();
        }
    }

    /**
     * Lists the registrations, in upload order.
     *
     * @return a snapshot of every registration not deleted
     */
    public synchronized List<Info> list() {
        List<Info> infos = new ArrayList<>(registrations.size());
        for (Registration r : registrations.values()) {
            infos.add(new Info(r.id(), r.className(), r.state()));
        }
        return infos;
    }

    private Registration find(String id) throws RegistrationException {
        Registration registration = registrations.get(id);
        if (registration == null) {
            throw new RegistrationException(RegistrationException.Kind.NOT_FOUND,
                    "Unknown registration id " + id);
        }
        return registration;
    }
}
