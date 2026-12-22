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

import io.confluent.kafka.mockinjector.api.MockInterceptor;
import io.confluent.kafka.mockinjector.compiler.RegistrationClassLoader;
import net.bytebuddy.agent.builder.ResettableClassFileTransformer;

/**
 * One uploaded interceptor: its class loader, its instance and, while registered, the
 * transformer that installed it. Guarded by the {@link RegistrationStore} lock.
 */
public final class Registration {

    /** The lifecycle state of a registration that has not been deleted. */
    public enum State {
        /** The transformer is installed. */
        REGISTERED,
        /** The original bytecode is in place. */
        UNREGISTERED
    }

    private final String id;
    private final String className;
    private RegistrationClassLoader loader;
    private MockInterceptor interceptor;
    private ResettableClassFileTransformer transformer;
    private State state = State.UNREGISTERED;

    Registration(String id, String className, RegistrationClassLoader loader, MockInterceptor interceptor) {
        this.id = id;
        this.className = className;
        this.loader = loader;
        this.interceptor = interceptor;
    }

    /**
     * Returns the registration id.
     *
     * @return the id, a UUID string
     */
    public String id() {
        return id;
    }

    /**
     * Returns the binary name of the uploaded class.
     *
     * @return the class name
     */
    public String className() {
        return className;
    }

    /**
     * Returns the class loader of the uploaded classes.
     *
     * @return the loader, or {@code null} once deleted
     */
    public RegistrationClassLoader loader() {
        return loader;
    }

    /**
     * Returns the interceptor instance.
     *
     * @return the instance, or {@code null} once deleted
     */
    public MockInterceptor interceptor() {
        return interceptor;
    }

    /**
     * Returns the installed transformer.
     *
     * @return the transformer, or {@code null} when not registered
     */
    public ResettableClassFileTransformer transformer() {
        return transformer;
    }

    /**
     * Sets the installed transformer; called by the registrar.
     *
     * @param transformer the transformer, or {@code null} after a reset
     */
    public void transformer(ResettableClassFileTransformer transformer) {
        this.transformer = transformer;
    }

    /**
     * Returns the lifecycle state.
     *
     * @return the state
     */
    public State state() {
        return state;
    }

    void state(State state) {
        this.state = state;
    }

    // Drops every strong reference to the uploaded classes, so they can be unloaded.
    void release() {
        transformer = null;
        interceptor = null;
        loader = null;
    }
}
