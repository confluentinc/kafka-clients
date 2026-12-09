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

/**
 * Installs and removes the bytecode changes of a registration.
 */
public interface InterceptorRegistrar {

    /**
     * Installs the registration's interceptor and stores the transformer in it.
     *
     * @param registration a registration that is not installed
     * @throws RegistrationException with kind {@code INTERNAL} if installing failed; nothing
     *     stays installed then
     */
    void register(Registration registration) throws RegistrationException;

    /**
     * Restores the original bytecode of every class the registration changed and drops its
     * transformer.
     *
     * @param registration an installed registration
     * @throws RegistrationException with kind {@code INTERNAL} if restoring failed
     */
    void unregister(Registration registration) throws RegistrationException;
}
