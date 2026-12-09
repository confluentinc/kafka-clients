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

import java.util.List;

/**
 * A registration operation failed. {@link #kind()} says why; the gRPC service maps it to a
 * status code.
 */
public final class RegistrationException extends Exception {

    private static final long serialVersionUID = 1L;

    /** Why an operation failed. */
    public enum Kind {
        /** The registration id is unknown or deleted. */
        NOT_FOUND,
        /** The registration is not in the state the operation needs. */
        FAILED_PRECONDITION,
        /** The upload does not compile, or does not define a usable interceptor. */
        INVALID_ARGUMENT,
        /** Installing or resetting the interceptor failed. */
        INTERNAL
    }

    private final Kind kind;
    private final List<String> diagnostics;

    /**
     * Creates the error.
     *
     * @param kind why the operation failed
     * @param message a summary
     * @param diagnostics details, for example compiler output, possibly empty
     * @param cause the underlying error, or {@code null}
     */
    public RegistrationException(Kind kind, String message, List<String> diagnostics, Throwable cause) {
        super(message, cause);
        this.kind = kind;
        this.diagnostics = List.copyOf(diagnostics);
    }

    /**
     * Creates an error without details.
     *
     * @param kind why the operation failed
     * @param message a summary
     */
    public RegistrationException(Kind kind, String message) {
        this(kind, message, List.of(), null);
    }

    /**
     * Returns why the operation failed.
     *
     * @return the kind
     */
    public Kind kind() {
        return kind;
    }

    /**
     * Returns the details of the failure.
     *
     * @return the details, one per entry
     */
    public List<String> diagnostics() {
        return diagnostics;
    }
}
