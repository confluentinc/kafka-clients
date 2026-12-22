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

package io.confluent.kafka.mockinjector.compiler;

import java.util.List;

/**
 * The source could not be compiled, or no class name could be derived from it.
 */
public final class CompilationException extends Exception {

    private static final long serialVersionUID = 1L;

    private final List<String> diagnostics;

    /**
     * Creates the error.
     *
     * @param message a summary
     * @param diagnostics the compiler diagnostics, possibly empty
     */
    public CompilationException(String message, List<String> diagnostics) {
        super(message);
        this.diagnostics = List.copyOf(diagnostics);
    }

    /**
     * Returns the compiler diagnostics.
     *
     * @return the diagnostics, one per entry
     */
    public List<String> diagnostics() {
        return diagnostics;
    }
}
