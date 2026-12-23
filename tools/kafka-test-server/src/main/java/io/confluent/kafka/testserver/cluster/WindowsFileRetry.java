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

package io.confluent.kafka.testserver.cluster;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static net.bytebuddy.matcher.ElementMatchers.namedOneOf;
import static net.bytebuddy.matcher.ElementMatchers.takesArguments;

import java.io.File;
import java.io.IOException;
import java.lang.instrument.Instrumentation;
import java.nio.file.FileSystemException;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.time.Duration;

import net.bytebuddy.agent.builder.AgentBuilder;
import net.bytebuddy.asm.Advice;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Lets Kafka replace and delete a file on Windows while another process reads it.
 *
 * <p>Kafka writes its state files (the quorum state, the checkpoints) beside the current one and
 * moves them over it, and it deletes the files of a deleted topic. Windows refuses both while
 * another process, such as a virus scanner, has the file open, and the broker or controller then
 * fails or takes its disk offline. Such a reader is gone within moments, so the move or the
 * deletion is tried again for a while. Each changed method can run again after it failed.
 */
public final class WindowsFileRetry {

    private static final Logger LOG = LoggerFactory.getLogger(WindowsFileRetry.class);
    private static final long RETRY_NANOS = Duration.ofSeconds(5).toNanos();
    private static final long PAUSE_MS = 20;

    private WindowsFileRetry() {
    }

    /**
     * Changes Kafka's file moves and deletions when running on Windows; does nothing elsewhere.
     *
     * @param instrumentation the JVM's instrumentation
     */
    public static void installIfNeeded(Instrumentation instrumentation) {
        if (System.getProperty("os.name").startsWith("Windows")) {
            install(instrumentation);
        }
    }

    static void install(Instrumentation instrumentation) {
        ClassLoader loader = WindowsFileRetry.class.getClassLoader();
        new AgentBuilder.Default()
                .disableClassFormatChanges()
                .with(AgentBuilder.RedefinitionStrategy.RETRANSFORMATION)
                // Finds the classes loaded meanwhile too.
                .with(AgentBuilder.RedefinitionStrategy.DiscoveryStrategy.Reiterating.INSTANCE)
                .with(AgentBuilder.TypeStrategy.Default.DECORATE)
                .with(AgentBuilder.Listener.StreamWriting.toSystemError().withErrorsOnly())
                .type(named("org.apache.kafka.common.utils.Utils"))
                .transform(new AgentBuilder.Transformer.ForAdvice()
                        .include(loader)
                        .advice(named("atomicMoveWithFallback")
                                        .and(takesArguments(Path.class, Path.class, boolean.class))
                                        .or(named("delete").and(takesArguments(File.class))),
                                Retry.class.getName()))
                .type(namedOneOf(
                        "org.apache.kafka.common.record.internal.FileRecords",
                        "org.apache.kafka.storage.internals.log.AbstractIndex",
                        "org.apache.kafka.storage.internals.log.LazyIndex$IndexFile",
                        "org.apache.kafka.storage.internals.log.TransactionIndex",
                        "org.apache.kafka.storage.internals.log.SnapshotFile"))
                .transform(new AgentBuilder.Transformer.ForAdvice()
                        .include(loader)
                        .advice(named("deleteIfExists").and(takesArguments(0)), Retry.class.getName()))
                .installOn(instrumentation);
    }

    /** The attempts of one call. Public because the advice, which uses it, is inlined into Kafka's classes. */
    public static final class Attempts {

        private final long startNanos = System.nanoTime();
        private Throwable firstFailure;

        /**
         * Whether to run the method again, after a short pause. Logs how a repeated call ended.
         *
         * @param method the method called
         * @param failure the failure of the last attempt, or null when it succeeded
         * @return true to run it again
         */
        public boolean retry(String method, Throwable failure) {
            long elapsedNanos = System.nanoTime() - startNanos;
            if (failure instanceof FileSystemException && !(failure instanceof NoSuchFileException)
                    && elapsedNanos <= RETRY_NANOS) {
                if (firstFailure == null) {
                    firstFailure = failure;
                }
                try {
                    Thread.sleep(PAUSE_MS);
                    return true;
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            if (firstFailure != null) {
                LOG.warn("{} {} after {} ms of retries; it first failed with {}", method,
                        failure == null ? "succeeded" : "failed", Duration.ofNanos(elapsedNanos).toMillis(),
                        firstFailure.toString());
            }
            return false;
        }
    }

    /** The code added to each method. */
    static final class Retry {

        private Retry() {
        }

        @Advice.OnMethodEnter
        static Attempts enter() {
            return new Attempts();
        }

        @Advice.OnMethodExit(onThrowable = IOException.class, repeatOn = Advice.OnNonDefaultValue.class)
        static boolean exit(@Advice.Enter Attempts attempts, @Advice.Origin("#t.#m") String method,
                @Advice.Thrown Throwable failure) {
            return attempts.retry(method, failure);
        }
    }
}
