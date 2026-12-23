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
import static net.bytebuddy.matcher.ElementMatchers.takesArguments;

import java.io.IOException;
import java.lang.instrument.Instrumentation;
import java.nio.file.FileSystemException;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.time.Duration;

import net.bytebuddy.agent.builder.AgentBuilder;
import net.bytebuddy.asm.Advice;

/**
 * Lets Kafka replace a file on Windows while another process reads it.
 *
 * <p>Kafka writes its state files (the quorum state, the checkpoints) beside the current one and
 * moves them over it. Windows refuses the move while another process, such as a virus scanner, has
 * the current file open, and the broker or controller then fails or takes its disk offline. Such a
 * reader is gone within moments, so the move is tried again for a while.
 *
 * <p>The method is public because the advice, which calls it, is inlined into Kafka's class.
 */
public final class WindowsFileMove {

    private static final long RETRY_NANOS = Duration.ofSeconds(5).toNanos();
    private static final long PAUSE_MS = 20;

    private WindowsFileMove() {
    }

    /**
     * Changes {@code Utils.atomicMoveWithFallback} when running on Windows; does nothing elsewhere.
     *
     * @param instrumentation the JVM's instrumentation
     */
    public static void installIfNeeded(Instrumentation instrumentation) {
        if (System.getProperty("os.name").startsWith("Windows")) {
            install(instrumentation);
        }
    }

    static void install(Instrumentation instrumentation) {
        new AgentBuilder.Default()
                .disableClassFormatChanges()
                .with(AgentBuilder.RedefinitionStrategy.RETRANSFORMATION)
                .with(AgentBuilder.TypeStrategy.Default.DECORATE)
                .with(AgentBuilder.Listener.StreamWriting.toSystemError().withErrorsOnly())
                .type(named("org.apache.kafka.common.utils.Utils"))
                .transform(new AgentBuilder.Transformer.ForAdvice()
                        .include(WindowsFileMove.class.getClassLoader())
                        .advice(named("atomicMoveWithFallback")
                                        .and(takesArguments(Path.class, Path.class, boolean.class)),
                                Move.class.getName()))
                .installOn(instrumentation);
    }

    /**
     * Whether to try a move again, after a short pause.
     *
     * @param failure the failure of the move, or null when it succeeded
     * @param startNanos when the move was first tried
     * @return true to try again
     */
    public static boolean retry(Throwable failure, long startNanos) {
        if (!(failure instanceof FileSystemException) || failure instanceof NoSuchFileException
                || System.nanoTime() - startNanos > RETRY_NANOS) {
            return false;
        }
        try {
            Thread.sleep(PAUSE_MS);
            return true;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    /** The code added to {@code Utils.atomicMoveWithFallback(Path, Path, boolean)}. */
    static final class Move {

        private Move() {
        }

        @Advice.OnMethodEnter
        static long enter() {
            return System.nanoTime();
        }

        @Advice.OnMethodExit(onThrowable = IOException.class, repeatOn = Advice.OnNonDefaultValue.class)
        static boolean exit(@Advice.Enter long startNanos, @Advice.Thrown Throwable failure) {
            return retry(failure, startNanos);
        }
    }
}
