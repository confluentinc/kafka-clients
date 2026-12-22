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
import java.util.List;

import net.bytebuddy.agent.builder.AgentBuilder;
import net.bytebuddy.asm.Advice;
import org.apache.kafka.storage.internals.log.LocalLog;
import org.apache.kafka.storage.internals.log.LogSegment;

/**
 * Lets a broker rename a partition's directory on Windows.
 *
 * <p>Kafka renames it, with its files open and its indexes memory-mapped, when a topic is deleted
 * and when a replica moves to another disk. Windows refuses that, and the broker then takes the
 * whole disk offline. So the files are closed before the rename and, when the log stays in use,
 * opened again after it. {@code UnifiedLog.renameDir} holds the log's lock meanwhile.
 *
 * <p>The methods are public because the advice, which calls them, is inlined into Kafka's class.
 */
public final class WindowsLogRename {

    private WindowsLogRename() {
    }

    /**
     * Changes {@code UnifiedLog.renameDir} when running on Windows; does nothing elsewhere.
     *
     * @param instrumentation the JVM's instrumentation
     */
    public static void installIfNeeded(Instrumentation instrumentation) {
        if (!System.getProperty("os.name").startsWith("Windows")) {
            return;
        }
        new AgentBuilder.Default()
                .disableClassFormatChanges()
                .with(AgentBuilder.RedefinitionStrategy.RETRANSFORMATION)
                .with(AgentBuilder.TypeStrategy.Default.DECORATE)
                .with(AgentBuilder.Listener.StreamWriting.toSystemError().withErrorsOnly())
                .type(named("org.apache.kafka.storage.internals.log.UnifiedLog"))
                .transform(new AgentBuilder.Transformer.ForAdvice()
                        .include(WindowsLogRename.class.getClassLoader())
                        .advice(named("renameDir").and(takesArguments(String.class, boolean.class)),
                                RenameDir.class.getName()))
                .installOn(instrumentation);
    }

    /**
     * Closes the files of a log.
     *
     * @param log the log
     * @throws IOException if an index cannot be trimmed or a file closed
     */
    public static void closeFiles(LocalLog log) throws IOException {
        for (LogSegment segment : log.segments().values()) {
            // An open index file is padded with zeros, which would be read back as entries.
            segment.offsetIndex().trimToValidSize();
            segment.timeIndex().trimToValidSize();
        }
        log.segments().close();
    }

    /**
     * Opens the files of a log closed by {@link #closeFiles}, in the log's current directory.
     *
     * @param log the log
     * @throws IOException if a file cannot be opened
     */
    public static void openFiles(LocalLog log) throws IOException {
        for (LogSegment closed : List.copyOf(log.segments().values())) {
            log.segments().add(LogSegment.open(
                    log.dir(), closed.baseOffset(), log.config(), log.time(), true, 0, false, ""));
        }
        // As when a log is loaded: room for more entries in the segment being written.
        log.segments().lastSegment().orElseThrow().resizeIndexes(log.config().maxIndexSize);
    }

    /** The code added to {@code UnifiedLog.renameDir(String name, boolean shouldReinitialize)}. */
    static final class RenameDir {

        private RenameDir() {
        }

        @Advice.OnMethodEnter
        static void enter(@Advice.FieldValue("localLog") LocalLog log) throws IOException {
            closeFiles(log);
        }

        @Advice.OnMethodExit
        static void exit(@Advice.FieldValue("localLog") LocalLog log,
                @Advice.Argument(1) boolean shouldReinitialize) throws IOException {
            if (shouldReinitialize) {
                openFiles(log);
            }
        }
    }
}
