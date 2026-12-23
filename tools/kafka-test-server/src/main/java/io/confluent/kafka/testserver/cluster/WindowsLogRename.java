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
import java.nio.channels.ClosedByInterruptException;
import java.nio.channels.ClosedChannelException;
import java.util.List;

import net.bytebuddy.agent.builder.AgentBuilder;
import net.bytebuddy.asm.Advice;
import org.apache.kafka.common.errors.KafkaStorageException;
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
 * <p>A fetch or a flush running at that moment takes no lock and finds the files closed. It fails
 * with a {@link KafkaStorageException}, which clients retry, and the disk stays online.
 *
 * <p>The methods are public because the advice, which calls them, is inlined into Kafka's class.
 */
public final class WindowsLogRename {

    private WindowsLogRename() {
    }

    /**
     * Changes {@code UnifiedLog.renameDir}, and what a closed file means, when running on Windows; does nothing elsewhere.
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
                // Finds the classes loaded meanwhile too.
                .with(AgentBuilder.RedefinitionStrategy.DiscoveryStrategy.Reiterating.INSTANCE)
                .with(AgentBuilder.TypeStrategy.Default.DECORATE)
                .with(AgentBuilder.Listener.StreamWriting.toSystemError().withErrorsOnly())
                .type(named("org.apache.kafka.storage.internals.log.UnifiedLog"))
                .transform(new AgentBuilder.Transformer.ForAdvice()
                        .include(WindowsLogRename.class.getClassLoader())
                        .advice(named("renameDir").and(takesArguments(String.class, boolean.class)),
                                RenameDir.class.getName()))
                .type(named("org.apache.kafka.storage.internals.log.LocalLog"))
                .transform(new AgentBuilder.Transformer.ForAdvice()
                        .include(WindowsLogRename.class.getClassLoader())
                        .advice(named("maybeHandleIOException").and(takesArguments(4)),
                                UseOfFiles.class.getName()))
                .type(named("org.apache.kafka.storage.internals.log.LogDirFailureChannel"))
                .transform(new AgentBuilder.Transformer.ForAdvice()
                        .include(WindowsLogRename.class.getClassLoader())
                        .advice(named("maybeAddOfflineLogDir"), DiskFailure.class.getName()))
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

    /**
     * Whether a failure says that a file was closed, which is no failure of the disk.
     *
     * @param failure the failure, or null
     * @return true for a file closed by {@link #closeFiles}
     */
    public static boolean isClosedFile(Throwable failure) {
        return failure instanceof ClosedChannelException && !(failure instanceof ClosedByInterruptException);
    }

    /**
     * The failure to report for an operation on a log's files.
     *
     * @param failure the operation's failure, or null
     * @return a retriable error when the files were closed meanwhile, else the same failure
     */
    public static Throwable translate(Throwable failure) {
        // A closed index has no memory map, which its lookups dereference.
        if (failure instanceof NullPointerException
                || failure != null && !(failure instanceof KafkaStorageException) && isClosedFile(failure.getCause())) {
            return new KafkaStorageException("The log's files were closed to rename its directory", failure);
        }
        return failure;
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

    /** The code added to {@code LocalLog.maybeHandleIOException}, which every use of a log's files goes through. */
    static final class UseOfFiles {

        private UseOfFiles() {
        }

        @Advice.OnMethodExit(onThrowable = RuntimeException.class)
        static void exit(@Advice.Thrown(readOnly = false) Throwable failure) {
            failure = translate(failure);
        }
    }

    /** The code added to {@code LogDirFailureChannel.maybeAddOfflineLogDir(String, String, IOException)}. */
    static final class DiskFailure {

        private DiskFailure() {
        }

        @Advice.OnMethodEnter(skipOn = Advice.OnNonDefaultValue.class)
        static boolean enter(@Advice.Argument(2) IOException failure) {
            return isClosedFile(failure);
        }
    }
}
