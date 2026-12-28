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

package io.confluent.kafka.testserver.tool;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import org.apache.kafka.common.config.internals.BrokerSecurityConfigs;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.confluent.kafka.testserver.cluster.DataDirectory;

/**
 * Runs the command line tools of the Kafka distribution, each in a JVM of its own with this JVM's
 * class path: most of them end by stopping their process.
 */
public final class ToolRunner {

    private static final Logger LOG = LoggerFactory.getLogger(ToolRunner.class);

    private static final String ALLOWED_URLS = BrokerSecurityConfigs.ALLOWED_SASL_OAUTHBEARER_URLS_CONFIG;
    private static final String ALLOWED_FILES = BrokerSecurityConfigs.ALLOWED_SASL_OAUTHBEARER_FILES_CONFIG;

    private final Map<String, RunningTool> running = new ConcurrentHashMap<>();
    private final Path dataDirectory;

    /**
     * Creates a runner without tools.
     *
     * @param dataDirectory where the tools get their working directories
     */
    public ToolRunner(Path dataDirectory) {
        this.dataDirectory = dataDirectory;
    }

    /**
     * A tool to run.
     *
     * @param mainClass its main class
     * @param args its arguments
     * @param stdin its standard input
     * @param files files of its working directory, by name
     */
    public record Command(String mainClass, List<String> args, byte[] stdin, Map<String, byte[]> files) {
    }

    /**
     * What a tool left.
     *
     * @param exitCode its exit code
     * @param stdout its standard output
     * @param stderr its standard error
     */
    public record Result(int exitCode, byte[] stdout, byte[] stderr) {
    }

    /** A tool that did not end in time. */
    public static final class ToolTimeoutException extends Exception {
        ToolTimeoutException(String message) {
            super(message);
        }
    }

    /**
     * Runs a tool to completion.
     *
     * @param command the tool
     * @param timeout how long it may run, or {@link Duration#ZERO} for no limit
     * @return its result
     * @throws IllegalArgumentException if the command is malformed
     * @throws ToolTimeoutException if it was killed at the timeout
     */
    public Result run(Command command, Duration timeout)
            throws IOException, InterruptedException, ToolTimeoutException {
        String id = start(command);
        RunningTool tool = running.get(id);
        try {
            if (timeout.isZero()) {
                tool.process.waitFor();
            } else if (!tool.process.waitFor(timeout.toMillis(), TimeUnit.MILLISECONDS)) {
                throw new ToolTimeoutException(command.mainClass() + " did not end within " + timeout.toMillis()
                        + " ms. Its stderr:\n" + Files.readString(tool.stderr()));
            }
            return tool.result();
        } finally {
            running.remove(id);
            tool.close();
        }
    }

    /**
     * Starts a tool.
     *
     * @param command the tool
     * @return the id to stop it with
     * @throws IllegalArgumentException if the command is malformed
     */
    public String start(Command command) throws IOException {
        String id = UUID.randomUUID().toString();
        running.put(id, launch(command));
        return id;
    }

    /**
     * Kills a started tool if it is still running.
     *
     * @param id the id {@link #start} returned
     * @return its result, or {@code null} for an unknown id
     */
    public Result stop(String id) throws IOException, InterruptedException {
        RunningTool tool = running.remove(id);
        if (tool == null) {
            return null;
        }
        try {
            tool.kill();
            return tool.result();
        } finally {
            tool.close();
        }
    }

    /** Kills every tool that runs. */
    public void killAll() {
        running.values().forEach(tool -> tool.process.destroyForcibly());
    }

    private RunningTool launch(Command command) throws IOException {
        if (command.mainClass().isBlank()) {
            throw new IllegalArgumentException("main_class is empty");
        }
        command.files().keySet().forEach(ToolRunner::checkFileName);

        Path directory = Files.createDirectories(dataDirectory.resolve("tool-" + UUID.randomUUID()));
        try {
            // The real path, which is the one the tool sees.
            Path work = Files.createDirectory(directory.resolve("work")).toRealPath();
            for (Map.Entry<String, byte[]> file : command.files().entrySet()) {
                Files.write(work.resolve(file.getKey()), file.getValue());
            }
            List<String> line = new ArrayList<>(List.of(
                    ProcessHandle.current().info().command()
                            .orElse(Path.of(System.getProperty("java.home"), "bin", "java").toString()),
                    "-Xmx512m", "-Dfile.encoding=UTF-8", "-Dstdout.encoding=UTF-8", "-Dstderr.encoding=UTF-8",
                    // The tools are clients: Kafka refuses a token URL or an assertion file that is not listed.
                    "-D" + ALLOWED_URLS + "=" + System.getProperty(ALLOWED_URLS, ""),
                    "-D" + ALLOWED_FILES + "=" + command.files().keySet().stream()
                            .map(name -> work.resolve(name).toString()).collect(Collectors.joining(",")),
                    command.mainClass()));
            line.addAll(command.args());
            RunningTool tool = new RunningTool(directory, null);
            ProcessBuilder builder = new ProcessBuilder(line)
                    .directory(work.toFile())
                    .redirectOutput(tool.stdout().toFile())
                    .redirectError(tool.stderr().toFile());
            // In the environment, since a Windows command line is limited to 32767 characters.
            builder.environment().put("CLASSPATH", System.getProperty("java.class.path"));
            tool = new RunningTool(directory, builder.start());
            feed(tool.process, command.stdin());
            return tool;
        } catch (IOException e) {
            DataDirectory.delete(directory);
            throw e;
        }
    }

    // On its own thread: a tool that does not read its input would block a large write.
    private static void feed(Process process, byte[] stdin) {
        Thread.ofVirtual().name("tool-stdin").start(() -> {
            try (OutputStream out = process.getOutputStream()) {
                out.write(stdin);
            } catch (IOException e) {
                // The tool ended without reading all of it, which is its choice.
            }
        });
    }

    private static void checkFileName(String name) {
        boolean plain;
        try {
            Path path = Path.of(name);
            plain = !path.isAbsolute() && path.getNameCount() == 1 && path.getFileName() != null
                    && !name.isEmpty() && !name.equals(".") && !name.equals("..")
                    && name.indexOf('/') < 0 && name.indexOf('\\') < 0;
        } catch (InvalidPathException e) {
            plain = false;
        }
        if (!plain) {
            throw new IllegalArgumentException("'" + name + "' is not a plain file name");
        }
    }

    private record RunningTool(Path directory, Process process) {

        Path stdout() {
            return directory.resolve("stdout");
        }

        Path stderr() {
            return directory.resolve("stderr");
        }

        void kill() throws InterruptedException {
            process.destroyForcibly().waitFor();
        }

        Result result() throws IOException {
            return new Result(process.exitValue(), Files.readAllBytes(stdout()), Files.readAllBytes(stderr()));
        }

        void close() throws InterruptedException {
            kill();
            try {
                DataDirectory.delete(directory);
            } catch (IOException e) {
                // Windows keeps a deleted file until its last reader, such as a scanner, closes it.
                LOG.warn("Cannot delete the directory of a tool", e);
            }
        }
    }
}
