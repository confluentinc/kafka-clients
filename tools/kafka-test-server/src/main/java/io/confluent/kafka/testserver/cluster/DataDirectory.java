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

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.stream.Stream;

import org.apache.kafka.common.utils.Utils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The directory of one server process, {@code server-<pid>} under a root shared by all of them.
 *
 * <p>Creating it deletes those of dead processes: a killed server leaves its data behind, and on
 * Windows a directory with open files cannot be deleted by the server that holds them.
 */
public final class DataDirectory {

    private static final Logger LOG = LoggerFactory.getLogger(DataDirectory.class);
    private static final String PREFIX = "server-";

    private DataDirectory() {
    }

    /**
     * Creates this process's directory.
     *
     * @param root where the servers keep their data
     * @return the directory
     * @throws IOException if it cannot be created
     */
    public static Path create(Path root) throws IOException {
        Files.createDirectories(root);
        try (DirectoryStream<Path> directories = Files.newDirectoryStream(root, PREFIX + "*")) {
            for (Path directory : directories) {
                if (!isAlive(directory)) {
                    try {
                        delete(directory);
                    } catch (IOException e) {
                        LOG.warn("Cannot delete the data left by a dead server in {}", directory, e);
                    }
                }
            }
        }
        return Files.createDirectories(root.resolve(PREFIX + ProcessHandle.current().pid()));
    }

    private static boolean isAlive(Path directory) {
        String pid = directory.getFileName().toString().substring(PREFIX.length());
        try {
            long value = Long.parseLong(pid);
            return value != ProcessHandle.current().pid()
                    && ProcessHandle.of(value).map(ProcessHandle::isAlive).orElse(false);
        } catch (NumberFormatException e) {
            // Not one of ours.
            return true;
        }
    }

    /**
     * Deletes a directory and its content, if it exists.
     *
     * @param directory the directory
     * @throws IOException if something cannot be deleted
     */
    public static void delete(Path directory) throws IOException {
        if (Files.exists(directory)) {
            // Windows does not delete a read-only file, and Kafka makes its metadata snapshots so.
            try (Stream<Path> paths = Files.walk(directory)) {
                paths.map(Path::toFile).filter(file -> !file.canWrite()).forEach(file -> file.setWritable(true));
            } catch (UncheckedIOException e) {
                throw e.getCause();
            }
        }
        Utils.delete(directory.toFile());
    }
}
