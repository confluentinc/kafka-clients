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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ToolRunnerTest {

    /** A tool that leaves a directory which cannot be deleted. */
    static final class LeavesLockedDirectory {
        public static void main(String[] args) throws Exception {
            Path locked = Files.createDirectory(Path.of("locked"));
            Files.createFile(locked.resolve("file"));
            Files.setPosixFilePermissions(locked, PosixFilePermissions.fromString("---------"));
            System.out.print("done");
        }
    }

    @Test
    void keepsTheResultWhenTheDirectoryCannotBeDeleted(@TempDir Path data) throws Exception {
        assumeTrue(FileSystems.getDefault().supportedFileAttributeViews().contains("posix"));
        try {
            ToolRunner.Result result = new ToolRunner(data).run(new ToolRunner.Command(
                    LeavesLockedDirectory.class.getName(), List.of(), new byte[0], Map.of()), Duration.ofMinutes(1));
            assertEquals(0, result.exitCode(), () -> new String(result.stderr()));
            assertEquals("done", new String(result.stdout()));
        } finally {
            try (Stream<Path> tools = Files.list(data)) {
                for (Path tool : tools.toList()) {
                    Path locked = tool.resolve("work").resolve("locked");
                    if (Files.exists(locked)) {
                        Files.setPosixFilePermissions(locked, PosixFilePermissions.fromString("rwx------"));
                    }
                }
            }
        }
    }
}
