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

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.InputStream;
import java.util.List;
import java.util.Set;

import io.confluent.kafka.mockinjector.Sources;
import org.junit.jupiter.api.Test;

class InMemoryJavaCompilerTest {

    private final InMemoryJavaCompiler compiler = InMemoryJavaCompiler.forCurrentJvm();

    @Test
    void derivesTheClassNameWithAPackage() throws CompilationException {
        assertEquals("a.b.C", InMemoryJavaCompiler.deriveClassName("package a.b;\n\npublic class C {}"));
        assertEquals("a.b.R",
                InMemoryJavaCompiler.deriveClassName("// x\npackage a.b ;\npublic final record R(int x) {}"));
        assertEquals("p.Plain", InMemoryJavaCompiler.deriveClassName("package p; public class Plain {}"));
        assertEquals("p.Outer", InMemoryJavaCompiler.deriveClassName(
                "package p;\nclass Helper { public static class Nested {} }\npublic class Outer {}"));
    }

    @Test
    void derivesTheClassNameWithoutAPackage() throws CompilationException {
        assertEquals("C", InMemoryJavaCompiler.deriveClassName("import java.util.List;\npublic class C {}"));
    }

    @Test
    void derivingFailsWithoutAPublicClass() {
        CompilationException e = assertThrows(CompilationException.class,
                () -> InMemoryJavaCompiler.deriveClassName("class C {}"));
        assertEquals("Cannot derive the class name: no top-level public class or record found;"
                + " pass class_name", e.getMessage());
    }

    @Test
    void compilesEveryClassOfTheUnitIncludingNestedOnes() throws CompilationException {
        InMemoryJavaCompiler.Result result = compiler.compile(
                Sources.returning("p", "Two", "io.confluent.kafka.mockinjector.Target", 2), null);
        assertEquals("p.Two", result.className());
        assertEquals(Set.of("p.Two", "p.Two$Exit"), result.classes().keySet());
    }

    @Test
    void compilesInTheDefaultPackage() throws CompilationException {
        InMemoryJavaCompiler.Result result = compiler.compile(
                Sources.returning(null, "Two", "io.confluent.kafka.mockinjector.Target", 2), null);
        assertEquals("Two", result.className());
    }

    @Test
    void anExplicitClassNameSelectsANonPublicClass() throws CompilationException {
        InMemoryJavaCompiler.Result result =
                compiler.compile("package q;\npublic class Outer {}\nclass Helper {}\n", "q.Helper");
        assertEquals("q.Helper", result.className());
        assertEquals(Set.of("q.Outer", "q.Helper"), result.classes().keySet());
    }

    @Test
    void anExplicitClassNameMustBeDefined() {
        CompilationException e = assertThrows(CompilationException.class,
                () -> compiler.compile("package q;\npublic class Outer {}\n", "q.Missing"));
        assertEquals("The source does not define class q.Missing; it defines [q.Outer]", e.getMessage());
    }

    @Test
    void aCompileErrorCarriesTheJavacDiagnostic() {
        CompilationException e = assertThrows(CompilationException.class,
                () -> compiler.compile("package q;\npublic class Broken {\n    int x = \"s\";\n}\n", null));
        assertEquals("Compilation of q.Broken failed", e.getMessage());
        List<String> diagnostics = e.diagnostics();
        assertEquals(1, diagnostics.size(), diagnostics.toString());
        assertTrue(diagnostics.get(0).startsWith("error: 3:13: incompatible types: java.lang.String cannot be converted to int"),
                diagnostics.get(0));
    }

    @Test
    void warningsAreReturned() throws CompilationException {
        InMemoryJavaCompiler.Result result = compiler.compile(
                "package q;\npublic class Warns {\n    @Deprecated void old() {}\n"
                        + "    void use() { java.util.List l = new java.util.ArrayList(); l.size(); }\n}\n",
                null);
        assertTrue(result.warnings().stream().anyMatch(w -> w.startsWith("warning: 4:")),
                result.warnings().toString());
    }

    @Test
    void theClassLoaderDefinesAndServesTheCompiledClasses() throws Exception {
        InMemoryJavaCompiler.Result result = compiler.compile(
                Sources.returning("p", "Two", "io.confluent.kafka.mockinjector.Target", 2), null);
        RegistrationClassLoader loader = new RegistrationClassLoader("test", result.classes(),
                ClassLoader.getSystemClassLoader());
        Class<?> nested = Class.forName("p.Two$Exit", false, loader);
        assertEquals(loader, nested.getClassLoader());
        try (InputStream in = loader.getResourceAsStream("p/Two$Exit.class")) {
            assertArrayEquals(result.classes().get("p.Two$Exit"), in.readAllBytes());
        }
        assertThrows(ClassNotFoundException.class, () -> Class.forName("p.Nope", false, loader));
    }
}
