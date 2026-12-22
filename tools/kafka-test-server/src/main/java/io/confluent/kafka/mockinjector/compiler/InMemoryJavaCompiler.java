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

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.OutputStream;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import javax.tools.Diagnostic;
import javax.tools.DiagnosticCollector;
import javax.tools.FileObject;
import javax.tools.ForwardingJavaFileManager;
import javax.tools.JavaCompiler;
import javax.tools.JavaFileManager;
import javax.tools.JavaFileObject;
import javax.tools.SimpleJavaFileObject;
import javax.tools.StandardJavaFileManager;
import javax.tools.ToolProvider;

/**
 * Compiles one Java compilation unit in memory with {@code javax.tools}.
 *
 * <p>The class path is the JVM's own ({@code java.class.path}: the broker jars and this one), so
 * uploaded sources can use broker, ByteBuddy and injector-API types. Class files are kept
 * in memory and returned by binary name.
 */
public final class InMemoryJavaCompiler {

    private static final Pattern PACKAGE =
            Pattern.compile("\\bpackage\\s+([\\w.]+)\\s*;");
    private static final Pattern PUBLIC_TYPE = Pattern.compile(
            "\\bpublic\\s+(?:(?:final|abstract|strictfp|sealed|non-sealed)\\s+)*"
                    + "(?:class|record)\\s+(\\w+)");

    private final String classPath;

    /**
     * Creates a compiler with the given class path.
     *
     * @param classPath the class path, entries separated by {@link File#pathSeparator}
     */
    public InMemoryJavaCompiler(String classPath) {
        this.classPath = classPath;
    }

    /**
     * Creates a compiler whose class path is {@code java.class.path} plus the jar or directory
     * this class was loaded from.
     *
     * @return the compiler
     */
    public static InMemoryJavaCompiler forCurrentJvm() {
        Set<String> entries = new LinkedHashSet<>();
        for (String entry : System.getProperty("java.class.path", "").split(File.pathSeparator)) {
            if (!entry.isEmpty()) {
                entries.add(entry);
            }
        }
        ownLocation().ifPresent(entries::add);
        return new InMemoryJavaCompiler(String.join(File.pathSeparator, entries));
    }

    private static Optional<String> ownLocation() {
        try {
            var source = InMemoryJavaCompiler.class.getProtectionDomain().getCodeSource();
            if (source == null || source.getLocation() == null) {
                return Optional.empty();
            }
            return Optional.of(Path.of(source.getLocation().toURI()).toString());
        } catch (URISyntaxException | IllegalArgumentException | SecurityException e) {
            return Optional.empty();
        }
    }

    /**
     * Returns the class path used for compilation.
     *
     * @return the class path
     */
    public String classPath() {
        return classPath;
    }

    /**
     * Derives the binary name of the class to instantiate: the {@code package} line plus the
     * first top-level {@code public class} or {@code public record}.
     *
     * @param source the source
     * @return the binary name
     * @throws CompilationException if the source declares no public class or record
     */
    public static String deriveClassName(String source) throws CompilationException {
        Matcher type = PUBLIC_TYPE.matcher(source);
        if (!type.find()) {
            throw new CompilationException(
                    "Cannot derive the class name: no top-level public class or record found;"
                            + " pass class_name",
                    List.of());
        }
        Matcher pkg = PACKAGE.matcher(source);
        return pkg.find() ? pkg.group(1) + "." + type.group(1) : type.group(1);
    }

    /**
     * Compiles the source.
     *
     * @param source the source of one compilation unit
     * @param className the binary name of the main class, or {@code null} to derive it
     * @return the class files and warnings
     * @throws CompilationException on a compile error; its diagnostics carry the javac output
     * @throws IllegalStateException if the JVM has no Java compiler (it is a JRE)
     */
    public Result compile(String source, String className) throws CompilationException {
        String name = className == null || className.isEmpty() ? deriveClassName(source) : className;
        String fileName = sourceFileName(source, name);
        JavaCompiler compiler = ToolProvider.getSystemJavaCompiler();
        if (compiler == null) {
            throw new IllegalStateException(
                    "No Java compiler in this JVM: the test server needs a JDK, not a JRE");
        }
        DiagnosticCollector<JavaFileObject> collector = new DiagnosticCollector<>();
        Map<String, ByteArrayOutputStream> outputs = new LinkedHashMap<>();
        StandardJavaFileManager standard = compiler.getStandardFileManager(collector, Locale.ROOT, null);
        boolean success;
        try (JavaFileManager files = new MemoryFileManager(standard, outputs)) {
            List<String> options = List.of(
                    "-classpath", classPath,
                    "--release", Integer.toString(Runtime.version().feature()),
                    "-proc:none",
                    "-Xlint:all,-processing,-serial,-classfile,-options");
            success = compiler.getTask(null, files, collector, options, null,
                    List.of(new SourceFile(fileName, source))).call();
        } catch (java.io.IOException e) {
            throw new IllegalStateException("Cannot close the in-memory file manager", e);
        }
        List<String> errors = new ArrayList<>();
        List<String> warnings = new ArrayList<>();
        for (Diagnostic<? extends JavaFileObject> d : collector.getDiagnostics()) {
            String text = format(d);
            if (d.getKind() == Diagnostic.Kind.ERROR) {
                errors.add(text);
            } else {
                warnings.add(text);
            }
        }
        if (!success) {
            List<String> all = new ArrayList<>(errors);
            all.addAll(warnings);
            throw new CompilationException("Compilation of " + name + " failed", all);
        }
        Map<String, byte[]> classes = new LinkedHashMap<>();
        outputs.forEach((binaryName, bytes) -> classes.put(binaryName, bytes.toByteArray()));
        if (!classes.containsKey(name)) {
            throw new CompilationException(
                    "The source does not define class " + name + "; it defines " + classes.keySet(),
                    warnings);
        }
        return new Result(name, classes, warnings);
    }

    // javac requires a public top-level class to live in a file of its name.
    private static String sourceFileName(String source, String className) {
        try {
            return deriveClassName(source);
        } catch (CompilationException e) {
            int nested = className.indexOf('$');
            return nested < 0 ? className : className.substring(0, nested);
        }
    }

    private static String format(Diagnostic<? extends JavaFileObject> d) {
        String where = d.getLineNumber() == Diagnostic.NOPOS
                ? ""
                : d.getLineNumber() + ":" + d.getColumnNumber() + ": ";
        return d.getKind().name().toLowerCase(Locale.ROOT) + ": " + where + d.getMessage(Locale.ROOT);
    }

    /**
     * The output of a successful compilation.
     *
     * @param className the binary name of the main class
     * @param classes every class file produced, by binary name
     * @param warnings compiler warnings
     */
    public record Result(String className, Map<String, byte[]> classes, List<String> warnings) {
    }

    private static final class SourceFile extends SimpleJavaFileObject {

        private final String source;

        SourceFile(String className, String source) {
            super(URI.create("string:///" + className.replace('.', '/') + Kind.SOURCE.extension),
                    Kind.SOURCE);
            this.source = source;
        }

        @Override
        public CharSequence getCharContent(boolean ignoreEncodingErrors) {
            return source;
        }
    }

    private static final class ClassFile extends SimpleJavaFileObject {

        private final ByteArrayOutputStream bytes;

        ClassFile(String className, ByteArrayOutputStream bytes) {
            super(URI.create("mem:///" + className.replace('.', '/') + Kind.CLASS.extension),
                    Kind.CLASS);
            this.bytes = bytes;
        }

        @Override
        public OutputStream openOutputStream() {
            return bytes;
        }
    }

    private static final class MemoryFileManager extends ForwardingJavaFileManager<StandardJavaFileManager> {

        private final Map<String, ByteArrayOutputStream> outputs;

        MemoryFileManager(StandardJavaFileManager delegate, Map<String, ByteArrayOutputStream> outputs) {
            super(delegate);
            this.outputs = outputs;
        }

        @Override
        public JavaFileObject getJavaFileForOutput(
                Location location, String className, JavaFileObject.Kind kind, FileObject sibling) {
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            outputs.put(className, bytes);
            return new ClassFile(className, bytes);
        }
    }
}
