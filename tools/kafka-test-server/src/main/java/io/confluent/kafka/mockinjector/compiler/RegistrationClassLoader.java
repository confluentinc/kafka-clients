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

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.util.Map;

/**
 * The class loader of one registration: it defines the classes compiled from one upload,
 * nested classes included, on top of the system class loader.
 *
 * <p>It also serves their class files through {@link #getResourceAsStream(String)}, which is
 * how ByteBuddy's {@code ClassFileLocator.ForClassLoader} reads advice bytecode.
 */
public final class RegistrationClassLoader extends ClassLoader {

    private final Map<String, byte[]> classes;

    /**
     * Creates the loader.
     *
     * @param name the loader name, shown in stack traces
     * @param classes class files by binary name
     * @param parent the parent loader, normally the system class loader
     */
    public RegistrationClassLoader(String name, Map<String, byte[]> classes, ClassLoader parent) {
        super(name, parent);
        this.classes = Map.copyOf(classes);
    }

    @Override
    protected Class<?> findClass(String name) throws ClassNotFoundException {
        byte[] bytes = classes.get(name);
        if (bytes == null) {
            throw new ClassNotFoundException(name);
        }
        return defineClass(name, bytes, 0, bytes.length);
    }

    @Override
    public InputStream getResourceAsStream(String name) {
        if (name.endsWith(".class")) {
            byte[] bytes = classes.get(name.substring(0, name.length() - ".class".length())
                    .replace('/', '.'));
            if (bytes != null) {
                return new ByteArrayInputStream(bytes);
            }
        }
        return super.getResourceAsStream(name);
    }
}
