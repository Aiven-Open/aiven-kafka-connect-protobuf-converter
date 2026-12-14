/*
 * Copyright 2026 Aiven Oy
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.aiven.kafka.connect.protobuf;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.Closeable;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.zip.ZipFile;
import org.apache.kafka.connect.storage.Converter;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class PluginPackageIT {

  @TempDir Path pluginDirectory;

  @Test
  void instantiatesAndConfiguresConverterFromPluginZip() throws Exception {
    try (var loader = pluginClassLoader()) {
      final Thread thread = Thread.currentThread();
      final ClassLoader previousLoader = thread.getContextClassLoader();
      thread.setContextClassLoader(loader);
      try {
        final Class<?> converterClass =
            loader.loadClass("io.aiven.kafka.connect.protobuf.ProtobufConverter");
        try (var converter = (Closeable) converterClass.getConstructor().newInstance()) {
          converterClass
              .getMethod("configure", Map.class, boolean.class)
              .invoke(converter, Map.of("schema.registry.url", "http://localhost:8081"), false);
        }
      } finally {
        thread.setContextClassLoader(previousLoader);
      }
    }
  }

  /**
   * Kafka Connect runs with {@code plugin.discovery=SERVICE_LOAD} (the default since 4.0), which
   * only finds plugins listed in a {@code META-INF/services} file.
   */
  @Test
  void converterIsDiscoverableThroughServiceLoader() throws Exception {
    try (var loader = pluginClassLoader()) {
      // The plugin loader has its own copy of the Connect API, so resolve the service type through
      // it.
      final Class<?> converterType = loader.loadClass(Converter.class.getName());
      final var converterClassNames =
          ServiceLoader.load(converterType, loader).stream()
              .map(provider -> provider.type().getName())
              .toList();
      assertTrue(
          converterClassNames.contains("io.aiven.kafka.connect.protobuf.ProtobufConverter"),
          () -> "ProtobufConverter not found by ServiceLoader, found: " + converterClassNames);
    }
  }

  private URLClassLoader pluginClassLoader() throws Exception {
    final var urls = new ArrayList<URL>();
    // Only the worker-provided Connect API comes from the test classpath.
    urls.add(Converter.class.getProtectionDomain().getCodeSource().getLocation());
    try (var archive = new ZipFile(System.getProperty("plugin.archive"))) {
      final var entries = archive.entries();
      while (entries.hasMoreElements()) {
        final var entry = entries.nextElement();
        if (!entry.isDirectory() && entry.getName().endsWith(".jar")) {
          final Path jar = pluginDirectory.resolve(Path.of(entry.getName()).getFileName());
          try (var input = archive.getInputStream(entry)) {
            Files.copy(input, jar);
          }
          urls.add(jar.toUri().toURL());
        }
      }
    }

    return new URLClassLoader(urls.toArray(URL[]::new), ClassLoader.getPlatformClassLoader());
  }
}
