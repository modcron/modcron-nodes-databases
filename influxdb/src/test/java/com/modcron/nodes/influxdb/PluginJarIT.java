// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.influxdb;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.jar.JarFile;
import java.util.zip.ZipEntry;
import org.junit.jupiter.api.Test;

/** The built jar, read as a server reads a plugin. */
class PluginJarIT {
  static JarFile jar() throws Exception {
    return new JarFile(System.getProperty("plugin.jar"));
  }

  static String text(JarFile j, String name) throws Exception {
    ZipEntry e = j.getEntry(name);
    assertThat(e).as(name).isNotNull();
    return new String(j.getInputStream(e).readAllBytes(), StandardCharsets.UTF_8);
  }

  @Test
  void theManifestNamesThePluginAndNotTheNodeApiVersion() throws Exception {
    try (JarFile j = jar()) {
      var m = j.getManifest().getMainAttributes();
      assertThat(m.getValue("Modcron-Plugin-Id")).isEqualTo("modcron-nodes-influxdb");
      assertThat(m.getValue("Modcron-Plugin-Version")).isNotBlank();
      assertThat(m.getValue("Modcron-Plugin-Repository")).isEqualTo("modcron/modcron-nodes-databases");
      assertThat(m.getValue("Modcron-Node-API-Version")).isNull();
      assertThat(text(j, "META-INF/modcron/node-api-version").strip()).isEqualTo(System.getProperty("node-api.version"));
    }
  }

  @Test
  void theNodeTypesAreListedAndTheKitIsInsideUnderThePluginsOwnPackage() throws Exception {
    try (JarFile j = jar()) {
      assertThat(text(j, "META-INF/modcron/node-types").lines().toList())
          .contains("com.modcron.nodes.influxdb.InfluxdbWrite", "com.modcron.nodes.influxdb.InfluxdbQuery");
      List<String> names = j.stream().map(ZipEntry::getName).toList();
      assertThat(names).anyMatch(n -> n.equals("com/modcron/nodes/influxdb/kit/KitHttp.class"));
      assertThat(names).noneMatch(n -> n.startsWith("com/modcron/kit/"));
      assertThat(names).noneMatch(n -> n.startsWith("tools/jackson/") || n.startsWith("com/modcron/node/"));
    }
  }

  @Test
  void theLicenceAndNoticeTravelInTheJar() throws Exception {
    try (JarFile j = jar()) {
      assertThat(text(j, "META-INF/LICENSE")).contains("Apache License");
      assertThat(text(j, "META-INF/NOTICE")).contains("Modcron InfluxDB nodes").contains("Copyright 2026 Luumo Factory Limited");
    }
  }
}
