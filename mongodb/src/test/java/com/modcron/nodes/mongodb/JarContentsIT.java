// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.mongodb;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.jar.JarFile;
import java.util.zip.ZipEntry;
import org.junit.jupiter.api.Test;

/** The built plugin jar's contents: its libraries relocated, its licences in it. Needs no mongod. */
class JarContentsIT {
  static final String SHADED = "com/modcron/mongodb/shaded/";

  static Path jar() {
    Path jar = Path.of(System.getProperty("plugin.jar"));
    assertThat(jar).exists();
    return jar;
  }

  @Test
  void theLibrariesAreRelocatedWithTheirLicences() throws Exception {
    try (JarFile j = new JarFile(jar().toFile())) {
      List<String> names = j.stream().map(ZipEntry::getName).toList();
      assertThat(names).noneMatch(n -> n.startsWith("com/mongodb/") || n.startsWith("org/bson/"));
      assertThat(names).contains(SHADED + "mongodb/client/MongoClients.class", SHADED + "bson/BsonDocument.class");
      assertThat(names).noneMatch(n -> n.endsWith("module-info.class") || n.startsWith("META-INF/versions/") && n.endsWith("module-info.class"));
      assertThat(names).contains("META-INF/LICENSE", "META-INF/NOTICE", "META-INF/LICENSES/mongodb-driver-Apache-2.0.txt", "META-INF/modcron/node-types");
      assertThat(text(j, "META-INF/LICENSE")).startsWith("\n                                 Apache License").contains("Version 2.0");
      assertThat(text(j, "META-INF/NOTICE")).contains("MongoDB Java Driver");
      assertThat(j.getManifest().getMainAttributes().getValue("Modcron-Plugin-Id")).isEqualTo("modcron-nodes-mongodb");
      assertThat(j.getManifest().getMainAttributes().getValue("Modcron-Node-API-Version")).isNull();
      assertThat(text(j, "META-INF/modcron/node-types")).contains("com.modcron.nodes.mongodb.MongodbNode").contains("com.modcron.nodes.mongodb.MongodbIn");
      // nothing of the driver is left under its own name, as text either
      for (String n : names) {
        if (!n.endsWith(".class") || !n.startsWith(SHADED)) continue;
        assertThat(latin1(j, n)).as(n).doesNotContain("com/mongodb/internal").doesNotContain("org/bson/codecs");
      }
    }
  }

  static String text(JarFile j, String name) throws Exception {
    ZipEntry e = j.getEntry(name);
    assertThat(e).as(name).isNotNull();
    return new String(j.getInputStream(e).readAllBytes(), StandardCharsets.UTF_8);
  }

  static String latin1(JarFile j, String name) throws Exception {
    return new String(j.getInputStream(j.getEntry(name)).readAllBytes(), StandardCharsets.ISO_8859_1);
  }

}
