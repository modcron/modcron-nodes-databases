// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.sqlserver;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.jar.JarFile;
import java.util.zip.ZipEntry;
import org.junit.jupiter.api.Test;

/**
 * The built plugin jar, as a server gets it: its libraries relocated (their service files and the
 * class names the driver keeps as text too), its licences in it. Needs no database.
 */
class ShadedJarContentIT {
  static final String SHADED = "com/modcron/sqlserver/shaded/";

  static Path jar() {
    Path jar = Path.of(System.getProperty("plugin.jar"));
    assertThat(jar).exists();
    return jar;
  }

  @Test
  void theLibrariesAreRelocatedWithTheirServiceFilesAndClassNames() throws Exception {
    try (JarFile j = new JarFile(jar().toFile())) {
      List<String> names = j.stream().map(ZipEntry::getName).toList();
      assertThat(names)
          .noneMatch(n -> n.startsWith("com/microsoft/") || n.startsWith("microsoft/") || n.startsWith("mssql/")
              || n.startsWith("com/zaxxer/") || n.startsWith("org/slf4j/"));
      assertThat(names).contains(SHADED + "mssql/jdbc/SQLServerDriver.class", SHADED + "microsoftsql/DateTimeOffset.class",
          SHADED + "mssqlsupport/googlecode/concurrentlinkedhashmap/ConcurrentLinkedHashMap.class",
          SHADED + "hikari/HikariDataSource.class", SHADED + "slf4j/LoggerFactory.class");
      assertThat(names).noneMatch(n -> n.endsWith("module-info.class") || n.startsWith("META-INF/versions/"));
      // no service file for the driver: DriverManager's own scan must never find and register it
      assertThat(names).doesNotContain("META-INF/services/java.sql.Driver");
      // the driver's OSGi data source factory refers to the OSGi service API, which is not carried: it is not in the jar
      assertThat(names).noneMatch(n -> n.contains("/osgi/"));
      assertThat(text(j, "META-INF/services/com.modcron.sqlserver.shaded.slf4j.spi.SLF4JServiceProvider").strip())
          .isEqualTo("com.modcron.sqlserver.shaded.slf4j.nop.NOPServiceProvider");
      assertThat(names).doesNotContain("META-INF/services/org.slf4j.spi.SLF4JServiceProvider");
      // the driver finds its messages by the name of a class: relocated too, as text
      assertThat(text(j, SHADED + "mssql/jdbc/SQLServerResource.class").contains("com.microsoft.sqlserver")).isFalse();
      assertThat(names).contains("META-INF/LICENSE", "META-INF/NOTICE", "META-INF/LICENSES/mssql-jdbc-MIT.txt",
          "META-INF/LICENSES/HikariCP-Apache-2.0.txt", "META-INF/LICENSES/slf4j-MIT.txt",
          "META-INF/LICENSES/ConcurrentLinkedHashMap-Apache-2.0.txt", "META-INF/LICENSES/CityHash-Apache-2.0.txt",
          "META-INF/LICENSES/BouncyCastle-MIT.txt", "META-INF/modcron/node-types");
      assertThat(text(j, "META-INF/LICENSE")).startsWith("\n                                 Apache License").contains("Version 2.0");
      assertThat(text(j, "META-INF/NOTICE")).contains("mssql-jdbc").contains("MIT").contains("HikariCP");
      assertThat(j.getManifest().getMainAttributes().getValue("Modcron-Plugin-Id")).isEqualTo("modcron-nodes-sqlserver");
      assertThat(j.getManifest().getMainAttributes().getValue("Modcron-Node-API-Version")).as("the processor writes it, not the manifest").isNull();
    }
  }

  static String text(JarFile j, String name) throws Exception {
    ZipEntry e = j.getEntry(name);
    assertThat(e).as(name).isNotNull();
    return new String(j.getInputStream(e).readAllBytes(), StandardCharsets.UTF_8);
  }
}
