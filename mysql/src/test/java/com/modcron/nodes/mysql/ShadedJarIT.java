// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.mysql;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.Engine;
import com.modcron.engine.configuration.Connection;
import com.modcron.engine.configuration.Flow;
import com.modcron.engine.configuration.Node;
import com.modcron.engine.spi.ServiceCredentials;
import com.modcron.node.Message;
import java.lang.ref.WeakReference;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.jar.JarFile;
import java.util.zip.ZipEntry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import tools.jackson.databind.json.JsonMapper;

/**
 * The built plugin jar, as a server gets it: HikariCP and SLF4J relocated, the driver carried
 * unmodified in {@code lib/} (byte for byte the library as it is published), its licences in it,
 * and loaded from a plugin folder into an engine, where it queries a real MariaDB and a real MySQL
 * with and without TLS. Then replaced: the old version's class loader is collected, its pool
 * closed, and DriverManager never holds its driver. The driver is not on this test's class path:
 * the engine finds it only in the jar.
 */
@org.junit.jupiter.params.ParameterizedClass(name = "{0}")
@org.junit.jupiter.params.provider.EnumSource(Flavour.class)
class ShadedJarIT {
  @org.junit.jupiter.params.Parameter Flavour flavour;

  static final JsonMapper JSON = TestFlow.JSON;
  static final String SHADED = "com/modcron/mysql/shaded/";
  static final String NAME = "modcron-nodes-mysql.jar";
  static final String USER = TestDb.USER;

  Servers.Server server;
  String database;

  @org.junit.jupiter.api.BeforeEach
  void database() {
    Servers.assumeAvailable(flavour);
    server = Servers.shared(flavour);
    database = "it_" + System.nanoTime();
    server.cli(null, "CREATE DATABASE " + database);
    server.cli(null, "CREATE USER IF NOT EXISTS '" + USER + "'@'%' IDENTIFIED BY '" + TestDb.PASSWORD + "'");
    server.cli(null, "GRANT ALL ON " + database + ".* TO '" + USER + "'@'%'");
  }

  int connections() {
    return Integer.parseInt(server.cli(null, "SELECT count(*) FROM information_schema.processlist WHERE db = '" + database + "'"));
  }

  static Path jar() {
    Path jar = Path.of(System.getProperty("plugin.jar"));
    assertThat(jar).exists();
    return jar;
  }

  @Test
  void theLibrariesAreRelocatedAndTheDriverIsCarriedUnmodified() throws Exception {
    try (JarFile j = new JarFile(jar().toFile())) {
      List<String> names = j.stream().map(ZipEntry::getName).toList();
      assertThat(names).noneMatch(n -> n.startsWith("org/mariadb/") || n.startsWith("com/zaxxer/") || n.startsWith("org/slf4j/"));
      assertThat(names).contains(SHADED + "hikari/HikariDataSource.class", SHADED + "slf4j/LoggerFactory.class");
      assertThat(names).noneMatch(n -> n.endsWith("module-info.class") || n.startsWith("META-INF/versions/"));
      // no service file for the driver: DriverManager's own scan must never find and register it
      assertThat(names).doesNotContain("META-INF/services/java.sql.Driver");
      assertThat(text(j, "META-INF/services/com.modcron.mysql.shaded.slf4j.spi.SLF4JServiceProvider").strip())
          .isEqualTo("com.modcron.mysql.shaded.slf4j.nop.NOPServiceProvider");
      assertThat(names).doesNotContain("META-INF/services/org.slf4j.spi.SLF4JServiceProvider");
      // the TLS plugin the driver finds through the jar's own service file
      assertThat(text(j, "META-INF/services/org.mariadb.jdbc.plugin.TlsSocketPlugin").strip()).isEqualTo("com.modcron.nodes.mysql.TlsSockets");
      // the driver, as published, in lib/
      List<String> libs = names.stream().filter(n -> n.startsWith("lib/")).filter(n -> !n.endsWith("/")).toList();
      assertThat(libs).hasSize(1);
      assertThat(libs.getFirst()).startsWith("lib/mariadb-java-client-").endsWith(".jar");
      Path published = Path.of(System.getProperty("driver.jar"));
      assertThat(sha256(j.getInputStream(j.getEntry(libs.getFirst())).readAllBytes())).as("the driver is not modified").isEqualTo(sha256(Files.readAllBytes(published)));
      assertThat(names).contains("META-INF/LICENSE", "META-INF/NOTICE", "META-INF/LICENSES/mariadb-connector-j-LGPL-2.1.txt",
          "META-INF/LICENSES/HikariCP-Apache-2.0.txt", "META-INF/LICENSES/slf4j-MIT.txt", "META-INF/modcron/node-types");
      assertThat(text(j, "META-INF/LICENSE")).startsWith("\n                                 Apache License").contains("Version 2.0");
      assertThat(text(j, "META-INF/LICENSES/mariadb-connector-j-LGPL-2.1.txt")).contains("GNU LESSER GENERAL PUBLIC LICENSE");
      assertThat(j.getManifest().getMainAttributes().getValue("Modcron-Plugin-Id")).isEqualTo("modcron-nodes-mysql");
    }
  }

  static String sha256(byte[] b) throws Exception {
    return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(b));
  }

  static String text(JarFile j, String name) throws Exception {
    ZipEntry e = j.getEntry(name);
    assertThat(e).as(name).isNotNull();
    return new String(j.getInputStream(e).readAllBytes(), StandardCharsets.UTF_8);
  }

  // ------------------------------------------------------------------ in an engine

  @Test
  void theDriverIsNotOnTheTestsClassPath() {
    assertThat(getClass().getClassLoader().getResource("org/mariadb/jdbc/Driver.class")).as("it must come from the jar's lib/").isNull();
  }

  @Test
  void itRunsFromAPluginFolderWithAndWithoutTls() throws Exception {
    Path plugins = Files.createTempDirectory("plugins");
    Files.copy(jar(), plugins.resolve(NAME));
    Engine engine = engine(plugins);
    engine.start();
    try {
      assertThat(engine.plugins().list()).extracting(p -> p.name()).contains(NAME);
      String settings = settings();
      engine.configure().putService("server", "plain", "mysql", JSON.readTree(settings + ",\"tls\":\"disable\"}"), null, true);
      engine.configure().putService("server", "unchecked", "mysql", JSON.readTree(settings + ",\"tls\":\"require\",\"skipTlsChecks\":true}"), null, true);
      engine.configure().putService("server", "checked", "mysql", JSON.readTree(settings + ",\"tls\":\"require\"}"), null, true);
      String sql = "SELECT (SELECT VARIABLE_VALUE FROM performance_schema.session_status WHERE VARIABLE_NAME = 'Ssl_cipher') AS cipher, VERSION() AS version";
      sql = "SHOW SESSION STATUS LIKE 'Ssl_cipher'";
      List<Node> nodes = new ArrayList<>();
      List<Connection> wires = new ArrayList<>();
      nodes.add(TestFlow.node("start", "test-start", Map.of("key", "go")));
      for (String s : List.of("plain", "unchecked", "checked")) {
        nodes.add(TestFlow.node(s, "mysql-query", Map.of("service", s, "sql", sql, "result", "first-row")));
        wires.add(TestFlow.wire("start", "out", s));
        for (String o : List.of("out", "error")) {
          nodes.add(TestFlow.node(s + "-" + o, "test-sink", Map.of("key", s + "-" + o)));
          wires.add(TestFlow.wire(s, o, s + "-" + o));
        }
      }
      String ns = engine.configure().draft().configuration().namespaces().getFirst().id();
      engine.configure().putFlow(new Flow("f", ns, "f", "", nodes, wires, List.of()));
      engine.configure().deploy("it");
      var host = TestFlow.start("go");
      host.emit("out", host.newMessage(JSON.readTree("{}")));
      assertThat(TestFlow.queue("plain-out").poll(30, TimeUnit.SECONDS).payload().get("Value").asString()).isEmpty();
      assertThat(TestFlow.queue("unchecked-out").poll(30, TimeUnit.SECONDS).payload().get("Value").asString()).isNotEmpty();
      assertThat(TestFlow.queue("checked-error").poll(30, TimeUnit.SECONDS).error().what()).contains("TLS: its certificate is not trusted");
    } finally {
      engine.shutdown(Duration.ofSeconds(5));
    }
  }

  // ------------------------------------------------------------------ unloading

  /**
   * The plugin replaced on a running engine, as an upgrade does: the old version's class loader is
   * collected (its pool closed, its threads ended, its unpacked driver deleted), and its
   * connections are gone from the database.
   */
  @Test
  void aReplacedVersionsClassLoaderIsCollectedAndItsPoolClosed() throws Exception {
    Path plugins = Files.createTempDirectory("plugins");
    Files.copy(jar(), plugins.resolve(NAME));
    Engine engine = engine(plugins);
    engine.start();
    try {
      engine.configure().putService("server", "db", "mysql", JSON.readTree(settings() + ",\"tls\":\"require\",\"skipTlsChecks\":true}"), null, true);
      List<Node> nodes = new ArrayList<>(List.of(
          TestFlow.node("start", "test-start", Map.of("key", "unload")),
          TestFlow.node("q", "mysql-query", Map.of("service", "db", "sql", "SELECT 41 + 1 AS answer", "result", "first-row")),
          TestFlow.node("q-out", "test-sink", Map.of("key", "unload-out")),
          TestFlow.node("q-error", "test-sink", Map.of("key", "unload-error"))));
      List<Connection> wires = List.of(TestFlow.wire("start", "out", "q"), TestFlow.wire("q", "out", "q-out"), TestFlow.wire("q", "error", "q-error"));
      String ns = engine.configure().draft().configuration().namespaces().getFirst().id();
      engine.configure().putFlow(new Flow("u", ns, "u", "", nodes, wires, List.of()));
      engine.configure().deploy("it");
      assertThat(ask(engine).payload().toString()).isEqualTo("{\"answer\":42}");
      assertThat(connections()).isEqualTo(1);
      assertThat(pluginDrivers()).as("the plugin's driver is not in DriverManager while it runs").isEmpty();
      WeakReference<ClassLoader> old = new WeakReference<>(loader(engine));
      List<Path> unpacked = unpackedLibs(old.get());
      assertThat(unpacked).as("the driver was unpacked from lib/ for the loader").hasSize(1);

      // the same jar again, as an upgrade: the node restarts on the new classes
      Path upgrade = Files.createTempDirectory("upgrade").resolve(NAME);
      Files.copy(jar(), upgrade);
      engine.plugins().install("it", upgrade);
      assertThat(ask(engine).payload().toString()).isEqualTo("{\"answer\":42}");
      assertThat(loader(engine)).isNotSameAs(old.get());
      assertThat(unpacked.getFirst()).as("the replaced version's unpacked driver is deleted").doesNotExist();

      for (int i = 0; i < 240 && old.get() != null; i++) {
        System.gc();
        Thread.sleep(250);
      }
      assertThat(pluginDrivers()).as("nor after it was replaced").isEmpty();
      assertThat(old.get()).as("the replaced version's class loader is collected").isNull();
      for (int i = 0; i < 40 && connections() > 1; i++) Thread.sleep(250);
      assertThat(connections()).as("only the new version's connection is open").isEqualTo(1);
    } finally {
      engine.shutdown(Duration.ofSeconds(5));
    }
    for (int i = 0; i < 40 && connections() > 0; i++) Thread.sleep(250);
    assertThat(connections()).as("a stopped server leaves no connection open").isZero();
    assertThat(pluginDrivers()).as("nor after the engine stopped").isEmpty();
  }

  /** The folders the loader unpacked the nested libraries into (its URLs outside the plugin jar). */
  static List<Path> unpackedLibs(ClassLoader loader) throws Exception {
    List<Path> out = new ArrayList<>();
    for (java.net.URL u : ((java.net.URLClassLoader) loader).getURLs()) {
      Path p = Path.of(u.toURI());
      if (!p.getFileName().toString().equals(NAME) && p.getFileName().toString().endsWith(".jar")) out.add(p);
    }
    return out;
  }

  /**
   * The plugin's drivers in DriverManager's own list (read directly: {@code getDrivers()} shows a
   * caller only the drivers its own class loader can see, so it would never show the plugin's).
   */
  static List<String> pluginDrivers() throws Exception {
    java.lang.reflect.Field f = java.sql.DriverManager.class.getDeclaredField("registeredDrivers");
    f.setAccessible(true);
    List<String> out = new ArrayList<>();
    for (Object info : (Iterable<?>) f.get(null)) {
      java.lang.reflect.Field d = info.getClass().getDeclaredField("driver");
      d.setAccessible(true);
      Class<?> c = d.get(info).getClass();
      // those of a plugin's class loader (the test's own helper loads the driver from its jar too)
      if (c.getClassLoader() != null && String.valueOf(c.getClassLoader().getName()).startsWith("plugin-")) out.add(c.getName());
    }
    return out;
  }

  static Engine engine(Path plugins) {
    return Engine.builder()
        .classPathNodeTypes(false)
        .pluginFolder(plugins)
        .nodeTypes(TestFlow.Start.class, TestFlow.Sink.class)
        .serviceCredentials(
            new ServiceCredentials() {
              @Override
              public String secret(String scope, String service, String field) {
                return field.equals("password") ? TestDb.PASSWORD : null;
              }

              @Override
              public String accessToken(String scope, String service) {
                return null;
              }
            })
        .build();
  }

  String settings() {
    return "{\"host\":\"127.0.0.1\",\"port\":" + server.port + ",\"database\":\"" + database + "\",\"user\":\"" + USER + "\"";
  }

  static Message ask(Engine engine) throws Exception {
    var host = TestFlow.start("unload");
    host.emit("out", host.newMessage(JSON.readTree("{}")));
    Message ok = TestFlow.queue("unload-out").poll(30, TimeUnit.SECONDS);
    assertThat(ok).as("error: %s", TestFlow.queue("unload-error").peek()).isNotNull();
    return ok;
  }

  /** The plugin's class loader in the engine (its internals: a test only). */
  static ClassLoader loader(Engine engine) throws Exception {
    Object plugins = engine.plugins();
    java.lang.reflect.Field coreField = plugins.getClass().getDeclaredField("core");
    coreField.setAccessible(true);
    Object core = coreField.get(plugins);
    java.lang.reflect.Field registryField = core.getClass().getDeclaredField("registry");
    registryField.setAccessible(true);
    Object registry = registryField.get(core);
    java.lang.reflect.Method plugin = registry.getClass().getDeclaredMethod("plugin", String.class);
    plugin.setAccessible(true);
    Object p = plugin.invoke(registry, NAME);
    java.lang.reflect.Method loader = p.getClass().getDeclaredMethod("loader");
    loader.setAccessible(true);
    return (ClassLoader) loader.invoke(p);
  }
}
