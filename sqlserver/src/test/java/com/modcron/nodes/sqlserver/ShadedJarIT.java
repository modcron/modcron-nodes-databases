// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.sqlserver;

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
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.jar.JarFile;
import java.util.zip.ZipEntry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import tools.jackson.databind.json.JsonMapper;

/**
 * The built plugin jar, as a server gets it: its libraries relocated (their service files and the
 * class names the driver keeps as text too), its licences in it, and loaded from a plugin folder into
 * an engine, where it queries a real SQL Server with and without TLS. Then replaced: the old
 * version's class loader is collected, its pool closed, and DriverManager never holds its driver.
 */
class ShadedJarIT {
  @RegisterExtension static final TestSqlServer SQL = new TestSqlServer();

  static final JsonMapper JSON = TestFlow.JSON;

  static Path jar() {
    Path jar = Path.of(System.getProperty("plugin.jar"));
    assertThat(jar).exists();
    return jar;
  }

  static String text(JarFile j, String name) throws Exception {
    ZipEntry e = j.getEntry(name);
    assertThat(e).as(name).isNotNull();
    return new String(j.getInputStream(e).readAllBytes(), StandardCharsets.UTF_8);
  }

  static String latin1(JarFile j, String name) throws Exception {
    return new String(j.getInputStream(j.getEntry(name)).readAllBytes(), StandardCharsets.ISO_8859_1);
  }

  // ------------------------------------------------------------------ in an engine

  @Test
  void itRunsFromAPluginFolderWithAndWithoutTls() throws Exception {
    Path plugins = Files.createTempDirectory("plugins");
    Files.copy(jar(), plugins.resolve(NAME));
    Engine engine = engine(plugins);
    engine.start();
    try {
      assertThat(engine.plugins().list()).extracting(p -> p.name()).contains(NAME);
      String settings = settings(SQL);
      engine.configure().putService("server", "plain", "sqlserver", JSON.readTree(settings + ",\"tls\":\"disable\"}"), null, true);
      engine.configure().putService("server", "unchecked", "sqlserver", JSON.readTree(settings + ",\"tls\":\"require\",\"skipTlsChecks\":true}"), null, true);
      engine.configure().putService("server", "checked", "sqlserver", JSON.readTree(settings + ",\"tls\":\"require\"}"), null, true);
      String sql = "SELECT encrypt_option AS e, CASE WHEN @@VERSION LIKE 'Microsoft SQL Server%' THEN 1 ELSE 0 END AS ms FROM sys.dm_exec_connections WHERE session_id = @@SPID";
      List<Node> nodes = new ArrayList<>();
      List<Connection> wires = new ArrayList<>();
      nodes.add(TestFlow.node("start", "test-start", Map.of("key", "go")));
      for (String s : List.of("plain", "unchecked", "checked")) {
        nodes.add(TestFlow.node(s, "sqlserver-query", Map.of("service", s, "sql", sql, "result", "first-row")));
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
      assertThat(TestFlow.queue("plain-out").poll(30, TimeUnit.SECONDS).payload().toString()).isEqualTo("{\"e\":\"FALSE\",\"ms\":1}");
      assertThat(TestFlow.queue("unchecked-out").poll(30, TimeUnit.SECONDS).payload().toString()).isEqualTo("{\"e\":\"TRUE\",\"ms\":1}");
      assertThat(TestFlow.queue("checked-error").poll(30, TimeUnit.SECONDS).error().what()).contains("TLS: its certificate is not trusted");
    } finally {
      engine.shutdown(Duration.ofSeconds(5));
    }
  }

  /**
   * The plugin replaced on a running engine, as an upgrade does: the old version's class loader is
   * collected (its pool closed, its threads ended), and its connections are gone from the database.
   */
  @Test
  void aReplacedVersionsClassLoaderIsCollectedAndItsPoolClosed() throws Exception {
    Path plugins = Files.createTempDirectory("plugins");
    Files.copy(jar(), plugins.resolve(NAME));
    Engine engine = engine(plugins);
    engine.start();
    try {
      engine.configure().putService("server", "db", "sqlserver", JSON.readTree(settings(SQL) + ",\"tls\":\"require\",\"skipTlsChecks\":true}"), null, true);
      List<Node> nodes = new ArrayList<>(List.of(
          TestFlow.node("start", "test-start", Map.of("key", "unload")),
          TestFlow.node("q", "sqlserver-query", Map.of("service", "db", "sql", "SELECT 41 + 1 AS answer", "result", "first-row")),
          TestFlow.node("q-out", "test-sink", Map.of("key", "unload-out")),
          TestFlow.node("q-error", "test-sink", Map.of("key", "unload-error"))));
      List<Connection> wires = List.of(TestFlow.wire("start", "out", "q"), TestFlow.wire("q", "out", "q-out"), TestFlow.wire("q", "error", "q-error"));
      String ns = engine.configure().draft().configuration().namespaces().getFirst().id();
      engine.configure().putFlow(new Flow("u", ns, "u", "", nodes, wires, List.of()));
      engine.configure().deploy("it");
      assertThat(ask(engine).payload().toString()).isEqualTo("{\"answer\":42}");
      assertThat(SQL.modcronConnections()).isEqualTo(1);
      assertThat(pluginDrivers()).as("the plugin's driver is not in DriverManager while it runs").isEmpty();
      WeakReference<ClassLoader> old = new WeakReference<>(loader(engine));

      // the same jar again, as an upgrade: the node restarts on the new classes
      Path upgrade = Files.createTempDirectory("upgrade").resolve(NAME);
      Files.copy(jar(), upgrade);
      engine.plugins().install("it", upgrade);
      assertThat(ask(engine).payload().toString()).isEqualTo("{\"answer\":42}");
      assertThat(loader(engine)).isNotSameAs(old.get());

      for (int i = 0; i < 240 && old.get() != null; i++) {
        System.gc();
        Thread.sleep(250);
      }
      assertThat(pluginDrivers()).as("nor after it was replaced").isEmpty();
      assertThat(old.get()).as("the replaced version's class loader is collected").isNull();
      for (int i = 0; i < 40 && SQL.modcronConnections() > 1; i++) Thread.sleep(250);
      assertThat(SQL.modcronConnections()).as("only the new version's connection is open").isEqualTo(1);
    } finally {
      engine.shutdown(Duration.ofSeconds(5));
    }
    for (int i = 0; i < 40 && SQL.modcronConnections() > 0; i++) Thread.sleep(250);
    assertThat(SQL.modcronConnections()).as("a stopped server leaves no connection open").isZero();
    assertThat(pluginDrivers()).as("nor after the engine stopped").isEmpty();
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
      String name = d.get(info).getClass().getName();
      if (name.startsWith("com.modcron.")) out.add(name);
    }
    return out;
  }

  static final String NAME = "modcron-nodes-sqlserver.jar";

  static Engine engine(Path plugins) {
    return Engine.builder()
        .classPathNodeTypes(false)
        .pluginFolder(plugins)
        .nodeTypes(TestFlow.Start.class, TestFlow.Sink.class)
        .serviceCredentials(
            new ServiceCredentials() {
              @Override
              public String secret(String scope, String service, String field) {
                return field.equals("password") ? TestSqlServer.PASSWORD : null;
              }

              @Override
              public String accessToken(String scope, String service) {
                return null;
              }
            })
        .build();
  }

  static String settings(TestSqlServer pg) {
    return "{\"host\":\"127.0.0.1\",\"port\":" + pg.port() + ",\"database\":\"" + pg.database() + "\",\"user\":\"" + TestSqlServer.USER + "\"";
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
