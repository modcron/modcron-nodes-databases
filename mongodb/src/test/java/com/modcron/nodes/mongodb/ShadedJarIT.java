// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.mongodb;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.Engine;
import com.modcron.engine.configuration.Connection;
import com.modcron.engine.configuration.Flow;
import com.modcron.engine.configuration.Node;
import com.modcron.node.Message;
import java.lang.ref.WeakReference;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.jar.JarFile;
import java.util.zip.ZipEntry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import tools.jackson.databind.json.JsonMapper;

/**
 * The built plugin jar, as a server gets it: its libraries relocated, its licences in it, and loaded
 * from a plugin folder into an engine, where it finds, inserts and watches a real mongod. Then
 * replaced: the old version's class loader is collected, which it cannot be while a client of its
 * own is still open or its monitor threads still run.
 */
class ShadedJarIT {
  @RegisterExtension static final TestMongo MONGO = new TestMongo();

  static final JsonMapper JSON = TestFlow.JSON;
  static final String SHADED = "com/modcron/mongodb/shaded/";
  static final String NAME = "modcron-nodes-mongodb.jar";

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

  // ------------------------------------------------------------------ in an engine

  static Engine engine(Path plugins, Path data) {
    return Engine.builder().classPathNodeTypes(false).pluginFolder(plugins).pluginData(data).nodeTypes(TestFlow.Start.class, TestFlow.Sink.class).build();
  }

  static String settings() {
    return "{\"host\":\"127.0.0.1\",\"port\":" + MONGO.port() + ",\"replicaSet\":\"rs0\",\"database\":\"" + MONGO.database() + "\"}";
  }

  /** Deploys start → mongodb (the config) → sinks "out" and "error", and the change stream's sink. */
  static void deploy(Engine engine, String key, Map<String, Object> config) throws Exception {
    List<Node> nodes = new ArrayList<>(List.of(
        TestFlow.node("start", "test-start", Map.of("key", key)),
        TestFlow.node("q", "mongodb", config),
        TestFlow.node("q-out", "test-sink", Map.of("key", key + "-out")),
        TestFlow.node("q-error", "test-sink", Map.of("key", key + "-error")),
        TestFlow.node("w", "mongodb-in", Map.of("service", "db", "collection", "watched")),
        TestFlow.node("w-out", "test-sink", Map.of("key", key + "-watch"))));
    List<Connection> wires = List.of(TestFlow.wire("start", "out", "q"), TestFlow.wire("q", "out", "q-out"), TestFlow.wire("q", "error", "q-error"), TestFlow.wire("w", "out", "w-out"));
    String ns = engine.configure().draft().configuration().namespaces().getFirst().id();
    engine.configure().putFlow(new Flow(key, ns, key, "", nodes, wires, List.of()));
    engine.configure().deploy("it");
  }

  static Message ask(String key, String payload) throws Exception {
    var host = TestFlow.start(key);
    host.emit("out", host.newMessage(JSON.readTree(payload)));
    Message ok = TestFlow.queue(key + "-out").poll(60, TimeUnit.SECONDS);
    assertThat(ok).as("error: %s", TestFlow.queue(key + "-error").peek() == null ? null : TestFlow.queue(key + "-error").peek().error().what()).isNotNull();
    return ok;
  }

  @Test
  void itRunsFromAPluginFolderWithItsNodesAndItsChangeStream() throws Exception {
    Path plugins = Files.createTempDirectory("plugins");
    Files.copy(jar(), plugins.resolve(NAME));
    Engine engine = engine(plugins, Files.createTempDirectory("data"));
    engine.start();
    try {
      assertThat(engine.plugins().list()).extracting(p -> p.name()).contains(NAME);
      engine.configure().putService("server", "db", "mongodb", JSON.readTree(settings()), null, true);
      deploy(engine, "run", Map.of("service", "db", "collection", "docs", "operation", "insert-one"));
      Thread.sleep(2000); // the stream is open
      assertThat(ask("run", "{\"a\": {\"$numberLong\": \"7\"}}").payload().get("insertedId").get("$oid").asString()).hasSize(24);
      Message change = TestFlow.queue("run-watch").poll(1, TimeUnit.SECONDS);
      assertThat(change).as("a change of another collection is not seen").isNull();
      MONGO.insert("watched", "{_id: 5}");
      Message got = TestFlow.queue("run-watch").poll(60, TimeUnit.SECONDS);
      assertThat(got).isNotNull();
      assertThat(got.payload().get("operationType").asString()).isEqualTo("insert");
      assertThat(MONGO.all("docs").getFirst().get("a")).isEqualTo(7L);
    } finally {
      engine.shutdown(Duration.ofSeconds(5));
    }
  }

  // ------------------------------------------------------------------ unloading

  /** The plugin replaced on a running engine, as an upgrade does: the old version's class loader is collected. */
  @Test
  void aReplacedVersionsClassLoaderIsCollectedAndItsClientsClosed() throws Exception {
    Path plugins = Files.createTempDirectory("plugins");
    Files.copy(jar(), plugins.resolve(NAME));
    Engine engine = engine(plugins, Files.createTempDirectory("data"));
    engine.start();
    try {
      engine.configure().putService("server", "db", "mongodb", JSON.readTree(settings()), null, true);
      deploy(engine, "unload", Map.of("service", "db", "collection", "answers", "operation", "insert-one"));
      assertThat(ask("unload", "{\"n\": 42}").payload().get("acknowledged").asBoolean()).isTrue();
      int withTwoClients = serverConnections();
      assertThat(withTwoClients).isPositive();
      WeakReference<ClassLoader> old = new WeakReference<>(loader(engine));

      // the same jar again, as an upgrade: the nodes restart on the new classes
      Path upgrade = Files.createTempDirectory("upgrade").resolve(NAME);
      Files.copy(jar(), upgrade);
      engine.plugins().install("it", upgrade);
      assertThat(ask("unload", "{\"n\": 43}").payload().get("acknowledged").asBoolean()).isTrue();
      assertThat(loader(engine)).isNotSameAs(old.get());

      for (int i = 0; i < 240 && old.get() != null; i++) {
        System.gc();
        Thread.sleep(250);
      }
      assertThat(old.get()).as("the replaced version's class loader is collected").isNull();
      assertThat(MONGO.count("answers")).isEqualTo(2);
    } finally {
      engine.shutdown(Duration.ofSeconds(5));
    }
    assertThat(clientThreads()).as("a stopped server leaves no monitor thread of the plugin's clients").isZero();
  }

  /** Threads of MongoDB clients that belong to the relocated driver (the test's own client uses the plain one). */
  static long clientThreads() throws Exception {
    for (int i = 0; i < 80; i++) {
      long n = Thread.getAllStackTraces().entrySet().stream()
          .filter(e -> Arrays.stream(e.getValue()).anyMatch(f -> f.getClassName().startsWith("com.modcron.mongodb.shaded.")))
          .count();
      if (n == 0) return 0;
      Thread.sleep(250);
    }
    return Thread.getAllStackTraces().entrySet().stream()
        .filter(e -> Arrays.stream(e.getValue()).anyMatch(f -> f.getClassName().startsWith("com.modcron.mongodb.shaded.")))
        .count();
  }

  static int serverConnections() {
    try (var c = MONGO.client()) {
      return c.getDatabase("admin").runCommand(new org.bson.Document("serverStatus", 1)).get("connections", org.bson.Document.class).getInteger("current");
    }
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
