// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.redis;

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
 * The built plugin jar, as a server gets it: its descriptor and licence in it, nothing else bundled,
 * and loaded from a plugin folder into an engine, where it talks to a real Redis. Then replaced: the
 * old version's class loader is collected and its connections are gone.
 */
class PluginJarIT {
  @RegisterExtension static final TestRedis REDIS = new TestRedis();

  static final JsonMapper JSON = TestFlow.JSON;
  static final String NAME = "modcron-nodes-redis.jar";

  static Path jar() {
    Path jar = Path.of(System.getProperty("plugin.jar"));
    assertThat(jar).exists();
    return jar;
  }

  @Test
  void theJarHoldsTheDescriptorTheLicenceAndNoLibrary() throws Exception {
    try (JarFile j = new JarFile(jar().toFile())) {
      List<String> names = j.stream().map(ZipEntry::getName).toList();
      assertThat(names).contains("META-INF/LICENSE", "META-INF/NOTICE", "META-INF/modcron/node-types", "META-INF/modcron/node-api-version");
      assertThat(names).filteredOn(n -> n.endsWith(".class")).allMatch(n -> n.startsWith("com/modcron/nodes/redis/"));
      assertThat(text(j, "META-INF/LICENSE")).startsWith("\n                                 Apache License").contains("Version 2.0");
      assertThat(text(j, "META-INF/NOTICE")).contains("modcron-nodes-redis");
      assertThat(text(j, "META-INF/modcron/node-types")).contains("com.modcron.nodes.redis.RedisNode").contains("com.modcron.nodes.redis.RedisIn");
      var main = j.getManifest().getMainAttributes();
      assertThat(main.getValue("Modcron-Plugin-Id")).isEqualTo("modcron-nodes-redis");
      assertThat(main.getValue("Modcron-Node-API-Version")).as("the processor writes the Node API version, not the manifest").isNull();
    }
  }

  static String text(JarFile j, String name) throws Exception {
    ZipEntry e = j.getEntry(name);
    assertThat(e).as(name).isNotNull();
    return new String(j.getInputStream(e).readAllBytes(), StandardCharsets.UTF_8);
  }

  @Test
  void itRunsFromAPluginFolderAndReceives() throws Exception {
    Path plugins = Files.createTempDirectory("plugins");
    Files.copy(jar(), plugins.resolve(NAME));
    Engine engine = engine(plugins);
    engine.start();
    try {
      assertThat(engine.plugins().list()).extracting(p -> p.name()).contains(NAME);
      engine.configure().putService("server", "r", "redis", JSON.readTree(settings()), null, true);
      List<Node> nodes = new ArrayList<>(List.of(
          TestFlow.node("start", "test-start", Map.of("key", "go")),
          TestFlow.node("set", "redis", Map.of("service", "r", "operation", "set", "key", "it:{{payload.id}}", "value", "payload.name", "resultPath", "payload.stored")),
          TestFlow.node("get", "redis", Map.of("service", "r", "operation", "get", "key", "it:{{payload.id}}", "resultPath", "payload.read")),
          TestFlow.node("in", "redis-in", Map.of("service", "r", "channels", List.of("it-channel"))),
          TestFlow.node("pub", "redis", Map.of("service", "r", "operation", "publish", "channel", "it-channel", "value", "payload.read", "resultPath", "payload.receivers")),
          TestFlow.node("done", "test-sink", Map.of("key", "it-done")),
          TestFlow.node("heard", "test-sink", Map.of("key", "it-heard")),
          TestFlow.node("errors", "test-sink", Map.of("key", "it-error"))));
      List<Connection> wires = List.of(
          TestFlow.wire("start", "out", "set"), TestFlow.wire("set", "out", "get"), TestFlow.wire("get", "out", "pub"), TestFlow.wire("pub", "out", "done"),
          TestFlow.wire("in", "out", "heard"), TestFlow.wire("set", "error", "errors"), TestFlow.wire("get", "error", "errors"), TestFlow.wire("pub", "error", "errors"));
      String ns = engine.configure().draft().configuration().namespaces().getFirst().id();
      engine.configure().putFlow(new Flow("f", ns, "f", "", nodes, wires, List.of()));
      engine.configure().deploy("it");
      for (int i = 0; i < 100 && REDIS.modcronConnections() < 1; i++) Thread.sleep(50);
      Thread.sleep(500); // Redis In has subscribed
      var host = TestFlow.start("go");
      host.emit("out", host.newMessage(JSON.readTree("{\"id\": 5, \"name\": \"from the jar\"}")));
      Message done = TestFlow.queue("it-done").poll(30, TimeUnit.SECONDS);
      assertThat(done).as("error: %s", TestFlow.queue("it-error").peek()).isNotNull();
      assertThat(done.payload().get("read").asString()).isEqualTo("from the jar");
      assertThat(done.payload().get("receivers").asInt()).isEqualTo(1);
      assertThat(TestFlow.queue("it-heard").poll(30, TimeUnit.SECONDS).payload().toString()).isEqualTo("{\"channel\":\"it-channel\",\"pattern\":null,\"payload\":\"from the jar\"}");
    } finally {
      engine.shutdown(Duration.ofSeconds(5));
    }
  }

  /**
   * The plugin replaced on a running engine, as an upgrade does: the old version's class loader is
   * collected (its pool closed, its threads ended), and its connections are gone from the server.
   */
  @Test
  void aReplacedVersionsClassLoaderIsCollectedAndItsConnectionsClosed() throws Exception {
    Path plugins = Files.createTempDirectory("plugins");
    Files.copy(jar(), plugins.resolve(NAME));
    Engine engine = engine(plugins);
    engine.start();
    try {
      engine.configure().putService("server", "r", "redis", JSON.readTree(settings()), null, true);
      List<Node> nodes = new ArrayList<>(List.of(
          TestFlow.node("start", "test-start", Map.of("key", "unload")),
          TestFlow.node("q", "redis", Map.of("service", "r", "operation", "incr", "key", "unload-counter")),
          TestFlow.node("in", "redis-in", Map.of("service", "r", "channels", List.of("unload"))),
          TestFlow.node("q-out", "test-sink", Map.of("key", "unload-out")),
          TestFlow.node("q-error", "test-sink", Map.of("key", "unload-error"))));
      List<Connection> wires = List.of(TestFlow.wire("start", "out", "q"), TestFlow.wire("q", "out", "q-out"), TestFlow.wire("q", "error", "q-error"));
      String ns = engine.configure().draft().configuration().namespaces().getFirst().id();
      engine.configure().putFlow(new Flow("u", ns, "u", "", nodes, wires, List.of()));
      engine.configure().deploy("it");
      assertThat(ask(engine).payload().asInt()).isEqualTo(1);
      for (int i = 0; i < 100 && REDIS.modcronConnections() < 2; i++) Thread.sleep(50);
      assertThat(REDIS.modcronConnections()).as("the pool's and Redis In's own").isEqualTo(2);
      WeakReference<ClassLoader> old = new WeakReference<>(loader(engine));

      // the same jar again, as an upgrade: the nodes restart on the new classes
      Path upgrade = Files.createTempDirectory("upgrade").resolve(NAME);
      Files.copy(jar(), upgrade);
      engine.plugins().install("it", upgrade);
      assertThat(ask(engine).payload().asInt()).isEqualTo(2);
      assertThat(loader(engine)).isNotSameAs(old.get());

      for (int i = 0; i < 240 && old.get() != null; i++) {
        System.gc();
        Thread.sleep(250);
      }
      assertThat(old.get()).as("the replaced version's class loader is collected").isNull();
      for (int i = 0; i < 40 && REDIS.modcronConnections() > 2; i++) Thread.sleep(250);
      assertThat(REDIS.modcronConnections()).as("only the new version's connections are open").isEqualTo(2);
    } finally {
      engine.shutdown(Duration.ofSeconds(5));
    }
    for (int i = 0; i < 40 && REDIS.modcronConnections() > 0; i++) Thread.sleep(250);
    assertThat(REDIS.modcronConnections()).as("a stopped server leaves no connection open").isZero();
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
                return null;
              }

              @Override
              public String accessToken(String scope, String service) {
                return null;
              }
            })
        .build();
  }

  static String settings() {
    return "{\"host\":\"127.0.0.1\",\"port\":" + REDIS.port() + ",\"database\":" + REDIS.database() + "}";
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
