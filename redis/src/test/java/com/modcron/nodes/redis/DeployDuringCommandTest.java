// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.redis;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.Engine;
import com.modcron.engine.EngineLimits;
import com.modcron.engine.configuration.Connection;
import com.modcron.engine.configuration.Flow;
import com.modcron.engine.configuration.Node;
import com.modcron.node.Message;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.Protocol;

/**
 * A deploy that replaces the node while a command runs. A request that ends within the stop wait
 * keeps its result, and a write is carried out once. Past the stop wait the message ends in words at
 * the error output, never as a crash, and a write is never sent a second time.
 */
class DeployDuringCommandTest {
  @RegisterExtension static final TestRedis REDIS = TestRedis.ownServer();

  /** How long the server holds writing commands before it carries them out. */
  private static final int HOLD_MILLIS = 4000;

  private static final Map<String, Object> INCR = Map.of("operation", "incr", "key", "counter");

  @Test
  void aWriteThatEndsWithinTheStopWaitIsDeliveredAndCarriedOutOnce() throws Exception {
    long before = counter();
    delivered(replacedWhile(REDIS.port(), DeployDuringCommandTest::hold, DeployDuringCommandTest::untilHeld, Duration.ofSeconds(30)));
    assertThat(counter() - before).isEqualTo(1);
  }

  @Test
  void aWritePastTheStopWaitEndsInWordsAndIsCarriedOutAtMostOnce() throws Exception {
    long before = counter();
    cut(replacedWhile(REDIS.port(), DeployDuringCommandTest::hold, DeployDuringCommandTest::untilHeld, Duration.ofSeconds(1)));
    // the message's words leave open whether it was carried out
    assertThat(counter() - before).as("carried out at most once").isBetween(0L, 1L);
  }

  /** Redis does not say how often it was sent a command it did not carry out; the stand-in does. */
  @Test
  void aWritePastTheStopWaitIsNeverSentASecondTime() throws Exception {
    try (var s = new StandIn(StandIn.Then.GO_SILENT)) {
      cut(replacedWhile(s.port(), () -> {}, () -> untilSent(s), Duration.ofSeconds(1)));
      assertThat(s.commands).containsExactly("INCRBY counter 1");
    }
  }

  private static void untilSent(StandIn s) throws InterruptedException {
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
    while (s.commands.isEmpty()) {
      assertThat(System.nanoTime()).as("the command reached the stand-in").isLessThan(end);
      Thread.sleep(20);
    }
  }

  private static long counter() {
    try (Jedis j = REDIS.jedis()) {
      String n = j.get("counter");
      return n == null ? 0 : Long.parseLong(n);
    }
  }

  /** Holds every writing command for a while; others, as a connection's first ones, are answered. */
  private static void hold() {
    try (Jedis j = REDIS.jedis()) {
      j.sendCommand(Protocol.Command.CLIENT, "PAUSE", String.valueOf(HOLD_MILLIS), "WRITE");
    }
  }

  /** Waits until the server holds the node's command: its connection has the blocked flag. */
  private static void untilHeld() throws InterruptedException {
    long end = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(HOLD_MILLIS);
    try (Jedis j = REDIS.jedis()) {
      while (j.clientList().lines().noneMatch(l -> l.contains("name=" + Wire.NAME + " ") && l.matches(".* flags=\\w*b\\w* .*"))) {
        assertThat(System.nanoTime()).as("the server holds the node's command").isLessThan(end);
        Thread.sleep(20);
      }
    }
  }

  /** What left the replaced node: the message at its output or at its error output, the other null. */
  private record Ended(Message out, Message error) {}

  private static void delivered(Ended e) {
    assertThat(e.error()).as("the error output").isNull();
    assertThat(e.out()).as("the result").isNotNull();
  }

  private static void cut(Ended e) {
    assertThat(e.out()).as("nothing was sent on").isNull();
    assertThat(e.error()).as("the message at the error output").isNotNull();
    assertThat(e.error().error().what()).startsWith("interrupted: the node was stopped while handling this message");
    assertThat(e.error().error().crash()).isFalse();
  }

  private interface Step {
    void run() throws Exception;
  }

  /** Sends one message, replaces the node by a deploy once its request is held, and collects what left it. */
  private static Ended replacedWhile(int port, Step hold, Step untilHeld, Duration stopWait) throws Exception {
    String key = "stop" + System.nanoTime();
    Engine engine = Engine.builder()
        .limits(EngineLimits.DEFAULTS.withBusyNodeAtDeploy(stopWait))
        .classPathNodeTypes(false)
        .nodeTypes(TestFlow.Start.class, TestFlow.Sink.class, RedisNode.class, RedisService.class)
        .build();
    engine.start();
    try {
      engine.configure().putService("server", "db", "redis", TestFlow.JSON.readTree("{\"host\":\"127.0.0.1\",\"port\":" + port + ",\"database\":" + REDIS.database() + ",\"tls\":\"disable\"}"), null, true);
      deploy(engine, key, INCR, 30);
      var host = TestFlow.start(key);
      hold.run();
      host.emit("out", host.newMessage(TestFlow.JSON.readTree("{}")));
      untilHeld.run();
      deploy(engine, key, INCR, 31); // a changed node: the old one is stopped
      Message out = TestFlow.queue(key + "-out").poll(2, TimeUnit.SECONDS);
      Message error = TestFlow.queue(key + "-error").poll(out == null ? 20 : 1, TimeUnit.SECONDS);
      // past the hold: a late answer, or a second request, would show by now
      Message more = TestFlow.queue(key + "-out").poll(HOLD_MILLIS + 1000, TimeUnit.MILLISECONDS);
      assertThat(out != null && more != null).as("sent on twice").isFalse();
      return new Ended(out != null ? out : more, error);
    } finally {
      engine.shutdown(Duration.ofSeconds(5));
    }
  }

  private static void deploy(Engine engine, String key, Map<String, Object> config, int timeLimit) throws Exception {
    Map<String, Object> c = new java.util.HashMap<>(config);
    c.put("service", "db");
    c.put("timeLimitSeconds", timeLimit);
    List<Node> nodes = List.of(
        TestFlow.node("start", "test-start", Map.of("key", key)),
        TestFlow.node("q", "redis", c),
        TestFlow.node("out", "test-sink", Map.of("key", key + "-out")),
        TestFlow.node("err", "test-sink", Map.of("key", key + "-error")));
    List<Connection> wires = List.of(TestFlow.wire("start", "out", "q"), TestFlow.wire("q", "out", "out"), TestFlow.wire("q", "error", "err"));
    String ns = engine.configure().draft().configuration().namespaces().getFirst().id();
    engine.configure().putFlow(new Flow("f", ns, "f", "", nodes, wires, List.of()));
    engine.configure().deploy("test");
  }
}
