// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.mongodb;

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
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/**
 * A deploy that replaces the node while an operation runs. A request that ends within the stop wait
 * keeps its result, and a write is carried out once. Past the stop wait the message ends in words at
 * the error output, never as a crash, and a write is never sent a second time.
 */
class DeployDuringOperationTest {
  @RegisterExtension static final TestMongo MONGO = TestMongo.ownServer();

  /** How long the server holds the command before it carries it out. */
  private static final int HOLD_MILLIS = 4000;

  private static final Map<String, Object> INSERT = Map.of("collection", "changed", "operation", "insert-one", "documentsPath", "payload");

  private static final Map<String, Object> FIND = Map.of("collection", "read", "operation", "find", "filter", "{}");

  @Test
  void aReadThatEndsWithinTheStopWaitIsDelivered() throws Exception {
    delivered(replacedWhile("find", FIND, "{}", Duration.ofSeconds(30)));
  }

  @Test
  void aWriteThatEndsWithinTheStopWaitIsCarriedOutOnce() throws Exception {
    long before = MONGO.count("changed");
    delivered(replacedWhile("insert", INSERT, "{\"n\": 1}", Duration.ofSeconds(30)));
    assertThat(MONGO.count("changed") - before).isEqualTo(1);
    assertThat(sent).as("inserts the server was sent").isEqualTo(1);
  }

  @Test
  void aReadPastTheStopWaitEndsInWordsNotACrash() throws Exception {
    cut(replacedWhile("find", FIND, "{}", Duration.ofSeconds(1)));
  }

  @Test
  void aWritePastTheStopWaitIsNeverSentASecondTime() throws Exception {
    long before = MONGO.count("changed");
    cut(replacedWhile("insert", INSERT, "{\"n\": 1}", Duration.ofSeconds(1)));
    assertThat(sent).as("inserts the server was sent").isEqualTo(1);
    // the message's words leave open whether it was carried out
    assertThat(MONGO.count("changed") - before).as("carried out at most once").isBetween(0L, 1L);
  }

  /** How many commands the server held, so was sent, in the last {@link #replacedWhile}. */
  private static int sent;

  /** Holds each such command in the server for a while, and returns how many it has held so far. */
  private static int hold(String command) {
    try (var c = MONGO.client()) {
      return c.getDatabase("admin")
          .runCommand(new Document("configureFailPoint", "failCommand")
              .append("mode", "alwaysOn")
              .append("data", new Document("failCommands", List.of(command)).append("blockConnection", true).append("blockTimeMS", HOLD_MILLIS)))
          .getInteger("count");
    }
  }

  /** Holds no more commands, and returns how many the server has held so far. */
  private static int release() {
    try (var c = MONGO.client()) {
      return c.getDatabase("admin").runCommand(new Document("configureFailPoint", "failCommand").append("mode", "off")).getInteger("count");
    }
  }

  private static void untilHeld(int before) {
    try (var c = MONGO.client()) {
      c.getDatabase("admin").runCommand(new Document("waitForFailPoint", "failCommand").append("timesEntered", before + 1).append("maxTimeMS", 20_000));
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

  /** Sends one message, replaces the node by a deploy once its request is held, and collects what left it. */
  private static Ended replacedWhile(String command, Map<String, Object> config, String payload, Duration stopWait) throws Exception {
    String key = "stop" + System.nanoTime();
    Engine engine = Engine.builder()
        .limits(EngineLimits.DEFAULTS.withBusyNodeAtDeploy(stopWait))
        .classPathNodeTypes(false)
        .nodeTypes(TestFlow.Start.class, TestFlow.Sink.class, MongodbNode.class, MongodbService.class)
        .build();
    engine.start();
    try {
      engine.configure().putService("server", "db", "mongodb", TestFlow.JSON.readTree("{\"host\":\"127.0.0.1\",\"port\":" + MONGO.port() + ",\"replicaSet\":\"rs0\",\"database\":\"" + MONGO.database() + "\"}"), null, true);
      deploy(engine, key, config, 30);
      var host = TestFlow.start(key);
      int before = hold(command);
      sent = -1;
      host.emit("out", host.newMessage(TestFlow.JSON.readTree(payload)));
      untilHeld(before);
      deploy(engine, key, config, 31); // a changed node: the old one is stopped
      Message out = TestFlow.queue(key + "-out").poll(2, TimeUnit.SECONDS);
      Message error = TestFlow.queue(key + "-error").poll(out == null ? 20 : 1, TimeUnit.SECONDS);
      // past the hold: a late answer, or a second request, would show by now
      Message more = TestFlow.queue(key + "-out").poll(HOLD_MILLIS + 1000, TimeUnit.MILLISECONDS);
      assertThat(out != null && more != null).as("sent on twice").isFalse();
      sent = release() - before;
      return new Ended(out != null ? out : more, error);
    } finally {
      release();
      engine.shutdown(Duration.ofSeconds(5));
    }
  }

  private static void deploy(Engine engine, String key, Map<String, Object> config, int timeLimit) throws Exception {
    Map<String, Object> c = new java.util.HashMap<>(config);
    c.put("service", "db");
    c.put("timeLimitSeconds", timeLimit);
    List<Node> nodes = List.of(
        TestFlow.node("start", "test-start", Map.of("key", key)),
        TestFlow.node("q", "mongodb", c),
        TestFlow.node("out", "test-sink", Map.of("key", key + "-out")),
        TestFlow.node("err", "test-sink", Map.of("key", key + "-error")));
    List<Connection> wires = List.of(TestFlow.wire("start", "out", "q"), TestFlow.wire("q", "out", "out"), TestFlow.wire("q", "error", "err"));
    String ns = engine.configure().draft().configuration().namespaces().getFirst().id();
    engine.configure().putFlow(new Flow("f", ns, "f", "", nodes, wires, List.of()));
    engine.configure().deploy("test");
  }
}
