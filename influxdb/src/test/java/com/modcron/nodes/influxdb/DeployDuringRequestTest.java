// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.influxdb;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.kit.testing.FakeService.Answer;
import com.modcron.engine.Engine;
import com.modcron.engine.EngineLimits;
import com.modcron.engine.configuration.Connection;
import com.modcron.engine.configuration.Flow;
import com.modcron.engine.configuration.Node;
import com.modcron.engine.spi.ServiceCredentials;
import com.modcron.node.Message;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * A deploy that replaces the node while InfluxDB (a stand-in, which can be slow on demand) answers. A request that ends within the stop wait
 * keeps its result, and a write is carried out once. Past the stop wait the message ends in words at
 * the error output, never as a crash, and a write is never sent a second time.
 */
class DeployDuringRequestTest {
  /** How long the stand-in waits with its answer. */
  private static final int HOLD_MILLIS = 4000;

  private static final String QUERY = "/api/v2/query";
  private static final String WRITE = "/api/v2/write";

  private static final Map<String, Object> READ = Map.of("query", "from(bucket: \"metrics\") |> range(start: -1h)");

  private static final Map<String, Object> POINT = Map.of("measurement", "temperature", "fields", List.of(Map.of("name", "celsius")));

  FakeInflux influx;

  @BeforeEach
  void up() throws Exception {
    influx = FakeInflux.start();
    influx.fake.override("POST", QUERY, s -> held(Answer.status(200, ",result,table,_value\r\n,_result,0,21.5\r\n").header("Content-Type", "text/csv")));
    influx.fake.override("POST", WRITE, s -> held(Answer.status(204, "")));
  }

  /** In real time: {@link Answer#after} waits on the stand-in's own clock, and the stop wait does not. */
  private static Answer held(Answer a) {
    try {
      Thread.sleep(HOLD_MILLIS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt(); // the stand-in is being closed
    }
    return a;
  }

  @AfterEach
  void down() {
    influx.close();
  }

  @Test
  void aQueryThatEndsWithinTheStopWaitIsDelivered() throws Exception {
    delivered(replacedWhile("influxdb-query", READ, "{}", Duration.ofSeconds(30)));
  }

  @Test
  void aWriteThatEndsWithinTheStopWaitIsDeliveredAndSentOnce() throws Exception {
    delivered(replacedWhile("influxdb-write", POINT, "{\"celsius\": 21.5}", Duration.ofSeconds(30)));
    assertThat(influx.fake.seen("POST", WRITE)).hasSize(1);
  }

  @Test
  void aQueryPastTheStopWaitEndsInWordsNotACrash() throws Exception {
    cut(replacedWhile("influxdb-query", READ, "{}", Duration.ofSeconds(1)));
  }

  @Test
  void aWritePastTheStopWaitIsNeverSentASecondTime() throws Exception {
    cut(replacedWhile("influxdb-write", POINT, "{\"celsius\": 21.5}", Duration.ofSeconds(1)));
    assertThat(influx.fake.seen("POST", WRITE)).hasSize(1);
  }

  private void untilHeld(String path) throws InterruptedException {
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
    while (influx.fake.seen("POST", path).isEmpty()) {
      assertThat(System.nanoTime()).as("the request reached the stand-in").isLessThan(end);
      Thread.sleep(20);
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
  private Ended replacedWhile(String type, Map<String, Object> config, String payload, Duration stopWait) throws Exception {
    String key = "stop" + System.nanoTime();
    Engine engine = Engine.builder()
        .limits(EngineLimits.DEFAULTS.withBusyNodeAtDeploy(stopWait))
        .classPathNodeTypes(false)
        .nodeTypes(TestFlow.Start.class, TestFlow.Sink.class, InfluxdbQuery.class, InfluxdbWrite.class, InfluxdbService.class)
        .serviceCredentials(
            new ServiceCredentials() {
              @Override
              public String secret(String scope, String service, String field) {
                return field.equals("token") ? FakeInflux.TOKEN : null;
              }

              @Override
              public String accessToken(String scope, String service) {
                return null;
              }
            })
        .build();
    engine.start();
    try {
      engine.configure().putService("server", "db", "influxdb", TestFlow.JSON.readTree("{\"url\":\"" + influx.base() + "\",\"apiVersion\":\"v2\",\"org\":\"acme\",\"bucket\":\"metrics\"}"), null, true);
      deploy(engine, key, type, config, 30);
      var host = TestFlow.start(key);
      host.emit("out", host.newMessage(TestFlow.JSON.readTree(payload)));
      untilHeld(type.equals("influxdb-query") ? QUERY : WRITE);
      deploy(engine, key, type, config, 31); // a changed node: the old one is stopped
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

  private static void deploy(Engine engine, String key, String type, Map<String, Object> config, int timeLimit) throws Exception {
    Map<String, Object> c = new java.util.HashMap<>(config);
    c.put("service", "db");
    c.put("timeLimitSeconds", timeLimit);
    List<Node> nodes = List.of(
        TestFlow.node("start", "test-start", Map.of("key", key)),
        TestFlow.node("q", type, c),
        TestFlow.node("out", "test-sink", Map.of("key", key + "-out")),
        TestFlow.node("err", "test-sink", Map.of("key", key + "-error")));
    List<Connection> wires = List.of(TestFlow.wire("start", "out", "q"), TestFlow.wire("q", "out", "out"), TestFlow.wire("q", "error", "err"));
    String ns = engine.configure().draft().configuration().namespaces().getFirst().id();
    engine.configure().putFlow(new Flow("f", ns, "f", "", nodes, wires, List.of()));
    engine.configure().deploy("test");
  }
}
