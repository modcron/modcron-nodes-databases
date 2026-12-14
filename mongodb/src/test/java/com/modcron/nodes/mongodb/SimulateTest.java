// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.mongodb;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.LogLine;
import com.modcron.engine.NodeTester;
import com.modcron.engine.SimulationResult;
import com.modcron.testing.NodeHarness;
import com.modcron.testing.TestServices;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import tools.jackson.databind.JsonNode;

/**
 * A simulation does less, never more: a find or aggregate runs read-only on a client of its own
 * (no lease, closed at once) and shows its first 5 documents; a write is shown and sends nothing.
 */
class SimulateTest {
  @RegisterExtension static final TestMongo MONGO = new TestMongo();

  @BeforeAll
  static void documents() {
    for (int i = 1; i <= 20; i++) MONGO.insert("kept", "{n: " + i + "}");
  }

  static NodeHarness simulated(Map<String, Object> config) {
    var m = new HashMap<String, Object>(config);
    m.put("service", "db");
    m.putIfAbsent("collection", "kept");
    return NodeHarness.of(MongodbNode.class).service("db", MONGO.service()).simulating(true).config(m).start();
  }

  @Test
  void aFindShowsItsFirstFiveDocuments() {
    try (var h = simulated(Map.of("sort", "{\"n\": 1}", "projection", "{\"n\": 1, \"_id\": 0}", "limit", 50))) {
      h.send("{}");
      assertThat(h.next("out").payload().toString()).isEqualTo("[{\"n\":1},{\"n\":2},{\"n\":3},{\"n\":4},{\"n\":5}]");
      assertThat(h.log()).anyMatch(l -> l.contains("Simulated: ran the find read-only"));
    }
    // a smaller Limit still holds
    try (var h = simulated(Map.of("sort", "{\"n\": 1}", "projection", "{\"n\": 1, \"_id\": 0}", "limit", 2))) {
      h.send("{}");
      assertThat(h.next("out").payload()).hasSize(2);
    }
  }

  @Test
  void anAggregateRunsReadOnlyAndShowsFive() {
    try (var h = simulated(Map.of("operation", "aggregate", "pipeline", "[{\"$sort\": {\"n\": 1}}, {\"$project\": {\"_id\": 0, \"n\": 1}}]"))) {
      h.send("{}");
      assertThat(h.next("out").payload()).hasSize(5);
    }
  }

  @Test
  void writesAreShownAndNothingIsSent() {
    try (var h = simulated(Map.of("operation", "delete-many", "filter", "{\"n\": {\"$gt\": 0}}"))) {
      h.send("{}");
      JsonNode shown = h.next("out").payload();
      assertThat(shown.get("simulated").asString()).startsWith("Not run in a simulation");
      assertThat(shown.get("operation").asString()).isEqualTo("delete-many");
      assertThat(shown.get("filter").toString()).isEqualTo("{\"n\":{\"$gt\":0}}");
    }
    try (var h = simulated(Map.of("operation", "update-many", "filter", "{\"n\": 1}", "update", "{\"$set\": {\"x\": {\"$numberLong\": \"5\"}}}", "upsert", true))) {
      h.send("{}");
      JsonNode shown = h.next("out").payload();
      assertThat(shown.get("update").toString()).isEqualTo("{\"$set\":{\"x\":5}}");
      assertThat(shown.get("upsert").asBoolean()).isTrue();
    }
    try (var h = simulated(Map.of("collection", "never", "operation", "insert-many"))) {
      h.send("[{\"a\": 1}, {\"a\": 2}]");
      JsonNode shown = h.next("out").payload();
      assertThat(shown.get("documentCount").asInt()).isEqualTo(2);
      assertThat(shown.get("firstDocuments")).hasSize(2);
    }
    assertThat(MONGO.count("kept")).isEqualTo(20);
    assertThat(MONGO.count("never")).isZero();
    try (var c = MONGO.client()) {
      assertThat(c.getDatabase(MONGO.database()).listCollectionNames().into(new java.util.ArrayList<>())).doesNotContain("never");
    }
  }

  @Test
  void bindingsAreStillRefusedInASimulation() {
    try (var h = simulated(Map.of("filter", "{\"n\": {\"$param\": \"n\"}}", "parameters", List.of(Map.of("name", "n", "from", "message", "path", "payload.n"))))) {
      h.send("{\"n\": {\"$gt\": 0}}");
      assertThat(h.nextError().error().what()).contains("the operator $gt");
    }
  }

  @Test
  void inTheEnginesSimulatorItUsesAClientOfItsOwnClosedAtOnce() throws Exception {
    // One measuring client for the whole test. It counts its own connections too (its application
    // connection and the driver's monitoring ones, which are opened in the background), so a
    // client made anew for each reading counts a different number of them depending on timing.
    // This one's own share is waited out to a steady figure first, then stays the same.
    try (var meter = MONGO.client()) {
      int before = steady(meter);
      SimulationResult r =
          NodeTester.of(MongodbNode.class)
              .setUp(new TestServices().service("db", MONGO.service()))
              .run("{\"service\": \"db\", \"collection\": \"kept\", \"sort\": \"{\\\"n\\\": 1}\", \"projection\": \"{\\\"n\\\": 1, \\\"_id\\\": 0}\"}", "{}");
      assertThat(r.error()).isNull();
      assertThat(r.crashed()).isFalse();
      assertThat(r.outputs().getFirst().message().payload().toString()).isEqualTo("[{\"n\":1},{\"n\":2},{\"n\":3},{\"n\":4},{\"n\":5}]");
      assertThat(r.logLines().stream().map(LogLine::text)).anyMatch(l -> l.contains("Simulated: ran the find read-only"));
      int now = connections(meter);
      for (int i = 0; i < 100 && now > before; i++) {
        Thread.sleep(50);
        now = connections(meter);
      }
      assertThat(now).as("no connection is left open").isLessThanOrEqualTo(before);
      assertThat(Clients.clients()).isZero();
    }
    // a write is shown, not run
    SimulationResult w = NodeTester.of(MongodbNode.class).setUp(new TestServices().service("db", MONGO.service())).run("{\"service\": \"db\", \"collection\": \"kept\", \"operation\": \"delete-many\", \"filter\": \"{\\\"n\\\": 3}\"}", "{}");
    assertThat(w.error()).isNull();
    assertThat(MONGO.count("kept")).isEqualTo(20);
  }

  @Test
  void aServerThatCannotBeReachedIsSaidInWordsInTheSimulator() throws Exception {
    int unused = TestMongo.freePort();
    var service = new MongodbService(null, "127.0.0.1", unused, null, null, null, null, "d", false, false, null, null);
    SimulationResult r = NodeTester.of(MongodbNode.class).setUp(new TestServices().service("db", service)).run("{\"service\": \"db\", \"collection\": \"c\"}", "{}");
    assertThat(r.crashed()).isFalse();
    assertThat(r.error()).isEqualTo("Not run: Cannot reach the database of service db: it refused the connection (is it running, and on that port?).");
  }

  /** Connections the server counts as current, read through this client (which counts its own). */
  static int connections(com.mongodb.client.MongoClient c) {
    return c.getDatabase("admin").runCommand(new org.bson.Document("serverStatus", 1)).get("connections", org.bson.Document.class).getInteger("current");
  }

  /** This client's reading once it is the same twice, 100 ms apart: its own background connections are up. */
  static int steady(com.mongodb.client.MongoClient c) throws InterruptedException {
    int last = connections(c);
    for (int i = 0; i < 100; i++) {
      Thread.sleep(100);
      int now = connections(c);
      if (now == last) return now;
      last = now;
    }
    return last;
  }
}
