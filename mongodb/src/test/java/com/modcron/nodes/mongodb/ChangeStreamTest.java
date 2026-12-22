// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.mongodb;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.testing.NodeHarness;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import org.bson.Document;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.extension.RegisterExtension;
import tools.jackson.databind.JsonNode;

/** MongoDB In against a real one-node replica set: a message for each change, its place kept, found again after a stop. */
class ChangeStreamTest {
  @RegisterExtension static final TestMongo MONGO = TestMongo.ownServer();

  @TempDir Path data;

  @BeforeAll
  static void quick() {
    MongodbIn.unitMillis = 100;
  }

  @AfterAll
  static void back() {
    MongodbIn.unitMillis = 1000;
  }

  NodeHarness watch(String collection, Object... config) {
    return watch(MONGO.service(), collection, config);
  }

  NodeHarness watch(MongodbService service, String collection, Object... config) {
    Map<String, Object> m = new LinkedHashMap<>();
    m.put("service", "db");
    m.put("collection", collection);
    for (int i = 0; i < config.length; i += 2) m.put((String) config[i], config[i + 1]);
    return NodeHarness.of(MongodbIn.class).service("db", service).pluginData(data).config(m).start();
  }

  static void watching(NodeHarness h, int times) throws InterruptedException {
    for (int i = 0; i < 300 && h.log().stream().filter(l -> l.startsWith("Watching")).count() < times; i++) Thread.sleep(50);
  }

  /** The files the node keeps in its plugin folder (a folder of the plugin and namespace inside the data folder). */
  java.util.List<Path> saved() throws java.io.IOException {
    try (var s = Files.walk(data)) {
      return s.filter(p -> p.getFileName().toString().startsWith("mongodb-in-") && p.getFileName().toString().endsWith(".json")).toList();
    }
  }

  @Test
  void eachChangeIsAMessageWithItsTypes() throws Exception {
    try (var h = watch("orders")) {
      watching(h, 1);
      MONGO.insert("orders", "{_id: 1, status: 'new', n: NumberLong(5)}");
      MONGO.with("orders", c -> c.updateOne(new Document("_id", 1), new Document("$set", new Document("status", "paid"))));
      MONGO.with("orders", c -> c.deleteOne(new Document("_id", 1)));
      JsonNode insert = h.next("out", Duration.ofSeconds(30)).payload();
      assertThat(insert.get("operationType").asString()).isEqualTo("insert");
      assertThat(insert.get("ns").toString()).isEqualTo("{\"db\":\"" + MONGO.database() + "\",\"coll\":\"orders\"}");
      assertThat(insert.get("documentKey").toString()).isEqualTo("{\"_id\":1}");
      assertThat(insert.get("fullDocument").get("status").asString()).isEqualTo("new");
      assertThat(insert.has("_id")).as("the resume token stays with the node").isFalse();
      assertThat(insert.get("clusterTime").has("$timestamp")).isTrue();
      JsonNode update = h.next("out", Duration.ofSeconds(30)).payload();
      assertThat(update.get("operationType").asString()).isEqualTo("update");
      assertThat(update.get("updateDescription").get("updatedFields").toString()).isEqualTo("{\"status\":\"paid\"}");
      assertThat(update.get("fullDocument").get("status").asString()).isEqualTo("paid");
      JsonNode delete = h.next("out", Duration.ofSeconds(30)).payload();
      assertThat(delete.get("operationType").asString()).isEqualTo("delete");
      assertThat(delete.has("fullDocument")).isFalse();
      assertThat(h.alarm()).isNull();
    }
  }

  @Test
  void changesAndFilterChooseWhatIsSent() throws Exception {
    try (var h = watch("pick", "changes", java.util.List.of("insert"), "filter", "{\"fullDocument.status\": \"paid\"}", "fullDocument", "none")) {
      watching(h, 1);
      MONGO.insert("pick", "{_id: 1, status: 'new'}", "{_id: 2, status: 'paid'}");
      MONGO.with("pick", c -> c.updateOne(new Document("_id", 1), new Document("$set", new Document("status", "paid"))));
      JsonNode one = h.next("out", Duration.ofSeconds(30)).payload();
      assertThat(one.get("documentKey").toString()).isEqualTo("{\"_id\":2}");
      h.expectNothing(Duration.ofMillis(800));
    }
  }

  @Test
  void itGoesOnFromItsSavedPlaceAfterAStopOrAnUpgrade() throws Exception {
    try (var h = watch("resume")) {
      watching(h, 1);
      MONGO.insert("resume", "{_id: 1}");
      assertThat(h.next("out", Duration.ofSeconds(30)).payload().get("documentKey").toString()).isEqualTo("{\"_id\":1}");
    }
    // away: these are waiting in the server's change log
    MONGO.insert("resume", "{_id: 2}", "{_id: 3}");
    try (var h = watch("resume")) {
      assertThat(h.next("out", Duration.ofSeconds(30)).payload().get("documentKey").toString()).isEqualTo("{\"_id\":2}");
      assertThat(h.next("out", Duration.ofSeconds(30)).payload().get("documentKey").toString()).isEqualTo("{\"_id\":3}");
      h.expectNothing(Duration.ofMillis(500));
      assertThat(h.log()).anyMatch(l -> l.contains("from its saved place"));
    }
    assertThat(saved()).hasSize(1);
  }

  @Test
  void aPlaceTheServerDoesNotKnowIsLostInWordsAndItGoesOnFromNow() throws Exception {
    // a saved place that is no token of this server's change log
    try (var h = watch("lost")) {
      watching(h, 1);
      MONGO.insert("lost", "{_id: 0}");
      h.next("out", Duration.ofSeconds(30));
    }
    Path file = saved().getFirst();
    var position = new ResumePosition(file.getParent(), NodeHarness.NODE_ID, MONGO.database(), "lost", "", "[insert, update, replace, delete]lookup");
    String data = position.read().getString("_data").getValue();
    // the real token of the last change, with its last byte altered: no change like it is in the change log
    String altered = data.substring(0, data.length() - 2) + (data.endsWith("00") ? "01" : "00");
    position.write(new org.bson.BsonDocument("_data", new org.bson.BsonString(altered)));
    try (var h = watch("lost")) {
      var alarm = h.awaitAlarm();
      assertThat(alarm.text()).contains("Went on from now").containsPattern("changes since \\d\\d:\\d\\d UTC may have been missed");
      assertThat(h.log()).anyMatch(l -> l.contains("no longer has the saved place"));
      watching(h, 2); // it is watching again, from now
      MONGO.insert("lost", "{_id: 9}");
      assertThat(h.next("out", Duration.ofSeconds(30)).payload().get("documentKey").toString()).isEqualTo("{\"_id\":9}");
      for (int i = 0; i < 40 && h.alarm() != null; i++) Thread.sleep(50);
      assertThat(h.alarm()).as("the alarm ends with the next change taken").isNull();
    }
  }

  /**
   * The alarm, within a time. After the server stops, the driver first tries to carry the broken
   * change stream on and waits for a server for as long as the node lets it
   * ({@link Settings#WAIT_SECONDS}); only then does the node see the failure and raise its alarm.
   * So the alarm may come as late as that wait (measured under load: 10.0 s after the stop), and a
   * wait of exactly that is a race: the bound is the node's wait plus room.
   */
  private static com.modcron.engine.Alarm alarmWithin(NodeHarness h, Duration within) throws InterruptedException {
    long end = System.nanoTime() + within.toNanos();
    while (h.alarm() == null && System.nanoTime() < end) {
      Thread.sleep(20);
    }
    assertThat(h.alarm()).as("The node raised no alarm within " + within).isNotNull();
    return h.alarm();
  }

  @Test
  void aStopAndStartOfTheServerIsAnAlarmUntilItWatchesAgainAndNothingIsLost() throws Exception {
    try (var h = watch("restart")) {
      watching(h, 1);
      MONGO.insert("restart", "{_id: 1}");
      h.next("out", Duration.ofSeconds(30));
      MONGO.server().stop();
      var alarm = alarmWithin(h, Duration.ofSeconds(Settings.WAIT_SECONDS + 20));
      assertThat(alarm.text()).startsWith("Not watching restart: ").doesNotContain("127.0.0.1").doesNotContain(String.valueOf(MONGO.port()));
      MONGO.server().startAgain();
      watching(h, 2);
      MONGO.insert("restart", "{_id: 2}");
      assertThat(h.next("out", Duration.ofSeconds(60)).payload().get("documentKey").toString()).isEqualTo("{\"_id\":2}");
      for (int i = 0; i < 50 && h.alarm() != null; i++) Thread.sleep(100);
      assertThat(h.alarm()).isNull();
    }
  }
}
