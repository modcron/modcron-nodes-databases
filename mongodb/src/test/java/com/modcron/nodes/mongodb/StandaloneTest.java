// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.mongodb;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.testing.NodeHarness;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

/** A standalone server has no change streams: MongoDB In says so; the MongoDB node works there. */
class StandaloneTest {
  @RegisterExtension static final TestMongo MONGO = TestMongo.standalone();
  @TempDir Path data;

  @BeforeAll
  static void quick() {
    MongodbIn.unitMillis = 100;
  }

  @AfterAll
  static void back() {
    MongodbIn.unitMillis = 1000;
  }

  @Test
  void changeStreamsNeedAReplicaSetAndTheAlarmSaysSo() {
    try (var h = NodeHarness.of(MongodbIn.class).service("db", MONGO.service()).pluginData(data).config(Map.of("service", "db", "collection", "c")).start()) {
      var alarm = h.awaitAlarm();
      assertThat(alarm.text()).isEqualTo("Not watching c: the database is not a replica set or sharded cluster, which change streams need (a standalone server has none). Trying again; changes wait in the server's change log.");
      assertThat(alarm.text()).doesNotContain("127.0.0.1");
      assertThat(h.log()).anyMatch(l -> l.startsWith("Not watching c:"));
    }
  }

  @Test
  void theMongoDbNodeWorksOnAStandaloneServer() {
    try (var h = NodeTest.node(MONGO.service(), "plain", "operation", "insert-one")) {
      h.send("{\"a\": 1}");
      assertThat(h.next("out", Duration.ofSeconds(30)).payload().get("acknowledged").asBoolean()).isTrue();
    }
    assertThat(MONGO.count("plain")).isEqualTo(1);
  }
}
