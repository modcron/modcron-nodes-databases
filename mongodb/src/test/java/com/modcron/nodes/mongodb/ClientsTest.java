// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.mongodb;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.testing.NodeHarness;
import java.time.Duration;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/** The clients the nodes share: one for equal settings, made when asked for, closed with the last node, and no thread left. */
class ClientsTest {
  @RegisterExtension static final TestMongo MONGO = new TestMongo();

  @Test
  void equalSettingsShareOneClientAndTheLastCloseEndsIt() throws Exception {
    Settings a = MONGO.service().settings();
    Settings b = MONGO.service().settings();
    Settings other = new MongodbService(null, "127.0.0.1", MONGO.port(), null, null, null, "rs0", MONGO.database(), false, false, 2, null).settings();
    int before = Clients.clients();
    var first = Clients.open(a, null, "shared", 4, 310);
    var second = Clients.open(b, null, "shared", 4, 310);
    var third = Clients.open(other, null, "shared", 2, 310);
    assertThat(Clients.clients() - before).isEqualTo(2);
    assertThat(first.client()).isSameAs(second.client()).isNotSameAs(third.client());
    assertThat(BufferPruning.running()).as("the buffers are pruned by a thread of ours while a client is open").isTrue();
    first.close();
    first.close(); // twice is the same as once
    assertThat(second.client().getDatabase("admin").runCommand(new org.bson.Document("ping", 1)).getDouble("ok")).isEqualTo(1.0);
    second.close();
    third.close();
    assertThat(Clients.clients()).isEqualTo(before);
    assertThat(BufferPruning.running()).isFalse();
    assertThat(threads("mongodb-buffer-pruning")).isZero();
    // the driver's own thread for its buffers is ended too: only the test's own (plain) driver may have one
    assertThat(threads("BufferPoolPruner")).as("one at most: that of the plain driver the test itself uses").isLessThanOrEqualTo(1);
    assertThatAClosedLinkIsRefused(first);
  }

  private static void assertThatAClosedLinkIsRefused(Clients.Link link) {
    org.assertj.core.api.Assertions.assertThatThrownBy(link::client).hasMessage("The node has stopped.");
  }

  @Test
  void aNodeOpensItsClientOnItsFirstMessageAndClosesItWhenItStops() throws Exception {
    int before = Clients.clients();
    try (var h = NodeTest.node(MONGO.service(), "lazy")) {
      assertThat(Clients.clients()).as("no client until a message").isEqualTo(before);
      h.send("{}");
      h.next("out", Duration.ofSeconds(30));
      assertThat(Clients.clients()).isEqualTo(before + 1);
      try (var h2 = NodeTest.node(MONGO.service(), "lazy2")) {
        h2.send("{}");
        h2.next("out", Duration.ofSeconds(30));
        assertThat(Clients.clients()).as("two nodes of equal settings share their client").isEqualTo(before + 1);
      }
      assertThat(Clients.clients()).isEqualTo(before + 1);
    }
    assertThat(Clients.clients()).isEqualTo(before);
  }

  @Test
  void aNodeWhoseServiceIsWrongSaysSoForEachMessage() {
    var service = new MongodbService(null, "", 27017, null, null, null, null, "d", false, false, null, null);
    try (var h = NodeHarness.of(MongodbNode.class).service("db", service).config(Map.of("service", "db", "collection", "c")).start()) {
      assertThat(NodeTest.refused(h, "{}")).isEqualTo("The MongoDB service has neither a Connection string nor a Host.");
    }
  }

  private static long threads(String prefix) {
    return Thread.getAllStackTraces().keySet().stream().filter(t -> t.getName().startsWith(prefix)).count();
  }
}
