// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.mongodb;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Message;
import com.modcron.testing.NodeHarness;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

/**
 * MongoDB In when the flow really has no room: the waiting change is told in the log and the node's
 * alarm, and once the flow takes messages again every change comes, in order and once, and the
 * alarm clears.
 */
class ChangeStreamBusyTest {
  @RegisterExtension static final TestMongo MONGO = new TestMongo();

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
  void aBackedUpFlowRaisesTheAlarmAndLosesNoChange() throws Exception {
    try (NodeHarness h =
        NodeHarness.of(MongodbIn.class)
            .service("db", MONGO.service())
            .pluginData(data)
            .config(Map.of("service", "db", "collection", "jobs"))
            .inboxBytes(1 << 20)
            .nodeTypes(BackedUpFlow.Filler.class)
            .start()) {
      ChangeStreamTest.watching(h, 1);
      BackedUpFlow.backUp(h);
      MONGO.insert("jobs", "{_id: 1}", "{_id: 2}", "{_id: 3}");
      BackedUpFlow.await(h, () -> BackedUpFlow.alarm(h) != null, Duration.ofSeconds(30));
      assertThat(BackedUpFlow.alarm(h))
          .startsWith("The flow has no room (")
          .endsWith("): this change and the ones after it wait, and the node tries again");
      assertThat(h.log()).filteredOn(l -> l.startsWith("The flow has no room (")).hasSize(1);
      BackedUpFlow.room(h);
      List<Integer> got = new ArrayList<>();
      long end = System.nanoTime() + Duration.ofSeconds(30).toNanos();
      while (got.size() < 3 && System.nanoTime() < end) {
        Message m = h.poll("out", Duration.ofMillis(200));
        if (m != null && m.payload().has("documentKey"))
          got.add(m.payload().get("documentKey").get("_id").asInt());
      }
      assertThat(got).containsExactly(1, 2, 3);
      h.expectNothing(Duration.ofMillis(500));
      BackedUpFlow.await(h, () -> BackedUpFlow.alarm(h) == null, Duration.ofSeconds(10));
      assertThat(h.log())
          .anyMatch(
              l ->
                  l.matches(
                      "The flow took the waiting change after [0-9,]+ s; the ones after it follow"));
    }
  }

  /**
   * A stop while the flow refuses the change ends the node's wait, and its alarm with it:
   * nothing hangs and no alarm stands for a node that is not waiting.
   * The bound stays under the few seconds after which the engine gives up on a stopping node:
   * at or above that, a wait that ignores the stop would still pass.
   */
  @Test
  void aStopWhileTheFlowRefusesEndsTheWaitAndTheAlarm() throws Exception {
    try (NodeHarness h = NodeHarness.of(MongodbIn.class)
            .service("db", MONGO.service())
            .pluginData(data)
            .config(Map.of("service", "db", "collection", "jobs"))
            .inboxBytes(1 << 20)
            .nodeTypes(BackedUpFlow.Filler.class).start()) {
      ChangeStreamTest.watching(h, 1);
      BackedUpFlow.backUp(h);
      MONGO.insert("jobs", "{_id: 11}", "{_id: 12}", "{_id: 13}");
      BackedUpFlow.await(h, () -> BackedUpFlow.alarm(h) != null, Duration.ofSeconds(30));
      long ms = BackedUpFlow.restartMillis(h);
      assertThat(ms).as("stop and start, ms (-1: hung)").isBetween(0L, 4_000L);
      assertThat(BackedUpFlow.alarm(h)).isNull();
    }
  }

  /**
   * A held node with an inbox limit behind the node: the server waits for room inside the emit (no
   * refusal). A stop still ends that wait.
   */
  @Test
  void aStopWhileAHeldNodeHasNoRoomEndsTheWait() throws Exception {
    try (NodeHarness h = NodeHarness.of(MongodbIn.class)
            .service("db", MONGO.service())
            .pluginData(data)
            .config(Map.of("service", "db", "collection", "jobs"))
            .inboxBytes(1 << 20)
            .nodeTypes(BackedUpFlow.Filler.class).start()) {
      ChangeStreamTest.watching(h, 1);
      BackedUpFlow.hold(h);
      MONGO.insert("jobs", "{_id: 21}", "{_id: 22}", "{_id: 23}", "{_id: 24}", "{_id: 25}");
      Thread.sleep(2_000); // changes taken up to the limit, the next one waiting inside its emit
      long ms = BackedUpFlow.restartMillis(h);
      assertThat(ms).as("stop and start, ms (-1: hung)").isBetween(0L, 4_000L);
      assertThat(BackedUpFlow.alarm(h)).isNull();
    }
  }
}
