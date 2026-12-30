// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.postgresql;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Message;
import com.modcron.testing.NodeHarness;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/**
 * PostgreSQL Listen when the flow really has no room: the waiting notification is told in the log
 * and the node's alarm, and once the flow takes messages again every notification comes, in order
 * and once, and the alarm clears.
 */
class ListenBusyTest {
  @RegisterExtension static final TestPostgres PG = new TestPostgres();

  @BeforeAll
  static void quick() {
    PostgresqlListen.unitMillis = 100;
  }

  @AfterAll
  static void back() {
    PostgresqlListen.unitMillis = 1000;
  }

  @Test
  void aBackedUpFlowRaisesTheAlarmAndLosesNoNotification() throws Exception {
    try (NodeHarness h =
        NodeHarness.of(PostgresqlListen.class)
            .service("db", PG.service())
            .config(Map.of("service", "db", "channel", "jobs"))
            .inboxBytes(1 << 20)
            .nodeTypes(BackedUpFlow.Filler.class)
            .start()) {
      ListenTest.listening(h, 1);
      BackedUpFlow.backUp(h);
      for (int i = 1; i <= 3; i++) PG.sql("NOTIFY jobs, 'n" + i + "'");
      BackedUpFlow.await(h, () -> BackedUpFlow.alarm(h) != null, Duration.ofSeconds(20));
      String why = BackedUpFlow.alarm(h);
      assertThat(why)
          .startsWith("The flow has no room (")
          .endsWith("): this notification and the ones after it wait, and the node tries again");
      assertThat(h.log()).filteredOn(l -> l.startsWith("The flow has no room (")).hasSize(1);
      BackedUpFlow.room(h);
      List<String> got = new ArrayList<>();
      long end = System.nanoTime() + Duration.ofSeconds(30).toNanos();
      while (got.size() < 3 && System.nanoTime() < end) {
        Message m = h.poll("out", Duration.ofMillis(200));
        if (m != null && m.payload().has("channel")) got.add(m.payload().get("payload").asString());
      }
      assertThat(got).containsExactly("n1", "n2", "n3");
      h.expectNothing(Duration.ofMillis(500));
      BackedUpFlow.await(h, () -> BackedUpFlow.alarm(h) == null, Duration.ofSeconds(10));
      assertThat(h.log())
          .anyMatch(
              l ->
                  l.matches(
                      ".*The flow took the waiting notification after [0-9,]+ s; the ones after it"
                          + " follow.*"));
    }
  }

  /**
   * A stop while the flow refuses the notification ends the node's wait, and its alarm with it:
   * nothing hangs and no alarm stands for a node that is not waiting.
   * The bound stays under the few seconds after which the engine gives up on a stopping node:
   * at or above that, a wait that ignores the stop would still pass.
   */
  @Test
  void aStopWhileTheFlowRefusesEndsTheWaitAndTheAlarm() throws Exception {
    try (NodeHarness h = NodeHarness.of(PostgresqlListen.class)
            .service("db", PG.service())
            .config(Map.of("service", "db", "channel", "jobs"))
            .inboxBytes(1 << 20)
            .nodeTypes(BackedUpFlow.Filler.class).start()) {
      ListenTest.listening(h, 1);
      BackedUpFlow.backUp(h);
      for (int i = 1; i <= 3; i++) PG.sql("NOTIFY jobs, 'n" + i + "'");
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
    try (NodeHarness h = NodeHarness.of(PostgresqlListen.class)
            .service("db", PG.service())
            .config(Map.of("service", "db", "channel", "jobs"))
            .inboxBytes(1 << 20)
            .nodeTypes(BackedUpFlow.Filler.class).start()) {
      ListenTest.listening(h, 1);
      BackedUpFlow.hold(h);
      for (int i = 1; i <= 5; i++) PG.sql("NOTIFY jobs, 'n" + i + "'");
      Thread.sleep(2_000); // notifications taken up to the limit, the next one waiting inside its emit
      long ms = BackedUpFlow.restartMillis(h);
      assertThat(ms).as("stop and start, ms (-1: hung)").isBetween(0L, 4_000L);
      assertThat(BackedUpFlow.alarm(h)).isNull();
    }
  }
}
