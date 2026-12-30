// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.redis;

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
 * Redis In with the flow with no room for real: the waiting message is told in the log and the node's
 * alarm, and once the flow takes messages again every message comes, in order and once, and the
 * alarm clears.
 */
class RedisInBusyTest {
  @RegisterExtension static final TestRedis REDIS = new TestRedis();

  @BeforeAll
  static void quick() {
    RedisIn.unitMillis = 100;
  }

  @AfterAll
  static void back() {
    RedisIn.unitMillis = 1000;
  }

  @Test
  void aBackedUpFlowRaisesTheAlarmAndLosesNoMessage() throws Exception {
    try (NodeHarness h =
        NodeHarness.of(RedisIn.class)
            .service("r", REDIS.service())
            .config(Map.of("service", "r", "channels", List.of("jobs")))
            .inboxBytes(1 << 20)
            .nodeTypes(BackedUpFlow.Filler.class)
            .start()) {
      RedisInTest.subscribed(h, 1);
      BackedUpFlow.backUp(h);
      for (int i = 1; i <= 3; i++) {
        try (var j = REDIS.jedis()) {
          j.publish("jobs", "m" + i);
        }
      }
      BackedUpFlow.await(h, () -> BackedUpFlow.alarm(h) != null, Duration.ofSeconds(20));
      assertThat(BackedUpFlow.alarm(h))
          .startsWith("The flow has no room (")
          .endsWith("): this message and the ones after it wait, and the node tries again");
      assertThat(h.log()).filteredOn(l -> l.startsWith("The flow has no room (")).hasSize(1);
      BackedUpFlow.room(h);
      List<String> got = new ArrayList<>();
      long end = System.nanoTime() + Duration.ofSeconds(30).toNanos();
      while (got.size() < 3 && System.nanoTime() < end) {
        Message m = h.poll("out", Duration.ofMillis(200));
        if (m != null && m.payload().has("channel")) got.add(m.payload().get("payload").asString());
      }
      assertThat(got).containsExactly("m1", "m2", "m3");
      h.expectNothing(Duration.ofMillis(500));
      BackedUpFlow.await(h, () -> BackedUpFlow.alarm(h) == null, Duration.ofSeconds(10));
      assertThat(h.log())
          .anyMatch(
              l ->
                  l.matches(
                      "The flow took the waiting message after [0-9,]+ s; the ones after it"
                          + " follow"));
    }
  }

  /**
   * A stop while the flow refuses the message ends the node's wait, and its alarm with it:
   * nothing hangs and no alarm stands for a node that is not waiting.
   * The bound stays under the few seconds after which the engine gives up on a stopping node:
   * at or above that, a wait that ignores the stop would still pass.
   */
  @Test
  void aStopWhileTheFlowRefusesEndsTheWaitAndTheAlarm() throws Exception {
    try (NodeHarness h = NodeHarness.of(RedisIn.class)
            .service("r", REDIS.service())
            .config(Map.of("service", "r", "channels", List.of("jobs")))
            .inboxBytes(1 << 20)
            .nodeTypes(BackedUpFlow.Filler.class).start()) {
      RedisInTest.subscribed(h, 1);
      BackedUpFlow.backUp(h);
      publish(3);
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
    try (NodeHarness h = NodeHarness.of(RedisIn.class)
            .service("r", REDIS.service())
            .config(Map.of("service", "r", "channels", List.of("jobs")))
            .inboxBytes(1 << 20)
            .nodeTypes(BackedUpFlow.Filler.class).start()) {
      RedisInTest.subscribed(h, 1);
      BackedUpFlow.hold(h);
      publish(5);
      Thread.sleep(2_000); // messages taken up to the limit, the next one waiting inside its emit
      long ms = BackedUpFlow.restartMillis(h);
      assertThat(ms).as("stop and start, ms (-1: hung)").isBetween(0L, 4_000L);
      assertThat(BackedUpFlow.alarm(h)).isNull();
    }
  }

  private static void publish(int n) {
    for (int i = 1; i <= n; i++) {
      try (var j = REDIS.jedis()) {
        j.publish("jobs", "m" + i);
      }
    }
  }
}
