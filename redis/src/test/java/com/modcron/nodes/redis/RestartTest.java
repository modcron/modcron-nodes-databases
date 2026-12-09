// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.redis;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.testing.NodeHarness;
import java.time.Duration;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/**
 * The server restarts while the node runs: the messages meanwhile go to the error output with one
 * alarm naming the cause, and once it is back the pool makes new connections and the alarm ends.
 */
class RestartTest {
  @RegisterExtension static final TestRedis REDIS = TestRedis.ownServer();

  @AfterEach
  void back() {
    Pools.checkAfter = Duration.ofSeconds(2);
  }

  @Test
  void thePoolRecoversAfterAServerRestartAndTheAlarmEnds() throws Exception {
    Pools.checkAfter = Duration.ZERO;
    try (var h = NodeHarness.of(RedisNode.class).service("r", REDIS.service()).config(Map.of("service", "r", "operation", "incr", "key", "n")).start()) {
      h.send("{}");
      assertThat(h.next("out").payload().asInt()).isEqualTo(1);
      assertThat(REDIS.modcronConnections()).isEqualTo(1);

      REDIS.stop();
      h.send("{}");
      String what = h.poll("error", Duration.ofSeconds(30)).error().what();
      assertThat(what).isEqualTo("Not run: Cannot reach the Redis server of service r: it refused the connection (is it running, and on that port?).");
      assertThat(h.alarm().text()).contains("it refused the connection").endsWith("Each message tries again.");
      h.send("{}");
      h.poll("error", Duration.ofSeconds(30));
      assertThat(h.alarmHistory().stream().filter(e -> e.kind().equals("node-alarm")).count()).as("one alarm, not one per message").isEqualTo(1);

      REDIS.startAgain();
      h.send("{}");
      // a server without a saved file starts empty: the counter starts again
      assertThat(h.poll("out", Duration.ofSeconds(30)).payload().asInt()).isEqualTo(1);
      assertThat(h.alarm()).isNull();
      assertThat(h.alarmHistory()).extracting(e -> e.kind()).containsExactly("node-alarm", "node-alarm-ended");
      assertThat(h.log()).anyMatch(l -> l.contains("Connected to the Redis server of service r again."));
    }
  }
}
