// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.redis;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.testing.NodeHarness;
import java.time.Duration;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * A remote server that goes silent, stops reading or drops the connection (a stand-in, never Redis):
 * the plugin's own client gives up in words within its time limit, never holds a worker, and never
 * sends a command twice.
 */
class StandInTest {
  @AfterEach
  void back() {
    Wire.connectSeconds = 10;
  }

  static NodeHarness node(StandIn s, String operation, Map<String, Object> more) {
    var config = new java.util.HashMap<String, Object>(more);
    config.put("service", "r");
    config.put("operation", operation);
    config.put("timeLimitSeconds", 2);
    return NodeHarness.of(RedisNode.class)
        .service("r", new RedisService("127.0.0.1", s.port(), "", "", 0, "disable", false, 1, null))
        .config(config)
        .start();
  }

  @Test
  void aServerThatNeverAnswersTheSignInIsGivenUpOnInWords() throws Exception {
    Wire.connectSeconds = 2;
    try (var s = new StandIn(StandIn.Then.SILENT_FROM_THE_START); var h = node(s, "get", Map.of("key", "k"))) {
      long t = System.nanoTime();
      h.send("{}");
      assertThat(h.poll("error", Duration.ofSeconds(20)).error().what()).isEqualTo("Not run: Cannot reach the Redis server of service r: it did not answer within 2 s.");
      assertThat(Duration.ofNanos(System.nanoTime() - t)).isLessThan(Duration.ofSeconds(8));
      // the worker is free: the next message is answered the same way, in time
      h.send("{}");
      assertThat(h.poll("error", Duration.ofSeconds(20)).error().what()).startsWith("Not run: Cannot reach");
      assertThat(h.alarm().text()).contains("did not answer");
    }
  }

  @Test
  void aServerThatReadsButNeverAnswersAGetIsGivenUpOnAtTheTimeLimit() throws Exception {
    try (var s = new StandIn(StandIn.Then.GO_SILENT); var h = node(s, "get", Map.of("key", "k"))) {
      long t = System.nanoTime();
      h.send("{}");
      assertThat(h.poll("error", Duration.ofSeconds(20)).error().what())
          .isEqualTo("The connection to Redis was lost while the command ran (The server did not answer within 2 s): it may or may not have taken effect, so it was not sent again.");
      assertThat(Duration.ofNanos(System.nanoTime() - t)).isBetween(Duration.ofSeconds(1), Duration.ofSeconds(8));
      assertThat(s.commands).containsExactly("GET k");
    }
  }

  @Test
  void aServerThatDropsTheConnectionAfterTheCommandIsNeverSentItTwice() throws Exception {
    try (var s = new StandIn(StandIn.Then.DROP_ON_COMMAND); var h = node(s, "incr", Map.of("key", "counter"))) {
      h.send("{}");
      assertThat(h.poll("error", Duration.ofSeconds(20)).error().what())
          .startsWith("The connection to Redis was lost while the command ran (")
          .endsWith("it may or may not have taken effect, so it was not sent again.");
      assertThat(s.commands).as("one command arrived, never a second").containsExactly("INCRBY counter 1");
      // the next message gets a new connection, and is sent once
      h.send("{}");
      h.poll("error", Duration.ofSeconds(20));
      assertThat(s.commands).containsExactly("INCRBY counter 1", "INCRBY counter 1");
    }
  }

  @Test
  void aServerThatStopsReadingDoesNotHoldTheWriterPastTheTimeLimit() throws Exception {
    try (var s = new StandIn(StandIn.Then.STOP_READING); var h = node(s, "set", Map.of("key", "k", "value", "payload"))) {
      String huge = "x".repeat(48 << 20);
      long t = System.nanoTime();
      h.send(tools.jackson.databind.json.JsonMapper.builder().build().valueToTree(huge).toString());
      assertThat(h.poll("error", Duration.ofSeconds(30)).error().what())
          .startsWith("The connection to Redis was lost while the command ran (The server did not answer within 2 s)");
      assertThat(Duration.ofNanos(System.nanoTime() - t)).isLessThan(Duration.ofSeconds(15));
    }
  }
}
