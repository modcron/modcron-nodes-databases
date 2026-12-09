// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.redis;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.testing.NodeHarness;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import redis.clients.jedis.Jedis;

/**
 * Redis In against a real Redis of its own: a message for each published message, by channel and by
 * pattern, a connection of its own, and subscribing again after the connection is lost or the server
 * restarts, with an alarm meanwhile.
 */
class RedisInTest {
  @RegisterExtension static final TestRedis REDIS = TestRedis.ownServer();

  @BeforeAll
  static void quick() {
    RedisIn.unitMillis = 100; // the back-off and the quiet time in tenths of the real ones
  }

  @AfterAll
  static void back() {
    RedisIn.unitMillis = 1000;
  }

  static NodeHarness subscribe(Map<String, Object> more) {
    var config = new java.util.HashMap<String, Object>(more);
    config.put("service", "r");
    return NodeHarness.of(RedisIn.class).service("r", REDIS.service()).config(config).start();
  }

  /** Waits until the node has subscribed: its log says so. */
  static void subscribed(NodeHarness h, int times) throws InterruptedException {
    for (int i = 0; i < 200 && h.log().stream().filter(l -> l.startsWith("Subscribed")).count() < times; i++) Thread.sleep(50);
    assertThat(h.log().stream().filter(l -> l.startsWith("Subscribed")).count()).as("subscribed %d times: %s", times, h.log()).isGreaterThanOrEqualTo(times);
  }

  static long publish(String channel, String message) {
    try (Jedis j = REDIS.jedis()) {
      return j.publish(channel, message);
    }
  }

  @Test
  void eachPublishedMessageIsAMessageByChannelAndByPattern() throws Exception {
    try (var h = subscribe(Map.of("channels", List.of("orders", "alerts"), "patterns", List.of("news.*")))) {
      subscribed(h, 1);
      assertThat(publish("orders", "o1")).isEqualTo(1);
      assertThat(h.next("out", Duration.ofSeconds(10)).payload().toString()).isEqualTo("{\"channel\":\"orders\",\"pattern\":null,\"payload\":\"o1\"}");
      assertThat(publish("news.eu", "n1")).isEqualTo(1);
      assertThat(h.next("out", Duration.ofSeconds(10)).payload().toString()).isEqualTo("{\"channel\":\"news.eu\",\"pattern\":\"news.*\",\"payload\":\"n1\"}");
      assertThat(publish("other", "x")).isZero();
      publish("alerts", "ü 日本 \"quoted\"\nline");
      assertThat(h.next("out", Duration.ofSeconds(10)).payload().get("payload").asString()).isEqualTo("ü 日本 \"quoted\"\nline");
      h.expectNothing(Duration.ofMillis(300));
    }
  }

  @Test
  void aMessageThatMatchesAChannelAndAPatternArrivesOnceForEach() throws Exception {
    try (var h = subscribe(Map.of("channels", List.of("a.b"), "patterns", List.of("a.*")))) {
      subscribed(h, 1);
      assertThat(publish("a.b", "twice")).isEqualTo(2);
      var first = h.next("out", Duration.ofSeconds(10)).payload();
      var second = h.next("out", Duration.ofSeconds(10)).payload();
      assertThat(List.of(first.get("pattern").isNull(), second.get("pattern").isNull())).containsExactlyInAnyOrder(true, false);
    }
  }

  @Test
  void readAsJsonParsesAndSkipsWhatIsNotJson() throws Exception {
    try (var h = subscribe(Map.of("channels", List.of("j"), "readAs", "json"))) {
      subscribed(h, 1);
      publish("j", "{\"id\": 1}");
      assertThat(h.next("out", Duration.ofSeconds(10)).payload().get("payload").toString()).isEqualTo("{\"id\":1}");
      publish("j", "{broken");
      publish("j", "[2]");
      assertThat(h.next("out", Duration.ofSeconds(10)).payload().get("payload").toString()).isEqualTo("[2]");
      assertThat(h.log()).anyMatch(l -> l.equals("Skipped a message: A message on channel j is not valid JSON: choose Read as text, or base64."));
    }
  }

  @Test
  void aMessageOverTheLimitIsSkippedWithoutBeingHeldAndTheNextOneArrives() throws Exception {
    try (var h = subscribe(Map.of("channels", List.of("big"), "mostMessageKib", 4))) {
      subscribed(h, 1);
      publish("big", "x".repeat(3 * 1024));
      publish("big", "y".repeat(5 * 1024 * 1024));
      publish("big", "z".repeat(10));
      assertThat(h.next("out", Duration.ofSeconds(10)).payload().get("payload").asString()).hasSize(3 * 1024);
      assertThat(h.next("out", Duration.ofSeconds(10)).payload().get("payload").asString()).isEqualTo("z".repeat(10));
      assertThat(h.log()).anyMatch(l -> l.equals("Skipped a message of 5,242,880 bytes on channel big: it is over Largest message."));
      h.expectNothing(Duration.ofMillis(300));
    }
  }

  @Test
  void itKeepsAConnectionOfItsOwnAndReleasesItWhenItStops() throws Exception {
    try (var h = subscribe(Map.of("channels", List.of("c")))) {
      subscribed(h, 1);
      assertThat(REDIS.modcronConnections()).isEqualTo(1);
    }
    for (int i = 0; i < 100 && REDIS.modcronConnections() > 0; i++) Thread.sleep(50);
    assertThat(REDIS.modcronConnections()).isZero();
  }

  @Test
  void itSubscribesAgainAfterTheConnectionIsLostAndAfterARestartWithAnAlarmMeanwhile() throws Exception {
    try (var h = subscribe(Map.of("channels", List.of("r")))) {
      subscribed(h, 1);
      // the connection is cut from the server's side
      try (Jedis j = REDIS.jedis()) {
        for (String line : j.clientList().split("\n"))
          if (line.contains("name=Modcron ")) j.clientKill(line.replaceAll(".*(?:^| )addr=(\\S+).*", "$1"));
      }
      subscribed(h, 2);
      publish("r", "after the cut");
      assertThat(h.next("out", Duration.ofSeconds(10)).payload().get("payload").asString()).isEqualTo("after the cut");
      assertThat(h.log()).anyMatch(l -> l.equals("Subscribed again (1 channels, 0 patterns); messages published while it was not connected are lost."));

      REDIS.stop();
      for (int i = 0; i < 100 && h.alarm() == null; i++) Thread.sleep(50);
      assertThat(h.alarm()).isNotNull();
      assertThat(h.alarm().text()).startsWith("Not subscribed: ").endsWith("Trying again; messages published meanwhile are lost.").doesNotContain("127.0.0.1");
      REDIS.startAgain();
      subscribed(h, 3);
      for (int i = 0; i < 100 && h.alarm() != null; i++) Thread.sleep(50);
      assertThat(h.alarm()).isNull();
      publish("r", "after the restart");
      assertThat(h.next("out", Duration.ofSeconds(10)).payload().get("payload").asString()).isEqualTo("after the restart");
    }
  }

  @Test
  void aSubscriptionTheServerRefusesIsSaidInWordsWithAnAlarm() throws Exception {
    try (Jedis j = REDIS.jedis()) {
      j.aclSetUser("reader", "on", ">reader-pw", "~*", "+get");
    }
    var service = REDIS.service("reader", "reader-pw");
    try (var h = NodeHarness.of(RedisIn.class).service("r", service).config(Map.of("service", "r", "channels", List.of("c"))).start()) {
      for (int i = 0; i < 100 && h.alarm() == null; i++) Thread.sleep(50);
      assertThat(h.alarm().text()).startsWith("Not subscribed: the server refused the subscription: the server's access list does not let this user do that").doesNotContain("reader-pw");
    }
  }

  @Test
  void nothingToSubscribeToIsRefusedByTheDraftCheck() {
    var none = new RedisIn.Config("r", List.of(), null, null, null);
    assertThat(new RedisIn().validate(none, null)).extracting(p -> p.message()).containsExactly("Give at least one channel or pattern to subscribe to.");
    var bad = new RedisIn.Config("r", List.of("c"), null, null, 0);
    assertThat(new RedisIn().validate(bad, null)).extracting(p -> p.message()).containsExactly("Largest message is 1 to 16,384 KiB.");
  }
}
