// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.redis;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.testing.NodeHarness;
import java.time.Duration;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import redis.clients.jedis.Jedis;

/** The pool: shared by nodes with equal settings, bounded, waiting, replacing a cut connection, closed with its last node. */
class PoolTest {
  @RegisterExtension static final TestRedis REDIS = new TestRedis();

  @AfterEach
  void back() {
    Pools.waitSeconds = 10;
    Pools.checkAfter = Duration.ofSeconds(2);
  }

  static NodeHarness get(RedisService service) {
    return NodeHarness.of(RedisNode.class).service("r", service).config(Map.of("service", "r", "operation", "get", "key", "k")).start();
  }

  static void eventually(java.util.function.BooleanSupplier ok) throws InterruptedException {
    for (int i = 0; i < 100 && !ok.getAsBoolean(); i++) Thread.sleep(50);
  }

  @Test
  void nodesWithEqualSettingsShareOnePoolAndOneConnectionIsReused() throws Exception {
    try (Jedis j = REDIS.jedis()) {
      j.set("k", "v");
    }
    int before = Pools.pools();
    try (var a = get(REDIS.service(3)); var b = get(REDIS.service(3))) {
      for (int i = 0; i < 20; i++) {
        if (i == 2) assertThat(Pools.pools()).isEqualTo(before + 1);
        (i % 2 == 0 ? a : b).send("{}");
        assertThat((i % 2 == 0 ? a : b).next("out").payload().asString()).isEqualTo("v");
      }
      assertThat(REDIS.modcronConnections()).as("one connection did it all, one after the other").isEqualTo(1);
    }
    eventually(() -> REDIS.modcronConnections() == 0);
    assertThat(REDIS.modcronConnections()).as("the last node stopping closes the pool").isZero();
    assertThat(Pools.pools()).isEqualTo(before);
  }

  @Test
  void aNodeWaitsForAConnectionAndThenSaysSoInWords() throws Exception {
    Pools.waitSeconds = 1;
    var service = REDIS.service(1);
    try (Jedis j = REDIS.jedis(); var a = get(service); var b = get(service)) {
      j.set("k", "v");
      a.send("{}");
      a.next("out"); // its connection is open and idle now
      j.clientPause(3000); // every command waits 3 s: the first holds the only connection
      a.send("{}");
      Thread.sleep(300);
      b.send("{}");
      assertThat(b.poll("error", Duration.ofSeconds(20)).error().what())
          .isEqualTo("Not run: no connection of service r came free within 1 s: all 1 are in use (raise Most connections in the service, or send fewer messages at once).");
      assertThat(a.next("out", Duration.ofSeconds(20)).payload().asString()).isEqualTo("v");
      b.send("{}");
      assertThat(b.next("out").payload().asString()).isEqualTo("v");
      assertThat(REDIS.modcronConnections()).isEqualTo(1);
    }
  }

  @Test
  void aConnectionThatWasCutIsReplacedBeforeAnythingIsSent() throws Exception {
    Pools.checkAfter = Duration.ZERO;
    try (Jedis j = REDIS.jedis(); var h = get(REDIS.service())) {
      j.set("k", "v");
      h.send("{}");
      h.next("out");
      for (String line : j.clientList().split("\n")) {
        if (line.contains("name=Modcron ")) j.clientKill(line.replaceAll(".*(?:^| )addr=(\\S+).*", "$1"));
      }
      eventually(() -> REDIS.modcronConnections() == 0);
      h.send("{}");
      assertThat(h.next("out").payload().asString()).isEqualTo("v");
      assertThat(REDIS.modcronConnections()).isEqualTo(1);
    }
  }

  @Test
  void anIdleConnectionIsClosedAfterItsIdleTime() throws Exception {
    try (Jedis j = REDIS.jedis(); var h = get(REDIS.service())) {
      j.set("k", "v");
      h.send("{}");
      h.next("out");
      assertThat(REDIS.modcronConnections()).isEqualTo(1);
      Pools.closeIdleOver(Duration.ofHours(1));
      assertThat(REDIS.modcronConnections()).as("not idle long enough yet").isEqualTo(1);
      Pools.closeIdleOver(Duration.ZERO);
      eventually(() -> REDIS.modcronConnections() == 0);
      assertThat(REDIS.modcronConnections()).isZero();
      h.send("{}");
      assertThat(h.next("out").payload().asString()).isEqualTo("v");
    }
  }
}
