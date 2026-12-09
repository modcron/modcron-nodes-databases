// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.redis;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.LogLine;
import com.modcron.engine.NodeTester;
import com.modcron.engine.SimulationResult;
import com.modcron.testing.TestServices;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import redis.clients.jedis.Jedis;

/**
 * A test run through the engine's own simulator, as {@code POST /simulate} runs one: it does less,
 * never more. A get reads for real on one connection of its own, closed at once; everything that
 * writes shows the command and sends nothing.
 */
class SimulateTest {
  @RegisterExtension static final TestRedis REDIS = new TestRedis();

  @BeforeEach
  void keys() {
    try (Jedis j = REDIS.jedis()) {
      j.flushDB();
      j.set("seen", "yes");
      j.hset("h", "f", "v");
    }
  }

  static SimulationResult simulate(String configJson) {
    return NodeTester.of(RedisNode.class).setUp(new TestServices().service("r", REDIS.service())).run(configJson, "{\"id\": 9}");
  }

  @Test
  void aGetReadsForRealAndLeavesNoConnectionAndNoPool() throws Exception {
    int pools = Pools.pools();
    SimulationResult r = simulate("{\"service\": \"r\", \"operation\": \"get\", \"key\": \"seen\"}");
    assertThat(r.error()).isNull();
    assertThat(r.crashed()).isFalse();
    assertThat(r.outputs().getFirst().message().payload().asString()).isEqualTo("yes");
    assertThat(r.logLines().stream().map(LogLine::text)).anyMatch(l -> l.contains("Simulated: ran GET for real (it only reads)."));
    for (int i = 0; i < 40 && REDIS.modcronConnections() > 0; i++) Thread.sleep(50);
    assertThat(REDIS.modcronConnections()).as("no connection is left open").isZero();
    assertThat(Pools.pools()).as("no pool").isEqualTo(pools);
  }

  @Test
  void aHashGetReadsForRealToo() {
    SimulationResult r = simulate("{\"service\": \"r\", \"operation\": \"hash-get\", \"key\": \"h\"}");
    assertThat(r.outputs().getFirst().message().payload().toString()).isEqualTo("{\"f\":\"v\"}");
  }

  @Test
  void everythingThatChangesSomethingIsShownAndNotSent() {
    String[][] cases = {
      {"{\"service\": \"r\", \"operation\": \"set\", \"key\": \"new:{{payload.id}}\", \"value\": \"payload.id\"}", "SET", "new:9"},
      {"{\"service\": \"r\", \"operation\": \"delete\", \"key\": \"seen\"}", "DEL", "seen"},
      {"{\"service\": \"r\", \"operation\": \"incr\", \"key\": \"c\", \"add\": 4}", "INCRBY", "c"},
      {"{\"service\": \"r\", \"operation\": \"hash-set\", \"key\": \"h\", \"hashField\": \"g\", \"value\": \"payload.id\"}", "HSET", "h"},
      {"{\"service\": \"r\", \"operation\": \"list-push\", \"key\": \"l\", \"value\": \"payload\"}", "RPUSH", "l"},
      {"{\"service\": \"r\", \"operation\": \"list-pop\", \"key\": \"seen\"}", "LPOP", "seen"},
      {"{\"service\": \"r\", \"operation\": \"publish\", \"channel\": \"c\", \"value\": \"payload\"}", "PUBLISH", "c"},
      {"{\"service\": \"r\", \"operation\": \"command\", \"command\": \"FLUSHALL\"}", "FLUSHALL", null},
    };
    for (String[] c : cases) {
      SimulationResult r = simulate(c[0]);
      assertThat(r.error()).as(c[0]).isNull();
      var shown = r.outputs().getFirst().message().payload();
      assertThat(shown.get("simulated").asString()).as(c[0]).startsWith("Not run in a test run");
      assertThat(shown.get("command").asString()).isEqualTo(c[1]);
      if (c[2] != null) assertThat(shown.get("arguments").get(0).asString()).isEqualTo(c[2]);
    }
    try (Jedis j = REDIS.jedis()) {
      assertThat(j.dbSize()).as("nothing was written, deleted or published").isEqualTo(2L);
      assertThat(j.get("seen")).isEqualTo("yes");
      assertThat(j.exists("new:9")).isFalse();
      assertThat(j.exists("c")).isFalse();
    }
  }

  @Test
  void aServerThatCannotBeReachedIsSaidInWords() throws Exception {
    int unused;
    try (var s = new java.net.ServerSocket(0)) {
      unused = s.getLocalPort();
    }
    var service = new RedisService("127.0.0.1", unused, "", "", 0, "disable", false, null, null);
    SimulationResult r = NodeTester.of(RedisNode.class).setUp(new TestServices().service("r", service)).run("{\"service\": \"r\", \"operation\": \"get\", \"key\": \"k\"}", "{}");
    assertThat(r.crashed()).isFalse();
    assertThat(r.error()).isEqualTo("Not run: Cannot reach the Redis server of service r: it refused the connection (is it running, and on that port?).");
  }
}
