// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.redis;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.testing.NodeHarness;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import redis.clients.jedis.Jedis;

/**
 * A reply is whole or refused in words, never cut and never held past the limit: a large value, a
 * hash and a list that come to more than Largest reply, with the pool still sound afterwards, and a
 * pop that leaves an element it refuses in the list.
 */
class ReplyLimitTest {
  @RegisterExtension static final TestRedis REDIS = new TestRedis();

  @BeforeEach
  void clean() {
    try (Jedis j = REDIS.jedis()) {
      j.flushDB();
    }
  }

  static NodeHarness node(Map<String, Object> config) {
    return NodeHarness.of(RedisNode.class).service("r", REDIS.service(1)).config(config).start();
  }

  static Map<String, Object> config(String operation, Object... more) {
    var m = new HashMap<String, Object>();
    m.put("service", "r");
    m.put("operation", operation);
    for (int i = 0; i < more.length; i += 2) m.put((String) more[i], more[i + 1]);
    return m;
  }

  private static String big(int bytes) {
    return "x".repeat(bytes);
  }

  @Test
  void aValueOverTheLimitIsRefusedInWordsAndTheNextCommandStillWorks() {
    try (Jedis j = REDIS.jedis()) {
      j.set("big", big(3 << 20));
      j.set("small", "ok");
    }
    // the service allows one connection: a refusal that left a bad connection in the pool would show at once
    try (var get = node(config("get", "key", "{{payload}}"))) {
      get.send("\"big\"");
      assertThat(get.nextError().error().what())
          .isEqualTo(
              "The reply is larger than Largest reply (1024 KiB) (a value of 3,145,728 bytes): it was not read past the limit and nothing was sent on. The connection was closed.");
      get.send("\"small\"");
      assertThat(get.next("out").payload().asString()).isEqualTo("ok");
    }
  }

  @Test
  void aLargerLimitLetsTheSameValueThrough() {
    try (Jedis j = REDIS.jedis()) {
      j.set("big", big(3 << 20));
    }
    try (var get = node(config("get", "key", "big", "mostReplyKib", 4096))) {
      get.send("{}");
      assertThat(get.next("out").payload().asString()).hasSize(3 << 20);
    }
  }

  @Test
  void aValueJustUnderTheLimitPassesAndOneJustOverIsRefused() {
    try (Jedis j = REDIS.jedis()) {
      j.set("under", big(1024 * 1024 - Resp.OVERHEAD));
      j.set("over", big(1024 * 1024 - Resp.OVERHEAD + 1));
    }
    try (var get = node(config("get", "key", "{{payload}}"))) {
      get.send("\"under\"");
      assertThat(get.next("out").payload().asString()).hasSize(1024 * 1024 - Resp.OVERHEAD);
      get.send("\"over\"");
      assertThat(get.nextError().error().what()).startsWith("The reply is larger than Largest reply (1024 KiB)");
    }
  }

  @Test
  void aHashAndAListOverTheLimitAreRefusedToo() {
    try (Jedis j = REDIS.jedis()) {
      for (int i = 0; i < 2000; i++) {
        j.hset("hash", "field" + i, big(1000));
        j.rpush("list", big(1000));
      }
    }
    try (var hash = node(config("hash-get", "key", "hash"));
        var list = node(config("command", "command", "LRANGE", "arguments", List.of("list", "0", "-1")));
        var field = node(config("hash-get", "key", "hash", "hashField", "field7"));
        var narrow = node(config("command", "command", "LRANGE", "arguments", List.of("list", "0", "9")))) {
      hash.send("{}");
      assertThat(hash.nextError().error().what()).startsWith("The reply is larger than Largest reply (1024 KiB)");
      list.send("{}");
      assertThat(list.nextError().error().what()).startsWith("The reply is larger than Largest reply (1024 KiB)");
      field.send("{}");
      assertThat(field.next("out").payload().asString()).hasSize(1000);
      narrow.send("{}");
      assertThat(narrow.next("out").payload().size()).isEqualTo(10);
    }
  }

  @Test
  void anElementOverTheLimitIsRefusedBeforeItIsTakenAndStaysInTheList() {
    try (Jedis j = REDIS.jedis()) {
      j.rpush("queue", big(2 << 20), "after");
    }
    try (var pop = node(config("list-pop", "key", "queue"));
        var large = node(config("list-pop", "key", "queue", "mostReplyKib", 4096))) {
      pop.send("{}");
      assertThat(pop.nextError().error().what())
          .isEqualTo("The element at that end of the list is 2097152 bytes, more than Largest reply allows: it was not taken and stays in the list. Raise Largest reply, or remove it some other way.");
      try (Jedis j = REDIS.jedis()) {
        assertThat(j.llen("queue")).isEqualTo(2L);
      }
      large.send("{}");
      assertThat(large.next("out").payload().asString()).hasSize(2 << 20);
      pop.send("{}");
      assertThat(pop.next("out").payload().asString()).isEqualTo("after");
    }
  }

  @Test
  void aLimitOfOneKibCountsWhatTheProtocolCounts() {
    try (Jedis j = REDIS.jedis()) {
      j.set("k", big(2000));
    }
    try (var get = node(config("get", "key", "k", "mostReplyKib", 1))) {
      get.send("{}");
      assertThat(get.nextError().error().what()).startsWith("The reply is larger than Largest reply (1 KiB)");
    }
  }

  @Test
  void aRawCommandWhoseReplyIsOverTheLimitSaysItRanAndItsEffectStands() {
    try (Jedis j = REDIS.jedis()) {
      j.set("gone", big(3 << 20));
      j.rpush("popped", big(3 << 20));
    }
    try (var getdel = node(config("command", "command", "GETDEL", "arguments", List.of("gone")));
        var lpop = node(config("command", "command", "LPOP", "arguments", List.of("popped")))) {
      getdel.send("{}");
      String what = getdel.nextError().error().what();
      assertThat(what)
          .startsWith("The reply is larger than Largest reply (1024 KiB) (a value of 3,145,728 bytes): it was not read past the limit and nothing was sent on. The command ran on the server; only its reply was too large to read, and its effect stands:")
          .contains("GETDEL, LPOP, RPOP, SPOP")
          .doesNotContain("safe to run again");
      lpop.send("{}");
      assertThat(lpop.nextError().error().what()).contains("The command ran on the server; only its reply was too large to read");
      try (Jedis j = REDIS.jedis()) {
        assertThat(j.exists("gone")).as("GETDEL ran: the value is gone").isFalse();
        assertThat(j.llen("popped")).isZero();
      }
    }
  }
}
