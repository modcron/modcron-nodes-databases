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

/** The Redis node against a real Redis: each operation, and what a stranger would try. */
class NodeTest {
  @RegisterExtension static final TestRedis REDIS = new TestRedis();

  @BeforeEach
  void clean() {
    try (Jedis j = REDIS.jedis()) {
      j.flushDB();
    }
  }

  static NodeHarness node(Map<String, Object> config) {
    return NodeHarness.of(RedisNode.class).service("r", REDIS.service()).config(config).start();
  }

  static Map<String, Object> config(String operation, Object... more) {
    var m = new HashMap<String, Object>();
    m.put("service", "r");
    m.put("operation", operation);
    for (int i = 0; i < more.length; i += 2) m.put((String) more[i], more[i + 1]);
    return m;
  }

  @Test
  void aValueRoundTrips() {
    try (var set = node(config("set", "key", "user:{{payload.id}}", "value", "payload.name", "resultPath", "payload.stored"));
        var get = node(config("get", "key", "user:{{payload.id}}", "resultPath", "payload.name"))) {
      set.send("{\"id\": 7, \"name\": \"Zoë ü 日本\"}");
      assertThat(set.next("out").payload().toString()).contains("\"stored\":true");
      try (Jedis j = REDIS.jedis()) {
        assertThat(j.get("user:7")).isEqualTo("Zoë ü 日本");
      }
      get.send("{\"id\": 7}");
      assertThat(get.next("out").payload().toString()).isEqualTo("{\"id\":7,\"name\":\"Zoë ü 日本\"}");
      get.send("{\"id\": 8}");
      assertThat(get.next("out").payload().toString()).isEqualTo("{\"id\":8,\"name\":null}");
    }
  }

  @Test
  void aValueThatIsNotTextIsStoredAsItsJson() {
    try (var set = node(config("set", "key", "doc", "value", "payload"));
        var get = node(config("get", "key", "doc", "readAs", "json"))) {
      set.send("{\"a\": [1, 2], \"b\": true}");
      set.next("out");
      try (Jedis j = REDIS.jedis()) {
        assertThat(j.get("doc")).isEqualTo("{\"a\":[1,2],\"b\":true}");
      }
      get.send("{}");
      assertThat(get.next("out").payload().toString()).isEqualTo("{\"a\":[1,2],\"b\":true}");
    }
  }

  @Test
  void aSecondWriterDoesNotWinAnIfNewSet() {
    try (var set = node(config("set", "key", "lock", "value", "payload.who", "resultPath", "payload.got", "expireSeconds", 100, "setOnly", "if-new"))) {
      set.send("{\"who\": \"a\"}");
      assertThat(set.next("out").payload().get("got").asBoolean()).isTrue();
      set.send("{\"who\": \"b\"}");
      assertThat(set.next("out").payload().get("got").asBoolean()).isFalse();
      try (Jedis j = REDIS.jedis()) {
        assertThat(j.get("lock")).isEqualTo("a");
        assertThat(j.ttl("lock")).isBetween(90L, 100L);
      }
    }
    try (var set = node(config("set", "key", "absent", "value", "payload.who", "resultPath", "payload.got", "setOnly", "if-exists"))) {
      set.send("{\"who\": \"a\"}");
      assertThat(set.next("out").payload().get("got").asBoolean()).isFalse();
      try (Jedis j = REDIS.jedis()) {
        assertThat(j.exists("absent")).isFalse();
      }
    }
  }

  @Test
  void deleteAndIncr() {
    try (Jedis j = REDIS.jedis()) {
      j.set("a", "1");
    }
    try (var del = node(config("delete", "key", "a"));
        var incr = node(config("incr", "key", "counter:{{payload.who}}", "add", 5))) {
      del.send("{}");
      assertThat(del.next("out").payload().asInt()).isEqualTo(1);
      del.send("{}");
      assertThat(del.next("out").payload().asInt()).isZero();
      incr.send("{\"who\": \"x\"}");
      assertThat(incr.next("out").payload().asInt()).isEqualTo(5);
      incr.send("{\"who\": \"x\"}");
      assertThat(incr.next("out").payload().asInt()).isEqualTo(10);
    }
  }

  @Test
  void incrOnATextKeyIsRefusedInTheServersWords() {
    try (Jedis j = REDIS.jedis()) {
      j.set("t", "abc");
    }
    try (var incr = node(config("incr", "key", "t"))) {
      incr.send("{}");
      assertThat(incr.nextError().error().what()).isEqualTo("Redis refused: ERR value is not an integer or out of range");
    }
  }

  @Test
  void hashFieldsBothWays() {
    try (var set = node(config("hash-set", "key", "h", "value", "payload"));
        var one = node(config("hash-set", "key", "h", "hashField", "{{payload.f}}", "value", "payload.v"));
        var all = node(config("hash-get", "key", "h"));
        var get = node(config("hash-get", "key", "h", "hashField", "name"));
        var json = node(config("hash-get", "key", "h", "readAs", "json"))) {
      set.send("{\"name\": \"Ada\", \"age\": 36, \"tags\": [\"a\"]}");
      assertThat(set.next("out").payload().asInt()).isEqualTo(3);
      one.send("{\"f\": \"city\", \"v\": \"London\"}");
      assertThat(one.next("out").payload().asInt()).isEqualTo(1);
      all.send("{}");
      assertThat(all.next("out").payload().toString()).isEqualTo("{\"name\":\"Ada\",\"age\":\"36\",\"tags\":\"[\\\"a\\\"]\",\"city\":\"London\"}".replace("\"city\":\"London\"}", "\"city\":\"London\"}"));
      get.send("{}");
      assertThat(get.next("out").payload().asString()).isEqualTo("Ada");
    }
  }

  @Test
  void aListIsAQueue() {
    try (var push = node(config("list-push", "key", "q", "value", "payload.job", "resultPath", "payload.length"));
        var pop = node(config("list-pop", "key", "q", "resultPath", "payload.job"));
        var jsonPop = node(config("list-pop", "key", "q", "readAs", "json"))) {
      for (String job : List.of("one", "two", "three")) push.send("{\"job\": \"" + job + "\"}");
      assertThat(push.next("out").payload().get("length").asInt()).isEqualTo(1);
      assertThat(push.next("out").payload().get("length").asInt()).isEqualTo(2);
      assertThat(push.next("out").payload().get("length").asInt()).isEqualTo(3);
      pop.send("{}");
      assertThat(pop.next("out").payload().get("job").asString()).isEqualTo("one");
      pop.send("{}");
      assertThat(pop.next("out").payload().get("job").asString()).isEqualTo("two");
      pop.send("{}");
      assertThat(pop.next("out").payload().get("job").asString()).isEqualTo("three");
      pop.send("{}");
      assertThat(pop.next("out").payload().get("job").isNull()).isTrue();
    }
    try (var left = node(config("list-push", "key", "stack", "value", "payload", "pushTo", "left"));
        var pop = node(config("list-pop", "key", "stack", "popFrom", "left"))) {
      left.send("\"a\"");
      left.next("out");
      left.send("\"b\"");
      left.next("out");
      pop.send("{}");
      assertThat(pop.next("out").payload().asString()).isEqualTo("b");
    }
  }

  @Test
  void publishReachesASubscriber() throws Exception {
    var got = new java.util.concurrent.LinkedBlockingQueue<String>();
    var ready = new java.util.concurrent.CountDownLatch(1);
    Jedis sub = new Jedis("127.0.0.1", REDIS.port());
    var pubsub =
        new redis.clients.jedis.JedisPubSub() {
          @Override
          public void onSubscribe(String channel, int n) {
            ready.countDown();
          }

          @Override
          public void onMessage(String channel, String message) {
            got.add(channel + ":" + message);
          }
        };
    Thread t = Thread.ofVirtual().start(() -> sub.subscribe(pubsub, "orders.eu"));
    assertThat(ready.await(10, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
    try (var pub = node(config("publish", "channel", "orders.{{payload.region}}", "value", "payload.order", "resultPath", "payload.receivers"))) {
      pub.send("{\"region\": \"eu\", \"order\": {\"id\": 1}}");
      assertThat(pub.next("out").payload().get("receivers").asInt()).isEqualTo(1);
      assertThat(got.poll(10, java.util.concurrent.TimeUnit.SECONDS)).isEqualTo("orders.eu:{\"id\":1}");
      pub.send("{\"region\": \"us\", \"order\": \"x\"}");
      assertThat(pub.next("out").payload().get("receivers").asInt()).isZero();
    } finally {
      pubsub.unsubscribe();
      t.join(5000);
      sub.close();
    }
  }

  @Test
  void aRawCommandWithItsArgumentsAsAList() {
    try (var add = node(config("command", "command", "ZADD", "arguments", List.of("scores", "{{payload.score}}", "{{payload.who}}"), "resultPath", "payload.added"));
        var range = node(config("command", "command", "zrange", "arguments", List.of("scores", "0", "-1", "WITHSCORES")));
        var expire = node(config("command", "command", "EXPIRE", "arguments", List.of("scores", "100")));
        var info = node(config("command", "command", "PING"))) {
      add.send("{\"score\": 2, \"who\": \"b\"}");
      assertThat(add.next("out").payload().get("added").asInt()).isEqualTo(1);
      add.send("{\"score\": 1.5, \"who\": \"a b\"}");
      add.next("out");
      range.send("{}");
      assertThat(range.next("out").payload().toString()).isEqualTo("[\"a b\",\"1.5\",\"b\",\"2\"]");
      expire.send("{}");
      assertThat(expire.next("out").payload().asInt()).isEqualTo(1);
      info.send("{}");
      assertThat(info.next("out").payload().asString()).isEqualTo("PONG");
    }
  }

  @Test
  void anArgumentIsNeverSplitAtSpaces() {
    try (var set = node(config("command", "command", "SET", "arguments", List.of("k", "two words and \"quotes\" and\nnewline")));
        var get = node(config("get", "key", "k"))) {
      set.send("{}");
      assertThat(set.next("out").payload().asString()).isEqualTo("OK");
      get.send("{}");
      assertThat(get.next("out").payload().asString()).isEqualTo("two words and \"quotes\" and\nnewline");
    }
  }

  @Test
  void aNilAndAnEmptyListAreTold() {
    try (var get = node(config("command", "command", "LRANGE", "arguments", List.of("nothing", "0", "-1")));
        var nil = node(config("command", "command", "GET", "arguments", List.of("nothing")))) {
      get.send("{}");
      assertThat(get.next("out").payload().toString()).isEqualTo("[]");
      nil.send("{}");
      assertThat(nil.next("out").payload().isNull()).isTrue();
    }
  }

  // ------------------------------------------------------------------ what goes wrong, in words

  @Test
  void anUnknownCommandAndTheWrongKindOfKeyAreSaidInTheServersWords() {
    try (Jedis j = REDIS.jedis()) {
      j.lpush("list", "x");
    }
    try (var bad = node(config("command", "command", "NOSUCHTHING", "arguments", List.of("a")));
        var wrong = node(config("get", "key", "list"))) {
      bad.send("{}");
      assertThat(bad.nextError().error().what()).startsWith("Redis refused: ERR unknown command");
      wrong.send("{}");
      assertThat(wrong.nextError().error().what())
          .isEqualTo("the key holds another kind of value than this operation works on [WRONGTYPE Operation against a key holding the wrong kind of value]");
    }
  }

  @Test
  void aMissingValueRefusesTheMessageAndSendsNothing() {
    try (var set = node(config("set", "key", "user:{{payload.id}}", "value", "payload.name"))) {
      set.send("{\"name\": \"x\"}");
      assertThat(set.nextError().error().what()).isEqualTo("The message has no value at payload.id for the key. Nothing was sent to Redis.");
      set.send("{\"id\": 1}");
      assertThat(set.nextError().error().what()).isEqualTo("The message has no value at payload.name for the value. Nothing was sent to Redis. (To remove a key, use Delete.)");
      set.send("{\"id\": 1, \"name\": null}");
      assertThat(set.nextError().error().what()).contains("The message has no value at payload.name");
    }
    try (Jedis j = REDIS.jedis()) {
      assertThat(j.dbSize()).isZero();
    }
  }

  @Test
  void theCommandNeverComesFromTheMessageAndStateChangingOnesAreRefusedByTheDraftCheck() {
    assertThat(refusal("{{payload.cmd}}")).startsWith("The command is never filled in from the message");
    assertThat(refusal("SUBSCRIBE")).isEqualTo("SUBSCRIBE is refused: a subscribed connection can do nothing else. Use Redis In to receive messages.");
    assertThat(refusal("CONFIG GET")).isEqualTo("The command is one word. A sub-command (CONFIG GET) goes first in Arguments.");
    for (String name : List.of("select", "MULTI", "client", "hello", "auth", "WATCH", "Monitor"))
      assertThat(refusal(name)).endsWith("is refused: it changes what a shared connection is (its database, user, mode or state), which the nodes using the service rely on.");
    for (String name : List.of("blpop", "BRPOP", "wait")) assertThat(refusal(name)).contains("is refused: it waits on the server");
    assertThat(refusal("ZADD")).isNull();
  }

  private static String refusal(String command) {
    var config = new RedisNode.Config("r", "command", null, null, null, null, null, null, null, null, null, command, List.of("1"), null, null, null, null);
    return new RedisNode().validate(config, null).stream().filter(p -> p.field().equals("command")).map(p -> p.message()).findFirst().orElse(null);
  }

  @Test
  void binaryIsRefusedAsTextAndReadAsBase64() {
    try (Jedis j = REDIS.jedis()) {
      j.set("bin".getBytes(), new byte[] {(byte) 0xff, (byte) 0xfe, 0, 1});
      j.set("notjson", "{oops");
    }
    try (var text = node(config("get", "key", "bin"));
        var b64 = node(config("get", "key", "bin", "readAs", "base64"));
        var json = node(config("get", "key", "notjson", "readAs", "json"))) {
      text.send("{}");
      assertThat(text.nextError().error().what()).isEqualTo("The value is not text (it holds bytes that are not UTF-8): choose Read as base64.");
      b64.send("{}");
      assertThat(b64.next("out").payload().asString()).isEqualTo("//4AAQ==");
      json.send("{}");
      assertThat(json.nextError().error().what()).isEqualTo("The value is not valid JSON: choose Read as text, or base64.");
    }
  }
}
