// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.redis;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.testing.NodeHarness;
import java.time.Duration;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import redis.clients.jedis.Jedis;

/** Signing in, the database number and a server that cannot be reached, in words and never with a secret. */
class ServiceTest {
  @RegisterExtension static final TestRedis REDIS = TestRedis.withPassword(TestRedis.PASSWORD);

  static NodeHarness get(RedisService service, String key) {
    return NodeHarness.of(RedisNode.class).service("r", service).config(Map.of("service", "r", "operation", "get", "key", key)).start();
  }

  @Test
  void theRightPasswordSignsIn() {
    try (Jedis j = REDIS.jedis()) {
      j.set("a", "1");
    }
    try (var h = get(REDIS.service(), "a")) {
      h.send("{}");
      assertThat(h.next("out").payload().asString()).isEqualTo("1");
    }
  }

  @Test
  void aWrongPasswordIsSaidAsARefusedSignInWithAnAlarmAndNoSecret() {
    try (var h = get(REDIS.service("", "not-the-password-Q9"), "a")) {
      h.send("{}");
      String what = h.nextError().error().what();
      assertThat(what)
          .isEqualTo("Not run: Cannot reach the Redis server of service r: it refused the sign-in (check User and Password; for a user, the server's ACL list).")
          .doesNotContain("not-the-password-Q9")
          .doesNotContain(TestRedis.PASSWORD);
      assertThat(h.alarm().text()).contains("it refused the sign-in").doesNotContain("not-the-password-Q9").doesNotContain("127.0.0.1");
      assertThat(h.log()).noneMatch(l -> l.contains("not-the-password-Q9"));
    }
  }

  @Test
  void noPasswordAtAllOnAServerThatAsksForOneIsSaidInWords() {
    try (var h = get(REDIS.service("", ""), "a")) {
      h.send("{}");
      assertThat(h.nextError().error().what())
          .isEqualTo("the server wants a sign-in first: set User and Password in the service [NOAUTH Authentication required.]");
    }
  }

  @Test
  void aPasswordForAServerThatTakesNoneIsSaidInWords() {
    TestRedis.Server open = TestRedis.Server.start(null, false);
    try (open) {
      var service = new RedisService("127.0.0.1", open.port, "", "a-password-it-does-not-need", 0, "disable", false, null, null);
      try (var h = get(service, "a")) {
        h.send("{}");
        assertThat(h.nextError().error().what())
            .isEqualTo("Not run: Cannot reach the Redis server of service r: it takes no password, but the service has one (empty Password and User in the service).")
            .doesNotContain("a-password-it-does-not-need");
      }
    } catch (java.io.IOException e) {
      throw new java.io.UncheckedIOException(e);
    }
  }

  @Test
  void anAccessListUserSeesOnlyWhatItMay() {
    try (Jedis j = REDIS.jedis()) {
      j.aclSetUser("alice", "on", ">alice-pw-77", "~app:*", "+get", "+set");
      j.set("app:x", "mine");
      j.set("other:x", "not for alice");
    }
    try (var h = get(REDIS.service("alice", "alice-pw-77"), "{{payload}}")) {
      h.send("\"app:x\"");
      assertThat(h.next("out").payload().asString()).isEqualTo("mine");
      h.send("\"other:x\"");
      assertThat(h.nextError().error().what()).startsWith("the server's access list does not let this user do that [NOPERM");
    }
    try (var h = get(REDIS.service("alice", "wrong"), "app:x")) {
      h.send("{}");
      assertThat(h.nextError().error().what()).contains("it refused the sign-in").doesNotContain("alice-pw-77");
    }
  }

  @Test
  void aDatabaseNumberThatTheServerDoesNotHaveIsSaidInWords() {
    var service = new RedisService("127.0.0.1", REDIS.port(), "", TestRedis.PASSWORD, 99, "disable", false, null, null);
    try (var h = get(service, "a")) {
      h.send("{}");
      assertThat(h.nextError().error().what()).isEqualTo("Not run: Cannot reach the Redis server of service r: it has no database with the number in the service (Database number).");
    }
  }

  @Test
  void theDatabaseNumberKeepsKeysApart() {
    try (Jedis j = REDIS.jedis()) {
      j.set("same", "in " + REDIS.database());
    }
    var other = new RedisService("127.0.0.1", REDIS.port(), "", TestRedis.PASSWORD, REDIS.database() == 5 ? 6 : 5, "disable", false, null, null);
    try (var h = get(other, "same")) {
      h.send("{}");
      assertThat(h.next("out").payload().isNull()).isTrue();
    }
  }

  @Test
  void anUnknownHostAndARefusedPortAreSaidInWords() throws Exception {
    var nowhere = new RedisService("no-such-host.invalid", 6379, "", "", 0, "disable", false, null, null);
    try (var h = get(nowhere, "a")) {
      h.send("{}");
      assertThat(h.nextError().error().what()).isEqualTo("Not run: Cannot reach the Redis server of service r: its host name is not known.");
    }
    int unused;
    try (var s = new java.net.ServerSocket(0)) {
      unused = s.getLocalPort();
    }
    var refused = new RedisService("127.0.0.1", unused, "", "", 0, "disable", false, null, null);
    try (var h = get(refused, "a")) {
      h.send("{}");
      assertThat(h.nextError().error().what()).isEqualTo("Not run: Cannot reach the Redis server of service r: it refused the connection (is it running, and on that port?).");
      assertThat(h.alarm().text()).endsWith("Each message tries again.");
    }
  }

  @Test
  void tlsRequiredOfAServerWithoutTlsIsSaidInWords() {
    Wire.connectSeconds = 2;
    var service = new RedisService("127.0.0.1", REDIS.port(), "", TestRedis.PASSWORD, 0, "require", true, null, null);
    try (var h = get(service, "a")) {
      h.send("{}");
      assertThat(h.poll("error", Duration.ofSeconds(30)).error().what())
          .isEqualTo("Not run: Cannot reach the Redis server of service r: TLS: the handshake failed (does the server offer TLS on that port?).");
    } finally {
      Wire.connectSeconds = 10;
    }
  }

  @Test
  void badSettingsAreSaidInWordsAtTheFirstMessage() {
    var slash = new RedisService("a/b", 6379, "", "", 0, "disable", false, null, null);
    try (var h = get(slash, "a")) {
      h.send("{}");
      assertThat(h.nextError().error().what()).isEqualTo("The Redis service's Host is a host name or address only, such as redis.example.com.");
    }
    var userOnly = new RedisService("127.0.0.1", 6379, "alice", "", 0, "disable", false, null, null);
    try (var h = get(userOnly, "a")) {
      h.send("{}");
      assertThat(h.nextError().error().what()).isEqualTo("The Redis service has a User but no Password: a user signs in with a password.");
    }
  }
}
