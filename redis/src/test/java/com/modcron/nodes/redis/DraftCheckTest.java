// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.redis;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Problem;
import java.util.List;
import org.junit.jupiter.api.Test;

/** What the draft check says before anything is deployed: in words, at the field. */
class DraftCheckTest {
  /** A config with every field given, then the ones a test changes. */
  private static RedisNode.Config config(String operation, String key, String channel, String value, Integer expire, String command, List<String> args, Integer reply, Integer limit) {
    return new RedisNode.Config("r", operation, key, channel, null, value, expire, null, null, null, null, command, args, null, reply, null, limit);
  }

  private static List<String> says(RedisNode.Config c) {
    return new RedisNode().validate(c, null).stream().map(p -> p.field() + ": " + p.message()).toList();
  }

  @Test
  void aGoodConfigHasNoProblems() {
    assertThat(says(config("get", "user:{{payload.id}}", null, null, null, null, null, null, null))).isEmpty();
    assertThat(says(config("command", null, null, null, null, "ZADD", List.of("s", "{{payload.score}}", "{{payload.who}}"), null, null))).isEmpty();
    assertThat(says(config("publish", null, "orders.{{payload.region}}", "payload", null, null, null, null, null))).isEmpty();
  }

  @Test
  void aMissingKeyOrChannelOrCommandIsSaid() {
    assertThat(says(config("get", " ", null, null, null, null, null, null, null))).containsExactly("key: Give the key.");
    assertThat(says(config("publish", null, "", "payload", null, null, null, null, null))).containsExactly("channel: Give the channel.");
    assertThat(says(config("command", null, null, null, null, "", null, null, null))).containsExactly("command: Give the command, for example ZADD.");
  }

  @Test
  void aBadPathInATemplateIsSaid() {
    assertThat(says(config("get", "user:{{}}", null, null, null, null, null, null, null))).containsExactly("key: '' in {{…}} is not a path, such as payload.id.");
    assertThat(says(config("get", "user:{{payload.id", null, null, null, null, null, null, null))).containsExactly("key: A {{ is not closed: write }} after the path, or \\{{ for the characters themselves.");
    assertThat(says(config("command", null, null, null, null, "SET", List.of("k", "{{ }}"), null, null))).hasSize(1).allMatch(s -> s.startsWith("arguments[1]: ''"));
    assertThat(says(config("set", "k", null, "not a path!", null, null, null, null, null))).containsExactly("value: This is not a path, such as payload.");
  }

  @Test
  void numbersOutOfRangeAreSaid() {
    assertThat(says(config("get", "k", null, null, null, null, null, 0, 0))).containsExactly("mostReplyKib: Largest reply is 1 to 16,384 KiB.", "timeLimitSeconds: The time limit is 1 to 300 seconds.");
    assertThat(says(config("get", "k", null, null, null, null, null, 16385, 301))).hasSize(2);
    assertThat(says(config("set", "k", null, "payload", -1, null, null, null, null))).containsExactly("expireSeconds: Expires after is 1 to 31,536,000 seconds, or empty for never.");
    assertThat(says(config("get", "k", null, null, null, null, null, 16384, 300))).isEmpty();
  }

  @Test
  void anUnknownOperationIsSaid() {
    assertThat(says(config("flushall", "k", null, null, null, null, null, null, null)))
        .containsExactly("operation: The operation is one of: get, set, delete, incr, hash-get, hash-set, list-push, list-pop, publish, command.");
  }

  @Test
  void theServiceReportsItsOwnSettingsInWords() throws Exception {
    org.assertj.core.api.Assertions.assertThatThrownBy(() -> new RedisService("h", 0, "", "", 0, "disable", false, null, null).settings()).hasMessage("The Redis service's Port is 1 to 65535.");
    org.assertj.core.api.Assertions.assertThatThrownBy(() -> new RedisService("h", null, "", "", 2000, "disable", false, null, null).settings()).hasMessage("The Redis service's Database number is 0 to 1023.");
    org.assertj.core.api.Assertions.assertThatThrownBy(() -> new RedisService("h", null, "", "", 0, "prefer", false, null, null).settings()).hasMessage("The Redis service's TLS is disable or require.");
    org.assertj.core.api.Assertions.assertThatThrownBy(() -> new RedisService("h", null, "", "", 0, "disable", false, 101, null).settings()).hasMessage("The Redis service's Most connections is 1 to 100.");
    org.assertj.core.api.Assertions.assertThatThrownBy(() -> new RedisService("h", null, "", "", 0, "disable", false, null, 0).settings()).hasMessage("The Redis service's Idle close is 1 to 1440 minutes.");
    assertThat(new RedisService("h", null, "", "", null, null, null, null, null).settings().toString()).isEqualTo("Settings[default user, database 0, TLS disable]");
    // a settings text never holds the password
    assertThat(new RedisService("h", null, "u", "secret-pw", null, null, null, null, null).settings().toString()).doesNotContain("secret-pw");
  }

  @Test
  void problemsAreErrors() {
    List<Problem> p = new RedisNode().validate(config("get", "", null, null, null, null, null, null, null), null);
    assertThat(p).allMatch(x -> x.severity() == com.modcron.node.Severity.ERROR);
  }
}
