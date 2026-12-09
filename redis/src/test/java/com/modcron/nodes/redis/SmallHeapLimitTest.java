// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.redis;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import redis.clients.jedis.Jedis;

/**
 * The small-heap rule, a limit test: at the smallest heap a server is supported with (128 MB) and the
 * working memory such a server has, two Redis nodes at once, each given a large value. Each sends it
 * whole or is refused in words; the JVM never runs out of memory.
 */
class SmallHeapLimitTest {
  @RegisterExtension static final TestRedis REDIS = new TestRedis();

  /** Runs two nodes with this config at once in a JVM with this heap; returns what each said. */
  static List<String> run(String config, String key, int heapMib) throws Exception {
    String java = System.getProperty("java.home") + File.separator + "bin" + File.separator + "java";
    Process p =
        new ProcessBuilder(
                List.of(
                    java,
                    "-Xmx" + heapMib + "m",
                    "-XX:+ExitOnOutOfMemoryError",
                    "--enable-native-access=ALL-UNNAMED",
                    "-cp",
                    System.getProperty("java.class.path"),
                    SmallHeapLimitMain.class.getName(),
                    String.valueOf(REDIS.port()),
                    String.valueOf(REDIS.database()),
                    config,
                    String.valueOf(heapMib),
                    key))
            .redirectErrorStream(true)
            .start();
    String out = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
    assertThat(p.waitFor(240, TimeUnit.SECONDS)).as("finished").isTrue();
    assertThat(p.exitValue()).as("two at once at " + heapMib + " MB: exit code; output:\n" + out).isZero();
    assertThat(out).contains("answers: 2");
    List<String> lines = out.lines().filter(l -> l.startsWith("read ") || l.startsWith("refused: ")).toList();
    assertThat(lines).as(out).hasSize(2);
    assertThat(out.lines().filter(l -> l.equals("next: read 2 bytes")).count()).as("the next message is answered by both nodes; output:\n" + out).isEqualTo(2);
    System.out.println("SMALLHEAP " + heapMib + " MB: " + lines);
    return lines;
  }

  /** A value over the default limit, twice at once: refused in words, nothing held. */
  @org.junit.jupiter.api.BeforeEach
  void small() {
    try (Jedis j = REDIS.jedis()) {
      j.set("small", "ok");
    }
  }

  @Test
  void aValueOverTheDefaultLimitTwiceAtOnceAt128MbIsRefusedInWords() throws Exception {
    try (Jedis j = REDIS.jedis()) {
      j.set("big", "x".repeat(60 << 20));
    }
    for (String line : run("{\"service\":\"r\",\"operation\":\"get\",\"key\":\"{{payload.key}}\"}", "big", 128))
      assertThat(line).startsWith("refused: The reply is larger than Largest reply (1024 KiB)");
  }

  /** A value just under the default limit, twice at once: each is sent whole. */
  @Test
  void aValueJustUnderTheDefaultLimitTwiceAtOnceAt128MbIsRead() throws Exception {
    int size = 1024 * 1024 - Resp.OVERHEAD;
    try (Jedis j = REDIS.jedis()) {
      j.set("under", "y".repeat(size));
    }
    List<String> lines = run("{\"service\":\"r\",\"operation\":\"get\",\"key\":\"{{payload.key}}\"}", "under", 128);
    for (String line : lines) assertThat(line).satisfiesAnyOf(l -> assertThat(l).isEqualTo("read " + size + " bytes"), l -> assertThat(l).startsWith("refused: ").contains("working memory"));
    assertThat(lines).anyMatch(l -> l.equals("read " + size + " bytes"));
  }

  /** The largest limit (16 MiB) with a value of 12 MiB, twice at once: one is given the memory, the other refused in words or waits and reads. */
  @Test
  void theLargestLimitTwiceAtOnceAt128MbIsReadOrRefusedInWords() throws Exception {
    try (Jedis j = REDIS.jedis()) {
      j.set("large", "z".repeat(12 << 20));
    }
    List<String> lines = run("{\"service\":\"r\",\"operation\":\"get\",\"key\":\"{{payload.key}}\",\"mostReplyKib\":16384,\"timeLimitSeconds\":30}", "large", 128);
    for (String line : lines)
      assertThat(line).satisfiesAnyOf(l -> assertThat(l).isEqualTo("read " + (12 << 20) + " bytes"), l -> assertThat(l).startsWith("refused: ").contains("working memory"));
  }
}
