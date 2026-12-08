// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.postgresql;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/**
 * The small-heap rule, a limit test: at the smallest heap a server is supported with (128 MB) and
 * the working memory such a server has, two PostgreSQL Query nodes at their defaults at once, each
 * given a large result. Each sends its rows or is refused in words; the JVM never runs out of
 * memory.
 */
class SmallHeapLimitTest {
  @RegisterExtension static final TestPostgres PG = new TestPostgres();

  /** Runs two queries at once in a JVM with this heap; returns what each said. */
  static List<String> run(String sql, int heapMib) throws Exception {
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
                    String.valueOf(PG.port()),
                    PG.database(),
                    sql,
                    String.valueOf(heapMib)))
            .redirectErrorStream(true)
            .start();
    String out = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
    assertThat(p.waitFor(240, TimeUnit.SECONDS)).as("finished").isTrue();
    assertThat(p.exitValue()).as("two at once at " + heapMib + " MB: exit code; output:\n" + out).isZero();
    assertThat(out).contains("answers: 2");
    List<String> lines = out.lines().filter(l -> l.startsWith("read ") || l.startsWith("refused: ")).toList();
    assertThat(lines).as(out).hasSize(2);
    System.out.println("SMALLHEAP " + heapMib + " MB: " + lines);
    return lines;
  }

  /** 10,000 rows of ten 100-character columns: far past the result's 4 MiB, refused in words. */
  @Test
  void tenThousandWideRowsTwoAtOnceAt128MbAreRefusedInWords() throws Exception {
    String sql =
        "SELECT g, " + String.join(", ", java.util.stream.IntStream.range(0, 10).mapToObj(i -> "repeat(chr(97 + " + i + "), 100) AS c" + i).toList())
            + " FROM generate_series(1, 10000) g";
    for (String line : run(sql, 128))
      assertThat(line).startsWith("refused: ").containsAnyOf("4 MiB", "working memory");
  }

  /** Rows just under the result's limit: each is sent whole, or refused in words for memory. */
  @Test
  void resultsJustUnderTheLimitTwoAtOnceAt128MbAreReadOrRefusedInWords() throws Exception {
    // a row of one number and one 1,000-character text costs about 1,400 bytes as the server counts
    // messages: 2,900 of them, about 3.9 MiB of the 4 MiB (2,996 would pass it)
    String sql = "SELECT g, repeat('x', 1000) AS text FROM generate_series(1, 2900) g";
    List<String> lines = run(sql, 128);
    assertThat(lines).anyMatch(l -> l.equals("read 2900 rows"));
    for (String line : lines)
      assertThat(line).satisfiesAnyOf(
          l -> assertThat(l).isEqualTo("read 2900 rows"),
          l -> assertThat(l).startsWith("refused: ").contains("working memory"));
  }
}
