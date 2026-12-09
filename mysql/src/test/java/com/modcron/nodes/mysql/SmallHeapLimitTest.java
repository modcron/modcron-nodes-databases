// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.mysql;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/**
 * The small-heap rule, a limit test: at the smallest heap a server is supported with (128 MB) and
 * the working memory such a server has, two MySQL Query nodes at their defaults at once, each given
 * a large result, against a real MariaDB and a real MySQL. Each sends its rows or is refused in
 * words; the JVM never runs out of memory.
 */
class SmallHeapLimitTest extends Both {
  SmallHeapLimitTest() {
    db.withFixtures();
  }

  /** Runs two queries at once in a JVM with this heap; returns what each said. */
  List<String> run(String sql, int heapMib) throws Exception {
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
                    String.valueOf(db.port()),
                    db.database(),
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
    System.out.println("SMALLHEAP " + flavour + " " + heapMib + " MB: " + lines);
    return lines;
  }

  /** 10,000 rows of ten 100-character columns: far past the result's 4 MiB, refused in words. */
  @Test
  void tenThousandWideRowsTwoAtOnceAt128MbAreRefusedInWords() throws Exception {
    String sql =
        "SELECT n, " + String.join(", ", java.util.stream.IntStream.range(0, 10).mapToObj(i -> "REPEAT(CHAR(" + (97 + i) + "), 100) AS c" + i).toList())
            + " FROM fixtures.million WHERE n < 10000";
    for (String line : run(sql, 128))
      assertThat(line).startsWith("refused: ").containsAnyOf("4 MiB", "working memory");
  }

  /** Rows just under the result's limit: each is sent whole, or refused in words for memory. */
  @Test
  void resultsJustUnderTheLimitTwoAtOnceAt128MbAreReadOrRefusedInWords() throws Exception {
    // a row of one number and one 1,000-character text costs about 1,400 bytes as the server counts
    // messages: 2,900 of them, about 3.9 MiB of the 4 MiB (2,996 would pass it)
    String sql = "SELECT n, REPEAT('x', 1000) AS text FROM fixtures.million WHERE n < 2900";
    List<String> lines = run(sql, 128);
    assertThat(lines).anyMatch(l -> l.equals("read 2900 rows"));
    for (String line : lines)
      assertThat(line).satisfiesAnyOf(
          l -> assertThat(l).isEqualTo("read 2900 rows"),
          l -> assertThat(l).startsWith("refused: ").contains("working memory"));
  }

  /** A few rows of 3 MB blobs, which are over the limit once as base64: refused in words, never an exit. */
  @Test
  void bigBlobsTwoAtOnceAt128MbAreRefusedInWords() throws Exception {
    for (String line : run("SELECT id, b FROM fixtures.blobs", 128))
      assertThat(line).startsWith("refused: ").containsAnyOf("4 MiB", "working memory");
  }

  /** Blobs under the limit as attachments, two at once: whole, or refused in words. */
  @Test
  void aBlobJustUnderTheLimitTwoAtOnceAt128MbIsReadOrRefusedInWords() throws Exception {
    List<String> lines = run("SELECT id, SUBSTRING(b, 1, 1500000) AS b FROM fixtures.blobs WHERE id = 1", 128);
    for (String line : lines)
      assertThat(line).satisfiesAnyOf(
          l -> assertThat(l).isEqualTo("read 1 rows"),
          l -> assertThat(l).startsWith("refused: ").containsAnyOf("4 MiB", "working memory"));
  }
}
