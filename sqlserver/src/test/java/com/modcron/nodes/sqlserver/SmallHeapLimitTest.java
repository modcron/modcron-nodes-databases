// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.sqlserver;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/**
 * The small-heap rule, a limit test: at the smallest heap a server is supported with (128 MB) and
 * the working memory such a server has, two SQL Server Query nodes at their defaults at once, each
 * given a large result. Each sends its rows or is refused in words; the JVM never runs out of
 * memory.
 */
class SmallHeapLimitTest {
  @RegisterExtension static final TestSqlServer SQL = new TestSqlServer();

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
                    String.valueOf(SQL.port()),
                    SQL.database(),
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
        "SELECT TOP (10000) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS g, " + String.join(", ", java.util.stream.IntStream.range(0, 10).mapToObj(i -> "REPLICATE(CHAR(" + (97 + i) + "), 100) AS c" + i).toList())
            + " FROM sys.all_columns a CROSS JOIN sys.all_columns b";
    for (String line : run(sql, 128))
      assertThat(line).startsWith("refused: ").containsAnyOf("4 MiB", "working memory");
  }

  /** Rows just under the result's limit: each is sent whole, or refused in words for memory. */
  @Test
  void resultsJustUnderTheLimitTwoAtOnceAt128MbAreReadOrRefusedInWords() throws Exception {
    // the rows that fill 97% of the result's limit, from the node's own cost of a row (an object of two
    // fields, a number and a 1,000-character text), never a literal: the figure follows the cost
    long row = Cost.OBJECT + 2 * Cost.FIELD + Cost.NUMBER + Cost.text("x".repeat(1000));
    long rows = SqlServerQuery.MOST_RESULT_BYTES * 97 / 100 / row;
    String sql = "SELECT TOP (" + rows + ") ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS g, REPLICATE('x', 1000) AS text FROM sys.all_columns a CROSS JOIN sys.all_columns b";
    List<String> lines = run(sql, 128);
    assertThat(lines).anyMatch(l -> l.equals("read " + rows + " rows"));
    for (String line : lines)
      assertThat(line).satisfiesAnyOf(
          l -> assertThat(l).isEqualTo("read " + rows + " rows"),
          l -> assertThat(l).startsWith("refused: ").contains("working memory"));
  }
}
