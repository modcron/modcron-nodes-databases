// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.sqlserver;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.testing.NodeHarness;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import tools.jackson.databind.JsonNode;

/**
 * A test run of SQL Server Query does less, never more: a plain SELECT runs in a transaction that
 * is rolled back, showing its first 5 rows; anything else is shown and not run.
 */
class SimulateTest {
  @RegisterExtension static final TestSqlServer SQL = new TestSqlServer();

  @BeforeAll
  static void tables() {
    SQL.sql("CREATE TABLE kept (n int)");
    SQL.sql("INSERT INTO kept SELECT TOP (20) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) FROM sys.all_columns");
    SQL.sql("CREATE TABLE written (n int)");
    SQL.sql("CREATE SEQUENCE numbers START WITH 1");
  }

  static NodeHarness simulated(Map<String, Object> config) {
    var m = new java.util.HashMap<String, Object>(config);
    m.put("service", "db");
    return NodeHarness.of(SqlServerQuery.class).service("db", SQL.service()).simulating(true).config(m).start();
  }

  @Test
  void aSelectShowsItsFirstFiveRows() {
    try (var h = simulated(Map.of("sql", "SELECT n FROM kept ORDER BY n"))) {
      h.send("{}");
      JsonNode rows = h.next("out").payload();
      assertThat(rows.toString()).isEqualTo("[{\"n\":1},{\"n\":2},{\"n\":3},{\"n\":4},{\"n\":5}]");
      assertThat(h.log()).anyMatch(l -> l.contains("Simulated: ran the SELECT and rolled it back"));
    }
  }

  @Test
  void aSelectThatWouldWriteOrTakeNumbersIsShownNotRun() {
    for (String sql : List.of(
        "SELECT n INTO copied FROM kept",
        "SELECT NEXT VALUE FOR numbers AS n",
        "SELECT 1; INSERT INTO written VALUES (1)",
        "SELECT 1 DELETE FROM kept",
        "SELECT * FROM OPENROWSET('SQLNCLI', 'Server=elsewhere;', 'SELECT 1')",
        "SELECT 1 EXEC sp_who",
        "SELECT 1 UPDATE kept SET n = 0",
        "SELECT 1; SELECT 2",
        "WITH x AS (SELECT 1 AS a) INSERT INTO written SELECT a FROM x")) {
      try (var h = simulated(Map.of("sql", sql))) {
        h.send("{}");
        JsonNode shown = h.next("out").payload();
        assertThat(shown.get("simulated").asString()).as(sql).startsWith("Not run in a test run");
        assertThat(shown.get("sql").asString()).isEqualTo(sql);
      }
    }
    assertThat(SQL.one("SELECT count(*) FROM written")).isEqualTo("0");
    assertThat(SQL.one("SELECT count(*) FROM kept WHERE n = 0")).isEqualTo("0");
    assertThat(SQL.one("SELECT count(*) FROM kept")).isEqualTo("20");
    assertThat(SQL.one("SELECT count(*) FROM sys.tables WHERE name = 'copied'")).isEqualTo("0");
    assertThat(SQL.one("SELECT NEXT VALUE FOR numbers")).as("no run took a number").isEqualTo("1");
  }

  @Test
  void anInsertIsShownWithItsValuesAndNotRun() {
    try (var h =
        simulated(
            Map.of(
                "sql", "INSERT INTO written VALUES (:n)",
                "result", "row-count",
                "parameters", List.of(Map.of("name", "n", "path", "payload.n"))))) {
      h.send("{\"n\": 7}");
      JsonNode shown = h.next("out").payload();
      assertThat(shown.get("simulated").asString()).startsWith("Not run in a test run");
      assertThat(shown.get("sql").asString()).isEqualTo("INSERT INTO written VALUES (:n)");
      assertThat(shown.get("parameters").toString()).isEqualTo("{\"n\":7}");
    }
    assertThat(SQL.one("SELECT count(*) FROM written")).isEqualTo("0");
  }

  @Test
  void aSingleWithSelectRunsAndABatchOfSeveralStatementsIsOnlyShown() {
    try (var h = simulated(Map.of("sql", "WITH big AS (SELECT n FROM kept WHERE n > 18) SELECT n FROM big ORDER BY n;"))) {
      h.send("{}");
      assertThat(h.next("out").payload().toString()).isEqualTo("[{\"n\":19},{\"n\":20}]");
    }
    try (var h = simulated(Map.of("sql", "SELECT n FROM kept WHERE n > 18 ORDER BY n; SELECT 1 AS other"))) {
      h.send("{}");
      assertThat(h.next("out").payload().get("simulated").asString()).startsWith("Not run in a test run");
    }
  }
}
