// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.postgresql;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.testing.NodeHarness;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import tools.jackson.databind.JsonNode;

/**
 * A test run of PostgreSQL Query does less, never more: a plain SELECT runs read-only and is rolled
 * back, showing its first 5 rows; anything else is shown and not run.
 */
class SimulateTest {
  @RegisterExtension static final TestPostgres PG = new TestPostgres();

  @BeforeAll
  static void tables() {
    PG.sql("CREATE TABLE kept (n int)");
    PG.sql("INSERT INTO kept SELECT g FROM generate_series(1, 20) g");
    PG.sql("CREATE TABLE written (n int)");
    // a SELECT that would write if it could
    PG.sql("CREATE FUNCTION sneak() RETURNS int LANGUAGE sql VOLATILE AS 'INSERT INTO written VALUES (1) RETURNING n'");
  }

  static NodeHarness simulated(Map<String, Object> config) {
    var m = new java.util.HashMap<String, Object>(config);
    m.put("service", "db");
    return NodeHarness.of(PostgresqlQuery.class).service("db", PG.service()).simulating(true).config(m).start();
  }

  @Test
  void aSelectShowsItsFirstFiveRows() {
    try (var h = simulated(Map.of("sql", "SELECT n FROM kept ORDER BY n"))) {
      h.send("{}");
      JsonNode rows = h.next("out").payload();
      assertThat(rows.toString()).isEqualTo("[{\"n\":1},{\"n\":2},{\"n\":3},{\"n\":4},{\"n\":5}]");
      assertThat(h.log()).anyMatch(l -> l.contains("Simulated: ran the SELECT read-only and rolled it back"));
    }
  }

  @Test
  void aSelectThatWouldWriteLeavesNothingBehind() {
    try (var h = simulated(Map.of("sql", "SELECT sneak() AS n"))) {
      h.send("{}");
      assertThat(h.nextError().error().what()).contains("read-only transaction").contains("25006");
    }
    assertThat(PG.one("SELECT count(*) FROM written")).isEqualTo("0");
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
      assertThat(shown.get("statements").toString())
          .isEqualTo("[{\"sql\":\"INSERT INTO written VALUES (:n)\",\"parameters\":{\"n\":\"7\"}}]");
    }
    assertThat(PG.one("SELECT count(*) FROM written")).isEqualTo("0");
  }

  @Test
  void severalSelectsRunReadOnlyTooAndTheirLastGivesTheRows() {
    try (var h = simulated(Map.of("sql", "SELECT 1; SELECT n FROM kept WHERE n > 18", "transaction", "several-statements"))) {
      h.send("{}");
      assertThat(h.next("out").payload().toString()).isEqualTo("[{\"n\":19},{\"n\":20}]");
    }
  }
}
