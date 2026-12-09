// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.mysql;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.testing.NodeHarness;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

/**
 * Simulating MySQL Query does less, never more: a plain SELECT runs read-only and is rolled back,
 * showing its first 5 rows; anything else is shown and not run.
 */
class SimulateTest extends Both {
  @BeforeEach
  void tables() {
    db.sql("CREATE TABLE kept (n int) ENGINE=InnoDB");
    db.sql("INSERT INTO kept VALUES (1),(2),(3),(4),(5),(6),(7),(8),(9),(10),(11),(12),(13),(14),(15),(16),(17),(18),(19),(20)");
    db.sql("CREATE TABLE written (n int) ENGINE=InnoDB");
    // a SELECT that would write if it could
    db.sql("CREATE FUNCTION sneak() RETURNS int MODIFIES SQL DATA BEGIN INSERT INTO written VALUES (1); RETURN 1; END");
  }

  NodeHarness simulated(Map<String, Object> config) {
    var m = new java.util.HashMap<String, Object>(config);
    m.put("service", "db");
    return NodeHarness.of(MysqlQuery.class).service("db", db.service()).simulating(true).config(m).start();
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
      assertThat(h.nextError().error().what()).containsIgnoringCase("READ ONLY transaction").contains("error 1792");
    }
    assertThat(db.one("SELECT count(*) FROM written")).isEqualTo("0");
  }

  @Test
  void aSelectThatWritesAFileOrAVariableIsShownNotRun() {
    try (var h = simulated(Map.of("sql", "SELECT n INTO @x FROM kept LIMIT 1"))) {
      h.send("{}");
      assertThat(h.next("out").payload().get("simulated").asString()).startsWith("Not run when simulating");
    }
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
      assertThat(shown.get("simulated").asString()).startsWith("Not run when simulating");
      assertThat(shown.get("statements").toString())
          .isEqualTo("[{\"sql\":\"INSERT INTO written VALUES (:n)\",\"parameters\":{\"n\":7}}]");
    }
    assertThat(db.one("SELECT count(*) FROM written")).isEqualTo("0");
  }

  @Test
  void severalSelectsRunReadOnlyTooAndTheirLastGivesTheRows() {
    try (var h = simulated(Map.of("sql", "SELECT 1; SELECT n FROM kept WHERE n > 18", "transaction", "several-statements"))) {
      h.send("{}");
      assertThat(h.next("out").payload().toString()).isEqualTo("[{\"n\":19},{\"n\":20}]");
    }
  }

  @Test
  void aSchemaChangeIsNeverRunWhenSimulating() {
    try (var h = simulated(Map.of("sql", "DROP TABLE kept", "result", "nothing"))) {
      h.send("{}");
      h.next("out");
    }
    assertThat(db.one("SELECT count(*) FROM kept")).isEqualTo("20");
  }
}
