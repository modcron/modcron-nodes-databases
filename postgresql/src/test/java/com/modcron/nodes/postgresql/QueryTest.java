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

/** PostgreSQL Query against a real PostgreSQL: binding, results, transactions, the cursor. */
class QueryTest {
  @RegisterExtension static final TestPostgres PG = new TestPostgres();

  @BeforeAll
  static void tables() {
    PG.sql("CREATE TABLE people (id int PRIMARY KEY, name text NOT NULL, born date)");
    PG.sql("INSERT INTO people VALUES (1, 'Ada', '1815-12-10'), (2, 'Alan', '1912-06-23'), (3, 'Grace', '1906-12-09')");
  }

  static NodeHarness query(Map<String, Object> config) {
    return NodeHarness.of(PostgresqlQuery.class).service("db", PG.service()).config(config).start();
  }

  static Map<String, Object> config(String sql, Object... more) {
    var m = new java.util.HashMap<String, Object>();
    m.put("service", "db");
    m.put("sql", sql);
    for (int i = 0; i < more.length; i += 2) m.put((String) more[i], more[i + 1]);
    return m;
  }

  static Map<String, Object> fromMessage(String name, String path) {
    return Map.of("name", name, "from", "message", "path", path);
  }

  @Test
  void namedParametersAreBoundFromTheMessage() {
    try (var h =
        query(
            config(
                "SELECT name FROM people WHERE id = :id OR name = :name ORDER BY id",
                "parameters",
                List.of(fromMessage("id", "payload.id"), fromMessage("name", "payload.who"))))) {
      h.send("{\"id\": 1, \"who\": \"Grace\"}");
      JsonNode rows = h.next("out").payload();
      assertThat(rows.toString()).isEqualTo("[{\"name\":\"Ada\"},{\"name\":\"Grace\"}]");
    }
  }

  @Test
  void aValueThatLooksLikeSqlIsOnlyAValue() {
    try (var h =
        query(config("SELECT count(*) AS n FROM people WHERE name = :name", "parameters", List.of(fromMessage("name", "payload"))))) {
      h.send("\"x' OR '1'='1\"");
      assertThat(h.next("out").payload().toString()).isEqualTo("[{\"n\":0}]");
    }
  }

  @Test
  void eachResultKind() {
    try (var h = query(config("SELECT name FROM people WHERE id = :id", "result", "first-row", "resultPath", "payload.person",
        "parameters", List.of(fromMessage("id", "payload.id"))))) {
      h.send("{\"id\": 2}");
      assertThat(h.next("out").payload().toString()).isEqualTo("{\"id\":2,\"person\":{\"name\":\"Alan\"}}");
      h.send("{\"id\": 99}");
      assertThat(h.next("out").payload().toString()).isEqualTo("{\"id\":99,\"person\":null}");
    }
    try (var h = query(config("UPDATE people SET name = name WHERE id <= 2", "result", "row-count"))) {
      h.send("{}");
      assertThat(h.next("out").payload().asInt()).isEqualTo(2);
    }
    try (var h = query(config("SELECT id FROM people", "result", "row-count"))) {
      h.send("{}");
      assertThat(h.next("out").payload().asInt()).isEqualTo(3);
    }
    try (var h = query(config("SELECT id FROM people", "result", "nothing"))) {
      h.send("{\"kept\": true}");
      assertThat(h.next("out").payload().toString()).isEqualTo("{\"kept\":true}");
    }
    try (var h = query(config("SELECT id FROM people WHERE false"))) {
      h.send("{}");
      assertThat(h.next("out").payload().toString()).isEqualTo("[]");
    }
  }

  @Test
  void severalStatementsAreAllOrNothing() {
    PG.sql("CREATE TABLE ledger (id int PRIMARY KEY, amount int)");
    String sql = "INSERT INTO ledger VALUES (:id, :amount);\nINSERT INTO ledger VALUES (:id::int + 1, -:amount::int);\nSELECT sum(amount) AS total FROM ledger";
    List<Object> params = List.of(fromMessage("id", "payload.id"), fromMessage("amount", "payload.amount"));
    try (var h = query(config(sql, "transaction", "several-statements", "result", "first-row", "parameters", params))) {
      h.send("{\"id\": 1, \"amount\": 5}");
      assertThat(h.next("out").payload().toString()).isEqualTo("{\"total\":0}");
      // the second insert collides with row 2: the first is rolled back with it
      h.send("{\"id\": 0, \"amount\": 7}");
      String what = h.nextError().error().what();
      assertThat(what).contains("duplicate key value violates unique constraint").contains("[SQLSTATE 23505]").contains("Its transaction was rolled back.");
    }
    assertThat(PG.column("SELECT id FROM ledger ORDER BY id")).containsExactly("1", "2");
  }

  @Test
  void aMissingValueRefusesTheMessageAndRunsNothing() {
    try (var h = query(config("DELETE FROM people WHERE id = :id", "result", "row-count", "parameters", List.of(fromMessage("id", "payload.id"))))) {
      h.send("{}");
      assertThat(h.nextError().error().what()).isEqualTo("The message has no value at payload.id for :id. Nothing was run. (For NULL, send null there, or give a fixed value of null.)");
    }
    assertThat(PG.one("SELECT count(*) FROM people")).isEqualTo("3");
  }

  @Test
  void twoColumnsOfOneNameAreRefusedNotHalfKept() {
    try (var h = query(config("SELECT 1 AS a, 2 AS a"))) {
      h.send("{}");
      assertThat(h.nextError().error().what()).startsWith("Two columns of the result are both named a");
    }
  }

  @Test
  void anErrorHasTheSqlstateAndTheServersWords() {
    try (var h = query(config("SELECT * FROM nowhere"))) {
      h.send("{}");
      assertThat(h.nextError().error().what()).startsWith("relation \"nowhere\" does not exist").contains("[SQLSTATE 42P01]");
    }
  }
}
