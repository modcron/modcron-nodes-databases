// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.mysql;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.testing.NodeHarness;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

/** MySQL Query against a real MariaDB and a real MySQL: binding, results, transactions. */
class QueryTest extends Both {
  @BeforeEach
  void tables() {
    db.sql("CREATE TABLE people (id int PRIMARY KEY, name varchar(50) NOT NULL, born date)");
    db.sql("INSERT INTO people VALUES (1, 'Ada', '1815-12-10'), (2, 'Alan', '1912-06-23'), (3, 'Grace', '1906-12-09')");
  }

  NodeHarness query(Map<String, Object> config) {
    return NodeHarness.of(MysqlQuery.class).service("db", db.service()).config(config).start();
  }

  static Map<String, Object> config(String sql, Object... more) {
    var m = new HashMap<String, Object>();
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
      h.send("\"\\\\' OR 1=1 -- \"");
      assertThat(h.next("out").payload().toString()).isEqualTo("[{\"n\":0}]");
    }
    assertThat(db.one("SELECT count(*) FROM people")).isEqualTo("3");
  }

  @Test
  void valuesKeepTheirTypeAndAListFillsAnInList() {
    try (var h =
        query(
            config(
                "SELECT :n AS n, :d AS d, :t AS t, :b AS b, :z AS z, :big AS big, :s AS s",
                "parameters",
                List.of(
                    fromMessage("n", "payload.n"), fromMessage("d", "payload.d"), fromMessage("t", "payload.t"),
                    fromMessage("b", "payload.b"), fromMessage("z", "payload.z"), fromMessage("big", "payload.big"),
                    fromMessage("s", "payload.s")),
                "result", "first-row"))) {
      h.send("{\"n\": 42, \"d\": 1.25, \"t\": \"text\", \"b\": true, \"z\": null, \"big\": 9007199254740993, \"s\": {\"a\": [1, 2]}}");
      JsonNode row = h.next("out").payload();
      assertThat(row.get("n").asLong()).isEqualTo(42);
      assertThat(row.get("d").decimalValue()).isEqualByComparingTo("1.25");
      assertThat(row.get("t").asString()).isEqualTo("text");
      assertThat(row.get("b").asInt()).as("true is 1").isEqualTo(1);
      assertThat(row.get("z").isNull()).isTrue();
      assertThat(row.get("big").bigIntegerValue().toString()).isEqualTo("9007199254740993");
      assertThat(row.get("s").asString()).isEqualTo("{\"a\":[1,2]}");
    }
    try (var h =
        query(config("SELECT name FROM people WHERE id IN (:ids) ORDER BY id", "parameters", List.of(fromMessage("ids", "payload.ids"))))) {
      h.send("{\"ids\": [1, 3]}");
      assertThat(h.next("out").payload().toString()).isEqualTo("[{\"name\":\"Ada\"},{\"name\":\"Grace\"}]");
      h.send("{\"ids\": [2]}");
      assertThat(h.next("out").payload().toString()).isEqualTo("[{\"name\":\"Alan\"}]");
      h.send("{\"ids\": []}");
      assertThat(h.nextError().error().what()).isEqualTo("The list for :ids is empty, and IN () is not SQL. Nothing was run.");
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
    try (var h = query(config("UPDATE people SET name = CONCAT(name, 'x') WHERE id <= 2", "result", "row-count"))) {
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
    db.sql("CREATE TABLE ledger (id int PRIMARY KEY, amount int) ENGINE=InnoDB");
    String sql = "INSERT INTO ledger VALUES (:id, :amount);\nINSERT INTO ledger VALUES (:id + 1, -:amount);\nSELECT sum(amount) AS total FROM ledger";
    List<Object> params = List.of(fromMessage("id", "payload.id"), fromMessage("amount", "payload.amount"));
    try (var h = query(config(sql, "transaction", "several-statements", "result", "first-row", "parameters", params))) {
      h.send("{\"id\": 1, \"amount\": 5}");
      assertThat(h.next("out").payload().toString()).isEqualTo("{\"total\":0}");
      // the second insert collides with row 2: the first is rolled back with it
      h.send("{\"id\": 0, \"amount\": 7}");
      String what = h.nextError().error().what();
      assertThat(what).contains("Duplicate entry '1'").contains("error 1062").contains("SQLSTATE 23000").endsWith("Its transaction was rolled back.");
    }
    assertThat(db.column("SELECT id FROM ledger ORDER BY id")).containsExactly("1", "2");
  }

  @Test
  void aSingleStatementThatFailsLeavesNothingBehind() {
    db.sql("CREATE TABLE ledger (id int PRIMARY KEY, amount int) ENGINE=InnoDB");
    db.sql("INSERT INTO ledger VALUES (5, 1)");
    // five rows are given, the third collides: with a result kind that runs in a transaction, none stays
    try (var h = query(config("INSERT INTO ledger VALUES (1, 1), (2, 1), (5, 1), (6, 1)", "result", "row-count"))) {
      h.send("{}");
      assertThat(h.nextError().error().what()).contains("Duplicate entry '5'").endsWith("Its transaction was rolled back.");
    }
    assertThat(db.column("SELECT id FROM ledger ORDER BY id")).containsExactly("5");
  }

  @Test
  void aMissingValueRefusesTheMessageAndRunsNothing() {
    try (var h = query(config("DELETE FROM people WHERE id = :id", "result", "row-count", "parameters", List.of(fromMessage("id", "payload.id"))))) {
      h.send("{}");
      assertThat(h.nextError().error().what()).isEqualTo("The message has no value at payload.id for :id. Nothing was run. (For NULL, send null there, or give a fixed value of null.)");
    }
    assertThat(db.one("SELECT count(*) FROM people")).isEqualTo("3");
  }

  @Test
  void twoColumnsOfOneNameAreRefusedNotHalfKept() {
    try (var h = query(config("SELECT 1 AS a, 2 AS a"))) {
      h.send("{}");
      assertThat(h.nextError().error().what()).startsWith("Two columns of the result are both named a");
    }
  }

  @Test
  void anErrorHasTheNumberTheSqlstateAndTheServersWordsButNeverTheSqlOrTheValues() {
    try (var h = query(config("SELECT * FROM nowhere"))) {
      h.send("{}");
      String what = h.nextError().error().what();
      assertThat(what).contains("nowhere' doesn't exist").contains("error 1146").contains("SQLSTATE 42S02");
      assertThat(what).doesNotContain("Query is").doesNotContain("conn=");
    }
    try (var h = query(config("INSERT INTO people (id, name) VALUES (:id, 'secret-value-1')", "parameters", List.of(fromMessage("id", "payload")), "result", "row-count"))) {
      h.send("1");
      String what = h.nextError().error().what();
      assertThat(what).contains("Duplicate entry '1'");
      assertThat(what).doesNotContain("secret-value-1");
    }
  }

  @Test
  void aSchemaChangeWorksAndCommits() {
    try (var h = query(config("CREATE TABLE made (id int)", "result", "nothing"))) {
      h.send("{}");
      h.next("out");
    }
    assertThat(db.column("SHOW TABLES")).contains("made");
  }
}
