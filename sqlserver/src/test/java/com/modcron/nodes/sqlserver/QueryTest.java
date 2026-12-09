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

/** SQL Server Query against a real SQL Server: binding, results, transactions. */
class QueryTest {
  @RegisterExtension static final TestSqlServer SQL = new TestSqlServer();

  @BeforeAll
  static void tables() {
    SQL.sql("CREATE TABLE people (id int PRIMARY KEY, name nvarchar(50) NOT NULL, born date NULL, photo varbinary(max) NULL)");
    SQL.sql("INSERT INTO people (id, name, born) VALUES (1, N'Ada', '1815-12-10'), (2, N'Alan', '1912-06-23'), (3, N'Grace', '1906-12-09')");
  }

  static NodeHarness query(Map<String, Object> config) {
    return NodeHarness.of(SqlServerQuery.class).service("db", SQL.service()).config(config).start();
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
  void textKeepsItsCharactersWhateverTheCodePage() {
    try (var h = query(config("SELECT :t AS t, LEN(:t) AS n", "parameters", List.of(fromMessage("t", "payload"))))) {
      h.send("\"Zoë 日本語 🎉\"");
      assertThat(h.next("out").payload().toString()).isEqualTo("[{\"t\":\"Zoë 日本語 🎉\",\"n\":10}]");
    }
  }

  @Test
  void aListBecomesOneValueEachSoInWorks() {
    try (var h = query(config("SELECT name FROM people WHERE id IN (:ids) ORDER BY id", "parameters", List.of(fromMessage("ids", "payload.ids"))))) {
      h.send("{\"ids\": [1, 3]}");
      assertThat(h.next("out").payload().toString()).isEqualTo("[{\"name\":\"Ada\"},{\"name\":\"Grace\"}]");
      h.send("{\"ids\": []}");
      assertThat(h.nextError().error().what()).isEqualTo(":ids is an empty list: IN () is no SQL. Nothing was run.");
      h.send("{\"ids\": [" + String.join(",", java.util.Collections.nCopies(2001, "1")) + "]}");
      assertThat(h.nextError().error().what()).startsWith(":ids is a list of 2,001 values: at most 2,000 can be bound. Nothing was run.");
    }
  }

  @Test
  void anObjectIsItsJsonTextForOpenjson() {
    try (var h = query(config("SELECT id FROM OPENJSON(:doc) WITH (id int '$.id') ORDER BY id", "parameters", List.of(fromMessage("doc", "payload"))))) {
      h.send("[{\"id\": 5}, {\"id\": 6}]");
      assertThat(h.next("out").payload().toString()).isEqualTo("[{\"id\":5},{\"id\":6}]");
    }
  }

  @Test
  void nullIsNullWhateverTheColumnType() {
    SQL.sql("CREATE TABLE nulls (i int NULL, b varbinary(10) NULL, d datetime2 NULL, u uniqueidentifier NULL, x decimal(9,2) NULL)");
    try (var h =
        query(
            config(
                "INSERT INTO nulls (i, b, d, u, x) VALUES (:n, CONVERT(varbinary(10), :n), :n, :n, :n)",
                "result",
                "row-count",
                "parameters",
                List.of(new java.util.HashMap<String, Object>(){{ put("name", "n"); put("from", "value"); put("value", null); }})))) {
      h.send("{}");
      assertThat(h.next("out").payload().asInt()).isEqualTo(1);
    }
    assertThat(SQL.one("SELECT count(*) FROM nulls WHERE i IS NULL AND b IS NULL AND d IS NULL AND u IS NULL AND x IS NULL")).isEqualTo("1");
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
    try (var h = query(config("SELECT id FROM people WHERE 1 = 0"))) {
      h.send("{}");
      assertThat(h.next("out").payload().toString()).isEqualTo("[]");
    }
  }

  @Test
  void theResultIsTheFirstResultSetAndRowCountAddsTheChanges() {
    SQL.sql("CREATE TABLE batchy (n int)");
    String sql = "INSERT INTO batchy VALUES (1), (2); INSERT INTO batchy VALUES (3); SELECT count(*) AS n FROM batchy; SELECT 'second' AS s";
    try (var h = query(config(sql, "result", "first-row"))) {
      h.send("{}");
      assertThat(h.next("out").payload().toString()).isEqualTo("{\"n\":3}");
    }
    try (var h = query(config(sql, "result", "row-count"))) {
      h.send("{}");
      assertThat(h.next("out").payload().asInt()).as("1+2 changed").isEqualTo(3);
    }
  }

  @Test
  void aBatchIsAllOrNothingInOneTransaction() {
    SQL.sql("CREATE TABLE ledger (id int PRIMARY KEY, amount int)");
    String sql = "DECLARE @next int = :id + 1; INSERT INTO ledger VALUES (:id, :amount); INSERT INTO ledger VALUES (@next, -:amount); SELECT sum(amount) AS total FROM ledger";
    List<Object> params = List.of(fromMessage("id", "payload.id"), fromMessage("amount", "payload.amount"));
    try (var h = query(config(sql, "result", "first-row", "parameters", params))) {
      h.send("{\"id\": 1, \"amount\": 5}");
      assertThat(h.next("out").payload().toString()).isEqualTo("{\"total\":0}");
      // the second insert collides with row 2: the first is rolled back with it
      h.send("{\"id\": 0, \"amount\": 7}");
      String what = h.nextError().error().what();
      assertThat(what).contains("Violation of PRIMARY KEY constraint").contains("SQL Server error 2627").contains("Its transaction was rolled back.");
    }
    assertThat(SQL.column("SELECT id FROM ledger ORDER BY id")).containsExactly("1", "2");
  }

  @Test
  void anErrorLateInTheBatchIsSeenAndRollsEverythingBack() {
    SQL.sql("CREATE TABLE late (n int)");
    try (var h = query(config("INSERT INTO late VALUES (1); SELECT 1 AS x; RAISERROR('late trouble', 16, 1)", "result", "first-row"))) {
      h.send("{}");
      assertThat(h.nextError().error().what()).startsWith("late trouble").contains("Its transaction was rolled back.");
    }
    assertThat(SQL.one("SELECT count(*) FROM late")).isEqualTo("0");
  }

  @Test
  void transactionNoneLetsEachStatementCommitOnItsOwn() {
    SQL.sql("CREATE TABLE kept (n int PRIMARY KEY)");
    try (var h = query(config("INSERT INTO kept VALUES (1); INSERT INTO kept VALUES (1)", "result", "nothing", "transaction", "none"))) {
      h.send("{}");
      String what = h.nextError().error().what();
      assertThat(what).contains("Violation of PRIMARY KEY constraint").doesNotContain("rolled back");
    }
    assertThat(SQL.one("SELECT count(*) FROM kept")).as("the first statement kept what it did").isEqualTo("1");
  }

  @Test
  void aMissingValueRefusesTheMessageAndRunsNothing() {
    try (var h = query(config("DELETE FROM people WHERE id = :id", "result", "row-count", "parameters", List.of(fromMessage("id", "payload.id"))))) {
      h.send("{}");
      assertThat(h.nextError().error().what()).isEqualTo("The message has no value at payload.id for :id. Nothing was run. (For NULL, send null there, or give a fixed value of null.)");
    }
    assertThat(SQL.one("SELECT count(*) FROM people")).isEqualTo("3");
  }

  @Test
  void twoColumnsOfOneNameAreRefusedNotHalfKept() {
    try (var h = query(config("SELECT 1 AS a, 2 AS a"))) {
      h.send("{}");
      assertThat(h.nextError().error().what()).startsWith("Two columns of the result are both named a");
    }
  }

  @Test
  void anErrorHasTheServersWordsItsNumberAndTheSqlstate() {
    try (var h = query(config("SELECT * FROM nowhere"))) {
      h.send("{}");
      assertThat(h.nextError().error().what()).startsWith("Invalid object name 'nowhere'.").contains("[SQL Server error 208, SQLSTATE S0002]");
    }
  }

  @Test
  void binaryComesAsBase64OrAsAnAttachment() {
    SQL.sql("INSERT INTO people (id, name, photo) VALUES (10, N'Pic', 0x010203)");
    try (var h = query(config("SELECT photo FROM people WHERE id = 10"))) {
      h.send("{}");
      assertThat(h.next("out").payload().toString()).isEqualTo("[{\"photo\":\"AQID\"}]");
    }
    try (var h = query(config("SELECT photo FROM people WHERE id = 10", "binaryAsAttachment", true))) {
      h.send("{}");
      var out = h.next("out");
      assertThat(out.payload().toString()).isEqualTo("[{\"photo\":\"photo-1\"}]");
      assertThat(out.attachments().get("photo-1").copyBytes()).containsExactly((byte) 1, (byte) 2, (byte) 3);
    }
    try (var h = query(config("SELECT CONVERT(varbinary(max), :hex, 2) AS b", "parameters", List.of(fromMessage("hex", "payload"))))) {
      h.send("\"0A0B\"");
      assertThat(h.next("out").payload().toString()).isEqualTo("[{\"b\":\"Cgs=\"}]");
    }
  }
}
