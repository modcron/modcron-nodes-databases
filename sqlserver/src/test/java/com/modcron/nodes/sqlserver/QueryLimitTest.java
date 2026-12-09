// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.sqlserver;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.testing.NodeHarness;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import tools.jackson.databind.JsonNode;

/**
 * The limits of SQL Server Query, against a real SQL Server: Most rows and the result's size (whole
 * or refused, never cut, the changes rolled back), the server stopping when a result is refused,
 * the time limit cancelling on the server, and a pool that is full.
 */
class QueryLimitTest {
  @RegisterExtension static final TestSqlServer SQL = new TestSqlServer();

  static final String MANY = "sys.all_columns a CROSS JOIN sys.all_columns b";

  @BeforeAll
  static void tables() {
    SQL.sql("CREATE SEQUENCE produced START WITH 1");
    SQL.sql("CREATE TABLE made (n int)");
  }

  static NodeHarness query(SqlServerService service, Map<String, Object> config) {
    var m = new java.util.HashMap<String, Object>(config);
    m.put("service", "db");
    return NodeHarness.of(SqlServerQuery.class).service("db", service).config(m).start();
  }

  @Test
  void rowsPastMostRowsAreRefusedWholeAndTheServerIsToldToStop() {
    // many millions of rows: refused at row 10,001, the query is cancelled at once rather than its
    // rest being read and thrown away
    try (var h = query(SQL.service(), Map.of("sql", "SELECT a.object_id AS g, b.name FROM " + MANY, "mostRows", 10_000))) {
      long start = System.nanoTime();
      h.send("{}");
      String what = h.nextError().error().what();
      assertThat(what).startsWith("The result has more than 10,000 rows (Most rows): nothing was sent on");
      assertThat(h.received("out")).isEmpty();
      assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofSeconds(5));
    }
    assertThat(SQL.adminColumn("SELECT count(*) FROM sys.dm_exec_requests WHERE database_id = DB_ID('" + SQL.database() + "') AND session_id <> @@SPID"))
        .containsExactly("0");
  }

  @Test
  void exactlyMostRowsIsWhole() {
    try (var h = query(SQL.service(), Map.of("sql", "SELECT TOP (1200) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS g FROM " + MANY, "mostRows", 1200))) {
      h.send("{}");
      JsonNode rows = h.next("out").payload();
      assertThat(rows.size()).isEqualTo(1200);
      assertThat(rows.get(1199).get("g").asInt()).isEqualTo(1200);
    }
  }

  @Test
  void aResultPastItsSizeIsRefusedAndAnInsertBehindItIsRolledBack() {
    SQL.sql("TRUNCATE TABLE made");
    try (var h =
        query(SQL.service(), Map.of("sql", "INSERT INTO made OUTPUT inserted.n, REPLICATE('x', 500) AS pad SELECT TOP (9000) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) FROM " + MANY))) {
      h.send("{}");
      String what = h.nextError().error().what();
      assertThat(what).startsWith("The result comes to more than about 4 MiB").contains("rolled back");
    }
    assertThat(SQL.one("SELECT count(*) FROM made")).isEqualTo("0");
  }

  @Test
  void aRefusedResultWithoutATransactionSaysTheChangesStay() {
    SQL.sql("TRUNCATE TABLE made");
    try (var h =
        query(SQL.service(), Map.of("transaction", "none", "sql", "INSERT INTO made VALUES (7); SELECT TOP (9000) REPLICATE('x', 500) AS pad FROM " + MANY))) {
      h.send("{}");
      String what = h.nextError().error().what();
      assertThat(what).startsWith("The result comes to more than about 4 MiB").contains("statements of it that finished stay in effect: check before sending it again").doesNotContain("rolled back");
    }
    assertThat(SQL.one("SELECT count(*) FROM made")).as("the first statement kept what it did").isEqualTo("1");
  }

  @Test
  void oneHugeValueIsRefusedInWordsWithoutBeingHeldWhole() {
    for (String type : List.of("varchar(max)", "nvarchar(max)")) {
      try (var h = query(SQL.service(), Map.of("sql", "SELECT REPLICATE(CAST('x' AS " + type + "), 5 * 1024 * 1024) AS big"))) {
        h.send("{}");
        assertThat(h.nextError().error().what()).as(type).startsWith("The result comes to more than about 4 MiB");
      }
    }
    try (var h = query(SQL.service(), Map.of("sql", "SELECT CONVERT(varbinary(max), REPLICATE(CAST('x' AS varchar(max)), 5 * 1024 * 1024)) AS big"))) {
      h.send("{}");
      assertThat(h.nextError().error().what()).startsWith("The result comes to more than about 4 MiB");
    }
  }

  @Test
  void theTimeLimitCancelsTheBatchOnTheServer() throws Exception {
    SQL.sql("CREATE TABLE blocked (n int)");
    try (var h = query(SQL.service(), Map.of("sql", "SELECT count(*) AS n FROM blocked", "timeLimitSeconds", 1));
        var lock = SQL.lock("blocked")) {
      long start = System.nanoTime();
      h.send("{}");
      String what = h.nextError().error().what();
      assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofSeconds(8));
      assertThat(what).startsWith("The SQL ran past its time limit of 1 s and was cancelled by the database");
      // nothing of it still waits there
      assertThat(SQL.waitingForLocks()).isZero();
    }
  }

  @Test
  void aFullPoolMakesAMessageWaitThenRefusesItInWords() throws Exception {
    SQL.sql("CREATE TABLE gate (n int)");
    SqlServerService one = new SqlServerService("127.0.0.1", SQL.port(), SQL.database(), TestSqlServer.USER, TestSqlServer.PASSWORD, "disable", false, 1, 10);
    try (var busy = query(one, Map.of("sql", "SELECT count(*) AS n FROM gate", "result", "nothing"));
        var other = query(one, Map.of("sql", "SELECT 1 AS one", "result", "first-row"))) {
      // a short hold: the other waits for the one connection, then runs
      var lock = SQL.lock("gate");
      busy.send("{}");
      while (SQL.waitingForLocks() == 0) Thread.sleep(50);
      long start = System.nanoTime();
      other.send("{}");
      Thread.sleep(1500);
      lock.close();
      assertThat(other.next("out").payload().toString()).isEqualTo("{\"one\":1}");
      assertThat(Duration.ofNanos(System.nanoTime() - start)).isGreaterThan(Duration.ofMillis(1000));
      busy.next("out");
      // a long hold: the other gives up after the pool's wait, in words
      lock = SQL.lock("gate");
      busy.send("{}");
      while (SQL.waitingForLocks() == 0) Thread.sleep(50);
      other.send("{}");
      String what = other.poll("error", Duration.ofSeconds(20)).error().what();
      assertThat(what).isEqualTo("Not run: No connection of service db came free within 10 s: all 1 are in use (raise Most connections in the service, or send fewer messages at once).");
      assertThat(other.alarm()).as("a busy pool is not an unreachable database").isNull();
      lock.close();
      CompletableFuture.runAsync(() -> busy.poll("out", Duration.ofSeconds(20))).get();
    }
  }
}
