// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.mysql;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.testing.NodeHarness;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

/**
 * The limits of MySQL Query, against a real MariaDB and a real MySQL: Most rows and the result's
 * size (whole or refused, never cut, the changes rolled back), a result left half read, the time
 * limit cancelling on the server, and a pool that is full.
 */
class QueryLimitTest extends Both {
  QueryLimitTest() {
    db.withFixtures(); // a table of a million rows: fixtures.million
  }

  @BeforeEach
  void tables() {
    db.sql("CREATE TABLE made (n int)");
  }

  NodeHarness query(MysqlService service, Map<String, Object> config) {
    var m = new java.util.HashMap<String, Object>(config);
    m.put("service", "db");
    return NodeHarness.of(MysqlQuery.class).service("db", service).config(m).start();
  }

  @Test
  void rowsPastMostRowsAreRefusedWholeAndTheConnectionIsGivenUpNotDrained() {
    try (var h = query(db.service(), Map.of("sql", "SELECT n, REPEAT('x', 30) AS pad FROM fixtures.million", "mostRows", 10_000))) {
      long start = System.nanoTime();
      h.send("{}");
      String what = h.nextError().error().what();
      assertThat(what).startsWith("The result has more than 10,000 rows (Most rows): nothing was sent on");
      assertThat(h.received("out")).isEmpty();
      assertThat(Duration.ofNanos(System.nanoTime() - start)).as("the million rows were not read").isLessThan(Duration.ofSeconds(20));
      // the next message works, on a connection that is whole
      h.send("{}");
      assertThat(h.nextError().error().what()).startsWith("The result has more than 10,000 rows");
    }
    // nothing of the abandoned statements still runs there
    for (int i = 0; i < 50 && !db.adminColumn("SELECT count(*) FROM information_schema.processlist WHERE db = '" + db.database() + "' AND command = 'Query' AND info LIKE '%million%'").getFirst().equals("0"); i++) sleep(100);
    assertThat(db.adminColumn("SELECT count(*) FROM information_schema.processlist WHERE db = '" + db.database() + "' AND command = 'Query' AND info LIKE '%million%'")).containsExactly("0");
  }

  static void sleep(long ms) {
    try {
      Thread.sleep(ms);
    } catch (InterruptedException e) {
      throw new IllegalStateException(e);
    }
  }

  @Test
  void exactlyMostRowsIsWhole() {
    try (var h = query(db.service(), Map.of("sql", "SELECT n FROM fixtures.million WHERE n < 1200 ORDER BY n", "mostRows", 1200))) {
      h.send("{}");
      JsonNode rows = h.next("out").payload();
      assertThat(rows.size()).isEqualTo(1200);
      assertThat(rows.get(1199).get("n").asInt()).isEqualTo(1199);
    }
  }

  @Test
  void aFirstRowOfAHugeTableDoesNotReadTheTable() {
    try (var h = query(db.service(), Map.of("sql", "SELECT n FROM fixtures.million", "result", "first-row"))) {
      long start = System.nanoTime();
      h.send("{}");
      assertThat(h.next("out").payload().toString()).isEqualTo("{\"n\":0}");
      assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofSeconds(20));
      h.send("{}");
      assertThat(h.next("out").payload().toString()).isEqualTo("{\"n\":0}");
    }
  }

  @Test
  void aResultPastItsSizeIsRefusedAndAnInsertBehindItIsRolledBack() {
    // a statement whose result is read runs in a transaction: the insert goes, with the refusal
    // (MariaDB's INSERT … RETURNING; MySQL has none, so there a SELECT that is refused leaves nothing to undo)
    if (flavour == Flavour.MARIADB) {
      try (var h = query(db.service(), Map.of("sql", "INSERT INTO made SELECT n FROM fixtures.million WHERE n < 9000 RETURNING n, REPEAT('x', 500) AS pad"))) {
        h.send("{}");
        String what = h.nextError().error().what();
        assertThat(what).startsWith("The result comes to more than about 4 MiB").contains("rolled back");
      }
      assertThat(db.one("SELECT count(*) FROM made")).isEqualTo("0");
    }
    try (var h = query(db.service(), Map.of("sql", "SELECT n, REPEAT('x', 500) AS pad FROM fixtures.million WHERE n < 9000"))) {
      h.send("{}");
      assertThat(h.nextError().error().what()).startsWith("The result comes to more than about 4 MiB");
    }
  }

  @Test
  void oneHugeValueIsRefusedInWords() {
    try (var h = query(db.service(), Map.of("sql", "SELECT REPEAT('x', 5 * 1024 * 1024) AS big"))) {
      h.send("{}");
      assertThat(h.nextError().error().what()).startsWith("The result comes to more than about 4 MiB");
    }
    try (var h = query(db.service(), Map.of("sql", "SELECT REPEAT('x', 12 * 1024 * 1024) AS huge"))) {
      h.send("{}");
      assertThat(h.nextError().error().what()).startsWith("A row of the result is larger than the 8 MiB a message can take in");
      h.send("{}");
      assertThat(h.nextError().error().what()).startsWith("A row of the result is larger");
    }
  }

  @Test
  void theTimeLimitCancelsTheStatementOnTheServer() {
    try (var h = query(db.service(), Map.of("sql", "SELECT COUNT(*) AS n FROM fixtures.million a, fixtures.million b, fixtures.million c WHERE a.n + b.n + c.n = -1", "timeLimitSeconds", 1))) {
      long start = System.nanoTime();
      h.send("{}");
      String what = h.nextError().error().what();
      assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofSeconds(15));
      assertThat(what).startsWith("The statement ran past its time limit of 1 s and was cancelled by the database");
      // and the connection is whole afterwards
      h.send("{}");
      assertThat(h.nextError().error().what()).startsWith("The statement ran past its time limit");
    }
    // nothing of it still runs there
    for (int i = 0; i < 50 && !running().equals("0"); i++) sleep(100);
    assertThat(running()).isEqualTo("0");
  }

  private String running() {
    return db.adminColumn("SELECT count(*) FROM information_schema.processlist WHERE db = '" + db.database() + "' AND command = 'Query' AND info LIKE '%million a%'").getFirst();
  }

  @Test
  void aTimeLimitIsAlsoTheLimitOfATransactionAndRollsItBack() {
    db.sql("CREATE TABLE ledger (n int) ENGINE=InnoDB");
    String sql = "INSERT INTO ledger VALUES (1); SELECT COUNT(*) AS n FROM fixtures.million a, fixtures.million b, fixtures.million c WHERE a.n + b.n + c.n = -1";
    try (var h = query(db.service(), Map.of("sql", sql, "transaction", "several-statements", "timeLimitSeconds", 1, "result", "first-row"))) {
      h.send("{}");
      assertThat(h.nextError().error().what()).startsWith("The statement ran past its time limit of 1 s").endsWith("its changes were rolled back.");
    }
    assertThat(db.one("SELECT count(*) FROM ledger")).isEqualTo("0");
  }

  @Test
  void aFullPoolMakesAMessageWaitThenRefusesItInWords() throws Exception {
    MysqlService one = new MysqlService("127.0.0.1", db.port(), db.database(), TestDb.USER, TestDb.PASSWORD, "disable", false, 1, 10);
    try (var busy = query(one, Map.of("sql", "SELECT SLEEP(:s)", "parameters", List.of(Map.of("name", "s", "path", "payload.s")), "result", "nothing"));
        var other = query(one, Map.of("sql", "SELECT 1 AS one", "result", "first-row"))) {
      // a short hold: the other waits for the one connection, then runs
      busy.send("{\"s\": 2}");
      Thread.sleep(500);
      long start = System.nanoTime();
      other.send("{}");
      assertThat(other.next("out").payload().toString()).isEqualTo("{\"one\":1}");
      assertThat(Duration.ofNanos(System.nanoTime() - start)).isGreaterThan(Duration.ofMillis(1000));
      busy.next("out");
      // a long hold: the other gives up after the pool's wait, in words
      busy.send("{\"s\": 14}");
      Thread.sleep(500);
      other.send("{}");
      String what = other.poll("error", Duration.ofSeconds(20)).error().what();
      assertThat(what).isEqualTo("Not run: No connection of service db came free within 10 s: all 1 are in use (raise Most connections in the service, or send fewer messages at once).");
      assertThat(other.alarm()).as("a busy pool is not an unreachable database").isNull();
      CompletableFuture.runAsync(() -> busy.poll("out", Duration.ofSeconds(20))).get();
    }
  }
}
