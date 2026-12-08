// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.postgresql;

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
 * The limits of PostgreSQL Query, against a real PostgreSQL: Most rows and the result's size (whole
 * or refused, never cut, the changes rolled back), the server-side cursor, the time limit cancelling
 * on the server, and a pool that is full.
 */
class QueryLimitTest {
  @RegisterExtension static final TestPostgres PG = new TestPostgres();

  @BeforeAll
  static void tables() {
    PG.sql("CREATE SEQUENCE produced");
    PG.sql("CREATE TABLE made (n int)");
  }

  static NodeHarness query(PostgresqlService service, Map<String, Object> config) {
    var m = new java.util.HashMap<String, Object>(config);
    m.put("service", "db");
    return NodeHarness.of(PostgresqlQuery.class).service("db", service).config(m).start();
  }

  @Test
  void rowsPastMostRowsAreRefusedWholeAndTheCursorStopsEarly() {
    PG.sql("ALTER SEQUENCE produced RESTART");
    // each row the server makes takes a number: with a cursor it stops making them soon after the
    // refusal, never all million of them
    try (var h = query(PG.service(), Map.of("sql", "SELECT g, nextval('produced') AS n FROM generate_series(1, 1000000) g", "mostRows", 10_000))) {
      h.send("{}");
      String what = h.nextError().error().what();
      assertThat(what).startsWith("The result has more than 10,000 rows (Most rows): nothing was sent on");
      assertThat(h.received("out")).isEmpty();
    }
    long made = Long.parseLong(PG.one("SELECT last_value FROM produced"));
    assertThat(made).isBetween(10_001L, 10_000L + 2 * PostgresqlQuery.FETCH_ROWS);
  }

  @Test
  void exactlyMostRowsIsWhole() {
    try (var h = query(PG.service(), Map.of("sql", "SELECT g FROM generate_series(1, 1200) g", "mostRows", 1200))) {
      h.send("{}");
      JsonNode rows = h.next("out").payload();
      assertThat(rows.size()).isEqualTo(1200);
      assertThat(rows.get(1199).get("g").asInt()).isEqualTo(1200);
    }
  }

  @Test
  void aResultPastItsSizeIsRefusedAndAnInsertBehindItIsRolledBack() {
    PG.sql("TRUNCATE made");
    try (var h =
        query(PG.service(), Map.of("sql", "INSERT INTO made SELECT g FROM generate_series(1, 9000) g RETURNING n, repeat('x', 500) AS pad"))) {
      h.send("{}");
      String what = h.nextError().error().what();
      assertThat(what).startsWith("The result comes to more than about 4 MiB").contains("rolled back");
    }
    assertThat(PG.one("SELECT count(*) FROM made")).isEqualTo("0");
  }

  @Test
  void oneHugeValueIsRefusedInWordsByTheFetchLimit() {
    try (var h = query(PG.service(), Map.of("sql", "SELECT repeat('x', 5 * 1024 * 1024) AS big"))) {
      h.send("{}");
      assertThat(h.nextError().error().what()).startsWith("The result comes to more than about 4 MiB");
    }
  }

  @Test
  void theTimeLimitCancelsTheStatementOnTheServer() {
    try (var h = query(PG.service(), Map.of("sql", "SELECT pg_sleep(30)", "timeLimitSeconds", 1))) {
      long start = System.nanoTime();
      h.send("{}");
      String what = h.nextError().error().what();
      assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofSeconds(8));
      assertThat(what).startsWith("The statement ran past its time limit of 1 s and was cancelled by the database");
    }
    // nothing of it still runs there
    assertThat(PG.adminColumn("SELECT count(*) FROM pg_stat_activity WHERE query LIKE 'SELECT pg_sleep(30)%' AND state = 'active'"))
        .containsExactly("0");
  }

  @Test
  void aFullPoolMakesAMessageWaitThenRefusesItInWords() throws Exception {
    PostgresqlService one = new PostgresqlService("127.0.0.1", PG.port(), PG.database(), TestPostgres.USER, TestPostgres.PASSWORD, "disable", false, 1, 10);
    try (var busy = query(one, Map.of("sql", "SELECT pg_sleep(:s)", "parameters", List.of(Map.of("name", "s", "path", "payload.s")), "result", "nothing"));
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
