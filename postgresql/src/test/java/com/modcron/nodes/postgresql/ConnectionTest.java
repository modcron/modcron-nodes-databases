// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.postgresql;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.testing.NodeHarness;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/**
 * Reaching the database: one alarm naming the cause, never the address or a secret, cleared on
 * connect; a statement that may have reached the server never sent again; a connection that fails
 * before it was sent replaced once.
 */
class ConnectionTest {
  @RegisterExtension static final TestPostgres PG = new TestPostgres();

  @BeforeAll
  static void tables() {
    PG.sql("CREATE SEQUENCE tries");
    PG.sql("CREATE TABLE done (n bigint)");
  }

  static NodeHarness query(PostgresqlService service, String sql) {
    return NodeHarness.of(PostgresqlQuery.class)
        .service("db", service)
        .config(Map.of("service", "db", "sql", sql, "result", "first-row"))
        .start();
  }

  static String refused(NodeHarness h) {
    h.send("{}");
    return h.poll("error", Duration.ofSeconds(30)).error().what();
  }

  /** Nothing the operator sees holds the address, the port or the password. */
  static void saysNothingSecret(NodeHarness h, String what, String password) {
    for (String said : List.of(what, h.alarm() == null ? "" : h.alarm().text(), String.join("\n", h.log()))) {
      assertThat(said).doesNotContain(password).doesNotContain("127.0.0.1").doesNotContain(":" + PG.port());
    }
  }

  @Test
  void aWrongPasswordIsASignInAlarmAndAnErrorThatNeverHoldsThePassword() {
    String wrong = "not-the-pw-Qq7";
    try (var h = query(PG.service(wrong), "SELECT 1 AS one")) {
      String what = refused(h);
      assertThat(what).isEqualTo("Not run: Cannot reach the database of service db: it refused the sign-in (check User and Password, and the server's pg_hba.conf).");
      assertThat(h.alarm().text()).isEqualTo("Cannot reach the database of service db: it refused the sign-in (check User and Password, and the server's pg_hba.conf). Each message tries again.");
      saysNothingSecret(h, what, wrong);
    }
  }

  @Test
  void anUnknownDatabaseIsSaidSo() {
    var service = new PostgresqlService("127.0.0.1", PG.port(), "no_such_db", TestPostgres.USER, TestPostgres.PASSWORD, "disable", false, null, null);
    try (var h = query(service, "SELECT 1 AS one")) {
      String what = refused(h);
      assertThat(what).contains("the database named in the service does not exist there");
      saysNothingSecret(h, what, TestPostgres.PASSWORD);
    }
  }

  @Test
  void aServerThatIsNotThereIsRefusedConnection() throws Exception {
    int unused;
    try (var s = new java.net.ServerSocket(0)) {
      unused = s.getLocalPort();
    }
    var service = new PostgresqlService("127.0.0.1", unused, PG.database(), TestPostgres.USER, TestPostgres.PASSWORD, "disable", false, null, null);
    try (var h = query(service, "SELECT 1 AS one")) {
      String what = refused(h);
      assertThat(what).contains("it refused the connection (is it running, and on that port?)");
      assertThat(what).doesNotContain(String.valueOf(unused));
      assertThat(h.alarm().text()).contains("it refused the connection").doesNotContain(String.valueOf(unused));
      assertThat(String.join("\n", h.log())).doesNotContain(String.valueOf(unused));
      saysNothingSecret(h, what, TestPostgres.PASSWORD);
    }
  }

  @Test
  void tlsRequiredAgainstAServerWithoutTlsIsSaidInWords() {
    try (var h = query(PG.service("127.0.0.1", "require", false), "SELECT 1 AS one")) {
      String what = refused(h);
      assertThat(what).contains("TLS: the server does not offer TLS, and the service's TLS is require");
      assertThat(h.alarm().text()).contains("TLS: the server does not offer TLS");
    }
    // prefer goes on without TLS when the server has none
    try (var h = query(PG.service("127.0.0.1", "prefer", false), "SELECT 1 AS one")) {
      h.send("{}");
      assertThat(h.next("out").payload().toString()).isEqualTo("{\"one\":1}");
    }
  }

  @Test
  void aStatementThatMayHaveReachedTheServerIsNeverSentAgain() throws Exception {
    PG.sql("TRUNCATE done");
    PG.sql("ALTER SEQUENCE tries RESTART");
    // the statement takes a number, then waits; its connection is ended while it waits. Sent a
    // second time, it would take a second number
    try (var h =
            NodeHarness.of(PostgresqlQuery.class)
                .service("db", PG.service())
                .config(Map.of("service", "db", "sql", "INSERT INTO done SELECT n FROM (SELECT nextval('tries') AS n, pg_sleep(3)) x", "result", "nothing"))
                .start();
        ScheduledExecutorService later = Executors.newSingleThreadScheduledExecutor()) {
      h.send("{}");
      later.schedule(PG::terminateModcronConnections, 1, TimeUnit.SECONDS);
      String what = h.poll("error", Duration.ofSeconds(20)).error().what();
      assertThat(what).startsWith("The connection to the database was lost while the statement ran: it may or may not have taken effect, so it was not sent again.");
      Thread.sleep(3500); // long enough for a second try to have run
    }
    assertThat(PG.one("SELECT last_value FROM tries")).as("the statement ran once").isEqualTo("1");
    assertThat(PG.one("SELECT is_called FROM tries")).isEqualTo("t");
    assertThat(PG.one("SELECT count(*) FROM done")).isEqualTo("0");
  }

  @Test
  void aConnectionThatFailsBeforeTheStatementIsSentIsReplacedOnce() throws Exception {
    try (var h = query(PG.service(), "SELECT 2 AS two")) {
      h.send("{}");
      h.next("out");
      // the pool's connection is ended at once; taken again within the pool's half second it is
      // not checked, so it fails at the node's session settings, before the statement
      PG.terminateModcronConnections();
      h.send("{}");
      assertThat(h.next("out").payload().toString()).isEqualTo("{\"two\":2}");
      assertThat(h.log()).anyMatch(l -> l.contains("A pooled connection failed before the statement was sent"));
    }
  }
}
