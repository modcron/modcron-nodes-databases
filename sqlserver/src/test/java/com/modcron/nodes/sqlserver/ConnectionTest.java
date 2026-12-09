// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.sqlserver;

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
 * connect; a batch that may have reached the server never sent again; a connection that fails
 * before it was sent replaced once.
 */
class ConnectionTest {
  @RegisterExtension static final TestSqlServer SQL = new TestSqlServer();

  @BeforeAll
  static void tables() {
    SQL.sql("CREATE SEQUENCE tries START WITH 1");
    SQL.sql("CREATE TABLE done (n bigint)");
    SQL.sql("CREATE TABLE guard (n int)");
  }

  static NodeHarness query(SqlServerService service, String sql) {
    return NodeHarness.of(SqlServerQuery.class)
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
      assertThat(said).doesNotContain(password).doesNotContain("127.0.0.1").doesNotContain(":" + SQL.port());
    }
  }

  @Test
  void aWrongPasswordIsASignInAlarmAndAnErrorThatNeverHoldsThePassword() {
    String wrong = "not-the-pw-Qq7";
    try (var h = query(SQL.service(wrong), "SELECT 1 AS one")) {
      String what = refused(h);
      assertThat(what).isEqualTo("Not run: Cannot reach the database of service db: it refused the sign-in (check User and Password, and that the server allows SQL Server sign-in).");
      assertThat(h.alarm().text()).isEqualTo("Cannot reach the database of service db: it refused the sign-in (check User and Password, and that the server allows SQL Server sign-in). Each message tries again.");
      saysNothingSecret(h, what, wrong);
    }
  }

  @Test
  void anUnknownDatabaseIsSaidSo() {
    var service = new SqlServerService("127.0.0.1", SQL.port(), "no_such_db", TestSqlServer.USER, TestSqlServer.PASSWORD, "disable", false, null, null);
    try (var h = query(service, "SELECT 1 AS one")) {
      String what = refused(h);
      assertThat(what).contains("the database named in the service does not exist there, or the user may not open it");
      saysNothingSecret(h, what, TestSqlServer.PASSWORD);
    }
  }

  @Test
  void aServerThatIsNotThereIsRefusedConnection() throws Exception {
    int unused;
    try (var s = new java.net.ServerSocket(0)) {
      unused = s.getLocalPort();
    }
    var service = new SqlServerService("127.0.0.1", unused, SQL.database(), TestSqlServer.USER, TestSqlServer.PASSWORD, "disable", false, null, null);
    try (var h = query(service, "SELECT 1 AS one")) {
      String what = refused(h);
      assertThat(what).contains("it refused the connection (is it running, and on that port?)");
      assertThat(what).doesNotContain(String.valueOf(unused));
      assertThat(h.alarm().text()).contains("it refused the connection").doesNotContain(String.valueOf(unused));
      assertThat(String.join("\n", h.log())).doesNotContain(String.valueOf(unused));
      saysNothingSecret(h, what, TestSqlServer.PASSWORD);
    }
  }

  @Test
  void aBatchThatMayHaveReachedTheServerIsNeverSentAgain() throws Exception {
    SQL.sql("TRUNCATE TABLE done");
    SQL.sql("ALTER SEQUENCE tries RESTART WITH 1");
    // the batch takes a number, then waits on a lock; its connection is ended while it waits. Sent
    // a second time, it would take a second number
    try (var lock = SQL.lock("guard");
        var h =
            NodeHarness.of(SqlServerQuery.class)
                .service("db", SQL.service())
                .config(Map.of("service", "db", "sql", "DECLARE @n bigint = NEXT VALUE FOR tries; SELECT count(*) FROM guard; INSERT INTO done VALUES (@n)", "result", "nothing"))
                .start();
        ScheduledExecutorService later = Executors.newSingleThreadScheduledExecutor()) {
      h.send("{}");
      while (SQL.waitingForLocks() == 0) Thread.sleep(50);
      later.schedule(SQL::terminateModcronConnections, 200, TimeUnit.MILLISECONDS);
      String what = h.poll("error", Duration.ofSeconds(20)).error().what();
      assertThat(what).startsWith("The connection to the database was lost while the SQL ran: its transaction was not committed, so the database rolls it back. It was not sent again.");
      Thread.sleep(3000); // long enough for a second try to have run
    }
    assertThat(SQL.one("SELECT NEXT VALUE FOR tries")).as("the batch ran once: it took number 1").isEqualTo("2");
    assertThat(SQL.one("SELECT count(*) FROM done")).isEqualTo("0");
  }

  @Test
  void aConnectionThatFailsBeforeTheBatchIsSentIsReplacedOnce() throws Exception {
    try (var h = query(SQL.service(), "SELECT 2 AS two")) {
      h.send("{}");
      h.next("out");
      // the pool's connection is ended at once; taken again within the pool's half second it is
      // not checked, so it fails at the node's session setting, before the batch
      SQL.terminateModcronConnections();
      h.send("{}");
      assertThat(h.next("out").payload().toString()).isEqualTo("{\"two\":2}");
      assertThat(h.log()).anyMatch(l -> l.contains("A pooled connection failed before the SQL was sent"));
    }
  }
}
