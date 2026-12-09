// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.mysql;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.testing.NodeHarness;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/**
 * Reaching the database: one alarm naming the cause, never the address or a secret, cleared on
 * connect; a statement that may have reached the server never sent again; a connection that fails
 * before it was sent replaced once; a dropped connection mid-statement and mid-transaction.
 */
class ConnectionTest extends Both {
  NodeHarness query(MysqlService service, String sql) {
    return NodeHarness.of(MysqlQuery.class)
        .service("db", service)
        .config(Map.of("service", "db", "sql", sql, "result", "first-row"))
        .start();
  }

  static String refused(NodeHarness h) {
    h.send("{}");
    return h.poll("error", Duration.ofSeconds(30)).error().what();
  }

  /** Nothing the operator sees holds the address, the port or the password. */
  void saysNothingSecret(NodeHarness h, String what, String password) {
    for (String said : List.of(what, h.alarm() == null ? "" : h.alarm().text(), String.join("\n", h.log()))) {
      assertThat(said).doesNotContain(password).doesNotContain("127.0.0.1").doesNotContain(":" + db.port());
    }
  }

  @Test
  void aWrongPasswordIsASignInAlarmAndAnErrorThatNeverHoldsThePassword() {
    String wrong = "not-the-pw-Qq7";
    try (var h = query(db.service(wrong), "SELECT 1 AS one")) {
      String what = refused(h);
      String cause = "it refused the sign-in (check User and Password, and that the user may sign in from this host)";
      assertThat(what).isEqualTo("Not run: Cannot reach the database of service db: " + cause + ".");
      assertThat(h.alarm().text()).isEqualTo("Cannot reach the database of service db: " + cause + ". Each message tries again.");
      saysNothingSecret(h, what, wrong);
    }
  }

  @Test
  void anUnknownDatabaseIsSaidSo() {
    var service = new MysqlService("127.0.0.1", db.port(), "no_such_db", TestDb.USER, TestDb.PASSWORD, "disable", false, null, null);
    try (var h = query(service, "SELECT 1 AS one")) {
      String what = refused(h);
      assertThat(what).contains("the database named in the service does not exist there, or the user may not use it");
      saysNothingSecret(h, what, TestDb.PASSWORD);
    }
  }

  @Test
  void aServerThatIsNotThereIsRefusedConnection() throws Exception {
    int unused;
    try (var s = new java.net.ServerSocket(0)) {
      unused = s.getLocalPort();
    }
    var service = new MysqlService("127.0.0.1", unused, db.database(), TestDb.USER, TestDb.PASSWORD, "disable", false, null, null);
    try (var h = query(service, "SELECT 1 AS one")) {
      String what = refused(h);
      assertThat(what).contains("it refused the connection (is it running, and on that port?)");
      assertThat(what).doesNotContain(String.valueOf(unused));
      assertThat(h.alarm().text()).contains("it refused the connection").doesNotContain(String.valueOf(unused));
      assertThat(String.join("\n", h.log())).doesNotContain(String.valueOf(unused));
      saysNothingSecret(h, what, TestDb.PASSWORD);
    }
  }

  @Test
  void aStatementThatMayHaveReachedTheServerIsNeverSentAgain() throws Exception {
    // a function that counts in a table a rollback cannot undo, then the statement waits; its
    // connection is ended while it waits. Sent a second time, it would count a second time
    db.sql("CREATE TABLE tries (n int) ENGINE=MyISAM");
    db.sql("CREATE FUNCTION bump() RETURNS int MODIFIES SQL DATA BEGIN INSERT INTO tries VALUES (1); RETURN 1; END");
    try (var h = query(db.service(), "SELECT bump() AS n, SLEEP(3) AS s");
        ScheduledExecutorService later = Executors.newSingleThreadScheduledExecutor()) {
      h.send("{}");
      later.schedule(db::killConnections, 1, TimeUnit.SECONDS);
      String what = h.poll("error", Duration.ofSeconds(20)).error().what();
      assertThat(what).startsWith("The connection to the database was lost while the statement ran");
      assertThat(what).contains("It was not sent again.");
      Thread.sleep(3500); // long enough for a second try to have run
    }
    assertThat(db.one("SELECT count(*) FROM tries")).as("the statement ran once").isEqualTo("1");
  }

  @Test
  void aTransactionOnAConnectionThatIsLostIsRolledBackByTheDatabase() throws Exception {
    db.sql("CREATE TABLE ledger (n int) ENGINE=InnoDB");
    try (var h =
            NodeHarness.of(MysqlQuery.class)
                .service("db", db.service())
                .config(Map.of("service", "db", "sql", "INSERT INTO ledger VALUES (1); SELECT SLEEP(3) AS s", "transaction", "several-statements", "result", "first-row"))
                .start();
        ScheduledExecutorService later = Executors.newSingleThreadScheduledExecutor()) {
      h.send("{}");
      later.schedule(db::killConnections, 1, TimeUnit.SECONDS);
      String what = h.poll("error", Duration.ofSeconds(20)).error().what();
      assertThat(what).contains("its transaction was not committed, so the database rolls it back. It was not sent again.");
      Thread.sleep(500);
    }
    assertThat(db.one("SELECT count(*) FROM ledger")).isEqualTo("0");
  }

  @Test
  void aConnectionThatFailsBeforeTheStatementIsSentIsReplacedOnce() throws Exception {
    try (var h = query(db.service(), "SELECT 2 AS two")) {
      h.send("{}");
      h.next("out");
      // the pool's connection is ended at once; taken again within the pool's half second it is
      // not checked, so it fails at the node's session settings, before the statement
      db.killConnections();
      h.send("{}");
      assertThat(h.next("out").payload().toString()).isEqualTo("{\"two\":2}");
      assertThat(h.log()).anyMatch(l -> l.contains("A pooled connection failed before the statement was sent"));
    }
  }
}
