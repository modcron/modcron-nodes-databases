// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.mysql;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import javax.net.ssl.SSLSocketFactory;
import org.junit.jupiter.api.Test;

/**
 * The pools of the mysql service against a real MariaDB and a real MySQL: one per distinct
 * setting, shared, opened lazily, closed with its last node; at most Most connections, a wait for
 * one that comes free; and the causes of a failed connection in words.
 */
class PoolTest extends Both {
  static final SSLSocketFactory CHECKED = (SSLSocketFactory) SSLSocketFactory.getDefault();

  Settings settings(String password, int most) throws Exception {
    return new MysqlService("127.0.0.1", db.port(), db.database(), TestDb.USER, password, "disable", false, most, 10).settings();
  }

  static String one(Connection c, String sql) throws SQLException {
    try (Statement s = c.createStatement(); ResultSet r = s.executeQuery(sql)) {
      r.next();
      return r.getString(1);
    }
  }

  @Test
  void equalSettingsShareOnePoolThatOpensLazilyAndClosesWithItsLastLink() throws Exception {
    int before = Pools.pools();
    Pools.Link a = Pools.open(settings(TestDb.PASSWORD, 4), CHECKED);
    Pools.Link b = Pools.open(settings(TestDb.PASSWORD, 4), CHECKED);
    Pools.Link other = Pools.open(settings(TestDb.PASSWORD, 3), CHECKED);
    assertThat(Pools.pools()).isEqualTo(before + 2);
    assertThat(db.modcronConnections()).as("nothing connected yet").isZero();
    try (Connection c = a.connection()) {
      assertThat(one(c, "SELECT SUBSTRING_INDEX(current_user(), '@', 1)")).isEqualTo(TestDb.USER);
    }
    try (Connection c = b.connection()) {
      assertThat(a.open()).as("b took a's idle connection").isEqualTo(1);
    }
    a.close();
    a.close(); // twice is once
    assertThat(Pools.pools()).isEqualTo(before + 2);
    b.close();
    other.close();
    assertThat(Pools.pools()).isEqualTo(before);
    for (int i = 0; i < 40 && db.modcronConnections() > 0; i++) Thread.sleep(100);
    assertThat(db.modcronConnections()).isZero();
    assertThat(TlsSockets.registered()).isZero();
  }

  @Test
  void aFullPoolGivesAConnectionThatComesFreeAndRefusesAfterItsWait() throws Exception {
    try (Pools.Link link = Pools.open(settings(TestDb.PASSWORD, 1), CHECKED)) {
      Connection held = link.connection();
      Thread.ofVirtual().start(() -> {
        try {
          Thread.sleep(1500);
          held.close();
        } catch (Exception e) {
          throw new IllegalStateException(e);
        }
      });
      long start = System.nanoTime();
      try (Connection c = link.connection()) {
        assertThat(Duration.ofNanos(System.nanoTime() - start)).isGreaterThan(Duration.ofMillis(1000));
        long waited = System.nanoTime();
        assertThatThrownBy(link::connection)
            .isInstanceOf(SQLException.class)
            .satisfies(e -> assertThat(Failures.connectCause(e)).as("a full pool is no connection failure").isNull());
        assertThat(Duration.ofNanos(System.nanoTime() - waited)).isGreaterThanOrEqualTo(Duration.ofSeconds(Pools.WAIT_SECONDS - 1));
      }
      assertThat(link.open()).isEqualTo(1);
    }
  }

  @Test
  void aRefusedSignInIsSaidAsSuchWithoutThePassword() throws Exception {
    try (Pools.Link link = Pools.open(settings("wrong-pw-9", 1), CHECKED)) {
      assertThatThrownBy(link::connection)
          .isInstanceOf(SQLException.class)
          .satisfies(e -> assertThat(Failures.connectCause(e)).startsWith("it refused the sign-in (check User and Password"))
          .satisfies(e -> assertThat(e.toString()).doesNotContain("wrong-pw-9"));
    }
  }

  @Test
  void aPoolOfTheServersLimitIsSaidAsTooManyConnections() throws Exception {
    // the server takes only so many: a pool of 3 against a user who may hold 1
    db.server().admin(null, "ALTER USER '" + TestDb.USER + "'@'%' WITH MAX_USER_CONNECTIONS 1");
    try (Pools.Link link = Pools.open(settings(TestDb.PASSWORD, 3), CHECKED)) {
      Connection first = link.connection();
      assertThatThrownBy(link::connection)
          .isInstanceOf(SQLException.class)
          .satisfies(e -> assertThat(Failures.connectCause(e)).isNotNull());
      first.close();
    } finally {
      db.server().admin(null, "ALTER USER '" + TestDb.USER + "'@'%' WITH MAX_USER_CONNECTIONS 0");
    }
  }
}
