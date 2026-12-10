// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.sqlserver;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/**
 * The pools of the sqlserver service against a real SQL Server: one per distinct setting, shared,
 * opened lazily, closed with its last node; at most Most connections, a wait for one that comes
 * free; and the causes of a failed connection in words.
 */
class PoolTest {
  @RegisterExtension static final TestSqlServer SQL = new TestSqlServer();

  static Settings settings(String password, int most) throws Exception {
    return new SqlServerService("127.0.0.1", SQL.port(), SQL.database(), TestSqlServer.USER, password, "disable", false, most, 10).settings();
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
    Pools.Link a = Pools.open(settings(TestSqlServer.PASSWORD, 4), TestSqlServer.trust());
    Pools.Link b = Pools.open(settings(TestSqlServer.PASSWORD, 4), TestSqlServer.trust());
    Pools.Link other = Pools.open(settings(TestSqlServer.PASSWORD, 3), TestSqlServer.trust());
    assertThat(Pools.pools()).isEqualTo(before + 2);
    assertThat(SQL.modcronConnections()).as("nothing connected yet").isZero();
    try (Connection c = a.connection()) {
      assertThat(one(c, "SELECT SUSER_SNAME()")).isEqualToIgnoringCase(TestSqlServer.USER);
      assertThat(one(c, "SELECT APP_NAME()")).isEqualTo("Modcron");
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
    for (int i = 0; i < 40 && SQL.modcronConnections() > 0; i++) Thread.sleep(100);
    assertThat(SQL.modcronConnections()).isZero();
  }

  @Test
  void aFullPoolGivesAConnectionThatComesFreeAndRefusesAfterItsWait() throws Exception {
    try (Pools.Link link = Pools.open(settings(TestSqlServer.PASSWORD, 1), TestSqlServer.trust())) {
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
    try (Pools.Link link = Pools.open(settings("wrong-pw-9", 1), TestSqlServer.trust())) {
      assertThatThrownBy(link::connection)
          .isInstanceOf(SQLException.class)
          .satisfies(e -> assertThat(Failures.connectCause(e)).isEqualTo("it refused the sign-in (check User and Password, and that the server allows SQL Server sign-in)"));
    }
  }
}
