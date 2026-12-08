// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.postgresql;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.engine.spi.UnverifiedTls;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import javax.net.ssl.SSLSocketFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/**
 * The pools of the postgresql service against a real PostgreSQL: one per distinct setting, shared,
 * opened lazily, closed with its last node; at most Most connections, a wait for one that comes
 * free; and the causes of a failed connection in words.
 */
class PoolTest {
  @RegisterExtension static final TestPostgres PG = new TestPostgres();

  static final SSLSocketFactory CHECKED = (SSLSocketFactory) SSLSocketFactory.getDefault();

  static Settings settings(String password, int most) throws Exception {
    return new PostgresqlService("127.0.0.1", PG.port(), PG.database(), TestPostgres.USER, password, "disable", false, most, 10).settings();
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
    Pools.Link a = Pools.open(settings(TestPostgres.PASSWORD, 4), CHECKED);
    Pools.Link b = Pools.open(settings(TestPostgres.PASSWORD, 4), CHECKED);
    Pools.Link other = Pools.open(settings(TestPostgres.PASSWORD, 3), CHECKED);
    assertThat(Pools.pools()).isEqualTo(before + 2);
    assertThat(PG.modcronConnections()).as("nothing connected yet").isZero();
    try (Connection c = a.connection()) {
      assertThat(one(c, "SELECT current_user")).isEqualTo(TestPostgres.USER);
      assertThat(one(c, "SELECT current_setting('application_name')")).isEqualTo("Modcron");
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
    for (int i = 0; i < 40 && PG.modcronConnections() > 0; i++) Thread.sleep(100);
    assertThat(PG.modcronConnections()).isZero();
    assertThat(TlsSockets.registered()).isZero();
  }

  @Test
  void aFullPoolGivesAConnectionThatComesFreeAndRefusesAfterItsWait() throws Exception {
    try (Pools.Link link = Pools.open(settings(TestPostgres.PASSWORD, 1), CHECKED)) {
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
          .satisfies(e -> assertThat(Failures.connectCause(e)).isEqualTo("it refused the sign-in (check User and Password, and the server's pg_hba.conf)"))
          .satisfies(e -> assertThat(Failures.state(e)).isEqualTo("28P01"));
    }
  }

  @Test
  void tlsRequiredAgainstAServerWithoutTlsIsSaidAsSuch() throws Exception {
    Settings s = new PostgresqlService("127.0.0.1", PG.port(), PG.database(), TestPostgres.USER, TestPostgres.PASSWORD, "require", false, 1, 10).settings();
    try (Pools.Link link = Pools.open(s, CHECKED)) {
      assertThatThrownBy(link::connection)
          .satisfies(e -> assertThat(Failures.connectCause(e)).isEqualTo("TLS: the server does not offer TLS, and the service's TLS is require"));
    }
    // prefer goes on without it
    Settings prefer = new PostgresqlService("127.0.0.1", PG.port(), PG.database(), TestPostgres.USER, TestPostgres.PASSWORD, "prefer", false, 1, 10).settings();
    try (Pools.Link link = Pools.open(prefer, UnverifiedTls.context().getSocketFactory()); Connection c = link.connection()) {
      assertThat(one(c, "SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()")).isEqualTo("f");
    }
  }
}
