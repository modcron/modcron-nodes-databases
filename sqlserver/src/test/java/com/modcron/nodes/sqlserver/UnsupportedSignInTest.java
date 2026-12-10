// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.sqlserver;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.sql.SQLException;
import org.junit.jupiter.api.Test;

/**
 * A server that asks for a sign-in method whose classes the plugin does not carry (Kerberos, NTLM,
 * Microsoft Entra): the driver then fails with a missing class, an Error. It is told as a failed
 * connection, in words, that raises the alarm and returns the pool's slot. Needs no server.
 */
class UnsupportedSignInTest {
  @Test
  void aMissingClassIsAFailedConnectionInWordsNotAnErrorThatRunsPastThePool() {
    assertThatThrownBy(() -> MsDataSource.guarded(() -> {
          throw new NoClassDefFoundError("com/azure/identity/DefaultAzureCredentialBuilder");
        }))
        .isInstanceOf(SQLException.class)
        .satisfies(e -> {
          assertThat(((SQLException) e).getSQLState()).isEqualTo("08001");
          assertThat(Failures.connectCause(e)).startsWith("it asked for a sign-in method this plugin does not support");
          assertThat(e.getMessage()).doesNotContain("azure");
        });
  }

  @Test
  void anOrdinaryFailureIsLeftAlone() {
    SQLException refused = new SQLException("no", "28000");
    assertThatThrownBy(() -> MsDataSource.guarded(() -> {
          throw refused;
        }))
        .isSameAs(refused);
  }

  @Test
  void aFailedConnectLeavesNoConnectionOpenInThePool() throws Exception {
    // nothing listens there: the connect fails, and the pool holds nothing afterwards
    Settings s = new SqlServerService("127.0.0.1", 1, "d", "u", "p", "disable", false, 1, 10).settings();
    try (Pools.Link link = Pools.open(s, TestSqlServer.trust())) {
      assertThatThrownBy(link::connection).isInstanceOf(SQLException.class);
      assertThat(link.open()).isZero();
    }
  }

  @Test
  void aClosedPoolLeavesNoTrustBehind() throws Exception {
    int before = PoolTrust.registered();
    Settings s = new SqlServerService("127.0.0.1", 1, "d", "u", "p", "require", false, 1, 10).settings();
    try (Pools.Link link = Pools.open(s, TestSqlServer.trust())) {
      assertThat(PoolTrust.registered()).isEqualTo(before + 1);
    }
    assertThat(PoolTrust.registered()).isEqualTo(before);
  }
}
