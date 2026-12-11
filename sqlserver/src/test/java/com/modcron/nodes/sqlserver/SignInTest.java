// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.sqlserver;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.sql.SQLException;
import java.util.Properties;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/**
 * The one sign-in is SQL Server's own, with a user and password, and nothing of the driver's other
 * ones is ever set (they need libraries this plugin does not carry, and the driver loads those only
 * when asked to). Needs no server.
 */
class SignInTest {
  @RegisterExtension static final TestSqlServer SQL = new TestSqlServer();

  private static Properties properties(String tls, boolean skip) throws Exception {
    Settings s = new SqlServerService("127.0.0.1", 1, "d", "u", "p", tls, skip, 1, 10).settings();
    try (MsDataSource source = new MsDataSource(s, TestSqlServer.trust())) {
      return source.properties();
    }
  }

  @Test
  void onlyTheUserAndPasswordSignInIsAskedForAndNoOptionalOneIsSet() throws Exception {
    for (String tls : new String[] {"require", "disable"}) {
      Properties p = properties(tls, false);
      assertThat(p.getProperty("authentication")).isEqualTo("NotSpecified");
      assertThat(p.getProperty("integratedSecurity")).isEqualTo("false");
      assertThat(p.getProperty("columnEncryptionSetting")).isEqualTo("Disabled");
      assertThat(p.getProperty("useFmtOnly")).isEqualTo("false");
      // none of the properties that choose Windows, Kerberos, Entra, tokens, certificates, Key Vault or an enclave
      assertThat(p.stringPropertyNames()).noneMatch(k -> {
        String n = k.toLowerCase();
        return n.contains("token") || n.contains("keyvault") || n.contains("keystore") || n.contains("clientcert")
            || n.contains("clientkey") || n.contains("enclave") || n.contains("kerberos") || n.contains("jaas")
            || n.contains("gsscredential") || n.contains("msi") || n.contains("clientsecret") || n.contains("aadsecure")
            || n.contains("serverspn") || n.contains("domain");
      });
    }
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

  /**
   * The service's free-text fields (Database, User, Password) reach the driver as property values,
   * never as a connection string, so a value with a driver option in it stays a value: against a real
   * server it is only a database or login that does not exist (the server says so, with its own error), never a different sign-in. (Host
   * refuses ';' and the like in the service's own check.)
   */
  @Test
  void aDriverOptionInADatabaseUserOrPasswordStaysAValue() throws Exception {
    String option = ";authentication=ActiveDirectoryPassword;integratedSecurity=true;encrypt=strict;";
    String[][] fields = {{SQL.database() + option, TestSqlServer.USER, TestSqlServer.PASSWORD},
        {SQL.database(), TestSqlServer.USER + option, TestSqlServer.PASSWORD},
        {SQL.database(), TestSqlServer.USER, TestSqlServer.PASSWORD + option}};
    for (String[] f : fields) {
      Settings s = new SqlServerService("127.0.0.1", SQL.port(), f[0], f[1], f[2], "disable", false, 1, 10).settings();
      try (MsDataSource source = new MsDataSource(s, TestSqlServer.trust())) {
        assertThatThrownBy(source::getConnection)
            .isInstanceOf(SQLException.class)
            // the server's own refusal of that database or login (4060 cannot open the database, 18456
            // login failed): the text was taken as the value it is, and the sign-in stayed SQL Server's own
            .satisfies(e -> assertThat(((SQLException) e).getErrorCode()).isIn(4060, 18456));
      }
    }
  }
}
