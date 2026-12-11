// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.sqlserver;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.sql.SQLException;
import java.util.Properties;
import org.junit.jupiter.api.Test;

/**
 * The one sign-in is SQL Server's own, with a user and password, and nothing of the driver's other
 * ones is ever set (they need libraries this plugin does not carry, and the driver loads those only
 * when asked to). Needs no server.
 */
class SignInTest {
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
}
