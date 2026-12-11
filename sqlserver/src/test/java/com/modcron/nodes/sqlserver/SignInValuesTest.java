// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.sqlserver;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.sql.SQLException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/** Against a real SQL Server (the tester supplies it; skipped in words without one). */
class SignInValuesTest {
  @RegisterExtension static final TestSqlServer SQL = new TestSqlServer();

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
