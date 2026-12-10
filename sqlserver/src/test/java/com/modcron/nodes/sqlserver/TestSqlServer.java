// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.sqlserver;

import com.microsoft.sqlserver.jdbc.SQLServerDriver;
import java.net.URI;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.extension.AfterAllCallback;
import org.junit.jupiter.api.extension.BeforeAllCallback;
import org.junit.jupiter.api.extension.ExtensionContext;

/**
 * A real SQL Server for the tests: the one the environment variable {@code MODCRON_TEST_SQLSERVER_URL}
 * names, as {@code sqlserver://administrator:password@host:port} (user and password percent-encoded
 * if they need it). Never a stand-in. Without the variable the tests that need it are skipped, in
 * words, and the rest run: SQL Server is proprietary software that this project does not ship or
 * start (see the README for how to run these tests).
 *
 * <p>Each test class gets a database of its own, owned by a test user that signs in with a password
 * ({@link #USER}, {@link #PASSWORD}); it is dropped when the class ends. Only the administrator
 * creates and drops databases.
 *
 * <pre>{@code @RegisterExtension static final TestSqlServer SQL = new TestSqlServer();}</pre>
 */
final class TestSqlServer implements BeforeAllCallback, AfterAllCallback {
  static final String VARIABLE = "MODCRON_TEST_SQLSERVER_URL";
  static final String USER = "modcron_test";
  static final String PASSWORD = "Pw-Zx81-not-for-words";

  private static final AtomicInteger NUMBER = new AtomicInteger();
  private static final SQLServerDriver DRIVER = new SQLServerDriver();

  private String host;
  private int port;
  private String administrator;
  private String administratorPassword;
  private String database;

  /** Whether the environment names a server. */
  static boolean configured() {
    String v = System.getenv(VARIABLE);
    return v != null && !v.isBlank();
  }

  @Override
  public void beforeAll(ExtensionContext context) {
    if (!configured() && "1".equals(System.getenv("MODCRON_TEST_REQUIRE_SERVERS")))
      throw new IllegalStateException(VARIABLE + " is not set (MODCRON_TEST_REQUIRE_SERVERS=1)");
    Assumptions.assumeTrue(
        configured(),
        "Skipped: no real SQL Server to test against. Set "
            + VARIABLE
            + " to sqlserver://user:password@host:port (see the README).");
    URI u = URI.create(System.getenv(VARIABLE).strip());
    host = u.getHost();
    port = u.getPort() < 0 ? 1433 : u.getPort();
    String[] up = u.getRawUserInfo().split(":", 2);
    administrator = URLDecoder.decode(up[0], StandardCharsets.UTF_8);
    administratorPassword = URLDecoder.decode(up[1], StandardCharsets.UTF_8);
    database = "t_" + context.getRequiredTestClass().getSimpleName().toLowerCase(Locale.ROOT) + "_" + System.nanoTime() % 100000 + NUMBER.incrementAndGet();
    admin(
        "master",
        "IF SUSER_ID('" + USER + "') IS NULL CREATE LOGIN " + USER + " WITH PASSWORD = '" + PASSWORD + "', CHECK_POLICY = OFF");
    // the tests read the encryption of their own connection from a server view
    admin("master", "GRANT VIEW SERVER STATE TO " + USER);
    admin("master", "CREATE DATABASE " + database);
    admin(database, "CREATE USER " + USER + " FOR LOGIN " + USER + "; ALTER ROLE db_owner ADD MEMBER " + USER);
  }

  @Override
  public void afterAll(ExtensionContext context) {
    if (database == null) return;
    try {
      admin("master", "ALTER DATABASE " + database + " SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE " + database);
    } catch (RuntimeException e) {
      System.err.println("Could not drop test database " + database + ": " + e.getMessage());
    }
  }

  /** The service for this class's database, signing in as the test user (no TLS). */
  SqlServerService service() {
    return service(PASSWORD);
  }

  SqlServerService service(String password) {
    return new SqlServerService("127.0.0.1", port, database, USER, password, "disable", false, null, null);
  }

  /** The service with these TLS settings. */
  SqlServerService service(String tls, boolean skipTlsChecks) {
    return new SqlServerService("127.0.0.1", port, database, USER, PASSWORD, tls, skipTlsChecks, null, null);
  }

  /** The service reaching the server at another address (a proxy's, say), with this class's database. */
  SqlServerService serviceAt(String host, int port) {
    return new SqlServerService(host, port, database, USER, PASSWORD, "disable", false, null, null);
  }

  String host() {
    return host;
  }

  int port() {
    return port;
  }

  String database() {
    return database;
  }

  /** Runs SQL on this class's database as the test user. */
  void sql(String sql) {
    run(database, USER, PASSWORD, sql);
  }

  /** The first column of every row of a query on this class's database, as text. */
  List<String> column(String sql) {
    return column(database, USER, PASSWORD, sql);
  }

  String one(String sql) {
    List<String> c = column(sql);
    return c.isEmpty() ? null : c.getFirst();
  }

  /** Runs SQL as the administrator on a database of this server. */
  void admin(String db, String sql) {
    run(db, administrator, administratorPassword, sql);
  }

  /** The first column of a query run as the administrator. */
  List<String> adminColumn(String sql) {
    return column("master", administrator, administratorPassword, sql);
  }

  /** Connections Modcron has open to this class's database now. */
  int modcronConnections() {
    return Integer.parseInt(
        adminColumn(
                "SELECT count(*) FROM sys.dm_exec_sessions WHERE program_name = 'Modcron' AND database_id = DB_ID('"
                    + database
                    + "')")
            .getFirst());
  }

  /** Ends every Modcron connection to this class's database, as a restart of the server would. */
  void terminateModcronConnections() {
    for (String id :
        adminColumn(
            "SELECT session_id FROM sys.dm_exec_sessions WHERE program_name = 'Modcron' AND database_id = DB_ID('"
                + database
                + "')"))
      admin("master", "KILL " + Integer.parseInt(id));
  }

  /**
   * Holds an exclusive lock on the table of this class's database until closed, from a connection of
   * its own: a statement that reads the table waits for it, as long as the test wants and exactly as
   * long (a WAITFOR is no good for this: the clock of the server here runs unevenly).
   */
  AutoCloseable lock(String table) {
    try {
      Connection c = connect(database, USER, PASSWORD);
      c.setAutoCommit(false);
      try (Statement s = c.createStatement()) {
        s.execute("SELECT * FROM " + table + " WITH (TABLOCKX, HOLDLOCK)");
      }
      java.util.concurrent.atomic.AtomicBoolean released = new java.util.concurrent.atomic.AtomicBoolean();
      return () -> {
        if (!released.compareAndSet(false, true)) return; // twice is once
        try (c) {
          c.rollback();
        }
      };
    } catch (SQLException e) {
      throw new IllegalStateException(e);
    }
  }

  /** Statements of this class's database waiting on a lock now. */
  int waitingForLocks() {
    return Integer.parseInt(
        adminColumn(
                "SELECT count(*) FROM sys.dm_exec_requests WHERE wait_type LIKE 'LCK%' AND database_id = DB_ID('"
                    + database
                    + "')")
            .getFirst());
  }

  private Connection connect(String db, String user, String password) throws SQLException {
    Properties p = new Properties();
    p.setProperty("serverName", host);
    p.setProperty("portNumber", String.valueOf(port));
    p.setProperty("databaseName", db);
    p.setProperty("user", user);
    p.setProperty("password", password);
    // the tests' own connections, with the plain driver on the test class path (not the plugin's)
    p.setProperty("encrypt", "false");
    p.setProperty("trustServerCertificate", "true");
    return DRIVER.connect("jdbc:sqlserver://", p);
  }

  private void run(String db, String user, String password, String sql) {
    try (Connection c = connect(db, user, password); Statement s = c.createStatement()) {
      s.execute(sql);
    } catch (SQLException e) {
      throw new IllegalStateException(e);
    }
  }

  private List<String> column(String db, String user, String password, String sql) {
    try (Connection c = connect(db, user, password);
        Statement s = c.createStatement();
        ResultSet r = s.executeQuery(sql)) {
      List<String> out = new ArrayList<>();
      while (r.next()) out.add(r.getString(1));
      return out;
    } catch (SQLException e) {
      throw new IllegalStateException(e);
    }
  }

  /** The Java trust manager: what a host's verified trust is made of, when no operator adds more. */
  static javax.net.ssl.X509TrustManager trust() {
    try {
      javax.net.ssl.TrustManagerFactory f = javax.net.ssl.TrustManagerFactory.getInstance(javax.net.ssl.TrustManagerFactory.getDefaultAlgorithm());
      f.init((java.security.KeyStore) null);
      for (javax.net.ssl.TrustManager t : f.getTrustManagers()) if (t instanceof javax.net.ssl.X509TrustManager x) return x;
      throw new IllegalStateException("no X509 trust manager");
    } catch (java.security.GeneralSecurityException e) {
      throw new IllegalStateException(e);
    }
  }
}
