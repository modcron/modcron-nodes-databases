// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.sqlserver;

import com.microsoft.sqlserver.jdbc.SQLServerDriver;
import java.io.PrintWriter;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.util.Properties;
import java.util.logging.Logger;
import javax.net.ssl.X509TrustManager;
import javax.sql.DataSource;

/**
 * Connections to one SQL Server database, made by the driver directly: what the pool is given, and
 * what a test run connects with.
 *
 * <p>Never through {@code java.sql.DriverManager}: it cannot see a plugin's class loader, and a
 * driver registered there would hold this plugin's class loader for as long as the server runs.
 * This one calls {@link SQLServerDriver#connect} on an instance of its own, and takes the driver out
 * of {@code DriverManager} as soon as its class has put itself there.
 *
 * <p>TLS is the driver's own (it runs inside the TDS stream, so a host's socket factory cannot be
 * used): with the certificate checked, the chain is checked by the host's trust manager (the
 * authorities this server trusts, the operator's added ones too) and the driver checks the server's
 * name against Host; with 'Don't check the server's certificate' it takes any.
 */
final class MsDataSource implements DataSource, AutoCloseable {
  /** The driver, used directly; never registered with DriverManager. */
  private static final SQLServerDriver DRIVER = driver();

  private static SQLServerDriver driver() {
    SQLServerDriver d = new SQLServerDriver(); // loading the class registers it with DriverManager
    try {
      if (SQLServerDriver.isRegistered()) SQLServerDriver.deregister();
    } catch (SQLException e) {
      throw new IllegalStateException("The SQL Server driver could not be taken out of DriverManager", e);
    }
    return d;
  }

  /** How long a connection may take to be made, the TLS handshake included, in seconds. */
  static final int CONNECT_SECONDS = 10;

  /**
   * How long the driver waits for the server's answer outside a statement (signing in, the pool's
   * checks), in seconds. A statement sets its own wait from its time limit.
   */
  static final int SOCKET_SECONDS = 30;

  private final Properties properties;

  /** The text under which the host's trust is registered for the driver, or null when none is. */
  private final String trustId;

  /**
   * A data source for these settings. {@code trust} is the host's trust manager for a checked
   * certificate; it is used only when TLS is on and the certificate is checked.
   */
  MsDataSource(Settings s, X509TrustManager trust) {
    Properties p = new Properties();
    p.setProperty("serverName", s.host());
    p.setProperty("portNumber", String.valueOf(s.port()));
    p.setProperty("databaseName", s.database());
    p.setProperty("user", s.user());
    p.setProperty("password", s.password());
    p.setProperty("encrypt", s.tls().equals("disable") ? "false" : "true");
    // with encrypt=false the driver still encrypts the sign-in, and checks the certificate for it
    // unless told not to: with TLS disabled there is no certificate worth checking (the service
    // says so), so any is taken; otherwise only when the service says to
    p.setProperty("trustServerCertificate", String.valueOf(s.skipTlsChecks() || s.tls().equals("disable")));
    boolean checked = s.checksCertificate() && !s.tls().equals("disable");
    this.trustId = checked ? PoolTrust.register(trust, s.host()) : null;
    if (checked) {
      p.setProperty("trustManagerClass", PoolTrust.class.getName());
      p.setProperty("trustManagerConstructorArg", trustId);
    }
    p.setProperty("loginTimeout", String.valueOf(CONNECT_SECONDS));
    p.setProperty("socketTimeout", String.valueOf(SOCKET_SECONDS * 1000));
    p.setProperty("applicationName", "Modcron");
    p.setProperty("applicationIntent", "ReadWrite");
    // each statement is made once and run once: no handles kept on the server or in the driver
    p.setProperty("disableStatementPooling", "true");
    p.setProperty("statementPoolingCacheSize", "0");
    p.setProperty("enablePrepareOnFirstPreparedStatementCall", "false");
    // adaptive: rows are read from the stream as the node asks for them, not all at once
    p.setProperty("responseBuffering", "adaptive");
    p.setProperty("selectMethod", "direct");
    // text parameters are nvarchar: no value is changed by a code page
    p.setProperty("sendStringParametersAsUnicode", "true");
    // a value bound as time keeps its fractions
    p.setProperty("sendTimeAsDatetime", "false");
    this.properties = p;
  }

  @Override
  public Connection getConnection() throws SQLException {
    Connection c = guarded(() -> DRIVER.connect("jdbc:sqlserver://", properties));
    if (c == null) throw new SQLException("The SQL Server driver did not take the address");
    return c;
  }

  /** What makes a connection. */
  interface Connect {
    Connection open() throws SQLException;
  }

  /**
   * Makes the connection; a class the driver needs and this plugin does not carry (the driver loads
   * the libraries of Kerberos, NTLM, Microsoft Entra or Always Encrypted only when a server asks for
   * those) comes as an {@code Error}, which would run past the pool and leave its connection slot
   * counted: it is turned into a failed connection, in words, like any other.
   */
  static Connection guarded(Connect connect) throws SQLException {
    try {
      return connect.open();
    } catch (LinkageError e) {
      throw new SQLException(NOT_SUPPORTED, "08001", e);
    }
  }

  /** The words for a sign-in method or feature this plugin does not carry. */
  static final String NOT_SUPPORTED =
      "The database asked for a sign-in method or feature this plugin does not support (only SQL Server"
          + " sign-in with a user and password is)";

  @Override
  public Connection getConnection(String username, String password) throws SQLException {
    throw new SQLFeatureNotSupportedException("The service's own user is used");
  }

  @Override
  public void close() {
    PoolTrust.unregister(trustId);
  }

  @Override
  public PrintWriter getLogWriter() {
    return null;
  }

  @Override
  public void setLogWriter(PrintWriter out) {}

  @Override
  public void setLoginTimeout(int seconds) {}

  @Override
  public int getLoginTimeout() {
    return 0;
  }

  @Override
  public Logger getParentLogger() throws SQLFeatureNotSupportedException {
    throw new SQLFeatureNotSupportedException();
  }

  @Override
  public <T> T unwrap(Class<T> iface) throws SQLException {
    if (iface.isInstance(this)) return iface.cast(this);
    throw new SQLException("Not a wrapper of " + iface.getName());
  }

  @Override
  public boolean isWrapperFor(Class<?> iface) {
    return iface.isInstance(this);
  }
}
