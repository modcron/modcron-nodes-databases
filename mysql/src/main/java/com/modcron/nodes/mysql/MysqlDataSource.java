// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.mysql;

import java.io.PrintWriter;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.util.Properties;
import java.util.logging.Logger;
import javax.net.ssl.SSLSocketFactory;
import javax.sql.DataSource;
import org.mariadb.jdbc.Driver;

/**
 * Connections to one MySQL or MariaDB database, made by the driver directly: what the pool is
 * given, and what a simulation connects with.
 *
 * <p>Never through {@code java.sql.DriverManager}: it cannot see a plugin's class loader, and a
 * driver registered there would hold this plugin's class loader for as long as the server runs.
 * The driver's own data sources go through it, so this one calls {@link Driver#connect} on an
 * instance of its own, and takes the driver out of {@code DriverManager} as soon as its class has
 * put itself there.
 */
final class MysqlDataSource implements DataSource, AutoCloseable {
  /** The driver, used directly; never registered with DriverManager. */
  private static final Driver DRIVER = driver();

  private static Driver driver() {
    Driver d = new Driver(); // loading the class registers it with DriverManager
    try {
      java.sql.DriverManager.deregisterDriver(registered());
    } catch (SQLException e) {
      throw new IllegalStateException("The MySQL driver could not be taken out of DriverManager", e);
    }
    return d;
  }

  /** The driver DriverManager holds, if the driver's class put one there. */
  private static java.sql.Driver registered() {
    for (var e = java.sql.DriverManager.drivers().iterator(); e.hasNext(); ) {
      java.sql.Driver d = e.next();
      if (d.getClass() == Driver.class) return d;
    }
    return new Driver();
  }

  /** How long a connection may take to be made, the TLS handshake included, in seconds. */
  static final int CONNECT_SECONDS = 10;

  /**
   * How long the driver waits for the server's answer outside a statement (signing in, the pool's
   * checks), in seconds. A statement sets its own wait from its time limit.
   */
  static final int SOCKET_SECONDS = 30;

  /** The most bytes a result the driver reads may hold in one packet (the server's own limit applies too). */
  static final int MAX_PACKET_BYTES = 8 << 20;

  private final String url;
  private final Properties properties;
  private final String tlsToken;

  /**
   * A data source for these settings. {@code tls} is the host's socket factory (checked, or not
   * when the service says so); unused when TLS is disabled.
   */
  MysqlDataSource(Settings s, SSLSocketFactory tls) {
    String host = s.host().contains(":") && !s.host().startsWith("[") ? "[" + s.host() + "]" : s.host();
    this.url =
        "jdbc:mariadb://"
            + host
            + ":"
            + s.port()
            + "/"
            + URLEncoder.encode(s.database(), StandardCharsets.UTF_8).replace("+", "%20");
    Properties p = new Properties();
    p.setProperty("user", s.user());
    p.setProperty("password", s.password());
    if (s.tls().equals("disable")) {
      p.setProperty("sslMode", "disable");
      p.setProperty("allowPublicKeyRetrieval", "true"); // caching_sha2_password signs in with the server's RSA key without TLS
      tlsToken = null;
    } else {
      // the sign-in is never sent in the clear when TLS is required; prefer goes on without TLS
      // only when the server offers none ("allow")
      p.setProperty("sslMode", s.tls().equals("require") ? "verify-full" : "allow");
      if (!s.tls().equals("require")) p.setProperty("allowPublicKeyRetrieval", "true");
      tlsToken = TlsSockets.register(tls, s.checksCertificate());
      p.setProperty("tlsSocketType", TlsSockets.TYPE);
      p.setProperty(TlsSockets.TOKEN_PROPERTY, tlsToken);
    }
    p.setProperty("connectTimeout", String.valueOf(CONNECT_SECONDS * 1000));
    p.setProperty("socketTimeout", String.valueOf(SOCKET_SECONDS * 1000));
    p.setProperty("tcpKeepAlive", "true");
    // values travel to the server apart from the SQL, in the binary protocol, and are never written
    // into the SQL text (nor into the driver's error messages)
    p.setProperty("useServerPrepStmts", "true");
    p.setProperty("cachePrepStmts", "false");
    p.setProperty("allowMultiQueries", "false");
    p.setProperty("allowLocalInfile", "false");
    p.setProperty("permitRedirect", "false");
    p.setProperty("useAffectedRows", "true"); // rows changed, as the help says
    p.setProperty("tinyInt1isBit", "false"); // TINYINT(1) is a number
    p.setProperty("transformedBitIsBoolean", "false");
    p.setProperty("yearIsDateType", "false");
    p.setProperty("maxAllowedPacket", String.valueOf(MAX_PACKET_BYTES));
    p.setProperty("connectionAttributes", "program_name:Modcron");
    p.setProperty("useCompression", "false");
    this.properties = p;
  }

  @Override
  public Connection getConnection() throws SQLException {
    // the driver finds its TLS plugin through the service files of the context class loader
    Thread t = Thread.currentThread();
    ClassLoader before = t.getContextClassLoader();
    t.setContextClassLoader(MysqlDataSource.class.getClassLoader());
    Connection c;
    try {
      c = DRIVER.connect(url, properties);
    } catch (LinkageError missing) {
      // The driver reached for a part this plugin does not bundle (an Error, which nothing above
      // catches: the pool would only say that no connection came free).
      throw new MissingPart(missingPart(missing), missing);
    } finally {
      t.setContextClassLoader(before);
      TlsSockets.clear(); // a thread that lives on must not hold what a failed connect left
    }
    if (c == null) throw new SQLException("The MySQL driver did not take the address");
    return c;
  }

  /** A connection that cannot be made because the driver needs a part this plugin does not include. */
  static final class MissingPart extends SQLException {
    private static final long serialVersionUID = 1L;

    MissingPart(String words, Throwable cause) {
      super(words, cause);
    }
  }

  /** The words for a driver part that is not in this plugin; never the address or a secret. */
  static String missingPart(LinkageError e) {
    String said = String.valueOf(e.getMessage()).toLowerCase(java.util.Locale.ROOT);
    if (said.contains("win32") || said.contains("waffle") || said.contains("jna") || said.contains("sspi")) {
      return "The driver needs Windows SSPI sign-in support, which this plugin does not include: use password sign-in for the user";
    }
    return "The MySQL driver needs a part this plugin does not include, so it cannot sign in this way: use password sign-in for the user";
  }

  @Override
  public Connection getConnection(String username, String password) throws SQLException {
    throw new SQLFeatureNotSupportedException("The service's own user is used");
  }

  /** Lets go of the TLS settings this data source registered. */
  @Override
  public void close() {
    TlsSockets.unregister(tlsToken);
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
