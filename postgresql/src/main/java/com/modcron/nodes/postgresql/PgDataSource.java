// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.postgresql;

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
import org.postgresql.Driver;

/**
 * Connections to one PostgreSQL database, made by the driver directly: what the pool is given, and
 * what PostgreSQL Listen connects with.
 *
 * <p>Never through {@code java.sql.DriverManager}: it cannot see a plugin's class loader, and a
 * driver registered there would hold this plugin's class loader for as long as the server runs.
 * The driver's own data sources go through it, so this one calls {@link Driver#connect} on an
 * instance of its own, and takes the driver out of {@code DriverManager} as soon as its class has
 * put itself there.
 */
final class PgDataSource implements DataSource, AutoCloseable {
  /** The driver, used directly; never registered with DriverManager. */
  private static final Driver DRIVER = driver();

  private static Driver driver() {
    Driver d = new Driver(); // loading the class registers it with DriverManager
    try {
      if (Driver.isRegistered()) Driver.deregister();
    } catch (SQLException e) {
      throw new IllegalStateException("The PostgreSQL driver could not be taken out of DriverManager", e);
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

  /** The most bytes the driver takes from the server for one fetch of rows. */
  static final long FETCH_BUFFER_BYTES = 4L << 20;

  private final String url;
  private final Properties properties;
  private final String tlsToken;

  /**
   * A data source for these settings. {@code tls} is the host's socket factory (checked, or not
   * when the service says so); unused when TLS is disabled.
   */
  PgDataSource(Settings s, SSLSocketFactory tls) {
    String host = s.host().contains(":") && !s.host().startsWith("[") ? "[" + s.host() + "]" : s.host();
    this.url =
        "jdbc:postgresql://"
            + host
            + ":"
            + s.port()
            + "/"
            + URLEncoder.encode(s.database(), StandardCharsets.UTF_8).replace("+", "%20");
    Properties p = new Properties();
    p.setProperty("user", s.user());
    // set even when empty: the driver otherwise looks for a password in the server's own
    // environment and files (~/.pgpass), which are not this service's
    p.setProperty("password", s.password());
    p.setProperty("sslmode", s.tls());
    if (!s.tls().equals("disable")) {
      tlsToken = TlsSockets.register(tls, s.checksCertificate());
      p.setProperty(TlsSockets.FACTORY_PROPERTY, TlsSockets.class.getName());
      p.setProperty(TlsSockets.TOKEN_PROPERTY, tlsToken);
    } else {
      tlsToken = null;
    }
    p.setProperty("gssEncMode", "disable");
    p.setProperty("connectTimeout", String.valueOf(CONNECT_SECONDS));
    p.setProperty("loginTimeout", "0"); // a login timeout would run each connect on a thread of its own
    p.setProperty("socketTimeout", String.valueOf(SOCKET_SECONDS));
    p.setProperty("tcpKeepAlive", "true");
    p.setProperty("ApplicationName", "Modcron");
    // a value bound to :name is sent as text of no stated type: PostgreSQL reads it as whatever
    // type the SQL needs there
    p.setProperty("stringtype", "unspecified");
    p.setProperty("maxResultBuffer", String.valueOf(FETCH_BUFFER_BYTES));
    // what each connection keeps of statements it has run: small, as it is held per connection
    p.setProperty("preparedStatementCacheQueries", "32");
    p.setProperty("preparedStatementCacheSizeMiB", "1");
    this.properties = p;
  }

  @Override
  public Connection getConnection() throws SQLException {
    Connection c;
    try {
      c = DRIVER.connect(url, properties);
    } catch (LinkageError missing) {
      // The driver reached for a part this plugin does not bundle (an Error, which nothing above
      // catches: the pool would only say that no connection came free). The one a server can ask
      // for is SSPI sign-in, which loads waffle and jna.
      throw new MissingPart(missingPart(missing), missing);
    }
    if (c == null) throw new SQLException("The PostgreSQL driver did not take the address");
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
      return "The server asks for SSPI sign-in, which this plugin does not do: use password (scram) sign-in in its pg_hba.conf";
    }
    return "The PostgreSQL driver needs a part this plugin does not include, so it cannot sign in this way: use password (scram) sign-in";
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
