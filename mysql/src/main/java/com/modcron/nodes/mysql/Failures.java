// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.mysql;

import java.net.ConnectException;
import java.net.NoRouteToHostException;
import java.net.SocketTimeoutException;
import java.net.UnknownHostException;
import java.security.cert.CertificateException;
import java.sql.SQLException;
import java.sql.SQLTimeoutException;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLHandshakeException;

/**
 * What went wrong with the database, in words for the operator. The words never hold the
 * database's address or a secret: an alarm names the cause only (refused, sign-in, TLS, unknown
 * database …), and an error the server's own error number, SQLSTATE and message.
 */
final class Failures {
  private Failures() {}

  /** MySQL and MariaDB error numbers this plugin names. */
  static final int ACCESS_DENIED = 1045;
  static final int UNKNOWN_DATABASE = 1049;
  static final int DATABASE_ACCESS_DENIED = 1044;
  static final int TOO_MANY_CONNECTIONS = 1040;
  static final int HOST_NOT_ALLOWED = 1130;
  static final int USER_LIMIT = 1226;
  static final int USER_CONNECTIONS_LIMIT = 1203;
  static final int SERVER_SHUTDOWN = 1053;
  static final int QUERY_INTERRUPTED = 1317;
  static final int MARIADB_TIME_LIMIT = 1969;
  static final int MYSQL_TIME_LIMIT = 3024;
  static final int LOST_CONNECTION = 2013;
  static final int GONE_AWAY = 2006;

  /** Why a connection could not be made, or null if the failure was not in connecting. */
  static String connectCause(Throwable t) {
    for (Throwable c = t; c != null; c = c.getCause()) {
      if (c instanceof UnknownHostException) return "its host name is not known";
      if (c instanceof SSLHandshakeException h && hasCertificateCause(h))
        return "TLS: its certificate is not trusted by this server or does not name the host (put"
            + " its authority in modcron.tls.extra-certificates and restart, or turn on 'Don't"
            + " check the server's certificate' in the service)";
      if (c instanceof SSLException) return "TLS: the TLS handshake failed";
      if (c instanceof ConnectException) return "it refused the connection (is it running, and on that port?)";
      if (c instanceof NoRouteToHostException) return "there is no route to it";
      if (c instanceof SocketTimeoutException) return "it did not answer within " + MysqlDataSource.CONNECT_SECONDS + " s";
      if (c instanceof SQLException e) {
        switch (e.getErrorCode()) {
          case ACCESS_DENIED:
            return "it refused the sign-in (check User and Password, and that the user may sign in from this host)";
          case HOST_NOT_ALLOWED:
            return "it does not allow this host to connect";
          case UNKNOWN_DATABASE, DATABASE_ACCESS_DENIED:
            return "the database named in the service does not exist there, or the user may not use it";
          case SERVER_SHUTDOWN:
            return "it is starting up or shutting down";
          case USER_LIMIT, USER_CONNECTIONS_LIMIT:
            return "it has no connections free for this user (max_user_connections)";
          case TOO_MANY_CONNECTIONS:
            return "it has no connections free (too many connections)";
          default:
            break;
        }
        String m = e.getMessage();
        if (m != null && m.toLowerCase(java.util.Locale.ROOT).contains("ssl not enabled in the server"))
          return "TLS: the server does not offer TLS, and the service's TLS is require";
        if (m != null && m.toLowerCase(java.util.Locale.ROOT).contains("ssl")) return "TLS: the TLS handshake failed";
        if ("28000".equals(e.getSQLState())) return "it refused the sign-in (check User and Password)";
        if ("08".equals(prefix(e)) && e.getCause() == null && e.getErrorCode() == 0 && connecting(e))
          return "it refused the connection";
      }
    }
    return null;
  }

  private static String prefix(SQLException e) {
    String s = e.getSQLState();
    return s == null || s.length() < 2 ? "" : s.substring(0, 2);
  }

  /** Whether the message is the driver's own connect failure (it has no server error number). */
  private static boolean connecting(SQLException e) {
    String m = e.getMessage();
    return m != null && m.contains("Socket fail to connect");
  }

  private static boolean hasCertificateCause(Throwable t) {
    for (Throwable c = t; c != null; c = c.getCause()) {
      if (c instanceof CertificateException) return true;
      if (c.getClass().getName().contains("ValidatorException")) return true;
    }
    String m = t.getMessage();
    return m != null && (m.contains("PKIX") || m.contains("certificate") || m.contains("No subject alternative"));
  }

  /** Whether the connection may have been lost: a failure of the connection, not of the SQL. */
  static boolean connectionLost(SQLException e) {
    if (e instanceof SQLTimeoutException) return false;
    int code = e.getErrorCode();
    if (code == LOST_CONNECTION || code == GONE_AWAY || code == SERVER_SHUTDOWN) return true;
    return "08".equals(prefix(e));
  }

  /** Whether the server cancelled the statement at its time limit. */
  static boolean timedOut(SQLException e) {
    int code = e.getErrorCode();
    return e instanceof SQLTimeoutException
        || code == MARIADB_TIME_LIMIT
        || code == MYSQL_TIME_LIMIT;
  }

  /** The SQLSTATE of the error, or null. */
  static String state(Throwable t) {
    for (Throwable c = t; c != null; c = c.getCause())
      if (c instanceof SQLException e && e.getSQLState() != null) return e.getSQLState();
    return null;
  }

  /**
   * An error from the server in words: its message with its error number and SQLSTATE
   * ("Duplicate entry '…' for key '…' [error 1062, SQLSTATE 23000]"). The driver's own additions
   * (the connection number, the SQL it ran) are left out; never the statement's parameters.
   */
  static String serverWords(SQLException e) {
    String m = e.getMessage();
    if (m == null || m.isBlank()) m = Why.of(e);
    int q = m.indexOf("\nQuery is:");
    if (q >= 0) m = m.substring(0, q);
    m = m.replaceFirst("^\\(conn=\\d+\\) ", "").strip();
    StringBuilder b = new StringBuilder(m);
    if (e.getErrorCode() != 0 || e.getSQLState() != null) {
      b.append(" [");
      if (e.getErrorCode() != 0) b.append("error ").append(e.getErrorCode());
      if (e.getSQLState() != null) b.append(e.getErrorCode() != 0 ? ", " : "").append("SQLSTATE ").append(e.getSQLState());
      b.append(']');
    }
    return b.toString();
  }
}
