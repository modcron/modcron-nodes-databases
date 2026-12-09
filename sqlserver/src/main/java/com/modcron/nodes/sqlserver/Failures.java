// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.sqlserver;

import java.net.ConnectException;
import java.net.NoRouteToHostException;
import java.net.SocketTimeoutException;
import java.net.UnknownHostException;
import java.security.cert.CertificateException;
import java.sql.SQLException;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLHandshakeException;

/**
 * What went wrong with the database, in words for the operator. The words never hold the
 * database's address or a secret: an alarm names the cause only (refused, sign-in, TLS, unknown
 * database …), and an error the server's own message with its error number and SQLSTATE.
 */
final class Failures {
  private Failures() {}

  /** SQL Server's error numbers for a sign-in that failed, and a database that cannot be opened. */
  private static final int LOGIN_FAILED = 18456;

  private static final int CANNOT_OPEN_DATABASE = 4060;

  /** Why a connection could not be made, or null if the failure was not in connecting. */
  static String connectCause(Throwable t) {
    for (Throwable c = t; c != null; c = c.getCause()) {
      if (c instanceof UnknownHostException) return "its host name is not known";
      if (c instanceof SSLHandshakeException h && hasCertificateCause(h)) return certificate();
      if (c instanceof SSLException) return "TLS: the TLS handshake failed";
      if (c instanceof ConnectException) return refused();
      if (c instanceof NoRouteToHostException) return "there is no route to it";
      if (c instanceof SocketTimeoutException) return "it did not answer within " + MsDataSource.CONNECT_SECONDS + " s";
      if (c instanceof SQLException e) {
        if (unsupportedSignIn(e)) return "it asked for a sign-in method this plugin does not support (only SQL Server sign-in with a user and password is: use a SQL login, not Windows, Kerberos or Microsoft Entra)";
        if (e.getErrorCode() == LOGIN_FAILED)
          return "it refused the sign-in (check User and Password, and that the server allows SQL Server sign-in)";
        if (e.getErrorCode() == CANNOT_OPEN_DATABASE)
          return "the database named in the service does not exist there, or the user may not open it";
        String m = e.getMessage() == null ? "" : e.getMessage();
        if (m.contains("PKIX") || m.contains("No subject alternative") || m.contains("certificate_unknown")
            || m.contains("trustServerCertificate") || m.contains("hostNameInCertificate")
            || m.contains("not match the host"))
          return certificate();
        if (m.contains("secure connection") || m.contains("SSL encryption") || m.contains("TLS"))
          return "TLS: the TLS handshake failed";
        if (m.contains("Connection refused")) return refused();
        if (m.contains("UnknownHostException") || m.contains("host name is not known")) return "its host name is not known";
        if (m.contains("timed out") && "08001".equals(e.getSQLState()))
          return "it did not answer within " + MsDataSource.CONNECT_SECONDS + " s";
        if ("08001".equals(e.getSQLState()) && m.contains("TCP/IP connection"))
          return "it could not be reached (is it running, and on that port?)";
        if (e.getErrorCode() == 233 || e.getErrorCode() == 18451)
          return "it refused the sign-in";
      }
    }
    return null;
  }

  private static boolean unsupportedSignIn(SQLException e) {
    return MsDataSource.NOT_SUPPORTED.equals(e.getMessage());
  }

  private static String refused() {
    return "it refused the connection (is it running, and on that port?)";
  }

  private static String certificate() {
    return "TLS: its certificate is not trusted by Java's own certificate authorities on this server"
        + " (the authorities added in modcron.tls.extra-certificates are not used for SQL Server"
        + " yet) or does not name the host (turn on 'Don't check the server's certificate' in the"
        + " service)";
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
    // 596: the session was killed (the server's own words: "the session is in the kill state"),
    // 6005: the server is shutting down
    if (e.getErrorCode() == 596 || e.getErrorCode() == 6005) return true;
    String s = e.getSQLState();
    return s != null && s.startsWith("08");
  }

  /** The SQLSTATE of the error, or null. */
  static String state(Throwable t) {
    for (Throwable c = t; c != null; c = c.getCause())
      if (c instanceof SQLException e && e.getSQLState() != null) return e.getSQLState();
    return null;
  }

  /** Whether the server cancelled the statement because its time limit ran out. */
  static boolean timedOut(SQLException e) {
    String m = e.getMessage() == null ? "" : e.getMessage();
    return m.contains("query has timed out") || "HYT00".equals(e.getSQLState()) && e.getErrorCode() == 0;
  }

  /**
   * An error from the server in words: its message, error number and SQLSTATE ("Violation of
   * PRIMARY KEY constraint … Cannot insert duplicate key …"). Never the statement's parameters
   * (the server's message may quote a value, which is the flow's own data).
   */
  static String serverWords(SQLException e) {
    String m = Why.of(e);
    String number = e.getErrorCode() > 0 ? "SQL Server error " + e.getErrorCode() : "";
    String state = e.getSQLState() == null ? "" : "SQLSTATE " + e.getSQLState();
    String tags = number.isEmpty() ? state : state.isEmpty() ? number : number + ", " + state;
    return m + (tags.isEmpty() ? "" : " [" + tags + "]");
  }
}
