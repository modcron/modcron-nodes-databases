// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.postgresql;

import java.net.ConnectException;
import java.net.NoRouteToHostException;
import java.net.SocketTimeoutException;
import java.net.UnknownHostException;
import java.security.cert.CertificateException;
import java.sql.SQLException;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLHandshakeException;
import org.postgresql.util.PSQLException;
import org.postgresql.util.ServerErrorMessage;

/**
 * What went wrong with the database, in words for the operator. The words never hold the
 * database's address or a secret: an alarm names the cause only (refused, sign-in, TLS, unknown
 * database …), and an error the SQLSTATE and the server's own message.
 */
final class Failures {
  private Failures() {}

  /** Why a connection could not be made, or null if the failure was not in connecting. */
  static String connectCause(Throwable t) {
    for (Throwable c = t; c != null; c = c.getCause()) {
      if (c instanceof PgDataSource.MissingPart m) return m.getMessage(); // in words, no address
      if (c instanceof UnknownHostException) return "its host name is not known";
      if (c instanceof SSLHandshakeException h && hasCertificateCause(h))
        return "TLS: its certificate is not trusted by this server or does not name the host (put"
            + " its authority in modcron.tls.extra-certificates and restart, or turn on 'Don't"
            + " check the server's certificate' in the service)";
      if (c instanceof SSLException) return "TLS: the TLS handshake failed";
      if (c instanceof ConnectException) return "it refused the connection (is it running, and on that port?)";
      if (c instanceof NoRouteToHostException) return "there is no route to it";
      if (c instanceof SocketTimeoutException) return "it did not answer within " + PgDataSource.CONNECT_SECONDS + " s";
      if (c instanceof SQLException e && e.getSQLState() != null) {
        String state = e.getSQLState();
        switch (state) {
          case "28P01", "28000":
            return "it refused the sign-in (check User and Password, and the server's pg_hba.conf)";
          case "3D000":
            return "the database named in the service does not exist there";
          case "57P03":
            return "it is starting up or shutting down";
          case "53300":
            return "it has no connections free (too many clients)";
          case "08004":
            if (saysSsl(t))
              return "TLS: the server does not offer TLS, and the service's TLS is require";
            return "it refused the connection";
          default:
            break;
        }
      }
    }
    return null;
  }


  /** HikariCP's own words when a node waited for a free connection: "(total=4, active=4, idle=0, waiting=1)". */
  private static final java.util.regex.Pattern POOL_FIGURES =
      java.util.regex.Pattern.compile("\\(total=(\\d+), active=(\\d+)");

  /**
   * Whether the failure is a real wait for a connection of the pool (every one it may open is in use),
   * as against a pool that could not make one: only the first is "all N are in use".
   */
  static boolean poolWait(Throwable t, int most) {
    for (Throwable c = t; c != null; c = c.getCause()) {
      String m = c.getMessage();
      if (m == null) continue;
      java.util.regex.Matcher x = POOL_FIGURES.matcher(m);
      if (x.find()) {
        int total = Integer.parseInt(x.group(1));
        int active = Integer.parseInt(x.group(2));
        return total >= most && active >= total;
      }
    }
    return false;
  }

  /** The names of the exception types in the chain, with no message (a message may hold the address or a secret). */
  static String typesOf(Throwable t) {
    StringBuilder b = new StringBuilder();
    for (Throwable c = t; c != null; c = c.getCause()) {
      if (b.length() > 0) b.append(" <- ");
      b.append(c.getClass().getSimpleName());
    }
    return b.toString();
  }

  /**
   * What to say when a connection could not be had and no known cause was found: "all N are in use"
   * only for a real wait for the pool, else only what is known.
   */
  static String noConnection(String service, Throwable t, int most, int waitSeconds) {
    if (poolWait(t, most))
      return "No connection of service "
          + service
          + " came free within "
          + waitSeconds
          + " s: all "
          + most
          + " are in use (raise Most connections in the service, or send fewer messages at once).";
    return "No connection of service "
        + service
        + " could be made: the driver gave no reason this plugin can show (it may hold the address or a secret); the node's log names the error types.";
  }

  /** Whether any message in the chain is about SSL (the pool's own wrapping has the same state). */
  private static boolean saysSsl(Throwable t) {
    for (Throwable c = t; c != null; c = c.getCause())
      if (c.getMessage() != null && c.getMessage().contains("SSL")) return true;
    return false;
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
    String s = e.getSQLState();
    return s != null && (s.startsWith("08") || s.equals("57P01") || s.equals("57P02"));
  }

  /** The SQLSTATE of the error, or null. */
  static String state(Throwable t) {
    for (Throwable c = t; c != null; c = c.getCause())
      if (c instanceof SQLException e && e.getSQLState() != null) return e.getSQLState();
    return null;
  }

  /**
   * An error from the server in words: its SQLSTATE and message, and its detail and hint when it
   * gives them ("duplicate key value violates unique constraint …"). Never the statement's
   * parameters: the server's detail may quote a value, which is the flow's own data.
   */
  static String serverWords(SQLException e) {
    if (e instanceof PSQLException p && p.getServerErrorMessage() != null) {
      ServerErrorMessage m = p.getServerErrorMessage();
      StringBuilder b = new StringBuilder();
      b.append(m.getMessage() == null ? "the server refused the statement" : m.getMessage());
      if (m.getDetail() != null && !m.getDetail().isBlank()) b.append(" (").append(m.getDetail()).append(")");
      if (m.getHint() != null && !m.getHint().isBlank()) b.append(". Hint: ").append(m.getHint());
      return b + " [SQLSTATE " + (m.getSQLState() == null ? e.getSQLState() : m.getSQLState()) + "]";
    }
    String m = Why.of(e);
    return m + (e.getSQLState() == null ? "" : " [SQLSTATE " + e.getSQLState() + "]");
  }
}
