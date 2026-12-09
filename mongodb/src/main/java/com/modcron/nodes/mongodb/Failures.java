// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.mongodb;

import com.mongodb.MongoBulkWriteException;
import com.mongodb.MongoCommandException;
import com.mongodb.MongoConnectionPoolClearedException;
import com.mongodb.MongoException;
import com.mongodb.MongoExecutionTimeoutException;
import com.mongodb.MongoSecurityException;
import com.mongodb.MongoSocketOpenException;
import com.mongodb.MongoTimeoutException;
import com.mongodb.MongoWriteException;
import java.net.ConnectException;
import java.net.NoRouteToHostException;
import java.net.SocketTimeoutException;
import java.net.UnknownHostException;
import java.security.cert.CertificateException;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLHandshakeException;

/**
 * What went wrong with the database, in words for the operator. The words never hold the server's
 * address, the connection string or a secret: they name the cause (refused, sign-in, TLS …), and
 * for a failed operation the server's own message.
 */
final class Failures {
  private Failures() {}

  /** Why the servers could not be reached or signed in to, or null if the failure was not in connecting. */
  static String connectCause(Throwable t, Throwable trouble) {
    String a = fromChain(t);
    return a != null ? a : fromChain(trouble);
  }

  private static String fromChain(Throwable t) {
    int depth = 0;
    for (Throwable c = t; c != null && depth < 10; c = c.getCause(), depth++) {
      if (c instanceof MongoSecurityException)
        return "it refused the sign-in (check User, Password and the authentication database)";
      if (c instanceof UnknownHostException) return "its host name is not known";
      if (c instanceof SSLHandshakeException h && hasCertificateCause(h))
        return "TLS: its certificate is not trusted by this server or does not name the host (put its"
            + " authority in modcron.tls.extra-certificates and restart, or turn on 'Don't check the"
            + " server's certificate' in the service)";
      if (c instanceof SSLException) return "TLS: the TLS handshake failed (does the server use TLS?)";
      if (c instanceof ConnectException) return "it refused the connection (is it running, and on that port?)";
      if (c instanceof NoRouteToHostException) return "there is no route to it";
      if (c instanceof SocketTimeoutException && c.getMessage() != null && c.getMessage().contains("connect"))
        return "it did not answer within " + Settings.WAIT_SECONDS + " s";
    }
    return null;
  }

  private static boolean hasCertificateCause(Throwable t) {
    for (Throwable c = t; c != null; c = c.getCause()) {
      if (c instanceof CertificateException) return true;
      if (c.getClass().getName().contains("ValidatorException")) return true;
    }
    String m = t.getMessage();
    return m != null && (m.contains("PKIX") || m.contains("certificate") || m.contains("No subject alternative"));
  }

  /**
   * Whether the failure was before anything was sent: no server found, no connection made or free.
   * A timeout is that when the servers are known to be failing ({@code trouble}) or the driver says it
   * was waiting for a server or a connection; a timeout past that is the operation's own, after it was sent.
   */
  static boolean notSent(Throwable e, Throwable trouble) {
    for (Throwable c = e; c != null; c = c.getCause()) {
      if (c instanceof MongoSocketOpenException
          || c instanceof MongoSecurityException
          || c instanceof MongoConnectionPoolClearedException) return true;
      if (c instanceof MongoTimeoutException) {
        String m = c.getMessage() == null ? "" : c.getMessage();
        if (trouble != null || m.contains("server that matches") || m.contains("waiting for a connection") || m.contains("server selection")) return true;
      }
    }
    return false;
  }

  /** The server's error code, or -1. */
  static int code(Throwable e) {
    for (Throwable c = e; c != null; c = c.getCause())
      if (c instanceof MongoException m && !(c instanceof MongoTimeoutException)) {
        if (m.getCode() != -1) return m.getCode();
      }
    return -1;
  }

  static boolean timedOutOnServer(Throwable e) {
    for (Throwable c = e; c != null; c = c.getCause())
      if (c instanceof MongoExecutionTimeoutException
          || c.getClass().getSimpleName().equals("MongoOperationTimeoutException")) return true;
    return false;
  }

  /**
   * Words for a failure that are safe to show: the server's own message (or what happened), with the
   * service's secrets and addresses taken out: its connection string, password, host and any
   * {@code host:port} the driver may have named.
   */
  static String words(Throwable e, Settings s) {
    return scrub(serverWords(e), s);
  }

  /** The text without the service's connection string, password or host, or any host:port or address. */
  static String scrub(String text, Settings s) {
    String t = text == null ? "" : text;
    if (s != null)
      for (String hidden : s.hidden())
        t = java.util.regex.Pattern.compile(java.util.regex.Pattern.quote(hidden), java.util.regex.Pattern.CASE_INSENSITIVE).matcher(t).replaceAll("…");
    t = t.replaceAll("…:\\d{1,5}\\b", "…");
    t = t.replaceAll("mongodb(\\+srv)?://\\S+", "…");
    t = t.replaceAll("\\b\\d{1,3}(\\.\\d{1,3}){3}(:\\d{1,5})?\\b", "the server");
    t = t.replaceAll("\\[?[0-9a-fA-F]*:[0-9a-fA-F:]*:[0-9a-fA-F]*\\]?(:\\d{2,5})?(?=\\s|$|\\.|,)", "the server");
    t = t.replaceAll("\\b(?:[A-Za-z0-9-]+\\.)+[A-Za-z0-9-]+:\\d{2,5}\\b|\\blocalhost:\\d{2,5}\\b", "the server");
    return t;
  }

  /** An error from the server in words: its own message, with its code. Never the operation's values beyond what the server quotes. */
  static String serverWords(Throwable e) {
    for (Throwable c = e; c != null; c = c.getCause()) {
      if (c instanceof MongoBulkWriteException b && !b.getWriteErrors().isEmpty()) {
        var w = b.getWriteErrors().get(0);
        return w.getMessage() + " [code " + w.getCode() + "]";
      }
      if (c instanceof MongoWriteException w) return w.getError().getMessage() + " [code " + w.getError().getCode() + "]";
      if (c instanceof MongoCommandException m) {
        return m.getErrorMessage() + " [code " + m.getErrorCode() + (m.getErrorCodeName().isEmpty() ? "" : " " + m.getErrorCodeName()) + "]";
      }
    }
    return Why.of(e);
  }
}
