// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.redis;

import java.net.ConnectException;
import java.net.NoRouteToHostException;
import java.net.SocketTimeoutException;
import java.net.UnknownHostException;
import java.security.cert.CertificateException;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLHandshakeException;

/**
 * What went wrong with the server, in words for the operator. The words never hold the server's
 * address or a secret: an alarm names the cause only (refused, sign-in, TLS …).
 */
final class Failures {
  private Failures() {}

  /** Why a connection could not be made or signed in, in words; never null. */
  static String connectCause(Throwable t) {
    for (Throwable c = t; c != null; c = c.getCause()) {
      if (c instanceof UnknownHostException) return "its host name is not known";
      if (c instanceof SSLHandshakeException h && hasCertificateCause(h))
        return "TLS: its certificate is not trusted by this server or does not name the host (put"
            + " its authority in modcron.tls.extra-certificates and restart, or turn on 'Don't"
            + " check the server's certificate' in the service)";
      if (c instanceof SSLException)
        return "TLS: the handshake failed (does the server offer TLS on that port?)";
      if (c instanceof ConnectException) return "it refused the connection (is it running, and on that port?)";
      if (c instanceof NoRouteToHostException) return "there is no route to it";
      if (c instanceof SocketTimeoutException || c instanceof java.net.http.HttpTimeoutException)
        return "it did not answer within " + Wire.connectSeconds + " s";
      if (c instanceof Wire.Refused r) return refused(r.getMessage());
      if (c instanceof Wire.Lost l)
        return l.getMessage() != null && l.getMessage().startsWith("The server did not answer within")
            ? "it did not answer within " + l.getMessage().replaceAll("\\D+", "") + " s"
            : "the connection was lost while signing in (" + l.getMessage() + ")";
    }
    return "the connection failed (" + Why.of(t) + ")";
  }

  /** A sign-in or database selection the server refused, from its own words. */
  private static String refused(String words) {
    if (words.startsWith("AUTH: ")) {
      String w = words.substring(6);
      if (w.startsWith("WRONGPASS"))
        return "it refused the sign-in (check User and Password; for a user, the server's ACL list)";
      if (w.contains("without any password configured") || w.contains("no password is set"))
        return "it takes no password, but the service has one (empty Password and User in the service)";
      if (w.startsWith("NOPERM")) return "its access list does not let this user sign in";
      return "it refused the sign-in: " + w;
    }
    if (words.startsWith("SELECT: ")) {
      String w = words.substring(8);
      if (w.contains("out of range")) return "it has no database with the number in the service (Database number)";
      return "it refused to use the database in the service: " + w;
    }
    return words;
  }

  private static boolean hasCertificateCause(Throwable t) {
    for (Throwable c = t; c != null; c = c.getCause()) {
      if (c instanceof CertificateException) return true;
      if (c.getClass().getName().contains("ValidatorException")) return true;
    }
    String m = t.getMessage();
    return m != null && (m.contains("PKIX") || m.contains("certificate") || m.contains("No subject alternative"));
  }

  /** Whether the failure is of reaching the server at all, rather than of a command. */
  static boolean isConnect(Throwable t) {
    return !(t instanceof Wire.Lost) && !(t instanceof Resp.TooBig);
  }

  /** An error Redis gave for a command, in words: its own text, which names no secret. */
  static String serverWords(String redisError) {
    String t = redisError.strip();
    if (t.startsWith("NOAUTH"))
      return "the server wants a sign-in first: set User and Password in the service [" + t + "]";
    if (t.startsWith("NOPERM"))
      return "the server's access list does not let this user do that [" + t + "]";
    if (t.startsWith("WRONGTYPE"))
      return "the key holds another kind of value than this operation works on [" + t + "]";
    if (t.startsWith("MISCONF") || t.startsWith("READONLY") || t.startsWith("LOADING") || t.startsWith("BUSY") || t.startsWith("OOM"))
      return "the server cannot do it now [" + t + "]";
    return "Redis refused: " + t;
  }
}
