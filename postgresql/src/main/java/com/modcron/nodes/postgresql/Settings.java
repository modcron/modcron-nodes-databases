// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.postgresql;

import com.modcron.node.ConnectionNeed;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import java.util.HexFormat;
import java.util.Locale;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

/**
 * The settings of one postgresql service, checked and with its defaults filled in: what one pool
 * is made from. Two services with equal settings share one pool. Its text form never holds the
 * password.
 */
record Settings(
    String host,
    int port,
    String database,
    String user,
    String password,
    String tls,
    boolean skipTlsChecks,
    int mostConnections,
    int idleCloseMinutes) {

  /** The word for the pool's connections in the server's connections share. */
  static final String POOL = "postgresql";

  /** The word for a PostgreSQL Listen node's own connection. */
  static final String LISTEN = "postgresql-listen";

  /**
   * What one open connection to PostgreSQL holds, measured ({@code ConnectionBytesMeasure}: 50 KiB,
   * 72 KiB with TLS, its buffers grown to full records): the driver's buffers, its statement cache
   * as this plugin sets it, and the socket; with room for the pool's entry.
   */
  static final long CONNECTION_BYTES = 96 * 1024;

  /** The need of the pool for these settings: every connection it may open, counted at once. */
  ConnectionNeed poolNeed() {
    return new ConnectionNeed(key("pool"), POOL, CONNECTION_BYTES * mostConnections, 0);
  }

  /**
   * The need of a PostgreSQL Listen node listening on this channel: one connection of its own. Two
   * nodes listening on one channel of one service declare one need, so the deploy's estimate counts
   * one connection for both (each opens its own; the place is shared).
   */
  ConnectionNeed listenNeed(String channel) {
    return new ConnectionNeed(key("listen", channel), LISTEN, CONNECTION_BYTES, 0);
  }

  /** Whether a certificate is checked when TLS is used. */
  boolean checksCertificate() {
    return !skipTlsChecks;
  }

  /**
   * A key for these settings and the parts given: an HMAC-SHA256 with a secret made when the
   * plugin is loaded, so it is stable while the plugin runs and is no hash of the password that a
   * guess could be tested against.
   */
  String key(String... more) {
    String[] parts = new String[9 + more.length];
    parts[0] = host.toLowerCase(Locale.ROOT);
    parts[1] = String.valueOf(port);
    parts[2] = database;
    parts[3] = user;
    parts[4] = password;
    parts[5] = tls;
    parts[6] = String.valueOf(skipTlsChecks);
    parts[7] = String.valueOf(mostConnections);
    parts[8] = String.valueOf(idleCloseMinutes);
    System.arraycopy(more, 0, parts, 9, more.length);
    return keyed(parts);
  }

  @Override
  public String toString() {
    return "Settings[" + user + " on database " + database + ", TLS " + tls + "]";
  }

  /** The secret {@link #keyed} uses, made when this plugin is loaded. */
  private static final byte[] KEY_SALT = new byte[32];

  static {
    new SecureRandom().nextBytes(KEY_SALT);
  }

  /** An HMAC-SHA256 of the parts, each length-prefixed, so no two lists of parts give one text. */
  static String keyed(String... parts) {
    try {
      Mac mac = Mac.getInstance("HmacSHA256");
      mac.init(new SecretKeySpec(KEY_SALT, "HmacSHA256"));
      for (String p : parts) {
        byte[] b = (p == null ? "\u0000null" : p).getBytes(StandardCharsets.UTF_8);
        mac.update(ByteBuffer.allocate(4).putInt(b.length).array());
        mac.update(b);
      }
      return HexFormat.of().formatHex(mac.doFinal());
    } catch (GeneralSecurityException e) {
      throw new IllegalStateException(e);
    }
  }
}
