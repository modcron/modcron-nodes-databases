// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.redis;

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
 * The settings of one redis service, checked and with its defaults filled in: what one pool is made
 * from. Two services with equal settings share one pool. Its text form never holds the password.
 */
record Settings(
    String host,
    int port,
    String user,
    String password,
    int database,
    String tls,
    boolean skipTlsChecks,
    int mostConnections,
    int idleCloseMinutes) {

  /** The word for the pool's connections in the server's connections share. */
  static final String POOL = "redis";

  /** The word for a Redis In node's own connection. */
  static final String SUBSCRIBE = "redis-in";

  /**
   * What one open connection to Redis holds, measured ({@code ConnectionBytesTest}: about 9 KiB, and
   * 75 KiB with TLS, whose buffers grow to full records): the socket, the reader's and writer's
   * buffers (8 KiB each) and, with TLS, the session; with room for the pool's entry.
   */
  static final long CONNECTION_BYTES = 96 * 1024;

  /** The need of the pool for these settings: every connection it may open, counted at once. */
  ConnectionNeed poolNeed() {
    return new ConnectionNeed(key("pool"), POOL, CONNECTION_BYTES * mostConnections, 0);
  }

  /**
   * The need of a Redis In node: one connection of its own. Two nodes with the same subscriptions
   * of one service declare one need (each opens its own; the place is shared).
   */
  ConnectionNeed subscribeNeed(String subscriptions) {
    return new ConnectionNeed(key("subscribe", subscriptions), SUBSCRIBE, CONNECTION_BYTES, 0);
  }

  /** Whether a certificate is checked when TLS is used. */
  boolean checksCertificate() {
    return !skipTlsChecks;
  }

  boolean usesTls() {
    return tls.equals("require");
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
    parts[2] = user;
    parts[3] = password;
    parts[4] = String.valueOf(database);
    parts[5] = tls;
    parts[6] = String.valueOf(skipTlsChecks);
    parts[7] = String.valueOf(mostConnections);
    parts[8] = String.valueOf(idleCloseMinutes);
    System.arraycopy(more, 0, parts, 9, more.length);
    return keyed(parts);
  }

  @Override
  public String toString() {
    return "Settings[" + (user.isEmpty() ? "default user" : user) + ", database " + database + ", TLS " + tls + "]";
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
