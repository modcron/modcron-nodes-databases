// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.mongodb;

import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.MongoCredential;
import com.mongodb.ServerAddress;
import org.bson.UuidRepresentation;
import com.mongodb.connection.ClusterSettings;
import com.mongodb.event.ClusterListener;
import com.modcron.node.ConnectionNeed;
import com.modcron.node.NodeError;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.TimeUnit;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import javax.net.ssl.SSLContext;

/**
 * The settings of one mongodb service, checked and with its defaults filled in: what one client is
 * made from. Two services with equal settings share one client. Its text form never holds a secret.
 */
record Settings(
    String connectionString,
    String host,
    int port,
    String user,
    String password,
    String authDatabase,
    String replicaSet,
    String database,
    boolean tls,
    boolean skipTlsChecks,
    int mostConnections,
    int idleCloseMinutes) {

  /** The word for the shared client's connections in the server's connections share. */
  static final String CLIENT = "mongodb";

  /** The word for a MongoDB In node's own client. */
  static final String WATCH = "mongodb-in";

  /** How long a node waits for a connection of the pool, and for a server to be found. */
  static final int WAIT_SECONDS = 10;

  /**
   * What one open connection of a client holds, measured ({@code ClientBytesMeasure}, the driver's own
   * static tables left out: made once for the plugin): the driver's buffers grown to the replies it has
   * carried, which it keeps while the client is open, and the socket. About 70 KiB for each of four connections
   * where documents are 5 KB (batches of {@link MongodbNode#BATCH}, replies of 50 KB); declared at 512 KiB, which
   * covers documents of about 15 KB. Documents of 40 KB hold about 1 MiB for each connection, and documents of a
   * megabyte or more, more: the service's help says so.
   */
  static final long CONNECTION_BYTES = 512L << 10;

  /** What a client holds besides its connections: its monitors' state, pool and cluster (measured: 40 KiB). */
  static final long CLIENT_BYTES = 256L << 10;

  /** The platform threads of a client of one server (measured: 5): a monitor and a round-trip monitor for each server, and three more. */
  static final int CLIENT_THREADS = 5;

  /** How many servers a client of these settings watches: those the string or host names; a mongodb+srv:// string names its own, so three. */
  int servers() {
    if (connectionString.isEmpty()) return 1;
    try {
      ConnectionString cs = new ConnectionString(connectionString);
      return cs.isSrvProtocol() ? 3 : Math.max(1, cs.getHosts().size());
    } catch (RuntimeException e) {
      return 1;
    }
  }

  /** The threads of a client of these settings. */
  int clientThreads() {
    return CLIENT_THREADS + 2 * (servers() - 1);
  }

  /** The need of the shared client for these settings: every connection it may open, counted at once. */
  ConnectionNeed clientNeed() {
    return new ConnectionNeed(key("client"), CLIENT, CLIENT_BYTES + CONNECTION_BYTES * mostConnections, clientThreads());
  }

  /** The need of a MongoDB In node's own client (two connections: the stream's and a spare) for a collection. */
  ConnectionNeed watchNeed(String collection) {
    return new ConnectionNeed(key("watch", collection), WATCH, CLIENT_BYTES + CONNECTION_BYTES * 2, clientThreads());
  }

  /** The database a connection string names: "" if none, null if it is not a connection string. */
  static String databaseOf(String connectionString) {
    try {
      String d = new ConnectionString(connectionString).getDatabase();
      return d == null ? "" : d;
    } catch (RuntimeException e) {
      return null; // never the exception's words: they may quote the string
    }
  }

  /** The words for a host that is a Unix socket: the driver's socket library is not bundled. */
  static final String UNIX_SOCKET_WORDS =
      "The MongoDB service names a Unix socket as its host (a path such as %2Ftmp%2Fmongo.sock, or a name ending in .sock),"
          + " which this plugin does not support; use a host name or an address and a port.";

  /** Whether a host is a Unix socket: a path (written %2F... in a connection string), or a name ending in .sock. */
  static boolean unixSocketName(String host) {
    String h = decoded(host).strip();
    return h.startsWith("/") || h.toLowerCase(Locale.ROOT).endsWith(".sock");
  }

  /** Whether the hosts of a mongodb:// connection string include a Unix socket. */
  static boolean unixSocketHost(String connectionString) {
    int scheme = connectionString.indexOf("://");
    if (scheme < 0) return false;
    String rest = connectionString.substring(scheme + 3);
    int end = rest.length();
    for (char stop : new char[] {'/', '?'}) {
      int i = rest.indexOf(stop);
      if (i >= 0 && i < end) end = i;
    }
    String authority = rest.substring(0, end);
    authority = authority.substring(authority.lastIndexOf('@') + 1);
    for (String host : authority.split(",")) {
      if (unixSocketName(host)) return true;
    }
    return false;
  }

  /**
   * The words for a connection-string option this plugin's driver cannot honour, or null. The driver
   * is bundled without its optional parts (snappy and zstd compression, AWS and OIDC sign-in, the Netty
   * transport), so these options would fail at connect with a class that is not found; they are refused
   * here, in words, before the driver tries. Option names are not case sensitive; a value of
   * {@code zlib} for compressors is fine. Never quotes the string: it may hold a secret.
   */
  static String unsupportedOption(String connectionString) {
    if (unixSocketHost(connectionString)) return UNIX_SOCKET_WORDS;
    int q = connectionString.indexOf('?');
    if (q < 0) return null;
    for (String pair : connectionString.substring(q + 1).split("&")) {
      int eq = pair.indexOf('=');
      if (eq < 0) continue;
      String name = decoded(pair.substring(0, eq)).strip().toLowerCase(Locale.ROOT);
      String value = decoded(pair.substring(eq + 1)).strip().toLowerCase(Locale.ROOT);
      switch (name) {
        case "compressors" -> {
          for (String c : value.split(",")) {
            String z = c.strip();
            if (z.equals("snappy") || z.equals("zstd"))
              return "The Connection string asks for compressors=" + z + ", which this plugin does not include; use zlib or no compression.";
          }
        }
        case "authmechanism" -> {
          if (value.equals("mongodb-aws"))
            return "The Connection string asks for authMechanism=MONGODB-AWS, which this plugin does not support; use a user and password (SCRAM) or an x.509 certificate.";
          if (value.equals("mongodb-oidc"))
            return "The Connection string asks for authMechanism=MONGODB-OIDC, which this plugin does not support; use a user and password (SCRAM) or an x.509 certificate.";
        }
        case "streamtype" -> {
          if (value.equals("netty"))
            return "The Connection string asks for streamType=netty, which this plugin does not include; leave streamType out.";
        }
        default -> {}
      }
    }
    return null;
  }

  /** A connection-string part with its percent-escapes read, as the driver reads it; as it is if it is not valid. */
  private static String decoded(String part) {
    try {
      return java.net.URLDecoder.decode(part.replace("+", "%2B"), StandardCharsets.UTF_8);
    } catch (IllegalArgumentException e) {
      return part;
    }
  }

  /** The driver's settings for a client of these settings; TLS through {@code tls} when it is used. */
  MongoClientSettings clientSettings(
      SSLContext tlsContext, int maxPool, int socketTimeoutSeconds, ClusterListener listener) throws NodeError {
    MongoClientSettings.Builder b = MongoClientSettings.builder();
    if (!connectionString.isEmpty()) {
      try {
        b.applyConnectionString(new ConnectionString(connectionString));
      } catch (RuntimeException e) {
        throw new NodeError("The MongoDB service's Connection string cannot be used (is it a mongodb:// or mongodb+srv:// string?).");
      }
    } else {
      b.applyToClusterSettings(
          c -> {
            c.hosts(List.of(new ServerAddress(host, port)));
            if (!replicaSet.isEmpty()) c.requiredReplicaSetName(replicaSet);
          });
      if (!user.isEmpty()) b.credential(MongoCredential.createCredential(user, authDatabase, password.toCharArray()));
      if (tls) b.applyToSslSettings(s -> s.enabled(true));
    }
    boolean useTls = b.build().getSslSettings().isEnabled();
    b.applyToClusterSettings(
        c -> {
          c.serverSelectionTimeout(WAIT_SECONDS, TimeUnit.SECONDS);
          c.addClusterListener(listener);
        });
    b.applyToSocketSettings(
        s -> {
          s.connectTimeout(WAIT_SECONDS, TimeUnit.SECONDS);
          s.readTimeout(socketTimeoutSeconds, TimeUnit.SECONDS);
        });
    b.applyToConnectionPoolSettings(
        p -> {
          p.maxSize(maxPool);
          p.minSize(0);
          p.maxWaitTime(WAIT_SECONDS, TimeUnit.SECONDS);
          p.maxConnectionIdleTime(idleCloseMinutes, TimeUnit.MINUTES);
        });
    if (useTls) {
      b.applyToSslSettings(s -> s.enabled(true).context(tlsContext).invalidHostNameAllowed(skipTlsChecks));
    }
    // the name a certificate must carry is the Host as it was typed: an address resolved from a
    // literal IP has no name of its own to the JDK, which then asks the address's reverse DNS
    // name instead (127.0.0.1 is "localhost"), and whoever runs that decides
    b.inetAddressResolver(Settings::asTyped);
    // a request that may have reached the server is never sent again, by the driver either
    b.retryWrites(false).retryReads(false);
    b.uuidRepresentation(UuidRepresentation.STANDARD);
    b.applicationName("modcron");
    return b.build();
  }

  /**
   * The addresses of a host, each carrying the host as it was typed (a name, or the literal
   * address), so the JDK's certificate check compares the certificate with that and never with a
   * reverse lookup of the address. A host that cannot be resolved fails as before.
   */
  static java.util.List<java.net.InetAddress> asTyped(String host) throws java.net.UnknownHostException {
    java.util.List<java.net.InetAddress> out = new java.util.ArrayList<>();
    for (java.net.InetAddress a : java.net.InetAddress.getAllByName(host)) {
      out.add(java.net.InetAddress.getByAddress(host, a.getAddress()));
    }
    return out;
  }

  /** Whether a client for these settings uses TLS. */
  boolean usesTls() {
    if (connectionString.isEmpty()) return tls;
    try {
      ConnectionString cs = new ConnectionString(connectionString);
      Boolean on = cs.getSslEnabled();
      return on != null ? on : cs.isSrvProtocol();
    } catch (RuntimeException e) {
      return false;
    }
  }

  /** Whether a certificate is checked when TLS is used. */
  boolean checksCertificate() {
    return !skipTlsChecks;
  }

  /** The words in these settings that are never shown: the connection string and password, the password and the hosts inside the string, and the host. */
  List<String> hidden() {
    java.util.ArrayList<String> out = new java.util.ArrayList<>();
    for (String s : new String[] {connectionString, password, host})
      if (s != null && !s.isBlank()) out.add(s);
    if (!connectionString.isEmpty()) {
      try {
        ConnectionString cs = new ConnectionString(connectionString);
        if (cs.getPassword() != null && cs.getPassword().length > 0) out.add(new String(cs.getPassword()));
        for (String h : cs.getHosts()) {
          out.add(h);
          int colon = h.lastIndexOf(':');
          if (colon > 0 && h.indexOf(']') < colon) out.add(h.substring(0, colon));
        }
      } catch (RuntimeException ignored) {
        // not a string we can read: the whole of it is hidden anyway
      }
    }
    out.sort((a, b) -> b.length() - a.length()); // the longest first, so a part is not taken out of a whole
    return out;
  }

  /**
   * A key for these settings and the parts given: an HMAC-SHA256 with a secret made when the
   * plugin is loaded, so it is no hash of a secret that a guess could be tested against.
   */
  String key(String... more) {
    String[] parts = new String[10 + more.length];
    parts[0] = connectionString;
    parts[1] = host.toLowerCase(Locale.ROOT);
    parts[2] = String.valueOf(port);
    parts[3] = user;
    parts[4] = password;
    parts[5] = authDatabase;
    parts[6] = replicaSet + "|" + database;
    parts[7] = tls + "|" + skipTlsChecks;
    parts[8] = String.valueOf(mostConnections);
    parts[9] = String.valueOf(idleCloseMinutes);
    System.arraycopy(more, 0, parts, 10, more.length);
    return keyed(parts);
  }

  @Override
  public String toString() {
    return "Settings[database " + database + (connectionString.isEmpty() ? ", host settings" : ", connection string") + "]";
  }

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
