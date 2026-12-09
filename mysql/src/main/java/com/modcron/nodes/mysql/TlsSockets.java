// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.mysql;

import java.io.IOException;
import java.net.Socket;
import java.security.SecureRandom;
import java.util.HexFormat;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import javax.net.ssl.KeyManager;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSession;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.SSLSocketFactory;
import javax.net.ssl.TrustManager;
import org.mariadb.jdbc.Configuration;
import org.mariadb.jdbc.HostAddress;
import org.mariadb.jdbc.export.ExceptionFactory;
import org.mariadb.jdbc.plugin.TlsSocketPlugin;

/**
 * The TLS sockets the driver opens. The driver finds this class by its type name ({@code
 * tlsSocketType}, through {@code META-INF/services}) and asks it for the socket factory: the one the
 * node's host gave ({@code host.tlsSocketFactory}: the server's trusted authorities, or none
 * checked), found by a token in the connection's own settings, which a data source registers while
 * it is open. The driver's own trust store settings are not used.
 *
 * <p>When the certificate is checked, the socket also checks the server's name against the host
 * the driver connects to (endpoint identification).
 */
public final class TlsSockets implements TlsSocketPlugin {
  /** The driver's {@code tlsSocketType} naming this class. */
  static final String TYPE = "modcron";

  /** The setting this class reads its token from (one the driver does not know: it passes it on). */
  static final String TOKEN_PROPERTY = "modcronTlsToken";

  private record Registered(SSLSocketFactory factory, boolean checkName) {}

  private static final Map<String, Registered> REGISTERED = new ConcurrentHashMap<>();

  private static final SecureRandom RANDOM = new SecureRandom();

  /** Registers a factory and returns its token; {@link #unregister} it when the pool closes. */
  static String register(SSLSocketFactory factory, boolean checkName) {
    byte[] b = new byte[16];
    RANDOM.nextBytes(b);
    String token = HexFormat.of().formatHex(b);
    REGISTERED.put(token, new Registered(factory, checkName));
    return token;
  }

  static void unregister(String token) {
    if (token != null) REGISTERED.remove(token);
  }

  /** How many are registered: for tests that check nothing is left behind. */
  static int registered() {
    return REGISTERED.size();
  }

  /** Called by the driver's service loader. */
  public TlsSockets() {}

  @Override
  public String type() {
    return TYPE;
  }

  /** What the driver asked for on this thread and has not yet made its socket for: see {@link #createSocket}. */
  private record Pending(Registered registered, String host) {}

  private static final ThreadLocal<Pending> PENDING = new ThreadLocal<>();

  /**
   * The driver asks for the trust managers, then makes its own socket factory from them, then
   * asks {@link #createSocket} for the socket, all on the thread that connects. Its trust managers
   * are not used: this class's socket comes from the host's factory instead. What it needs to know
   * of this connection (its token, and the host it names) it keeps for that call.
   */
  @Override
  public TrustManager[] getTrustManager(Configuration conf, ExceptionFactory exceptionFactory, HostAddress hostAddress)
      throws java.sql.SQLException {
    Registered r = REGISTERED.get(conf.nonMappedOptions().getProperty(TOKEN_PROPERTY, ""));
    if (r == null) throw exceptionFactory.create("This connection's TLS settings are no longer there", "08000");
    PENDING.set(new Pending(r, hostAddress.host));
    return new TrustManager[] {new TrustManager() {}};
  }

  /** Forgets what this thread was asked for, if the connection failed before its socket was made. */
  static void clear() {
    PENDING.remove();
  }

  @Override
  public KeyManager[] getKeyManager(Configuration conf, ExceptionFactory exceptionFactory) {
    return null;
  }

  /** The TLS socket over the connected socket, made by the host's own socket factory (checked, or not when the service says so). */
  @Override
  public SSLSocket createSocket(Socket socket, SSLSocketFactory driversOwn) throws IOException {
    Pending p = PENDING.get();
    PENDING.remove();
    if (p == null) throw new IOException("This connection's TLS settings are no longer there");
    SSLSocket ssl = (SSLSocket) p.registered().factory().createSocket(socket, p.host(), socket.getPort(), true);
    if (p.registered().checkName()) {
      SSLParameters params = ssl.getSSLParameters();
      params.setEndpointIdentificationAlgorithm("HTTPS");
      ssl.setSSLParameters(params);
    }
    return ssl;
  }

  @Override
  public void verify(String host, SSLSession session, long serverThreadId) throws SSLException {
    // the certificate and the name were checked in the handshake (endpoint identification), or are not to be
  }
}
