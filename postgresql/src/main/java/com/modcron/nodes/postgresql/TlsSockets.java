// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.postgresql;

import java.io.IOException;
import java.net.InetAddress;
import java.net.Socket;
import java.security.SecureRandom;
import java.util.HexFormat;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ConcurrentHashMap;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.SSLSocketFactory;

/**
 * The TLS sockets the PostgreSQL driver opens. The driver makes its TLS socket factory from a class
 * name (its {@code sslfactory} setting) and hands it the connection's properties; this class is
 * that factory. It finds the socket factory the node's host gave ({@code host.tlsSocketFactory}:
 * the server's trusted authorities, or none checked) by a token in {@code sslfactoryarg}, which a
 * pool registers while it is open.
 *
 * <p>When the certificate is checked, the socket also checks the server's name against the host
 * the driver connects to (endpoint identification), in every TLS mode: the driver itself checks a
 * name only in its own verify-full mode.
 */
public final class TlsSockets extends SSLSocketFactory {
  /** The driver's property naming this class. */
  static final String FACTORY_PROPERTY = "sslfactory";

  /** The driver's property this class reads its token from. */
  static final String TOKEN_PROPERTY = "sslfactoryarg";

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

  private final SSLSocketFactory delegate;
  private final boolean checkName;

  /** Called by the driver, with the connection's properties. */
  public TlsSockets(Properties info) {
    Registered r = REGISTERED.get(info.getProperty(TOKEN_PROPERTY, ""));
    if (r == null)
      throw new IllegalStateException("This connection's TLS settings are no longer there");
    this.delegate = r.factory();
    this.checkName = r.checkName();
  }

  private Socket named(Socket s) {
    if (checkName && s instanceof SSLSocket ssl) {
      SSLParameters p = ssl.getSSLParameters();
      p.setEndpointIdentificationAlgorithm("HTTPS");
      ssl.setSSLParameters(p);
    }
    return s;
  }

  @Override
  public Socket createSocket(Socket s, String host, int port, boolean autoClose)
      throws IOException {
    return named(delegate.createSocket(s, host, port, autoClose));
  }

  @Override
  public String[] getDefaultCipherSuites() {
    return delegate.getDefaultCipherSuites();
  }

  @Override
  public String[] getSupportedCipherSuites() {
    return delegate.getSupportedCipherSuites();
  }

  @Override
  public Socket createSocket(String host, int port) throws IOException {
    return named(delegate.createSocket(host, port));
  }

  @Override
  public Socket createSocket(String host, int port, InetAddress localHost, int localPort)
      throws IOException {
    return named(delegate.createSocket(host, port, localHost, localPort));
  }

  @Override
  public Socket createSocket(InetAddress host, int port) throws IOException {
    return named(delegate.createSocket(host, port));
  }

  @Override
  public Socket createSocket(InetAddress address, int port, InetAddress localAddress, int localPort)
      throws IOException {
    return named(delegate.createSocket(address, port, localAddress, localPort));
  }
}
