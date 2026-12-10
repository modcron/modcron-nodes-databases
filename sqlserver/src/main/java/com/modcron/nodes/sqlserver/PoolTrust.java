// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.sqlserver;

import java.net.Socket;
import java.security.cert.CertificateException;
import java.security.cert.X509Certificate;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.X509ExtendedTrustManager;
import javax.net.ssl.X509TrustManager;

/**
 * The server's trust, handed to the SQL Server driver. The driver does its TLS inside its own
 * protocol and takes a trust manager only as a class name (it makes one by reflection, with one
 * text), so this class is that one: it looks up the trust the host gave the pool by the text and
 * passes every check to it.
 *
 * <p>The driver checks the server's name itself only with its own trust manager, not with one it is
 * given. So a check is turned into the JDK's: the connection's socket (or engine) is set to check
 * the name the way HTTPS does (IP addresses, DNS names and one-label wildcards by the JDK's rules,
 * and the common name never used when there are DNS names) before the host's trust manager sees it,
 * and the JDK trust manager does the rest. A host whose trust manager is not the JDK's kind (it
 * cannot check a name with a socket) refuses the connection, in words, rather than skipping the check.
 *
 * <p>An entry lives from the data source that registered it until that data source is closed, and
 * holds nothing after it: no entry outlives its pool, and none stays when the plugin unloads.
 */
public final class PoolTrust extends X509ExtendedTrustManager {
  private static final Map<String, X509TrustManager> TRUST = new ConcurrentHashMap<>();
  private static final AtomicLong NUMBER = new AtomicLong();

  /** Registers this trust for one data source; returns the text the driver is given. */
  static String register(X509TrustManager trust) {
    String id = "t" + NUMBER.incrementAndGet();
    TRUST.put(id, trust);
    return id;
  }

  /** Removes the entry of a data source that is closed. */
  static void unregister(String id) {
    if (id != null) TRUST.remove(id);
  }

  /** How many entries there are: for tests that check nothing is left behind. */
  static int registered() {
    return TRUST.size();
  }

  private static final String CANNOT_CHECK_NAME = "The server's certificate name cannot be checked";

  private final X509TrustManager trust;

  /** Made by the driver, with the text {@link #register} returned. */
  public PoolTrust(String id) {
    X509TrustManager t = TRUST.get(id);
    if (t == null) throw new IllegalStateException("No trust is registered for this connection");
    this.trust = t;
  }

  @Override
  public void checkServerTrusted(X509Certificate[] chain, String authType, Socket socket) throws CertificateException {
    if (!(trust instanceof X509ExtendedTrustManager x) || !(socket instanceof SSLSocket s)) throw new CertificateException(CANNOT_CHECK_NAME);
    SSLParameters p = s.getSSLParameters();
    p.setEndpointIdentificationAlgorithm("HTTPS");
    s.setSSLParameters(p);
    x.checkServerTrusted(chain, authType, socket);
  }

  @Override
  public void checkServerTrusted(X509Certificate[] chain, String authType, SSLEngine engine) throws CertificateException {
    if (!(trust instanceof X509ExtendedTrustManager x) || engine == null) throw new CertificateException(CANNOT_CHECK_NAME);
    SSLParameters p = engine.getSSLParameters();
    p.setEndpointIdentificationAlgorithm("HTTPS");
    engine.setSSLParameters(p);
    x.checkServerTrusted(chain, authType, engine);
  }

  /** Without a connection there is no name to check: refused, never passed. */
  @Override
  public void checkServerTrusted(X509Certificate[] chain, String authType) throws CertificateException {
    throw new CertificateException(CANNOT_CHECK_NAME);
  }

  @Override
  public void checkClientTrusted(X509Certificate[] chain, String authType, Socket socket) throws CertificateException {
    throw new CertificateException("Not used for a client");
  }

  @Override
  public void checkClientTrusted(X509Certificate[] chain, String authType, SSLEngine engine) throws CertificateException {
    throw new CertificateException("Not used for a client");
  }

  @Override
  public void checkClientTrusted(X509Certificate[] chain, String authType) throws CertificateException {
    throw new CertificateException("Not used for a client");
  }

  @Override
  public X509Certificate[] getAcceptedIssuers() {
    return trust.getAcceptedIssuers();
  }
}
