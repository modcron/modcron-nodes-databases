// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.sqlserver;

import java.net.InetAddress;
import java.security.cert.CertificateException;
import java.security.cert.CertificateParsingException;
import java.security.cert.X509Certificate;
import java.util.Collection;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import javax.naming.InvalidNameException;
import javax.naming.ldap.LdapName;
import javax.naming.ldap.Rdn;
import javax.net.ssl.X509TrustManager;

/**
 * The server's trust, handed to the SQL Server driver. The driver does its TLS inside its own
 * protocol and takes a trust manager only as a class name (it makes one by reflection, with one
 * text), so this class is that one: it looks up the trust the host gave the pool by the text and
 * passes every chain check to it. It also checks that the certificate names the host: the driver
 * does that itself only with its own trust manager, not with one it is given.
 *
 * <p>An entry lives from the data source that registered it until that data source is closed, and
 * holds nothing after it: no entry outlives its pool, and none stays when the plugin unloads.
 */
public final class PoolTrust implements X509TrustManager {
  private record Entry(X509TrustManager trust, String host) {}

  private static final Map<String, Entry> TRUST = new ConcurrentHashMap<>();
  private static final AtomicLong NUMBER = new AtomicLong();

  /** Registers this trust for one data source; returns the text the driver is given. */
  static String register(X509TrustManager trust, String host) {
    String id = "t" + NUMBER.incrementAndGet();
    TRUST.put(id, new Entry(trust, host));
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

  private final X509TrustManager trust;
  private final String host;

  /** Made by the driver, with the text {@link #register} returned. */
  public PoolTrust(String id) {
    Entry e = TRUST.get(id);
    if (e == null) throw new IllegalStateException("No trust is registered for this connection");
    this.trust = e.trust();
    this.host = e.host();
  }

  @Override
  public void checkClientTrusted(X509Certificate[] chain, String authType) throws CertificateException {
    trust.checkClientTrusted(chain, authType);
  }

  @Override
  public void checkServerTrusted(X509Certificate[] chain, String authType) throws CertificateException {
    trust.checkServerTrusted(chain, authType);
    if (chain == null || chain.length == 0 || !names(chain[0], host))
      throw new CertificateException("The server's certificate does not name the host");
  }

  /**
   * Whether the certificate names the host: an address by an IP address entry, a name by a DNS
   * entry (a leading {@code *.} stands for one label), and by the common name only when there are
   * no DNS entries at all.
   */
  static boolean names(X509Certificate cert, String host) {
    String h = host.toLowerCase(Locale.ROOT);
    if (h.startsWith("[") && h.endsWith("]")) h = h.substring(1, h.length() - 1);
    boolean address = h.indexOf(':') >= 0 || h.matches("\\d{1,3}(\\.\\d{1,3}){3}");
    Collection<List<?>> alt;
    try {
      alt = cert.getSubjectAlternativeNames();
    } catch (CertificateParsingException e) {
      return false;
    }
    boolean anyDns = false;
    if (alt != null) {
      for (List<?> a : alt) {
        int type = (Integer) a.get(0);
        String value = String.valueOf(a.get(1));
        if (address && type == 7 && sameAddress(value, h)) return true;
        if (!address && type == 2) {
          anyDns = true;
          if (dnsMatches(value.toLowerCase(Locale.ROOT), h)) return true;
        }
      }
    }
    if (address || anyDns) return false;
    try {
      for (Rdn rdn : new LdapName(cert.getSubjectX500Principal().getName()).getRdns())
        if (rdn.getType().equalsIgnoreCase("CN") && dnsMatches(String.valueOf(rdn.getValue()).toLowerCase(Locale.ROOT), h))
          return true;
    } catch (InvalidNameException e) {
      return false;
    }
    return false;
  }

  private static boolean dnsMatches(String pattern, String host) {
    if (pattern.endsWith(".")) pattern = pattern.substring(0, pattern.length() - 1);
    String name = host.endsWith(".") ? host.substring(0, host.length() - 1) : host;
    if (!pattern.startsWith("*.")) return pattern.equals(name);
    int dot = name.indexOf('.');
    return dot > 0 && pattern.substring(1).equals(name.substring(dot)) && pattern.indexOf('.', 2) > 0;
  }

  private static boolean sameAddress(String a, String b) {
    try {
      return InetAddress.getByName(a).equals(InetAddress.getByName(b));
    } catch (java.net.UnknownHostException | RuntimeException e) {
      return false;
    }
  }

  @Override
  public X509Certificate[] getAcceptedIssuers() {
    return trust.getAcceptedIssuers();
  }
}
