// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.sqlserver;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.InputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.util.ArrayList;
import java.util.List;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;
import javax.net.ssl.X509TrustManager;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Which host names a certificate is taken for through {@link PoolTrust}, in a real TLS handshake
 * over loopback with certificates made by the JDK's own keytool: the connection is made the way the
 * driver makes it (a plain socket wrapped with the server's name), and the name given is the one the
 * certificate is checked against. No SQL Server is needed.
 */
class PoolTrustTest {
  @TempDir Path dir;

  /** A server with a certificate of this subject and extension; returns whether a client given {@code host} takes it. */
  private boolean takes(String dn, String ext, String host) throws Exception {
    Path store = dir.resolve("k" + System.nanoTime() + ".p12");
    List<String> cmd = new ArrayList<>(List.of(
        Path.of(System.getProperty("java.home"), "bin", "keytool").toString(), "-genkeypair", "-alias", "k", "-keyalg", "RSA",
        "-keysize", "2048", "-dname", dn, "-validity", "2", "-storetype", "PKCS12", "-keystore", store.toString(),
        "-storepass", "changeit"));
    if (ext != null) cmd.addAll(List.of("-ext", ext));
    Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
    p.getInputStream().readAllBytes();
    assertThat(p.waitFor()).isZero();
    KeyStore ks = KeyStore.getInstance("PKCS12");
    try (InputStream in = Files.newInputStream(store)) {
      ks.load(in, "changeit".toCharArray());
    }
    KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
    kmf.init(ks, "changeit".toCharArray());
    SSLContext serverContext = SSLContext.getInstance("TLS");
    serverContext.init(kmf.getKeyManagers(), null, null);
    // the client trusts exactly this certificate, so only the name is in question
    KeyStore trusted = KeyStore.getInstance("PKCS12");
    trusted.load(null, null);
    trusted.setCertificateEntry("c", ks.getCertificate("k"));
    TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
    tmf.init(trusted);
    X509TrustManager hostsTrust = (X509TrustManager) tmf.getTrustManagers()[0];
    String id = PoolTrust.register(hostsTrust);
    try (ServerSocket server = serverContext.getServerSocketFactory().createServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
      Thread t = Thread.ofVirtual().start(() -> {
        try (Socket s = server.accept()) {
          ((SSLSocket) s).startHandshake();
        } catch (Exception ignored) {
          // the client refused, or went away
        }
      });
      SSLContext clientContext = SSLContext.getInstance("TLS");
      clientContext.init(null, new TrustManager[] {new PoolTrust(id)}, null);
      try (Socket plain = new Socket(InetAddress.getLoopbackAddress(), server.getLocalPort());
          SSLSocket tls = (SSLSocket) clientContext.getSocketFactory().createSocket(plain, host, server.getLocalPort(), true)) {
        tls.startHandshake();
        return true;
      } catch (javax.net.ssl.SSLException e) {
        return false;
      } finally {
        t.join(2000);
      }
    } finally {
      PoolTrust.unregister(id);
    }
  }

  @Test
  void aDnsNameIsTakenByADnsEntryAndAWildcardStandsForOneLabel() throws Exception {
    String ext = "san=dns:db.example.com,dns:*.example.org";
    assertThat(takes("CN=ignored", ext, "db.example.com")).isTrue();
    assertThat(takes("CN=ignored", ext, "DB.Example.COM")).isTrue();
    assertThat(takes("CN=ignored", ext, "x.example.org")).isTrue();
    assertThat(takes("CN=ignored", ext, "a.b.example.org")).as("a wildcard does not cross a dot").isFalse();
    assertThat(takes("CN=ignored", ext, "example.org")).isFalse();
    assertThat(takes("CN=ignored", ext, "other.example.com")).isFalse();
    assertThat(takes("CN=ignored", ext, "ignored")).as("no common name fallback when DNS entries exist").isFalse();
    assertThat(takes("CN=ignored", ext, "127.0.0.1")).as("an address is not named by DNS entries").isFalse();
  }

  @Test
  void anAddressIsTakenOnlyByAnIpEntry() throws Exception {
    String ext = "san=dns:db.example.com,ip:10.1.2.3";
    assertThat(takes("CN=10.9.9.9", ext, "10.1.2.3")).isTrue();
    assertThat(takes("CN=10.9.9.9", ext, "10.1.2.4")).isFalse();
    assertThat(takes("CN=10.9.9.9", ext, "10.9.9.9")).as("not by the common name").isFalse();
  }

  @Test
  void aNameWithNonAsciiLettersIsTakenByItsAsciiForm() throws Exception {
    String ext = "san=dns:xn--bcher-kva.example";
    assertThat(takes("CN=x", ext, "xn--bcher-kva.example")).isTrue();
    assertThat(takes("CN=x", ext, "xn--other-kva.example")).isFalse();
  }

  @Test
  void aCertificateWithOnlyACommonNameIsTakenByThatNameAsHttpsDoes() throws Exception {
    assertThat(takes("CN=old.example.com", null, "old.example.com")).isTrue();
    assertThat(takes("CN=old.example.com", null, "new.example.com")).isFalse();
  }

  @Test
  void aTrustManagerThatCannotCheckANameRefusesRatherThanSkipsTheCheck() throws Exception {
    String id = PoolTrust.register(new X509TrustManager() {
      public void checkClientTrusted(java.security.cert.X509Certificate[] c, String a) {}
      public void checkServerTrusted(java.security.cert.X509Certificate[] c, String a) {}
      public java.security.cert.X509Certificate[] getAcceptedIssuers() { return new java.security.cert.X509Certificate[0]; }
    });
    try {
      PoolTrust t = new PoolTrust(id);
      org.assertj.core.api.Assertions.assertThatThrownBy(() -> t.checkServerTrusted(null, "RSA", (Socket) null))
          .isInstanceOf(java.security.cert.CertificateException.class)
          .hasMessageContaining("cannot be checked");
    } finally {
      PoolTrust.unregister(id);
    }
  }
}
