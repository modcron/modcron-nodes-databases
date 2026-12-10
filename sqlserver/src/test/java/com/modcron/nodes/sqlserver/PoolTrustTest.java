// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.sqlserver;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.cert.X509Certificate;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Which host names a certificate names, from certificates made with the JDK's own keytool. No server is needed. */
class PoolTrustTest {
  @TempDir Path dir;

  private X509Certificate cert(String name, String dn, String ext) throws Exception {
    Path store = dir.resolve(name + ".p12");
    List<String> cmd = new java.util.ArrayList<>(List.of(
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
    return (X509Certificate) ks.getCertificate("k");
  }

  @Test
  void aNameIsNamedByADnsEntryAndAWildcardStandsForOneLabel() throws Exception {
    X509Certificate c = cert("dns", "CN=ignored", "san=dns:db.example.com,dns:*.example.org");
    assertThat(PoolTrust.names(c, "db.example.com")).isTrue();
    assertThat(PoolTrust.names(c, "DB.Example.COM")).isTrue();
    assertThat(PoolTrust.names(c, "x.example.org")).isTrue();
    assertThat(PoolTrust.names(c, "a.b.example.org")).isFalse();
    assertThat(PoolTrust.names(c, "example.org")).isFalse();
    assertThat(PoolTrust.names(c, "other.example.com")).isFalse();
    assertThat(PoolTrust.names(c, "ignored")).as("the common name is not used when there are DNS entries").isFalse();
    assertThat(PoolTrust.names(c, "127.0.0.1")).isFalse();
  }

  @Test
  void anAddressIsNamedOnlyByAnIpEntry() throws Exception {
    X509Certificate c = cert("ip", "CN=10.9.9.9", "san=dns:db.example.com,ip:10.1.2.3");
    assertThat(PoolTrust.names(c, "10.1.2.3")).isTrue();
    assertThat(PoolTrust.names(c, "10.1.2.4")).isFalse();
    assertThat(PoolTrust.names(c, "10.9.9.9")).as("not by the common name").isFalse();
  }

  @Test
  void theCommonNameIsUsedOnlyWhenThereAreNoAlternativeNames() throws Exception {
    X509Certificate c = cert("cn", "CN=old.example.com", null);
    assertThat(PoolTrust.names(c, "old.example.com")).isTrue();
    assertThat(PoolTrust.names(c, "new.example.com")).isFalse();
  }
}
