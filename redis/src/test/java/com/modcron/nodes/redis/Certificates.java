// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.redis;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.PrivateKey;
import java.security.cert.Certificate;
import java.util.Base64;
import java.util.List;

/**
 * A self-signed certificate for the name localhost, made with keytool (it comes with the JDK), as
 * the PEM files PostgreSQL reads ({@code server.crt}, {@code server.key}) and as a trust store
 * holding it ({@code trust.p12}, password changeit) for a JVM that is to trust it.
 */
final class Certificates {
  private Certificates() {}

  static final String STORE_PASSWORD = "changeit";

  static Path make(Path folder) throws IOException {
    String keytool = Path.of(System.getProperty("java.home"), "bin", "keytool").toString();
    Path keys = folder.resolve("server.p12");
    run(List.of(keytool, "-genkeypair", "-alias", "redis", "-keyalg", "RSA", "-keysize", "2048", "-validity", "3",
        "-dname", "CN=localhost", "-ext", "SAN=dns:localhost", "-storetype", "PKCS12",
        "-keystore", keys.toString(), "-storepass", STORE_PASSWORD));
    Path cert = folder.resolve("server.cer");
    run(List.of(keytool, "-exportcert", "-alias", "redis", "-keystore", keys.toString(), "-storepass", STORE_PASSWORD,
        "-file", cert.toString()));
    run(List.of(keytool, "-importcert", "-noprompt", "-alias", "redis", "-file", cert.toString(), "-storetype", "PKCS12",
        "-keystore", folder.resolve("trust.p12").toString(), "-storepass", STORE_PASSWORD));
    try (InputStream in = Files.newInputStream(keys)) {
      KeyStore ks = KeyStore.getInstance("PKCS12");
      ks.load(in, STORE_PASSWORD.toCharArray());
      PrivateKey key = (PrivateKey) ks.getKey("redis", STORE_PASSWORD.toCharArray());
      Certificate c = ks.getCertificate("redis");
      Files.writeString(folder.resolve("server.key"), pem("PRIVATE KEY", key.getEncoded()));
      Files.writeString(folder.resolve("server.crt"), pem("CERTIFICATE", c.getEncoded()));
    } catch (java.security.GeneralSecurityException e) {
      throw new IOException(e);
    }
    return folder;
  }

  private static String pem(String type, byte[] der) {
    return "-----BEGIN " + type + "-----\n"
        + Base64.getMimeEncoder(64, "\n".getBytes(StandardCharsets.US_ASCII)).encodeToString(der)
        + "\n-----END " + type + "-----\n";
  }

  private static void run(List<String> command) throws IOException {
    Process p = new ProcessBuilder(command).redirectErrorStream(true).start();
    String out = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
    try {
      if (p.waitFor() != 0) throw new IOException("keytool failed: " + out);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IOException(e);
    }
  }
}
