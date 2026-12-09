// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.redis;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.testing.NodeHarness;
import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import redis.clients.jedis.Jedis;

/**
 * TLS, to a real Redis that takes TLS with a self-signed certificate: required with the
 * certificate not checked, required with it checked (this machine does not trust it: refused in
 * words), and checked in a JVM that trusts it, reaching the server by its name and by an address
 * that is not its name.
 */
class TlsTest {
  @RegisterExtension static final TestRedis REDIS = TestRedis.withTls();

  static RedisService service(String host, boolean skip) {
    return new RedisService(host, REDIS.tlsPort(), "", "", REDIS.database(), "require", skip, null, null);
  }

  static NodeHarness get(RedisService s) {
    return NodeHarness.of(RedisNode.class).service("r", s).config(Map.of("service", "r", "operation", "get", "key", "k")).start();
  }

  @Test
  void withoutTheCheckItTalksOverTls() {
    try (Jedis j = REDIS.jedis()) {
      j.set("k", "over tls");
    }
    try (var h = get(service("127.0.0.1", true))) {
      h.send("{}");
      assertThat(h.next("out", java.time.Duration.ofSeconds(30)).payload().asString()).isEqualTo("over tls");
    }
  }

  @Test
  void aCertificateThisServerDoesNotTrustIsRefusedInWords() {
    try (var h = get(service("localhost", false))) {
      h.send("{}");
      assertThat(h.poll("error", java.time.Duration.ofSeconds(30)).error().what())
          .startsWith("Not run: Cannot reach the Redis server of service r: TLS: its certificate is not trusted by this server or does not name the host")
          .doesNotContain("127.0.0.1");
    }
  }

  @Test
  void aTrustedCertificateWithTheRightNameIsTakenAndTheWrongNameIsNot() throws Exception {
    try (Jedis j = REDIS.jedis()) {
      j.set("k", "checked");
    }
    String java = System.getProperty("java.home") + File.separator + "bin" + File.separator + "java";
    Path trust = REDIS.certificates().resolve("trust.p12");
    Process p =
        new ProcessBuilder(
                List.of(java, "--enable-native-access=ALL-UNNAMED", "-Djavax.net.ssl.trustStore=" + trust, "-Djavax.net.ssl.trustStorePassword=" + Certificates.STORE_PASSWORD,
                    "-cp", System.getProperty("java.class.path"), TlsVerifiedMain.class.getName(), String.valueOf(REDIS.tlsPort()), String.valueOf(REDIS.database())))
            .redirectErrorStream(true)
            .start();
    String out = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
    assertThat(p.waitFor(120, TimeUnit.SECONDS)).isTrue();
    assertThat(out).contains("localhost: checked");
    assertThat(out).contains("127.0.0.1: Not run: Cannot reach the Redis server of service r: TLS: its certificate is not trusted by this server or does not name the host");
  }

  @Test
  void aTlsConnectionHoldsNoMoreThanItIsDeclaredAt() throws Exception {
    Path trust = REDIS.certificates().resolve("trust.p12");
    long measured =
        ConnectionBytesTest.measure(
            REDIS.tlsPort(), List.of("-Djavax.net.ssl.trustStore=" + trust, "-Djavax.net.ssl.trustStorePassword=" + Certificates.STORE_PASSWORD), "tls");
    System.out.println("CONNECTION BYTES with TLS measured " + measured + ", declared " + Settings.CONNECTION_BYTES);
    assertThat(measured).isPositive().isLessThanOrEqualTo(Settings.CONNECTION_BYTES);
  }
}
