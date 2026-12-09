// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.mysql;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.ServiceView;
import com.modcron.testing.NodeHarness;
import java.io.File;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.Parameter;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * TLS against a real MariaDB and a real MySQL with TLS on and a self-signed certificate for
 * localhost: checked by default in every mode, refused in words naming both ways out, never
 * quietly used without TLS; not checked only when the service says so. The positive check (a
 * trusted certificate, the right name) runs in a JVM that trusts the certificate ({@link
 * TlsVerifiedMain}).
 */
@ParameterizedClass(name = "{0}")
@EnumSource(Flavour.class)
class TlsTest {
  @Parameter Flavour flavour;
  @RegisterExtension TestDb db = TestDb.withTls().keepServer();

  static final String CIPHER = "SELECT VARIABLE_VALUE AS cipher FROM information_schema.session_status WHERE VARIABLE_NAME = 'Ssl_cipher'";

  /** Whether this connection is TLS: its session has a cipher (MySQL 8.4 keeps session status in performance_schema). */
  static final String TLS_SQL = "SHOW SESSION STATUS LIKE 'Ssl_cipher'";

  NodeHarness query(MysqlService service) {
    return NodeHarness.of(MysqlQuery.class)
        .service("db", service)
        .config(Map.of("service", "db", "sql", "SHOW SESSION STATUS LIKE 'Ssl_cipher'", "result", "first-row"))
        .start();
  }

  void refusedForItsCertificate(MysqlService service) {
    try (var h = query(service)) {
      h.send("{}");
      String what = h.poll("error", java.time.Duration.ofSeconds(30)).error().what();
      assertThat(what)
          .contains("TLS: its certificate is not trusted by this server or does not name the host")
          .contains("modcron.tls.extra-certificates")
          .contains("Don't check the server's certificate")
          .doesNotContain("127.0.0.1")
          .doesNotContain(String.valueOf(db.port()))
          .doesNotContain(TestDb.PASSWORD);
      assertThat(h.alarm().text()).contains("TLS: its certificate is not trusted").doesNotContain("127.0.0.1");
    }
  }

  @Test
  void requireChecksTheCertificateByDefault() {
    refusedForItsCertificate(db.service("127.0.0.1", "require", false));
  }

  @Test
  void preferRefusesACertificateItCannotTrustRatherThanGoingOnWithoutTls() {
    refusedForItsCertificate(db.service("127.0.0.1", "prefer", false));
  }

  @Test
  void withoutTheCheckItConnectsOverTls() {
    MysqlService unchecked = db.service("127.0.0.1", "require", true);
    try (var h = query(unchecked)) {
      h.send("{}");
      JsonNodeAssert.cipherIsSet(h.next("out").payload());
      assertThat(h.alarm()).isNull();
    }
    // the node says so: the engine's warning and start line come from this
    ServiceView view = new ServiceView() {
      @Override
      public <S extends Record> S service(String name, Class<S> type) {
        return type.cast(unchecked);
      }
    };
    var config = com.modcron.node.Configs.build(MysqlQuery.Config.class, Map.of("service", "db", "sql", "SELECT 1"));
    assertThat(new MysqlQuery().skipsTlsChecks(config, view)).isTrue();
    ServiceView disabled = new ServiceView() {
      @Override
      public <S extends Record> S service(String name, Class<S> type) {
        return type.cast(db.service("127.0.0.1", "disable", true));
      }
    };
    assertThat(new MysqlQuery().skipsTlsChecks(config, disabled)).as("no TLS, nothing unchecked").isFalse();
  }

  @Test
  void disableConnectsWithoutTls() {
    try (var h = query(db.service("127.0.0.1", "disable", false))) {
      h.send("{}");
      assertThat(h.next("out").payload().get("Value").asString()).isEmpty();
    }
  }

  @Test
  void aTrustedCertificateWithTheRightNameIsTakenAndTheWrongNameIsNot() throws Exception {
    List<String> lines = verified();
    assertThat(lines.stream().filter(l -> l.startsWith("localhost: ")).findFirst().orElseThrow()).contains("\"Variable_name\":\"Ssl_cipher\"").doesNotContain("\"Value\":\"\"");
    assertThat(lines.stream().filter(l -> l.startsWith("127.0.0.1: ")).findFirst().orElseThrow())
        .contains("TLS: its certificate is not trusted by this server or does not name the host");
  }

  @Test
  void aTlsConnectionHoldsNoMoreThanItIsDeclaredAt() throws Exception {
    long measured = ConnectionBytesTest.measure(db, trusting(), "tls");
    System.out.println("CONNECTION BYTES with TLS measured " + measured + ", declared " + Settings.CONNECTION_BYTES);
    assertThat(measured).isPositive().isLessThanOrEqualTo(Settings.CONNECTION_BYTES);
  }

  /**
   * A JVM that trusts the test certificate. On a server, modcron.tls.extra-certificates is put
   * into the JVM's default SSLContext at start, which both a running node and a simulation use; the
   * harness and NodeTester have no server to do that, so a checked TLS test runs in a JVM given
   * this truststore instead.
   */
  List<String> trusting() {
    return List.of(
        "-Djavax.net.ssl.trustStore=" + db.certificates().resolve("trust.p12"),
        "-Djavax.net.ssl.trustStorePassword=" + Certificates.STORE_PASSWORD,
        "-Djavax.net.ssl.trustStoreType=PKCS12");
  }

  /** Runs {@link TlsVerifiedMain} in a JVM that trusts the server's certificate. */
  List<String> verified() throws Exception {
    String java = System.getProperty("java.home") + File.separator + "bin" + File.separator + "java";
    List<String> command = new java.util.ArrayList<>(List.of(java));
    command.addAll(trusting());
    command.addAll(List.of("-cp", System.getProperty("java.class.path"), TlsVerifiedMain.class.getName(), String.valueOf(db.port()), db.database()));
    Process p = new ProcessBuilder(command).redirectErrorStream(true).start();
    String out = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
    assertThat(p.waitFor(120, TimeUnit.SECONDS)).isTrue();
    assertThat(p.exitValue()).as(out).isZero();
    return out.lines().toList();
  }

  /** The row of {@code SHOW SESSION STATUS LIKE 'Ssl_cipher'} has a cipher in it. */
  static final class JsonNodeAssert {
    static void cipherIsSet(tools.jackson.databind.JsonNode row) {
      assertThat(row.get("Variable_name").asString()).isEqualTo("Ssl_cipher");
      assertThat(row.get("Value").asString()).isNotEmpty();
    }
  }
}
