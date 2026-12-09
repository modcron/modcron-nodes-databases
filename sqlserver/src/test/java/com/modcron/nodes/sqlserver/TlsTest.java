// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.sqlserver;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.testing.NodeHarness;
import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/**
 * TLS against a real SQL Server: checked by default in every mode, refused in words naming both
 * ways out; not checked only when the service says so; and none when it is disabled. The server's
 * own certificate (made for itself, or one the test setup gave it) is not one this machine trusts.
 * The positive check (a trusted certificate, the right name) needs the server to have a certificate
 * for the name {@code localhost} and runs in a JVM that trusts it ({@link TlsVerifiedMain}), when
 * {@code MODCRON_TEST_SQLSERVER_TRUST_DIR} names the folder with that trust store.
 */
class TlsTest {
  @RegisterExtension static final TestSqlServer SQL = new TestSqlServer();

  static final String TRUST_DIR = "MODCRON_TEST_SQLSERVER_TRUST_DIR";

  static NodeHarness query(SqlServerService service) {
    return NodeHarness.of(SqlServerQuery.class)
        .service("db", service)
        .config(Map.of("service", "db", "sql", "SELECT encrypt_option AS e FROM sys.dm_exec_connections WHERE session_id = @@SPID", "result", "first-row"))
        .start();
  }

  static void refusedForItsCertificate(SqlServerService service) {
    try (var h = query(service)) {
      h.send("{}");
      // the pool tries for its whole wait before it gives up
      String what = h.poll("error", java.time.Duration.ofSeconds(30)).error().what();
      assertThat(what)
          .contains("TLS: its certificate is not trusted by Java's own certificate authorities on this server")
          .contains("are not used for SQL Server yet")
          .contains("Don't check the server's certificate")
          .doesNotContain("127.0.0.1")
          .doesNotContain(String.valueOf(SQL.port()))
          .doesNotContain(TestSqlServer.PASSWORD);
      assertThat(h.alarm().text()).contains("TLS: its certificate is not trusted").doesNotContain("127.0.0.1");
    }
  }

  @Test
  void requireChecksTheCertificateByDefault() {
    refusedForItsCertificate(SQL.service("require", false));
  }

  @Test
  void withoutTheCheckItConnectsOverTls() {
    for (String mode : List.of("require")) {
      try (var h = query(SQL.service(mode, true))) {
        h.send("{}");
        assertThat(h.next("out").payload().toString()).as(mode).isEqualTo("{\"e\":\"TRUE\"}");
        assertThat(h.alarm()).isNull();
      }
    }
  }

  @Test
  void disableConnectsWithoutEncryptingTheData() {
    try (var h = query(SQL.service("disable", false))) {
      h.send("{}");
      assertThat(h.next("out").payload().toString()).isEqualTo("{\"e\":\"FALSE\"}");
    }
  }

  @Test
  void aTrustedCertificateWithTheRightNameIsTakenAndTheWrongNameIsNot() throws Exception {
    Path dir = trustDir();
    List<String> lines = verified(dir);
    for (String tls : List.of("require")) {
      assertThat(lines).contains(tls + " localhost: {\"e\":\"TRUE\"}");
      assertThat(lines.stream().filter(l -> l.startsWith(tls + " 127.0.0.1: ")).findFirst().orElseThrow())
          .contains("TLS: its certificate is not trusted by Java's own certificate authorities on this server");
    }
  }

  @Test
  void aTlsConnectionHoldsNoMoreThanItIsDeclaredAt() throws Exception {
    long measured = ConnectionBytesTest.measure(SQL, "tls");
    System.out.println("CONNECTION BYTES with TLS measured " + measured + ", declared " + Settings.CONNECTION_BYTES);
    assertThat(measured).isPositive().isLessThanOrEqualTo(Settings.CONNECTION_BYTES);
  }

  static Path trustDir() {
    String dir = System.getenv(TRUST_DIR);
    if ((dir == null || dir.isBlank() || !Files.exists(Path.of(dir, "trust.p12"))) && "1".equals(System.getenv("MODCRON_TEST_REQUIRE_SERVERS")))
      throw new IllegalStateException(TRUST_DIR + " is not set to a folder with trust.p12 (MODCRON_TEST_REQUIRE_SERVERS=1)");
    Assumptions.assumeTrue(dir != null && !dir.isBlank() && Files.exists(Path.of(dir, "trust.p12")),
        "Skipped: set " + TRUST_DIR + " to a folder with trust.p12 (password changeit) holding the certificate of a server with the name localhost (see the README).");
    return Path.of(dir);
  }

  /**
   * Runs {@link TlsVerifiedMain} in a JVM that trusts the server's certificate. On a server,
   * the driver checks the certificate against Java's own trust (its cacerts, or javax.net.ssl.trustStore),
   * so the checked TLS test runs in a JVM given this truststore.
   */
  static List<String> verified(Path dir) throws Exception {
    String java = System.getProperty("java.home") + File.separator + "bin" + File.separator + "java";
    List<String> command = new ArrayList<>(List.of(java));
    command.addAll(List.of("-Djavax.net.ssl.trustStore=" + dir.resolve("trust.p12"), "-Djavax.net.ssl.trustStorePassword=changeit", "-Djavax.net.ssl.trustStoreType=PKCS12"));
    command.addAll(List.of("-cp", System.getProperty("java.class.path"), TlsVerifiedMain.class.getName(), String.valueOf(SQL.port()), SQL.database()));
    Process p = new ProcessBuilder(command).redirectErrorStream(true).start();
    String out = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
    assertThat(p.waitFor(180, TimeUnit.SECONDS)).isTrue();
    assertThat(p.exitValue()).as(out).isZero();
    return out.lines().toList();
  }
}
