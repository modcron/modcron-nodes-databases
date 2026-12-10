// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.mongodb;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Configs;
import com.modcron.node.ServiceView;
import com.modcron.testing.NodeHarness;
import java.io.File;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/**
 * TLS against a real mongod that requires it, with a self-signed certificate for localhost: checked
 * by default, refused in words naming both ways out; not checked only when the service says so. The
 * positive check (a trusted certificate, the right name) runs in a JVM that trusts the certificate
 * ({@link TlsVerifiedMain}).
 */
class TlsTest {
  @RegisterExtension static final TestMongo MONGO = TestMongo.withTls();
  /** A server whose certificate names another host: trusted, but not the name it is reached by. */
  @RegisterExtension static final TestMongo OTHER = TestMongo.withTls("other.example");

  static NodeHarness find(MongodbService service) {
    return NodeTest.node(service, "c");
  }

  @Test
  void theCertificateIsCheckedByDefault() {
    try (var h = find(MONGO.tlsService("127.0.0.1", false))) {
      String what = NodeTest.refused(h, "{}");
      assertThat(what)
          .contains("TLS: its certificate is not trusted by this server or does not name the host")
          .contains("modcron.tls.extra-certificates")
          .contains("Don't check the server's certificate")
          .doesNotContain("127.0.0.1")
          .doesNotContain(String.valueOf(MONGO.port()));
      assertThat(h.alarm().text()).contains("TLS: its certificate is not trusted").doesNotContain("127.0.0.1");
    }
  }

  @Test
  void withoutTheCheckItConnectsOverTls() {
    var unchecked = MONGO.tlsService("127.0.0.1", true);
    try (var h = find(unchecked)) {
      h.send("{}");
      assertThat(h.next("out", Duration.ofSeconds(30)).payload().toString()).isEqualTo("[]");
      assertThat(h.alarm()).isNull();
    }
    ServiceView view = new ServiceView() {
      @Override
      public <S extends Record> S service(String name, Class<S> type) {
        return type.cast(unchecked);
      }
    };
    var config = Configs.build(MongodbNode.Config.class, Map.of("service", "db", "collection", "c"));
    assertThat(new MongodbNode().skipsTlsChecks(config, view)).isTrue();
    ServiceView plain = new ServiceView() {
      @Override
      public <S extends Record> S service(String name, Class<S> type) {
        return type.cast(new MongodbService(null, "127.0.0.1", MONGO.port(), null, null, null, null, "d", false, true, null, null));
      }
    };
    assertThat(new MongodbNode().skipsTlsChecks(config, plain)).as("no TLS, nothing unchecked").isFalse();
  }

  @Test
  void aServerThatRequiresTlsIsNotReachedWithout() {
    try (var h = find(new MongodbService(null, "127.0.0.1", MONGO.port(), null, null, null, null, "d", false, false, null, null))) {
      assertThat(NodeTest.refused(h, "{}")).startsWith("Not run: ");
    }
  }

  @Test
  void aTrustedCertificateWithTheRightNameIsTakenAndTheWrongNameIsNot() throws Exception {
    List<String> lines = verified();
    assertThat(lines).contains("right name: []");
    assertThat(lines.stream().filter(l -> l.startsWith("wrong name: ")).findFirst().orElseThrow())
        .contains("TLS: its certificate is not trusted by this server or does not name the host");
    // reached by its address, with a trusted certificate that names only localhost: refused
    assertThat(lines.stream().filter(l -> l.startsWith("ip address: ")).findFirst().orElseThrow())
        .contains("TLS: its certificate is not trusted by this server or does not name the host");
  }

  /** A JVM that trusts the test certificate (on a server, modcron.tls.extra-certificates does this to the default context). */
  static List<String> trusting() throws java.io.IOException {
    return List.of(
        "-Djavax.net.ssl.trustStore=" + Certificates.trustingBoth(MONGO.certificates(), OTHER.certificates()),
        "-Djavax.net.ssl.trustStorePassword=" + Certificates.STORE_PASSWORD,
        "-Djavax.net.ssl.trustStoreType=PKCS12");
  }

  static List<String> verified() throws Exception {
    String java = System.getProperty("java.home") + File.separator + "bin" + File.separator + "java";
    List<String> command = new java.util.ArrayList<>(List.of(java));
    command.addAll(trusting());
    command.addAll(List.of("-cp", System.getProperty("java.class.path"), TlsVerifiedMain.class.getName(), String.valueOf(MONGO.port()), String.valueOf(OTHER.port())));
    Process p = new ProcessBuilder(command).redirectErrorStream(true).start();
    String out = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
    assertThat(p.waitFor(180, TimeUnit.SECONDS)).isTrue();
    assertThat(p.exitValue()).as(out).isZero();
    return out.lines().toList();
  }
}
