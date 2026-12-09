// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.mysql;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.testing.NodeHarness;
import java.time.Duration;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.Parameter;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.EnumSource;

/** A server with no TLS: require is refused in words, prefer goes on without it. */
@ParameterizedClass(name = "{0}")
@EnumSource(Flavour.class)
class NoTlsTest {
  @Parameter Flavour flavour;
  @RegisterExtension TestDb db = TestDb.withoutTls().keepServer();

  NodeHarness query(MysqlService service) {
    return NodeHarness.of(MysqlQuery.class)
        .service("db", service)
        .config(Map.of("service", "db", "sql", "SHOW SESSION STATUS LIKE 'Ssl_cipher'", "result", "first-row"))
        .start();
  }

  @Test
  void tlsRequiredAgainstAServerWithoutTlsIsSaidInWords() {
    try (var h = query(db.service("127.0.0.1", "require", false))) {
      h.send("{}");
      String what = h.poll("error", Duration.ofSeconds(30)).error().what();
      assertThat(what).contains("TLS: the server does not offer TLS, and the service's TLS is require");
      assertThat(h.alarm().text()).contains("TLS: the server does not offer TLS");
    }
  }

  @Test
  void preferGoesOnWithoutTlsWhenTheServerHasNone() {
    try (var h = query(db.service("127.0.0.1", "prefer", false))) {
      h.send("{}");
      assertThat(h.next("out").payload().get("Value").asString()).isEmpty();
    }
  }
}
