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

/**
 * The database restarts while the node runs: the messages meanwhile go to the error output with one
 * alarm naming the cause, and once it is back the pool makes new connections and the alarm ends.
 */
@ParameterizedClass(name = "{0}")
@EnumSource(Flavour.class)
class RestartTest {
  @Parameter Flavour flavour;
  @RegisterExtension TestDb db = TestDb.ownServer();

  @Test
  void thePoolRecoversAfterADatabaseRestartAndTheAlarmEnds() throws Exception {
    db.sql("CREATE TABLE seen (n int)");
    try (var h =
        NodeHarness.of(MysqlQuery.class)
            .service("db", db.service())
            .config(Map.of("service", "db", "sql", "SELECT count(*) AS n FROM seen", "result", "first-row"))
            .start()) {
      h.send("{}");
      assertThat(h.next("out").payload().toString()).isEqualTo("{\"n\":0}");
      assertThat(db.modcronConnections()).isEqualTo(1);

      db.server().stop();
      h.send("{}");
      String what = h.poll("error", Duration.ofSeconds(30)).error().what();
      assertThat(what).contains("Cannot reach the database of service db: it refused the connection");
      assertThat(h.alarm().text()).contains("it refused the connection").endsWith("Each message tries again.");
      h.send("{}");
      h.poll("error", Duration.ofSeconds(30));
      assertThat(h.alarmHistory().stream().filter(e -> e.kind().equals("node-alarm")).count()).as("one alarm, not one per message").isEqualTo(1);

      db.server().startAgain();
      h.send("{}");
      assertThat(h.poll("out", Duration.ofSeconds(30)).payload().toString()).isEqualTo("{\"n\":0}");
      assertThat(h.alarm()).isNull();
      assertThat(h.alarmHistory()).extracting(e -> e.kind()).containsExactly("node-alarm", "node-alarm-ended");
      assertThat(h.log()).anyMatch(l -> l.contains("Connected to the database of service db again."));
    }
  }
}
