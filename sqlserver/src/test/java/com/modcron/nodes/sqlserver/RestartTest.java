// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.sqlserver;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.testing.NodeHarness;
import java.time.Duration;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/**
 * The database goes away while the node runs (the path to the real server is cut and later
 * restored, as a restart does): the messages meanwhile go to the error output with one alarm naming
 * the cause, and once it is back the pool makes new connections and the alarm ends.
 */
class RestartTest {
  @RegisterExtension static final TestSqlServer SQL = new TestSqlServer();

  @Test
  void thePoolRecoversAfterTheDatabaseIsBackAndTheAlarmEnds() throws Exception {
    SQL.sql("CREATE TABLE seen (n int)");
    try (var proxy = new TcpProxy(SQL.host(), SQL.port());
        var h =
            NodeHarness.of(SqlServerQuery.class)
                .service("db", SQL.serviceAt("127.0.0.1", proxy.port()))
                .config(Map.of("service", "db", "sql", "SELECT count(*) AS n FROM seen", "result", "first-row"))
                .start()) {
      h.send("{}");
      assertThat(h.next("out").payload().toString()).isEqualTo("{\"n\":0}");

      proxy.cut();
      h.send("{}");
      String what = h.poll("error", Duration.ofSeconds(30)).error().what();
      assertThat(what).contains("Cannot reach the database of service db: it refused the connection");
      assertThat(h.alarm().text()).contains("it refused the connection").endsWith("Each message tries again.");
      h.send("{}");
      h.poll("error", Duration.ofSeconds(30));
      assertThat(h.alarmHistory().stream().filter(e -> e.kind().equals("node-alarm")).count()).as("one alarm, not one per message").isEqualTo(1);

      proxy.restore();
      h.send("{}");
      assertThat(h.poll("out", Duration.ofSeconds(30)).payload().toString()).isEqualTo("{\"n\":0}");
      assertThat(h.alarm()).isNull();
      assertThat(h.alarmHistory()).extracting(e -> e.kind()).containsExactly("node-alarm", "node-alarm-ended");
      assertThat(h.log()).anyMatch(l -> l.contains("Connected to the database of service db again."));
    }
  }
}
