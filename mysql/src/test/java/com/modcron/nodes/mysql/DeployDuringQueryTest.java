// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.mysql;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.Engine;
import com.modcron.engine.configuration.Connection;
import com.modcron.engine.configuration.Flow;
import com.modcron.engine.configuration.Node;
import com.modcron.engine.spi.ServiceCredentials;
import com.modcron.node.Message;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

/**
 * A deploy that replaces the node while a statement runs: the engine takes the node's working
 * memory back at its stop, so the statement is cancelled and the message ends in words, never as a
 * crashed node ("This working memory was given back").
 */
class DeployDuringQueryTest extends Both {
  static final JsonMapper JSON = TestFlow.JSON;

  @Test
  void aStatementCutShortByADeployEndsInWordsAndNothingIsLeftRunning() throws Exception {
    Engine engine =
        Engine.builder()
            .classPathNodeTypes(false)
            .nodeTypes(TestFlow.Start.class, TestFlow.Sink.class, MysqlQuery.class, MysqlService.class)
            .serviceCredentials(
                new ServiceCredentials() {
                  @Override
                  public String secret(String scope, String service, String field) {
                    return field.equals("password") ? TestDb.PASSWORD : null;
                  }

                  @Override
                  public String accessToken(String scope, String service) {
                    return null;
                  }
                })
            .build();
    engine.start();
    try {
      engine.configure().putService("server", "db", "mysql",
          JSON.readTree("{\"host\":\"127.0.0.1\",\"port\":" + db.port() + ",\"database\":\"" + db.database() + "\",\"user\":\"" + TestDb.USER + "\",\"tls\":\"disable\"}"),
          null, true);
      deploy(engine, 30);
      var host = TestFlow.start("go");
      host.emit("out", host.newMessage(JSON.readTree("{}")));
      Thread.sleep(700); // the statement is running on the database
      deploy(engine, 31); // a changed node: it is replaced, the old one stopped
      Message error = TestFlow.queue("err").poll(30, TimeUnit.SECONDS);
      assertThat(TestFlow.queue("ok").peek()).as("it did not finish as if it had run").isNull();
      assertThat(error).as("the message ends at the error output, in words").isNotNull();
      // in this node's words, or the engine's own once a given-back lease throws WaitCancelled: in words either way
      assertThat(error.error().what())
          .isNotBlank()
          .doesNotContain("given back")
          .doesNotContain("crashed")
          .doesNotContain("IllegalStateException");
      // nothing of the cancelled statement is left running on the database
      for (int i = 0; i < 60 && !running().equals("0"); i++) Thread.sleep(100);
      assertThat(running()).isEqualTo("0");
      assertThat(TestFlow.queue("ok").peek()).as("the cancelled statement sent nothing on").isNull();
      // the node that replaced it works
      host.emit("out", host.newMessage(JSON.readTree("{}")));
      assertThat(TestFlow.queue("ok").poll(30, TimeUnit.SECONDS)).isNotNull();
    } finally {
      engine.shutdown(Duration.ofSeconds(5));
    }
  }

  private String running() {
    return db.adminColumn("SELECT count(*) FROM information_schema.processlist WHERE db = '" + db.database() + "' AND info LIKE '%SLEEP(3)%'").getFirst();
  }

  static void deploy(Engine engine, int timeLimit) throws Exception {
    List<Node> nodes = new ArrayList<>();
    List<Connection> wires = new ArrayList<>();
    nodes.add(TestFlow.node("start", "test-start", Map.of("key", "go")));
    nodes.add(TestFlow.node("q", "mysql-query", Map.of("service", "db", "sql", "SELECT SLEEP(3) AS s, 1 AS one", "timeLimitSeconds", timeLimit)));
    nodes.add(TestFlow.node("ok", "test-sink", Map.of("key", "ok")));
    nodes.add(TestFlow.node("err", "test-sink", Map.of("key", "err")));
    wires.add(TestFlow.wire("start", "out", "q"));
    wires.add(TestFlow.wire("q", "out", "ok"));
    wires.add(TestFlow.wire("q", "error", "err"));
    String ns = engine.configure().draft().configuration().namespaces().getFirst().id();
    engine.configure().putFlow(new Flow("f", ns, "f", "", nodes, wires, List.of()));
    engine.configure().deploy("test");
  }
}
