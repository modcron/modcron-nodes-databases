// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.sqlserver;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.Engine;
import com.modcron.engine.EngineLimits;
import com.modcron.engine.configuration.Connection;
import com.modcron.engine.configuration.Flow;
import com.modcron.engine.configuration.Node;
import com.modcron.engine.spi.ServiceCredentials;
import com.modcron.node.Message;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/**
 * A node replaced by a deploy while its query runs. A query that ends within the stop wait keeps
 * its result, and what it changed is committed, once. Past the stop wait the engine takes the
 * node's working memory back: the message ends in words at its error output, never as a crash, and
 * a transaction is rolled back.
 */
class StoppedMidQueryTest {
  @RegisterExtension static final TestSqlServer SQL = new TestSqlServer();

  static Engine engine(Duration stopWait) {
    return Engine.builder()
        .limits(EngineLimits.DEFAULTS.withBusyNodeAtDeploy(stopWait))
        .classPathNodeTypes(false)
        .nodeTypes(TestFlow.Start.class, TestFlow.Sink.class, SqlServerQuery.class, SqlServerService.class)
        .serviceCredentials(
            new ServiceCredentials() {
              @Override
              public String secret(String scope, String service, String field) {
                return field.equals("password") ? TestSqlServer.PASSWORD : null;
              }

              @Override
              public String accessToken(String scope, String service) {
                return null;
              }
            })
        .build();
  }

  static void deploy(Engine engine, String key, String sql, String result, String transaction) throws Exception {
    List<Node> nodes = List.of(
        TestFlow.node("start", "test-start", Map.of("key", key)),
        TestFlow.node("q", "sqlserver-query", Map.of("service", "db", "sql", sql, "result", result, "transaction", transaction)),
        TestFlow.node("out", "test-sink", Map.of("key", key + "-out")),
        TestFlow.node("err", "test-sink", Map.of("key", key + "-error")));
    List<Connection> wires = List.of(TestFlow.wire("start", "out", "q"), TestFlow.wire("q", "out", "out"), TestFlow.wire("q", "error", "err"));
    String ns = engine.configure().draft().configuration().namespaces().getFirst().id();
    engine.configure().putFlow(new Flow("f", ns, "f", "", nodes, wires, List.of()));
    engine.configure().deploy("test");
  }

  /** What left the replaced node: the message at its output or at its error output, the other null. */
  record Ended(Message out, Message error) {}

  /** Runs the SQL held on a lock and replaces its node by a deploy; the query ends within the stop wait, or past it. */
  static Ended replacedWhileItRuns(String sql, String result, String transaction, boolean within) throws Exception {
    String key = "stop" + System.nanoTime();
    Engine engine = engine(within ? Duration.ofSeconds(30) : Duration.ofSeconds(2));
    engine.start();
    var lock = SQL.lock("gate");
    try {
      engine.configure()
          .putService("server", "db", "sqlserver",
              TestFlow.JSON.readTree("{\"host\":\"127.0.0.1\",\"port\":" + SQL.port() + ",\"database\":\"" + SQL.database() + "\",\"user\":\"" + TestSqlServer.USER + "\",\"tls\":\"disable\"}"),
              null, true);
      deploy(engine, key, sql, result, transaction);
      var host = TestFlow.start(key);
      host.emit("out", host.newMessage(TestFlow.JSON.readTree("{}")));
      while (SQL.waitingForLocks() == 0) Thread.sleep(50);
      Thread deploying = Thread.ofPlatform().start(() -> {
        try {
          deploy(engine, key, sql + " -- redeployed", result, transaction);
        } catch (Exception e) {
          throw new IllegalStateException(e);
        }
      });
      Message error = null;
      if (within) {
        deploying.join(2_000);
        assertThat(deploying.isAlive()).as("the deploy waits for the query").isTrue();
      } else {
        error = TestFlow.queue(key + "-error").poll(20, TimeUnit.SECONDS); // the stop wait is over
        deploying.join(20_000);
      }
      lock.close(); // the old query goes on to its end
      deploying.join(20_000);
      Message out = TestFlow.queue(key + "-out").poll(within ? 20 : 2, TimeUnit.SECONDS);
      if (error == null) error = TestFlow.queue(key + "-error").poll(1, TimeUnit.SECONDS);
      assertThat(TestFlow.queue(key + "-out").poll(1, TimeUnit.SECONDS)).as("sent on at most once").isNull();
      return new Ended(out, error);
    } finally {
      lock.close();
      engine.shutdown(Duration.ofSeconds(5));
    }
  }

  static void tables() throws Exception {
    SQL.sql("IF OBJECT_ID('gate') IS NULL CREATE TABLE gate (n int)");
    SQL.sql("IF OBJECT_ID('changed') IS NULL CREATE TABLE changed (n int)");
    SQL.sql("TRUNCATE TABLE changed");
  }

  static void delivered(Ended e) {
    assertThat(e.error()).as("the error output").isNull();
    assertThat(e.out()).as("the result").isNotNull();
  }

  static void cut(Ended e) {
    assertThat(e.out()).as("nothing was sent on").isNull();
    assertThat(e.error()).as("the message at the error output").isNotNull();
    assertThat(e.error().error().what()).startsWith("interrupted: the node was stopped while handling this message");
    assertThat(e.error().error().crash()).isFalse();
  }

  static final String WRITE = "INSERT INTO changed VALUES (1); SELECT count(*) FROM gate";

  /** Reads what is committed: it waits for a transaction that still holds a row. */
  static String changed() throws Exception {
    return SQL.one("SELECT count(*) FROM changed");
  }

  @Test
  void aReadThatEndsWithinTheStopWaitIsDelivered() throws Exception {
    tables();
    delivered(replacedWhileItRuns("SELECT count(*) AS n FROM gate", "rows", "per-message", true));
  }

  @Test
  void aWriteThatEndsWithinTheStopWaitIsCommittedOnce() throws Exception {
    tables();
    delivered(replacedWhileItRuns(WRITE, "nothing", "per-message", true));
    assertThat(changed()).as("committed, and not run a second time").isEqualTo("1");
  }

  @Test
  void aWriteWithoutATransactionThatEndsWithinTheStopWaitIsRunOnce() throws Exception {
    tables();
    delivered(replacedWhileItRuns(WRITE, "nothing", "none", true));
    assertThat(changed()).isEqualTo("1");
  }

  @Test
  void aReadPastTheStopWaitEndsInWordsNotACrash() throws Exception {
    tables();
    cut(replacedWhileItRuns("SELECT count(*) AS n FROM gate", "rows", "per-message", false));
  }

  @Test
  void aWritePastTheStopWaitIsRolledBack() throws Exception {
    tables();
    cut(replacedWhileItRuns(WRITE, "nothing", "per-message", false));
    assertThat(changed()).as("rolled back, and not run a second time").isEqualTo("0");
  }

  @Test
  void aWriteWithoutATransactionPastTheStopWaitIsNeverRunASecondTime() throws Exception {
    tables();
    cut(replacedWhileItRuns(WRITE, "nothing", "none", false));
    // the first statement committed on its own; sent again it would be 2
    assertThat(changed()).isEqualTo("1");
  }
}
