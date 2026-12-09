// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.sqlserver;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.Engine;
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
 * A node replaced by a deploy while its query runs: the engine gives the node's working memory back
 * when it stops it, so what the query then reads can no longer be counted. The message ends in
 * words at its error output, never as a crash, and nothing the batch changed is kept.
 */
class StoppedMidQueryTest {
  static final String STOPPED = "the node was stopped or replaced by a deploy while handling this message; it was not handled again,"
      + " because what the node had already sent may have been carried out";

  @RegisterExtension static final TestSqlServer SQL = new TestSqlServer();

  static Engine engine() {
    return Engine.builder()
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

  /** Runs the SQL held on a lock, replaces the node by a deploy, lets the query go on; returns what it said. */
  static String replacedWhileItRuns(String sql, String result) throws Exception {
    return replacedWhileItRuns(sql, result, "per-message");
  }

  static String replacedWhileItRuns(String sql, String result, String transaction) throws Exception {
    String key = "stop" + System.nanoTime();
    Engine engine = engine();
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
      // the same flow with another SQL: the node is stopped and a new one started
      // (the deploy waits for the run a while before it stops the node, so it is made on a thread)
      Thread deploying = Thread.ofPlatform().start(() -> {
        try {
          deploy(engine, key, sql + " -- redeployed", result, transaction);
        } catch (Exception e) {
          throw new IllegalStateException(e);
        }
      });
      deploying.join(25_000);
      System.out.println("STOPTEST deploy returned: " + !deploying.isAlive());
      lock.close(); // the old query goes on and finds its node gone
      deploying.join(10_000);
      Message error = TestFlow.queue(key + "-error").poll(30, TimeUnit.SECONDS);
      assertThat(error).as("the old run ended at the error output, not as a crash").isNotNull();
      assertThat(TestFlow.queue(key + "-out").poll(1, TimeUnit.SECONDS)).as("nothing was sent on").isNull();
      return error.error().what();
    } finally {
      lock.close();
      engine.shutdown(Duration.ofSeconds(5));
    }
  }

  @Test
  void aDeployWhileRowsAreReadEndsInWordsNotACrash() throws Exception {
    SQL.sql("IF OBJECT_ID('gate') IS NULL CREATE TABLE gate (n int)");
    String what = replacedWhileItRuns("SELECT count(*) AS n FROM gate", "rows");
    assertThat(what).isEqualTo(STOPPED);
  }

  @Test
  void aDeployWhileAWriteRunsRollsItBack() throws Exception {
    SQL.sql("IF OBJECT_ID('gate') IS NULL CREATE TABLE gate (n int)");
    SQL.sql("IF OBJECT_ID('changed') IS NULL CREATE TABLE changed (n int)");
    SQL.sql("TRUNCATE TABLE changed");
    String what = replacedWhileItRuns("INSERT INTO changed VALUES (1); SELECT count(*) FROM gate", "nothing");
    assertThat(what).isEqualTo(STOPPED);
    assertThat(SQL.one("SELECT count(*) FROM changed")).as("rolled back, and not run a second time").isEqualTo("0");
  }

  @Test
  void aDeployWhileAWriteRunsWithoutATransactionIsNeverRunASecondTime() throws Exception {
    SQL.sql("IF OBJECT_ID('gate') IS NULL CREATE TABLE gate (n int)");
    SQL.sql("IF OBJECT_ID('changed') IS NULL CREATE TABLE changed (n int)");
    SQL.sql("TRUNCATE TABLE changed");
    String what = replacedWhileItRuns("INSERT INTO changed VALUES (1); SELECT count(*) FROM gate", "nothing", "none");
    assertThat(what).isEqualTo(STOPPED);
    // the first statement committed on its own, as the words say it may have; sent again it would be 2
    assertThat(SQL.one("SELECT count(*) FROM changed")).isEqualTo("1");
  }
}
