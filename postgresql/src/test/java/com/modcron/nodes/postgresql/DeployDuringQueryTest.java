// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.postgresql;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.Engine;
import com.modcron.engine.EngineLimits;
import com.modcron.engine.configuration.Connection;
import com.modcron.engine.configuration.EngineSettings;
import com.modcron.engine.configuration.Flow;
import com.modcron.engine.configuration.Node;
import com.modcron.engine.spi.ServiceCredentials;
import com.modcron.node.Message;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/**
 * A deploy that replaces the node while a statement runs. A statement that ends within the stop
 * wait keeps its result, and what it changed is committed, once. Past the stop wait the message
 * ends in words at the error output, never as a crash, and its SQL is never run a second time.
 */
class DeployDuringQueryTest {
  @RegisterExtension static final TestPostgres PG = new TestPostgres();

  /** The write comes first, so it is done and not yet committed while the sleep runs. */
  private static final String WRITE = "SELECT nextval('runs'); INSERT INTO changed VALUES (1); SELECT pg_sleep(4)";

  private static final String READ = "SELECT pg_sleep(4), 1 AS one";

  /** What left the replaced node: the message at its output or at its error output, the other null. */
  private record Ended(Message out, Message error) {}

  @Test
  void aReadThatEndsWithinTheStopWaitIsDelivered() throws Exception {
    delivered(replacedWhileItRuns(READ, "rows", "per-message", Duration.ofSeconds(30)));
  }

  @Test
  void aWriteThatEndsWithinTheStopWaitIsCommittedOnce() throws Exception {
    changedTable();
    delivered(replacedWhileItRuns(WRITE, "rows", "several-statements", Duration.ofSeconds(30)));
    assertThat(changed()).as("committed").isEqualTo("1");
    assertThat(runs()).as("times the SQL was run").isEqualTo("1");
  }

  @Test
  void aReadPastTheStopWaitEndsInWordsNotACrash() throws Exception {
    cut(replacedWhileItRuns(READ, "rows", "per-message", Duration.ofSeconds(1)));
  }

  @Test
  void aWritePastTheStopWaitIsNeverRunASecondTime() throws Exception {
    changedTable();
    cut(replacedWhileItRuns(WRITE, "nothing", "several-statements", Duration.ofSeconds(1)));
    assertThat(runs()).as("times the SQL was run").isEqualTo("1");
    // the message's words leave open whether it was carried out
    assertThat(changed()).as("carried out at most once").isIn("0", "1");
  }

  // The node runs on a thread of its own, so its statement outlives the stop wait. The fault: it
  // was committed after its message had left by the error output.
  @RepeatedTest(10)
  void aWriteOnItsOwnThreadPastTheStopWaitIsRolledBack() throws Exception {
    changedTable();
    cut(replacedWhileItRuns(WRITE, "nothing", "several-statements", Duration.ofSeconds(1), "always"));
    assertThat(changed()).as("committed after the message ended in words").isEqualTo("0");
  }

  @Test
  void aStatementAfterTheStopWaitIsNotSent() throws Exception {
    changedTable();
    cut(replacedWhileItRuns("SELECT pg_sleep(4); SELECT nextval('runs')", "nothing", "several-statements", Duration.ofSeconds(1), "always"));
    assertThat(PG.one("SELECT is_called FROM runs")).as("the later statement ran").isEqualTo("f");
  }

  /** The known limit: with no commit to hold back, a statement already sent stays in effect. */
  @Test
  void aSingleStatementWithoutATransactionThatIsAlreadySentStaysInEffect() throws Exception {
    changedTable();
    cut(replacedWhileItRuns("INSERT INTO changed SELECT 1 FROM pg_sleep(4)", "nothing", "per-message", Duration.ofSeconds(1), "always"));
    assertThat(changed()).as("carried out").isEqualTo("1");
  }

  private static void delivered(Ended e) {
    assertThat(e.error()).as("the error output").isNull();
    assertThat(e.out()).as("the result").isNotNull();
  }

  private static void cut(Ended e) {
    assertThat(e.out()).as("nothing was sent on").isNull();
    assertThat(e.error()).as("the message at the error output").isNotNull();
    assertThat(e.error().error().what()).startsWith("interrupted: the node was stopped while handling this message");
    assertThat(e.error().error().crash()).isFalse();
  }

  private void changedTable() {
    PG.sql("DROP TABLE IF EXISTS changed");
    PG.sql("CREATE TABLE changed (n int)");
    PG.sql("DROP SEQUENCE IF EXISTS runs");
    PG.sql("CREATE SEQUENCE runs");
  }

  /** How often the SQL was run, committed or not: a sequence is not rolled back. */
  private String runs() {
    return PG.one("SELECT CASE WHEN is_called THEN last_value ELSE 0 END FROM runs");
  }

  private String changed() {
    return PG.one("SELECT count(*) FROM changed");
  }

  /** Replaces the node by a deploy while its SQL runs; returns once the database runs nothing of it any more. */
  private Ended replacedWhileItRuns(String sql, String result, String transaction, Duration stopWait) throws Exception {
    return replacedWhileItRuns(sql, result, transaction, stopWait, null);
  }

  private Ended replacedWhileItRuns(String sql, String result, String transaction, Duration stopWait, String ownThread) throws Exception {
    String key = "stop" + System.nanoTime();
    Engine engine = engine(stopWait);
    engine.start();
    try {
      engine.configure().putService("server", "db", "postgresql",
          TestFlow.JSON.readTree("{\"host\":\"127.0.0.1\",\"port\":" + PG.port() + ",\"database\":\"" + PG.database() + "\",\"user\":\"" + TestPostgres.USER + "\",\"tls\":\"disable\"}"),
          null, true);
      deploy(engine, key, sql, result, transaction, 30, ownThread);
      var host = TestFlow.start(key);
      host.emit("out", host.newMessage(TestFlow.JSON.readTree("{}")));
      until("1");
      deploy(engine, key, sql, result, transaction, 31, ownThread); // a changed node: the old one is stopped
      Message out = TestFlow.queue(key + "-out").poll(2, TimeUnit.SECONDS);
      Message error = TestFlow.queue(key + "-error").poll(out == null ? 20 : 1, TimeUnit.SECONDS);
      until("0");
      Message more = TestFlow.queue(key + "-out").poll(1, TimeUnit.SECONDS);
      assertThat(out != null && more != null).as("sent on twice").isFalse();
      return new Ended(out != null ? out : more, error);
    } finally {
      engine.shutdown(Duration.ofSeconds(5));
    }
  }

  /** Waits until this many statements with the sleep run on the database. */
  private void until(String count) throws InterruptedException {
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
    while (!running().equals(count) && System.nanoTime() < end) Thread.sleep(50);
    assertThat(running()).as("statements running on the database").isEqualTo(count);
  }

  private String running() {
    return PG.adminColumn("SELECT count(*) FROM pg_stat_activity WHERE datname = '" + PG.database() + "' AND state = 'active' AND query LIKE '%pg_sleep(4)%'").getFirst();
  }

  private static Engine engine(Duration stopWait) {
    return Engine.builder()
        .limits(EngineLimits.DEFAULTS.withBusyNodeAtDeploy(stopWait))
        .classPathNodeTypes(false)
        .nodeTypes(TestFlow.Start.class, TestFlow.Sink.class, PostgresqlQuery.class, PostgresqlService.class)
        .serviceCredentials(
            new ServiceCredentials() {
              @Override
              public String secret(String scope, String service, String field) {
                return field.equals("password") ? TestPostgres.PASSWORD : null;
              }

              @Override
              public String accessToken(String scope, String service) {
                return null;
              }
            })
        .build();
  }

  private static void deploy(Engine engine, String key, String sql, String result, String transaction, int timeLimit, String ownThread) throws Exception {
    List<Node> nodes = List.of(
        TestFlow.node("start", "test-start", Map.of("key", key)),
        onThread(TestFlow.node("q", "postgresql-query", Map.of("service", "db", "sql", sql, "result", result, "transaction", transaction, "timeLimitSeconds", timeLimit)), ownThread),
        TestFlow.node("out", "test-sink", Map.of("key", key + "-out")),
        TestFlow.node("err", "test-sink", Map.of("key", key + "-error")));
    List<Connection> wires = List.of(TestFlow.wire("start", "out", "q"), TestFlow.wire("q", "out", "out"), TestFlow.wire("q", "error", "err"));
    String ns = engine.configure().draft().configuration().namespaces().getFirst().id();
    engine.configure().putFlow(new Flow("f", ns, "f", "", nodes, wires, List.of()));
    engine.configure().deploy("test");
  }

  private static Node onThread(Node n, String ownThread) {
    return new Node(n.id(), null, n.name(), n.type(), n.config(),
        new EngineSettings(null, null, null, null, null, null, null, null, null, ownThread), null);
  }
}
