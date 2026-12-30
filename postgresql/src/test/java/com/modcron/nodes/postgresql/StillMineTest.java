// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.postgresql;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.ConnectionNeed;
import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.NodeHost;
import com.modcron.node.NodeType;
import com.modcron.node.Outputs;
import com.modcron.node.ProcessNode;
import com.modcron.node.ServiceView;
import com.modcron.node.WaitCancelled;
import com.modcron.testing.NodeHarness;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/**
 * The stop wait ends between two steps of a write: what the node does when the server tells it so,
 * before it sends the statement and before it commits.
 */
class StillMineTest {
  @RegisterExtension static final TestPostgres PG = new TestPostgres();

  private static final String STOPPED = "The node was stopped (a deploy replaced it): ";
  private static final String NOT_COMMITTED = "the transaction was not committed, so the database rolls it back.";

  private static volatile int ask;
  private static volatile Throwable answer;
  private static volatile CompletableFuture<Throwable> thrown;

  /** The query node on the stand-in's host; keeps what it throws. */
  @NodeType(id = "test-still-mine-query", name = "Still mine query")
  public static class Told implements ProcessNode<PostgresqlQuery.Config> {
    private final PostgresqlQuery node = new PostgresqlQuery();

    @Override
    public void start(NodeHost<PostgresqlQuery.Config> h) throws Exception {
      node.start(h);
    }

    @Override
    public Outputs onMessage(Message in, NodeHost<PostgresqlQuery.Config> h) {
      try {
        Outputs out = node.onMessage(in, StandInMemory.answering(h, ask, answer));
        thrown.complete(null);
        return out;
      } catch (Throwable t) {
        thrown.complete(t);
        return Outputs.to("out", in);
      }
    }

    @Override
    public void stop(NodeHost<PostgresqlQuery.Config> h) {
      node.stop(h);
    }

    @Override
    public List<ConnectionNeed> connections(PostgresqlQuery.Config c, ServiceView services) {
      return node.connections(c, services);
    }
  }

  /** The server's signal goes on to the server, which has answered the message: the node adds nothing. */
  @Test
  void theServersSignalIsLetThroughBeforeTheStatementAndBeforeTheCommit() throws Exception {
    table();
    for (int at = 1; at <= 2; at++) {
      var signal = new WaitCancelled("the stop wait ended");
      assertThat(told(at, signal)).as("ask " + at).isSameAs(signal);
    }
    assertThat(changed()).isEqualTo("0");
  }

  /** A server that answers with IllegalStateException instead: the node says the outcome itself. */
  @Test
  void anOlderServersAnswerIsPutInWordsWithTheOutcome() throws Exception {
    table();
    assertThat(told(1, new IllegalStateException("given back")))
        .isInstanceOf(NodeError.class)
        .hasMessage(STOPPED + "the statement was not sent, and " + NOT_COMMITTED);
    assertThat(told(2, new IllegalStateException("given back")))
        .isInstanceOf(NodeError.class)
        .hasMessage(STOPPED + NOT_COMMITTED);
    assertThat(changed()).isEqualTo("0");
  }

  private Throwable told(int at, Throwable with) throws Exception {
    ask = at;
    answer = with;
    thrown = new CompletableFuture<>();
    try (var h =
        NodeHarness.of(Told.class)
            .service("db", PG.service())
            .config(Map.of("service", "db", "sql", "INSERT INTO changed VALUES (1)", "result", "nothing", "transaction", "several-statements"))
            .start()) {
      h.send("{}");
      return thrown.get(20, TimeUnit.SECONDS);
    }
  }

  private void table() {
    PG.sql("DROP TABLE IF EXISTS changed"); // one database for the whole class
    PG.sql("CREATE TABLE changed (n int)");
  }

  private String changed() {
    return PG.one("SELECT count(*) FROM changed");
  }
}
