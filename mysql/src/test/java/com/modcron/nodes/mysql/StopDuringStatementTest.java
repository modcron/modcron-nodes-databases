// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.mysql;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.ConnectionNeed;
import com.modcron.node.Message;
import com.modcron.node.NodeHost;
import com.modcron.node.NodeType;
import com.modcron.node.Outputs;
import com.modcron.node.ProcessNode;
import com.modcron.node.ServiceView;
import com.modcron.testing.NodeHarness;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/**
 * stop() called straight on the node while its statement runs, as an engine that does not wait for
 * the handler would: the engine of these tests calls it only after the handler has returned.
 *
 * <p>A second node uses the same service, so the pool stays open when the first one stops: closing
 * the last node's pool would end the statement by itself and hide whether stop() did.
 */
class StopDuringStatementTest extends Both {
  private static volatile Held held;

  /** The query node, kept where the test can call its stop(). */
  @NodeType(id = "test-held-query", name = "Held query")
  public static class Held implements ProcessNode<MysqlQuery.Config> {
    private final MysqlQuery node = new MysqlQuery();
    private volatile NodeHost<MysqlQuery.Config> host;

    @Override
    public void start(NodeHost<MysqlQuery.Config> h) throws Exception {
      node.start(h);
      host = h;
      held = this;
    }

    @Override
    public Outputs onMessage(Message in, NodeHost<MysqlQuery.Config> h) throws Exception {
      return node.onMessage(in, h);
    }

    @Override
    public void stop(NodeHost<MysqlQuery.Config> h) {
      node.stop(h);
    }

    @Override
    public List<ConnectionNeed> connections(MysqlQuery.Config c, ServiceView services) {
      return node.connections(c, services);
    }
  }

  @Test
  void stopDuringARunningStatementEndsItInWords() throws Exception {
    try (var h =
        NodeHarness.of(Held.class)
            .service("db", db.service())
            .config(Map.of("service", "db", "sql", "SELECT SLEEP(8) AS s"))
            .beside(NodeHarness.of(MysqlQuery.class).config(Map.of("service", "db", "sql", "SELECT 1")))
            .start()) {
      h.send("{}");
      long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
      while (running().equals("0") && System.nanoTime() < end) Thread.sleep(20);
      assertThat(running()).as("statements running on the database").isEqualTo("1");

      held.node.stop(held.host);

      assertThat(h.next("error").error().what()).contains("the statement was cancelled");
    }
  }

  // MariaDB's driver sends the time limit as a prefix, so the statement is matched by its end
  private String running() {
    return db.adminColumn("SELECT count(*) FROM information_schema.processlist WHERE db = '" + db.database() + "' AND info LIKE '%SLEEP(8) AS s'").getFirst();
  }
}
