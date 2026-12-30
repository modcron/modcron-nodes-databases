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
 * A node cut off while it commits: it cannot know whether the database committed, and its words
 * must say so, or the write is sent a second time.
 */
class CommitCutTest extends Both {
  private static final String IN_DOUBT =
      "as it was being committed: it may have been committed, so check before sending it again";

  private static volatile Held held;

  /** The query node, kept where the test can call its stop(). */
  @NodeType(id = "test-committing-query", name = "Committing query")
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
  void aConnectionLostDuringTheCommitSaysItMayHaveBeenCommitted() throws Exception {
    cutDuringCommit(false);
  }

  @Test
  void aStopDuringTheCommitSaysItMayHaveBeenCommitted() throws Exception {
    cutDuringCommit(true);
  }

  private void cutDuringCommit(boolean stop) throws Exception {
    db.sql("CREATE TABLE changed (n int) ENGINE=InnoDB");
    try (var proxy = new CommitHoldingProxy(db.port());
        var h =
            NodeHarness.of(Held.class)
                .service("db", new MysqlService("127.0.0.1", proxy.port(), db.database(), TestDb.USER, TestDb.PASSWORD, "disable", false, null, null))
                .config(Map.of("service", "db", "sql", "INSERT INTO changed VALUES (1)", "result", "nothing", "transaction", "several-statements"))
                .beside(NodeHarness.of(MysqlQuery.class).config(Map.of("service", "db", "sql", "SELECT 1")))
                .start()) {
      h.send("{}");
      proxy.awaitCommit();
      long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
      while (changed().equals("0") && System.nanoTime() < end) Thread.sleep(20);
      assertThat(changed()).as("committed by the database").isEqualTo("1");

      if (stop) held.node.stop(held.host);
      else proxy.cut();

      assertThat(h.nextError().error().what()).contains(IN_DOUBT);
    }
  }

  private String changed() {
    return db.one("SELECT count(*) FROM changed");
  }
}
