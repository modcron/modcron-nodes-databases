// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.postgresql;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.testing.NodeHarness;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/**
 * A node cut off while it commits: it cannot know whether the database committed, and its words
 * must say so, or the write is sent a second time.
 */
class CommitCutTest {
  @RegisterExtension static final TestPostgres PG = new TestPostgres();

  @Test
  void aConnectionLostDuringTheCommitSaysItMayHaveBeenCommitted() throws Exception {
    PG.sql("CREATE TABLE changed (n int)");
    try (var proxy = new CommitHoldingProxy(PG.port());
        var h =
            NodeHarness.of(PostgresqlQuery.class)
                .service("db", new PostgresqlService("127.0.0.1", proxy.port(), PG.database(), TestPostgres.USER, TestPostgres.PASSWORD, "disable", false, null, null))
                .config(Map.of("service", "db", "sql", "INSERT INTO changed VALUES (1)", "result", "nothing", "transaction", "several-statements"))
                .start()) {
      h.send("{}");
      proxy.awaitCommit();
      long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
      while (changed().equals("0") && System.nanoTime() < end) Thread.sleep(20);
      assertThat(changed()).as("committed by the database").isEqualTo("1");

      proxy.cut();

      assertThat(h.nextError().error().what())
          .contains("as it was being committed: it may have been committed, so check before sending it again");
    }
  }

  private String changed() {
    return PG.one("SELECT count(*) FROM changed");
  }
}
