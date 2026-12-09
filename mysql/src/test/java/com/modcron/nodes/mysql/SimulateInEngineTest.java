// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.mysql;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.LogLine;
import com.modcron.engine.NodeTester;
import com.modcron.engine.SimulationResult;
import com.modcron.testing.TestServices;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Simulating through the engine's own simulator, as {@code POST /simulate} runs one: its host
 * offers no connection leases, so the preview makes one connection outside the pool, closed at
 * once.
 */
class SimulateInEngineTest extends Both {
  @BeforeEach
  void table() {
    db.sql("CREATE TABLE kept (id int auto_increment PRIMARY KEY, n int)");
    db.sql("INSERT INTO kept (n) VALUES (1),(2),(3),(4),(5),(6),(7),(8),(9),(10)");
  }

  SimulationResult simulate(String configJson) {
    return NodeTester.of(MysqlQuery.class)
        .setUp(new TestServices().service("db", db.service()))
        .run(configJson, "{}");
  }

  @Test
  void aSelectRunsInTheSimulatorOnAConnectionOfItsOwnClosedAtOnce() throws Exception {
    SimulationResult r = simulate("{\"service\": \"db\", \"sql\": \"SELECT id, n FROM kept ORDER BY id\"}");
    assertThat(r.error()).isNull();
    assertThat(r.crashed()).isFalse();
    assertThat(r.outputs()).hasSize(1);
    assertThat(r.outputs().getFirst().message().payload().toString())
        .isEqualTo("[{\"id\":1,\"n\":1},{\"id\":2,\"n\":2},{\"id\":3,\"n\":3},{\"id\":4,\"n\":4},{\"id\":5,\"n\":5}]");
    assertThat(r.logLines().stream().map(LogLine::text))
        .anyMatch(l -> l.contains("Simulated: ran the SELECT read-only and rolled it back"));
    for (int i = 0; i < 40 && db.modcronConnections() > 0; i++) Thread.sleep(50);
    assertThat(db.modcronConnections()).as("no connection is left open, and no pool").isZero();
    assertThat(Pools.pools()).isZero();
  }

  @Test
  void anInsertIsShownInTheSimulatorAndNotRun() {
    SimulationResult r = simulate("{\"service\": \"db\", \"sql\": \"INSERT INTO kept (n) VALUES (99)\", \"result\": \"row-count\"}");
    assertThat(r.error()).isNull();
    assertThat(r.outputs().getFirst().message().payload().get("simulated").asText()).startsWith("Not run when simulating");
    assertThat(db.one("SELECT count(*) FROM kept WHERE n = 99")).isEqualTo("0");
  }

  @Test
  void aDatabaseThatCannotBeReachedIsSaidInWordsInTheSimulator() throws Exception {
    int unused;
    try (var s = new java.net.ServerSocket(0)) {
      unused = s.getLocalPort();
    }
    var service = new MysqlService("127.0.0.1", unused, db.database(), TestDb.USER, TestDb.PASSWORD, "disable", false, null, null);
    SimulationResult r =
        NodeTester.of(MysqlQuery.class)
            .setUp(new TestServices().service("db", service))
            .run("{\"service\": \"db\", \"sql\": \"SELECT 1 AS one\"}", "{}");
    assertThat(r.crashed()).isFalse();
    assertThat(r.error())
        .isEqualTo("Not run: Cannot reach the database of service db: it refused the connection (is it running, and on that port?).")
        .doesNotContain(TestDb.PASSWORD);
  }
}
