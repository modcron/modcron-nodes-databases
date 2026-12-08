// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.postgresql;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.LogLine;
import com.modcron.engine.NodeTester;
import com.modcron.engine.SimulationResult;
import com.modcron.testing.TestServices;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/**
 * A test run through the engine's own simulator, as {@code POST /simulate} runs one: its host
 * offers no connection leases, so the preview makes one connection outside the pool, closed at
 * once.
 */
class SimulateInEngineTest {
  @RegisterExtension static final TestPostgres PG = new TestPostgres();

  @BeforeAll
  static void table() {
    PG.sql("CREATE TABLE kept (id serial PRIMARY KEY, n int)");
    PG.sql("INSERT INTO kept (n) SELECT g FROM generate_series(1, 20) g");
  }

  static SimulationResult simulate(String configJson) {
    return NodeTester.of(PostgresqlQuery.class)
        .setUp(new TestServices().service("db", PG.service()))
        .run(configJson, "{}");
  }

  @Test
  void aSelectRunsInTheSimulatorOnAConnectionOfItsOwnClosedAtOnce() throws Exception {
    SimulationResult r =
        simulate("{\"service\": \"db\", \"sql\": \"SELECT id, id::int AS i, n FROM kept ORDER BY id\"}");
    assertThat(r.error()).isNull();
    assertThat(r.crashed()).isFalse();
    assertThat(r.outputs()).hasSize(1);
    assertThat(r.outputs().getFirst().message().payload().toString())
        .isEqualTo(
            "[{\"id\":1,\"i\":1,\"n\":1},{\"id\":2,\"i\":2,\"n\":2},{\"id\":3,\"i\":3,\"n\":3},"
                + "{\"id\":4,\"i\":4,\"n\":4},{\"id\":5,\"i\":5,\"n\":5}]");
    assertThat(r.logLines().stream().map(LogLine::text))
        .anyMatch(l -> l.contains("Simulated: ran the SELECT read-only and rolled it back"));
    for (int i = 0; i < 40 && PG.modcronConnections() > 0; i++) Thread.sleep(50);
    assertThat(PG.modcronConnections()).as("no connection is left open, and no pool").isZero();
    assertThat(Pools.pools()).isZero();
  }

  @Test
  void anInsertIsShownInTheSimulatorAndNotRun() {
    SimulationResult r = simulate("{\"service\": \"db\", \"sql\": \"INSERT INTO kept (n) VALUES (99)\", \"result\": \"row-count\"}");
    assertThat(r.error()).isNull();
    assertThat(r.outputs().getFirst().message().payload().get("simulated").asText()).startsWith("Not run in a test run");
    assertThat(PG.one("SELECT count(*) FROM kept WHERE n = 99")).isEqualTo("0");
  }

  @Test
  void aDatabaseThatCannotBeReachedIsSaidInWordsInTheSimulator() throws Exception {
    int unused;
    try (var s = new java.net.ServerSocket(0)) {
      unused = s.getLocalPort();
    }
    var service = new PostgresqlService("127.0.0.1", unused, PG.database(), TestPostgres.USER, TestPostgres.PASSWORD, "disable", false, null, null);
    SimulationResult r =
        NodeTester.of(PostgresqlQuery.class)
            .setUp(new TestServices().service("db", service))
            .run("{\"service\": \"db\", \"sql\": \"SELECT 1 AS one\"}", "{}");
    assertThat(r.crashed()).isFalse();
    assertThat(r.error())
        .isEqualTo("Not run: Cannot reach the database of service db: it refused the connection (is it running, and on that port?).")
        .doesNotContain(TestPostgres.PASSWORD);
  }
}
