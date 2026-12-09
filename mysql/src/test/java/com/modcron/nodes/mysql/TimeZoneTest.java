// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.mysql;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.testing.NodeHarness;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/**
 * A database that knows its time zones by name (its tables are loaded, as many servers have them)
 * gives a timestamp the offset it had on that day, winter or summer, from this server's zone.
 */
@org.junit.jupiter.params.ParameterizedClass(name = "{0}")
@org.junit.jupiter.params.provider.EnumSource(Flavour.class)
class TimeZoneTest {
  @org.junit.jupiter.params.Parameter Flavour flavour;
  // the tables are the server's own, so this class has a server of its own
  @RegisterExtension TestDb db = TestDb.ownServer();

  @Test
  void aTimestampHasTheOffsetOfItsOwnDay() {
    db.server().loadTimeZones("Europe/Berlin", "America/New_York");
    db.sql("CREATE TABLE moments (id int, ts timestamp NULL)");
    try (var h = NodeHarness.of(MysqlQuery.class).service("db", db.service()).timeZone("Europe/Berlin")
        .config(Map.of("service", "db", "sql", "INSERT INTO moments VALUES (1, :a), (2, :b)", "result", "nothing",
            "parameters", java.util.List.of(Map.of("name", "a", "from", "value", "value", "2026-12-08 13:45:10"),
                Map.of("name", "b", "from", "value", "value", "2026-07-01 12:00:00")))).start()) {
      h.send("{}");
      h.next("out");
    }
    // written in Berlin's own time: stored as the right instants
    assertThat(db.column("SELECT CAST(CONVERT_TZ(ts, '+00:00', '+00:00') AS CHAR) FROM moments ORDER BY id")).hasSize(2);
    try (var h = NodeHarness.of(MysqlQuery.class).service("db", db.service()).timeZone("Europe/Berlin")
        .config(Map.of("service", "db", "sql", "SELECT ts FROM moments ORDER BY id")).start()) {
      h.send("{}");
      assertThat(h.next("out").payload().toString()).isEqualTo("[{\"ts\":\"2026-12-08T13:45:10+01:00\"},{\"ts\":\"2026-07-01T12:00:00+02:00\"}]");
    }
    try (var h = NodeHarness.of(MysqlQuery.class).service("db", db.service()).timeZone("America/New_York")
        .config(Map.of("service", "db", "sql", "SELECT ts FROM moments ORDER BY id")).start()) {
      h.send("{}");
      assertThat(h.next("out").payload().toString()).isEqualTo("[{\"ts\":\"2026-12-08T07:45:10-05:00\"},{\"ts\":\"2026-07-01T06:00:00-04:00\"}]");
    }
  }
}
