// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.influxdb;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.modcron.testing.NodeHarness;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

/**
 * The nodes against a real InfluxDB 2 server ({@code influxd}) that the test starts on loopback with
 * a folder of its own, when the binary's path is given as {@code -Dinfluxd=/path/to/influxd} (or in
 * the environment variable INFLUXD). There is no Maven-provided influxd, so without it the test is
 * skipped and the stand-in's tests (WriteTest, QueryTest) are what runs; with
 * MODCRON_TEST_REQUIRE_SERVERS=1 it fails instead, naming INFLUXD.
 */
class RealInfluxdTest {
  static final String TOKEN = "real-influxd-test-token-NOT-A-REAL-ONE-0123456789";

  static Process server;
  static Path dir;
  static String base;

  /**
   * With {@code MODCRON_TEST_REQUIRE_SERVERS=1} an influxd that is not given, or is not an executable
   * file, fails the test, naming the variable; else null (the test is skipped, saying so).
   */
  static String missing(boolean usable, String binary, String requireServers) {
    if (usable || !"1".equals(requireServers)) return null;
    return binary == null || binary.isBlank()
        ? "INFLUXD is not set (MODCRON_TEST_REQUIRE_SERVERS=1)"
        : "INFLUXD names no executable file: " + binary + " (MODCRON_TEST_REQUIRE_SERVERS=1)";
  }

  @BeforeAll
  static void start() throws Exception {
    String binary = System.getProperty("influxd", System.getenv("INFLUXD"));
    boolean usable = binary != null && !binary.isBlank() && Files.isExecutable(Path.of(binary));
    String missing = missing(usable, binary, System.getenv("MODCRON_TEST_REQUIRE_SERVERS"));
    if (missing != null) throw new AssertionError(missing); // a run that must have its servers does not skip quietly
    assumeTrue(usable, "no influxd given (-Dinfluxd=...): skipped");
    dir = Files.createTempDirectory("influxd-test");
    int port;
    try (var s = new java.net.ServerSocket(0)) {
      port = s.getLocalPort();
    }
    base = "http://127.0.0.1:" + port;
    server = new ProcessBuilder(binary, "--http-bind-address=127.0.0.1:" + port, "--bolt-path=" + dir.resolve("bolt.db"),
        "--engine-path=" + dir.resolve("engine"), "--sqlite-path=" + dir.resolve("sqlite.db"), "--reporting-disabled")
        .redirectErrorStream(true).redirectOutput(dir.resolve("influxd.log").toFile()).start();
    HttpClient http = HttpClient.newHttpClient();
    long end = System.nanoTime() + Duration.ofSeconds(60).toNanos();
    while (true) {
      try {
        if (http.send(HttpRequest.newBuilder(URI.create(base + "/health")).build(), HttpResponse.BodyHandlers.discarding()).statusCode() == 200) break;
      } catch (java.io.IOException notYet) {
        // not listening yet
      }
      if (System.nanoTime() > end) throw new IllegalStateException("influxd did not start: " + Files.readString(dir.resolve("influxd.log")));
      Thread.sleep(200);
    }
    var setup = HttpRequest.newBuilder(URI.create(base + "/api/v2/setup")).header("Content-Type", "application/json")
        .POST(HttpRequest.BodyPublishers.ofString("{\"username\":\"admin\",\"password\":\"test-password-123\",\"org\":\"acme\","
            + "\"bucket\":\"metrics\",\"token\":\"" + TOKEN + "\",\"retentionPeriodSeconds\":0}")).build();
    assertThat(http.send(setup, HttpResponse.BodyHandlers.ofString()).statusCode()).isEqualTo(201);
  }

  @AfterAll
  static void stop() throws Exception {
    if (server != null) {
      server.destroy();
      server.waitFor(20, java.util.concurrent.TimeUnit.SECONDS);
    }
  }

  static InfluxdbService service() {
    return new InfluxdbService(base, "v2", TOKEN, "acme", "metrics", false);
  }

  @Test
  void pointsWrittenByTheNodeAreReadBackByFluxWithTheirTypes() throws Exception {
    long now = System.currentTimeMillis();
    Map<String, Object> w = Map.of("measurement", "temperature", "pointsPath", "payload.p", "timeKey", "at",
        "tags", List.of(Map.of("name", "room")),
        "fields", List.of(Map.of("name", "celsius"), Map.of("name", "readings", "type", "integer"), Map.of("name", "note"), Map.of("name", "ok")),
        "resultPath", "payload.r", "batchSize", 2);
    try (NodeHarness h = NodeHarness.of(InfluxdbWrite.class).config(withService(w)).service("influx", service()).start()) {
      h.send("{\"p\":[{\"room\":\"kitchen hall,1\",\"celsius\":21.5,\"readings\":3,\"note\":\"say \\\"hi\\\" \\\\ ok\",\"ok\":true,\"at\":" + (now - 2000) + "},"
          + "{\"room\":\"kitchen hall,1\",\"celsius\":22,\"readings\":4,\"note\":\"line\\nbreak\",\"ok\":false,\"at\":\"" + java.time.Instant.ofEpochMilli(now - 1000) + "\"},"
          + "{\"room\":\"kitchen hall,1\",\"celsius\":23,\"readings\":5,\"note\":\"x\",\"ok\":true,\"at\":" + now + "}]}");
      assertThat(h.next("out").payload().path("r").toString()).isEqualTo("{\"points\":3,\"requests\":2}");
    }
    Map<String, Object> q = Map.of("query", "from(bucket: \"metrics\") |> range(start: -1h) |> filter(fn: (r) => r._measurement == \"temperature\" and r.room == room)"
        + " |> filter(fn: (r) => r._field == field) |> sort(columns: [\"_time\"])",
        "parameters", List.of(Map.of("name", "room", "from", "value", "value", "kitchen hall,1"), Map.of("name", "field", "path", "payload.field")));
    try (NodeHarness h = NodeHarness.of(InfluxdbQuery.class).config(withService(q)).service("influx", service()).start()) {
      h.send("{\"field\":\"celsius\"}");
      JsonNode rows = h.next("out").payload();
      assertThat(rows).hasSize(3);
      assertThat(rows.get(0).path("_value").asDouble()).isEqualTo(21.5);
      assertThat(rows.get(1).path("_value").asDouble()).isEqualTo(22.0);
      assertThat(rows.get(2).path("room").asString()).isEqualTo("kitchen hall,1");
      assertThat(rows.get(0).path("_time").asString()).isEqualTo(java.time.Instant.ofEpochMilli(now - 2000).toString().replaceAll("\\.000Z$", "Z").replaceAll("(\\.\\d*?)0+Z$", "$1Z"));
      h.send("{\"field\":\"readings\"}");
      assertThat(h.next("out").payload().get(1).path("_value").asLong()).isEqualTo(4L);
      h.send("{\"field\":\"note\"}");
      JsonNode notes = h.next("out").payload();
      assertThat(notes.get(0).path("_value").asString()).isEqualTo("say \"hi\" \\ ok");
      assertThat(notes.get(1).path("_value").asString()).isEqualTo("line\nbreak");
      h.send("{\"field\":\"ok\"}");
      assertThat(h.next("out").payload().get(1).path("_value").asBoolean()).isFalse();
      // a value in a parameter is a value, never Flux
      h.send("{\"field\":\"celsius\\\" or true or r._field == \\\"\"}");
      assertThat(h.next("out").payload()).isEmpty();
    }
  }

  @Test
  void aFieldWrittenAsAnotherTypeIsRefusedByInfluxDbInItsWordsWithWhatWasWritten() throws Exception {
    Map<String, Object> w = Map.of("measurement", "mixed", "fields", List.of(Map.of("name", "v", "type", "float")), "batchSize", 1, "pointsPath", "payload.p");
    Map<String, Object> w2 = Map.of("measurement", "mixed", "fields", List.of(Map.of("name", "v", "type", "integer")), "pointsPath", "payload.p");
    try (NodeHarness h = NodeHarness.of(InfluxdbWrite.class).config(withService(w)).service("influx", service()).start()) {
      h.send("{\"p\":[{\"v\":1.5}]}");
      h.next("out");
    }
    try (NodeHarness h = NodeHarness.of(InfluxdbWrite.class).config(withService(w2)).service("influx", service()).start()) {
      h.send("{\"p\":[{\"v\":1}]}");
      String what = h.nextError().error().what();
      assertThat(what).startsWith("InfluxDB answered 422: unprocessable entity: failure writing points to database: partial write: field type conflict");
      assertThat(what).contains("No point was written before it.");
    }
  }

  @Test
  void aWrongTokenAndABadFluxQueryAreSaidInInfluxDbsWords() throws Exception {
    InfluxdbService wrong = new InfluxdbService(base, "v2", "wrong-token-not-real", "acme", "metrics", false);
    try (NodeHarness h = NodeHarness.of(InfluxdbQuery.class).config(withService(Map.of("query", "from(bucket: \"metrics\") |> range(start: -1h)"))).service("influx", wrong).start()) {
      h.send("{}");
      String what = h.nextError().error().what();
      assertThat(what).startsWith("InfluxDB answered 401: unauthorized access");
      assertThat(what).doesNotContain("wrong-token-not-real");
    }
    try (NodeHarness h = NodeHarness.of(InfluxdbQuery.class).config(withService(Map.of("query", "from(bucket: \"metrics\") |> rang(start: -1h)"))).service("influx", service()).start()) {
      h.send("{}");
      assertThat(h.nextError().error().what()).startsWith("InfluxDB answered 400: invalid: ").contains("undefined identifier rang");
    }
  }

  @Test
  void aSimulatedFluxQueryThatImportsMonitorWritesNothingToMonitoring() throws Exception {
    String q = "import \"array\"\nimport \"influxdata/influxdb/monitor\"\narray.from(rows: [{_time: now(), _measurement: \"statuses\", _check_id: \"c1\", _check_name: \"n\","
        + " _type: \"custom\", _source_measurement: \"cpu\", _level: \"ok\", _message: \"hi\", _source_timestamp: 1}])"
        + " |> group(columns: [\"_measurement\", \"_check_id\", \"_check_name\", \"_type\", \"_source_measurement\"]) |> monitor.log()";
    String count = "from(bucket: \"_monitoring\") |> range(start: -1h) |> filter(fn: (r) => r._measurement == \"statuses\") |> count()";
    try (NodeHarness h = NodeHarness.of(InfluxdbQuery.class).config(withService(Map.of("query", q))).service("influx", service()).simulating(true).start()) {
      h.send("{\"keep\":1}");
      assertThat(h.next("out").payload().toString()).isEqualTo("{\"keep\":1}");
    }
    try (NodeHarness h = NodeHarness.of(InfluxdbQuery.class).config(withService(Map.of("query", count, "resultPath", "payload.c"))).service("influx", service()).start()) {
      h.send("{}");
      assertThat(h.next("out").payload().path("c").toString()).as("nothing was logged to _monitoring").isEqualTo("[]");
    }
  }

  @Test
  void aSimulatedFluxQueryThatBindsToToAnotherNameWritesNothing() throws Exception {
    Map<String, Object> w = Map.of("measurement", "alias", "fields", List.of(Map.of("name", "v")), "pointsPath", "payload.p");
    try (NodeHarness h = NodeHarness.of(InfluxdbWrite.class).config(withService(w)).service("influx", service()).start()) {
      h.send("{\"p\":[{\"v\":1.5}]}");
      h.next("out");
    }
    String q = "w = to\nfrom(bucket: \"metrics\") |> range(start: -1h) |> filter(fn: (r) => r._measurement == \"alias\") |> set(key: \"_measurement\", value: \"alias_probe\") |> w(bucket: \"metrics\")";
    try (NodeHarness h = NodeHarness.of(InfluxdbQuery.class).config(withService(Map.of("query", q))).service("influx", service()).simulating(true).start()) {
      h.send("{\"keep\":1}");
      assertThat(h.next("out").payload().toString()).isEqualTo("{\"keep\":1}");
    }
    String count = "from(bucket: \"metrics\") |> range(start: -1h) |> filter(fn: (r) => r._measurement == \"alias_probe\") |> count()";
    try (NodeHarness h = NodeHarness.of(InfluxdbQuery.class).config(withService(Map.of("query", count, "resultPath", "payload.c"))).service("influx", service()).start()) {
      h.send("{}");
      assertThat(h.next("out").payload().path("c").toString()).as("nothing was written").isEqualTo("[]");
    }
  }

  private static Map<String, Object> withService(Map<String, Object> c) {
    var m = new java.util.HashMap<>(c);
    m.put("service", "influx");
    return m;
  }
}
