// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.influxdb;

import com.modcron.kit.testing.FakeService;
import com.modcron.kit.testing.FakeService.Answer;
import com.modcron.kit.testing.FakeService.Seen;
import com.modcron.testing.NodeHarness;
import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Function;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * A stand-in for InfluxDB's HTTP API on the kit's {@link FakeService}: v2's write and query, v3's
 * write_lp and query_sql, signing in with a token as InfluxDB does and answering in InfluxDB's own
 * error shapes. A real InfluxDB is never called.
 */
final class FakeInflux implements AutoCloseable {
  /** A token of no account. */
  static final String TOKEN = "influx-test-token-NOT-REAL-0123456789abcdef";

  static final JsonMapper JSON = JsonMapper.builder().build();

  final FakeService fake;

  /** The write requests that were accepted, in order. */
  final List<Seen> writes = new CopyOnWriteArrayList<>();

  /** What a query answers; set by a test. */
  volatile Function<Seen, Answer> queryAnswer = s -> Answer.status(500, "no answer scripted");

  private FakeInflux() throws IOException {
    fake = FakeService.start();
    fake.on("POST", "/api/v2/write", s -> signedIn(s, "Token ", () -> write(s)));
    fake.on("POST", "/api/v3/write_lp", s -> signedIn(s, "Bearer ", () -> write(s)));
    fake.on("POST", "/api/v2/query", s -> signedIn(s, "Token ", () -> queryAnswer.apply(s)));
    fake.on("POST", "/api/v3/query_sql", s -> signedIn(s, "Bearer ", () -> queryAnswer.apply(s)));
  }

  static FakeInflux start() throws IOException {
    return new FakeInflux();
  }

  private Answer signedIn(Seen s, String scheme, java.util.function.Supplier<Answer> then) {
    if (!(scheme + TOKEN).equals(s.header("Authorization")))
      return Answer.status(401, "{\"code\":\"unauthorized\",\"message\":\"unauthorized access\"}")
          .header("Content-Type", "application/json");
    return then.get();
  }

  private Answer write(Seen s) {
    writes.add(s);
    return Answer.status(204, "");
  }

  /** v2's error shape. */
  static Answer v2Error(int status, String code, String message) {
    return Answer.status(status, JSON.createObjectNode().put("code", code).put("message", message).toString())
        .header("Content-Type", "application/json");
  }

  String base() {
    return fake.base();
  }

  InfluxdbService v2() {
    return new InfluxdbService(base(), "v2", TOKEN, "acme", "metrics", false);
  }

  InfluxdbService v3() {
    return new InfluxdbService(base(), "v3", TOKEN, "", "metrics", false);
  }

  /** The lines each accepted write held, one list per request. */
  List<List<String>> writtenLines() {
    return writes.stream().map(s -> List.of(s.text().split("\n"))).toList();
  }

  static JsonNode body(Seen s) {
    return JSON.readTree(s.body());
  }

  NodeHarness.Builder write(Map<String, ?> config, InfluxdbService service) {
    Map<String, Object> c = new HashMap<>(config);
    c.putIfAbsent("service", "influx");
    return NodeHarness.of(InfluxdbWrite.class).config(c).service("influx", service);
  }

  NodeHarness.Builder query(Map<String, ?> config, InfluxdbService service) {
    Map<String, Object> c = new HashMap<>(config);
    c.putIfAbsent("service", "influx");
    return NodeHarness.of(InfluxdbQuery.class).config(c).service("influx", service);
  }

  @Override
  public void close() {
    fake.close();
  }
}
