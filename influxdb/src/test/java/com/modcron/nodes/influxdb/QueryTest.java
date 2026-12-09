// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.influxdb;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.kit.testing.FakeService.Answer;
import com.modcron.node.Message;
import com.modcron.testing.NodeHarness;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

/** InfluxDB Query against a stand-in for InfluxDB's HTTP API. */
class QueryTest {
  FakeInflux influx;

  @BeforeEach
  void up() throws Exception {
    influx = FakeInflux.start();
  }

  @AfterEach
  void down() {
    influx.close();
  }

  static final String FLUX = "from(bucket: \"metrics\") |> range(start: -1h) |> filter(fn: (r) => r.room == room)";

  static final String CSV =
      "#datatype,string,long,dateTime:RFC3339,double,string,string\r\n"
          + ",result,table,_time,_value,_field,room\r\n"
          + ",_result,0,2025-03-01T12:00:00Z,21.5,celsius,kitchen\r\n"
          + ",_result,0,2025-03-01T12:01:00Z,21.7,celsius,kitchen\r\n\r\n";

  static Answer csv(String body) {
    return Answer.status(200, body).header("Content-Type", "text/csv; charset=utf-8");
  }

  @Test
  void fluxIsSentToV2WithItsDialectAndTheRowsComeBackTyped() {
    influx.queryAnswer = s -> csv(CSV);
    try (NodeHarness h = influx.query(Map.of("query", FLUX), influx.v2()).start()) {
      h.send("{}");
      Message out = h.next("out");
      assertThat(out.payload().size()).isEqualTo(2);
      assertThat(out.payload().get(0).toString())
          .isEqualTo("{\"table\":0,\"_time\":\"2025-03-01T12:00:00Z\",\"_value\":21.5,\"_field\":\"celsius\",\"room\":\"kitchen\"}");
      var s = influx.fake.seen("POST", "/api/v2/query").getFirst();
      assertThat(s.q("org")).isEqualTo("acme");
      assertThat(s.header("Authorization")).isEqualTo("Token " + FakeInflux.TOKEN);
      JsonNode b = FakeInflux.body(s);
      assertThat(b.path("query").asString()).isEqualTo(FLUX);
      assertThat(b.path("type").asString()).isEqualTo("flux");
      assertThat(b.path("dialect").path("annotations").toString()).isEqualTo("[\"datatype\"]");
      assertThat(b.path("dialect").path("header").asBoolean()).isTrue();
      assertThat(b.has("extern")).isFalse();
    }
  }

  @Test
  void parametersReachFluxAsVariablesNamedBeforeTheQuery() {
    influx.queryAnswer = s -> csv(CSV);
    Map<String, Object> c = Map.of("query", FLUX, "parameters", List.of(
        Map.of("name", "room", "path", "payload.room"),
        Map.of("name", "n", "from", "value", "value", 5),
        Map.of("name", "ratio", "from", "value", "value", 0.5),
        Map.of("name", "on", "from", "value", "value", true)));
    try (NodeHarness h = influx.query(c, influx.v2()).start()) {
      h.send("{\"room\":\"kitchen\\\" |> drop()\"}");
      h.next("out");
      JsonNode extern = FakeInflux.body(influx.fake.seen("POST", "/api/v2/query").getFirst()).path("extern");
      assertThat(extern.path("type").asString()).isEqualTo("File");
      JsonNode room = extern.path("body").get(0).path("assignment");
      assertThat(room.path("id").path("name").asString()).isEqualTo("room");
      // the value stays a value: a quote in it cannot end the string
      assertThat(room.path("init").toString()).isEqualTo("{\"type\":\"StringLiteral\",\"value\":\"kitchen\\\" |> drop()\"}");
      assertThat(extern.path("body").get(1).path("assignment").path("init").toString()).isEqualTo("{\"type\":\"IntegerLiteral\",\"value\":\"5\"}");
      assertThat(extern.path("body").get(2).path("assignment").path("init").toString()).isEqualTo("{\"type\":\"FloatLiteral\",\"value\":0.5}");
      assertThat(extern.path("body").get(3).path("assignment").path("init").toString()).isEqualTo("{\"type\":\"BooleanLiteral\",\"value\":true}");
      assertThat(FakeInflux.body(influx.fake.seen("POST", "/api/v2/query").getFirst()).path("query").asString()).as("the query is untouched").isEqualTo(FLUX);
    }
  }

  @Test
  void sqlIsSentToV3WithItsDatabaseAndParams() {
    influx.queryAnswer = s -> Answer.json("[{\"time\":\"2025-03-01T12:00:00\",\"host\":\"a\",\"load\":0.5},{\"time\":\"2025-03-01T12:01:00\",\"host\":\"a\",\"load\":0.7}]");
    Map<String, Object> c = Map.of("query", "SELECT * FROM cpu WHERE host = $host", "resultPath", "payload.rows",
        "parameters", List.of(Map.of("name", "$host", "path", "payload.host")));
    try (NodeHarness h = influx.query(c, influx.v3()).start()) {
      h.send("{\"host\":\"a\"}");
      Message out = h.next("out");
      assertThat(out.payload().path("rows").size()).isEqualTo(2);
      assertThat(out.payload().path("rows").get(1).path("load").asDouble()).isEqualTo(0.7);
      assertThat(out.payload().path("host").asString()).as("the rest of the payload is kept").isEqualTo("a");
      var s = influx.fake.seen("POST", "/api/v3/query_sql").getFirst();
      assertThat(s.header("Authorization")).isEqualTo("Bearer " + FakeInflux.TOKEN);
      assertThat(FakeInflux.body(s).toString())
          .isEqualTo("{\"db\":\"metrics\",\"q\":\"SELECT * FROM cpu WHERE host = $host\",\"format\":\"json\",\"params\":{\"host\":\"a\"}}");
    }
  }

  @Test
  void aNodeCanNameAnotherDatabaseForV3() {
    influx.queryAnswer = s -> Answer.json("[]");
    try (NodeHarness h = influx.query(Map.of("query", "SELECT 1", "bucket", "other"), influx.v3()).start()) {
      h.send("{}");
      h.next("out");
      assertThat(FakeInflux.body(influx.fake.seen("POST", "/api/v3/query_sql").getFirst()).path("db").asString()).isEqualTo("other");
    }
  }

  @Test
  void firstRowRowCountAndNothing() {
    influx.queryAnswer = s -> csv(CSV);
    try (NodeHarness h = influx.query(Map.of("query", FLUX, "result", "first-row", "resultPath", "payload.first"), influx.v2()).start()) {
      h.send("{}");
      assertThat(h.next("out").payload().path("first").path("_value").asDouble()).isEqualTo(21.5);
    }
    try (NodeHarness h = influx.query(Map.of("query", FLUX, "result", "row-count", "resultPath", "payload.n"), influx.v2()).start()) {
      h.send("{}");
      assertThat(h.next("out").payload().path("n").asInt()).isEqualTo(2);
    }
    try (NodeHarness h = influx.query(Map.of("query", FLUX, "result", "nothing"), influx.v2()).start()) {
      h.send("{\"keep\":1}");
      assertThat(h.next("out").payload().toString()).isEqualTo("{\"keep\":1}");
    }
    influx.queryAnswer = s -> csv("");
    try (NodeHarness h = influx.query(Map.of("query", FLUX, "result", "first-row", "resultPath", "payload.first"), influx.v2()).start()) {
      h.send("{}");
      assertThat(h.next("out").payload().path("first").isNull()).isTrue();
    }
  }

  @Test
  void aQueryTheServerRefusesIsSaidInItsWords() {
    influx.queryAnswer = s -> FakeInflux.v2Error(400, "invalid", "error @1:1-1:9: undefined identifier room");
    try (NodeHarness h = influx.query(Map.of("query", FLUX), influx.v2()).start()) {
      h.send("{}");
      assertThat(h.nextError().error().what()).startsWith("InfluxDB answered 400: invalid: error @1:1-1:9: undefined identifier room");
    }
    influx.queryAnswer = s -> Answer.status(400, "{\"error\":\"invalid SQL: table 'nope' not found\"}").header("Content-Type", "application/json");
    try (NodeHarness h = influx.query(Map.of("query", "SELECT * FROM nope"), influx.v3()).start()) {
      h.send("{}");
      assertThat(h.nextError().error().what()).startsWith("InfluxDB answered 400: invalid SQL: table 'nope' not found");
    }
  }

  @Test
  void aFluxErrorInsideATwoHundredIsTheFailureInWords() {
    influx.queryAnswer = s -> csv("#datatype,string,string\r\n,error,reference\r\n,runtime error @3:1-3:20: filter: bad,\r\n");
    try (NodeHarness h = influx.query(Map.of("query", FLUX), influx.v2()).start()) {
      h.send("{}");
      assertThat(h.nextError().error().what()).isEqualTo("InfluxDB could not run the query: runtime error @3:1-3:20: filter: bad");
    }
  }

  @Test
  void moreRowsThanTheMostIsRefusedNotCut() {
    influx.queryAnswer = s -> csv(CSV);
    try (NodeHarness h = influx.query(Map.of("query", FLUX, "mostRows", 1), influx.v2()).start()) {
      h.send("{}");
      assertThat(h.nextError().error().what()).startsWith("The query gives more than Most rows (1). Nothing was cut");
    }
    influx.queryAnswer = s -> Answer.json("[{\"a\":1},{\"a\":2}]");
    try (NodeHarness h = influx.query(Map.of("query", "SELECT a", "mostRows", 1), influx.v3()).start()) {
      h.send("{}");
      assertThat(h.nextError().error().what()).startsWith("The query gives more than Most rows (1). Nothing was cut");
    }
  }

  @Test
  void anAnswerPastFourMebibytesIsRefusedInWordsNeverHeldWhole() {
    influx.queryAnswer = s -> Answer.generated("[{\"t\":\"", 5L << 20, "\"}]");
    try (NodeHarness h = influx.query(Map.of("query", "SELECT t"), influx.v3()).start()) {
      h.send("{}");
      assertThat(h.nextError().error().what()).startsWith("InfluxDB's answer is more than 4 MiB, the most a result may be. Nothing was cut");
    }
  }

  @Test
  void aParameterThatIsMissingOrNotAValueRefusesTheMessage() {
    Map<String, Object> c = Map.of("query", "SELECT 1", "parameters", List.of(Map.of("name", "host", "path", "payload.host")));
    try (NodeHarness h = influx.query(c, influx.v3()).start()) {
      h.send("{}");
      assertThat(h.nextError().error().what()).isEqualTo("The parameter host has no value: there is nothing at payload.host in the message.");
      h.send("{\"host\":[1]}");
      assertThat(h.nextError().error().what()).isEqualTo("The parameter host is not a text, a number or true/false.");
      h.send("{\"host\":null}");
      assertThat(h.nextError().error().what()).isEqualTo("The parameter host is not a text, a number or true/false.");
    }
    assertThat(influx.fake.seen()).isEmpty();
  }

  @Test
  void aQueryThatMayHaveBeenReceivedIsNeverSentAgain() {
    influx.queryAnswer = s -> Answer.dropped();
    try (NodeHarness h = influx.query(Map.of("query", "SELECT 1"), influx.v3()).start()) {
      h.send("{}");
      assertThat(h.nextError().error().what()).contains("may or may not have been carried out");
      assertThat(influx.fake.seen("POST", "/api/v3/query_sql")).hasSize(1);
    }
  }

  @Test
  void simulatedRunsAReadAndShowsFiveRows() {
    StringBuilder csv = new StringBuilder("#datatype,string,long,double\n,result,table,_value\n");
    for (int i = 0; i < 9; i++) csv.append(",_result,0,").append(i).append('\n');
    influx.queryAnswer = s -> csv(csv.toString());
    try (NodeHarness h = influx.query(Map.of("query", FLUX), influx.v2()).simulating(true).start()) {
      h.send("{}");
      assertThat(h.next("out").payload().size()).isEqualTo(5);
      assertThat(influx.fake.seen("POST", "/api/v2/query")).hasSize(1);
    }
  }

  @Test
  void simulatedNeverRunsAFluxQueryThatCouldWriteOrCallOut() {
    influx.queryAnswer = s -> csv(CSV);
    for (String q : List.of(
        "from(bucket: \"a\") |> range(start: -1h) |> to(bucket: \"b\")",
        "import \"influxdata/influxdb/monitor\"\nfrom(bucket: \"a\") |> range(start: -1h) |> monitor.notify()".replace("monitor.notify()", "to(bucket: \"x\")"),
        "import \"http\"\nhttp.post(url: \"http://elsewhere\")",
        "import \"experimental/mqtt\"\nmqtt.to(broker: \"x\")",
        "import \"sql\"\nsql.to(driverName: \"x\")",
        "import \"influxdata/influxdb/monitor\"\nimport \"array\"\narray.from(rows: [{a: 1}]) |> monitor.log()",
        "import (\n \"array\"\n \"influxdata/influxdb/monitor\"\n)\narray.from(rows: [{a: 1}])",
        "import m \"influxdata/influxdb/monitor\"\nm.log()",
        "w = to\nfrom(bucket: \"a\") |> range(start: -1h) |> w(bucket: \"b\")",
        "buckets(host: \"http://elsewhere\")",
        "buckets(token: \"x\")",
        "from(host: \"http://elsewhere\", bucket: \"a\") |> range(start: -1h)")) {
      try (NodeHarness h = influx.query(Map.of("query", q), influx.v2()).simulating(true).start()) {
        h.send("{\"keep\":1}");
        assertThat(h.next("out").payload().toString()).isEqualTo("{\"keep\":1}");
      }
    }
    assertThat(influx.fake.seen()).isEmpty();
  }

  @Test
  void simulatedRunsOnlyASelectOnV3() {
    influx.queryAnswer = s -> Answer.json("[{\"a\":1}]");
    try (NodeHarness h = influx.query(Map.of("query", "-- c\nSELECT a FROM t"), influx.v3()).simulating(true).start()) {
      h.send("{}");
      assertThat(h.next("out").payload().size()).isEqualTo(1);
    }
    try (NodeHarness h = influx.query(Map.of("query", "DELETE FROM t"), influx.v3()).simulating(true).start()) {
      h.send("{\"keep\":1}");
      assertThat(h.next("out").payload().toString()).isEqualTo("{\"keep\":1}");
    }
    assertThat(influx.fake.seen("POST", "/api/v3/query_sql")).hasSize(1);
  }

  @Test
  void simulatedRunsAFluxQueryWhoseImportsAreAllReadOnly() {
    influx.queryAnswer = s -> csv(CSV);
    try (NodeHarness h = influx.query(Map.of("query", "import \"array\"\nimport \"math\"\narray.from(rows: [{a: 1}])"), influx.v2()).simulating(true).start()) {
      h.send("{}");
      assertThat(h.next("out").payload().size()).isEqualTo(2);
    }
    assertThat(influx.fake.seen("POST", "/api/v2/query")).hasSize(1);
  }

  @Test
  void aRealRunOfAFluxQueryThatWritesIsNotHeldBack() {
    influx.queryAnswer = s -> csv("");
    try (NodeHarness h = influx.query(Map.of("query", "from(bucket: \"a\") |> range(start: -1h) |> to(bucket: \"b\")", "result", "nothing"), influx.v2()).start()) {
      h.send("{}");
      h.next("out");
      assertThat(influx.fake.seen("POST", "/api/v2/query")).hasSize(1);
    }
  }

  @Test
  void aTokenThatIsWrongIsSaidWithoutTheToken() {
    InfluxdbService wrong = new InfluxdbService(influx.base(), "v3", "wrong-secret-token-123456", "", "metrics", false);
    try (NodeHarness h = influx.query(Map.of("query", "SELECT 1"), wrong).start()) {
      h.send("{}");
      String what = h.nextError().error().what();
      assertThat(what).startsWith("InfluxDB answered 401: unauthorized access");
      assertThat(what).doesNotContain("wrong-secret-token-123456");
      assertThat(String.join("\n", h.log())).doesNotContain("wrong-secret-token-123456");
    }
  }
}
