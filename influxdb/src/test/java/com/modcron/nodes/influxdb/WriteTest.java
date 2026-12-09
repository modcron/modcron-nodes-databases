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

/** InfluxDB Write against a stand-in for InfluxDB's HTTP API. */
class WriteTest {
  FakeInflux influx;

  @BeforeEach
  void up() throws Exception {
    influx = FakeInflux.start();
  }

  @AfterEach
  void down() {
    influx.close();
  }

  static final Map<String, Object> ROOM =
      Map.of(
          "measurement", "temperature",
          "tags", List.of(Map.of("name", "room")),
          "fields", List.of(Map.of("name", "celsius"), Map.of("name", "humidity", "from", "air.humidity", "type", "integer")),
          "timeKey", "at");

  static final String POINT = "{\"room\":\"kitchen\",\"celsius\":21.5,\"air\":{\"humidity\":40},\"at\":1700000000000}";

  @Test
  void aPointIsWrittenToV2WithItsOrganisationBucketAndPrecision() {
    try (NodeHarness h = influx.write(ROOM, influx.v2()).start()) {
      h.send(POINT);
      Message out = h.next("out");
      assertThat(out.payload().path("room").asString()).as("the message goes on as it came").isEqualTo("kitchen");
      assertThat(influx.writes).hasSize(1);
      var w = influx.writes.getFirst();
      assertThat(w.path()).isEqualTo("/api/v2/write");
      assertThat(w.q("org")).isEqualTo("acme");
      assertThat(w.q("bucket")).isEqualTo("metrics");
      assertThat(w.q("precision")).isEqualTo("ms");
      assertThat(w.header("Authorization")).isEqualTo("Token " + FakeInflux.TOKEN);
      assertThat(w.header("Content-Type")).startsWith("text/plain");
      assertThat(influx.writtenLines()).containsExactly(List.of("temperature,room=kitchen celsius=21.5,humidity=40i 1700000000000"));
    }
  }

  @Test
  void aListOfPointsIsOneRequestAndTheResultSaysSo() {
    Map<String, Object> c = new java.util.HashMap<>(ROOM);
    c.put("pointsPath", "payload.points");
    c.put("resultPath", "payload.written");
    try (NodeHarness h = influx.write(c, influx.v2()).start()) {
      h.send("{\"points\":[" + POINT + "," + POINT.replace("kitchen", "hall") + "]}");
      Message out = h.next("out");
      assertThat(out.payload().path("written").toString()).isEqualTo("{\"points\":2,\"requests\":1}");
      assertThat(influx.writtenLines().getFirst()).hasSize(2);
      assertThat(influx.writtenLines().getFirst().get(1)).startsWith("temperature,room=hall ");
    }
  }

  @Test
  void v3IsWrittenToWriteLpWithADatabaseBearerTokenAndNoPartialWrites() {
    try (NodeHarness h = influx.write(ROOM, influx.v3()).start()) {
      h.send(POINT);
      h.next("out");
      var w = influx.writes.getFirst();
      assertThat(w.path()).isEqualTo("/api/v3/write_lp");
      assertThat(w.q("db")).isEqualTo("metrics");
      assertThat(w.q("precision")).isEqualTo("millisecond");
      assertThat(w.q("accept_partial")).isEqualTo("false");
      assertThat(w.q("org")).isNull();
      assertThat(w.header("Authorization")).isEqualTo("Bearer " + FakeInflux.TOKEN);
    }
  }

  @Test
  void aNodeCanNameAnotherBucketAndAPrecision() {
    Map<String, Object> c = new java.util.HashMap<>(ROOM);
    c.put("bucket", "other");
    c.put("precision", "ns");
    try (NodeHarness h = influx.write(c, influx.v2()).start()) {
      h.send(POINT);
      h.next("out");
      assertThat(influx.writes.getFirst().q("bucket")).isEqualTo("other");
      assertThat(influx.writes.getFirst().q("precision")).isEqualTo("ns");
    }
  }

  @Test
  void withNoFieldRowsEveryOtherKeyIsAFieldAndWithNoTimeKeyInfluxDbGivesTheTime() {
    Map<String, Object> c = Map.of("measurement", "m", "tags", List.of(Map.of("name", "host")), "measurementKey", "kind");
    try (NodeHarness h = influx.write(c, influx.v2()).start()) {
      h.send("{\"host\":\"a\",\"kind\":\"cpu\",\"load\":0.5,\"up\":true,\"label\":\"x\",\"gone\":null}");
      h.next("out");
      assertThat(influx.writtenLines()).containsExactly(List.of("cpu,host=a load=0.5,up=t,label=\"x\""));
    }
  }

  @Test
  void aTagOrFieldThatIsMissingIsLeftOutOfThatPoint() {
    try (NodeHarness h = influx.write(ROOM, influx.v2()).start()) {
      h.send("[{\"celsius\":1.5},{\"room\":\"\",\"celsius\":2.5,\"at\":\"2025-03-01T12:00:00Z\"}]".replace("[", "{\"x\":[").replace("]", "]}"));
      // the points are at payload, which is an object here: it is one point with a list in it
      h.nextError();
    }
    try (NodeHarness h = influx.write(Map.of("measurement", "temperature", "tags", List.of(Map.of("name", "room")),
        "fields", List.of(Map.of("name", "celsius")), "timeKey", "at", "pointsPath", "payload.p"), influx.v2()).start()) {
      h.send("{\"p\":[{\"celsius\":1.5},{\"room\":\"\",\"celsius\":2.5,\"at\":\"2025-03-01T12:00:00Z\"}]}");
      h.next("out");
      assertThat(influx.writtenLines().getLast()).containsExactly("temperature celsius=1.5", "temperature celsius=2.5 1740830400000");
    }
  }

  @Test
  void batchesAreCutByLineCountAndEachIsOneRequest() {
    Map<String, Object> c = new java.util.HashMap<>(ROOM);
    c.put("batchSize", 2);
    c.put("pointsPath", "payload.p");
    c.put("resultPath", "payload.r");
    StringBuilder sb = new StringBuilder("{\"p\":[");
    for (int i = 0; i < 5; i++) sb.append(i > 0 ? "," : "").append("{\"room\":\"r").append(i).append("\",\"celsius\":").append(i).append("}");
    try (NodeHarness h = influx.write(c, influx.v2()).start()) {
      h.send(sb.append("]}").toString());
      Message out = h.next("out");
      assertThat(influx.writtenLines().stream().map(List::size)).containsExactly(2, 2, 1);
      assertThat(influx.writtenLines().getLast()).containsExactly("temperature,room=r4 celsius=4.0");
      assertThat(out.payload().path("r").toString()).isEqualTo("{\"points\":5,\"requests\":3}");
    }
  }

  @Test
  void aRequestIsAtMostOneMebibyteUnlessOneLineAloneIsMore() {
    Map<String, Object> c = Map.of("measurement", "m", "pointsPath", "payload.p", "fields", List.of(Map.of("name", "t", "type", "string")));
    String big = "x".repeat(400_000);
    try (NodeHarness h = influx.write(c, influx.v2()).start()) {
      h.send("{\"p\":[{\"t\":\"" + big + "\"},{\"t\":\"" + big + "\"},{\"t\":\"" + big + "\"}]}");
      h.next("out");
      assertThat(influx.writtenLines().stream().map(List::size)).containsExactly(2, 1);
    }
  }

  @Test
  void linesOfMoreThanEightMebibytesAreRefusedInWordsNotCut() {
    Map<String, Object> c = Map.of("measurement", "m", "pointsPath", "payload.p", "fields", List.of(Map.of("name", "t", "type", "string")));
    String big = "x".repeat(3 << 20);
    try (NodeHarness h = influx.write(c, influx.v2()).start()) {
      h.send("{\"p\":[{\"t\":\"" + big + "\"},{\"t\":\"" + big + "\"},{\"t\":\"" + big + "\"}]}");
      assertThat(h.nextError().error().what())
          .isEqualTo("The lines come to more than 8 MiB, the most one message may write. Nothing was written: write the points in several messages.");
      assertThat(influx.fake.seen()).isEmpty();
    }
  }

  @Test
  void aPointThatCannotBeWrittenRefusesTheWholeMessageWithNothingSent() {
    Map<String, Object> c = new java.util.HashMap<>(ROOM);
    c.put("pointsPath", "payload.p");
    try (NodeHarness h = influx.write(c, influx.v2()).start()) {
      h.send("{\"p\":[" + POINT + ",{\"room\":\"a\",\"celsius\":1,\"air\":{\"humidity\":\"warm\"}}," + POINT + "]}");
      assertThat(h.nextError().error().what())
          .isEqualTo("Point 2: The field humidity is the text 'warm', not a whole number. Nothing was written.");
      assertThat(influx.fake.seen()).isEmpty();
    }
  }

  @Test
  void aPointWithNoFieldIsRefused() {
    try (NodeHarness h = influx.write(ROOM, influx.v2()).start()) {
      h.send("{\"room\":\"a\"}");
      assertThat(h.nextError().error().what()).isEqualTo("Point 1: it has no field to write (every field is missing or null) Nothing was written.");
    }
  }

  @Test
  void nothingAtThePathAndNonPointsAreSaidInWords() {
    try (NodeHarness h = influx.write(Map.of("measurement", "m", "pointsPath", "payload.p"), influx.v2()).start()) {
      h.send("{}");
      assertThat(h.nextError().error().what()).isEqualTo("There is nothing at payload.p to write.");
      h.send("{\"p\":5}");
      assertThat(h.nextError().error().what()).isEqualTo("payload.p holds neither a point (an object) nor a list of points.");
      h.send("{\"p\":[{\"a\":1},3]}");
      assertThat(h.nextError().error().what()).isEqualTo("Point 2 at payload.p is not an object. Nothing was written.");
      h.send("{\"p\":[]}");
      h.next("out");
      assertThat(influx.fake.seen()).as("an empty list writes nothing").isEmpty();
    }
  }

  @Test
  void moreThanMostPointsIsRefusedBeforeAnythingIsBuilt() {
    Map<String, Object> c = Map.of("measurement", "m", "pointsPath", "payload.p", "mostPoints", 2);
    try (NodeHarness h = influx.write(c, influx.v2()).start()) {
      h.send("{\"p\":[{\"a\":1},{\"a\":2},{\"a\":3}]}");
      assertThat(h.nextError().error().what())
          .isEqualTo("There are 3 points at payload.p, more than Most points (2). Nothing was written: write them in several messages, or raise Most points.");
    }
  }

  @Test
  void aFailingBatchSaysWhatWasWrittenBeforeItAndIsNotSentAgain() {
    influx.fake.override("POST", "/api/v2/write", s -> {
      if (influx.writes.size() == 1) return FakeInflux.v2Error(400, "invalid", "unable to parse 'm a=': invalid field format");
      influx.writes.add(s);
      return Answer.status(204, "");
    });
    Map<String, Object> c = Map.of("measurement", "m", "pointsPath", "payload.p", "batchSize", 2);
    try (NodeHarness h = influx.write(c, influx.v2()).start()) {
      h.send("{\"p\":[{\"a\":1},{\"a\":2},{\"a\":3},{\"a\":4},{\"a\":5}]}");
      assertThat(h.nextError().error().what())
          .isEqualTo("InfluxDB answered 400: invalid: unable to parse 'm a=': invalid field format. This was request 2 of 3, points 3 to 4 of 5."
              + " Points 1 to 2 were written before it. Points 3 to 4 were not written. Point 5 was not sent.");
      assertThat(influx.fake.seen("POST", "/api/v2/write")).as("two requests: nothing is sent after a refusal").hasSize(2);
    }
  }

  @Test
  void aTokenInvalidIsSaidWithoutTheToken() {
    InfluxdbService wrong = new InfluxdbService(influx.base(), "v2", "wrong-secret-token-123456", "acme", "metrics", false);
    try (NodeHarness h = influx.write(ROOM, wrong).start()) {
      h.send(POINT);
      String what = h.nextError().error().what();
      assertThat(what).startsWith("InfluxDB answered 401: unauthorized access.");
      assertThat(what).doesNotContain("wrong-secret-token-123456");
      assertThat(String.join("\n", h.log())).doesNotContain("wrong-secret-token-123456");
    }
  }

  @Test
  void aRequestThatMayHaveBeenReceivedIsNeverSentAgain() {
    influx.fake.override("POST", "/api/v2/write", s -> Answer.dropped());
    try (NodeHarness h = influx.write(ROOM, influx.v2()).start()) {
      h.send(POINT);
      String what = h.nextError().error().what();
      assertThat(what).contains("may or may not have been carried out");
      assertThat(what).contains("Point 1 may or may not have been written.");
      assertThat(influx.fake.seen("POST", "/api/v2/write")).hasSize(1);
    }
  }

  @Test
  void aServerThatNeverAnswersIsGivenUpOnInWordsAtTheTimeLimit() {
    influx.fake.override("POST", "/api/v2/write", s -> Answer.silent());
    Map<String, Object> c = new java.util.HashMap<>(ROOM);
    c.put("timeLimitSeconds", 1);
    try (NodeHarness h = influx.write(c, influx.v2()).start()) {
      h.send(POINT);
      String what = h.nextError().error().what();
      assertThat(what).contains("may or may not have been carried out");
      assertThat(influx.fake.seen("POST", "/api/v2/write")).hasSize(1);
    }
  }

  @Test
  void aThrottledWriteIsWaitedOutAndTriedAgain() {
    java.util.concurrent.atomic.AtomicInteger n = new java.util.concurrent.atomic.AtomicInteger();
    influx.fake.override("POST", "/api/v2/write", s -> {
      if (n.getAndIncrement() == 0) return FakeInflux.v2Error(429, "too many requests", "slow down").header("Retry-After", "1");
      influx.writes.add(s);
      return Answer.status(204, "");
    });
    try (NodeHarness h = influx.write(ROOM, influx.v2()).start()) {
      h.send(POINT);
      h.next("out");
      assertThat(influx.writes).hasSize(1);
    }
  }

  @Test
  void simulatedSendsNothingAndShowsTheFirstLines() {
    Map<String, Object> c = new java.util.HashMap<>(ROOM);
    c.put("resultPath", "payload.r");
    c.put("pointsPath", "payload.p");
    StringBuilder sb = new StringBuilder("{\"p\":[");
    for (int i = 0; i < 8; i++) sb.append(i > 0 ? "," : "").append("{\"room\":\"r").append(i).append("\",\"celsius\":").append(i).append("}");
    try (NodeHarness h = influx.write(c, influx.v2()).simulating(true).start()) {
      h.send(sb.append("]}").toString());
      Message out = h.next("out");
      var r = out.payload().path("r");
      assertThat(r.path("simulated").asBoolean()).isTrue();
      assertThat(r.path("points").asInt()).isEqualTo(8);
      assertThat(r.path("lines")).hasSize(5);
      assertThat(r.path("lines").get(0).asString()).isEqualTo("temperature,room=r0 celsius=0.0");
      assertThat(influx.fake.seen()).isEmpty();
    }
  }

  @Test
  void aServiceWithoutAnOrganisationIsSaidForV2Only() {
    InfluxdbService noOrg = new InfluxdbService(influx.base(), "v2", FakeInflux.TOKEN, "", "metrics", false);
    try (NodeHarness h = influx.write(ROOM, noOrg).start()) {
      h.send(POINT);
      assertThat(h.nextError().error().what()).isEqualTo("The InfluxDB service has no Organisation, which every v2 call needs.");
    }
    InfluxdbService noBucket = new InfluxdbService(influx.base(), "v3", FakeInflux.TOKEN, "", "", false);
    try (NodeHarness h = influx.write(ROOM, noBucket).start()) {
      h.send(POINT);
      assertThat(h.nextError().error().what()).startsWith("There is no database: name one in the node");
    }
  }

  @Test
  void aServiceThatIsNotAddressedIsSaidInWords() {
    for (var e : Map.of("ftp://x", "The InfluxDB service's URL starts with http:// or https://.",
        "http://u:p@h", "The InfluxDB service's URL holds no user or password: the token has its own field.",
        "http://h:8086?x=1", "The InfluxDB service's URL holds no query or fragment, only the address.").entrySet()) {
      try (NodeHarness h = influx.write(ROOM, new InfluxdbService(e.getKey(), "v2", "t", "o", "b", false)).start()) {
        h.send(POINT);
        assertThat(h.nextError().error().what()).isEqualTo(e.getValue());
      }
    }
  }
}
