// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.mongodb;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.testing.NodeHarness;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** The MongoDB node against a real mongod: every operation, the types both ways, the bindings and their refusals. */
class NodeTest {
  @RegisterExtension static final TestMongo MONGO = new TestMongo();
  static final JsonMapper JSON = JsonMapper.builder().build();

  static NodeHarness node(String collection, Object... config) {
    return node(MONGO.service(), collection, config);
  }

  static NodeHarness node(MongodbService service, String collection, Object... config) {
    Map<String, Object> m = new LinkedHashMap<>();
    m.put("service", "db");
    m.put("collection", collection);
    for (int i = 0; i < config.length; i += 2) m.put((String) config[i], config[i + 1]);
    return NodeHarness.of(MongodbNode.class).service("db", service).config(m).start();
  }

  static JsonNode out(NodeHarness h, String payload) {
    h.send(payload);
    return h.next("out", Duration.ofSeconds(30)).payload();
  }

  static String refused(NodeHarness h, String payload) {
    h.send(payload);
    return h.poll("error", Duration.ofSeconds(30)).error().what();
  }

  static Map<String, Object> param(String name, String path) {
    return Map.of("name", name, "from", "message", "path", path);
  }

  @Test
  void findWithFilterProjectionSortLimitAndSkip() {
    MONGO.insert("people", "{n: 1, name: 'ann', age: 30}", "{n: 2, name: 'bob', age: 25}", "{n: 3, name: 'cy', age: 41}", "{n: 4, name: 'di', age: 19}");
    try (var h = node("people", "filter", "{\"age\": {\"$gte\": 20}}", "projection", "{\"name\": 1, \"_id\": 0}", "sort", "{\"age\": -1}", "limit", 2)) {
      assertThat(out(h, "{}").toString()).isEqualTo("[{\"name\":\"cy\"},{\"name\":\"ann\"}]");
    }
    try (var h = node("people", "sort", "{\"n\": 1}", "projection", "{\"n\": 1, \"_id\": 0}", "skip", 1, "limit", 2)) {
      assertThat(out(h, "{}").toString()).isEqualTo("[{\"n\":2},{\"n\":3}]");
    }
  }

  @Test
  void aMessageValueIsBoundAndOnlyEverAValue() {
    MONGO.insert("users", "{name: 'ann', secret: 'a'}", "{name: 'bob', secret: 'b'}");
    try (var h = node("users", "filter", "{\"name\": {\"$param\": \"who\"}}", "projection", "{\"_id\": 0, \"secret\": 1}", "parameters", List.of(param("who", "payload.who")))) {
      assertThat(out(h, "{\"who\": \"bob\"}").toString()).isEqualTo("[{\"secret\":\"b\"}]");
      // an operator smuggled in as the value is refused, and nothing is run
      assertThat(refused(h, "{\"who\": {\"$ne\": null}}")).contains("the operator $ne").contains("a message may not give").contains("Nothing was run");
      assertThat(refused(h, "{\"who\": {\"$regularExpression\": {\"pattern\": \".*\", \"options\": \"\"}}}")).contains("a regular expression");
      assertThat(refused(h, "{\"who\": {\"$code\": \"1\"}}")).contains("JavaScript");
      assertThat(refused(h, "{}")).contains("The message has no value at payload.who for who. Nothing was run.");
    }
  }

  @Test
  void typesAreExtendedJsonBothWays() {
    try (var h = node("typed", "operation", "insert-one", "documentsPath", "payload")) {
      JsonNode r = out(h, "{\"_id\": {\"$oid\": \"64b64c3a2f1e4d5a6b7c8d9e\"}, \"when\": {\"$date\": \"2026-01-02T03:04:05Z\"}, \"big\": {\"$numberLong\": \"9007199254740993\"}, \"price\": {\"$numberDecimal\": \"12.50\"}, \"n\": 7, \"x\": 1.5}");
      assertThat(r.get("insertedId").toString()).isEqualTo("{\"$oid\":\"64b64c3a2f1e4d5a6b7c8d9e\"}");
    }
    var d = MONGO.all("typed").getFirst();
    assertThat(d.get("_id")).isInstanceOf(org.bson.types.ObjectId.class);
    assertThat(d.get("when")).isInstanceOf(java.util.Date.class);
    assertThat(d.get("big")).isEqualTo(9007199254740993L);
    assertThat(d.get("price")).isInstanceOf(org.bson.types.Decimal128.class);
    assertThat(d.get("n")).isEqualTo(7);
    try (var h = node("typed")) {
      assertThat(out(h, "{}").toString()).isEqualTo("[{\"_id\":{\"$oid\":\"64b64c3a2f1e4d5a6b7c8d9e\"},\"when\":{\"$date\":\"2026-01-02T03:04:05Z\"},\"big\":9007199254740993,\"price\":{\"$numberDecimal\":\"12.50\"},\"n\":7,\"x\":1.5}]");
    }
    try (var h = node("typed", "types", "canonical")) {
      assertThat(out(h, "{}").toString())
          .isEqualTo("[{\"_id\":{\"$oid\":\"64b64c3a2f1e4d5a6b7c8d9e\"},\"when\":{\"$date\":{\"$numberLong\":\"1767323045000\"}},\"big\":{\"$numberLong\":\"9007199254740993\"},\"price\":{\"$numberDecimal\":\"12.50\"},\"n\":{\"$numberInt\":\"7\"},\"x\":{\"$numberDouble\":\"1.5\"}}]");
    }
  }

  @Test
  void insertOneAndManyAndTheirRefusals() {
    try (var h = node("ins", "operation", "insert-one")) {
      JsonNode r = out(h, "{\"a\": 1}");
      assertThat(r.get("acknowledged").asBoolean()).isTrue();
      assertThat(r.get("insertedId").get("$oid").asString()).hasSize(24);
      assertThat(refused(h, "{\"a\": {\"$set\": 1}}")).contains("the operator $set");
      assertThat(refused(h, "[1]")).contains("is not an object");
    }
    try (var h = node("ins", "operation", "insert-many", "documentsPath", "payload.docs")) {
      JsonNode r = out(h, "{\"docs\": [{\"a\": 2}, {\"a\": 3}, {\"a\": 4}]}");
      assertThat(r.get("insertedCount").asInt()).isEqualTo(3);
      assertThat(r.get("insertedIds")).hasSize(3);
      assertThat(refused(h, "{\"docs\": {\"a\": 1}}")).contains("is not a list");
      assertThat(refused(h, "{\"docs\": []}")).contains("is empty");
      assertThat(refused(h, "{\"docs\": [{\"a\": 1}, 5]}")).contains("Item 2").contains("is not an object");
      assertThat(refused(h, "{}")).contains("The message has no value at payload.docs");
    }
    assertThat(MONGO.count("ins")).isEqualTo(4);
  }

  @Test
  void aFailedInsertManySaysHowManyWentIn() {
    MONGO.insert("dups", "{_id: 3}");
    try (var h = node("dups", "operation", "insert-many")) {
      String what = refused(h, "[{\"_id\": 1}, {\"_id\": 2}, {\"_id\": 3}, {\"_id\": 4}]");
      assertThat(what).startsWith("2 of 4 documents were inserted before the error").contains("E11000").contains("[code 11000]").contains("Nothing was sent again.");
    }
    assertThat(MONGO.count("dups")).isEqualTo(3);
  }

  @Test
  void updateAndDelete() {
    MONGO.insert("job", "{k: 'a', s: 'new'}", "{k: 'b', s: 'new'}", "{k: 'c', s: 'old'}");
    try (var h = node("job", "operation", "update-one", "filter", "{\"k\": {\"$param\": \"k\"}}", "update", "{\"$set\": {\"s\": {\"$param\": \"s\"}}}", "parameters", List.of(param("k", "payload.k"), param("s", "payload.s")))) {
      JsonNode r = out(h, "{\"k\": \"a\", \"s\": \"done\"}");
      assertThat(r.get("matchedCount").asInt()).isEqualTo(1);
      assertThat(r.get("modifiedCount").asInt()).isEqualTo(1);
      assertThat(r.get("upsertedId").isNull()).isTrue();
    }
    try (var h = node("job", "operation", "update-many", "filter", "{\"s\": \"new\"}", "update", "{\"$set\": {\"s\": \"seen\"}}")) {
      assertThat(out(h, "{}").get("modifiedCount").asInt()).isEqualTo(1);
    }
    try (var h = node("job", "operation", "update-one", "filter", "{\"k\": \"zz\"}", "update", "{\"$set\": {\"s\": \"x\"}}", "upsert", true)) {
      assertThat(out(h, "{}").get("upsertedId").get("$oid").asString()).hasSize(24);
    }
    try (var h = node("job", "operation", "update-many", "filter", "{\"s\": \"seen\"}", "update", "[{\"$set\": {\"s\": {\"$concat\": [\"$s\", \"!\"]}}}]")) {
      assertThat(out(h, "{}").get("modifiedCount").asInt()).isEqualTo(1);
    }
    try (var h = node("job", "operation", "delete-one", "filter", "{\"k\": \"c\"}")) {
      assertThat(out(h, "{}").get("deletedCount").asInt()).isEqualTo(1);
    }
    try (var h = node("job", "operation", "delete-many", "filter", "{\"s\": {\"$exists\": true}}")) {
      assertThat(out(h, "{}").get("deletedCount").asInt()).isEqualTo(3);
    }
    assertThat(MONGO.count("job")).isZero();
  }

  @Test
  void anEmptyFilterNeverReachesEveryDocumentUnlessAllowed() {
    MONGO.insert("keep", "{a: 1}", "{a: 2}");
    try (var h = node("keep", "operation", "delete-many", "filter", "{\"a\": {\"$param\": \"a\"}}", "parameters", List.of(param("a", "payload.a")))) {
      // a value missing is refused; a filter that came out empty never happens as a parameter is always bound
      assertThat(refused(h, "{}")).contains("has no value at payload.a");
    }
    // a filter that a value fills with {} reaches every document: refused at run time too
    try (var h = node("keep", "operation", "delete-many", "filter", "{\"$param\": \"f\"}", "parameters", List.of(param("f", "payload.f")))) {
      assertThat(refused(h, "{\"f\": {}}")).contains("The filter is empty, so this would reach every document: nothing was run.");
    }
    assertThat(MONGO.count("keep")).isEqualTo(2);
    try (var h = node("keep", "operation", "delete-many", "filter", "{}", "allowAll", true)) {
      assertThat(out(h, "{}").get("deletedCount").asInt()).isEqualTo(2);
    }
    MONGO.insert("keep", "{a: 1}");
    try (var h = node("keep", "operation", "delete-one", "filter", "{\"$param\": \"f\"}", "allowAll", true, "parameters", List.of(param("f", "payload.f")))) {
      assertThat(out(h, "{\"f\": {}}").get("deletedCount").asInt()).isEqualTo(1);
    }
  }

  @Test
  void aggregateIsBoundedAndNeverWrites() {
    MONGO.insert("sales", "{r: 'n', v: 1}", "{r: 'n', v: 2}", "{r: 's', v: 10}");
    try (var h = node("sales", "operation", "aggregate", "pipeline", "[{\"$group\": {\"_id\": \"$r\", \"total\": {\"$sum\": \"$v\"}}}, {\"$sort\": {\"_id\": 1}}]")) {
      assertThat(out(h, "{}").toString()).isEqualTo("[{\"_id\":\"n\",\"total\":3},{\"_id\":\"s\",\"total\":10}]");
    }
    try (var h = node("sales", "operation", "aggregate", "pipeline", "[{\"$sort\": {\"v\": 1}}]", "limit", 2)) {
      assertThat(out(h, "{}")).hasSize(2);
    }
    // a stage that writes cannot come in through a value either
    try (var h = node("sales", "operation", "aggregate", "pipeline", "[{\"$match\": {}}, {\"$param\": \"stage\"}]", "parameters", List.of(param("stage", "payload.stage")))) {
      assertThat(refused(h, "{\"stage\": {\"$out\": \"elsewhere\"}}")).contains("the operator $out");
    }
    assertThat(MONGO.count("elsewhere")).isZero();
  }

  @Test
  void aResultOverFourMebibytesIsRefusedNotCut() {
    String big = "x".repeat(1 << 20);
    for (int i = 0; i < 5; i++) MONGO.insert("bulk", "{n: " + i + ", s: '" + big + "'}");
    try (var h = node("bulk", "limit", 100)) {
      String what = refused(h, "{}");
      assertThat(what).startsWith("The result comes to more than about 4 MiB").contains("nothing was sent on").contains("Lower Limit");
    }
    try (var h = node("bulk", "limit", 3, "projection", "{\"n\": 1, \"_id\": 0}", "sort", "{\"n\": 1}")) {
      assertThat(out(h, "{}").toString()).isEqualTo("[{\"n\":0},{\"n\":1},{\"n\":2}]");
    }
  }
}
