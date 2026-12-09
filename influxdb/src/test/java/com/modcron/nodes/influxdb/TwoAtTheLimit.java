// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.influxdb;

import com.modcron.kit.testing.FakeService.Answer;
import com.modcron.node.Message;
import com.modcron.testing.NodeHarness;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;

/**
 * Run by {@link LimitTest} in a JVM of 128 MB: InfluxDB Write with the most one message may write
 * and InfluxDB Query reading an answer at its limit, at the same time, on a server with the working
 * memory of the smallest server. Each ends in a result or a refusal in words; the JVM must not run
 * out of memory.
 */
public final class TwoAtTheLimit {
  private TwoAtTheLimit() {}

  /** What came out of a node: its words, or "ok". */
  record Outcome(String name, String words, boolean ok) {}

  public static void main(String[] args) throws Exception {
    try (FakeInflux influx = FakeInflux.start()) {
      influx.fake.keepBodies(1024); // the fake does not hold the writes either
      // an answer just under 4 MiB: 9,000 rows of about 450 bytes
      StringBuilder rows = new StringBuilder("[");
      String pad = "p".repeat(400);
      for (int i = 0; i < 9000; i++) rows.append(i > 0 ? "," : "").append("{\"id\":").append(i).append(",\"host\":\"h").append(i % 50).append("\",\"v\":0.5,\"t\":\"").append(pad).append("\"}");
      byte[] answer = rows.append("]").toString().getBytes(java.nio.charset.StandardCharsets.UTF_8);
      rows = null;
      System.out.println("The answer is " + answer.length + " bytes");
      influx.queryAnswer = s -> Answer.status(200, new String(answer, java.nio.charset.StandardCharsets.UTF_8)).header("Content-Type", "application/json");

      // 20,000 points: about as many as the smallest server accepts into an inbox
      JsonNodeFactory f = JsonNodeFactory.instance;
      ObjectNode payload = f.objectNode();
      ArrayNode points = payload.putArray("p");
      for (int i = 0; i < 20_000; i++) points.addObject().put("host", "h" + (i % 50)).put("v", i * 0.5).put("n", i).put("at", 1_700_000_000_000L + i);
      Map<String, Object> write = Map.of("service", "influx", "measurement", "m", "pointsPath", "payload.p", "timeKey", "at",
          "tags", List.of(Map.of("name", "host")), "fields", List.of(Map.of("name", "v"), Map.of("name", "n", "type", "integer")));
      Map<String, Object> query = Map.of("service", "influx", "query", "SELECT * FROM t");

      ExecutorService pool = Executors.newFixedThreadPool(2);
      try {
        Future<Outcome> w = pool.submit(() -> run("write", NodeHarness.of(InfluxdbWrite.class).config(write).service("influx", influx.v3()).smallestServer(), payload));
        Future<Outcome> q = pool.submit(() -> run("query", NodeHarness.of(InfluxdbQuery.class).config(query).service("influx", influx.v3()).smallestServer(), f.objectNode()));
        Outcome a = w.get();
        Outcome b = q.get();
        System.out.println(a);
        System.out.println(b);
        // each is a result or a refusal in words
        if (!a.ok() && a.words().isBlank()) throw new IllegalStateException("no words: " + a);
        if (!b.ok() && b.words().isBlank()) throw new IllegalStateException("no words: " + b);
      } finally {
        pool.shutdownNow();
      }
    }
  }

  private static Outcome run(String name, NodeHarness.Builder builder, ObjectNode payload) {
    try (NodeHarness h = builder.start()) {
      try {
        h.send(payload, java.util.Set.of(), null);
      } catch (com.modcron.engine.Busy busy) {
        return new Outcome(name, "refused at the inbox: " + busy.getMessage(), false); // the engine's own words
      }
      long end = System.nanoTime() + Duration.ofSeconds(120).toNanos();
      while (System.nanoTime() < end) {
        try {
          Message m = h.next("out", Duration.ofMillis(500));
          return new Outcome(name, "", m != null);
        } catch (AssertionError notYet) {
          // nothing on out; the error output?
        }
        try {
          Message m = h.next("error", Duration.ofMillis(500));
          return new Outcome(name, m.error().what(), false);
        } catch (AssertionError notYet) {
          // nothing yet
        }
      }
      throw new IllegalStateException(name + ": nothing came out in 120 s");
    }
  }
}
