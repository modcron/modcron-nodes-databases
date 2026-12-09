// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.mongodb;

import com.modcron.engine.Engine;
import com.modcron.engine.configuration.Connection;
import com.modcron.engine.configuration.Flow;
import com.modcron.engine.configuration.Node;
import com.modcron.node.Message;
import com.modcron.node.Overloaded;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import tools.jackson.databind.json.JsonMapper;

/**
 * Run by {@link SmallHeapLimitTest} in a JVM of its own with a small heap: a real engine with the
 * working memory a server of that heap has, and several MongoDB nodes (two by default) at their defaults (but for the
 * Limit given), both sent a message at once, each finding in the same collection. Prints one line for
 * each node: "read N documents" or "refused: " and the words, then "answers: " + count.
 */
public final class SmallHeapLimitMain {
  public static void main(String[] args) throws Exception {
    int port = Integer.parseInt(args[0]);
    String db = args[1];
    String collection = args[2];
    int limit = Integer.parseInt(args[3]);
    long heapMib = Long.parseLong(args[4]);
    int count = args.length > 5 ? Integer.parseInt(args[5]) : 2;
    JsonMapper json = JsonMapper.builder().build();
    Engine engine =
        Engine.builder()
            .classPathNodeTypes(false)
            .maxWorkers(Math.max(count, 2))
            .nodeTypes(TestFlow.Start.class, TestFlow.Sink.class, MongodbNode.class, MongodbService.class)
            // as a server of this heap sets it: half the collector's headroom is working memory
            .workBytes(heapMib << 17, heapMib << 17)
            .build();
    engine.start();
    engine.configure().putService("server", "db", "mongodb", json.readTree("{\"host\":\"127.0.0.1\",\"port\":" + port + ",\"database\":\"" + db + "\"}"), null, true);
    List<Node> nodes = new ArrayList<>();
    List<Connection> wires = new ArrayList<>();
    nodes.add(TestFlow.node("start", "test-start", Map.of("key", "small")));
    for (int i = 0; i < count; i++) {
      String n = "n" + i;
      nodes.add(TestFlow.node(n, "mongodb", Map.of("service", "db", "collection", collection, "limit", limit)));
      wires.add(TestFlow.wire("start", "out", n));
      wires.add(TestFlow.wire(n, "out", "sink-out"));
      wires.add(TestFlow.wire(n, "error", "sink-error"));
    }
    nodes.add(TestFlow.node("sink-out", "test-sink", Map.of("key", "small-out")));
    nodes.add(TestFlow.node("sink-error", "test-sink", Map.of("key", "small-error")));
    String ns = engine.configure().draft().configuration().namespaces().getFirst().id();
    engine.configure().putFlow(new Flow("f", ns, "f", "", nodes, wires, List.of()));
    engine.configure().deploy("test");
    var host = TestFlow.start("small");
    try {
      host.emit("out", host.newMessage(json.readTree("{}")));
    } catch (Overloaded refused) {
      for (int i = 0; i < count; i++) System.out.println("refused: " + refused.getMessage());
      System.out.println("answers: " + count);
      engine.close();
      return;
    }
    int answers = 0;
    long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(150);
    while (answers < count && System.nanoTime() < until) {
      Message ok = TestFlow.queue("small-out").poll(100, TimeUnit.MILLISECONDS);
      if (ok != null) {
        System.out.println("read " + ok.payload().size() + " documents");
        answers++;
      }
      Message err = TestFlow.queue("small-error").poll(100, TimeUnit.MILLISECONDS);
      if (err != null) {
        System.out.println("refused: " + err.error().what());
        answers++;
      }
    }
    System.out.println("answers: " + answers);
    engine.close();
  }
}
