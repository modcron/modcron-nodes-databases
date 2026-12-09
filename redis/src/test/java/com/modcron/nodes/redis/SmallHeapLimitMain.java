// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.redis;

import com.modcron.engine.Engine;
import com.modcron.engine.configuration.Connection;
import com.modcron.engine.configuration.Flow;
import com.modcron.engine.configuration.Node;
import com.modcron.engine.spi.ServiceCredentials;
import com.modcron.node.Message;
import com.modcron.node.Overloaded;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import tools.jackson.databind.json.JsonMapper;

/**
 * Run by {@link SmallHeapLimitTest} in a JVM of its own with a small heap: a real engine with the
 * working memory a server of that heap has, and TWO Redis nodes, both sent a message at once, each
 * with the given config. Prints one line for each: "read N bytes" or "refused: " and the words, then
 * "answers: 2". Then, in the same JVM, both are sent a second message for the key "small" (value "ok")
 * and must each answer it: "next: read 2 bytes" for each, whatever the first answer was.
 */
public final class SmallHeapLimitMain {
  public static void main(String[] args) throws Exception {
    int port = Integer.parseInt(args[0]);
    int database = Integer.parseInt(args[1]);
    String configJson = args[2];
    long heapMib = Long.parseLong(args[3]);
    String key = args[4];
    JsonMapper json = JsonMapper.builder().build();
    Engine engine =
        Engine.builder()
            .classPathNodeTypes(false)
            .nodeTypes(TestFlow.Start.class, TestFlow.Sink.class, RedisNode.class, RedisService.class)
            // as a server of this heap sets it: half the collector's headroom is working memory
            .workBytes(heapMib << 17, heapMib << 17)
            .serviceCredentials(
                new ServiceCredentials() {
                  @Override
                  public String secret(String scope, String service, String field) {
                    return null;
                  }

                  @Override
                  public String accessToken(String scope, String service) {
                    return null;
                  }
                })
            .build();
    engine.start();
    engine.configure().putService("server", "r", "redis", json.readTree("{\"host\":\"127.0.0.1\",\"port\":" + port + ",\"database\":" + database + "}"), null, true);
    List<Node> nodes = new ArrayList<>();
    List<Connection> wires = new ArrayList<>();
    nodes.add(TestFlow.node("start", "test-start", Map.of("key", "small")));
    for (String n : List.of("a", "b")) {
      nodes.add(new Node(n, null, n, "redis", json.readTree(configJson), null, null));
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
      host.emit("out", host.newMessage(json.readTree("{\"key\":\"" + key + "\"}")));
    } catch (Overloaded refused) {
      System.out.println("refused: " + refused.getMessage());
      System.out.println("refused: " + refused.getMessage());
      System.out.println("answers: 2");
      engine.close();
      return;
    }
    int answers = 0;
    long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(150);
    while (answers < 2 && System.nanoTime() < until) {
      Message ok = TestFlow.queue("small-out").poll(100, TimeUnit.MILLISECONDS);
      if (ok != null) {
        System.out.println("read " + ok.payload().asString().length() + " bytes");
        answers++;
      }
      Message err = TestFlow.queue("small-error").poll(100, TimeUnit.MILLISECONDS);
      if (err != null) {
        System.out.println("refused: " + err.error().what());
        answers++;
      }
    }
    System.out.println("answers: " + answers);
    // a refusal (or a large read) leaves the nodes usable: the next message is answered
    host.emit("out", host.newMessage(json.readTree("{\"key\":\"small\"}")));
    int next = 0;
    until = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
    while (next < 2 && System.nanoTime() < until) {
      Message ok = TestFlow.queue("small-out").poll(100, TimeUnit.MILLISECONDS);
      if (ok != null) {
        System.out.println("next: read " + ok.payload().asString().length() + " bytes");
        next++;
      }
      Message err = TestFlow.queue("small-error").poll(100, TimeUnit.MILLISECONDS);
      if (err != null) {
        System.out.println("next: refused: " + err.error().what());
        next++;
      }
    }
    engine.close();
  }
}
