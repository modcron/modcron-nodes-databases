// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.postgresql;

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
 * working memory a server of that heap has, and TWO PostgreSQL Query nodes at their defaults, both
 * sent a message at once, each running the given SQL. Prints one line for each node: "read N rows"
 * or "refused: " and the words, then "answers: 2".
 */
public final class SmallHeapLimitMain {
  public static void main(String[] args) throws Exception {
    int port = Integer.parseInt(args[0]);
    String db = args[1];
    String sql = args[2];
    long heapMib = Long.parseLong(args[3]);
    JsonMapper json = JsonMapper.builder().build();
    Engine engine =
        Engine.builder()
            .classPathNodeTypes(false)
            .nodeTypes(TestFlow.Start.class, TestFlow.Sink.class, PostgresqlQuery.class, PostgresqlService.class)
            // as a server of this heap sets it: half the collector's headroom is working memory
            .workBytes(heapMib << 17, heapMib << 17)
            .serviceCredentials(
                new ServiceCredentials() {
                  @Override
                  public String secret(String scope, String service, String field) {
                    return field.equals("password") ? TestPostgres.PASSWORD : null;
                  }

                  @Override
                  public String accessToken(String scope, String service) {
                    return null;
                  }
                })
            .build();
    engine.start();
    engine
        .configure()
        .putService(
            "server",
            "db",
            "postgresql",
            json.readTree("{\"host\":\"127.0.0.1\",\"port\":" + port + ",\"database\":\"" + db + "\",\"user\":\"" + TestPostgres.USER + "\",\"tls\":\"disable\"}"),
            null,
            true);
    List<Node> nodes = new ArrayList<>();
    List<Connection> wires = new ArrayList<>();
    nodes.add(TestFlow.node("start", "test-start", Map.of("key", "small")));
    for (String n : List.of("a", "b")) {
      nodes.add(TestFlow.node(n, "postgresql-query", Map.of("service", "db", "sql", sql)));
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
        System.out.println("read " + ok.payload().size() + " rows");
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
