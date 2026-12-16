// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.postgresql;

import com.modcron.engine.configuration.Connection;
import com.modcron.engine.configuration.EngineSettings;
import com.modcron.engine.configuration.Flow;
import com.modcron.engine.configuration.Node;
import com.modcron.node.NoConfig;
import com.modcron.node.NodeType;
import com.modcron.node.TriggerDisabled;
import com.modcron.node.TriggerHost;
import com.modcron.node.TriggerNode;
import com.modcron.testing.NodeHarness;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import tools.jackson.databind.node.JsonNodeFactory;

/**
 * Backs up the harness's flow for real: the output collector is paused and a filler fills its
 * inbox until the engine closes it, so the node under test has its messages refused
 * (Overloaded) as on a server whose flow cannot keep up. Start the harness with
 * {@code .inboxBytes(1 << 20).nodeTypes(BackedUpFlow.Filler.class)}.
 */
final class BackedUpFlow {
  static final String COLLECTOR = "harness-output-out";

  private BackedUpFlow() {}

  /** A trigger wired into the harness's flow, to fill the output collector's inbox. */
  @NodeType(id = "test-postgresql-filler", name = "Filler", category = "triggers")
  public static class Filler implements TriggerNode<NoConfig> {
    static final AtomicReference<TriggerHost<NoConfig>> HOST = new AtomicReference<>();

    @Override
    public void start(TriggerHost<NoConfig> host) {
      HOST.set(host);
    }

    @Override
    public void stop(TriggerHost<NoConfig> host) {
      HOST.compareAndSet(host, null);
    }
  }

  /** Pauses the output collector and fills its inbox until the engine closes it. */
  static void backUp(NodeHarness h) throws Exception {
    var e = h.engine();
    Flow flow = null;
    for (var ns : e.configure().draft().configuration().namespaces())
      for (Flow f : ns.flows()) if (f.id().equals("harness")) flow = f;
    List<Node> nodes = new ArrayList<>(flow.nodes());
    nodes.add(new Node("fill", null, "fill", "test-postgresql-filler", null, null, null));
    List<Connection> conns = new ArrayList<>(flow.connections());
    conns.add(new Connection("fc", new Connection.From("fill", "out"), new Connection.To(COLLECTOR)));
    e.configure()
        .putFlow(
            new Flow(
                flow.id(), flow.namespaceId(), flow.name(), flow.description(), nodes, conns,
                flow.inboxPieces()));
    e.configure().deploy("test");
    long end = System.nanoTime() + Duration.ofSeconds(10).toNanos();
    while (Filler.HOST.get() == null) {
      if (System.nanoTime() > end) throw new AssertionError("the filler did not start");
      Thread.sleep(10);
    }
    e.operate().perform("harness", COLLECTOR, "pause", null);
    TriggerHost<NoConfig> f = Filler.HOST.get();
    String big = "x".repeat(60_000);
    for (int i = 0; i < 2_000; i++) { // past the inboxes' share at any heap the tests use
      try {
        f.emit("out", f.newMessage(JsonNodeFactory.instance.objectNode().put("fill", i).put("s", big)));
      } catch (TriggerDisabled refused) { // Overloaded: the collector's inbox is closed
        return;
      }
    }
    throw new AssertionError("the inbox did not close");
  }

  /** The collector takes messages again; the engine's look at the inboxes runs on the clock. */
  static void room(NodeHarness h) throws Exception {
    h.engine().operate().perform("harness", COLLECTOR, "resume", null);
    long end = System.nanoTime() + Duration.ofSeconds(30).toNanos();
    while (h.engine().monitor().alarms().stream().anyMatch(a -> "memory".equals(a.kind()))) {
      if (System.nanoTime() > end) throw new AssertionError("the inbox did not open again");
      h.advance(Duration.ofSeconds(1));
      Thread.sleep(50);
    }
  }

  /** The node after the node under test holds at most this many messages (its inbox limit). */
  static final int LIMIT = 2;

  /**
   * Gives the output collector an inbox limit of {@link #LIMIT} and pauses it: the node under test
   * then waits for room inside its emit (the server waits, it does not refuse).
   */
  static void hold(NodeHarness h) throws Exception {
    var e = h.engine();
    Flow flow = null;
    for (var ns : e.configure().draft().configuration().namespaces())
      for (Flow f : ns.flows()) if (f.id().equals("harness")) flow = f;
    List<Node> nodes = new ArrayList<>();
    for (Node n : flow.nodes())
      nodes.add(
          n.id().equals(COLLECTOR)
              ? new Node(
                  n.id(), n.inboxId(), n.name(), n.type(), n.config(),
                  new EngineSettings(null, null, null, LIMIT, null, null, null),
                  n.position(), n.primaryId(), n.createdAt(), n.dismissedHints())
              : n);
    e.configure()
        .putFlow(
            new Flow(
                flow.id(), flow.namespaceId(), flow.name(), flow.description(), nodes,
                flow.connections(), flow.inboxPieces()));
    e.configure().deploy("test");
    e.operate().perform("harness", COLLECTOR, "pause", null);
  }

  /**
   * Restarts the node under test (its stop, then its start) on a thread of its own and returns how
   * long that took in milliseconds, or -1 if it did not end within 30 s.
   */
  static long restartMillis(NodeHarness h) throws InterruptedException {
    Thread t = Thread.ofPlatform().daemon().start(h::restart);
    long t0 = System.nanoTime();
    t.join(Duration.ofSeconds(30));
    long ms = t.isAlive() ? -1 : (System.nanoTime() - t0) / 1_000_000;
    System.out.println("stop and start ms: " + ms);
    return ms;
  }

  /** The node under test's alarm text, or null. */
  static String alarm(NodeHarness h) {
    return h.engine().monitor().alarms().stream()
        .filter(a -> NodeHarness.NODE_ID.equals(a.nodeId()) && !"memory".equals(a.kind()))
        .map(a -> a.text())
        .findFirst()
        .orElse(null);
  }

  /** Waits up to the time for the condition. */
  static void await(NodeHarness h, java.util.function.BooleanSupplier done, Duration time)
      throws InterruptedException {
    long end = System.nanoTime() + time.toNanos();
    while (!done.getAsBoolean()) {
      if (System.nanoTime() > end) throw new AssertionError("timed out");
      Thread.sleep(20);
    }
  }
}
