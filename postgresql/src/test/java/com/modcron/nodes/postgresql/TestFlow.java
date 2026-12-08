// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.postgresql;

import com.modcron.engine.configuration.Connection;
import com.modcron.engine.configuration.Node;
import com.modcron.node.Field;
import com.modcron.node.Message;
import com.modcron.node.NodeHost;
import com.modcron.node.NodeType;
import com.modcron.node.Outputs;
import com.modcron.node.ProcessNode;
import com.modcron.node.TriggerHost;
import com.modcron.node.TriggerNode;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import tools.jackson.databind.json.JsonMapper;

/** Node types and helpers for tests that run a flow in a real engine: a start to emit from, sinks that collect. */
final class TestFlow {
  private TestFlow() {}

  static final JsonMapper JSON = JsonMapper.builder().build();
  static final Map<String, TriggerHost<Start.Config>> HOSTS = new ConcurrentHashMap<>();
  static final Map<String, LinkedBlockingQueue<Message>> GOT = new ConcurrentHashMap<>();

  /** A trigger a test emits from, found by its key. */
  @NodeType(id = "test-start", name = "Start")
  public static class Start implements TriggerNode<Start.Config> {
    public record Config(@Field String key) {}

    @Override
    public void start(TriggerHost<Config> host) {
      HOSTS.put(host.config().key(), host);
    }
  }

  /** Collects what reaches it, by its key. */
  @NodeType(id = "test-sink", name = "Sink")
  public static class Sink implements ProcessNode<Sink.Config> {
    public record Config(@Field String key) {}

    @Override
    public Outputs onMessage(Message in, NodeHost<Config> host) {
      queue(host.config().key()).add(in);
      return Outputs.none();
    }
  }

  static LinkedBlockingQueue<Message> queue(String key) {
    return GOT.computeIfAbsent(key, k -> new LinkedBlockingQueue<>());
  }

  static Node node(String id, String type, Object config) {
    return new Node(id, null, id, type, JSON.valueToTree(config), null, null);
  }

  static Connection wire(String from, String output, String to) {
    return new Connection(from + "-" + output + "-" + to, new Connection.From(from, output), new Connection.To(to));
  }

  /** The start of this key, once it listens. */
  static TriggerHost<Start.Config> start(String key) throws InterruptedException {
    long end = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(20);
    while (HOSTS.get(key) == null && System.nanoTime() < end) Thread.sleep(10);
    return HOSTS.get(key);
  }
}
