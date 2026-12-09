// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.mongodb;

import com.modcron.node.NodeError;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.event.ClusterDescriptionChangedEvent;
import com.mongodb.event.ClusterListener;
import java.util.HashMap;
import java.util.Map;
import javax.net.ssl.SSLSocketFactory;

/**
 * The clients of the MongoDB nodes: one {@code MongoClient} (its own pool of connections and its
 * monitor threads) for each distinct service setting, shared by every node using it, open while any
 * of them runs. There is one registry per plugin class loader, so one per server.
 *
 * <p>A client connects to nothing until a node asks for it. What a server last said when it could
 * not be reached is kept beside the client ({@link Link#lastTrouble()}), because the driver's own
 * "no server was found" has the reason only in a text that names the addresses.
 */
final class Clients {
  private Clients() {}

  private static final class Entry {
    final MongoClient client;
    final Trouble trouble;
    int links;

    Entry(MongoClient client, Trouble trouble) {
      this.client = client;
      this.trouble = trouble;
    }
  }

  /** What the servers last failed with, from the driver's cluster events. */
  static final class Trouble implements ClusterListener {
    private volatile Throwable last;

    @Override
    public void clusterDescriptionChanged(ClusterDescriptionChangedEvent event) {
      Throwable found = null;
      boolean anyOk = false;
      for (var s : event.getNewDescription().getServerDescriptions()) {
        if (s.getException() != null) found = s.getException();
        if (s.isOk()) anyOk = true;
      }
      last = anyOk ? null : found == null ? last : found;
    }

    Throwable last() {
      return last;
    }
  }

  private static final Map<String, Entry> CLIENTS = new HashMap<>();

  /** A node's hold on the client of its settings: the client stays open until the last is closed. */
  static final class Link implements AutoCloseable {
    private final String key;
    private Entry entry;

    private Link(String key, Entry entry) {
      this.key = key;
      this.entry = entry;
    }

    MongoClient client() throws NodeError {
      Entry e;
      synchronized (Clients.class) {
        e = entry;
      }
      if (e == null) throw new NodeError("The node has stopped.");
      return e.client;
    }

    /** What the servers last failed with, if they cannot be reached now. */
    Throwable lastTrouble() {
      Entry e = entry;
      return e == null ? null : e.trouble.last();
    }

    @Override
    public void close() {
      Entry closing = null;
      synchronized (Clients.class) {
        if (entry == null) return;
        Entry e = entry;
        entry = null;
        if (--e.links == 0) {
          CLIENTS.remove(key);
          closing = e;
        }
      }
      if (closing != null) {
        closing.client.close();
        BufferPruning.release();
      }
    }
  }

  /**
   * Opens a link to the client of these settings, making the client if none is open. {@code purpose}
   * keeps a MongoDB In node's client apart from the shared one. Connects to nothing.
   */
  static Link open(Settings s, SSLSocketFactory tls, String purpose, int maxPool, int socketTimeoutSeconds) throws NodeError {
    String key = s.key("client", purpose, String.valueOf(maxPool), String.valueOf(socketTimeoutSeconds));
    synchronized (Clients.class) {
      Entry e = CLIENTS.get(key);
      if (e == null) {
        e = make(s, tls, maxPool, socketTimeoutSeconds);
        CLIENTS.put(key, e);
      }
      e.links++;
      return new Link(key, e);
    }
  }

  /** A client for one use only, which the caller closes: a simulate's. */
  static Owned openOwned(Settings s, SSLSocketFactory tls, int socketTimeoutSeconds) throws NodeError {
    Entry e = make(s, tls, 1, socketTimeoutSeconds);
    return new Owned(e);
  }

  static final class Owned implements AutoCloseable {
    private final Entry entry;

    private Owned(Entry entry) {
      this.entry = entry;
    }

    MongoClient client() {
      return entry.client;
    }

    Throwable lastTrouble() {
      return entry.trouble.last();
    }

    private boolean closed;

    @Override
    public synchronized void close() {
      if (closed) return;
      closed = true;
      entry.client.close();
      BufferPruning.release();
    }
  }

  /** How many clients are open: for tests that check nothing is left behind. */
  static synchronized int clients() {
    return CLIENTS.size();
  }

  private static Entry make(Settings s, SSLSocketFactory tls, int maxPool, int socketTimeoutSeconds) throws NodeError {
    Trouble trouble = new Trouble();
    TlsContext context = tls == null ? null : new TlsContext(tls);
    // before the driver makes its buffer pool, so that its own pruning thread is the one ended
    BufferPruning.acquire();
    try {
      MongoClient client = MongoClients.create(s.clientSettings(context, maxPool, socketTimeoutSeconds, trouble));
      return new Entry(client, trouble);
    } catch (RuntimeException | NodeError e) {
      BufferPruning.release();
      throw e;
    }
  }
}
