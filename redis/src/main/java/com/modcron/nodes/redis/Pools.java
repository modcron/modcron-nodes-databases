// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.redis;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.SSLSocketFactory;

/**
 * The pools of connections of the Redis nodes: one for each distinct service setting, shared by
 * every node using it, open while any of them runs. There is one registry per plugin class loader,
 * so one per server.
 *
 * <p>A pool opens no connection until a node asks for one. It keeps at most the service's Most
 * connections, closes one that has been idle for its Idle close, and checks one with a PING when it
 * is taken after being idle for a moment. A node waits up to {@link #waitSeconds} for one.
 */
final class Pools {
  private Pools() {}

  /** How long a node waits for a connection of the pool, a new one or one coming free. */
  static volatile int waitSeconds = 10;

  /** A connection idle longer than this is checked with a PING before it is used. */
  static volatile Duration checkAfter = Duration.ofSeconds(2);

  /** Every connection of the pool is in use, and none came free in time. */
  static final class Full extends IOException {
    private static final long serialVersionUID = 1L;

    Full(int most) {
      super("No connection came free within " + waitSeconds + " s: all " + most + " are in use");
    }
  }

  private static final class Pool {
    final Settings settings;
    final SSLSocketFactory tls;
    final Semaphore permits;
    final Deque<Wire> idle = new ArrayDeque<>();
    final Thread housekeeper;
    int links;
    boolean closed;

    Pool(Settings settings, SSLSocketFactory tls) {
      this.settings = settings;
      this.tls = tls;
      this.permits = new Semaphore(settings.mostConnections(), true);
      this.housekeeper = Thread.ofVirtual().name("redis-pool").unstarted(this::keep);
      housekeeper.start();
    }

    /** Closes the connections idle for longer than the Idle close, now and then. */
    private void keep() {
      Duration limit = Duration.ofMinutes(settings.idleCloseMinutes());
      long every = Math.max(1000, Math.min(limit.toMillis() / 4, 30_000));
      try {
        while (true) {
          Thread.sleep(every);
          closeIdleOver(limit);
        }
      } catch (InterruptedException e) {
        // the pool closed
      }
    }

    void closeIdleOver(Duration limit) {
      synchronized (this) {
        idle.removeIf(
            w -> {
              if (w.idleFor().compareTo(limit) < 0) return false;
              w.close();
              return true;
            });
      }
    }

    synchronized Wire takeIdle() {
      return idle.pollFirst();
    }
  }

  private static final Map<String, Pool> POOLS = new HashMap<>();

  /** A node's hold on the pool of its settings: the pool stays open until the last is closed. */
  static final class Link implements AutoCloseable {
    private final String key;
    private Pool pool;

    private Link(String key, Pool pool) {
      this.key = key;
      this.pool = pool;
    }

    private Pool pool() throws IOException {
      Pool p;
      synchronized (Pools.class) {
        p = pool;
      }
      if (p == null) throw new IOException("The node has stopped");
      return p;
    }

    /**
     * A connection of the pool, waiting up to {@link #waitSeconds}. One that had been idle is
     * checked first; one that fails the check is dropped, so what is given has just answered or was
     * just made. Give it back with {@link #release}.
     *
     * @throws Full when none came free in time
     * @throws IOException when a new connection could not be made (see {@link Failures})
     */
    Wire borrow() throws IOException {
      Pool p = pool();
      try {
        if (!p.permits.tryAcquire(waitSeconds, TimeUnit.SECONDS)) throw new Full(p.settings.mostConnections());
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new IOException("It was interrupted while waiting for a connection");
      }
      boolean ok = false;
      try {
        while (true) {
          Wire w = p.takeIdle();
          if (w == null) break;
          if (w.broken()) continue;
          if (w.idleFor().compareTo(checkAfter) > 0 && !w.answers()) {
            w.close();
            continue;
          }
          ok = true;
          return w;
        }
        Wire w = Wire.open(p.settings, p.tls);
        ok = true;
        return w;
      } finally {
        if (!ok) p.permits.release();
      }
    }

    /** Gives a connection back: kept if it is sound, closed if it failed. */
    void release(Wire w) {
      Pool p;
      synchronized (Pools.class) {
        p = pool;
      }
      if (p == null) {
        w.close();
        return;
      }
      synchronized (p) {
        if (w.broken() || p.closed) w.close();
        else p.idle.addFirst(w);
      }
      p.permits.release();
    }

    /** Connections open now, idle or in use: for tests. */
    int open() {
      Pool p;
      synchronized (Pools.class) {
        p = pool;
      }
      if (p == null) return 0;
      synchronized (p) {
        // in use (a permit taken) and idle (kept, no permit)
        return p.settings.mostConnections() - p.permits.availablePermits() + p.idle.size();
      }
    }

    @Override
    public void close() {
      Pool closing = null;
      synchronized (Pools.class) {
        if (pool == null) return;
        Pool p = pool;
        pool = null;
        if (--p.links == 0) {
          POOLS.remove(key);
          closing = p;
        }
      }
      if (closing != null) {
        synchronized (closing) {
          closing.closed = true;
          for (Wire w : closing.idle) w.close();
          closing.idle.clear();
        }
        closing.housekeeper.interrupt();
      }
    }
  }

  /**
   * Opens a link to the pool of these settings, making the pool if none is open. {@code tls} is the
   * host's socket factory for them (checked, or not when the service says so). Connects to nothing.
   */
  static Link open(Settings s, SSLSocketFactory tls) {
    String key = s.key("pool");
    synchronized (Pools.class) {
      Pool p = POOLS.get(key);
      if (p == null) {
        p = new Pool(s, tls);
        POOLS.put(key, p);
      }
      p.links++;
      return new Link(key, p);
    }
  }

  /** Closes the idle connections of every pool that have been idle for this long: for tests. */
  static void closeIdleOver(Duration limit) {
    List<Pool> all;
    synchronized (Pools.class) {
      all = new ArrayList<>(POOLS.values());
    }
    for (Pool p : all) p.closeIdleOver(limit);
  }

  /** How many pools are open: for tests that check nothing is left behind. */
  static synchronized int pools() {
    return POOLS.size();
  }
}
