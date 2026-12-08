// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.postgresql;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicLong;
import javax.net.ssl.SSLSocketFactory;

/**
 * The pools of connections of the PostgreSQL Query nodes: one HikariCP pool for each distinct
 * service setting, shared by every node using it, open while any of them runs. There is one
 * registry per plugin class loader, so one per server.
 *
 * <p>A pool opens no connection until a node asks for one; it keeps at most the service's Most
 * connections, closes one that has been idle for its Idle close, and checks one with a test query
 * when it is taken after being idle (HikariCP's own check). A node waits up to {@link
 * #WAIT_SECONDS} for a connection; then it is refused.
 */
final class Pools {
  private Pools() {}

  /** How long a node waits for a connection of the pool, a new one or one coming free. */
  static final int WAIT_SECONDS = 10;

  private static final class Pool {
    final HikariDataSource hikari;
    final PgDataSource source;
    int links;

    Pool(HikariDataSource hikari, PgDataSource source) {
      this.hikari = hikari;
      this.source = source;
    }
  }

  private static final Map<String, Pool> POOLS = new HashMap<>();

  private static final AtomicLong NUMBER = new AtomicLong();

  /** A node's hold on the pool of its settings: the pool stays open until the last is closed. */
  static final class Link implements AutoCloseable {
    private final String key;
    private Pool pool;

    private Link(String key, Pool pool) {
      this.key = key;
      this.pool = pool;
    }

    /**
     * A connection of the pool, waiting up to {@link #WAIT_SECONDS}. A connection the pool had
     * kept idle is checked first; one that fails the check is replaced, so what is given has just
     * answered or was just made.
     */
    Connection connection() throws SQLException {
      Pool p;
      synchronized (Pools.class) {
        p = pool;
      }
      if (p == null) throw new SQLException("The node has stopped", "08003");
      return p.hikari.getConnection();
    }

    /** Connections open now, idle or in use: for tests. */
    int open() {
      Pool p = pool;
      return p == null || p.hikari.getHikariPoolMXBean() == null ? 0 : p.hikari.getHikariPoolMXBean().getTotalConnections();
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
        closing.hikari.close();
        closing.source.close();
      }
    }
  }

  /**
   * Opens a link to the pool of these settings, making the pool if none is open. {@code tls} is
   * the host's socket factory for them (checked, or not when the service says so). Connects to
   * nothing.
   */
  static Link open(Settings s, SSLSocketFactory tls) {
    String key = s.key("pool");
    synchronized (Pools.class) {
      Pool p = POOLS.get(key);
      if (p == null) {
        p = make(s, tls);
        POOLS.put(key, p);
      }
      p.links++;
      return new Link(key, p);
    }
  }

  /** How many pools are open: for tests that check nothing is left behind. */
  static synchronized int pools() {
    return POOLS.size();
  }

  private static Pool make(Settings s, SSLSocketFactory tls) {
    PgDataSource source = new PgDataSource(s, tls);
    HikariConfig c = new HikariConfig();
    c.setPoolName("modcron-postgresql-" + NUMBER.incrementAndGet());
    c.setDataSource(source);
    c.setMaximumPoolSize(s.mostConnections());
    c.setMinimumIdle(0);
    long idle = Duration.ofMinutes(s.idleCloseMinutes()).toMillis();
    c.setIdleTimeout(idle);
    // HikariCP ignores an idle time not below a connection's whole life: keep the life longer
    c.setMaxLifetime(Math.max(Duration.ofMinutes(30).toMillis(), idle + Duration.ofMinutes(5).toMillis()));
    c.setConnectionTimeout(Duration.ofSeconds(WAIT_SECONDS).toMillis());
    c.setValidationTimeout(Duration.ofSeconds(5).toMillis());
    c.setConnectionTestQuery("SELECT 1");
    // the pool is made without connecting: a database that cannot be reached is told when a node
    // asks for a connection
    c.setInitializationFailTimeout(-1);
    c.setAutoCommit(true);
    c.setRegisterMbeans(false);
    c.setThreadFactory(threads(c.getPoolName()));
    return new Pool(new HikariDataSource(c), source);
  }

  /** HikariCP's own threads (its housekeeping, opening and closing connections) are virtual. */
  private static ThreadFactory threads(String pool) {
    return Thread.ofVirtual().name(pool + "-", 1).factory();
  }
}
