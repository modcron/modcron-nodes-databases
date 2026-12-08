// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.postgresql;

import com.modcron.node.ConnectionLease;
import com.modcron.node.ConnectionNeed;
import com.modcron.node.ConnectionsFull;
import com.modcron.node.DraftView;
import com.modcron.node.Field;
import com.modcron.node.FieldKind;
import com.modcron.node.NodeError;
import com.modcron.node.NodeType;
import com.modcron.node.Overloaded;
import com.modcron.node.Problem;
import com.modcron.node.ServiceView;
import com.modcron.node.TlsTrust;
import com.modcron.node.TriggerDisabled;
import com.modcron.node.TriggerHost;
import com.modcron.node.TriggerNode;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;
import org.postgresql.PGConnection;
import org.postgresql.PGNotification;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;

/**
 * PostgreSQL Listen: {@code LISTEN} on one channel, on a connection of its own outside the pool, and
 * a message for each {@code NOTIFY}. When the connection is lost or cannot be made it tries again
 * after 1, 2, 4 … up to 60 seconds; PostgreSQL keeps no notifications for a listener that is away,
 * so those sent meanwhile are lost, and the help says so.
 */
@NodeType(
    id = "postgresql-listen",
    name = "PostgreSQL Listen",
    shortName = "PG Listen",
    category = "databases",
    icon = "database",
    outputs = {"out"},
    description =
        "Listens on a PostgreSQL channel (LISTEN) and sends a message for each notification"
            + " (NOTIFY channel, 'payload' or pg_notify): {channel, payload, pid}, the payload as"
            + " text and pid the process that sent it. It keeps a connection of its own to the"
            + " database, outside the service's pool. When that connection is lost it connects"
            + " again after 1, 2, 4 … up to 60 seconds, with an alarm meanwhile. PostgreSQL keeps"
            + " no notifications for a listener that is away: those sent while the node is not"
            + " connected (the database restarting, the network down, the node disabled or the"
            + " server stopped) are lost. For changes that must not be missed, keep them in a"
            + " table and read it with PostgreSQL Query, using the notification as the signal to"
            + " look. When the flow is busy, a notification waits and the ones after it wait in"
            + " PostgreSQL's queue, which holds up to 8 GB by default.")
public class PostgresqlListen implements TriggerNode<PostgresqlListen.Config> {

  public record Config(
      @Field(
              label = "Database",
              kind = FieldKind.SERVICE,
              serviceType = "postgresql",
              required = true,
              help = "The PostgreSQL database service to listen on.")
          String service,
      @Field(
              label = "Channel",
              required = true,
              help =
                  "The channel's name exactly as the notifications use it. PostgreSQL lower-cases a"
                      + " name that is not in double quotes: NOTIFY Orders is the channel orders,"
                      + " NOTIFY \"Orders\" the channel Orders. At most 63 bytes.")
          String channel) {}

  /** The longest wait between two tries, in seconds. */
  static final int MOST_BACKOFF_SECONDS = 60;

  /** How long it waits for a notification before checking that the connection still answers. */
  static final int QUIET_SECONDS = 30;

  /** Milliseconds in a second of waiting: tests make it shorter. */
  static volatile long unitMillis = 1000;

  private static final JsonNodeFactory F = JsonNodeFactory.instance;

  private volatile boolean stopping;
  private volatile Thread listener;
  private volatile Connection connection;
  private volatile ConnectionLease place;
  private volatile PgDataSource source;

  @Override
  public void start(TriggerHost<Config> host) throws Exception {
    Config c = host.config();
    Settings s = PostgresqlService.of(host, c.service());
    String channel = c.channel() == null ? "" : c.channel();
    String problem = channelProblem(channel);
    if (problem != null) throw new NodeError(problem);
    source = new PgDataSource(s, host.tlsSocketFactory(s.checksCertificate() ? TlsTrust.VERIFIED : TlsTrust.UNVERIFIED));
    ConnectionNeed need = s.listenNeed(channel);
    String name = c.service().strip();
    listener = Thread.ofVirtual().name("postgresql-listen-" + host.node().id()).start(() -> listen(host, need, name, channel));
  }

  @Override
  public void stop(TriggerHost<Config> host) {
    stopping = true;
    Thread t = listener;
    if (t != null) t.interrupt();
    closeConnection();
    if (t != null) {
      try {
        t.join(5000);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
    ConnectionLease p = place;
    place = null;
    if (p != null) p.close();
    PgDataSource ds = source;
    source = null;
    if (ds != null) ds.close();
  }

  @Override
  public boolean skipsTlsChecks(Config c, ServiceView services) {
    Settings s = PostgresqlService.of(services, c.service());
    return s != null && s.skipTlsChecks() && !s.tls().equals("disable");
  }

  @Override
  public List<ConnectionNeed> connections(Config c, ServiceView services) {
    Settings s = PostgresqlService.of(services, c.service());
    if (s == null || c.channel() == null || channelProblem(c.channel()) != null) return List.of();
    return List.of(s.listenNeed(c.channel()));
  }

  @Override
  public List<Problem> validate(Config c, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    String p = channelProblem(c.channel() == null ? "" : c.channel());
    if (p != null) problems.add(Problem.error("channel", p));
    return problems;
  }

  static String channelProblem(String channel) {
    if (channel.isBlank()) return "Give the channel to listen on.";
    if (channel.getBytes(StandardCharsets.UTF_8).length > 63) return "A channel's name is at most 63 bytes.";
    if (channel.indexOf('\0') >= 0) return "A channel's name cannot hold a NUL character.";
    return null;
  }

  // ------------------------------------------------------------------ the listener's own thread

  /** Connects, listens and emits until the node stops; tries again after a lost connection. */
  private void listen(TriggerHost<Config> host, ConnectionNeed need, String service, String channel) {
    int backoff = 1;
    boolean alarmUp = false;
    boolean listenedBefore = false;
    while (!stopping) {
      String trouble;
      try {
        if (place == null) place = host.connections().open(need);
        Connection conn = source.getConnection();
        connection = conn;
        if (stopping) break;
        try (Statement s = conn.createStatement()) {
          s.execute("LISTEN " + quoted(channel));
        }
        if (alarmUp) {
          host.clearAlarm();
          alarmUp = false;
        }
        host.log().info(
            (listenedBefore ? "Listening again on channel " : "Listening on channel ")
                + channel
                + (listenedBefore ? "; notifications sent while it was not connected are lost." : "."));
        listenedBefore = true;
        backoff = 1;
        receive(host, conn);
        trouble = "the connection was closed";
      } catch (ConnectionsFull e) {
        trouble = "no room in the server's memory for connections: " + e.getMessage();
      } catch (SQLException e) {
        if (stopping) break;
        String cause = Failures.connectCause(e);
        trouble =
            cause != null
                ? "cannot reach the database of service " + service + ": " + cause
                : "the connection was lost (" + Failures.state(e) + ")";
      } catch (TriggerDisabled | InterruptedException e) {
        break; // stopped, or the engine has moved on from this instance
      } catch (RuntimeException e) {
        if (stopping) break;
        host.fail(e);
        break;
      } finally {
        closeConnection();
      }
      if (stopping) break;
      host.log().warn("Not listening on channel " + channel + ": " + trouble + ". Trying again in " + backoff + " s.");
      try {
        host.alarm(
            "Not listening on channel "
                + channel
                + ": "
                + trouble
                + ". Trying again; notifications sent meanwhile are lost.");
        alarmUp = true;
        // 20 % earlier or later at random, so listeners refused together spread out
        long wait = (long) (backoff * unitMillis * (0.8 + 0.4 * ThreadLocalRandom.current().nextDouble()));
        Thread.sleep(wait);
      } catch (TriggerDisabled | InterruptedException e) {
        break;
      }
      backoff = Math.min(backoff * 2, MOST_BACKOFF_SECONDS);
    }
  }

  /**
   * Emits each notification as it comes; when none comes for a while, checks that the connection
   * still answers. Returns when the connection is closed; throws when it fails.
   */
  private void receive(TriggerHost<Config> host, Connection conn) throws SQLException, InterruptedException {
    PGConnection pg = conn.unwrap(PGConnection.class);
    while (!stopping) {
      PGNotification[] got = pg.getNotifications((int) (QUIET_SECONDS * unitMillis));
      if (got == null || got.length == 0) {
        try (Statement s = conn.createStatement()) {
          s.execute("SELECT 1"); // a lost connection is found here, not at the next notification
        }
        continue;
      }
      for (PGNotification n : got) emit(host, n);
    }
  }

  /** Emits one notification; while the flow is busy, it waits and tries again, holding the rest. */
  private void emit(TriggerHost<Config> host, PGNotification n) throws InterruptedException {
    ObjectNode p = F.objectNode();
    p.put("channel", n.getName());
    p.put("payload", n.getParameter());
    p.put("pid", n.getPID());
    long wait = 1;
    while (true) {
      try {
        host.emit("out", host.newMessage(p));
        return;
      } catch (Overloaded busy) {
        if (stopping) throw new TriggerDisabled("The node has stopped");
        Thread.sleep(wait * unitMillis);
        wait = Math.min(wait * 2, 30);
      }
    }
  }

  private void closeConnection() {
    Connection c = connection;
    connection = null;
    if (c != null) {
      try {
        c.close();
      } catch (SQLException | RuntimeException ignored) {
        // closing a lost connection
      }
    }
  }

  /** A channel name in double quotes, as PostgreSQL reads a quoted name. */
  static String quoted(String channel) {
    return "\"" + channel.replace("\"", "\"\"") + "\"";
  }
}
