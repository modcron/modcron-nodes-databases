// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.redis;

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
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;

/**
 * Redis In: subscribes to channels and patterns on a connection of its own, outside the service's
 * pool, and sends a message for each message published. When the connection is lost or cannot be
 * made it tries again after 1, 2, 4 … up to 60 seconds, with an alarm meanwhile. Redis keeps no
 * message for a subscriber that is away, so those published meanwhile are lost, and the help says
 * so. A message larger than Largest message is read and thrown away without being held, and said so
 * in the node's log.
 */
@NodeType(
    id = "redis-in",
    name = "Redis In",
    shortName = "Redis In",
    category = "databases",
    icon = "database",
    outputs = {"out"},
    description =
        "Subscribes to Redis channels and patterns (SUBSCRIBE, PSUBSCRIBE) and sends a message for"
            + " each message published: {channel, pattern, payload}, pattern null for a channel"
            + " that was named exactly. It keeps a connection of its own to the server, outside"
            + " the service's pool. When that connection is lost it connects again after 1, 2, 4 …"
            + " up to 60 seconds, with an alarm meanwhile. Redis keeps nothing for a subscriber"
            + " that is away: messages published while the node is not connected (the server"
            + " restarting, the network down, the node disabled or the server stopped) are lost,"
            + " and so are those a busy flow made it wait for if Redis then drops a subscriber"
            + " that falls too far behind. For messages that must not be missed, keep them in a"
            + " list and take them with the Redis node (list-pop), using the publication only as"
            + " a signal. A message over Largest message is skipped, with a line in the node's"
            + " log.")
public class RedisIn implements TriggerNode<RedisIn.Config> {

  public record Config(
      @Field(
              label = "Redis server",
              kind = FieldKind.SERVICE,
              serviceType = "redis",
              required = true,
              help = "The Redis server service to subscribe on.")
          String service,
      @Field(
              label = "Channels",
              kind = FieldKind.LIST,
              help = "The channels to subscribe to, one for each line, named exactly (case matters).")
          List<String> channels,
      @Field(
              label = "Patterns",
              kind = FieldKind.LIST,
              help =
                  "Patterns of channel names, one for each line: * any characters, ? one character,"
                      + " [ae] one of them. orders.* receives orders.eu and orders.us. Give channels,"
                      + " patterns or both. A message that matches a channel and a pattern, or two"
                      + " patterns, arrives once for each.")
          List<String> patterns,
      @Field(
              label = "Read as",
              kind = FieldKind.SELECT,
              options = {"text", "json", "base64"},
              defaultValue = "\"text\"",
              help =
                  "How the published message goes into payload. text: a string. json: the text is"
                      + " parsed as JSON (a message that is not JSON is skipped, with a line in the"
                      + " log). base64: any bytes, as base64 text.")
          String readAs,
      @Field(
              label = "Largest message (KiB)",
              kind = FieldKind.NUMBER,
              defaultValue = "1024",
              help =
                  "The most one published message may be (1 to 16,384 KiB). A larger one is read"
                      + " past without being kept and skipped, with a line in the node's log.")
          Integer mostMessageKib) {}

  static final int DEFAULT_MOST_MESSAGE_KIB = 1024;
  static final int MOST_MOST_MESSAGE_KIB = 16 * 1024;

  /** The longest wait between two tries, in seconds. */
  static final int MOST_BACKOFF_SECONDS = 60;

  /** How long it waits for a message before checking that the connection still answers. */
  static final int QUIET_SECONDS = 30;

  /** Milliseconds in a second of waiting: tests make it shorter. */
  static volatile long unitMillis = 1000;

  private static final JsonNodeFactory F = JsonNodeFactory.instance;

  private volatile boolean stopping;
  private volatile Thread listener;
  private volatile Wire wire;
  private volatile ConnectionLease place;
  private volatile javax.net.ssl.SSLSocketFactory tls;

  @Override
  public void start(TriggerHost<Config> host) throws Exception {
    Config c = host.config();
    Settings s = RedisService.of(host, c.service());
    String problem = subscriptionsProblem(c);
    if (problem != null) throw new NodeError(problem);
    tls = host.tlsSocketFactory(s.checksCertificate() ? TlsTrust.VERIFIED : TlsTrust.UNVERIFIED);
    ConnectionNeed need = s.subscribeNeed(String.join("\n", channels(c)) + "\u0000" + String.join("\n", patterns(c)));
    String name = c.service().strip();
    listener = Thread.ofVirtual().name("redis-in-" + host.node().id()).start(() -> listen(host, s, need, name));
  }

  @Override
  public void stop(TriggerHost<Config> host) {
    stopping = true;
    Thread t = listener;
    if (t != null) t.interrupt();
    closeWire();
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
  }

  @Override
  public boolean skipsTlsChecks(Config c, ServiceView services) {
    Settings s = RedisService.of(services, c.service());
    return s != null && s.skipTlsChecks() && s.usesTls();
  }

  @Override
  public List<ConnectionNeed> connections(Config c, ServiceView services) {
    Settings s = RedisService.of(services, c.service());
    if (s == null || subscriptionsProblem(c) != null) return List.of();
    return List.of(s.subscribeNeed(String.join("\n", channels(c)) + "\u0000" + String.join("\n", patterns(c))));
  }

  @Override
  public List<Problem> validate(Config c, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    String p = subscriptionsProblem(c);
    if (p != null) problems.add(Problem.error("channels", p));
    if (c.mostMessageKib() != null && (c.mostMessageKib() < 1 || c.mostMessageKib() > MOST_MOST_MESSAGE_KIB))
      problems.add(Problem.error("mostMessageKib", "Largest message is 1 to 16,384 KiB."));
    return problems;
  }

  private static List<String> channels(Config c) {
    return clean(c.channels());
  }

  private static List<String> patterns(Config c) {
    return clean(c.patterns());
  }

  private static List<String> clean(List<String> l) {
    List<String> out = new ArrayList<>();
    if (l != null)
      for (String s : l) if (s != null && !s.isEmpty()) out.add(s);
    return out;
  }

  static String subscriptionsProblem(Config c) {
    if (channels(c).isEmpty() && patterns(c).isEmpty()) return "Give at least one channel or pattern to subscribe to.";
    for (String s : concat(channels(c), patterns(c)))
      if (s.indexOf('\0') >= 0) return "A channel's name cannot hold a NUL character.";
    return null;
  }

  private static List<String> concat(List<String> a, List<String> b) {
    List<String> out = new ArrayList<>(a);
    out.addAll(b);
    return out;
  }

  private static long mostMessage(Config c) {
    Integer k = c.mostMessageKib();
    return 1024L * (k == null || k < 1 ? DEFAULT_MOST_MESSAGE_KIB : Math.min(k, MOST_MOST_MESSAGE_KIB));
  }

  // ------------------------------------------------------------------ the listener's own thread

  /** Connects, subscribes and emits until the node stops; tries again after a lost connection. */
  private void listen(TriggerHost<Config> host, Settings s, ConnectionNeed need, String service) {
    Config c = host.config();
    int backoff = 1;
    boolean alarmUp = false;
    boolean subscribedBefore = false;
    while (!stopping) {
      String trouble;
      try {
        if (place == null) place = host.connections().open(need);
        Wire w = Wire.open(s, tls);
        wire = w;
        if (stopping) break;
        subscribe(w, c);
        if (alarmUp) {
          host.clearAlarm();
          alarmUp = false;
        }
        host.log().info(
            (subscribedBefore ? "Subscribed again" : "Subscribed")
                + " ("
                + channels(c).size()
                + " channels, "
                + patterns(c).size()
                + " patterns)"
                + (subscribedBefore ? "; messages published while it was not connected are lost." : "."));
        subscribedBefore = true;
        backoff = 1;
        receive(host, w, c);
        trouble = "the connection was closed";
      } catch (ConnectionsFull e) {
        trouble = "no room in the server's memory for connections: " + Why.of(e);
      } catch (IOException e) {
        if (stopping) break;
        trouble =
            e instanceof Wire.Lost || e instanceof Resp.TooBig
                ? "the connection was lost (" + Why.of(e) + ")"
                : e instanceof Refusal
                    ? e.getMessage()
                    : "cannot reach the Redis server of service " + service + ": " + Failures.connectCause(e);
      } catch (TriggerDisabled | InterruptedException e) {
        break; // stopped, or the engine has moved on from this instance
      } catch (RuntimeException e) {
        if (stopping) break;
        host.fail(e);
        break;
      } finally {
        closeWire();
      }
      if (stopping) break;
      host.log().warn("Not subscribed: " + trouble + ". Trying again in " + backoff + " s.");
      try {
        host.alarm("Not subscribed: " + trouble + ". Trying again; messages published meanwhile are lost.");
        alarmUp = true;
        // 20 % earlier or later at random, so subscribers refused together spread out
        long wait = (long) (backoff * unitMillis * (0.8 + 0.4 * ThreadLocalRandom.current().nextDouble()));
        Thread.sleep(wait);
      } catch (TriggerDisabled | InterruptedException e) {
        break;
      }
      backoff = Math.min(backoff * 2, MOST_BACKOFF_SECONDS);
    }
  }

  /** The server refused the subscription (its words). */
  private static final class Refusal extends IOException {
    private static final long serialVersionUID = 1L;

    Refusal(String what) {
      super(what);
    }
  }

  private void subscribe(Wire w, Config c) throws IOException {
    Duration limit = Duration.ofSeconds(Wire.connectSeconds);
    int expected = 0;
    if (!channels(c).isEmpty()) {
      List<byte[]> cmd = new ArrayList<>();
      cmd.add(Wire.b("SUBSCRIBE"));
      for (String s : channels(c)) cmd.add(Wire.b(s));
      w.send(cmd, limit);
      expected += channels(c).size();
    }
    if (!patterns(c).isEmpty()) {
      List<byte[]> cmd = new ArrayList<>();
      cmd.add(Wire.b("PSUBSCRIBE"));
      for (String s : patterns(c)) cmd.add(Wire.b(s));
      w.send(cmd, limit);
      expected += patterns(c).size();
    }
    // one confirmation for each channel and pattern
    for (int i = 0; i < expected; i++) {
      Reply r = w.next(limit, 64 << 10);
      if (r == null) throw new Wire.Lost("the server did not confirm the subscription within " + limit.toSeconds() + " s", true, null);
      if (r instanceof Reply.Failure f)
        throw new Refusal("the server refused the subscription: " + Failures.serverWords(f.text()));
    }
  }

  /**
   * Emits each message as it comes; when none comes for a while, checks that the connection still
   * answers (a PING, whose answer must come before the next quiet time ends). Returns never while
   * the connection is sound; throws when it fails.
   */
  private void receive(TriggerHost<Config> host, Wire w, Config c) throws IOException, InterruptedException {
    long most = mostMessage(c);
    Values.ReadAs as = Values.ReadAs.of(c.readAs());
    w.reader().skipBulksOver(most);
    long heardAt = System.nanoTime();
    long quiet = (long) (QUIET_SECONDS * unitMillis);
    while (!stopping) {
      Reply r = w.next(Duration.ofMillis(quiet), most + (64 << 10));
      if (r == null) {
        if (System.nanoTime() - heardAt > 2 * quiet * 1_000_000L)
          throw new Wire.Lost("the server has not answered a PING for " + (2 * QUIET_SECONDS) + " s", true, null);
        w.send(List.of(Wire.b("PING")), Duration.ofSeconds(Wire.connectSeconds));
        continue;
      }
      heardAt = System.nanoTime();
      handle(host, r, as);
    }
  }

  private void handle(TriggerHost<Config> host, Reply r, Values.ReadAs as) throws InterruptedException {
    if (!(r instanceof Reply.Items l) || l.items() == null || l.items().size() < 3) return; // a pong, a confirmation
    String kind = text(l.items().get(0));
    String pattern = null;
    String channel;
    Reply body;
    if ("message".equals(kind)) {
      channel = text(l.items().get(1));
      body = l.items().get(2);
    } else if ("pmessage".equals(kind) && l.items().size() >= 4) {
      pattern = text(l.items().get(1));
      channel = text(l.items().get(2));
      body = l.items().get(3);
    } else {
      return;
    }
    if (body instanceof Reply.Skipped k) {
      host.log().warn("Skipped a message of " + String.format("%,d", k.length()) + " bytes on channel " + shown(channel) + ": it is over Largest message.");
      return;
    }
    JsonNode payload;
    try {
      payload = Values.read(body instanceof Reply.Bulk b ? b.bytes() : null, as, "A message on channel " + shown(channel));
    } catch (NodeError e) {
      host.log().warn("Skipped a message: " + e.getMessage());
      return;
    }
    ObjectNode p = F.objectNode();
    p.put("channel", channel);
    if (pattern == null) p.putNull("pattern");
    else p.put("pattern", pattern);
    p.set("payload", payload);
    emit(host, p);
  }

  private static String text(Reply r) {
    return r instanceof Reply.Bulk b && b.bytes() != null ? new String(b.bytes(), java.nio.charset.StandardCharsets.UTF_8) : "";
  }

  /** A channel name for a log line: short, and no control characters. */
  private static String shown(String channel) {
    String t = channel.length() > 80 ? channel.substring(0, 80) + "…" : channel;
    return t.replaceAll("\\p{Cntrl}", "?");
  }

  /** Emits one message; while the flow is busy, it waits and tries again, holding the rest. */
  private void emit(TriggerHost<Config> host, ObjectNode p) throws InterruptedException {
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

  private void closeWire() {
    Wire w = wire;
    wire = null;
    if (w != null) w.close();
  }
}
