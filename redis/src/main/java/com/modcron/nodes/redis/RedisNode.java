// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.redis;

import com.modcron.node.ConnectionLease;
import com.modcron.node.ConnectionNeed;
import com.modcron.node.ConnectionsFull;
import com.modcron.node.DraftView;
import com.modcron.node.Field;
import com.modcron.node.FieldKind;
import com.modcron.node.MemoryLease;
import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.NodeHost;
import com.modcron.node.NodeType;
import com.modcron.node.Outputs;
import com.modcron.node.Path;
import com.modcron.node.Problem;
import com.modcron.node.ProcessNode;
import com.modcron.node.ServiceView;
import com.modcron.node.TlsTrust;
import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;

/**
 * Redis: one operation on a Redis server (get, set, delete, incr, hash get and set, list push and
 * pop, publish, or a raw command) on a connection of its service's pool, with the result on the
 * message.
 *
 * <p>The rules it keeps:
 *
 * <ul>
 *   <li>The operation and the command are the node's, never the message's: a message only fills in
 *       keys and values. A raw command's name cannot be filled in, and the commands that change what
 *       a connection is (SUBSCRIBE, MULTI, SELECT, …) are refused, since connections are shared.
 *   <li>A command that may have reached the server is never sent again. A connection kept idle is
 *       checked with a PING first, so a connection that was cut is replaced before anything is sent.
 *   <li>A reply is whole or refused in words, never cut: one over Largest reply is not read past
 *       the limit and its connection is dropped. A list pop is guarded so that an element over the
 *       limit is refused <i>before</i> it is removed.
 * </ul>
 */
@NodeType(
    id = "redis",
    name = "Redis",
    shortName = "Redis",
    category = "databases",
    icon = "database",
    description =
        "Does one thing on a Redis server and puts the result on the message: get or set a value"
            + " (set with an expiry, and only if the key is new or exists), delete a key, add to a"
            + " number (incr), read or write a hash, push to or pop from a list, publish to a"
            + " channel, or send any other command with its arguments as a list. Keys, channels"
            + " and values are filled in from the message ({{payload.id}}); the operation and a"
            + " raw command's name are the node's own and never come from a message. A reply is"
            + " sent whole or not at all: one over Largest reply goes to the error output in"
            + " words. A command that may have reached the server is never sent again. Errors"
            + " go to the error output with the server's own words. In a test run get and hash get"
            + " read for real; everything else shows the command it would send and sends"
            + " nothing. Values are text (UTF-8): text as it is, anything else as JSON text;"
            + " read back as text, as JSON or as base64.")
public class RedisNode implements ProcessNode<RedisNode.Config> {

  public record Config(
      @Field(
              label = "Redis server",
              kind = FieldKind.SERVICE,
              serviceType = "redis",
              required = true,
              help = "The Redis server service to use.")
          String service,
      @Field(
              label = "Operation",
              kind = FieldKind.SELECT,
              options = {"get", "set", "delete", "incr", "hash-get", "hash-set", "list-push", "list-pop", "publish", "command"},
              defaultValue = "\"get\"",
              help =
                  "get: the text at a key. set: store a value at a key. delete: remove a key."
                      + " incr: add to the number at a key (a missing key counts as 0). hash-get:"
                      + " one field of a hash, or all of them. hash-set: write fields of a hash."
                      + " list-push: add a value at one end of a list. list-pop: take a value from"
                      + " one end of a list. publish: send a message to a channel (to Redis In"
                      + " nodes and any other subscriber). command: any other command.")
          String operation,
      @Field(
              label = "Key",
              required = true,
              templates = true,
              showWhen = "operation=get|set|delete|incr|hash-get|hash-set|list-push|list-pop",
              help =
                  "The key, for example user:{{payload.id}}. A value in {{…}} that the message does"
                      + " not have refuses the message: nothing is sent, never a key with a hole in"
                      + " it.")
          String key,
      @Field(
              label = "Channel",
              required = true,
              templates = true,
              showWhen = "operation=publish",
              help = "The channel to publish to, for example orders.{{payload.region}}.")
          String channel,
      @Field(
              label = "Hash field",
              templates = true,
              showWhen = "operation=hash-get|hash-set",
              help =
                  "hash-get: the field to read; empty reads every field, as an object. hash-set:"
                      + " the field to write with the value; empty writes every member of the"
                      + " object at Value (each member's value as text).")
          String hashField,
      @Field(
              label = "Value",
              kind = FieldKind.PATH,
              defaultValue = "\"payload\"",
              showWhen = "operation=set|hash-set|list-push|publish",
              help =
                  "Where the value is in the message. Text is stored as it is, any other value (a"
                      + " number, true, an object, a list) as its JSON text. Missing or null"
                      + " refuses the message (to remove a key, use delete).")
          String value,
      @Field(
              label = "Expires after (seconds)",
              kind = FieldKind.NUMBER,
              showWhen = "operation=set",
              help = "Empty or 0: the key stays until deleted. Otherwise the server removes it after this many seconds (1 to 31,536,000).")
          Integer expireSeconds,
      @Field(
              label = "Set only",
              kind = FieldKind.SELECT,
              options = {"always", "if-new", "if-exists"},
              defaultValue = "\"always\"",
              showWhen = "operation=set",
              help =
                  "always: store the value. if-new: only when the key does not exist yet (a lock, a"
                      + " first writer wins). if-exists: only when it does. The result is true when"
                      + " the value was stored and false when the condition was not met.")
          String setOnly,
      @Field(
              label = "Add",
              kind = FieldKind.NUMBER,
              defaultValue = "1",
              showWhen = "operation=incr",
              help = "How much to add to the number: a whole number, negative to subtract. The result is the new number.")
          Long add,
      @Field(
              label = "Push to",
              kind = FieldKind.SELECT,
              options = {"right", "left"},
              defaultValue = "\"right\"",
              showWhen = "operation=list-push",
              help = "The end of the list the value is added at. With right here and left in list-pop, the list is a queue. The result is the list's new length.")
          String pushTo,
      @Field(
              label = "Pop from",
              kind = FieldKind.SELECT,
              options = {"left", "right"},
              defaultValue = "\"left\"",
              showWhen = "operation=list-pop",
              help =
                  "The end of the list the value is taken from. The result is the value, or null when"
                      + " the list is empty. An element larger than Largest reply is refused before"
                      + " it is removed, so it stays in the list. This uses a small script (EVAL)"
                      + " on the server: the user needs permission for it.")
          String popFrom,
      @Field(
              label = "Command",
              required = true,
              showWhen = "operation=command",
              help =
                  "The command's name, one word, for example ZADD or EXPIRE. It is the node's own"
                      + " and is never filled in from the message. A command with a sub-command"
                      + " (CONFIG GET, XINFO STREAM) takes the sub-command as the first argument."
                      + " Commands that change what a shared connection is are refused (SUBSCRIBE,"
                      + " MULTI, WATCH, SELECT, AUTH, HELLO, CLIENT, MONITOR …), as is a blocking"
                      + " wait that is not worth a connection.")
          String command,
      @Field(
              label = "Arguments",
              kind = FieldKind.LIST,
              templates = true,
              showWhen = "operation=command",
              help =
                  "One argument for each line, in order. {{payload.x}} is filled in (text as it is,"
                      + " anything else as JSON text); a value the message does not have refuses the"
                      + " message. An argument is never split at spaces.")
          List<String> arguments,
      @Field(
              label = "Read as",
              kind = FieldKind.SELECT,
              options = {"text", "json", "base64"},
              defaultValue = "\"text\"",
              showWhen = "operation=get|hash-get|list-pop|command",
              help =
                  "How a value read from Redis goes into the message. text: as a string (a value"
                      + " that is not UTF-8 text is refused in words). json: the text is parsed as"
                      + " JSON. base64: any bytes, as base64 text.")
          String readAs,
      @Field(
              label = "Largest reply (KiB)",
              kind = FieldKind.NUMBER,
              defaultValue = "1024",
              showWhen = "operation=get|hash-get|list-pop|command",
              help =
                  "The most the server's reply may come to (1 to 16,384 KiB, as the protocol counts"
                      + " it). A reply larger than this is not read past the limit and goes to the"
                      + " error output in words, never cut short; its connection is closed. A key"
                      + " that holds more than a few MiB belongs in a file or a database.")
          Integer mostReplyKib,
      @Field(
              label = "Result path",
              kind = FieldKind.PATH,
              defaultValue = "\"payload\"",
              help = "Where the result goes on the message.")
          String resultPath,
      @Field(
              label = "Time limit (seconds)",
              kind = FieldKind.NUMBER,
              defaultValue = "10",
              help =
                  "How long one command may take, sending and reading together (1 to 300). Past it"
                      + " the connection is closed and the message goes to the error output; the"
                      + " command may or may not have taken effect, and it is not sent again.")
          Integer timeLimitSeconds) {}

  static final int DEFAULT_MOST_REPLY_KIB = 1024;
  static final int MOST_MOST_REPLY_KIB = 16 * 1024;
  static final int DEFAULT_TIME_LIMIT = 10;
  static final int MOST_TIME_LIMIT = 300;
  static final long MOST_EXPIRE = 31_536_000L;

  /** What a reply that is only a number or a word may come to. */
  static final long SMALL_REPLY = 4096;

  /** Commands that change what a shared connection is, or never end: refused as raw commands. */
  static final Set<String> REFUSED =
      Set.of(
          "SUBSCRIBE", "PSUBSCRIBE", "SSUBSCRIBE", "UNSUBSCRIBE", "PUNSUBSCRIBE", "SUNSUBSCRIBE", "MONITOR", "SYNC",
          "PSYNC", "MULTI", "EXEC", "DISCARD", "WATCH", "UNWATCH", "SELECT", "AUTH", "HELLO", "CLIENT", "RESET",
          "QUIT", "READONLY", "READWRITE", "ASKING", "REPLICAOF", "SLAVEOF", "BLPOP", "BRPOP", "BLMOVE",
          "BRPOPLPUSH", "BLMPOP", "BZPOPMIN", "BZPOPMAX", "BZMPOP", "WAIT", "WAITAOF",
          "SHUTDOWN", "DEBUG", "FAILOVER");

  private static final JsonNodeFactory F = JsonNodeFactory.instance;

  private volatile Settings settings;
  private volatile NodeError notUsable;
  private volatile String serviceName;
  private Pools.Link link;
  private volatile javax.net.ssl.SSLSocketFactory tlsFactory;
  private volatile ConnectionLease place;

  private enum Alarm { NONE, UNREACHABLE, NO_ROOM }

  private volatile Alarm alarm = Alarm.NONE;

  @Override
  public void start(NodeHost<Config> host) throws Exception {
    serviceName = host.config().service();
    try {
      Settings s = RedisService.of(host, serviceName);
      var tls = host.tlsSocketFactory(s.checksCertificate() ? TlsTrust.VERIFIED : TlsTrust.UNVERIFIED);
      tlsFactory = tls;
      // a test run opens no pool and takes no place in the server's connections share
      if (!host.simulating()) link = Pools.open(s, tls);
      settings = s;
    } catch (NodeError e) {
      notUsable = e; // each message is refused in these words
    }
  }

  @Override
  public void stop(NodeHost<Config> host) {
    ConnectionLease p = place;
    place = null;
    if (p != null) p.close();
    Pools.Link l = link;
    link = null;
    if (l != null) l.close();
  }

  @Override
  public boolean skipsTlsChecks(Config c, ServiceView services) {
    Settings s = RedisService.of(services, c.service());
    return s != null && s.skipTlsChecks() && s.usesTls();
  }

  @Override
  public List<ConnectionNeed> connections(Config c, ServiceView services) {
    Settings s = RedisService.of(services, c.service());
    return s == null ? List.of() : List.of(s.poolNeed());
  }

  // ------------------------------------------------------------------ the draft check

  @Override
  public List<Problem> validate(Config c, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    String op = op(c);
    if (!OPERATIONS.contains(op)) {
      problems.add(Problem.error("operation", "The operation is one of: " + String.join(", ", OPERATIONS) + "."));
      return problems;
    }
    boolean keyed = !op.equals("publish") && !op.equals("command");
    if (keyed) {
      if (blank(c.key())) problems.add(Problem.error("key", "Give the key."));
      else templateProblems("key", c.key(), problems);
    }
    if (op.equals("publish")) {
      if (blank(c.channel())) problems.add(Problem.error("channel", "Give the channel."));
      else templateProblems("channel", c.channel(), problems);
    }
    if (op.equals("hash-get") || op.equals("hash-set")) {
      if (!blank(c.hashField())) templateProblems("hashField", c.hashField(), problems);
    }
    if (op.equals("set") || op.equals("hash-set") || op.equals("list-push") || op.equals("publish")) {
      String v = valuePath(c);
      if (!Path.isValid(v)) problems.add(Problem.error("value", "This is not a path, such as payload."));
    }
    if (op.equals("set") && c.expireSeconds() != null && (c.expireSeconds() < 0 || c.expireSeconds() > MOST_EXPIRE))
      problems.add(Problem.error("expireSeconds", "Expires after is 1 to 31,536,000 seconds, or empty for never."));
    if (op.equals("set") && c.setOnly() != null && !Set.of("always", "if-new", "if-exists").contains(c.setOnly()))
      problems.add(Problem.error("setOnly", "Set only is always, if-new or if-exists."));
    if (op.equals("command")) {
      String name = c.command() == null ? "" : c.command().strip();
      if (name.isEmpty()) problems.add(Problem.error("command", "Give the command, for example ZADD."));
      else if (name.contains("{{"))
        problems.add(Problem.error("command", "The command is never filled in from the message: a message could then run any command. Fill in the arguments instead."));
      else if (name.chars().anyMatch(Character::isWhitespace))
        problems.add(Problem.error("command", "The command is one word. A sub-command (CONFIG GET) goes first in Arguments."));
      else if (REFUSED.contains(name.toUpperCase(Locale.ROOT)))
        problems.add(Problem.error("command", refusedWords(name)));
      List<String> args = c.arguments() == null ? List.of() : c.arguments();
      for (int i = 0; i < args.size(); i++) templateProblems("arguments[" + i + "]", args.get(i), problems);
    }
    if (c.resultPath() != null && !c.resultPath().isBlank() && !Path.isValid(c.resultPath().strip()))
      problems.add(Problem.error("resultPath", "This is not a path, such as payload."));
    if (c.mostReplyKib() != null && (c.mostReplyKib() < 1 || c.mostReplyKib() > MOST_MOST_REPLY_KIB))
      problems.add(Problem.error("mostReplyKib", "Largest reply is 1 to 16,384 KiB."));
    if (c.timeLimitSeconds() != null && (c.timeLimitSeconds() < 1 || c.timeLimitSeconds() > MOST_TIME_LIMIT))
      problems.add(Problem.error("timeLimitSeconds", "The time limit is 1 to 300 seconds."));
    return problems;
  }

  private static void templateProblems(String field, String template, List<Problem> problems) {
    if (template == null) return;
    if (unclosed(template)) {
      problems.add(Problem.error(field, "A {{ is not closed: write }} after the path, or \\{{ for the characters themselves."));
      return;
    }
    for (String p : Path.templatePaths(template))
      if (p.isEmpty() || !Path.isValid(p))
        problems.add(Problem.error(field, "'" + p + "' in {{…}} is not a path, such as payload.id."));
  }

  /** Whether a {{ (or {{{) in the text has no }} (or }}}) after it, as {@code Path.render} reads them. */
  private static boolean unclosed(String t) {
    int i = 0;
    while (i < t.length()) {
      if (t.startsWith("\\{{", i)) i += 3;
      else if (t.startsWith("{{{", i)) {
        int end = t.indexOf("}}}", i + 3);
        if (end < 0) return true;
        i = end + 3;
      } else if (t.startsWith("{{", i)) {
        int end = t.indexOf("}}", i + 2);
        if (end < 0) return true;
        i = end + 2;
      } else i++;
    }
    return false;
  }

  private static final List<String> OPERATIONS =
      List.of("get", "set", "delete", "incr", "hash-get", "hash-set", "list-push", "list-pop", "publish", "command");

  private static String refusedWords(String name) {
    String n = name.toUpperCase(Locale.ROOT);
    if (Set.of("SUBSCRIBE", "PSUBSCRIBE", "SSUBSCRIBE", "UNSUBSCRIBE", "PUNSUBSCRIBE", "SUNSUBSCRIBE").contains(n))
      return n + " is refused: a subscribed connection can do nothing else. Use Redis In to receive messages.";
    if (n.startsWith("B") || Set.of("WAIT", "WAITAOF").contains(n))
      return n + " is refused: it waits on the server, holding one of the service's shared connections, and a pop that is cut off by the time limit would lose its element. Use the non-blocking command and ask again.";
    return n + " is refused: it changes what a shared connection is (its database, user, mode or state), which the nodes using the service rely on.";
  }

  private static boolean blank(String s) {
    return s == null || s.isBlank();
  }

  private static String op(Config c) {
    return c.operation() == null || c.operation().isBlank() ? "get" : c.operation().strip();
  }

  private static String valuePath(Config c) {
    return blank(c.value()) ? "payload" : c.value().strip();
  }

  private static String resultPath(Config c) {
    return blank(c.resultPath()) ? "payload" : c.resultPath().strip();
  }

  private static int timeLimit(Config c) {
    Integer t = c.timeLimitSeconds();
    return t == null || t < 1 ? DEFAULT_TIME_LIMIT : Math.min(t, MOST_TIME_LIMIT);
  }

  private static long mostReply(Config c) {
    Integer k = c.mostReplyKib();
    return 1024L * (k == null || k < 1 ? DEFAULT_MOST_REPLY_KIB : Math.min(k, MOST_MOST_REPLY_KIB));
  }

  // ------------------------------------------------------------------ a message

  /** What to send, and how to read the answer. */
  private record Request(String operation, List<byte[]> args, boolean bigReply, String shown) {}

  @Override
  public Outputs onMessage(Message in, NodeHost<Config> host) throws Exception {
    if (notUsable != null) throw notUsable;
    Config c = host.config();
    Request req = request(c, in);
    if (host.simulating()) return simulate(in, host, c, req);
    takePlace(host, c);
    long limit = mostReply(c);
    boolean big = req.bigReply();
    // working memory for the raw reply, its text and the JSON built from it, before anything is read
    MemoryLease memory = big ? host.memory().reserve(limit * 4 + (64 << 10), Duration.ofSeconds(timeLimit(c))) : null;
    JsonNode result;
    boolean kept = false;
    try {
      Reply reply = send(host, c, req, big ? limit : SMALL_REPLY);
      result = result(c, req, reply);
      if (big && Cost.of(result) > limit * 3 + (64 << 10))
        throw tooBig(limit, -1, req.operation());
      kept = true;
    } finally {
      if (!kept && memory != null) memory.close();
    }
    return Outputs.to("out", in.withValueAt(resultPath(c), result));
  }

  /** One command on one connection from the pool: never sent again, whatever happens to it. */
  private Reply send(NodeHost<Config> host, Config c, Request req, long budget) throws NodeError {
    Wire wire = borrow(host);
    try {
      return wire.command(req.args(), budget, Duration.ofSeconds(timeLimit(c)));
    } catch (Resp.TooBig e) {
      throw tooBig(budget, e.announced, req.operation());
    } catch (Wire.Lost e) {
      throw new NodeError(
          "The connection to Redis was lost"
              + (e.sent
                  ? " while the command ran (" + e.getMessage() + "): it may or may not have taken effect, so it was not sent again."
                  : " before the command was sent (" + e.getMessage() + "): nothing was run."),
          e);
    } catch (IOException e) {
      throw new NodeError("The command failed: " + Why.of(e) + ". It was not sent again.", e);
    } finally {
      link.release(wire);
    }
  }

  private NodeError tooBig(long limit, long announced, String operation) {
    String size = (limit >> 10) + " KiB)" + (announced > 0 ? " (a value of " + String.format("%,d", announced) + " bytes)" : "");
    if (operation.equals("command"))
      // the command was sent and has run: only its reply was refused
      return new NodeError(
          "The reply is larger than Largest reply ("
              + size
              + ": it was not read past the limit and nothing was sent on. The command ran on the server; only its reply was too large to read, and its effect stands:"
              + " a command that removes what it returns (GETDEL, LPOP, RPOP, SPOP …) has removed it, and the value is not"
              + " handed back. The connection was closed. Raise Largest reply, or read first with a command that does not remove.");
    return new NodeError(
        "The reply is larger than Largest reply ("
            + size
            + ": it was not read past the limit and nothing was sent on. The connection was closed."
            + (operation.equals("list-pop") ? " (An element is never taken from the list while it is over the limit.)" : ""));
  }

  /** The reply as the result the operation promises. */
  private JsonNode result(Config c, Request req, Reply reply) throws NodeError {
    Values.ReadAs as = Values.ReadAs.of(c.readAs());
    String what = "The value";
    if (req.operation().equals("list-pop") && reply instanceof Reply.Failure f && f.text().startsWith("TOOBIG "))
      throw new NodeError(
          "The element at that end of the list is "
              + f.text().substring(7)
              + " bytes, more than Largest reply allows: it was not taken and stays in the list. Raise Largest reply, or remove it some other way.");
    switch (req.operation()) {
      case "set":
        if (reply instanceof Reply.Failure f) throw new NodeError(Failures.serverWords(f.text()));
        if (reply instanceof Reply.Bulk b && b.bytes() == null) return F.booleanNode(false);
        return F.booleanNode(true);
      case "hash-get":
        if (reply instanceof Reply.Items l && l.items() != null) return Values.pairs(l.items(), as, what);
        return Values.json(reply, as, what);
      default:
        return Values.json(reply, as, what);
    }
  }

  private static Request request(Config c, Message in) throws NodeError {
    String op = op(c);
    List<byte[]> a = new ArrayList<>();
    switch (op) {
      case "get":
        a.add(Wire.b("GET"));
        a.add(Wire.b(key(c, in)));
        return new Request(op, a, true, "GET");
      case "set":
        {
          String k = key(c, in);
          byte[] v = Values.valueAt(in, valuePath(c), "the value");
          a.add(Wire.b("SET"));
          a.add(Wire.b(k));
          a.add(v);
          if (c.expireSeconds() != null && c.expireSeconds() > 0) {
            if (c.expireSeconds() > MOST_EXPIRE) throw new NodeError("Expires after is at most 31,536,000 seconds.");
            a.add(Wire.b("EX"));
            a.add(Wire.b(Integer.toString(c.expireSeconds())));
          }
          if ("if-new".equals(c.setOnly())) a.add(Wire.b("NX"));
          else if ("if-exists".equals(c.setOnly())) a.add(Wire.b("XX"));
          return new Request(op, a, false, "SET");
        }
      case "delete":
        a.add(Wire.b("DEL"));
        a.add(Wire.b(key(c, in)));
        return new Request(op, a, false, "DEL");
      case "incr":
        a.add(Wire.b("INCRBY"));
        a.add(Wire.b(key(c, in)));
        a.add(Wire.b(Long.toString(c.add() == null ? 1 : c.add())));
        return new Request(op, a, false, "INCRBY");
      case "hash-get":
        {
          String k = key(c, in);
          String f = blank(c.hashField()) ? "" : Values.render(c.hashField(), in, "the hash field");
          if (f.isEmpty()) {
            a.add(Wire.b("HGETALL"));
            a.add(Wire.b(k));
            return new Request(op, a, true, "HGETALL");
          }
          a.add(Wire.b("HGET"));
          a.add(Wire.b(k));
          a.add(Wire.b(f));
          return new Request(op, a, true, "HGET");
        }
      case "hash-set":
        {
          String k = key(c, in);
          a.add(Wire.b("HSET"));
          a.add(Wire.b(k));
          if (!blank(c.hashField())) {
            a.add(Wire.b(Values.render(c.hashField(), in, "the hash field")));
            a.add(Values.valueAt(in, valuePath(c), "the value"));
          } else {
            JsonNode v;
            try {
              v = in.valueAt(valuePath(c));
            } catch (IllegalArgumentException e) {
              throw new NodeError("The path " + valuePath(c) + " cannot be read: " + Why.of(e));
            }
            if (v == null || !v.isObject() || v.isEmpty())
              throw new NodeError(
                  "With no Hash field, the message must hold a non-empty object at " + valuePath(c) + " to write as fields. Nothing was sent to Redis.");
            v.forEachEntry(
                (name, val) -> {
                  a.add(Wire.b(name));
                  a.add(val.isNull() ? new byte[0] : Values.bytes(val));
                });
          }
          return new Request(op, a, false, "HSET");
        }
      case "list-push":
        {
          String k = key(c, in);
          byte[] v = Values.valueAt(in, valuePath(c), "the value");
          a.add(Wire.b("left".equals(c.pushTo()) ? "LPUSH" : "RPUSH"));
          a.add(Wire.b(k));
          a.add(v);
          return new Request(op, a, false, "left".equals(c.pushTo()) ? "LPUSH" : "RPUSH");
        }
      case "list-pop":
        {
          String k = key(c, in);
          boolean left = !"right".equals(c.popFrom());
          // refuses an element over the limit before removing it: the check and the pop are one script
          a.add(Wire.b("EVAL"));
          a.add(Wire.b(POP_SCRIPT));
          a.add(Wire.b("1"));
          a.add(Wire.b(k));
          a.add(Wire.b(left ? "0" : "-1"));
          a.add(Wire.b(Long.toString(mostReply(c) - Resp.OVERHEAD)));
          a.add(Wire.b(left ? "LPOP" : "RPOP"));
          return new Request(op, a, true, left ? "LPOP" : "RPOP");
        }
      case "publish":
        {
          String ch = Values.render(c.channel(), in, "the channel");
          if (ch.isEmpty()) throw new NodeError("The channel is empty after filling in the message.");
          a.add(Wire.b("PUBLISH"));
          a.add(Wire.b(ch));
          a.add(Values.valueAt(in, valuePath(c), "the message to publish"));
          return new Request(op, a, false, "PUBLISH");
        }
      case "command":
        {
          String name = c.command() == null ? "" : c.command().strip();
          if (name.isEmpty()) throw new NodeError("The node has no Command.");
          if (REFUSED.contains(name.toUpperCase(Locale.ROOT))) throw new NodeError(refusedWords(name));
          a.add(Wire.b(name));
          List<String> args = c.arguments() == null ? List.of() : c.arguments();
          for (int i = 0; i < args.size(); i++) a.add(Wire.b(Values.render(args.get(i), in, "argument " + (i + 1))));
          return new Request(op, a, true, name.toUpperCase(Locale.ROOT));
        }
      default:
        throw new NodeError("The operation " + op + " is not one this node does.");
    }
  }

  /**
   * Takes the element at one end of a list only if it is no longer than the limit; an element
   * that is longer is refused with TOOBIG and stays in the list.
   */
  static final String POP_SCRIPT =
      "local v = redis.call('LINDEX', KEYS[1], ARGV[1]) "
          + "if v and #v > tonumber(ARGV[2]) then return redis.error_reply('TOOBIG ' .. #v) end "
          + "return redis.call(ARGV[3], KEYS[1])";

  private static String key(Config c, Message in) throws NodeError {
    String k = Values.render(c.key(), in, "the key");
    if (k.isEmpty()) throw new NodeError("The key is empty after filling in the message.");
    return k;
  }

  // ------------------------------------------------------------------ the pool and the alarm

  /** Takes this node's place in the server's connections share, waiting while there is no room. */
  private void takePlace(NodeHost<Config> host, Config c) throws NodeError {
    if (place != null) return;
    Instant end = host.now().plusSeconds(timeLimit(c));
    long wait = 1;
    while (true) {
      try {
        place = host.connections().open(settings.poolNeed());
        if (alarm == Alarm.NO_ROOM) {
          alarm = Alarm.NONE;
          host.clearAlarm();
        }
        return;
      } catch (ConnectionsFull e) {
        if (alarm != Alarm.NO_ROOM) {
          alarm = Alarm.NO_ROOM;
          host.alarm("No room for this node's Redis connections: " + Why.of(e) + " Trying again with each message.");
        }
        if (!host.now().plusSeconds(wait).isBefore(end)) throw new NodeError("Not run: " + Why.of(e), e);
        host.sleep(Duration.ofSeconds(wait));
        wait = Math.min(wait * 2, 30);
      }
    }
  }

  /** A connection of the pool; a server that cannot be reached raises the alarm. */
  private Wire borrow(NodeHost<Config> host) throws NodeError {
    try {
      Wire w = link.borrow();
      if (alarm == Alarm.UNREACHABLE) {
        alarm = Alarm.NONE;
        host.clearAlarm();
        host.log().info("Connected to the Redis server of service " + serviceName + " again.");
      }
      return w;
    } catch (Pools.Full e) {
      throw new NodeError(
          "Not run: no connection of service "
              + serviceName
              + " came free within "
              + Pools.waitSeconds
              + " s: all "
              + settings.mostConnections()
              + " are in use (raise Most connections in the service, or send fewer messages at once).",
          e);
    } catch (IOException e) {
      String words = "Cannot reach the Redis server of service " + serviceName + ": " + Failures.connectCause(e) + ".";
      alarm = Alarm.UNREACHABLE;
      host.alarm(words + " Each message tries again.");
      throw new NodeError("Not run: " + words, e);
    }
  }

  // ------------------------------------------------------------------ a test run

  /**
   * A test run: get and hash get read for real, on one connection of their own outside the pool,
   * closed at once; every other operation shows the command it would send and sends nothing.
   */
  private Outputs simulate(Message in, NodeHost<Config> host, Config c, Request req) throws Exception {
    String op = req.operation();
    if (!op.equals("get") && !op.equals("hash-get")) {
      ObjectNode shown = F.objectNode();
      shown.put(
          "simulated",
          "Not run in a test run: only get and hash-get run, for real. This is the command that would be sent.");
      shown.put("command", req.shown());
      var args = shown.putArray("arguments");
      if (op.equals("list-pop")) {
        // the script that guards the pop is not what an operator means: the key, and what the pop is
        args.add(describe(op, 3, req.args().get(3)));
        shown.put("note", "The element is taken only if it is no larger than Largest reply; otherwise it stays in the list.");
      } else {
        for (int i = 1; i < req.args().size(); i++) args.add(describe(op, i, req.args().get(i)));
      }
      host.log().info("Simulated: would send " + req.shown() + "; nothing was sent.");
      return Outputs.to("out", in.withValueAt(resultPath(c), shown));
    }
    long limit = mostReply(c);
    MemoryLease memory = host.memory().reserve(limit * 4 + (64 << 10), Duration.ofSeconds(timeLimit(c)));
    Wire wire;
    try {
      wire = Wire.open(settings, tlsFactory);
    } catch (IOException e) {
      memory.close();
      throw new NodeError("Not run: Cannot reach the Redis server of service " + serviceName + ": " + Failures.connectCause(e) + ".", e);
    }
    try {
      Reply reply = wire.command(req.args(), limit, Duration.ofSeconds(timeLimit(c)));
      JsonNode result = result(c, req, reply);
      host.log().info("Simulated: ran " + req.shown() + " for real (it only reads).");
      return Outputs.to("out", in.withValueAt(resultPath(c), result));
    } catch (Resp.TooBig e) {
      memory.close();
      throw tooBig(limit, e.announced, op);
    } catch (IOException e) {
      memory.close();
      throw new NodeError("The command failed: " + Why.of(e) + ".", e);
    } finally {
      wire.close();
    }
  }

  /** An argument in the test run's display: text as text; long values cut for the display only. */
  private static String describe(String op, int index, byte[] arg) {
    String t = new String(arg, java.nio.charset.StandardCharsets.UTF_8);
    return t.length() > 200 ? t.substring(0, 200) + "… (" + arg.length + " bytes)" : t;
  }
}
