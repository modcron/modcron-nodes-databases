// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.mongodb;

import com.modcron.node.ConnectionLease;
import com.modcron.node.ConnectionNeed;
import com.modcron.node.ConnectionsFull;
import com.modcron.node.DraftView;
import com.modcron.node.Field;
import com.modcron.node.FieldKind;
import com.modcron.node.MemoryLease;
import com.modcron.node.NodeError;
import com.modcron.node.NodeType;
import com.modcron.node.Overloaded;
import com.modcron.node.Problem;
import com.modcron.node.ServiceView;
import com.modcron.node.TlsTrust;
import com.modcron.node.TriggerDisabled;
import com.modcron.node.TriggerHost;
import com.modcron.node.TriggerNode;
import com.mongodb.MongoCommandException;
import com.mongodb.client.MongoChangeStreamCursor;
import com.mongodb.client.MongoClient;
import com.mongodb.client.model.changestream.FullDocument;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import org.bson.BsonDocument;
import org.bson.BsonString;
import org.bson.RawBsonDocument;
import tools.jackson.databind.JsonNode;

/**
 * MongoDB In: a change stream on one collection, a message for each change. A change stream needs a
 * replica set (a one-node replica set will do) or a sharded cluster. The stream's position (its
 * resume token) is saved in the plugin's data folder after each change the flow has taken, so a
 * restart, an upgrade or a lost connection goes on from there. When the server no longer has that
 * position (its change log has moved past it), the node goes on from now, says so in words, and
 * the changes in between are missed.
 */
@NodeType(
    id = "mongodb-in",
    name = "MongoDB In",
    shortName = "MongoDB In",
    category = "databases",
    icon = "database",
    outputs = {"out"},
    description =
        "Watches a MongoDB collection with a change stream and sends a message for each change:"
            + " {operationType, ns: {db, coll}, documentKey, fullDocument, updateDescription, clusterTime}, with"
            + " types as Extended JSON. MongoDB must be a replica set (a one-node replica set is enough) or a"
            + " sharded cluster: a standalone server has no change streams, and the node says so in an alarm."
            + " The node keeps a client of its own. Its place in the stream is saved after each change the flow"
            + " has taken and kept across restarts and upgrades of the plugin: it goes on from there, so a change"
            + " is sent at least once (one may be sent twice if the server stops between sending and saving). The"
            + " first time, it starts from now. If the server's change log no longer reaches back to the saved"
            + " place, it goes on from now, with an alarm, and the changes in between are missed. While the"
            + " node is not connected, changes wait in the server's change log (as long as it holds them). When"
            + " the flow is busy, a change waits and the ones after it wait in the server.")
public class MongodbIn implements TriggerNode<MongodbIn.Config> {

  public record Config(
      @Field(
              label = "Database",
              kind = FieldKind.SERVICE,
              serviceType = "mongodb",
              required = true,
              help = "The MongoDB service to watch. It must be a replica set or a sharded cluster.")
          String service,
      @Field(label = "Collection", required = true, help = "The collection to watch, for example orders.")
          String collection,
      @Field(
              label = "Changes",
              kind = FieldKind.MULTISELECT,
              options = {"insert", "update", "replace", "delete"},
              defaultValue = "[\"insert\", \"update\", \"replace\", \"delete\"]",
              help = "Which kinds of change to send a message for.")
          List<String> changes,
      @Field(
              label = "Full document",
              kind = FieldKind.SELECT,
              options = {"lookup", "none"},
              defaultValue = "\"lookup\"",
              help =
                  "lookup (the default): an update also carries the document as it is when the server looks"
                      + " it up (it may be newer than the update, or missing if it was deleted since). none:"
                      + " only what changed (updateDescription). An insert or replace always has the document."
                      + " A document over about 4 MiB is left out, and the message says so.")
          String fullDocument,
      @Field(
              label = "Filter",
              kind = FieldKind.CODE,
              language = "json",
              help =
                  "Optional: only changes matching this, as Extended JSON on the change event, for example"
                      + " {\"fullDocument.status\": \"paid\"} ($match). It is the node's own and is never"
                      + " filled in from a message. $where is refused.")
          String filter) {}

  /** The longest wait between two tries, in seconds. */
  static final int MOST_BACKOFF_SECONDS = 60;

  /** How long the server holds a request for a change before answering with none. */
  static final int AWAIT_SECONDS = 5;

  /** A change larger than this (as BSON) has its document left out. */
  static final long MOST_EVENT_BYTES = 4L << 20;

  /** Milliseconds in a second of waiting: tests make it shorter. */
  static volatile long unitMillis = 1000;

  private volatile boolean stopping;
  private volatile Thread listener;
  private volatile MongoChangeStreamCursor<RawBsonDocument> cursor;
  private volatile ConnectionLease place;
  private volatile Clients.Link link;

  @Override
  public void start(TriggerHost<Config> host) throws Exception {
    Config c = host.config();
    Settings s = MongodbService.of(host, c.service());
    String collection = c.collection() == null ? "" : c.collection().strip();
    String problem = collectionProblem(collection);
    if (problem != null) throw new NodeError(problem);
    BsonDocument filter = filter(c);
    var tls = s.usesTls() ? host.tlsSocketFactory(s.checksCertificate() ? TlsTrust.VERIFIED : TlsTrust.UNVERIFIED) : null;
    ResumePosition position =
        new ResumePosition(host.pluginData(), host.node().id(), s.database(), collection, filter == null ? "" : filter.toJson(), operations(c).toString() + fullDocument(c));
    ConnectionNeed need = s.watchNeed(collection);
    String name = c.service().strip();
    listener = Thread.ofVirtual().name("mongodb-in-" + host.node().id()).start(() -> watch(host, s, tls, need, name, collection, filter, position));
  }

  @Override
  public void stop(TriggerHost<Config> host) {
    stopping = true;
    Thread t = listener;
    if (t != null) t.interrupt();
    closeCursor();
    if (t != null) {
      try {
        t.join(10_000);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
    Clients.Link l = link;
    link = null;
    if (l != null) l.close();
    ConnectionLease p = place;
    place = null;
    if (p != null) p.close();
  }

  @Override
  public boolean skipsTlsChecks(Config c, ServiceView services) {
    Settings s = MongodbService.of(services, c.service());
    return s != null && s.skipTlsChecks() && s.usesTls();
  }

  @Override
  public List<ConnectionNeed> connections(Config c, ServiceView services) {
    Settings s = MongodbService.of(services, c.service());
    if (s == null || c.collection() == null || collectionProblem(c.collection().strip()) != null) return List.of();
    return List.of(s.watchNeed(c.collection().strip()));
  }

  @Override
  public List<Problem> validate(Config c, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    String p = collectionProblem(c.collection() == null ? "" : c.collection().strip());
    if (p != null) problems.add(Problem.error("collection", p));
    if (c.changes() != null && c.changes().isEmpty()) problems.add(Problem.error("changes", "Choose at least one kind of change."));
    String f = c.filter();
    if (f != null && !f.isBlank()) {
      if (f.contains("{{")) problems.add(Problem.error("filter", "{{…}} is not filled in: the filter is the node's own."));
      else
        try {
          BsonDocument d = Bsons.document(f, "The filter");
          String bad = Bsons.forbidden(d, true);
          if (bad != null) problems.add(Problem.error("filter", bad + " is refused."));
          java.util.Set<String> params = new java.util.HashSet<>();
          Bsons.params(d, params);
          if (!params.isEmpty()) problems.add(Problem.error("filter", "{\"$param\"} is not available here: the filter is fixed."));
        } catch (NodeError e) {
          problems.add(Problem.error("filter", e.getMessage()));
        }
    }
    return problems;
  }

  static String collectionProblem(String name) {
    if (name.isBlank()) return "Give the collection to watch.";
    return MongodbNode.collectionProblem(name);
  }

  private static BsonDocument filter(Config c) throws NodeError {
    if (c.filter() == null || c.filter().isBlank()) return null;
    BsonDocument d = Bsons.document(c.filter(), "The filter");
    String bad = Bsons.forbidden(d, true);
    if (bad != null) throw new NodeError("The filter's " + bad + " is refused.");
    return d.isEmpty() ? null : d;
  }

  private static List<String> operations(Config c) {
    return c.changes() == null ? List.of("insert", "update", "replace", "delete") : c.changes();
  }

  private static String fullDocument(Config c) {
    return "none".equals(c.fullDocument()) ? "none" : "lookup";
  }

  // ------------------------------------------------------------------ the listener's own thread

  private void watch(TriggerHost<Config> host, Settings s, javax.net.ssl.SSLSocketFactory tls, ConnectionNeed need, String service, String collection, BsonDocument filter, ResumePosition position) {
    int backoff = 1;
    boolean alarmUp = false;
    boolean lostPlace = false;
    boolean watchedBefore = false;
    Config c = host.config();
    while (!stopping) {
      String trouble;
      try {
        if (place == null) place = host.connections().open(need);
        if (link == null) link = Clients.open(s, tls, "watch:" + collection, 2, 3 * AWAIT_SECONDS + 60);
        MongoClient client = link.client();
        BsonDocument token = position.read();
        var stream =
            client.getDatabase(s.database()).getCollection(collection, RawBsonDocument.class).watch(pipeline(c, filter))
                .fullDocument("none".equals(c.fullDocument()) ? FullDocument.DEFAULT : FullDocument.UPDATE_LOOKUP)
                .maxAwaitTime(AWAIT_SECONDS, TimeUnit.SECONDS);
        if (token != null) stream = stream.resumeAfter(token);
        MongoChangeStreamCursor<RawBsonDocument> cur = (MongoChangeStreamCursor<RawBsonDocument>) stream.withDocumentClass(RawBsonDocument.class).cursor();
        cursor = cur;
        if (stopping) break;
        if (alarmUp && !lostPlace) {
          host.clearAlarm();
          alarmUp = false;
        }
        host.log().info((watchedBefore ? "Watching again " : "Watching ") + collection + (token != null ? " from its saved place." : " from now."));
        watchedBefore = true;
        backoff = 1;
        BsonDocument saved = token;
        long lastSave = System.nanoTime();
        while (!stopping) {
          RawBsonDocument event = cur.tryNext();
          if (event == null) {
            BsonDocument t = cur.getResumeToken();
            if (t != null && !t.equals(saved) && System.nanoTime() - lastSave > 10_000_000_000L) {
              if (position.write(t)) saved = t;
              lastSave = System.nanoTime();
            }
            continue;
          }
          emit(host, event);
          if (lostPlace && alarmUp) {
            host.clearAlarm();
            alarmUp = false;
            lostPlace = false;
          }
          BsonDocument t = cur.getResumeToken();
          if (t != null && position.write(t)) saved = t;
          lastSave = System.nanoTime();
        }
        trouble = "the stream was closed";
      } catch (ConnectionsFull e) {
        trouble = "no room in the server's memory for connections: " + Why.of(e);
      } catch (MongoCommandException e) {
        if (stopping) break;
        if (lostPosition(e) && position.read() != null) {
          // the server no longer has the saved place (its change log has moved past it, or it is no token of it)
          java.time.Instant since = position.savedAt();
          String gap = since == null ? "changes made while it was away are missed" : "changes since " + java.time.format.DateTimeFormatter.ofPattern("HH:mm").withZone(java.time.ZoneOffset.UTC).format(since) + " UTC may have been missed";
          position.clear();
          host.log().warn("The server no longer has the saved place in the change stream of " + collection + "; going on from now. Changes made while the node was away are missed (" + gap + ").");
          host.alarm("Went on from now in the change stream of " + collection + ": the server no longer had the node's saved place, so " + gap + ".");
          alarmUp = true;
          lostPlace = true;
          continue;
        }
        trouble = troubleWords(e, service, s);
      } catch (TriggerDisabled | InterruptedException e) {
        break; // stopped, or the engine has moved on from this instance
      } catch (NodeError e) {
        if (stopping) break;
        trouble = e.getMessage();
      } catch (RuntimeException e) {
        if (stopping) break;
        trouble = troubleWords(e, service, s);
      } finally {
        closeCursor();
      }
      if (stopping) break;
      host.log().warn("Not watching " + collection + ": " + trouble + (trouble.endsWith(".") ? "" : ".") + " Trying again in " + backoff + " s.");
      try {
        host.alarm("Not watching " + collection + ": " + trouble + (trouble.endsWith(".") ? "" : ".") + " Trying again; changes wait in the server's change log.");
        alarmUp = true;
        lostPlace = false;
        long wait = (long) (backoff * unitMillis * (0.8 + 0.4 * ThreadLocalRandom.current().nextDouble()));
        Thread.sleep(wait);
      } catch (TriggerDisabled | InterruptedException e) {
        break;
      }
      backoff = Math.min(backoff * 2, MOST_BACKOFF_SECONDS);
    }
  }

  private String troubleWords(RuntimeException e, String service, Settings s) {
    Throwable t = link == null ? null : link.lastTrouble();
    String cause = Failures.connectCause(e, t);
    if (cause != null) return "cannot reach the database of service " + service + ": " + cause + ".";
    int code = Failures.code(e);
    if (code == 40573 || code == 40324 || (e.getMessage() != null && e.getMessage().contains("only supported on replica sets")))
      return "the database is not a replica set or sharded cluster, which change streams need (a standalone server has none).";
    if (Failures.notSent(e, t)) return "no server of service " + service + " could be used within " + Settings.WAIT_SECONDS + " s.";
    if (code == 13) return "the user may not watch this collection: " + Failures.words(e, s);
    return Failures.words(e, s);
  }

  /** The server no longer has the place in its change log, or does not know the token. */
  private static boolean lostPosition(MongoCommandException e) {
    int code = e.getErrorCode();
    // 286 history lost, 280 the token's change is not there, 260/40585 the stream cannot resume, 40647 to 40649 and
    // 50811 a token that is none of the server's
    return code == 286 || code == 280 || code == 260 || code == 40585 || (code >= 40647 && code <= 40649) || code == 50811
        || (e.getErrorMessage() != null && e.getErrorMessage().contains("resume token"));
  }

  private static List<BsonDocument> pipeline(Config c, BsonDocument filter) {
    List<BsonDocument> stages = new ArrayList<>();
    List<String> ops = operations(c);
    if (ops.size() < 4) {
      org.bson.BsonArray a = new org.bson.BsonArray();
      for (String o : ops) a.add(new BsonString(o));
      stages.add(new BsonDocument("$match", new BsonDocument("operationType", new BsonDocument("$in", a))));
    }
    if (filter != null) stages.add(new BsonDocument("$match", filter));
    return stages;
  }

  /** Emits one change; while the flow is busy, it waits and tries again, holding the rest. */
  private void emit(TriggerHost<Config> host, RawBsonDocument event) throws InterruptedException {
    String omitted = null;
    long size = event.getByteBuffer().remaining();
    boolean leaveOut = size > MOST_EVENT_BYTES && event.containsKey("fullDocument");
    if (leaveOut) omitted = "The document is over about 4 MiB: it is left out of this message.";
    // the resume token (_id) stays with the node: a message has no use for it
    BsonDocument d = new BsonDocument();
    for (var e : event.entrySet()) {
      if (e.getKey().equals("_id") || (leaveOut && e.getKey().equals("fullDocument"))) continue;
      d.put(e.getKey(), e.getValue());
    }
    long reserve = Math.max(size, 1024) * 8;
    MemoryLease lease = null;
    JsonNode json;
    try {
      lease = host.memory().reserve(Math.min(reserve, 64L << 20), java.time.Duration.ofSeconds(30));
      json = Bsons.json(d, false);
    } catch (Overloaded e) {
      // no room to build it now: wait like a busy flow does, then again
      Thread.sleep(1000L);
      emit(host, event);
      return;
    }
    if (omitted != null && json.isObject()) ((tools.jackson.databind.node.ObjectNode) json).put("fullDocumentOmitted", omitted);
    long wait = 1;
    try {
      while (true) {
        try {
          host.emit("out", host.newMessage(json));
          return;
        } catch (Overloaded busy) {
          if (stopping) throw new TriggerDisabled("The node has stopped");
          Thread.sleep(wait * unitMillis);
          wait = Math.min(wait * 2, 30);
        }
      }
    } finally {
      lease.close();
    }
  }

  private void closeCursor() {
    MongoChangeStreamCursor<RawBsonDocument> c = cursor;
    cursor = null;
    if (c != null) {
      try {
        c.close();
      } catch (RuntimeException ignored) {
        // closing a lost cursor
      }
    }
  }
}
