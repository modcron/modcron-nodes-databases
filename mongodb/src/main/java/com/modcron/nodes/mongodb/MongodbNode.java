// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.mongodb;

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
import com.mongodb.MongoBulkWriteException;
import com.mongodb.MongoException;
import com.mongodb.MongoSocketException;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoCursor;
import com.mongodb.client.model.UpdateOptions;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.SSLSocketFactory;
import org.bson.BsonArray;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonValue;
import org.bson.RawBsonDocument;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;

/**
 * MongoDB: one operation on one collection (find, insert, update, delete or aggregate), the
 * operation's JSON being the node's own, with the values a message gives bound at {@code
 * {"$param": "name"}} placeholders, and the result put on the message.
 *
 * <p>The rules it keeps:
 *
 * <ul>
 *   <li>The filter, update, pipeline and the rest are the node's, never the message's: a message only
 *       gives values. A value holding an operator ($ne …), a regular expression or code is refused.
 *   <li>JavaScript on the server ($where, $function, $accumulator) and the aggregation stages that
 *       write ($out, $merge) are refused.
 *   <li>An operation that may have reached the server is never sent again (the driver's own retries
 *       are off).
 *   <li>A result is whole or refused in words, never cut past what Limit says: past about 4 MiB the
 *       message is refused.
 * </ul>
 */
@NodeType(
    id = "mongodb",
    name = "MongoDB",
    shortName = "MongoDB",
    category = "databases",
    icon = "database",
    description =
        "Runs one operation on a MongoDB collection: find, insert one or many, update one or many,"
            + " delete one or many, or aggregate. The filter, update and pipeline are the node's own"
            + " Extended JSON: values from the message go in only at {\"$param\": \"name\"}"
            + " placeholders, so nothing in a message can change what an operation does, only the values"
            + " it uses (a value holding an operator such as $ne, a regular expression or code is"
            + " refused). JavaScript on the server ($where, $function, $accumulator) and the stages"
            + " $out and $merge are refused. Types are Extended JSON both ways (relaxed, or canonical"
            + " when chosen): {\"$oid\": \"…\"}, {\"$date\": \"…\"}, {\"$numberDecimal\": \"…\"}. A find or"
            + " aggregate returns at most Limit documents and is refused in words past about 4 MiB,"
            + " never cut; an update or delete with no filter needs 'Allow all documents'. An operation"
            + " that may have reached the server is never sent again: a lost connection says in words"
            + " whether it may have taken effect. Simulate runs a find or aggregate read-only (its first"
            + " 5 documents); a write shows what it would send and sends nothing.")
public class MongodbNode implements ProcessNode<MongodbNode.Config> {

  /** One parameter: a {@code {"$param": "name"}} in the node's JSON and where its value comes from. */
  public record Parameter(
      @Field(label = "Name", required = true, help = "The name written in {\"$param\": \"name\"}.") String name,
      @Field(
              label = "From",
              kind = FieldKind.SELECT,
              options = {"message", "value"},
              defaultValue = "\"message\"",
              help = "message: the value at a path in the message. value: a fixed value given here.")
          String from,
      @Field(
              label = "Path",
              kind = FieldKind.PATH,
              showWhen = "from=message",
              help = "Where the value is in the message, for example payload.id.")
          String path,
      @Field(
              label = "Value",
              kind = FieldKind.JSON,
              showWhen = "from=value",
              help = "The value, as JSON: 42, \"text\", true, null, [1, 2], {\"$oid\": \"…\"}.")
          JsonNode value) {}

  public record Config(
      @Field(
              label = "Database",
              kind = FieldKind.SERVICE,
              serviceType = "mongodb",
              required = true,
              help = "The MongoDB service to run the operation on.")
          String service,
      @Field(label = "Collection", required = true, help = "The collection's name, for example orders.")
          String collection,
      @Field(
              label = "Operation",
              kind = FieldKind.SELECT,
              options = {"find", "insert-one", "insert-many", "update-one", "update-many", "delete-one", "delete-many", "aggregate"},
              defaultValue = "\"find\"",
              help =
                  "find: documents matching the filter. insert-one / insert-many: documents from the"
                      + " message. update-one / update-many and delete-one / delete-many: change or remove"
                      + " the documents matching the filter. aggregate: run a pipeline.")
          String operation,
      @Field(
              label = "Filter",
              kind = FieldKind.CODE,
              language = "json",
              defaultValue = "\"{}\"",
              showWhen = "operation=find|update-one|update-many|delete-one|delete-many",
              help =
                  "Which documents, as Extended JSON, for example {\"status\": \"new\", \"customer\":"
                      + " {\"$param\": \"customer\"}}. {} matches every document. A value from the message goes"
                      + " in at {\"$param\": \"name\"} and needs a row in Parameters; it is only ever a value,"
                      + " never an operator. {{…}} is not filled in. $where is refused.")
          String filter,
      @Field(
              label = "Projection",
              kind = FieldKind.CODE,
              language = "json",
              showWhen = "operation=find",
              help = "Which fields to return, for example {\"name\": 1, \"_id\": 0}. Empty: every field.")
          String projection,
      @Field(
              label = "Sort",
              kind = FieldKind.CODE,
              language = "json",
              showWhen = "operation=find",
              help = "The order, for example {\"created\": -1}. Empty: the server's own order.")
          String sort,
      @Field(
              label = "Skip",
              kind = FieldKind.NUMBER,
              showWhen = "operation=find",
              help = "How many documents to pass over first (0 to 1,000,000), to read in pages. Default 0.")
          Integer skip,
      @Field(
              label = "Limit",
              kind = FieldKind.NUMBER,
              defaultValue = "100",
              showWhen = "operation=find|aggregate",
              help =
                  "The most documents to return (1 to 100,000). A find or aggregate that has more stops"
                      + " here, by design. The result is also refused, not cut, past about 4 MiB as the"
                      + " server counts messages: lower Limit, use Projection, or read in pages with Skip.")
          Integer limit,
      @Field(
              label = "Documents from",
              kind = FieldKind.PATH,
              defaultValue = "\"payload\"",
              showWhen = "operation=insert-one|insert-many",
              help =
                  "Where the document is in the message (insert-one: an object; insert-many: a list of"
                      + " objects, at most 10,000). Read as Extended JSON; a document holding an operator"
                      + " key ($…), a regular expression or code is refused. A document without _id gets"
                      + " an ObjectId.")
          String documentsPath,
      @Field(
              label = "Update",
              kind = FieldKind.CODE,
              language = "json",
              defaultValue = "\"{\\\"$set\\\": {}}\"",
              showWhen = "operation=update-one|update-many",
              help =
                  "The update, as Extended JSON: operators such as {\"$set\": {\"status\": {\"$param\": \"status\"}}},"
                      + " or a list of stages (an update pipeline). Needs a row in Parameters for each"
                      + " $param.")
          String update,
      @Field(
              label = "Upsert",
              kind = FieldKind.BOOLEAN,
              defaultValue = "false",
              showWhen = "operation=update-one|update-many",
              help = "Insert a document if none matches the filter.")
          Boolean upsert,
      @Field(
              label = "Pipeline",
              kind = FieldKind.CODE,
              language = "json",
              defaultValue = "\"[{\\\"$match\\\": {}}]\"",
              showWhen = "operation=aggregate",
              help =
                  "The stages, as a JSON list of Extended JSON objects. $out, $merge, $where, $function"
                      + " and $accumulator are refused. At most Limit documents are returned (a $limit is"
                      + " added after the last stage). Stages that need much memory fail on the server"
                      + " (allowDiskUse is off).")
          String pipeline,
      @Field(
              label = "Allow all documents",
              kind = FieldKind.BOOLEAN,
              defaultValue = "false",
              showWhen = "operation=update-one|update-many|delete-one|delete-many",
              help =
                  "Off (the default): an update or delete whose filter is empty ({}) is refused, so a"
                      + " missing value cannot change or delete everything. On: it is allowed.")
          Boolean allowAll,
      @Field(
              label = "Parameters",
              kind = FieldKind.ROWS,
              help =
                  "One row for each {\"$param\": \"name\"} in the JSON. A value from the message that is"
                      + " missing refuses the message (use a fixed value of null for null).")
          List<Parameter> parameters,
      @Field(
              label = "Result path",
              kind = FieldKind.PATH,
              defaultValue = "\"payload\"",
              help =
                  "Where the result goes on the message: a list of documents (find, aggregate), or an object"
                      + " (insertedId / insertedIds, matchedCount, modifiedCount, upsertedId, deletedCount).")
          String resultPath,
      @Field(
              label = "Types",
              kind = FieldKind.SELECT,
              options = {"relaxed", "canonical"},
              defaultValue = "\"relaxed\"",
              help =
                  "How types are written in results. relaxed: numbers as plain JSON numbers, dates as"
                      + " {\"$date\": \"2026-01-02T03:04:05Z\"}. canonical: every number typed"
                      + " ({\"$numberInt\": \"1\"}, {\"$numberLong\": \"…\"}), so a long or a double comes"
                      + " back as it is. ObjectId is {\"$oid\": \"…\"} in both.")
          String types,
      @Field(
              label = "Time limit (seconds)",
              kind = FieldKind.NUMBER,
              defaultValue = "30",
              help =
                  "How long an operation may take (1 to 300), counted from when it starts. Past it the"
                      + " operation is given up (the server cancels it) and the message goes to the error"
                      + " output; for a write, whether it took effect is said in words.")
          Integer timeLimitSeconds) {}

  static final long MOST_RESULT_BYTES = 4L << 20;
  /**
   * Working memory reserved before an operation runs, for the largest reply the driver may read whole into
   * the heap before any document is looked at: the server caps a find or getMore reply at 16 MiB (a single
   * document may be that large), the driver holds it and the documents cut from it (twice), and the result's
   * tree and BSON are built within 4 MiB each. Reserved before the read, so that many messages at once wait for
   * room, or are refused in words, and never fill the heap; the node waits up to its time limit for it.
   */
  static final long FETCH_RESERVE = 40L << 20;

  static final int PREVIEW_DOCUMENTS = 5;
  static final int DEFAULT_LIMIT = 100;
  static final int MOST_LIMIT = 100_000;
  static final int MOST_SKIP = 1_000_000;
  static final int MOST_INSERT = 10_000;
  static final int DEFAULT_TIME_LIMIT = 30;
  static final int MOST_TIME_LIMIT = 300;
  static final int BATCH = 10;

  private static final JsonNodeFactory F = JsonNodeFactory.instance;

  private volatile Settings settings;
  private volatile NodeError notUsable;
  private volatile String serviceName;
  private volatile SSLSocketFactory tls;
  private Clients.Link link;
  private volatile ConnectionLease place;

  private enum Alarm { NONE, UNREACHABLE, NO_ROOM }

  private volatile Alarm alarm = Alarm.NONE;

  @Override
  public void start(NodeHost<Config> host) throws Exception {
    serviceName = host.config().service();
    try {
      Settings s = MongodbService.of(host, serviceName);
      if (s.usesTls()) tls = host.tlsSocketFactory(s.checksCertificate() ? TlsTrust.VERIFIED : TlsTrust.UNVERIFIED);
      settings = s;
    } catch (NodeError e) {
      notUsable = e; // each message is refused in these words
    }
  }

  @Override
  public void stop(NodeHost<Config> host) {
    Clients.Link l;
    ConnectionLease p;
    synchronized (this) {
      l = link;
      link = null;
      p = place;
      place = null;
    }
    if (l != null) l.close();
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
    return s == null ? List.of() : List.of(s.clientNeed());
  }

  // ------------------------------------------------------------------ the draft check

  private static String op(Config c) {
    return c.operation() == null || c.operation().isBlank() ? "find" : c.operation();
  }

  private static boolean writes(String op) {
    return !op.equals("find") && !op.equals("aggregate");
  }

  private static boolean filtered(String op) {
    return op.equals("find") || op.startsWith("update-") || op.startsWith("delete-");
  }

  @Override
  public List<Problem> validate(Config c, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    String op = op(c);
    if (c.collection() == null || c.collection().isBlank()) problems.add(Problem.error("collection", "Give the collection's name."));
    else if (collectionProblem(c.collection().strip()) != null)
      problems.add(Problem.error("collection", collectionProblem(c.collection().strip())));
    Set<String> used = new HashSet<>();
    if (filtered(op)) check(problems, "filter", c.filter(), false, used, false);
    if (op.equals("find")) {
      check(problems, "projection", c.projection(), false, used, true);
      check(problems, "sort", c.sort(), false, used, true);
    }
    if (op.startsWith("update-")) checkUpdate(problems, c.update(), used);
    if (op.equals("aggregate")) checkPipeline(problems, c.pipeline(), used);
    if (filtered(op) && !op.equals("find") && !Boolean.TRUE.equals(c.allowAll())) {
      try {
        BsonDocument f = Bsons.document(c.filter(), "The filter");
        if (f.isEmpty())
          problems.add(Problem.error("filter", "The filter is empty: this would reach every document. Write a filter, or turn on 'Allow all documents'."));
      } catch (NodeError ignored) {
        // reported above
      }
    }
    if (op.equals("insert-one") || op.equals("insert-many")) {
      String p = c.documentsPath();
      if (p == null || p.isBlank()) problems.add(Problem.error("documentsPath", "Give the path of the document(s) in the message."));
      else if (!Path.isValid(p.strip())) problems.add(Problem.error("documentsPath", "This is not a path, such as payload."));
    }
    Set<String> given = new HashSet<>();
    List<Parameter> rows = c.parameters() == null ? List.of() : c.parameters();
    for (int i = 0; i < rows.size(); i++) {
      Parameter p = rows.get(i);
      String field = "parameters[" + i + "]";
      if (p == null || p.name() == null || p.name().isBlank()) {
        problems.add(Problem.error(field + ".name", "Give the parameter's name, as written in {\"$param\": \"name\"}."));
        continue;
      }
      String name = p.name().strip();
      if (!given.add(name)) problems.add(Problem.error(field + ".name", "There are two rows for " + name + "."));
      if (!fromValue(p)) {
        if (p.path() == null || p.path().isBlank())
          problems.add(Problem.error(field + ".path", "Give the path of " + name + "'s value in the message."));
        else if (!Path.isValid(p.path().strip()))
          problems.add(Problem.error(field + ".path", "This is not a path, such as payload.id."));
      }
      if (!used.contains(name)) problems.add(Problem.warning(field + ".name", name + " is not used in the JSON."));
    }
    for (String name : used)
      if (!given.contains(name)) problems.add(Problem.error("parameters", "{\"$param\": \"" + name + "\"} has no row in Parameters."));
    if (c.resultPath() != null && !c.resultPath().isBlank() && !Path.isValid(c.resultPath().strip()))
      problems.add(Problem.error("resultPath", "This is not a path, such as payload."));
    if (c.limit() != null && (c.limit() < 1 || c.limit() > MOST_LIMIT)) problems.add(Problem.error("limit", "Limit is 1 to 100,000."));
    if (c.skip() != null && (c.skip() < 0 || c.skip() > MOST_SKIP)) problems.add(Problem.error("skip", "Skip is 0 to 1,000,000."));
    if (c.timeLimitSeconds() != null && (c.timeLimitSeconds() < 1 || c.timeLimitSeconds() > MOST_TIME_LIMIT))
      problems.add(Problem.error("timeLimitSeconds", "The time limit is 1 to 300 seconds."));
    return problems;
  }

  static String collectionProblem(String name) {
    if (name.startsWith("system.")) return "A collection whose name starts with system. is the server's own.";
    if (name.contains("$") || name.contains("\0")) return "A collection's name has no $ or NUL character.";
    if (name.getBytes(java.nio.charset.StandardCharsets.UTF_8).length > 255) return "A collection's name is at most 255 bytes.";
    return null;
  }

  private static void check(List<Problem> problems, String field, String text, boolean aggregate, Set<String> used, boolean optional) {
    if (text == null || text.isBlank()) return;
    if (text.contains("{{")) {
      problems.add(Problem.error(field, "{{…}} is never filled in from the message: a message could then change what the operation does. Use {\"$param\": \"name\"} and a row in Parameters."));
      return;
    }
    try {
      BsonDocument d = Bsons.document(text, "This");
      examine(problems, field, d, aggregate, used);
    } catch (NodeError e) {
      problems.add(Problem.error(field, e.getMessage()));
    }
  }

  private static void examine(List<Problem> problems, String field, BsonValue v, boolean aggregate, Set<String> used) {
    String bad = Bsons.forbidden(v, aggregate);
    if (bad != null) problems.add(Problem.error(field, bad + " is refused" + (aggregate && (bad.equals("$out") || bad.equals("$merge")) ? ": a pipeline here only reads." : ": it runs JavaScript on the server.")));
    if (Bsons.badPlaceholder(v)) problems.add(Problem.error(field, "A {\"$param\": …} placeholder is an object with that one key, whose value is the parameter's name in quotes."));
    Bsons.params(v, used);
  }

  private static void checkUpdate(List<Problem> problems, String text, Set<String> used) {
    if (text == null || text.isBlank()) {
      problems.add(Problem.error("update", "Give the update, such as {\"$set\": {\"status\": \"done\"}}."));
      return;
    }
    if (text.contains("{{")) {
      problems.add(Problem.error("update", "{{…}} is never filled in from the message. Use {\"$param\": \"name\"} and a row in Parameters."));
      return;
    }
    try {
      if (text.strip().startsWith("[")) {
        List<BsonDocument> stages = Bsons.documents(text, "The update");
        for (BsonDocument s : stages) examine(problems, "update", s, false, used);
        if (stages.isEmpty()) problems.add(Problem.error("update", "The update pipeline has no stage."));
      } else {
        BsonDocument d = Bsons.document(text, "The update");
        if (d.isEmpty()) problems.add(Problem.error("update", "The update is empty."));
        for (String k : d.keySet())
          if (!k.startsWith("$")) {
            problems.add(Problem.error("update", "An update uses operators such as $set, $inc, $unset; " + k + " is not one (a whole replacement is not offered)."));
            break;
          }
        examine(problems, "update", d, false, used);
      }
    } catch (NodeError e) {
      problems.add(Problem.error("update", e.getMessage()));
    }
  }

  private static void checkPipeline(List<Problem> problems, String text, Set<String> used) {
    if (text == null || text.isBlank()) {
      problems.add(Problem.error("pipeline", "Give the pipeline, such as [{\"$match\": {}}]."));
      return;
    }
    if (text.contains("{{")) {
      problems.add(Problem.error("pipeline", "{{…}} is never filled in from the message. Use {\"$param\": \"name\"} and a row in Parameters."));
      return;
    }
    try {
      List<BsonDocument> stages = Bsons.documents(text, "The pipeline");
      for (BsonDocument s : stages) {
        examine(problems, "pipeline", s, true, used);
        if (s.size() != 1) problems.add(Problem.error("pipeline", "Each stage is an object with one key, such as {\"$match\": {…}}."));
      }
    } catch (NodeError e) {
      problems.add(Problem.error("pipeline", e.getMessage()));
    }
  }

  private static boolean fromValue(Parameter p) {
    return "value".equals(p.from());
  }

  // ------------------------------------------------------------------ one operation, prepared

  /** The operation with its JSON read and its values bound: what is sent. */
  private record Prepared(
      String op,
      BsonDocument filter,
      BsonDocument projection,
      BsonDocument sort,
      BsonValue update,
      List<BsonDocument> pipeline,
      List<BsonDocument> documents,
      int skip,
      int limit,
      boolean upsert,
      boolean canonical) {}

  private static Prepared prepare(Config c, Message in) throws NodeError {
    String op = op(c);
    Binder bind = new Binder(c, in);
    BsonDocument filter = null;
    BsonDocument projection = null;
    BsonDocument sort = null;
    BsonValue update = null;
    List<BsonDocument> pipeline = null;
    List<BsonDocument> documents = null;
    if (filtered(op)) {
      filter = bound(Bsons.document(c.filter(), "The filter"), bind, false).asDocument();
      if (!op.equals("find") && filter.isEmpty() && !Boolean.TRUE.equals(c.allowAll()))
        throw new NodeError("The filter is empty, so this would reach every document: nothing was run. (A value that should have filled the filter may be missing; or turn on 'Allow all documents'.)");
    }
    if (op.equals("find")) {
      if (c.projection() != null && !c.projection().isBlank()) projection = bound(Bsons.document(c.projection(), "The projection"), bind, false).asDocument();
      if (c.sort() != null && !c.sort().isBlank()) sort = bound(Bsons.document(c.sort(), "The sort"), bind, false).asDocument();
    }
    if (op.startsWith("update-")) {
      String text = c.update() == null ? "" : c.update().strip();
      if (text.startsWith("[")) {
        List<BsonDocument> stages = new ArrayList<>();
        for (BsonDocument s : Bsons.documents(text, "The update")) stages.add(bound(s, bind, false).asDocument());
        update = new BsonArray(stages);
      } else {
        update = bound(Bsons.document(text, "The update"), bind, false);
      }
    }
    if (op.equals("aggregate")) {
      pipeline = new ArrayList<>();
      for (BsonDocument s : Bsons.documents(c.pipeline(), "The pipeline")) pipeline.add(bound(s, bind, true).asDocument());
    }
    if (op.equals("insert-one") || op.equals("insert-many")) {
      String path = c.documentsPath() == null || c.documentsPath().isBlank() ? "payload" : c.documentsPath().strip();
      JsonNode v;
      try {
        v = in.valueAt(path);
      } catch (IllegalArgumentException e) {
        throw new NodeError("The path of the documents cannot be read: " + Why.of(e));
      }
      if (v == null || v.isMissingNode()) throw new NodeError("The message has no value at " + path + ". Nothing was run.");
      documents = new ArrayList<>();
      if (op.equals("insert-one")) {
        if (!v.isObject()) throw new NodeError("The value at " + path + " is not an object: insert-one inserts one document. Nothing was run.");
        documents.add(Bsons.fromMessage(v, "the document").asDocument());
      } else {
        if (!v.isArray()) throw new NodeError("The value at " + path + " is not a list: insert-many inserts a list of documents. Nothing was run.");
        if (v.size() == 0) throw new NodeError("The list at " + path + " is empty: there is nothing to insert.");
        if (v.size() > MOST_INSERT)
          throw new NodeError("The list at " + path + " has " + String.format("%,d", v.size()) + " documents; insert-many takes at most " + String.format("%,d", MOST_INSERT) + ". Nothing was run: send them in smaller lists.");
        int i = 0;
        for (JsonNode d : v) {
          i++;
          if (!d.isObject()) throw new NodeError("Item " + i + " of the list at " + path + " is not an object. Nothing was run.");
          documents.add(Bsons.fromMessage(d, "document " + i).asDocument());
        }
      }
    }
    int limit = c.limit() == null || c.limit() < 1 ? DEFAULT_LIMIT : Math.min(c.limit(), MOST_LIMIT);
    int skip = c.skip() == null || c.skip() < 0 ? 0 : Math.min(c.skip(), MOST_SKIP);
    return new Prepared(op, filter, projection, sort, update, pipeline, documents, skip, limit, Boolean.TRUE.equals(c.upsert()), "canonical".equals(c.types()));
  }

  private static BsonValue bound(BsonDocument d, Binder bind, boolean aggregate) throws NodeError {
    String bad = Bsons.forbidden(d, aggregate);
    if (bad != null) throw new NodeError(bad + " is refused.");
    BsonValue[] out = new BsonValue[1];
    try {
      out[0] = Bsons.substitute(d, bind);
    } catch (BindFailure e) {
      throw e.error;
    }
    return out[0];
  }

  private static final class BindFailure extends RuntimeException {
    final transient NodeError error;

    BindFailure(NodeError error) {
      super(error.getMessage(), null, false, false);
      this.error = error;
    }
  }

  /** Binds the values: reads each once, from the message or a fixed value. */
  private static final class Binder implements java.util.function.Function<String, BsonValue> {
    private final Map<String, Parameter> byName = new LinkedHashMap<>();
    private final Map<String, BsonValue> values = new LinkedHashMap<>();
    private final Message in;

    Binder(Config c, Message in) {
      this.in = in;
      if (c.parameters() != null)
        for (Parameter p : c.parameters()) if (p != null && p.name() != null && !p.name().isBlank()) byName.put(p.name().strip(), p);
    }

    @Override
    public BsonValue apply(String name) {
      BsonValue v = values.get(name);
      if (v != null) return v;
      try {
        v = Bsons.fromMessage(value(byName.get(name), name), "$param " + name);
      } catch (NodeError e) {
        throw new BindFailure(e);
      }
      values.put(name, v);
      return v;
    }

    private JsonNode value(Parameter p, String name) throws NodeError {
      if (p == null) throw new NodeError("{\"$param\": \"" + name + "\"} has no row in Parameters.");
      if (fromValue(p)) return p.value() == null ? F.nullNode() : p.value();
      String path = p.path() == null ? "" : p.path().strip();
      JsonNode v;
      try {
        v = in.valueAt(path);
      } catch (IllegalArgumentException e) {
        throw new NodeError("The path of " + name + " cannot be read: " + Why.of(e));
      }
      if (v == null || v.isMissingNode())
        throw new NodeError("The message has no value at " + path + " for " + name + ". Nothing was run. (For null, send null there, or give a fixed value of null.)");
      return v;
    }
  }

  // ------------------------------------------------------------------ a message

  private record Result(JsonNode value) {}

  @Override
  public Outputs onMessage(Message in, NodeHost<Config> host) throws Exception {
    if (notUsable != null) throw notUsable;
    Config c = host.config();
    String name = c.collection() == null ? "" : c.collection().strip();
    if (name.isEmpty()) throw new NodeError("The node has no Collection.");
    Prepared p = prepare(c, in);
    if (host.simulating()) return simulate(in, host, c, p, name);
    int limit = timeLimit(c);
    takePlace(host, c);
    MemoryLease memory = host.memory().reserve(FETCH_RESERVE, Duration.ofSeconds(limit));
    Result result;
    try {
      MongoClient client = client(host);
      try {
        result = run(client, p, name, limit, memory, false);
      } catch (NodeError | com.modcron.node.TriggerDisabled e) {
        throw e; // the server's own words (no room in working memory, stopped): never wrapped
      } catch (RuntimeException e) {
        throw refusal(e, p, limit, link == null ? null : link.lastTrouble(), host);
      }
    } catch (RuntimeException | NodeError e) {
      memory.close();
      throw e;
    }
    if (alarm == Alarm.UNREACHABLE) {
      alarm = Alarm.NONE;
      host.clearAlarm();
      host.log().info("Connected to the database of service " + serviceName + " again.");
    }
    // the lease stays open: it covers the result until the engine has sent it
    return Outputs.to("out", in.withValueAt(resultPath(c), result.value));
  }

  /** The client of this node's settings: made on the first message, after its place in the connections share. */
  private MongoClient client(NodeHost<Config> host) throws NodeError {
    Clients.Link l;
    synchronized (this) {
      if (link == null) link = Clients.open(settings, tls, "shared", settings.mostConnections(), MOST_TIME_LIMIT + 10);
      l = link;
    }
    return l.client();
  }

  private Result run(MongoClient client, Prepared p, String collection, int limitSeconds, MemoryLease memory, boolean preview) throws NodeError {
    var database = client.getDatabase(settings.database());
    MongoCollection<RawBsonDocument> reads =
        database.getCollection(collection, RawBsonDocument.class).withTimeout(limitSeconds, TimeUnit.SECONDS);
    MongoCollection<BsonDocument> writes =
        database.getCollection(collection, BsonDocument.class).withTimeout(limitSeconds, TimeUnit.SECONDS);
    int most = preview ? Math.min(p.limit, PREVIEW_DOCUMENTS) : p.limit;
    switch (p.op) {
      case "find" -> {
        var it = reads.find(p.filter).skip(p.skip).limit(most).batchSize(Math.min(most, BATCH));
        if (p.projection != null) it = it.projection(p.projection);
        if (p.sort != null) it = it.sort(p.sort);
        try (MongoCursor<RawBsonDocument> cur = it.cursor()) {
          return new Result(documents(cur, p, memory));
        }
      }
      case "aggregate" -> {
        List<BsonDocument> stages = new ArrayList<>(p.pipeline);
        stages.add(new BsonDocument("$limit", new BsonInt32(most)));
        try (MongoCursor<RawBsonDocument> cur = reads.aggregate(stages).batchSize(Math.min(most, BATCH)).cursor()) {
          return new Result(documents(cur, p, memory));
        }
      }
      case "insert-one" -> {
        var r = writes.insertOne(p.documents.get(0));
        ObjectNode o = F.objectNode();
        o.put("acknowledged", r.wasAcknowledged());
        o.set("insertedId", Bsons.json(r.getInsertedId(), p.canonical));
        return new Result(o);
      }
      case "insert-many" -> {
        var r = writes.insertMany(p.documents);
        ObjectNode o = F.objectNode();
        o.put("acknowledged", r.wasAcknowledged());
        o.put("insertedCount", r.getInsertedIds().size());
        ArrayNode ids = o.putArray("insertedIds");
        for (int i = 0; i < r.getInsertedIds().size(); i++) ids.add(Bsons.json(r.getInsertedIds().get(i), p.canonical));
        return new Result(o);
      }
      case "update-one", "update-many" -> {
        UpdateOptions options = new UpdateOptions().upsert(p.upsert);
        com.mongodb.client.result.UpdateResult r;
        if (p.update.isArray()) {
          List<BsonDocument> stages = new ArrayList<>();
          for (BsonValue s : p.update.asArray()) stages.add(s.asDocument());
          r = p.op.equals("update-one") ? writes.updateOne(p.filter, stages, options) : writes.updateMany(p.filter, stages, options);
        } else {
          r = p.op.equals("update-one") ? writes.updateOne(p.filter, p.update.asDocument(), options) : writes.updateMany(p.filter, p.update.asDocument(), options);
        }
        ObjectNode o = F.objectNode();
        o.put("acknowledged", r.wasAcknowledged());
        o.put("matchedCount", r.getMatchedCount());
        o.put("modifiedCount", r.getModifiedCount());
        o.set("upsertedId", r.getUpsertedId() == null ? F.nullNode() : Bsons.json(r.getUpsertedId(), p.canonical));
        return new Result(o);
      }
      case "delete-one", "delete-many" -> {
        var r = p.op.equals("delete-one") ? writes.deleteOne(p.filter) : writes.deleteMany(p.filter);
        ObjectNode o = F.objectNode();
        o.put("acknowledged", r.wasAcknowledged());
        o.put("deletedCount", r.getDeletedCount());
        return new Result(o);
      }
      default -> throw new NodeError("The operation " + p.op + " is not one this node knows.");
    }
  }

  /** The documents of a cursor, counted as they are built: whole, or refused in words. */
  private static ArrayNode documents(MongoCursor<RawBsonDocument> cur, Prepared p, MemoryLease memory) throws NodeError {
    ArrayNode list = F.arrayNode();
    long cost = Cost.ARRAY;
    long raw = 0;
    long reserved = memory.bytes(); // the reservation covers the reply and the result at its largest
    int n = 0;
    while (cur.hasNext()) {
      RawBsonDocument d = cur.next();
      n++;
      raw += d.getByteBuffer().remaining();
      if (raw > MOST_RESULT_BYTES) throw tooLarge(n);
      JsonNode j = Bsons.json(d, p.canonical);
      cost += Cost.ELEMENT + Cost.of(j);
      if (cost > MOST_RESULT_BYTES) throw tooLarge(n);
      long need = cost + raw; // the tree built, and the BSON it came from
      if (need > reserved) {
        long more = Math.max(need - reserved, 1L << 20);
        memory.grow(more); // Overloaded, in the server's words, when there is no room
        reserved += more;
      }
      list.add(j);
    }
    return list;
  }

  private static NodeError tooLarge(int n) {
    return new NodeError(
        "The result comes to more than about 4 MiB as the server counts messages (at document "
            + String.format("%,d", n)
            + "): nothing was sent on. Lower Limit, choose fewer fields with Projection, or read it in pages (Skip, or a"
            + " filter on the last _id read).");
  }

  // ------------------------------------------------------------------ the client and the alarm

  private void takePlace(NodeHost<Config> host, Config c) throws NodeError {
    if (place != null) return;
    Instant end = host.now().plusSeconds(timeLimit(c));
    long wait = 1;
    while (true) {
      try {
        place = host.connections().open(settings.clientNeed());
        if (alarm == Alarm.NO_ROOM) {
          alarm = Alarm.NONE;
          host.clearAlarm();
        }
        return;
      } catch (ConnectionsFull e) {
        if (alarm != Alarm.NO_ROOM) {
          alarm = Alarm.NO_ROOM;
          host.alarm("No room for this node's database connections: " + Why.of(e) + " Trying again with each message.");
        }
        if (!host.now().plusSeconds(wait).isBefore(end)) throw new NodeError("Not run: " + Why.of(e), e);
        host.sleep(Duration.ofSeconds(wait));
        wait = Math.min(wait * 2, 30);
      }
    }
  }

  /** A failed operation in words; an unreachable database raises the alarm, a reachable one clears it. */
  private NodeError refusal(RuntimeException e, Prepared p, int limitSeconds, Throwable trouble, NodeHost<Config> host) {
    boolean write = writes(p.op);
    if (e instanceof IllegalArgumentException || e instanceof org.bson.BsonInvalidOperationException)
      return new NodeError("The MongoDB client refused the operation: " + Failures.scrub(Why.of(e), settings) + ". Nothing was run.", e);
    if (Failures.notSent(e, trouble)) return unreachable(e, trouble, host);
    if (Failures.timedOutOnServer(e))
      return new NodeError(
          "The operation ran past its time limit of " + limitSeconds + " s and was given up"
              + (write ? ": it may or may not have taken effect, and it was not sent again." : ".") , e);
    if (e instanceof MongoBulkWriteException b)
      return new NodeError(
          b.getWriteResult().getInsertedCount() + " of " + p.documents.size() + " documents were inserted before the error (in order, so the rest were not): "
              + Failures.words(e, settings) + ". Nothing was sent again.", e);
    if (e instanceof MongoSocketException || isSocketTrouble(e))
      return new NodeError(
          "The connection to the database was lost while the operation ran"
              + (write ? ": it may or may not have taken effect, so it was not sent again." : "; the read was not sent again."), e);
    boolean serverSaid = Failures.code(e) != -1 || e instanceof MongoBulkWriteException || e instanceof com.mongodb.MongoWriteException;
    return new NodeError(
        Failures.words(e, settings) + (write && !serverSaid ? " The write was sent and its answer could not be read: it may have taken effect, so check before sending it again." : ""), e);
  }

  private NodeError unreachable(RuntimeException e, Throwable trouble, NodeHost<Config> host) {
    String cause = Failures.connectCause(e, trouble);
    String words =
        cause != null
            ? "Cannot reach the database of service " + serviceName + ": " + cause + "."
            : "No server of service " + serviceName + " could be used within " + Settings.WAIT_SECONDS + " s (all connections busy, or the server not answering).";
    alarm = Alarm.UNREACHABLE;
    host.alarm(words + " Each message tries again.");
    return new NodeError("Not run: " + words, e);
  }

  private static boolean isSocketTrouble(Throwable e) {
    for (Throwable c = e; c != null; c = c.getCause()) if (c instanceof MongoSocketException || c instanceof java.io.IOException) return true;
    return false;
  }

  private static int timeLimit(Config c) {
    Integer t = c.timeLimitSeconds();
    return t == null || t < 1 ? DEFAULT_TIME_LIMIT : Math.min(t, MOST_TIME_LIMIT);
  }

  private static String resultPath(Config c) {
    return c.resultPath() == null || c.resultPath().isBlank() ? "payload" : c.resultPath().strip();
  }

  // ------------------------------------------------------------------ simulate

  private Outputs simulate(Message in, NodeHost<Config> host, Config c, Prepared p, String collection) throws Exception {
    int limit = timeLimit(c);
    if (writes(p.op)) {
      ObjectNode shown = F.objectNode();
      shown.put("simulated", "Not run in a simulation: a write sends nothing. This is what would be sent.");
      shown.put("operation", p.op);
      shown.put("collection", collection);
      if (p.filter != null) shown.set("filter", Bsons.json(p.filter, p.canonical));
      if (p.update != null) shown.set("update", Bsons.json(p.update, p.canonical));
      if (p.op.startsWith("update-")) shown.put("upsert", p.upsert);
      if (p.documents != null) {
        shown.put("documentCount", p.documents.size());
        ArrayNode first = shown.putArray("firstDocuments");
        for (int i = 0; i < Math.min(PREVIEW_DOCUMENTS, p.documents.size()); i++) first.add(Bsons.json(p.documents.get(i), p.canonical));
      }
      host.log().info("Simulated: would run " + p.op + " on " + collection + "; sent nothing.");
      return Outputs.to("out", in.withValueAt(resultPath(c), shown));
    }
    MemoryLease memory = host.memory().reserve(FETCH_RESERVE, Duration.ofSeconds(limit));
    Result result;
    // a simulation's host offers no connection lease: one short-lived client of its own, closed at once
    try (Clients.Owned owned = Clients.openOwned(settings, tls, limit + 10)) {
      try {
        result = run(owned.client(), p, collection, limit, memory, true);
      } catch (com.modcron.node.TriggerDisabled e) {
        throw e;
      } catch (RuntimeException e) {
        String cause = Failures.notSent(e, owned.lastTrouble()) ? Failures.connectCause(e, owned.lastTrouble()) : null;
        if (cause != null) throw new NodeError("Not run: Cannot reach the database of service " + serviceName + ": " + cause + ".", e);
        throw refusalQuiet(e, p, limit);
      }
    } catch (RuntimeException | NodeError e) {
      memory.close();
      throw e;
    }
    host.log().info("Simulated: ran the " + p.op + " read-only; showing at most its first " + PREVIEW_DOCUMENTS + " documents.");
    return Outputs.to("out", in.withValueAt(resultPath(c), result.value));
  }

  /** A failure in a simulation, in words, without touching the node's alarm. */
  private NodeError refusalQuiet(RuntimeException e, Prepared p, int limit) {
    if (Failures.timedOutOnServer(e)) return new NodeError("The read ran past its time limit of " + limit + " s and was given up.", e);
    if (Failures.notSent(e, null)) return new NodeError("Not run: no server of service " + serviceName + " could be used within " + Settings.WAIT_SECONDS + " s.", e);
    if (e instanceof IllegalArgumentException) return new NodeError("The MongoDB client refused the operation: " + Failures.scrub(Why.of(e), settings), e);
    return new NodeError(Failures.words(e, settings), e);
  }
}
