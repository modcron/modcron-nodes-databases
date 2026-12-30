// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.influxdb;

import com.modcron.kit.CallFailed;
import com.modcron.kit.KitAnswer;
import com.modcron.kit.KitHttp;
import com.modcron.kit.KitRequest;
import com.modcron.node.DraftView;
import com.modcron.node.Field;
import com.modcron.node.FieldKind;
import com.modcron.node.MemoryLease;
import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.NodeHost;
import com.modcron.node.NodeType;
import com.modcron.node.Outputs;
import com.modcron.node.Overloaded;
import com.modcron.node.Problem;
import com.modcron.node.ProcessNode;
import com.modcron.node.ServiceView;
import java.io.ByteArrayInputStream;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;

/**
 * InfluxDB Write: turns the points on a message into line protocol and writes them to InfluxDB,
 * in batches.
 *
 * <p>The rules it keeps:
 *
 * <ul>
 *   <li>Every point is checked and built before the first request, so a point that cannot be
 *       written exactly (a text for a number, a tag with a line break) refuses the message with
 *       nothing written.
 *   <li>A request that may have reached InfluxDB is not sent again. When a batch fails, the
 *       error says which points were written before it and which were not.
 *   <li>After a stop between two requests, points that all have a time of their own are written again
 *       from the beginning (they overwrite themselves); others are not ({@link WrittenSoFar}).
 *   <li>A message holds at most Most points, and the lines at most {@link #MOST_BYTES}: more is
 *       refused in words, never cut.
 * </ul>
 */
@NodeType(
    id = "influxdb-write",
    name = "InfluxDB Write",
    category = "databases",
    icon = "database",
    description =
        "Writes points to InfluxDB (v2 or v3) as line protocol. The message holds one point (an"
            + " object) or a list of them; each becomes a line: the measurement, the tags and"
            + " fields you list from the point's keys (or every other key as a field), and a time"
            + " from the point (or InfluxDB's own clock). Points are written in batches of Batch"
            + " size lines. Every point is checked before the first request, so a point that cannot"
            + " be written exactly (a text where the field is a number, a tag holding a line break)"
            + " refuses the whole message with nothing written. A request that may have reached"
            + " InfluxDB is not sent again: if a batch fails, the error says which points were"
            + " written before it and which were not. After a stop between two requests, points that"
            + " all have a time of their own are written again from the beginning (they overwrite"
            + " themselves); others are not, and the error says how many were written. Numbers are written as float unless a field's"
            + " type is integer (InfluxDB refuses a field written as float that was first written"
            + " as integer, and the other way round). In a simulation nothing is sent: the result"
            + " shows how many points and requests there would be and the first lines."
            + Help.NOT_TRIED)
public class InfluxdbWrite implements ProcessNode<InfluxdbWrite.Config> {

  /** A tag: its name in InfluxDB and the key of the point it is read from. */
  public record TagRow(
      @Field(label = "Name", required = true, help = "The tag's name in InfluxDB.") String name,
      @Field(
              label = "From key",
              help =
                  "The key of the point the value is read from; a dotted key such as sensor.room"
                      + " reaches inside an object. Empty: the same as the name. A missing, null or"
                      + " empty value leaves the tag out of that point.")
          String from) {}

  /** A field: its name in InfluxDB, the key it is read from and the type it is written as. */
  public record FieldRow(
      @Field(label = "Name", required = true, help = "The field's name in InfluxDB.") String name,
      @Field(
              label = "From key",
              help =
                  "The key of the point the value is read from; a dotted key such as sensor.temp"
                      + " reaches inside an object. Empty: the same as the name. A missing or null"
                      + " value leaves the field out of that point.")
          String from,
      @Field(
              label = "Type",
              kind = FieldKind.SELECT,
              options = {"auto", "float", "integer", "string", "boolean"},
              defaultValue = "\"auto\"",
              help =
                  "auto: a number is written as float, true or false as boolean, text as string"
                      + " (a list or object is refused). float, integer, boolean: the value is"
                      + " converted (a text such as \"21.5\" too) or refused. string: any value,"
                      + " a list or object as its JSON text.")
          String type) {}

  public record Config(
      @Field(
              label = "InfluxDB",
              kind = FieldKind.SERVICE,
              serviceType = "influxdb",
              required = true,
              help = "The InfluxDB service to write to.")
          String service,
      @Field(
              label = "Bucket or database",
              help =
                  "The v2 bucket or v3 database to write to. Empty: the service's.")
          String bucket,
      @Field(
              label = "Points",
              kind = FieldKind.PATH,
              defaultValue = "\"payload\"",
              help =
                  "Where the points are in the message: one object, or a list of objects. An empty"
                      + " list writes nothing.")
          String pointsPath,
      @Field(
              label = "Measurement",
              required = true,
              help =
                  "The measurement every point is written to, such as temperature. Taken as it is"
                      + " (no {{…}}): a message cannot choose it, only Measurement key can, from each"
                      + " point.")
          String measurement,
      @Field(
              label = "Measurement key",
              help =
                  "A key of each point that names its measurement. A point without it (or with an"
                      + " empty one) uses Measurement. Empty: every point uses Measurement.")
          String measurementKey,
      @Field(
              label = "Tags",
              kind = FieldKind.ROWS,
              help =
                  "The tags: values that identify a series, indexed by InfluxDB (a sensor, a room)."
                      + " Each is text. One row for each tag, read from a key of the point.")
          List<TagRow> tags,
      @Field(
              label = "Fields",
              kind = FieldKind.ROWS,
              help =
                  "The fields: the measured values. One row for each field. With no rows, every key"
                      + " of the point that is not a tag, the time or the measurement key is a field"
                      + " of type auto (a key holding a list or object is refused).")
          List<FieldRow> fields,
      @Field(
              label = "Time key",
              help =
                  "The key of each point that holds its time: a number in the unit of Precision, or"
                      + " ISO 8601 text such as 2025-03-01T12:00:00Z (without an offset it is UTC)."
                      + " Empty: InfluxDB gives each point the time it receives it. A point that"
                      + " has no value at the key gets InfluxDB's time too.")
          String timeKey,
      @Field(
              label = "Precision",
              kind = FieldKind.SELECT,
              options = {"s", "ms", "us", "ns"},
              defaultValue = "\"ms\"",
              help =
                  "The unit of the times: s, ms, us or ns. A number in the time key is in this unit,"
                      + " and an ISO text is written as a number of it (finer parts are cut off)."
                      + " It is also the precision InfluxDB is told.")
          String precision,
      @Field(
              label = "Batch size",
              kind = FieldKind.NUMBER,
              defaultValue = "5000",
              help =
                  "The most lines in one request (1 to 50,000). A request is also at most 1 MB"
                      + " unless one line alone is more.")
          Integer batchSize,
      @Field(
              label = "Most points",
              kind = FieldKind.NUMBER,
              defaultValue = "100000",
              help =
                  "The most points one message may hold (1 to 1,000,000). More is refused, nothing is"
                      + " written. The lines of one message are at most 8 MB: write more in several"
                      + " messages.")
          Integer mostPoints,
      @Field(
              label = "Result path",
              kind = FieldKind.PATH,
              help =
                  "Where to put what was written: {points, requests}. Empty: the message goes on as it"
                      + " came. Must be under payload.")
          String resultPath,
      @Field(
              label = "Time limit (seconds)",
              kind = FieldKind.NUMBER,
              defaultValue = "30",
              help =
                  "How long each request may take (1 to 300). Past it the batch may or may not have"
                      + " been written, and is not sent again.")
          Integer timeLimitSeconds) {}

  static final int DEFAULT_BATCH = 5000;
  static final int MOST_BATCH = 50_000;
  static final int DEFAULT_MOST_POINTS = 100_000;
  static final int MOST_MOST_POINTS = 1_000_000;
  static final int DEFAULT_TIME_LIMIT = 30;
  static final int MOST_TIME_LIMIT = 300;

  /** The most one request holds, unless one line alone is more. */
  static final int REQUEST_BYTES = 1 << 20;

  /** The most the lines of one message hold. */
  static final long MOST_BYTES = 8L << 20;

  /** The lines a simulation shows. */
  static final int PREVIEW_LINES = 5;

  static final JsonNodeFactory F = JsonNodeFactory.instance;

  // ------------------------------------------------------------------ the draft check

  @Override
  public boolean skipsTlsChecks(Config c, ServiceView services) {
    InfluxdbService.Target t = InfluxdbService.of(services, c.service());
    return t != null && t.skipTlsChecks();
  }

  @Override
  public List<Problem> validate(Config c, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    Support.checkPath("pointsPath", c.pointsPath(), false, problems);
    Support.checkPath("resultPath", c.resultPath(), true, problems);
    if (Support.blank(c.measurement())) {
      problems.add(Problem.error("measurement", "Give the measurement the points are written to."));
    } else {
      if (c.measurement().contains("{{"))
        problems.add(Problem.error("measurement", "The measurement is taken as it is: {{…}} is not filled in. Use Measurement key to read it from each point."));
      try {
        LineProtocol.line(c.measurement(), Map.of(), List.of(new LineProtocol.Value("f", F.numberNode(1), "float")), null);
      } catch (NodeError e) {
        problems.add(Problem.error("measurement", e.getMessage()));
      }
    }
    Set<String> names = new HashSet<>();
    List<TagRow> tags = c.tags() == null ? List.of() : c.tags();
    for (int i = 0; i < tags.size(); i++) {
      TagRow t = tags.get(i);
      String f = "tags[" + i + "]";
      if (t == null || Support.blank(t.name())) {
        problems.add(Problem.error(f + ".name", "Give the tag's name."));
        continue;
      }
      checkName(f + ".name", t.name().strip(), true, problems);
      if (!names.add(t.name().strip()))
        problems.add(Problem.error(f + ".name", "There are two rows for the name " + t.name().strip() + "."));
    }
    List<FieldRow> fields = c.fields() == null ? List.of() : c.fields();
    for (int i = 0; i < fields.size(); i++) {
      FieldRow r = fields.get(i);
      String f = "fields[" + i + "]";
      if (r == null || Support.blank(r.name())) {
        problems.add(Problem.error(f + ".name", "Give the field's name."));
        continue;
      }
      checkName(f + ".name", r.name().strip(), false, problems);
      if (!names.add(r.name().strip()))
        problems.add(Problem.error(f + ".name", "The name " + r.name().strip() + " is used twice (by a tag or a field): InfluxDB keeps tags and fields apart by name, so each name is one."));
    }
    String p = Support.blank(c.precision()) ? "ms" : c.precision().strip();
    if (!LineProtocol.PRECISIONS.contains(p))
      problems.add(Problem.error("precision", "Precision is s, ms, us or ns."));
    if (c.batchSize() != null && (c.batchSize() < 1 || c.batchSize() > MOST_BATCH))
      problems.add(Problem.error("batchSize", "Batch size is 1 to " + MOST_BATCH + "."));
    if (c.mostPoints() != null && (c.mostPoints() < 1 || c.mostPoints() > MOST_MOST_POINTS))
      problems.add(Problem.error("mostPoints", "Most points is 1 to " + MOST_MOST_POINTS + "."));
    if (c.timeLimitSeconds() != null && (c.timeLimitSeconds() < 1 || c.timeLimitSeconds() > MOST_TIME_LIMIT))
      problems.add(Problem.error("timeLimitSeconds", "Time limit is 1 to " + MOST_TIME_LIMIT + " seconds."));
    return problems;
  }

  private static void checkName(String field, String name, boolean tag, List<Problem> problems) {
    if (name.equals("time"))
      problems.add(Problem.error(field, "time is reserved by InfluxDB: choose another name (the time has its own Time key)."));
    else if (tag && name.startsWith("_"))
      problems.add(Problem.error(field, "A tag name cannot start with an underscore: InfluxDB keeps those for itself."));
    try {
      LineProtocol.line("m", tag ? Map.of(name, "v") : Map.of(), tag ? List.of(new LineProtocol.Value("f", F.numberNode(1), "float")) : List.of(new LineProtocol.Value(name, F.numberNode(1), "float")), null);
    } catch (NodeError e) {
      problems.add(Problem.error(field, e.getMessage()));
    }
  }

  // ------------------------------------------------------------------ a message

  @Override
  public Outputs onMessage(Message in, NodeHost<Config> host) throws Exception {
    // before the service is asked for or any field is read: whatever has changed since, those points are written
    WrittenSoFar.refuseIfCut(host, in);
    boolean saidByTheMessage = false;
    try {
      Outputs out = write(in, host);
      saidByTheMessage = true;
      return out;
    } catch (NodeError | Overloaded e) {
      saidByTheMessage = true;
      WrittenSoFar.forget(host, in); // the message leaves by the error output, in words of its own
      throw e;
    } finally {
      if (!saidByTheMessage) WrittenSoFar.log(host, in);
    }
    // anything else thrown (the engine ending a wait, a crash it may retry) keeps what was written
  }

  private static Outputs write(Message in, NodeHost<Config> host) throws NodeError {
    Config c = host.config();
    InfluxdbService.Target t = InfluxdbService.of(host, c.service());
    String bucket = t.bucketFor(c.bucket());
    if (!t.v3()) t.orgForV2(); // a v2 write needs it; said before anything is built
    String precision = Support.blank(c.precision()) ? "ms" : c.precision().strip();
    int batch = c.batchSize() == null ? DEFAULT_BATCH : c.batchSize();
    int most = c.mostPoints() == null ? DEFAULT_MOST_POINTS : c.mostPoints();
    int limit = c.timeLimitSeconds() == null ? DEFAULT_TIME_LIMIT : c.timeLimitSeconds();
    if (batch < 1 || batch > MOST_BATCH) throw new NodeError("Batch size is 1 to " + MOST_BATCH + ".");
    if (most < 1 || most > MOST_MOST_POINTS) throw new NodeError("Most points is 1 to " + MOST_MOST_POINTS + ".");
    if (limit < 1 || limit > MOST_TIME_LIMIT) throw new NodeError("The time limit is 1 to " + MOST_TIME_LIMIT + " seconds.");

    String at = Support.blank(c.pointsPath()) ? "payload" : c.pointsPath().strip();
    JsonNode found = Support.read(in, at);
    if (found == null || found.isMissingNode() || found.isNull())
      throw new NodeError("There is nothing at " + at + " to write.");
    List<JsonNode> points = new ArrayList<>();
    if (found.isObject()) points.add(found);
    else if (found.isArray()) {
      if (found.size() > most)
        throw new NodeError("There are " + Support.count(found.size(), "point") + " at " + at + ", more than Most points (" + most + "). Nothing was written: write them in several messages, or raise Most points.");
      for (int i = 0; i < found.size(); i++) {
        if (!found.get(i).isObject())
          throw new NodeError("Point " + (i + 1) + " at " + at + " is not an object. Nothing was written.");
        points.add(found.get(i));
      }
    } else throw new NodeError(at + " holds neither a point (an object) nor a list of points.");

    Message out;
    try (MemoryLease lease = host.memory().reserve(64L << 10)) {
      Lines lines = build(points, c, precision, lease);
      int requests = requests(lines, batch);
      ObjectNode result = F.objectNode().put("points", lines.count()).put("requests", requests);
      if (host.simulating()) {
        result.put("simulated", true);
        var preview = result.putArray("lines");
        for (int i = 0; i < Math.min(PREVIEW_LINES, lines.count()); i++) preview.add(lines.line(i));
        host.log().info("Simulated: would write " + Support.count(lines.count(), "point") + " to " + bucket
            + " in " + Support.count(requests, "request") + "; nothing was sent.");
        return Outputs.to("out", Support.write(in, c.resultPath(), result));
      }
      send(in, host, t, bucket, precision, Duration.ofSeconds(limit), lines, batch);
      WrittenSoFar.forget(host, in);
      host.log().info("Wrote " + Support.count(lines.count(), "point") + " to " + bucket + " in "
          + Support.count(requests, "request") + ".");
      out = Support.write(in, c.resultPath(), result);
    }
    return Outputs.to("out", out);
  }

  /** Every point as a line, or the words for the first that cannot be written. */
  static Lines build(List<JsonNode> points, Config c, String precision, MemoryLease lease) throws NodeError {
    List<TagRow> tagRows = c.tags() == null ? List.of() : c.tags();
    List<FieldRow> fieldRows = c.fields() == null ? List.of() : c.fields();
    Lines lines = new Lines(lease);
    String mKey = Support.blank(c.measurementKey()) ? null : c.measurementKey().strip();
    String tKey = Support.blank(c.timeKey()) ? null : c.timeKey().strip();
    for (int i = 0; i < points.size(); i++) {
      JsonNode p = points.get(i);
      try {
        String m = c.measurement() == null ? "" : c.measurement().strip();
        if (mKey != null) {
          JsonNode v = key(p, mKey);
          if (v != null && !v.isNull() && !v.isMissingNode()) {
            if ((v.isArray() || v.isObject())) throw new NodeError("The measurement key " + mKey + " holds a list or an object.");
            String s = v.asString();
            if (!s.isEmpty()) m = s;
          }
        }
        Map<String, String> tags = new LinkedHashMap<>();
        for (TagRow t : tagRows) {
          String name = t.name().strip();
          String v = LineProtocol.tagText(name, key(p, from(name, t.from())));
          if (v != null) tags.put(name, v);
        }
        List<LineProtocol.Value> fields = new ArrayList<>();
        if (fieldRows.isEmpty()) {
          for (Map.Entry<String, JsonNode> e : p.properties()) {
            if (isUsed(e.getKey(), mKey, tKey, tagRows)) continue;
            if (e.getValue().isNull()) continue;
            fields.add(new LineProtocol.Value(e.getKey(), e.getValue(), LineProtocol.AUTO));
          }
        } else {
          for (FieldRow f : fieldRows) {
            JsonNode v = key(p, from(f.name(), f.from()));
            if (v == null || v.isNull() || v.isMissingNode()) continue;
            fields.add(new LineProtocol.Value(f.name().strip(), v, f.type()));
          }
        }
        for (LineProtocol.Value f : fields) {
          if (tags.containsKey(f.name()))
            throw new NodeError("The name " + f.name() + " is both a tag and a field.");
          if (f.name().equals("time"))
            throw new NodeError("A field named time: InfluxDB reserves it. Name it in the Fields rows.");
        }
        if (fields.isEmpty())
          throw new NodeError("it has no field to write (every field is missing or null)");
        Long time = null;
        if (tKey != null) {
          JsonNode v = key(p, tKey);
          if (v != null && !v.isNull() && !v.isMissingNode()) time = LineProtocol.time(v, precision);
        }
        lines.add(LineProtocol.line(m, tags, fields, time), time != null);
        if (lines.bytes() > MOST_BYTES) throw tooLarge();
      } catch (NodeError e) {
        if (e instanceof TooLarge) throw e;
        throw new NodeError("Point " + (i + 1) + ": " + e.getMessage() + " Nothing was written.", e);
      }
    }
    return lines;
  }

  /** The lines past what one message may write; said as it is, not as a point's trouble. */
  private static final class TooLarge extends NodeError {
    private static final long serialVersionUID = 1L;

    TooLarge() {
      super("The lines come to more than " + Support.mib(MOST_BYTES) + ", the most one message may write. Nothing was written: write the points in several messages.");
    }
  }

  private static NodeError tooLarge() {
    return new TooLarge();
  }

  private static boolean isUsed(String k, String mKey, String tKey, List<TagRow> tags) {
    if (k.equals(mKey) || k.equals(tKey)) return true;
    for (TagRow t : tags) if (k.equals(from(t.name(), t.from()))) return true;
    return false;
  }

  private static String from(String name, String from) {
    return Support.blank(from) ? name.strip() : from.strip();
  }

  /** A key of a point: the key as written, else a dotted path inside it. */
  static JsonNode key(JsonNode point, String key) {
    JsonNode direct = point.get(key);
    if (direct != null) return direct;
    if (!key.contains(".")) return null;
    JsonNode at = point;
    for (String part : key.split("\\.", -1)) {
      at = at.isArray() && part.matches("[0-9]+") ? at.get(Integer.parseInt(part)) : at.get(part);
      if (at == null) return null;
    }
    return at;
  }

  /** How many requests the lines make. */
  private static int requests(Lines lines, int batch) {
    int n = 0;
    for (int i = 0; i < lines.count(); n++) i = batchEnd(lines, i, batch);
    return n;
  }

  /** One past the last line of the batch that starts at {@code from}. */
  private static int batchEnd(Lines lines, int from, int batch) {
    int to = from + 1; // a line alone is always a batch
    while (to < lines.count() && to - from < batch && lines.end(to) - lines.start(from) <= REQUEST_BYTES) to++;
    return to;
  }

  private static void send(
      Message in,
      NodeHost<Config> host,
      InfluxdbService.Target t,
      String bucket,
      String precision,
      Duration limit,
      Lines lines,
      int batch)
      throws NodeError {
    if (lines.count() == 0) return;
    try (KitHttp http = Api.client(host, t, limit, 1L << 20)) {
      int total = requests(lines, batch);
      int number = 0;
      for (int from = 0; from < lines.count(); ) {
        int to = batchEnd(lines, from, batch);
        number++;
        if (from > 0 && lines.anyWithoutTime()) WrittenSoFar.keep(host, in, from, lines.count());
        KitRequest r = t.v3() ? v3(bucket, precision) : v2(t, bucket, precision);
        int off = lines.start(from);
        int len = lines.end(to - 1) - off;
        byte[] data = lines.data();
        r.body(() -> new ByteArrayInputStream(data, off, len), len, "text/plain; charset=utf-8");
        try (KitAnswer a = http.send(r)) {
          // 204 (v2, v3): written
        } catch (CallFailed e) {
          throw failed(e, number, total, from, to, lines.count());
        }
        from = to;
      }
    }
  }

  private static KitRequest v2(InfluxdbService.Target t, String bucket, String precision) throws NodeError {
    return KitRequest.post("/api/v2/write").query("org", t.orgForV2()).query("bucket", bucket).query("precision", precision);
  }

  private static KitRequest v3(String bucket, String precision) {
    String p =
        switch (precision) {
          case "s" -> "second";
          case "ms" -> "millisecond";
          case "us" -> "microsecond";
          default -> "nanosecond";
        };
    // accept_partial=false: a batch is written whole or not at all
    return KitRequest.post("/api/v3/write_lp").query("db", bucket).query("precision", p).query("accept_partial", "false");
  }

  /** "point 5" or "points 3 to 4". */
  private static String range(int first, int last) {
    return first == last ? "point " + first : "points " + first + " to " + last;
  }

  private static String were(int first, int last) {
    return first == last ? "was" : "were";
  }

  private static String cap(String s) {
    return Character.toUpperCase(s.charAt(0)) + s.substring(1);
  }

  /** The failure of request {@code number} of {@code total}, with what was written before it. */
  private static NodeError failed(CallFailed e, int number, int total, int from, int to, int points) {
    StringBuilder sb = new StringBuilder(e.getMessage());
    if (!sb.toString().endsWith(".")) sb.append('.');
    sb.append(" This was request ").append(number).append(" of ").append(total).append(", ")
        .append(range(from + 1, to)).append(" of ").append(points).append(". ");
    sb.append(from == 0 ? "No point was written before it. " : cap(range(1, from)) + " " + were(1, from) + " written before it. ");
    sb.append(e.mayHaveBeenCarriedOut()
        ? cap(range(from + 1, to)) + " may or may not have been written. "
        : cap(range(from + 1, to)) + " " + were(from + 1, to) + " not written. ");
    if (to < points) sb.append(cap(range(to + 1, points))).append(" ").append(were(to + 1, points)).append(" not sent.");
    return new NodeError(sb.toString().strip(), e);
  }
}
