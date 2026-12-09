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
import com.modcron.node.Path;
import com.modcron.node.Problem;
import com.modcron.node.ProcessNode;
import com.modcron.node.ServiceView;
import java.io.ByteArrayInputStream;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;

/**
 * InfluxDB Query: runs the node's own query, Flux on a v2 service or SQL on a v3 one, with values
 * from the message given as parameters, and puts the rows on the message.
 *
 * <p>The rules it keeps:
 *
 * <ul>
 *   <li>The query is the node's, never the message's: a message only gives values, passed as
 *       parameters (v3: the query's {@code $name}; v2: Flux variables named before the query).
 *       The draft check refuses <code>{{</code> in the query.
 *   <li>A result is whole or refused in words, never cut: an answer past {@link #MOST_RESULT_BYTES}
 *       or more rows than Most rows refuses the message.
 *   <li>A query that may have reached InfluxDB is never sent again.
 * </ul>
 */
@NodeType(
    id = "influxdb-query",
    name = "InfluxDB Query",
    shortName = "InfluxDB",
    category = "databases",
    icon = "database",
    description =
        "Runs a query on InfluxDB and puts the rows, the first row or the row count on the message."
            + " On a v2 service the query is Flux, on a v3 service SQL. The query is the node's"
            + " own: it is never filled in from the message, so a message can never change what"
            + " runs, only the values it runs with: a v3 query writes $name where a value goes, a"
            + " v2 query uses the name as a Flux variable (from(bucket: bucket)). A result is sent"
            + " whole or not at all: more than Most rows, or an answer of more than 4 MiB, goes to"
            + " the error output in words. A query that may have reached InfluxDB is never sent"
            + " again. Flux rows are objects by column name (with _time, _value, _field,"
            + " _measurement and table), typed by the datatype InfluxDB gives each column; an empty"
            + " cell is null. SQL rows are the objects InfluxDB answers with. In a simulation the"
            + " query is run and only the first 5 rows are shown, except a Flux query that is not"
            + " known to be read-only (it imports anything but array, date, dict, json, math, regexp,"
            + " strings, timezone, types, universe, schema or v1, or uses the name to or host:), which is not run."
            + Help.NOT_TRIED)
public class InfluxdbQuery implements ProcessNode<InfluxdbQuery.Config> {

  /** One parameter: a name the query uses and where its value comes from. */
  public record Parameter(
      @Field(label = "Name", required = true, help = "The name the query uses: $name in SQL (write it without the $ here), or name as a Flux variable.") String name,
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
              help = "Where the value is in the message, for example payload.sensor.")
          String path,
      @Field(
              label = "Value",
              kind = FieldKind.JSON,
              showWhen = "from=value",
              help = "The value, as JSON: 42, \"text\", true.")
          JsonNode value) {}

  public record Config(
      @Field(
              label = "InfluxDB",
              kind = FieldKind.SERVICE,
              serviceType = "influxdb",
              required = true,
              help = "The InfluxDB service to query.")
          String service,
      @Field(
              label = "Query",
              kind = FieldKind.CODE,
              language = "text",
              required = true,
              defaultValue = "\"from(bucket: \\\"example\\\") |> range(start: -1h) |> limit(n: 10)\"",
              help =
                  "Flux on a v2 service, SQL on a v3 service. Put a value from the message in a"
                      + " parameter and use its name: $name in SQL (SELECT * FROM cpu WHERE host ="
                      + " $host), a Flux variable in Flux (|> filter(fn: (r) => r.host == host)). The"
                      + " query is never filled in from the message ({{…}} is refused). Read large"
                      + " results in pieces: Flux range() and limit(), SQL WHERE and LIMIT.")
          String query,
      @Field(
              label = "Bucket or database",
              help =
                  "v3 only: the database to query. Empty: the service's. A Flux query names its"
                      + " bucket itself, in from(bucket: \"...\").")
          String bucket,
      @Field(
              label = "Parameters",
              kind = FieldKind.ROWS,
              help =
                  "One row for each name the query uses. A value from the message that is missing"
                      + " refuses the message. Values are text, numbers or true/false.")
          List<Parameter> parameters,
      @Field(
              label = "Result",
              kind = FieldKind.SELECT,
              options = {"rows", "first-row", "row-count", "nothing"},
              defaultValue = "\"rows\"",
              help =
                  "rows: a list of objects, one for each row. first-row: the first row as an"
                      + " object, or null if there is none. row-count: how many rows. nothing: the"
                      + " message goes on as it came (the query ran).")
          String result,
      @Field(
              label = "Result path",
              kind = FieldKind.PATH,
              defaultValue = "\"payload\"",
              showWhen = "result!=nothing",
              help = "Where the result goes on the message.")
          String resultPath,
      @Field(
              label = "Most rows",
              kind = FieldKind.NUMBER,
              defaultValue = "10000",
              help =
                  "The most rows a result may have (1 to 100,000). A result with more is not cut"
                      + " short: the message goes to the error output in words. An answer of more"
                      + " than 4 MiB is refused too.")
          Integer mostRows,
      @Field(
              label = "Time limit (seconds)",
              kind = FieldKind.NUMBER,
              defaultValue = "30",
              help =
                  "How long the query may take to answer (1 to 300). Past it the message goes to"
                      + " the error output; the query is not sent again.")
          Integer timeLimitSeconds) {}

  /** The most an answer may be: what a result may cost as the server counts messages. */
  static final long MOST_RESULT_BYTES = 4L << 20;

  static final int DEFAULT_MOST_ROWS = 10_000;
  static final int MOST_MOST_ROWS = 100_000;
  static final int DEFAULT_TIME_LIMIT = 30;
  static final int MOST_TIME_LIMIT = 300;
  static final int PREVIEW_ROWS = 5;

  private static final JsonNodeFactory F = JsonNodeFactory.instance;
  private static final Pattern IDENTIFIER = Pattern.compile("[A-Za-z_][A-Za-z0-9_]*");

  /** Packages a simulated Flux query may import: none reaches out or writes. */
  static final Set<String> READ_ONLY_IMPORTS =
      Set.of("array", "date", "dict", "json", "math", "regexp", "strings", "timezone", "types", "universe",
          "influxdata/influxdb/schema", "influxdata/influxdb/v1");

  private static final Pattern IMPORTS =
      Pattern.compile("(?s)\\bimport\\s*(?:\\(([^)]*)\\)|(?:[A-Za-z_]\\w*\\s+)?(\"[^\"]*\"))");
  private static final Pattern QUOTED = Pattern.compile("\"([^\"]*)\"");
  /** Things of the language itself that write or read another server: to(), and from(host: ...). */
  private static final Pattern FLUX_ACTS = Pattern.compile("\\bto\\b|\\b(?:host|token)\\s*:|\\bimport\\b(?!\\s*[(\"A-Za-z_])");

  private static final Pattern SQL_READ = Pattern.compile("(?is)\\A(?:\\s|--[^\\n]*\\n|/\\*.*?\\*/)*\\(*\\s*(select|with|show|explain|values)\\b");

  /** Why a simulation does not run this SQL: only a SELECT (or WITH, SHOW, EXPLAIN, VALUES) is run. */
  static String notRunSql(String query) {
    return SQL_READ.matcher(query).find() ? null : "it does not start with SELECT, WITH, SHOW, EXPLAIN or VALUES";
  }

  /** Why a simulation does not run this Flux query, or null when it may (every import is read-only). */
  static String notRunInSimulation(String query) {
    if (FLUX_ACTS.matcher(query).find()) return "it uses the name to (which writes, also when bound to another name), a host: or token:, or an import it cannot read";
    var m = IMPORTS.matcher(query);
    while (m.find()) {
      var q = QUOTED.matcher(m.group(1) != null ? m.group(1) : m.group(2));
      while (q.find())
        if (!READ_ONLY_IMPORTS.contains(q.group(1))) return "it imports " + q.group(1) + ", which is not known to be read-only";
    }
    return null;
  }

  // ------------------------------------------------------------------ the draft check

  @Override
  public boolean skipsTlsChecks(Config c, ServiceView services) {
    InfluxdbService.Target t = InfluxdbService.of(services, c.service());
    return t != null && t.skipTlsChecks();
  }

  @Override
  public List<Problem> validate(Config c, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    String q = c.query() == null ? "" : c.query();
    if (q.isBlank()) problems.add(Problem.error("query", "There is no query to run."));
    int at = q.indexOf("{{");
    if (at >= 0) {
      int line = 1 + (int) q.substring(0, at).chars().filter(ch -> ch == '\n').count();
      int column = at - q.lastIndexOf('\n', at - 1);
      problems.add(
          Problem.error(
              "query",
              line,
              column,
              "The query is never filled in from the message: a message could then change what the"
                  + " query does. Give the value a row in Parameters and use its name."));
    }
    Support.checkPath("resultPath", c.resultPath(), true, problems);
    Set<String> given = new HashSet<>();
    List<Parameter> rows = c.parameters() == null ? List.of() : c.parameters();
    for (int i = 0; i < rows.size(); i++) {
      Parameter p = rows.get(i);
      String f = "parameters[" + i + "]";
      if (p == null || Support.blank(p.name())) {
        problems.add(Problem.error(f + ".name", "Give the parameter's name."));
        continue;
      }
      String name = p.name().strip();
      if (name.startsWith("$")) name = name.substring(1);
      if (!IDENTIFIER.matcher(name).matches())
        problems.add(Problem.error(f + ".name", "A parameter's name is letters, digits and _, not starting with a digit."));
      if (!given.add(name)) problems.add(Problem.error(f + ".name", "There are two rows for " + name + "."));
      if (!"value".equals(p.from())) {
        if (Support.blank(p.path())) problems.add(Problem.error(f + ".path", "Give the path of " + name + "'s value in the message."));
        else if (!Path.isValid(p.path().strip())) problems.add(Problem.error(f + ".path", "Not a valid path."));
      } else if (p.value() == null || p.value().isNull() || p.value().isArray() || p.value().isObject()) {
        problems.add(Problem.error(f + ".value", "A parameter's value is a text, a number or true/false."));
      }
    }
    String r = c.result() == null ? "rows" : c.result();
    if (!List.of("rows", "first-row", "row-count", "nothing").contains(r))
      problems.add(Problem.error("result", "Result is rows, first-row, row-count or nothing."));
    if (c.mostRows() != null && (c.mostRows() < 1 || c.mostRows() > MOST_MOST_ROWS))
      problems.add(Problem.error("mostRows", "Most rows is 1 to " + MOST_MOST_ROWS + "."));
    if (c.timeLimitSeconds() != null && (c.timeLimitSeconds() < 1 || c.timeLimitSeconds() > MOST_TIME_LIMIT))
      problems.add(Problem.error("timeLimitSeconds", "Time limit is 1 to " + MOST_TIME_LIMIT + " seconds."));
    return problems;
  }

  // ------------------------------------------------------------------ a message

  @Override
  public Outputs onMessage(Message in, NodeHost<Config> host) throws Exception {
    Config c = host.config();
    InfluxdbService.Target t = InfluxdbService.of(host, c.service());
    String query = c.query() == null ? "" : c.query().strip();
    if (query.isEmpty()) throw new NodeError("There is no query to run.");
    String result = Support.blank(c.result()) ? "rows" : c.result().strip();
    int most = c.mostRows() == null ? DEFAULT_MOST_ROWS : c.mostRows();
    int limit = c.timeLimitSeconds() == null ? DEFAULT_TIME_LIMIT : c.timeLimitSeconds();
    if (most < 1 || most > MOST_MOST_ROWS) throw new NodeError("Most rows is 1 to " + MOST_MOST_ROWS + ".");
    if (limit < 1 || limit > MOST_TIME_LIMIT) throw new NodeError("The time limit is 1 to " + MOST_TIME_LIMIT + " seconds.");
    ObjectNode params = parameters(c, in);

    KitRequest request = t.v3() ? sql(t, c, query, params) : flux(t, query, params);
    String notRun = !host.simulating() ? null : t.v3() ? notRunSql(query) : notRunInSimulation(query);
    if (notRun != null) {
      host.log().info("Simulated: this Flux query is not run, because " + notRun + ": a query that could write or reach another server is never run in a simulation.");
      return Outputs.to("out", in);
    }

    List<JsonNode> rows;
    try (KitHttp http = Api.client(host, t, Duration.ofSeconds(limit), MOST_RESULT_BYTES);
        MemoryLease lease = host.memory().reserve(64L << 10)) {
      try (KitAnswer a = send(http, request)) {
        rows = t.v3() ? sqlRows(a, most, host, lease) : fluxRows(a, most, host, lease);
      }
    }
    int total = rows.size();
    if (host.simulating() && rows.size() > PREVIEW_ROWS) rows = rows.subList(0, PREVIEW_ROWS);
    host.log().info((host.simulating() ? "Simulated: " : "") + "The query gave " + Support.count(total, "row")
        + (rows.size() < total ? "; the first " + rows.size() + " are shown." : "."));
    JsonNode value =
        switch (result) {
          case "rows" -> {
            ArrayNode a = F.arrayNode();
            rows.forEach(a::add);
            yield a;
          }
          case "first-row" -> rows.isEmpty() ? F.nullNode() : rows.getFirst();
          case "row-count" -> F.numberNode(total);
          case "nothing" -> null;
          default -> throw new NodeError("Result is rows, first-row, row-count or nothing.");
        };
    if (value == null) return Outputs.to("out", in);
    String path = Support.blank(c.resultPath()) ? "payload" : c.resultPath();
    return Outputs.to("out", Support.write(in, path, value));
  }

  private static KitAnswer send(KitHttp http, KitRequest r) throws NodeError {
    try {
      return http.send(r);
    } catch (CallFailed e) {
      if (e.kind() == CallFailed.Kind.TOO_LARGE)
        throw new NodeError(
            "InfluxDB's answer is more than " + Support.mib(MOST_RESULT_BYTES) + ", the most a result may be."
                + " Nothing was cut: narrow the query (a shorter range, a window or limit in Flux; WHERE and LIMIT in SQL).", e);
      throw e;
    }
  }

  // ------------------------------------------------------------------ the requests

  private static KitRequest flux(InfluxdbService.Target t, String query, ObjectNode params) throws NodeError {
    ObjectNode body = F.objectNode();
    body.put("query", query);
    body.put("type", "flux");
    ObjectNode dialect = body.putObject("dialect");
    dialect.putArray("annotations").add("datatype");
    dialect.put("header", true).put("delimiter", ",").put("commentPrefix", "#").put("dateTimeFormat", "RFC3339");
    if (!params.isEmpty()) {
      ObjectNode extern = body.putObject("extern");
      extern.put("type", "File");
      extern.putNull("package");
      extern.putNull("imports");
      ArrayNode statements = extern.putArray("body");
      for (var e : params.properties()) {
        ObjectNode s = statements.addObject().put("type", "OptionStatement");
        ObjectNode assignment = s.putObject("assignment").put("type", "VariableAssignment");
        assignment.putObject("id").put("type", "Identifier").put("name", e.getKey());
        assignment.set("init", literal(e.getKey(), e.getValue()));
      }
    }
    return KitRequest.post("/api/v2/query").query("org", t.orgForV2()).header("Accept", "application/csv").json(body);
  }

  /** A Flux literal for a value. */
  private static ObjectNode literal(String name, JsonNode v) throws NodeError {
    ObjectNode l = F.objectNode();
    if (v.isString()) return l.put("type", "StringLiteral").put("value", v.asString());
    if (v.isBoolean()) return l.put("type", "BooleanLiteral").put("value", v.asBoolean());
    if (v.isIntegralNumber() && v.canConvertToLong()) return l.put("type", "IntegerLiteral").put("value", Long.toString(v.longValue()));
    if (v.isNumber()) {
      double d = v.doubleValue();
      if (Double.isNaN(d) || Double.isInfinite(d)) throw new NodeError("The parameter " + name + " is not a finite number.");
      return l.put("type", "FloatLiteral").put("value", d);
    }
    throw new NodeError("The parameter " + name + " is not a text, a number or true/false.");
  }

  private static KitRequest sql(InfluxdbService.Target t, Config c, String query, ObjectNode params) throws NodeError {
    ObjectNode body = F.objectNode();
    body.put("db", t.bucketFor(c.bucket()));
    body.put("q", query);
    body.put("format", "json");
    if (!params.isEmpty()) body.set("params", params);
    return KitRequest.post("/api/v3/query_sql").header("Accept", "application/json").json(body);
  }

  /** The parameters' values, by name. */
  private static ObjectNode parameters(Config c, Message in) throws NodeError {
    ObjectNode out = F.objectNode();
    if (c.parameters() == null) return out;
    for (Parameter p : c.parameters()) {
      if (p == null || Support.blank(p.name())) continue;
      String name = p.name().strip();
      if (name.startsWith("$")) name = name.substring(1);
      if (!IDENTIFIER.matcher(name).matches())
        throw new NodeError("The parameter name '" + name + "' is letters, digits and _, not starting with a digit.");
      JsonNode v;
      if ("value".equals(p.from())) v = p.value();
      else {
        if (Support.blank(p.path())) throw new NodeError("The parameter " + name + " has no path.");
        v = Support.read(in, p.path());
        if (v == null || v.isMissingNode())
          throw new NodeError("The parameter " + name + " has no value: there is nothing at " + p.path().strip() + " in the message.");
      }
      if (v == null || v.isNull() || v.isArray() || v.isObject())
        throw new NodeError("The parameter " + name + " is not a text, a number or true/false.");
      out.set(name, v);
    }
    return out;
  }

  // ------------------------------------------------------------------ the answers

  private static List<JsonNode> fluxRows(KitAnswer a, int most, NodeHost<Config> host, MemoryLease lease) throws NodeError {
    lease.grow(Math.max(1, a.size()) * 3L); // the rows are built from the answer's text: about three times its size
    try {
      return new ArrayList<>(FluxCsv.rows(new ByteArrayInputStream(a.bytes()), most));
    } catch (FluxCsv.TooMany e) {
      throw tooMany(most);
    }
  }

  private static List<JsonNode> sqlRows(KitAnswer a, int most, NodeHost<Config> host, MemoryLease lease) throws NodeError {
    JsonNode body = a.json(); // counted in working memory as it is parsed
    if (!body.isArray()) throw new NodeError("InfluxDB's answer is not a list of rows.");
    if (body.size() > most) throw tooMany(most);
    List<JsonNode> rows = new ArrayList<>(body.size());
    body.forEach(rows::add);
    return rows;
  }

  private static NodeError tooMany(int most) {
    return new NodeError(
        "The query gives more than Most rows (" + most + "). Nothing was cut: narrow the query (a shorter"
            + " range, a window or limit in Flux; WHERE and LIMIT in SQL), or raise Most rows.");
  }
}
