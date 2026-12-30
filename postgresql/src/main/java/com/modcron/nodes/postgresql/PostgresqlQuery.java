// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.postgresql;

import com.modcron.node.Attachment;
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
import com.modcron.node.WaitCancelled;
import com.modcron.node.ServiceView;
import com.modcron.node.TlsTrust;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;

/**
 * PostgreSQL Query: runs the node's own SQL with values from the message bound to {@code :name}
 * parameters, on a connection of its service's pool, and puts the result on the message.
 *
 * <p>The rules it keeps:
 *
 * <ul>
 *   <li>The SQL is the node's, never the message's: a message only gives values, bound as
 *       parameters. The draft check refuses <code>{{</code> in the SQL.
 *   <li>A statement that may have reached the server is never sent again. Only a connection that
 *       fails before the node's own SQL was sent is replaced, once, by another of the pool.
 *   <li>A result is whole or refused in words, never cut: rows past Most rows or past {@link
 *       #MOST_RESULT_BYTES} (as the server counts messages) refuse the message, and the statement's
 *       changes are rolled back.
 *   <li>The rows are read with a server-side cursor, {@link #FETCH_ROWS} at a time, in working
 *       memory reserved before the first fetch and grown as they are built.
 * </ul>
 */
@NodeType(
    id = "postgresql-query",
    name = "PostgreSQL Query",
    shortName = "PostgreSQL",
    category = "databases",
    icon = "database",
    description =
        "Runs SQL on a PostgreSQL database, with values from the message bound to :name"
            + " parameters, and puts the rows, the first row or the row count on the message."
            + " The SQL is the node's own: it is never filled in from the message, so a message"
            + " can never change what runs, only the values it runs with. A result is sent whole or"
            + " not at all: more than Most rows, or more than about 4 MB, goes to the error output"
            + " in words, and the statement's changes are rolled back. A statement that may have"
            + " reached the database is not sent again."
            + " A statement still running when the stop wait of a deploy or stop ends goes to the"
            + " error output as interrupted and is not committed. It may still have been carried"
            + " out: if it was already being committed, or, for a single statement with Result"
            + " nothing and no transaction, already sent. Check before sending it again."
            + " Errors go to the error output with the"
            + " SQLSTATE and the database's own message. In a test run only a plain SELECT runs,"
            + " read-only and rolled back, showing its first 5 rows; anything else shows the SQL"
            + " and the values it would bind. Types: numbers, text, boolean and null as they are"
            + " (smallint, integer, serial, bigint and numeric as exact JSON numbers, also past"
            + " 2^53, where JavaScript would round: cast to text in the SQL to keep such a value"
            + " as text);"
            + " timestamp with time zone as ISO 8601 with the offset of this server's time zone"
            + " (modcron.time-zone); timestamp, date and time as ISO 8601; json and jsonb as JSON;"
            + " bytea as base64 or as an attachment; uuid as text; arrays as lists. Every other"
            + " type (interval, inet, money, geometric types, xml, enums, ranges …) is its text form.")
public class PostgresqlQuery implements ProcessNode<PostgresqlQuery.Config> {

  /** One parameter: a {@code :name} in the SQL and where its value comes from. */
  public record Parameter(
      @Field(label = "Name", required = true, help = "The name written as :name in the SQL, without the colon.")
          String name,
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
              help = "The value, as JSON: 42, \"text\", true, null, [1, 2].")
          JsonNode value) {}

  public record Config(
      @Field(
              label = "Database",
              kind = FieldKind.SERVICE,
              serviceType = "postgresql",
              required = true,
              help = "The PostgreSQL database service to run the SQL on.")
          String service,
      @Field(
              label = "SQL",
              kind = FieldKind.CODE,
              language = "sql",
              required = true,
              defaultValue = "\"SELECT now() AS now\"",
              help =
                  "The SQL to run. Write :name where a value from the message goes, and give it a"
                      + " row in Parameters: the value is sent to the database apart from the"
                      + " SQL, so nothing in a message can change what the SQL does. The SQL is"
                      + " never filled in from the message ({{…}} is refused). Each value is sent"
                      + " as text and PostgreSQL reads it as the type the SQL needs there; where it"
                      + " cannot tell (SELECT :x), cast it: :x::int. A :name inside a string,"
                      + " a quoted name or a comment is not a parameter, and ::type is a cast."
                      + " Session settings a statement changes with SET stay on its pooled"
                      + " connection: use SET LOCAL inside 'Several statements in one"
                      + " transaction' instead.")
          String sql,
      @Field(
              label = "Parameters",
              kind = FieldKind.ROWS,
              help =
                  "One row for each :name in the SQL. A value from the message that is missing"
                      + " refuses the message (use a fixed value of null for NULL). A list of"
                      + " plain values is sent as a PostgreSQL array ({1,2,3}), so = ANY(:ids)"
                      + " works; any other object or list as its JSON text.")
          List<Parameter> parameters,
      @Field(
              label = "Result",
              kind = FieldKind.SELECT,
              options = {"rows", "first-row", "row-count", "nothing"},
              defaultValue = "\"rows\"",
              help =
                  "rows: a list of objects, one for each row, named by column. first-row: the"
                      + " first row as an object, or null if there is none. row-count: the number"
                      + " of rows changed (INSERT, UPDATE, DELETE) or given (SELECT). nothing:"
                      + " the message goes on as it came. rows, first-row and row-count run in a"
                      + " transaction of their own; statements that cannot run in a transaction"
                      + " (VACUUM, CREATE INDEX CONCURRENTLY) need nothing.")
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
              showWhen = "result=rows",
              help =
                  "The most rows a result may have (1 to 100,000). A result with more is not cut"
                      + " short: the message goes to the error output in words and the"
                      + " statement's changes are rolled back. A result is also refused past about"
                      + " 4 MB as the server counts messages, which usually comes first for"
                      + " rows of more than a few short columns: read large tables in pages with"
                      + " LIMIT and a WHERE on the last key read.")
          Integer mostRows,
      @Field(
              label = "bytea as attachment",
              kind = FieldKind.BOOLEAN,
              defaultValue = "false",
              showWhen = "result=rows|first-row",
              help =
                  "Off: a bytea value is base64 text. On: it becomes an attachment of the message,"
                      + " named after the column and the row (photo-1 for the first row of the column photo;"
                      + " in an array also the element's place: photo-1-2), and the value is that name.")
          Boolean byteaAsAttachment,
      @Field(
              label = "Transaction",
              kind = FieldKind.SELECT,
              options = {"per-message", "several-statements"},
              defaultValue = "\"per-message\"",
              help =
                  "per-message: the SQL is one statement. several-statements: the SQL holds"
                      + " statements separated by ;, run in one transaction, all or nothing: an"
                      + " error in any rolls back all of them. The result is the last"
                      + " statement's.")
          String transaction,
      @Field(
              label = "Time limit (seconds)",
              kind = FieldKind.NUMBER,
              defaultValue = "30",
              help =
                  "How long each statement may run (1 to 300), as PostgreSQL's statement_timeout."
                      + " Past it the database cancels the statement and the message goes to the"
                      + " error output.")
          Integer timeLimitSeconds) {}

  /** Rows fetched from the server at a time. */
  static final int FETCH_ROWS = 500;

  /** The most a result may cost as the server counts messages. */
  static final long MOST_RESULT_BYTES = 4L << 20;

  /** The rows a test run shows. */
  static final int PREVIEW_ROWS = 5;

  static final int DEFAULT_MOST_ROWS = 10_000;
  static final int MOST_MOST_ROWS = 100_000;
  static final int DEFAULT_TIME_LIMIT = 30;
  static final int MOST_TIME_LIMIT = 300;

  /** Working memory a statement reserves before it runs: the most one fetch holds in the driver. */
  static final long FETCH_RESERVE = PgDataSource.FETCH_BUFFER_BYTES;

  private static final JsonNodeFactory F = JsonNodeFactory.instance;

  private volatile Settings settings;
  private volatile NodeError notUsable;
  private volatile String serviceName;
  private Pools.Link link;
  /** In a test run: the TLS socket factory for its one connection (no pool is opened). */
  private volatile javax.net.ssl.SSLSocketFactory testRunTls;
  private volatile ConnectionLease place;

  /** Which alarm this node has up, if any. */
  private enum Alarm { NONE, UNREACHABLE, NO_ROOM }

  private volatile Alarm alarm = Alarm.NONE;

  @Override
  public void start(NodeHost<Config> host) throws Exception {
    serviceName = host.config().service();
    try {
      Settings s = PostgresqlService.of(host, serviceName);
      var tls = host.tlsSocketFactory(s.checksCertificate() ? TlsTrust.VERIFIED : TlsTrust.UNVERIFIED);
      // a test run opens no pool and takes no place in the server's connections share: it makes
      // one connection of its own, closed at once
      if (host.simulating()) testRunTls = tls;
      else link = Pools.open(s, tls);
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
    Settings s = PostgresqlService.of(services, c.service());
    return s != null && s.skipTlsChecks() && !s.tls().equals("disable");
  }

  @Override
  public List<ConnectionNeed> connections(Config c, ServiceView services) {
    Settings s = PostgresqlService.of(services, c.service());
    return s == null ? List.of() : List.of(s.poolNeed());
  }

  // ------------------------------------------------------------------ the draft check

  @Override
  public List<Problem> validate(Config c, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    String sql = c.sql() == null ? "" : c.sql();
    int at = sql.indexOf("{{");
    if (at >= 0) {
      int line = 1 + (int) sql.substring(0, at).chars().filter(ch -> ch == '\n').count();
      int column = at - sql.lastIndexOf('\n', at - 1);
      problems.add(
          Problem.error(
              "sql",
              line,
              column,
              "The SQL is never filled in from the message: a message could then change what"
                  + " the SQL does. Write :name where a value goes and give it a row in"
                  + " Parameters."));
    }
    SqlText.Parsed parsed = SqlText.parse(sql);
    if (parsed.problem() != null) {
      problems.add(Problem.error("sql", parsed.line(), parsed.column(), parsed.problem()));
      return problems;
    }
    if (parsed.statements().isEmpty()) {
      problems.add(Problem.error("sql", "There is no SQL to run."));
    } else if (!several(c) && parsed.statements().size() > 1) {
      problems.add(
          Problem.error(
              "sql",
              parsed.statements().get(1).line(),
              1,
              "This is a second statement: with Transaction per-message the SQL is one statement."
                  + " Choose several-statements to run them in one transaction."));
    }
    Set<String> given = new HashSet<>();
    List<Parameter> rows = c.parameters() == null ? List.of() : c.parameters();
    for (int i = 0; i < rows.size(); i++) {
      Parameter p = rows.get(i);
      String field = "parameters[" + i + "]";
      if (p == null || p.name() == null || p.name().isBlank()) {
        problems.add(Problem.error(field + ".name", "Give the parameter's name, as written after : in the SQL."));
        continue;
      }
      String name = p.name().strip();
      if (name.startsWith(":")) name = name.substring(1);
      if (!given.add(name)) problems.add(Problem.error(field + ".name", "There are two rows for :" + name + "."));
      if (!fromValue(p)) {
        if (p.path() == null || p.path().isBlank())
          problems.add(Problem.error(field + ".path", "Give the path of :" + name + "'s value in the message."));
        else if (!Path.isValid(p.path().strip()))
          problems.add(Problem.error(field + ".path", "This is not a path, such as payload.id."));
      }
      if (!parsed.parameterNames().contains(name))
        problems.add(Problem.warning(field + ".name", ":" + name + " is not in the SQL."));
    }
    for (SqlText.Statement s : parsed.statements())
      for (String name : s.parameters())
        if (!given.contains(name))
          problems.add(
              Problem.error("sql", s.line(), 1, ":" + name + " in the SQL has no row in Parameters."));
    if (c.resultPath() != null && !c.resultPath().isBlank() && !Path.isValid(c.resultPath().strip()))
      problems.add(Problem.error("resultPath", "This is not a path, such as payload."));
    if (c.mostRows() != null && (c.mostRows() < 1 || c.mostRows() > MOST_MOST_ROWS))
      problems.add(Problem.error("mostRows", "Most rows is 1 to 100,000."));
    if (c.timeLimitSeconds() != null && (c.timeLimitSeconds() < 1 || c.timeLimitSeconds() > MOST_TIME_LIMIT))
      problems.add(Problem.error("timeLimitSeconds", "The time limit is 1 to 300 seconds."));
    return problems;
  }

  private static boolean several(Config c) {
    return "several-statements".equals(c.transaction());
  }

  private static boolean fromValue(Parameter p) {
    return "value".equals(p.from());
  }

  private static String mode(Config c) {
    return c.result() == null || c.result().isBlank() ? "rows" : c.result();
  }

  // ------------------------------------------------------------------ a message

  /** A statement ready to run: its SQL for the driver and its values, in order. */
  private record Bound(SqlText.Statement statement, List<String> values) {}

  @Override
  public Outputs onMessage(Message in, NodeHost<Config> host) throws Exception {
    if (notUsable != null) throw notUsable;
    Config c = host.config();
    SqlText.Parsed parsed = SqlText.parse(c.sql());
    if (parsed.problem() != null || parsed.statements().isEmpty())
      throw new NodeError("The SQL cannot be read: " + (parsed.problem() == null ? "there is none" : parsed.problem()));
    List<Bound> statements = bind(parsed, c, in);
    if (host.simulating()) return simulate(in, host, c, statements);
    takePlace(host, c);
    int limit = timeLimit(c);
    // the most one fetch of rows holds in the driver, before any row is counted; waits for room
    // rather than refusing at once, never past the time limit
    MemoryLease memory = host.memory().reserve(FETCH_RESERVE, Duration.ofSeconds(limit));
    Result result;
    boolean retried = false;
    while (true) {
      Connection conn = borrow(host);
      Run run = new Run(conn);
      try {
        result = run(run, host, c, statements, memory, false);
        break;
      } catch (SQLException e) {
        if (!run.sent && Failures.connectionLost(e) && !retried) {
          // the node's SQL was never sent: one other connection of the pool, once
          retried = true;
          host.log().info("A pooled connection failed before the statement was sent (" + e.getSQLState() + "); trying once with another.");
          continue;
        }
        throw refusal(e, run, c);
      } finally {
        quietlyClose(conn);
      }
    }
    if (mode(c).equals("nothing")) {
      memory.close();
      return Outputs.to("out", in);
    }
    Message out = in.withValueAt(resultPath(c), result.value);
    for (Attachment a : result.attachments) out = out.withAttachment(a);
    // the lease stays open: it covers the result until the engine has sent it
    return Outputs.to("out", out);
  }

  /** What one run is doing: whether the node's own SQL has been sent on its connection. */
  private static final class Run {
    final Connection conn;
    boolean sent;
    boolean transaction;
    boolean committing;

    Run(Connection conn) {
      this.conn = conn;
    }
  }

  private record Result(JsonNode value, List<Attachment> attachments) {}

  /**
   * Asks, by a grow of nothing, whether the message is still the node's: when the stop wait of a
   * deploy or stop ends, the engine answers it at the error output and gives the working memory
   * back. The grow then throws the engine's {@link WaitCancelled}, which is let through; a server
   * that throws {@code IllegalStateException} instead gets the outcome as the node's words. A grow
   * that passes is no promise: the wait may end the moment after.
   */
  private static void stillMine(NodeHost<?> host, MemoryLease memory, String outcome) throws NodeError {
    try {
      memory.grow(0);
    } catch (WaitCancelled cut) {
      host.log().warn("The node was stopped: " + outcome);
      throw cut;
    } catch (IllegalStateException given) {
      throw new NodeError("The node was stopped (a deploy replaced it): " + outcome);
    }
  }

  private static final String NOT_COMMITTED = "the transaction was not committed, so the database rolls it back.";

  /** For a statement about to be sent. */
  private static String notSent(boolean transaction) {
    return "the statement was not sent" + (transaction ? ", and " + NOT_COMMITTED : ", so it was not carried out.");
  }

  /**
   * Runs the statements on the connection: the session settings first, then each statement, in a
   * transaction unless it is one statement whose result is not read.
   */
  private Result run(Run run, NodeHost<Config> host, Config c, List<Bound> statements, MemoryLease memory, boolean preview)
      throws SQLException, NodeError {
    int limit = timeLimit(c);
    Connection conn = run.conn;
    // a connection that stops answering is given up a little after the statement's own limit
    conn.setNetworkTimeout(Runnable::run, (int) Duration.ofSeconds(limit + 10L).toMillis());
    session(conn, host, limit);
    String mode = mode(c);
    run.transaction = preview || several(c) || !mode.equals("nothing");
    if (run.transaction) conn.setAutoCommit(false);
    boolean finished = false;
    try {
      if (preview) {
        try (Statement s = conn.createStatement()) {
          s.execute("SET TRANSACTION READ ONLY");
        }
      }
      Result result = null;
      for (int i = 0; i < statements.size(); i++) {
        boolean last = i == statements.size() - 1;
        Bound b = statements.get(i);
        try (PreparedStatement ps = conn.prepareStatement(b.statement().driverText())) {
          ps.setEscapeProcessing(false);
          for (int k = 0; k < b.values().size(); k++) {
            String v = b.values().get(k);
            if (v == null) ps.setNull(k + 1, Types.OTHER); // of no stated type, as the text values are
            else ps.setString(k + 1, v);
          }
          if (last && (mode.equals("rows") || mode.equals("first-row") || mode.equals("row-count"))) {
            ps.setFetchSize(mode.equals("first-row") ? 1 : FETCH_ROWS);
            if (mode.equals("first-row")) ps.setMaxRows(1);
            if (preview) ps.setMaxRows(mode.equals("first-row") ? 1 : PREVIEW_ROWS);
          }
          stillMine(host, memory, notSent(run.transaction));
          run.sent = true; // from here on, the statement may have reached the server
          boolean rows = ps.execute();
          if (last) result = result(ps, rows, host, c, memory);
          else drain(ps, rows);
        }
      }
      if (run.transaction) {
        if (preview) conn.rollback();
        else {
          stillMine(host, memory, NOT_COMMITTED);
          run.committing = true;
          conn.commit();
        }
      }
      finished = true;
      return result;
    } finally {
      // however the run ended early, the engine's own signal (an Error) included: nothing is kept
      if (!finished && run.transaction) quietlyRollBack(conn);
    }
  }

  /** The session settings of a run: its time limit, and this server's time zone. */
  private static void session(Connection conn, NodeHost<?> host, int limitSeconds) throws SQLException {
    String timeout = "SET statement_timeout = " + (limitSeconds * 1000L);
    String zone = timeZone(host.timeZone());
    try (Statement s = conn.createStatement()) {
      s.execute(timeout + "; " + zone);
    } catch (SQLException e) {
      if (!"22023".equals(e.getSQLState())) throw e;
      // the database does not know this server's time zone by name: its own stays; the values
      // are still written with this server's offset
      try (Statement s = conn.createStatement()) {
        s.execute(timeout);
      }
    }
  }

  /** {@code SET TimeZone} for this zone; an offset as an interval (PostgreSQL reads '+02' the POSIX way, west). */
  static String timeZone(ZoneId zone) {
    ZoneId z = zone == null ? ZoneOffset.UTC : zone.normalized();
    if (z instanceof ZoneOffset o) {
      int s = o.getTotalSeconds();
      return "SET TIME ZONE INTERVAL '" + (s < 0 ? "-" : "+") + String.format("%02d:%02d", Math.abs(s) / 3600, Math.abs(s) % 3600 / 60) + "' HOUR TO MINUTE";
    }
    return "SET TIME ZONE '" + z.getId().replace("'", "''") + "'";
  }

  /** Reads and drops what a statement that is not the last gives. */
  private static void drain(PreparedStatement ps, boolean rows) throws SQLException {
    while (rows || ps.getUpdateCount() != -1) {
      if (rows) try (ResultSet r = ps.getResultSet()) { /* closed unread */ }
      rows = ps.getMoreResults();
    }
  }

  /** The result of the last statement, as its Result says. */
  private Result result(PreparedStatement ps, boolean rows, NodeHost<Config> host, Config c, MemoryLease memory)
      throws SQLException, NodeError {
    String mode = mode(c);
    switch (mode) {
      case "nothing" -> {
        return new Result(F.nullNode(), List.of());
      }
      case "row-count" -> {
        if (!rows) return new Result(F.numberNode(Math.max(0, ps.getLargeUpdateCount())), List.of());
        long n = 0;
        try (ResultSet r = ps.getResultSet()) {
          while (r.next()) n++;
        }
        return new Result(F.numberNode(n), List.of());
      }
      default -> {
        if (!rows)
          return new Result(mode.equals("rows") ? F.arrayNode() : F.nullNode(), List.of());
        try (ResultSet r = ps.getResultSet()) {
          return rows(r, host, c, memory, mode.equals("first-row"));
        }
      }
    }
  }

  /** The rows of a result set, counted as they are built: whole, or refused in words. */
  private Result rows(ResultSet r, NodeHost<Config> host, Config c, MemoryLease memory, boolean first)
      throws SQLException, NodeError {
    ResultSetMetaData meta = r.getMetaData();
    int columns = meta.getColumnCount();
    String[] names = new String[columns];
    String[] types = new String[columns];
    Set<String> seen = new HashSet<>();
    for (int i = 0; i < columns; i++) {
      names[i] = meta.getColumnLabel(i + 1);
      types[i] = Values.baseType(meta.getColumnTypeName(i + 1));
      if (!seen.add(names[i]))
        throw new NodeError(
            "Two columns of the result are both named "
                + names[i]
                + ": a row would hold only one of them. Give each its own name with AS.");
    }
    int most = first ? 1 : c.mostRows() == null ? DEFAULT_MOST_ROWS : c.mostRows();
    ZoneId zone = host.timeZone();
    List<Attachment> attachments = new ArrayList<>();
    long[] attached = {0};
    int[] rowNumber = {0};
    Values.Bytes bytes =
        Boolean.TRUE.equals(c.byteaAsAttachment())
            ? (column, position, value) -> {
                String name = column + "-" + rowNumber[0] + position;
                memory.grow(value.length);
                attachments.add(memory.attachment(name, "application/octet-stream", value));
                attached[0] += value.length;
                return name;
              }
            : null;
    ArrayNode list = F.arrayNode();
    long cost = Cost.ARRAY;
    long reserved = memory.bytes() - FETCH_RESERVE; // what the rows have of the reservation so far
    while (r.next()) {
      rowNumber[0]++;
      if (rowNumber[0] > most)
        throw new NodeError(
            "The result has more than "
                + String.format("%,d", most)
                + " rows (Most rows): nothing was sent on, and the statement's changes, if any,"
                + " were rolled back. Narrow the query (WHERE, LIMIT), or raise Most rows.");
      ObjectNode row = F.objectNode();
      long rowCost = Cost.OBJECT + Cost.ELEMENT;
      for (int i = 0; i < columns; i++) {
        // a bytea attachment grows the reservation by its size: Overloaded, in the server's words
        JsonNode v = Values.read(r, i + 1, types[i], names[i], zone, bytes);
        row.set(names[i], v);
        rowCost += Cost.FIELD + Cost.of(v);
      }
      cost += rowCost;
      if (cost + attached[0] > MOST_RESULT_BYTES)
        throw new NodeError(
            "The result comes to more than about 4 MB as the server counts messages (at row "
                + String.format("%,d", rowNumber[0])
                + "): nothing was sent on, and the statement's changes, if any, were rolled back."
                + " Narrow the query, choose fewer columns, or read it in pages (LIMIT, and a"
                + " WHERE on the last key read).");
      if (cost > reserved) {
        long more = Math.max(cost - reserved, 1L << 20);
        memory.grow(more); // Overloaded, in the server's words, when there is no room
        reserved += more;
      }
      list.add(row);
    }
    if (first) return new Result(list.isEmpty() ? F.nullNode() : list.get(0), attachments);
    return new Result(list, attachments);
  }

  // ------------------------------------------------------------------ binding

  private static List<Bound> bind(SqlText.Parsed parsed, Config c, Message in) throws NodeError {
    Map<String, Parameter> byName = new LinkedHashMap<>();
    if (c.parameters() != null)
      for (Parameter p : c.parameters())
        if (p != null && p.name() != null && !p.name().isBlank()) {
          String name = p.name().strip();
          byName.put(name.startsWith(":") ? name.substring(1) : name, p);
        }
    Map<String, String> values = new LinkedHashMap<>();
    List<Bound> out = new ArrayList<>();
    for (SqlText.Statement s : parsed.statements()) {
      List<String> bound = new ArrayList<>();
      for (String name : s.parameters()) {
        if (!values.containsKey(name)) values.put(name, Values.bound(value(byName.get(name), name, in)));
        bound.add(values.get(name));
      }
      out.add(new Bound(s, bound));
    }
    return out;
  }

  private static JsonNode value(Parameter p, String name, Message in) throws NodeError {
    if (p == null) throw new NodeError(":" + name + " in the SQL has no row in Parameters.");
    if (fromValue(p)) return p.value() == null ? F.nullNode() : p.value();
    String path = p.path() == null ? "" : p.path().strip();
    JsonNode v;
    try {
      v = in.valueAt(path);
    } catch (IllegalArgumentException e) {
      throw new NodeError("The path of :" + name + " cannot be read: " + Why.of(e));
    }
    if (v == null || v.isMissingNode())
      throw new NodeError(
          "The message has no value at "
              + path
              + " for :"
              + name
              + ". Nothing was run. (For NULL, send null there, or give a fixed value of null.)");
    return v;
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
          host.alarm("No room for this node's database connections: " + Why.of(e) + " Trying again with each message.");
        }
        if (!host.now().plusSeconds(wait).isBefore(end))
          throw new NodeError("Not run: " + Why.of(e), e);
        host.sleep(Duration.ofSeconds(wait));
        wait = Math.min(wait * 2, 30);
      }
    }
  }

  /** A connection of the pool; a database that cannot be reached raises the alarm. */
  private Connection borrow(NodeHost<Config> host) throws NodeError {
    try {
      Connection conn = link.connection();
      if (alarm == Alarm.UNREACHABLE) {
        alarm = Alarm.NONE;
        host.clearAlarm();
        host.log().info("Connected to the database of service " + serviceName + " again.");
      }
      return conn;
    } catch (SQLException e) {
      String cause = Failures.connectCause(e);
      String words =
          cause != null
              ? "Cannot reach the database of service " + serviceName + ": " + cause + "."
              : Failures.noConnection(serviceName, e, settings.mostConnections(), Pools.WAIT_SECONDS);
      if (cause == null && !Failures.poolWait(e, settings.mostConnections()))
        host.log().warn("A connection could not be made; the error types: " + Failures.typesOf(e));
      if (cause != null) {
        alarm = Alarm.UNREACHABLE;
        host.alarm(words + " Each message tries again.");
      }
      throw new NodeError("Not run: " + words, e);
    }
  }

  /** A failed run in words. */
  private static NodeError refusal(SQLException e, Run run, Config c) {
    String state = e.getSQLState();
    if ("57014".equals(state))
      return new NodeError(
          "The statement ran past its time limit of "
              + timeLimit(c)
              + " s and was cancelled by the database"
              + (run.transaction ? "; its changes were rolled back." : "."),
          e);
    if (e.getMessage() != null && e.getMessage().contains("maxResultBuffer"))
      return new NodeError(
          "The result comes to more than about 4 MB (one fetch of rows was larger than "
              + (PgDataSource.FETCH_BUFFER_BYTES >> 20)
              + " MB): nothing was sent on, and the statement's changes, if any, were rolled"
              + " back. Narrow the query, choose fewer columns, or read it in pages.",
          e);
    if (Failures.connectionLost(e)) {
      if (run.sent)
        return new NodeError(
            "The connection to the database was lost while the statement ran"
                + (run.committing
                    ? " as it was being committed: it may have been committed, so check before sending it again (it was not sent again)."
                    : run.transaction
                    ? ": its transaction was not committed, so the database rolls it back. It was not sent again."
                    : ": it may or may not have taken effect, so it was not sent again.")
                + " ["
                + state
                + "]",
            e);
      return new NodeError("The connection to the database was lost before the statement was sent: nothing was run. [" + state + "]", e);
    }
    return new NodeError(Failures.serverWords(e) + (run.transaction ? " Its transaction was rolled back." : ""), e);
  }

  private static int timeLimit(Config c) {
    Integer t = c.timeLimitSeconds();
    return t == null || t < 1 ? DEFAULT_TIME_LIMIT : Math.min(t, MOST_TIME_LIMIT);
  }

  private static String resultPath(Config c) {
    return c.resultPath() == null || c.resultPath().isBlank() ? "payload" : c.resultPath().strip();
  }

  private static void quietlyClose(Connection conn) {
    try {
      conn.close(); // back to the pool, which resets it, or discards it if it failed
    } catch (SQLException | RuntimeException ignored) {
      // a connection that cannot be closed is gone
    }
  }

  private static void quietlyRollBack(Connection conn) {
    try {
      if (!conn.isClosed()) conn.rollback();
    } catch (SQLException | RuntimeException ignored) {
      // a lost connection's transaction is rolled back by the database
    }
  }

  // ------------------------------------------------------------------ a test run

  /**
   * A test run: a plain SELECT runs read-only and is always rolled back, showing its first rows;
   * anything else is shown, not run.
   */
  private Outputs simulate(Message in, NodeHost<Config> host, Config c, List<Bound> statements) throws Exception {
    String mode = mode(c);
    boolean selects = statements.stream().allMatch(b -> b.statement().isPlainSelect());
    if (!selects || !(mode.equals("rows") || mode.equals("first-row"))) {
      ObjectNode shown = F.objectNode();
      shown.put(
          "simulated",
          "Not run in a test run: only a plain SELECT with Result rows or first-row runs, read-only."
              + " This is what would be sent.");
      ArrayNode list = shown.putArray("statements");
      for (Bound b : statements) {
        ObjectNode s = list.addObject();
        s.put("sql", b.statement().text());
        ObjectNode values = s.putObject("parameters");
        for (int i = 0; i < b.values().size(); i++)
          values.put(b.statement().parameters().get(i), b.values().get(i));
      }
      host.log().info("Simulated: would run " + statements.size() + (statements.size() == 1 ? " statement" : " statements") + "; not run in a test run.");
      return Outputs.to("out", in.withValueAt(mode.equals("nothing") ? "payload.simulated" : resultPath(c), shown));
    }
    MemoryLease memory = host.memory().reserve(FETCH_RESERVE, Duration.ofSeconds(timeLimit(c)));
    Result result;
    // one short-lived connection outside the pool: no connection lease is needed, and none is
    // kept; closed as soon as the read-only transaction is rolled back
    try (PgDataSource source = new PgDataSource(settings, testRunTls)) {
      Connection conn;
      try {
        conn = source.getConnection();
      } catch (SQLException e) {
        String cause = Failures.connectCause(e);
        throw new NodeError(
            "Not run: Cannot reach the database of service "
                + serviceName
                + ": "
                + (cause != null ? cause + "." : Failures.serverWords(e)),
            e);
      }
      Run run = new Run(conn);
      try {
        result = run(run, host, c, statements, memory, true);
      } catch (SQLException e) {
        throw refusal(e, run, c);
      } finally {
        quietlyClose(conn);
      }
    }
    host.log().info("Simulated: ran the SELECT read-only and rolled it back; showing at most its first " + PREVIEW_ROWS + " rows.");
    Message out = in.withValueAt(resultPath(c), result.value);
    for (Attachment a : result.attachments) out = out.withAttachment(a);
    return Outputs.to("out", out);
  }
}
