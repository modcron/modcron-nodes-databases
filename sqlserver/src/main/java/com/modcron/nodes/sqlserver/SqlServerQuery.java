// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.sqlserver;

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
import com.modcron.node.ServiceView;
import com.modcron.node.TlsTrust;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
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
 * SQL Server Query: runs the node's own SQL with values from the message bound to {@code :name}
 * parameters, on a connection of its service's pool, and puts the result on the message.
 *
 * <p>The rules it keeps:
 *
 * <ul>
 *   <li>The SQL is the node's, never the message's: a message only gives values, bound as
 *       parameters. The draft check refuses <code>{{</code> in the SQL.
 *   <li>A statement that may have reached the server is never sent again. Only a connection that
 *       fails before the node's own SQL was sent is replaced, once, by another of the pool.
 *   <li>The SQL runs as one batch in one transaction, committed when the batch ended well and
 *       rolled back otherwise.
 *   <li>A result is whole or refused in words, never cut: rows past Most rows or past {@link
 *       #MOST_RESULT_BYTES} (as the server counts messages) refuse the message, and the batch's
 *       changes are rolled back.
 *   <li>The rows are read from the driver's stream as they come, in working memory reserved before
 *       the first and grown as they are built; a large text or binary value is read in pieces,
 *       counted, and refused when the result would pass its size.
 * </ul>
 */
@NodeType(
    id = "sqlserver-query",
    name = "SQL Server Query",
    shortName = "SQL Server",
    category = "databases",
    icon = "database",
    description =
        "Runs SQL on a SQL Server database, with values from the message bound to :name"
            + " parameters, and puts the rows, the first row or the row count on the message."
            + " The SQL is the node's own: it is never filled in from the message, so a message"
            + " can never change what runs, only the values it runs with. The SQL runs as one batch"
            + " in one transaction, committed only if all of it worked. A result is sent whole or"
            + " not at all: more than Most rows, or more than about 4 MiB, goes to the error output"
            + " in words, and the batch's changes are rolled back. A batch that may have reached"
            + " the database is never sent again. Errors go to the error output with SQL Server's"
            + " own message, its error number and SQLSTATE. In a test run only a single plain SELECT (or WITH … SELECT)"
            + " runs, in a transaction that is rolled back, showing its first 5 rows; anything"
            + " else shows the SQL and the values it would bind. Types: numbers and bit as JSON"
            + " numbers and booleans (bigint, decimal, numeric and money exact, also past 2^53,"
            + " where JavaScript would round: cast to text in the SQL to keep such a value as"
            + " text); datetimeoffset as ISO 8601 with its own offset; datetime2, datetime,"
            + " smalldatetime, date and time as ISO 8601 without a zone (SQL Server keeps none); json"
            + " as JSON; binary, varbinary, image and rowversion as base64 or as an attachment;"
            + " uniqueidentifier and xml as text. Every other type (sql_variant, geography,"
            + " geometry, hierarchyid …) is the text form the driver gives.")
public class SqlServerQuery implements ProcessNode<SqlServerQuery.Config> {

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
              serviceType = "sqlserver",
              required = true,
              help = "The SQL Server database service to run the SQL on.")
          String service,
      @Field(
              label = "SQL",
              kind = FieldKind.CODE,
              language = "sql",
              required = true,
              defaultValue = "\"SELECT SYSDATETIMEOFFSET() AS now\"",
              help =
                  "The SQL to run: one batch, which may hold several statements (a DECLARE stays"
                      + " in force to the end of it). Write :name where a value from the message"
                      + " goes, and give it a row in Parameters: the value is sent to the database"
                      + " apart from the SQL, so nothing in a message can change what the SQL"
                      + " does. The SQL is never filled in from the message ({{…}} is refused)."
                      + " Text goes as nvarchar, whole numbers as bigint, other numbers as exact"
                      + " decimals, true and false as bit, null as a NULL of type nvarchar (for a binary"
                      + " column write CONVERT(varbinary(max), :x)), and an object or list as"
                      + " its JSON text (for OPENJSON(:doc)); a list of plain values becomes one"
                      + " value each, so IN (:ids) works (an empty list, or one of more than 2,000"
                      + " values, refuses the message). Dates and times go as ISO 8601 text, which"
                      + " SQL Server reads the same in every language setting. For binary, send"
                      + " hex text and use CONVERT(varbinary(max), :hex, 2). A :name inside a"
                      + " string, a quoted name, a name in brackets or a comment is not a"
                      + " parameter, and :: is not one either. GO is not SQL: it is a command of"
                      + " the sqlcmd and SSMS tools, and is refused. Session settings the SQL"
                      + " changes with SET stay on its pooled connection for the next batch.")
          String sql,
      @Field(
              label = "Parameters",
              kind = FieldKind.ROWS,
              help =
                  "One row for each :name in the SQL. A value from the message that is missing"
                      + " refuses the message (use a fixed value of null for NULL).")
          List<Parameter> parameters,
      @Field(
              label = "Result",
              kind = FieldKind.SELECT,
              options = {"rows", "first-row", "row-count", "nothing"},
              defaultValue = "\"rows\"",
              help =
                  "rows: a list of objects, one for each row of the batch's first result, named by"
                      + " column. first-row: the first row of it as an object, or null if there is"
                      + " none. row-count: the number of rows changed (INSERT, UPDATE, DELETE, all"
                      + " the batch's statements added up; SET NOCOUNT ON hides them), or, if it"
                      + " changed none, the rows of its first result. nothing: the message goes"
                      + " on as it came. Other results of the batch are read and dropped.")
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
                      + " short: the message goes to the error output in words and the batch's"
                      + " changes are rolled back. A result is also refused past about 4 MiB as the"
                      + " server counts messages, which usually comes first for rows of more than"
                      + " a few short columns: read large tables in pages with OFFSET … FETCH, or"
                      + " TOP and a WHERE on the last key read.")
          Integer mostRows,
      @Field(
              label = "Binary as attachment",
              kind = FieldKind.BOOLEAN,
              defaultValue = "false",
              showWhen = "result=rows|first-row",
              help =
                  "Off: a binary value (binary, varbinary, image, rowversion) is base64 text. On:"
                      + " it becomes an attachment of the message, named column-row (photo-1 for"
                      + " the first row), and the value is that name.")
          Boolean binaryAsAttachment,
      @Field(
              label = "Transaction",
              kind = FieldKind.SELECT,
              options = {"per-message", "none"},
              defaultValue = "\"per-message\"",
              help =
                  "per-message: the whole batch runs in one transaction, all or nothing (SQL Server"
                      + " rolls DDL back too). none: no transaction of Modcron's, each statement"
                      + " commits on its own, for statements that cannot run in a transaction"
                      + " (BACKUP, CREATE DATABASE); a batch that fails half way then keeps what it"
                      + " did.")
          String transaction,
      @Field(
              label = "Time limit (seconds)",
              kind = FieldKind.NUMBER,
              defaultValue = "30",
              help =
                  "How long the batch may run (1 to 300). Past it the driver tells the server to"
                      + " cancel it, and the message goes to the error output.")
          Integer timeLimitSeconds) {}

  /** The rows a test run shows. */
  static final int PREVIEW_ROWS = 5;

  /** The most a result may cost as the server counts messages. */
  static final long MOST_RESULT_BYTES = 4L << 20;

  static final int DEFAULT_MOST_ROWS = 10_000;
  static final int MOST_MOST_ROWS = 100_000;
  static final int DEFAULT_TIME_LIMIT = 30;
  static final int MOST_TIME_LIMIT = 300;

  /** Working memory a batch reserves before it runs: what the driver holds while it reads rows. */
  static final long FETCH_RESERVE = 1L << 20;

  private static final JsonNodeFactory F = JsonNodeFactory.instance;

  private volatile Settings settings;
  private volatile javax.net.ssl.X509TrustManager trust;
  private volatile NodeError notUsable;
  private volatile String serviceName;
  private Pools.Link link;
  private volatile ConnectionLease place;

  /** Which alarm this node has up, if any. */
  private enum Alarm { NONE, UNREACHABLE, NO_ROOM }

  private volatile Alarm alarm = Alarm.NONE;

  @Override
  public void start(NodeHost<Config> host) throws Exception {
    serviceName = host.config().service();
    try {
      Settings s = SqlServerService.of(host, serviceName);
      // the driver does its own TLS inside its protocol, so it is given the host's trust manager;
      // asking for an unverified one is the host's check that this node's type declares
      // skipsTlsChecks for a certificate that is not checked. The driver checks the server's name.
      trust = host.trustManager(s.checksCertificate() ? TlsTrust.VERIFIED : TlsTrust.UNVERIFIED);
      // a test run opens no pool and takes no place in the server's connections share: it makes
      // one connection of its own, closed at once
      if (!host.simulating()) link = Pools.open(s, trust);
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
    Settings s = SqlServerService.of(services, c.service());
    return s != null && s.skipTlsChecks() && !s.tls().equals("disable");
  }

  @Override
  public List<ConnectionNeed> connections(Config c, ServiceView services) {
    Settings s = SqlServerService.of(services, c.service());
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
    if (parsed.isEmpty()) problems.add(Problem.error("sql", "There is no SQL to run."));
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
    for (String name : parsed.parameterNames())
      if (!given.contains(name))
        problems.add(Problem.error("sql", ":" + name + " in the SQL has no row in Parameters."));
    if (c.resultPath() != null && !c.resultPath().isBlank() && !Path.isValid(c.resultPath().strip()))
      problems.add(Problem.error("resultPath", "This is not a path, such as payload."));
    if (c.mostRows() != null && (c.mostRows() < 1 || c.mostRows() > MOST_MOST_ROWS))
      problems.add(Problem.error("mostRows", "Most rows is 1 to 100,000."));
    if (c.timeLimitSeconds() != null && (c.timeLimitSeconds() < 1 || c.timeLimitSeconds() > MOST_TIME_LIMIT))
      problems.add(Problem.error("timeLimitSeconds", "The time limit is 1 to 300 seconds."));
    return problems;
  }

  private static boolean fromValue(Parameter p) {
    return "value".equals(p.from());
  }

  private static String mode(Config c) {
    return c.result() == null || c.result().isBlank() ? "rows" : c.result();
  }

  private static boolean inTransaction(Config c) {
    return !"none".equals(c.transaction());
  }

  // ------------------------------------------------------------------ a message

  /** The batch ready to run: its text and the values bound to it, in order. */
  private record Bound(SqlText.Batch batch, List<Object> values) {
    /** The SQL as the driver is given it: {@code ?} for each value, a list as many. */
    String driverText() {
      int[] counts = new int[values.size()];
      for (int i = 0; i < counts.length; i++) counts[i] = Values.count(values.get(i));
      return batch.driverText(counts);
    }
  }

  @Override
  public Outputs onMessage(Message in, NodeHost<Config> host) throws Exception {
    if (notUsable != null) throw notUsable;
    Config c = host.config();
    SqlText.Parsed parsed = SqlText.parse(c.sql());
    if (parsed.problem() != null || parsed.isEmpty())
      throw new NodeError("The SQL cannot be read: " + (parsed.problem() == null ? "there is none" : parsed.problem()));
    Bound bound = bind(parsed.batch(), c, in);
    if (host.simulating()) return simulate(in, host, c, bound);
    takePlace(host, c);
    int limit = timeLimit(c);
    // what the driver holds while it reads, before any row is counted; waits for room rather than
    // refusing at once, never past the time limit
    MemoryLease memory = host.memory().reserve(FETCH_RESERVE, Duration.ofSeconds(limit));
    Result result;
    boolean retried = false;
    boolean ran = false;
    try {
      while (true) {
        Connection conn = borrow(host);
        Run run = new Run(conn);
        try {
          result = run(run, host, c, bound, memory, false);
          break;
        } catch (SQLException e) {
          if (!run.sent && Failures.connectionLost(e) && !retried) {
            // the node's SQL was never sent: one other connection of the pool, once
            retried = true;
            host.log().info("A pooled connection failed before the SQL was sent (" + e.getSQLState() + "); trying once with another.");
            continue;
          }
          throw refusal(e, run, c);
        } finally {
          quietlyClose(conn);
        }
      }
      ran = true;
    } finally {
      if (!ran) memory.close(); // a refusal or a stop: nothing is held for a result that is not sent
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
    /** The commit has been sent: a lost connection then leaves it unknown whether it took effect. */
    boolean committing;

    Run(Connection conn) {
      this.conn = conn;
    }
  }

  private record Result(JsonNode value, List<Attachment> attachments) {}

  /**
   * Runs the batch on the connection: the session settings first, then the batch, in a transaction
   * unless the node says none. A test run ({@code preview}) always rolls the transaction back.
   */
  private Result run(Run run, NodeHost<Config> host, Config c, Bound bound, MemoryLease memory, boolean preview)
      throws SQLException, NodeError {
    int limit = timeLimit(c);
    Connection conn = run.conn;
    // a connection that stops answering is given up a little after the batch's own limit
    conn.setNetworkTimeout(Runnable::run, (int) Duration.ofSeconds(limit + 10L).toMillis());
    run.transaction = preview || inTransaction(c);
    // XACT_ABORT: a run-time error ends the batch at once and rolls the transaction back, rather
    // than the batch going on to its next statement
    try (Statement s = conn.createStatement()) {
      s.execute("SET XACT_ABORT " + (run.transaction ? "ON" : "OFF"));
    }
    conn.setAutoCommit(!run.transaction);
    boolean finished = false;
    try {
      Result result;
      try (PreparedStatement ps = conn.prepareStatement(bound.driverText())) {
        ps.setEscapeProcessing(false);
        ps.setQueryTimeout(limit);
        int at = 1;
        for (Object v : bound.values()) at = Values.bind(ps, at, v);
        run.sent = true; // from here on, the batch may have reached the server
        result = results(ps, ps.execute(), host, c, memory, preview);
      }
      stillHeld(memory);
      if (run.transaction) {
        if (preview) conn.rollback();
        else {
          run.committing = true;
          conn.commit();
        }
      }
      finished = true;
      return result;
    } finally {
      // whatever ended the run early (an error, a refusal, the node being stopped): nothing is kept
      if (!finished && run.transaction) quietlyRollBack(conn);
    }
  }

  /**
   * The batch's results, all read so that an error late in the batch is seen: the result is the
   * first result set (rows, first-row), or the rows changed (row-count).
   */
  private Result results(PreparedStatement ps, boolean isResultSet, NodeHost<Config> host, Config c, MemoryLease memory, boolean preview)
      throws SQLException, NodeError {
    String mode = mode(c);
    Result first = null;
    long changed = 0;
    long firstRows = -1;
    while (true) {
      if (isResultSet) {
        try (ResultSet r = ps.getResultSet()) {
          if (first == null && firstRows < 0 && (mode.equals("rows") || mode.equals("first-row"))) {
            boolean read = false;
            try {
              first = rows(r, host, c, memory, mode.equals("first-row"), preview);
              read = true;
            } finally {
              // a result that is refused, or a node stopped meanwhile: the server is told to stop
              // making it (the caller rolls back) before the result set is closed, which would read
              // the rest of it to throw it away
              if (!read) quietlyCancel(ps);
            }
            if (preview) {
              // a test run shows the first rows and rolls back: no need to run the rest
              quietlyCancel(ps);
              return first;
            }
          } else if (firstRows < 0 && mode.equals("row-count")) {
            firstRows = 0;
            while (r.next()) firstRows++;
          }
        }
      } else {
        long n = ps.getLargeUpdateCount();
        if (n == -1) break;
        changed += n;
      }
      isResultSet = ps.getMoreResults();
    }
    switch (mode) {
      case "nothing" -> {
        return new Result(F.nullNode(), List.of());
      }
      case "row-count" -> {
        return new Result(F.numberNode(changed > 0 || firstRows < 0 ? changed : firstRows), List.of());
      }
      default -> {
        if (first != null) return first;
        return new Result(mode.equals("rows") ? F.arrayNode() : F.nullNode(), List.of());
      }
    }
  }

  private static void quietlyCancel(PreparedStatement ps) {
    try {
      ps.cancel();
    } catch (SQLException | RuntimeException ignored) {
      // it ended by itself, or the connection is gone
    }
  }

  /**
   * The rows of a result set, counted as they are built: whole, or refused in words. A test run
   * stops quietly after its first rows.
   */
  private Result rows(ResultSet r, NodeHost<Config> host, Config c, MemoryLease memory, boolean first, boolean preview)
      throws SQLException, NodeError {
    ResultSetMetaData meta = r.getMetaData();
    int columns = meta.getColumnCount();
    String[] names = new String[columns];
    String[] types = new String[columns];
    int[] precisions = new int[columns];
    Set<String> seen = new HashSet<>();
    for (int i = 0; i < columns; i++) {
      names[i] = meta.getColumnLabel(i + 1);
      types[i] = Values.baseType(meta.getColumnTypeName(i + 1));
      precisions[i] = meta.getPrecision(i + 1);
      if (!seen.add(names[i]))
        throw new NodeError(
            "Two columns of the result are both named "
                + names[i]
                + ": a row would hold only one of them. Give each its own name with AS.");
    }
    int most = first ? 1 : c.mostRows() == null ? DEFAULT_MOST_ROWS : c.mostRows();
    int stopAfter = preview ? (first ? 1 : PREVIEW_ROWS) : first ? 1 : Integer.MAX_VALUE;
    List<Attachment> attachments = new ArrayList<>();
    long[] attached = {0};
    int[] rowNumber = {0};
    Values.Bytes bytes =
        Boolean.TRUE.equals(c.binaryAsAttachment())
            ? (column, value) -> {
                String name = column + "-" + rowNumber[0];
                memory.grow(value.length);
                attachments.add(memory.attachment(name, "application/octet-stream", value));
                attached[0] += value.length;
                return name;
              }
            : null;
    ArrayNode list = F.arrayNode();
    long cost = Cost.ARRAY;
    long reserved = memory.bytes() - FETCH_RESERVE; // what the rows have of the reservation so far
    while (rowNumber[0] < stopAfter && r.next()) {
      stillHeld(memory);
      rowNumber[0]++;
      if (rowNumber[0] > most)
        throw new NodeError(
            "The result has more than "
                + String.format("%,d", most)
                + " rows (Most rows): nothing was sent on, "
                + undone(preview || inTransaction(c))
                + " Narrow the query (WHERE, TOP, OFFSET … FETCH), or raise Most rows.");
      ObjectNode row = F.objectNode();
      long rowCost = Cost.OBJECT + Cost.ELEMENT;
      for (int i = 0; i < columns; i++) {
        long room = MOST_RESULT_BYTES - cost - rowCost - attached[0];
        JsonNode v;
        try {
          v = Values.read(r, i + 1, types[i], names[i], bytes, Math.max(room, 0), precisions[i]);
        } catch (Values.TooLarge e) {
          throw tooLarge(rowNumber[0], preview || inTransaction(c));
        }
        row.set(names[i], v);
        rowCost += Cost.FIELD + Cost.of(v);
      }
      cost += rowCost;
      if (cost + attached[0] > MOST_RESULT_BYTES) throw tooLarge(rowNumber[0], preview || inTransaction(c));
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

  /**
   * Asks whether the working memory is still held: the engine gives it back when the node is
   * stopped (a deploy that replaces it, or the server ending), and {@code grow} then refuses with
   * the engine's own signal, which is let through (never caught or wrapped here: the engine turns
   * it into words). What is read after that can no longer be counted, so the run ends; the
   * statement is cancelled and the transaction rolled back by the {@code finally} blocks around.
   */
  private static void stillHeld(MemoryLease memory) throws NodeError {
    memory.grow(0);
  }

  /**
   * What became of the batch's changes when its result was refused: rolled back in a transaction;
   * with Transaction none each statement committed on its own, so the batch may have changed
   * things, and the words say so rather than "try again".
   */
  private static String undone(boolean transaction) {
    return transaction
        ? "and the batch's changes, if any, were rolled back."
        : "but the batch ran without a transaction, so statements of it that finished stay in effect: check before sending it again.";
  }

  private static NodeError tooLarge(int row, boolean transaction) {
    return new NodeError(
        "The result comes to more than about 4 MiB as the server counts messages (at row "
            + String.format("%,d", row)
            + "): nothing was sent on, "
            + undone(transaction)
            + " Narrow the query, choose fewer columns, or read it in pages (OFFSET … FETCH, or TOP"
            + " and a WHERE on the last key read).");
  }

  // ------------------------------------------------------------------ binding

  private static Bound bind(SqlText.Batch batch, Config c, Message in) throws NodeError {
    Map<String, Parameter> byName = new LinkedHashMap<>();
    if (c.parameters() != null)
      for (Parameter p : c.parameters())
        if (p != null && p.name() != null && !p.name().isBlank()) {
          String name = p.name().strip();
          byName.put(name.startsWith(":") ? name.substring(1) : name, p);
        }
    Map<String, Object> values = new LinkedHashMap<>();
    List<Object> bound = new ArrayList<>();
    for (String name : batch.parameters()) {
      if (!values.containsKey(name)) {
        Object v = Values.bound(value(byName.get(name), name, in));
        if (v instanceof List<?> l && l.isEmpty())
          throw new NodeError(":" + name + " is an empty list: IN () is no SQL. Nothing was run.");
        if (v instanceof List<?> l && l.size() > Values.MOST_LIST)
          throw new NodeError(":" + name + " is a list of " + String.format("%,d", l.size()) + " values: at most " + String.format("%,d", Values.MOST_LIST) + " can be bound. Nothing was run. Send it as JSON text and read it with OPENJSON.");
        values.put(name, v);
      }
      bound.add(values.get(name));
    }
    int total = 0;
    for (Object v : bound) total += Values.count(v);
    if (total > 2100)
      throw new NodeError("The SQL would bind " + String.format("%,d", total) + " values: SQL Server takes at most 2,100 in a batch. Nothing was run.");
    return new Bound(batch, bound);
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
              : "No connection of service "
                  + serviceName
                  + " came free within "
                  + Pools.WAIT_SECONDS
                  + " s: all "
                  + settings.mostConnections()
                  + " are in use (raise Most connections in the service, or send fewer messages at once).";
      if (cause != null) {
        alarm = Alarm.UNREACHABLE;
        host.alarm(words + " Each message tries again.");
      }
      throw new NodeError("Not run: " + words, e);
    }
  }

  /** A failed run in words. */
  private static NodeError refusal(SQLException e, Run run, Config c) {
    if (Failures.timedOut(e))
      return new NodeError(
          "The SQL ran past its time limit of "
              + timeLimit(c)
              + " s and was cancelled by the database"
              + (run.transaction ? "; its changes were rolled back." : "."),
          e);
    if (Failures.connectionLost(e)) {
      if (run.sent)
        return new NodeError(
            "The connection to the database was lost while the SQL ran"
                + (run.committing
                    ? " as it was being committed: it may have been committed, so check before sending it again (it was not sent again)."
                    : run.transaction
                    ? ": its transaction was not committed, so the database rolls it back. It was not sent again."
                    : ": it may or may not have taken effect, so it was not sent again.")
                + " ["
                + Failures.state(e)
                + "]",
            e);
      return new NodeError("The connection to the database was lost before the SQL was sent: nothing was run. [" + Failures.state(e) + "]", e);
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
   * A test run: a plain SELECT runs in a transaction that is always rolled back, showing its first
   * rows; anything else is shown, not run.
   */
  private Outputs simulate(Message in, NodeHost<Config> host, Config c, Bound bound) throws Exception {
    String mode = mode(c);
    boolean selects = bound.batch().isPlainSelect();
    if (!selects || !(mode.equals("rows") || mode.equals("first-row"))) {
      ObjectNode shown = F.objectNode();
      shown.put(
          "simulated",
          "Not run in a test run: only a single plain SELECT (or WITH … SELECT) with Result rows or first-row runs, in a"
              + " transaction that is rolled back (no second statement, nothing with INTO, NEXT VALUE FOR, EXEC,"
              + " OPENROWSET, OPENQUERY or a statement that writes). This is what would be sent.");
      shown.put("sql", bound.batch().text());
      ObjectNode values = shown.putObject("parameters");
      for (int i = 0; i < bound.values().size(); i++) {
        Object v = bound.values().get(i);
        String name = bound.batch().parameters().get(i);
        if (v == null) values.putNull(name);
        else values.set(name, Values.JSON.valueToTree(v));
      }
      host.log().info("Simulated: would run the SQL; not run in a test run.");
      return Outputs.to("out", in.withValueAt(mode.equals("nothing") ? "payload.simulated" : resultPath(c), shown));
    }
    MemoryLease memory = host.memory().reserve(FETCH_RESERVE, Duration.ofSeconds(timeLimit(c)));
    Result result;
    // one short-lived connection outside the pool: no connection lease is needed, and none is
    // kept; closed as soon as the transaction is rolled back
    try (MsDataSource source = new MsDataSource(settings, trust)) {
      Connection conn;
      try {
        conn = source.getConnection();
      } catch (SQLException e) {
        memory.close();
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
        result = run(run, host, c, bound, memory, true);
      } catch (SQLException e) {
        memory.close();
        throw refusal(e, run, c);
      } catch (NodeError | RuntimeException e) {
        memory.close();
        throw e;
      } finally {
        try {
          conn.close();
        } catch (SQLException | RuntimeException ignored) {
          // closed or gone
        }
      }
    }
    host.log().info("Simulated: ran the SELECT and rolled it back; showing at most its first " + PREVIEW_ROWS + " rows.");
    Message out = in.withValueAt(resultPath(c), result.value);
    for (Attachment a : result.attachments) out = out.withAttachment(a);
    return Outputs.to("out", out);
  }
}
