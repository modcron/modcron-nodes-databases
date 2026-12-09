// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.mysql;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Types;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Locale;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.JsonNodeFactory;

/**
 * MySQL and MariaDB values as JSON, and JSON values as the values bound to {@code :name}.
 *
 * <p>Out of the database: integers (tinyint to bigint, signed or unsigned, and year) and decimal as
 * exact JSON numbers; float and double; bit as a number; text (char, varchar, text, enum, set);
 * json as JSON; binary, varbinary, blob and geometry (base64, or an attachment); date, time and
 * datetime as ISO 8601 text; timestamp as ISO 8601 with the offset of the server's time zone
 * setting; and null. A date or datetime the database holds as zeros (0000-00-00) and a time that
 * is a length of time (past 24 hours, or negative) stay as the database writes them.
 */
final class Values {
  private Values() {}

  static final JsonMapper JSON = JsonMapper.builder().build();

  private static final JsonNodeFactory F = JsonNodeFactory.instance;

  /** The type names read as something other than text, for the help. */
  static final List<String> TYPES =
      List.of(
          "tinyint", "smallint", "mediumint", "int", "bigint", "year", "decimal", "float", "double", "bit",
          "date", "time", "datetime", "timestamp", "json", "binary", "varbinary", "blob", "geometry");

  /** Where a binary value goes when it is an attachment: returns the attachment's name. */
  interface Bytes {
    String attach(String column, byte[] value) throws SQLException, com.modcron.node.NodeError;
  }

  /** What is read of one column: decided once, from its metadata. */
  record Column(String name, String type, boolean binary) {
    static Column of(ResultSetMetaData meta, int i) throws SQLException {
      String type = meta.getColumnTypeName(i) == null ? "" : meta.getColumnTypeName(i).toUpperCase(Locale.ROOT);
      int jdbc = meta.getColumnType(i);
      boolean binary =
          type.equals("GEOMETRY")
              || ((jdbc == Types.BINARY || jdbc == Types.VARBINARY || jdbc == Types.LONGVARBINARY || jdbc == Types.BLOB)
                  && !type.equals("JSON") && !type.equals("BIT"));
      return new Column(meta.getColumnLabel(i), type, binary);
    }
  }

  /**
   * The value of column {@code i} of the current row. {@code bytes} null: binary as base64 text.
   * {@code zone} is the time zone the session reads timestamps in; {@code shown} the zone they are
   * shown with.
   */
  static JsonNode read(ResultSet r, int i, Column c, ZoneId zone, Bytes bytes) throws SQLException, com.modcron.node.NodeError {
    String type = c.type();
    if (c.binary()) {
      byte[] b = r.getBytes(i);
      if (b == null) return F.nullNode();
      if (bytes != null) return F.stringNode(bytes.attach(c.name(), b));
      return F.stringNode(Base64.getEncoder().encodeToString(b));
    }
    String base = type.endsWith(" UNSIGNED") ? type.substring(0, type.length() - 9) : type;
    switch (base) {
      case "TINYINT", "SMALLINT", "MEDIUMINT", "INT", "INTEGER", "YEAR" -> {
        long v = r.getLong(i);
        return r.wasNull() ? F.nullNode() : F.numberNode(v);
      }
      case "BIGINT" -> {
        String s = r.getString(i);
        if (s == null) return F.nullNode();
        BigInteger v = new BigInteger(s);
        return v.bitLength() < 64 ? F.numberNode(v.longValueExact()) : F.numberNode(v);
      }
      case "DECIMAL", "NUMERIC", "NEWDECIMAL" -> {
        BigDecimal v = r.getBigDecimal(i);
        return v == null ? F.nullNode() : F.numberNode(v);
      }
      case "FLOAT" -> {
        float v = r.getFloat(i);
        return r.wasNull() ? F.nullNode() : F.numberNode(v);
      }
      case "DOUBLE", "REAL" -> {
        double v = r.getDouble(i);
        return r.wasNull() ? F.nullNode() : F.numberNode(v);
      }
      case "BIT" -> {
        byte[] b = r.getBytes(i);
        if (b == null) return F.nullNode();
        BigInteger v = new BigInteger(1, b);
        return v.bitLength() < 64 ? F.numberNode(v.longValueExact()) : F.numberNode(v);
      }
      case "JSON" -> {
        String s = r.getString(i);
        if (s == null) return F.nullNode();
        try {
          return JSON.readTree(s);
        } catch (JacksonException e) {
          throw new SQLException("The json value of column " + c.name() + " could not be read as JSON: " + e.getOriginalMessage());
        }
      }
      case "DATETIME" -> {
        String s = r.getString(i);
        return s == null ? F.nullNode() : F.stringNode(datetime(s));
      }
      case "TIMESTAMP" -> {
        String s = r.getString(i);
        return s == null ? F.nullNode() : F.stringNode(timestamp(s, zone));
      }
      case "TIME" -> {
        String s = r.getString(i);
        return s == null ? F.nullNode() : F.stringNode(time(s));
      }
      default -> {
        String s = r.getString(i);
        return s == null ? F.nullNode() : F.stringNode(s);
      }
    }
  }

  private static final DateTimeFormatter LOCAL = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss[.SSSSSS]");

  private static LocalDateTime parse(String s) {
    String t = s.strip();
    // the fraction has up to 6 digits, of any number
    int dot = t.indexOf('.');
    if (dot >= 0) t = t.substring(0, dot + 1) + (t.substring(dot + 1) + "000000").substring(0, 6);
    return LocalDateTime.parse(t, LOCAL);
  }

  /** A datetime as ISO 8601 local text; zeros as the database writes them. */
  static String datetime(String s) {
    try {
      return parse(s).format(DateTimeFormatter.ISO_LOCAL_DATE_TIME);
    } catch (DateTimeParseException e) {
      return s;
    }
  }

  /** A timestamp as ISO 8601 with the offset the session's zone has at that time. */
  static String timestamp(String s, ZoneId zone) {
    try {
      return parse(s).atZone(zone).toOffsetDateTime().format(DateTimeFormatter.ISO_OFFSET_DATE_TIME);
    } catch (DateTimeParseException e) {
      return s;
    }
  }

  /** A time of day as ISO 8601; a length of time (negative, or past 23:59:59) as the database writes it. */
  static String time(String s) {
    try {
      String t = s.strip();
      int dot = t.indexOf('.');
      if (dot >= 0) t = t.substring(0, dot + 1) + (t.substring(dot + 1) + "000000").substring(0, 6);
      return java.time.LocalTime.parse(t, DateTimeFormatter.ofPattern("HH:mm:ss[.SSSSSS]")).format(DateTimeFormatter.ISO_LOCAL_TIME);
    } catch (DateTimeParseException e) {
      return s;
    }
  }

  /**
   * The value bound for a parameter's value: a string as it is, an integer as a long (or an exact
   * decimal past 64 bits), any other number as a double or decimal, a boolean as 1 or 0, null as
   * SQL NULL, a list of plain values, where {@code inList} is true, as a {@code List} (written as
   * one {@code ?} for each element, for {@code IN (:ids)}), and any other object or list as its
   * JSON text.
   */
  static Object bound(JsonNode v, boolean inList) {
    if (v == null || v.isNull() || v.isMissingNode()) return null;
    if (v.isString()) return v.asString();
    if (v.isBoolean()) return v.booleanValue();
    if (v.isIntegralNumber()) return v.canConvertToLong() ? (Object) v.longValue() : new BigDecimal(v.bigIntegerValue());
    if (v.isNumber()) return v.decimalValue();
    if (inList && v.isArray() && plainValues(v)) {
      List<Object> list = new ArrayList<>();
      for (JsonNode e : v) list.add(bound(e, false));
      return list;
    }
    return v.toString();
  }

  private static boolean plainValues(JsonNode list) {
    for (JsonNode e : list) if (e.isContainer()) return false;
    return true;
  }

  /** A bound value as text for a simulation's display and logs of what would be sent. */
  static JsonNode shown(Object v) {
    if (v == null) return F.nullNode();
    if (v instanceof List<?> l) {
      var a = F.arrayNode();
      for (Object e : l) a.add(shown(e));
      return a;
    }
    if (v instanceof Long n) return F.numberNode(n);
    if (v instanceof BigDecimal d) return F.numberNode(d);
    if (v instanceof Double d) return F.numberNode(d);
    if (v instanceof Boolean b) return F.booleanNode(b);
    return F.stringNode(v.toString());
  }
}
