// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.postgresql;

import java.math.BigDecimal;
import java.sql.Array;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.OffsetTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.Base64;
import java.util.Iterator;
import java.util.List;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.JsonNodeFactory;

/**
 * PostgreSQL values as JSON, and JSON values as the text bound to {@code :name}.
 *
 * <p>Out of the database: numbers (smallint, integer, bigint, oid, numeric, real, double precision;
 * NaN and the infinities as text), text (text, varchar, char, name, citext), boolean, null,
 * timestamp with time zone (ISO 8601 with the offset of the server's time zone setting), timestamp,
 * date and time (ISO 8601), time with time zone, json and jsonb (as JSON), bytea (base64, or an
 * attachment), uuid (text), and arrays of any of these (lists, nested for several dimensions).
 * Anything else is its text form as PostgreSQL writes it: interval, inet, cidr, macaddr, money,
 * point and the other geometric types, xml, enums, ranges, tsvector, bit strings, composite types.
 */
final class Values {
  private Values() {}

  static final JsonMapper JSON = JsonMapper.builder().build();

  private static final JsonNodeFactory F = JsonNodeFactory.instance;

  /** The type names read as something other than text, for the help. */
  static final List<String> TYPES =
      List.of(
          "smallint", "integer", "bigint", "oid", "numeric", "real", "double precision", "boolean",
          "text", "varchar", "char", "name", "timestamptz", "timestamp", "date", "time", "timetz",
          "json", "jsonb", "bytea", "uuid", "arrays");

  /**
   * Where a bytea value goes when it is an attachment: returns the attachment's name. {@code
   * position} is empty for a column's own value and {@code -n} for each array level, counted from
   * 1: without it the elements of an array would share a name and only the last would stay.
   */
  interface Bytes {
    String attach(String column, String position, byte[] value) throws SQLException;
  }

  /**
   * The column's type as PostgreSQL names it. The driver names an int2, int4 or int8 column that
   * takes its default from a sequence (serial, identity) smallserial, serial or bigserial, also
   * when it is read through a cast that changes nothing ({@code id::int}): those are the integers.
   */
  static String baseType(String driverName) {
    if (driverName == null) return "";
    return switch (driverName) {
      case "smallserial" -> "int2";
      case "serial" -> "int4";
      case "bigserial" -> "int8";
      default -> driverName;
    };
  }

  /**
   * The value of column {@code i} of the current row. {@code bytes} null: bytea as base64 text.
   */
  static JsonNode read(ResultSet r, int i, String type, String column, ZoneId zone, Bytes bytes)
      throws SQLException {
    if (type.startsWith("_")) {
      Array a = r.getArray(i);
      return a == null ? F.nullNode() : list(a, type.substring(1), column, zone, bytes);
    }
    switch (type) {
      case "int2", "int4" -> {
        int v = r.getInt(i);
        return r.wasNull() ? F.nullNode() : F.numberNode(v);
      }
      case "int8", "oid" -> {
        long v = r.getLong(i);
        return r.wasNull() ? F.nullNode() : F.numberNode(v);
      }
      case "numeric" -> {
        String s = r.getString(i);
        if (s == null) return F.nullNode();
        if (s.equals("NaN") || s.endsWith("Infinity")) return F.stringNode(s);
        return F.numberNode(new BigDecimal(s));
      }
      case "float4", "float8" -> {
        double v = r.getDouble(i);
        if (r.wasNull()) return F.nullNode();
        if (Double.isNaN(v) || Double.isInfinite(v)) return F.stringNode(r.getString(i));
        return type.equals("float4") ? F.numberNode((float) v) : F.numberNode(v);
      }
      case "bool" -> {
        boolean v = r.getBoolean(i);
        return r.wasNull() ? F.nullNode() : F.booleanNode(v);
      }
      case "json", "jsonb" -> {
        String s = r.getString(i);
        if (s == null) return F.nullNode();
        try {
          return JSON.readTree(s);
        } catch (JacksonException e) {
          throw new SQLException("The " + type + " value of column " + column + " could not be read as JSON: " + e.getOriginalMessage());
        }
      }
      case "bytea" -> {
        byte[] b = r.getBytes(i);
        if (b == null) return F.nullNode();
        if (bytes != null) return F.stringNode(bytes.attach(column, "", b));
        return F.stringNode(Base64.getEncoder().encodeToString(b));
      }
      case "timestamptz" -> {
        String s = r.getString(i);
        if (s == null) return F.nullNode();
        if (s.endsWith("infinity")) return F.stringNode(s);
        OffsetDateTime t = r.getObject(i, OffsetDateTime.class);
        return F.stringNode(t.atZoneSameInstant(zone).toOffsetDateTime().format(DateTimeFormatter.ISO_OFFSET_DATE_TIME));
      }
      case "timestamp" -> {
        String s = r.getString(i);
        if (s == null) return F.nullNode();
        if (s.endsWith("infinity")) return F.stringNode(s);
        return F.stringNode(r.getObject(i, LocalDateTime.class).format(DateTimeFormatter.ISO_LOCAL_DATE_TIME));
      }
      case "date" -> {
        String s = r.getString(i);
        if (s == null) return F.nullNode();
        if (s.endsWith("infinity")) return F.stringNode(s);
        return F.stringNode(r.getObject(i, LocalDate.class).format(DateTimeFormatter.ISO_LOCAL_DATE));
      }
      case "time" -> {
        LocalTime t = r.getObject(i, LocalTime.class);
        return t == null ? F.nullNode() : F.stringNode(t.format(DateTimeFormatter.ISO_LOCAL_TIME));
      }
      case "timetz" -> {
        OffsetTime t = r.getObject(i, OffsetTime.class);
        return t == null ? F.nullNode() : F.stringNode(t.format(DateTimeFormatter.ISO_OFFSET_TIME));
      }
      default -> {
        String s = r.getString(i);
        return s == null ? F.nullNode() : F.stringNode(s);
      }
    }
  }

  /** An array as a list, its elements read by their own type (nested arrays as nested lists). */
  private static JsonNode list(Array a, String elementType, String column, ZoneId zone, Bytes bytes)
      throws SQLException {
    ArrayNode out = F.arrayNode();
    try (ResultSet r = a.getResultSet()) {
      // the driver gives each element as a row: its index, then its value
      String type = baseType(r.getMetaData().getColumnTypeName(2));
      while (r.next()) {
        String at = "-" + (out.size() + 1);
        Bytes element = bytes == null ? null : (name, position, value) -> bytes.attach(name, at + position, value);
        out.add(read(r, 2, type.isEmpty() ? elementType : type, column, zone, element));
      }
    } finally {
      a.free();
    }
    return out;
  }

  /**
   * The text bound for a parameter's value: a string as it is, a number or boolean as JSON writes
   * it, null as SQL NULL, a list of plain values as a PostgreSQL array ({@code {1,2,3}}, for {@code
   * = ANY(:ids)}), and any other object or list as its JSON text. PostgreSQL reads the text as the
   * type the SQL needs there.
   */
  static String bound(JsonNode v) {
    if (v == null || v.isNull() || v.isMissingNode()) return null;
    if (v.isString()) return v.asString();
    if (v.isNumber() || v.isBoolean()) return v.toString();
    if (v.isArray() && plainValues(v)) {
      StringBuilder b = new StringBuilder("{");
      Iterator<JsonNode> it = v.iterator();
      while (it.hasNext()) {
        JsonNode e = it.next();
        if (e.isNull()) b.append("NULL");
        else if (e.isString()) b.append('"').append(e.asString().replace("\\", "\\\\").replace("\"", "\\\"")).append('"');
        else b.append(e.toString());
        if (it.hasNext()) b.append(',');
      }
      return b.append('}').toString();
    }
    return v.toString();
  }

  private static boolean plainValues(JsonNode list) {
    for (JsonNode e : list) if (e.isContainer()) return false;
    return true;
  }
}
