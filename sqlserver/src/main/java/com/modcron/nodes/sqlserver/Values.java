// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.sqlserver;

import java.io.IOException;
import java.io.InputStream;
import java.io.Reader;
import java.math.BigDecimal;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Locale;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.JsonNodeFactory;

/**
 * SQL Server values as JSON, and JSON values as the parameters bound to {@code :name}.
 *
 * <p>Out of the database: numbers (tinyint, smallint, int, bigint, decimal, numeric, money,
 * smallmoney, float, real; decimal, numeric and money exactly), text (char, varchar, nchar,
 * nvarchar, text, ntext, xml, uniqueidentifier), bit as boolean, null, datetimeoffset (ISO 8601
 * with its own offset), datetime2, datetime and smalldatetime (ISO 8601, no zone: SQL Server keeps
 * none), date and time (ISO 8601), json as JSON, binary, varbinary, image and rowversion (base64, or
 * an attachment). Anything else is its text form as the driver gives it: sql_variant, geography,
 * geometry, hierarchyid, vector.
 */
final class Values {
  private Values() {}

  static final JsonMapper JSON = JsonMapper.builder().build();

  private static final JsonNodeFactory F = JsonNodeFactory.instance;

  /** The type names read as something other than text, for the help. */
  static final List<String> TYPES =
      List.of(
          "tinyint", "smallint", "int", "bigint", "decimal", "numeric", "money", "smallmoney",
          "float", "real", "bit", "char", "varchar", "nchar", "nvarchar", "text", "ntext", "xml",
          "uniqueidentifier", "datetimeoffset", "datetime2", "datetime", "smalldatetime", "date",
          "time", "json", "binary", "varbinary", "image", "rowversion");

  /** Where a binary value goes when it is an attachment: returns the attachment's name. */
  interface Bytes {
    String attach(String column, byte[] value) throws SQLException;
  }

  /** A value larger than what was left for it of the result's size. */
  static final class TooLarge extends SQLException {
    private static final long serialVersionUID = 1L;

    TooLarge() {
      super("A value is larger than the result may be", "22001");
    }
  }

  /** The column's type as SQL Server names it, without an {@code identity} suffix. */
  static String baseType(String driverName) {
    if (driverName == null) return "";
    String t = driverName.toLowerCase(Locale.ROOT);
    if (t.endsWith(" identity")) t = t.substring(0, t.length() - " identity".length());
    return t;
  }

  /** A column larger than this many characters or bytes is read as a stream, counted as it comes. */
  private static final int STREAMED_FROM = 4000;

  /**
   * The value of column {@code i} of the current row; {@code room} is how many bytes of the result's
   * size are left for it, and a larger text or binary value throws {@link TooLarge}. {@code bytes}
   * null: binary as base64 text. Columns must be read in order, once, as the driver streams them.
   */
  static JsonNode read(ResultSet r, int i, String type, String column, Bytes bytes, long room, int precision)
      throws SQLException {
    switch (type) {
      case "tinyint", "smallint", "int" -> {
        int v = r.getInt(i);
        return r.wasNull() ? F.nullNode() : F.numberNode(v);
      }
      case "bigint" -> {
        long v = r.getLong(i);
        return r.wasNull() ? F.nullNode() : F.numberNode(v);
      }
      case "decimal", "numeric", "money", "smallmoney" -> {
        BigDecimal v = r.getBigDecimal(i);
        return v == null ? F.nullNode() : F.numberNode(v);
      }
      case "real" -> {
        float v = r.getFloat(i);
        return r.wasNull() ? F.nullNode() : F.numberNode(v);
      }
      case "float" -> {
        double v = r.getDouble(i);
        return r.wasNull() ? F.nullNode() : F.numberNode(v);
      }
      case "bit" -> {
        boolean v = r.getBoolean(i);
        return r.wasNull() ? F.nullNode() : F.booleanNode(v);
      }
      case "datetimeoffset" -> {
        OffsetDateTime t = r.getObject(i, OffsetDateTime.class);
        return t == null ? F.nullNode() : F.stringNode(t.format(DateTimeFormatter.ISO_OFFSET_DATE_TIME));
      }
      case "datetime2", "datetime", "smalldatetime" -> {
        LocalDateTime t = r.getObject(i, LocalDateTime.class);
        return t == null ? F.nullNode() : F.stringNode(t.format(DateTimeFormatter.ISO_LOCAL_DATE_TIME));
      }
      case "date" -> {
        LocalDate t = r.getObject(i, LocalDate.class);
        return t == null ? F.nullNode() : F.stringNode(t.format(DateTimeFormatter.ISO_LOCAL_DATE));
      }
      case "time" -> {
        LocalTime t = r.getObject(i, LocalTime.class);
        return t == null ? F.nullNode() : F.stringNode(t.format(DateTimeFormatter.ISO_LOCAL_TIME));
      }
      case "binary", "varbinary", "image", "timestamp" -> {
        byte[] b = binary(r, i, room, precision);
        if (b == null) return F.nullNode();
        if (bytes != null) return F.stringNode(bytes.attach(column, b));
        return F.stringNode(Base64.getEncoder().encodeToString(b));
      }
      case "json" -> {
        String s = text(r, i, type, room, precision);
        if (s == null) return F.nullNode();
        try {
          return JSON.readTree(s);
        } catch (JacksonException e) {
          throw new SQLException("The json value of column " + column + " could not be read as JSON: " + e.getOriginalMessage());
        }
      }
      default -> {
        String s = text(r, i, type, room, precision);
        return s == null ? F.nullNode() : F.stringNode(s);
      }
    }
  }

  /** Text of a column, whole, or {@link TooLarge}: a large column is read in pieces, counted. */
  private static String text(ResultSet r, int i, String type, long room, int precision) throws SQLException {
    if (!streamedText(type) || (precision > 0 && precision <= STREAMED_FROM)) {
      String s = r.getString(i);
      if (s != null && s.length() > room) throw new TooLarge();
      return s;
    }
    try (Reader in = r.getCharacterStream(i)) {
      if (in == null) return null;
      StringBuilder b = new StringBuilder();
      char[] buf = new char[8192];
      int n;
      while ((n = in.read(buf)) > 0) {
        b.append(buf, 0, n);
        if (b.length() > room) throw new TooLarge();
      }
      return b.toString();
    } catch (IOException e) {
      throw new SQLException("A value could not be read: " + Why.of(e), "08S01", e);
    }
  }

  /** The types whose values may be large enough to be read in pieces. */
  private static boolean streamedText(String type) {
    return switch (type) {
      case "char", "varchar", "nchar", "nvarchar", "text", "ntext", "xml", "json" -> true;
      default -> false;
    };
  }

  /** Bytes of a column, whole, or {@link TooLarge}; what it comes to in base64 is what is counted. */
  private static byte[] binary(ResultSet r, int i, long room, int precision) throws SQLException {
    long most = room / 4 * 3;
    if (precision > 0 && precision <= STREAMED_FROM) {
      byte[] b = r.getBytes(i);
      if (b != null && b.length > most) throw new TooLarge();
      return b;
    }
    try (InputStream in = r.getBinaryStream(i)) {
      if (in == null) return null;
      java.io.ByteArrayOutputStream out = new java.io.ByteArrayOutputStream();
      byte[] buf = new byte[8192];
      int n;
      while ((n = in.read(buf)) > 0) {
        out.write(buf, 0, n);
        if (out.size() > most) throw new TooLarge();
      }
      return out.toByteArray();
    } catch (IOException e) {
      throw new SQLException("A value could not be read: " + Why.of(e), "08S01", e);
    }
  }

  /** The most values a list given for a parameter may have (SQL Server takes 2,100 parameters). */
  static final int MOST_LIST = 2000;

  /**
   * What a parameter's value is bound as: a string as text (nvarchar), an integer that fits as a
   * long, any other number as an exact decimal, a boolean as bit, null as NULL, a list of plain
   * values as a list (each its own parameter, for {@code IN (:ids)}), and any other object or list
   * as its JSON text (for {@code OPENJSON(:doc)}). An empty list, or one longer than {@link
   * #MOST_LIST}, is for the caller to refuse.
   */
  static Object bound(JsonNode v) {
    if (v == null || v.isNull() || v.isMissingNode()) return null;
    if (v.isString()) return v.asString();
    if (v.isBoolean()) return v.asBoolean();
    if (v.isNumber()) return number(v);
    if (v.isArray() && plainValues(v)) {
      List<Object> list = new ArrayList<>();
      for (JsonNode e : v) list.add(bound(e));
      return list;
    }
    return v.toString();
  }

  private static Object number(JsonNode v) {
    if (v.isIntegralNumber() && v.canConvertToLong()) return v.longValue();
    return new BigDecimal(v.toString());
  }

  private static boolean plainValues(JsonNode list) {
    for (JsonNode e : list) if (e.isContainer()) return false;
    return true;
  }

  /** How many parameters this bound value takes in the driver's text: a list's size, else one. */
  static int count(Object bound) {
    return bound instanceof List<?> l ? l.size() : 1;
  }

  /** Binds the value (a list as one parameter for each of its values) from position {@code at}; returns the next. */
  static int bind(PreparedStatement ps, int at, Object bound) throws SQLException {
    if (bound instanceof List<?> l) {
      for (Object e : l) at = bind(ps, at, e);
      return at;
    }
    switch (bound) {
      case null -> ps.setNull(at, Types.NVARCHAR);
      case String s -> ps.setString(at, s);
      case Long n -> ps.setLong(at, n);
      case BigDecimal d -> ps.setBigDecimal(at, d);
      case Boolean b -> ps.setBoolean(at, b);
      default -> ps.setString(at, bound.toString());
    }
    return at + 1;
  }
}
