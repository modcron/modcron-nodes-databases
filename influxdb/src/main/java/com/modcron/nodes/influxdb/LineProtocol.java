// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.influxdb;

import com.modcron.node.NodeError;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;
import java.util.Map;
import java.util.TreeMap;
import tools.jackson.databind.JsonNode;

/**
 * InfluxDB's line protocol, one point per line: {@code measurement,tag=v field=1 1700000000000}.
 * Built from JSON values with the escaping the protocol asks for; anything that cannot be written
 * exactly is refused in words, never changed.
 */
final class LineProtocol {
  private LineProtocol() {}

  /** The types a field can be written as. */
  static final String AUTO = "auto";

  static final String FLOAT = "float";
  static final String INTEGER = "integer";
  static final String STRING = "string";
  static final String BOOLEAN = "boolean";

  /** The units a time is given in and written at (InfluxDB's precision). */
  static final java.util.List<String> PRECISIONS = java.util.List.of("s", "ms", "us", "ns");

  /** One value of a point: where it is written and how. */
  record Value(String name, JsonNode value, String type) {}

  /**
   * A point as one line, without its newline.
   *
   * @param time the time in the unit of {@code precision}, or null for the server's own time
   */
  static String line(String measurement, Map<String, String> tags, java.util.List<Value> fields, Long time)
      throws NodeError {
    StringBuilder sb = new StringBuilder(96);
    measurement(sb, measurement);
    // sorted by key: what InfluxDB asks for, for the best write speed
    for (Map.Entry<String, String> t : new TreeMap<>(tags).entrySet()) {
      sb.append(',');
      key(sb, t.getKey(), "tag");
      sb.append('=');
      tagValue(sb, t.getKey(), t.getValue());
    }
    sb.append(' ');
    boolean first = true;
    for (Value f : fields) {
      if (!first) sb.append(',');
      first = false;
      key(sb, f.name(), "field");
      sb.append('=');
      fieldValue(sb, f);
    }
    if (time != null) sb.append(' ').append(time.longValue());
    return sb.toString();
  }

  private static void measurement(StringBuilder sb, String m) throws NodeError {
    if (m == null || m.isEmpty()) throw new NodeError("The measurement is empty.");
    plain(m, "measurement");
    if (m.startsWith("#")) throw new NodeError("The measurement '" + m + "' starts with #, which line protocol reads as a comment.");
    for (int i = 0; i < m.length(); i++) {
      char c = m.charAt(i);
      if (c == ',' || c == ' ') sb.append('\\');
      sb.append(c);
    }
  }

  private static void key(StringBuilder sb, String k, String what) throws NodeError {
    if (k == null || k.isEmpty()) throw new NodeError("A " + what + " name is empty.");
    plain(k, what + " name");
    for (int i = 0; i < k.length(); i++) {
      char c = k.charAt(i);
      if (c == ',' || c == '=' || c == ' ') sb.append('\\');
      sb.append(c);
    }
  }

  /** No line break, and no backslash at the end (it would escape the separator after it). */
  private static void plain(String s, String what) throws NodeError {
    if (s.indexOf('\n') >= 0 || s.indexOf('\r') >= 0)
      throw new NodeError("The " + what + " '" + cut(s) + "' holds a line break, which line protocol cannot write there.");
    if (s.endsWith("\\"))
      throw new NodeError("The " + what + " '" + cut(s) + "' ends with a backslash, which line protocol cannot write there.");
  }

  private static void tagValue(StringBuilder sb, String tag, String v) throws NodeError {
    plain(v, "value of the tag " + tag);
    for (int i = 0; i < v.length(); i++) {
      char c = v.charAt(i);
      if (c == ',' || c == '=' || c == ' ') sb.append('\\');
      sb.append(c);
    }
  }

  private static void fieldValue(StringBuilder sb, Value f) throws NodeError {
    JsonNode v = f.value();
    String type = f.type() == null || f.type().isBlank() ? AUTO : f.type();
    switch (type) {
      case AUTO -> {
        if (v.isNumber()) sb.append(floating(f, v));
        else if (v.isBoolean()) sb.append(v.asBoolean() ? 't' : 'f');
        else if (v.isString()) quoted(sb, v.asString());
        else
          throw new NodeError(
              "The field " + f.name() + " is " + (v.isArray() ? "a list" : "an object") + ": give it the type"
                  + " string to write it as JSON text, or write its parts.");
      }
      case FLOAT -> sb.append(floating(f, v));
      case INTEGER -> sb.append(integer(f, v)).append('i');
      case BOOLEAN -> sb.append(bool(f, v) ? 't' : 'f');
      case STRING -> quoted(sb, v.isString() ? v.asString() : v.isNumber() || v.isBoolean() ? v.asString() : v.toString());
      default -> throw new NodeError("The field " + f.name() + " has the type '" + type + "': it is auto, float, integer, string or boolean.");
    }
  }

  private static String floating(Value f, JsonNode v) throws NodeError {
    double d;
    if (v.isNumber()) d = v.doubleValue();
    else if (v.isString()) {
      try {
        d = Double.parseDouble(v.asString().strip());
      } catch (NumberFormatException e) {
        throw new NodeError("The field " + f.name() + " is the text '" + cut(v.asString()) + "', not a number.");
      }
    } else throw new NodeError("The field " + f.name() + " is not a number, so it cannot be written as float.");
    if (Double.isNaN(d) || Double.isInfinite(d))
      throw new NodeError("The field " + f.name() + " is not a finite number, which InfluxDB cannot store.");
    return Double.toString(d);
  }

  private static long integer(Value f, JsonNode v) throws NodeError {
    try {
      if (v.isIntegralNumber()) {
        if (!v.canConvertToLong()) throw new NodeError("The field " + f.name() + " is too large for an integer (past 2^63-1).");
        return v.longValue();
      }
      if (v.isNumber()) {
        double d = v.doubleValue();
        if (d != Math.rint(d) || Math.abs(d) >= 9.0e18)
          throw new NodeError("The field " + f.name() + " is " + v.asString() + ", not a whole number, so it cannot be written as integer.");
        return (long) d;
      }
      if (v.isString()) return Long.parseLong(v.asString().strip());
    } catch (NumberFormatException e) {
      throw new NodeError("The field " + f.name() + " is the text '" + cut(v.asString()) + "', not a whole number.");
    }
    throw new NodeError("The field " + f.name() + " is not a number, so it cannot be written as integer.");
  }

  private static boolean bool(Value f, JsonNode v) throws NodeError {
    if (v.isBoolean()) return v.asBoolean();
    if (v.isString()) {
      switch (v.asString().strip().toLowerCase()) {
        case "true", "t" -> {
          return true;
        }
        case "false", "f" -> {
          return false;
        }
        default -> {}
      }
    }
    throw new NodeError("The field " + f.name() + " is not true or false, so it cannot be written as boolean.");
  }

  private static void quoted(StringBuilder sb, String s) {
    sb.append('"');
    for (int i = 0; i < s.length(); i++) {
      char c = s.charAt(i);
      if (c == '"' || c == '\\') sb.append('\\');
      sb.append(c);
    }
    sb.append('"');
  }

  /** The text of a tag value, or null when the value is none (missing, null or empty). */
  static String tagText(String tag, JsonNode v) throws NodeError {
    if (v == null || v.isMissingNode() || v.isNull()) return null;
    if ((v.isArray() || v.isObject())) throw new NodeError("The tag " + tag + " is " + (v.isArray() ? "a list" : "an object") + ", not a single value.");
    String s = v.asString();
    return s.isEmpty() ? null : s;
  }

  /**
   * A time as a number of the precision's unit. A number is taken as it is (whole). Text is an ISO
   * 8601 time (2025-03-01T12:00:00Z; one with no offset is UTC, a date alone is that day's start
   * in UTC) or digits.
   */
  static long time(JsonNode v, String precision) throws NodeError {
    if (v.isIntegralNumber() && v.canConvertToLong()) return v.longValue();
    if (v.isNumber()) {
      double d = v.doubleValue();
      if (d != Math.rint(d) || Math.abs(d) >= 9.0e18)
        throw new NodeError("The time " + v.asString() + " is not a whole number of " + unit(precision) + ".");
      return (long) d;
    }
    if (v.isString()) {
      String s = v.asString().strip();
      if (s.matches("-?[0-9]{1,18}")) return Long.parseLong(s);
      Instant at = instant(s);
      if (at == null) throw new NodeError("The time '" + cut(s) + "' is neither a number of " + unit(precision) + " nor an ISO 8601 time such as 2025-03-01T12:00:00Z.");
      try {
        return switch (precision) {
          case "s" -> at.getEpochSecond();
          case "ms" -> at.toEpochMilli();
          case "us" -> Math.addExact(Math.multiplyExact(at.getEpochSecond(), 1_000_000L), at.getNano() / 1000);
          default -> Math.addExact(Math.multiplyExact(at.getEpochSecond(), 1_000_000_000L), at.getNano());
        };
      } catch (ArithmeticException e) {
        throw new NodeError("The time '" + cut(s) + "' is outside what InfluxDB stores at precision " + precision + ".");
      }
    }
    throw new NodeError("The time is not a number or an ISO 8601 text.");
  }

  private static Instant instant(String s) {
    try {
      return OffsetDateTime.parse(s).toInstant();
    } catch (DateTimeParseException e) {
      // try the next shape
    }
    try {
      return LocalDateTime.parse(s).toInstant(ZoneOffset.UTC);
    } catch (DateTimeParseException e) {
      // try the next shape
    }
    try {
      return LocalDate.parse(s).atStartOfDay().toInstant(ZoneOffset.UTC);
    } catch (DateTimeParseException e) {
      return null;
    }
  }

  static String unit(String precision) {
    return switch (precision) {
      case "s" -> "seconds";
      case "ms" -> "milliseconds";
      case "us" -> "microseconds";
      default -> "nanoseconds";
    };
  }

  static String cut(String s) {
    return s.length() <= 40 ? s : s.substring(0, 40) + "…";
  }
}
