// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.mongodb;

import com.modcron.node.NodeError;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import org.bson.BsonArray;
import org.bson.BsonDocument;
import org.bson.BsonString;
import org.bson.BsonType;
import org.bson.BsonValue;
import org.bson.json.JsonMode;
import org.bson.json.JsonWriterSettings;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * MongoDB's documents and the JSON of messages: parsing the node's own Extended JSON, binding the
 * values a message gives, and writing results as JSON. A value from a message is only ever a value:
 * it is read as Extended JSON (so {@code {"$oid": …}} and {@code {"$date": …}} are the types they
 * say) and refused if any operator (a key starting with $), regular expression or code is left in it.
 */
final class Bsons {
  private Bsons() {}

  private static final JsonMapper MAPPER = JsonMapper.builder().build();

  static final JsonWriterSettings RELAXED = JsonWriterSettings.builder().outputMode(JsonMode.RELAXED).build();
  static final JsonWriterSettings CANONICAL = JsonWriterSettings.builder().outputMode(JsonMode.EXTENDED).build();

  /** Operators that run JavaScript on the server: never allowed. */
  private static final Set<String> SCRIPTS = Set.of("$where", "$function", "$accumulator");

  /** Aggregation stages that write: never allowed (the node's other operations write). */
  private static final Set<String> WRITING_STAGES = Set.of("$out", "$merge");

  /** The key of a placeholder object: {@code {"$param": "name"}}. */
  static final String PARAM = "$param";

  /** A document written as Extended JSON, or the words for what is wrong with it. */
  static BsonDocument document(String text, String what) throws NodeError {
    try {
      return BsonDocument.parse(text == null || text.isBlank() ? "{}" : text);
    } catch (RuntimeException e) {
      throw new NodeError(what + " is not a JSON object (Extended JSON): " + Why.of(e));
    }
  }

  /** A list of documents written as Extended JSON, or the words for what is wrong with it. */
  static List<BsonDocument> documents(String text, String what) throws NodeError {
    BsonArray a;
    try {
      a = BsonArray.parse(text == null || text.isBlank() ? "[]" : text);
    } catch (RuntimeException e) {
      throw new NodeError(what + " is not a JSON list of objects (Extended JSON): " + Why.of(e));
    }
    List<BsonDocument> out = new ArrayList<>();
    for (BsonValue v : a) {
      if (!v.isDocument()) throw new NodeError(what + " holds something that is not an object.");
      out.add(v.asDocument());
    }
    return out;
  }

  /** The name of a forbidden operator in the value (at any depth), or null. */
  static String forbidden(BsonValue v, boolean aggregate) {
    if (v == null) return null;
    if (v.isDocument()) {
      for (Map.Entry<String, BsonValue> e : v.asDocument().entrySet()) {
        String k = e.getKey();
        if (SCRIPTS.contains(k) || (aggregate && WRITING_STAGES.contains(k))) return k;
        String inner = forbidden(e.getValue(), aggregate);
        if (inner != null) return inner;
      }
    } else if (v.isArray()) {
      for (BsonValue x : v.asArray()) {
        String inner = forbidden(x, aggregate);
        if (inner != null) return inner;
      }
    }
    return null;
  }

  /** The names of the {@code $param} placeholders in the value. */
  static void params(BsonValue v, Set<String> into) {
    if (v == null) return;
    if (v.isDocument()) {
      BsonDocument d = v.asDocument();
      if (isParam(d)) {
        into.add(d.getString(PARAM).getValue());
        return;
      }
      for (BsonValue x : d.values()) params(x, into);
    } else if (v.isArray()) {
      for (BsonValue x : v.asArray()) params(x, into);
    }
  }

  private static boolean isParam(BsonDocument d) {
    return d.size() == 1 && d.containsKey(PARAM) && d.get(PARAM).isString();
  }

  /** Whether the document has a {@code $param} placeholder in the wrong shape (more keys, or not a name). */
  static boolean badPlaceholder(BsonValue v) {
    if (v == null) return false;
    if (v.isDocument()) {
      BsonDocument d = v.asDocument();
      if (d.containsKey(PARAM) && !isParam(d)) return true;
      for (BsonValue x : d.values()) if (badPlaceholder(x)) return true;
    } else if (v.isArray()) {
      for (BsonValue x : v.asArray()) if (badPlaceholder(x)) return true;
    }
    return false;
  }

  /** A copy of the value with each placeholder replaced by what {@code bind} gives for its name. */
  static BsonValue substitute(BsonValue v, Function<String, BsonValue> bind) {
    if (v.isDocument()) {
      BsonDocument d = v.asDocument();
      if (isParam(d)) return bind.apply(d.getString(PARAM).getValue());
      BsonDocument out = new BsonDocument();
      for (Map.Entry<String, BsonValue> e : d.entrySet()) out.put(e.getKey(), substitute(e.getValue(), bind));
      return out;
    }
    if (v.isArray()) {
      BsonArray out = new BsonArray();
      for (BsonValue x : v.asArray()) out.add(substitute(x, bind));
      return out;
    }
    return v;
  }

  /**
   * A value from a message as a BSON value: read as Extended JSON, and refused (in words) if it still
   * holds an operator, a regular expression or code, so a message can give a value but never change
   * what a filter or an update means.
   */
  static BsonValue fromMessage(JsonNode value, String what) throws NodeError {
    BsonValue v;
    try {
      v = BsonDocument.parse("{\"v\":" + value + "}").get("v");
    } catch (RuntimeException e) {
      throw new NodeError("The value for " + what + " is not Extended JSON: " + Why.of(e));
    }
    String bad = unsafe(v);
    if (bad != null)
      throw new NodeError(
          "The value for "
              + what
              + " holds "
              + bad
              + ", which a message may not give: a value from a message is a value only (use {\"$oid\": …},"
              + " {\"$date\": …} and the other Extended JSON types for types; put operators in the node's own"
              + " JSON). Nothing was run.");
    return v;
  }

  private static String unsafe(BsonValue v) {
    if (v == null) return null;
    BsonType t = v.getBsonType();
    if (t == BsonType.REGULAR_EXPRESSION) return "a regular expression";
    if (t == BsonType.JAVASCRIPT || t == BsonType.JAVASCRIPT_WITH_SCOPE) return "JavaScript";
    if (v.isDocument()) {
      for (Map.Entry<String, BsonValue> e : v.asDocument().entrySet()) {
        if (e.getKey().startsWith("$")) return "the operator " + e.getKey();
        String inner = unsafe(e.getValue());
        if (inner != null) return inner;
      }
    } else if (v.isArray()) {
      for (BsonValue x : v.asArray()) {
        String inner = unsafe(x);
        if (inner != null) return inner;
      }
    }
    return null;
  }

  /** A document as JSON, with its types as Extended JSON (relaxed, or canonical when asked). */
  static JsonNode json(BsonDocument d, boolean canonical) {
    return MAPPER.readTree(d.toJson(canonical ? CANONICAL : RELAXED));
  }

  /** A value (not necessarily a document) as JSON. */
  static JsonNode json(BsonValue v, boolean canonical) {
    if (v == null) return MAPPER.nullNode();
    if (v.isDocument()) return json(v.asDocument(), canonical);
    return json(new BsonDocument("v", v), canonical).get("v");
  }

  /** A string value as a BSON string. */
  static BsonValue text(String s) {
    return new BsonString(s);
  }
}
