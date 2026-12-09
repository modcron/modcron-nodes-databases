// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.redis;

import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.Path;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;
import tools.jackson.databind.json.JsonMapper;

/** Values between a message and Redis: what goes out as bytes, and what a reply becomes. */
final class Values {
  private Values() {}

  private static final JsonNodeFactory F = JsonNodeFactory.instance;
  private static final JsonMapper JSON = JsonMapper.builder().build();

  /** How a byte string of Redis is read into the message. */
  enum ReadAs {
    TEXT,
    JSON,
    BASE64;

    static ReadAs of(String s) {
      if (s == null || s.isBlank()) return TEXT;
      return switch (s.strip()) {
        case "json" -> JSON;
        case "base64" -> BASE64;
        default -> TEXT;
      };
    }
  }

  /** The text of a template for this message, refusing in words when a value in it is missing. */
  static String render(String template, Message in, String what) throws NodeError {
    if (template == null) return "";
    for (String p : Path.templatePaths(template)) {
      JsonNode v;
      try {
        v = in.valueAt(p);
      } catch (IllegalArgumentException e) {
        throw new NodeError("The path " + p + " in " + what + " cannot be read: " + Why.of(e));
      }
      if (v == null || v.isMissingNode() || v.isNull())
        throw new NodeError("The message has no value at " + p + " for " + what + ". Nothing was sent to Redis.");
    }
    try {
      return Path.render(template, in);
    } catch (IllegalArgumentException e) {
      throw new NodeError(what + " cannot be filled in: " + Why.of(e));
    }
  }

  /** The value at a path of the message as the bytes to store: text as it is, anything else as JSON text. */
  static byte[] valueAt(Message in, String path, String what) throws NodeError {
    JsonNode v;
    try {
      v = in.valueAt(path);
    } catch (IllegalArgumentException e) {
      throw new NodeError("The path " + path + " cannot be read: " + Why.of(e));
    }
    if (v == null || v.isMissingNode() || v.isNull())
      throw new NodeError(
          "The message has no value at " + path + " for " + what + ". Nothing was sent to Redis. (To remove a key, use Delete.)");
    return bytes(v);
  }

  static byte[] bytes(JsonNode v) {
    return (v.isString() ? v.asString() : v.toString()).getBytes(StandardCharsets.UTF_8);
  }

  /** A byte string of Redis in the message: null for nil. */
  static JsonNode read(byte[] bytes, ReadAs as, String what) throws NodeError {
    if (bytes == null) return F.nullNode();
    switch (as) {
      case BASE64:
        return F.stringNode(Base64.getEncoder().encodeToString(bytes));
      case JSON:
        {
          String t = text(bytes, what);
          try {
            return JSON.readTree(t);
          } catch (RuntimeException e) {
            throw new NodeError(what + " is not valid JSON: choose Read as text, or base64.");
          }
        }
      default:
        return F.stringNode(text(bytes, what));
    }
  }

  private static String text(byte[] bytes, String what) throws NodeError {
    try {
      return StandardCharsets.UTF_8
          .newDecoder()
          .onMalformedInput(CodingErrorAction.REPORT)
          .onUnmappableCharacter(CodingErrorAction.REPORT)
          .decode(ByteBuffer.wrap(bytes))
          .toString();
    } catch (CharacterCodingException e) {
      throw new NodeError(what + " is not text (it holds bytes that are not UTF-8): choose Read as base64.");
    }
  }

  /** A reply as JSON; a failure the server gave is thrown in words. */
  static JsonNode json(Reply r, ReadAs as, String what) throws NodeError {
    switch (r) {
      case Reply.Status s:
        return F.stringNode(s.text());
      case Reply.Failure f:
        throw new NodeError(Failures.serverWords(f.text()));
      case Reply.Integer i:
        return F.numberNode(i.value());
      case Reply.Bulk b:
        return read(b.bytes(), as, what);
      case Reply.Skipped k:
        throw new NodeError(what + " was larger than allowed.");
      case Reply.Items l:
        {
          if (l.items() == null) return F.nullNode();
          ArrayNode a = F.arrayNode();
          for (Reply e : l.items()) a.add(json(e, as, what));
          return a;
        }
    }
  }

  /** An even list of field and value replies as an object (HGETALL), values read as asked. */
  static ObjectNode pairs(List<Reply> items, ReadAs as, String what) throws NodeError {
    ObjectNode o = F.objectNode();
    for (int i = 0; i + 1 < items.size(); i += 2) {
      JsonNode name = json(items.get(i), ReadAs.TEXT, "A field name");
      o.set(name.asString(), json(items.get(i + 1), as, what));
    }
    return o;
  }
}
