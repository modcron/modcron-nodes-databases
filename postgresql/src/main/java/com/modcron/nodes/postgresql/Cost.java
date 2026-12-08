// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.postgresql;

import tools.jackson.databind.JsonNode;

/**
 * What a value costs as the server counts messages: the server's shape model for payloads on the
 * heap (each object, field, array, element, string and number a fixed amount, and each string its
 * characters), with the larger figures of a JVM without compact object headers. The same figures
 * size the working memory a result is built in, since they are what the rows hold on the heap.
 */
final class Cost {
  private Cost() {}

  static final long OBJECT = 160;
  static final long FIELD = 40;
  static final long ARRAY = 96;
  static final long ELEMENT = 4;
  static final long STRING = 60;
  static final long NUMBER = 34;

  /** A string of this text. */
  static long text(String s) {
    long chars = latin1(s) ? s.length() : 2L * s.length();
    return STRING + chars + chars / 16;
  }

  /** A whole tree. */
  static long of(JsonNode n) {
    if (n == null) return 0;
    if (n.isObject()) {
      long[] h = {OBJECT};
      ((tools.jackson.databind.node.ObjectNode) n).forEachEntry((k, v) -> h[0] += FIELD + of(v));
      return h[0];
    }
    if (n.isArray()) {
      long h = ARRAY + ELEMENT * n.size();
      for (JsonNode e : n) h += of(e);
      return h;
    }
    if (n.isString()) return text(n.asString());
    if (n.isBinary()) return STRING + n.binaryValue().length;
    return n.isNumber() ? NUMBER : 0;
  }

  private static boolean latin1(String s) {
    for (int i = 0; i < s.length(); i++) if (s.charAt(i) > 0xFF) return false;
    return true;
  }
}
