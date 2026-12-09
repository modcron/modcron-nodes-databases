// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.influxdb;

import com.modcron.kit.Why;
import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.Path;
import com.modcron.node.Problem;
import java.util.List;
import tools.jackson.databind.JsonNode;

/** Small helpers the InfluxDB nodes share. */
final class Support {
  private Support() {}

  static boolean blank(String s) {
    return s == null || s.isBlank();
  }

  /** Checks a path field: valid, and (for a result) under payload. */
  static void checkPath(String field, String path, boolean underPayload, List<Problem> problems) {
    if (blank(path)) return;
    if (!Path.isValid(path.strip())) {
      problems.add(Problem.error(field, "Not a valid path."));
    } else if (underPayload && !Path.parse(path.strip()).root().equals("payload")) {
      problems.add(Problem.error(field, "The result can only be written under payload."));
    }
  }

  /** The value at a path of the message; the words if the path is not one. */
  static JsonNode read(Message in, String path) throws NodeError {
    try {
      return in.valueAt(path.strip());
    } catch (IllegalArgumentException e) {
      throw new NodeError("Bad path '" + path.strip() + "': " + Why.of(e), e);
    }
  }

  /** Writes a result at the path, or returns the message as it came when none is set. */
  static Message write(Message in, String path, JsonNode result) throws NodeError {
    if (blank(path)) return in;
    try {
      return Path.parse(path.strip()).write(in, result);
    } catch (IllegalArgumentException e) {
      throw new NodeError("Cannot write the result: " + Why.of(e), e);
    }
  }

  /** "1 point", "2 points". */
  static String count(long n, String one) {
    return n + " " + one + (n == 1 ? "" : "s");
  }

  static String mib(long bytes) {
    double m = bytes / (1024.0 * 1024.0);
    return (m == Math.rint(m) ? String.valueOf((long) m) : String.format("%.1f", m)) + " MiB";
  }
}
