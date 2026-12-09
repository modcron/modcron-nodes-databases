// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.influxdb;

import com.modcron.kit.KitHttp;
import com.modcron.node.NodeError;
import com.modcron.node.NodeHost;
import com.modcron.node.TlsTrust;
import java.time.Duration;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** What both nodes share: the HTTP client for a service and InfluxDB's error answers in words. */
final class Api {
  private Api() {}

  static final JsonMapper JSON = JsonMapper.builder().build();

  /** The name InfluxDB goes by in errors and log lines. */
  static final String NAME = "InfluxDB";

  /** The client for a service's settings: signed in, its secrets blanked, InfluxDB's own error words. */
  static KitHttp client(NodeHost<?> host, InfluxdbService.Target t, Duration timeout, long answerCap) throws NodeError {
    KitHttp.Builder b =
        (t.skipTlsChecks() ? KitHttp.of(host, t.base(), TlsTrust.UNVERIFIED) : KitHttp.of(host, t.base()))
            .service(NAME)
            .timeout(timeout)
            .answerCap(answerCap)
            .errorWords(Api::words)
            .secret(t.token());
    String auth = t.authorization();
    if (auth != null) b.secretHeader("Authorization", auth);
    return b.build();
  }

  /**
   * InfluxDB's error answer in its own words: v2's {@code {"code":"invalid","message":"..."}}, v3's
   * {@code {"error":"..."}} (or {@code {"error":{"message":...}}}), or plain text. Null (the kit's
   * words) when it has none.
   */
  static String words(int status, String answer) {
    String d = description(answer);
    return d == null ? null : NAME + " answered " + status + ": " + d;
  }

  static String description(String answer) {
    if (answer == null || answer.isBlank()) return null;
    String a = answer.strip();
    if (!a.startsWith("{")) return null;
    try {
      JsonNode n = JSON.readTree(a);
      String message = text(n.path("message"));
      if (message == null) message = text(n.path("error"));
      if (message == null) message = text(n.path("error").path("message"));
      if (message == null) return null;
      String code = text(n.path("code"));
      return code == null || message.startsWith(code) ? message : code + ": " + message;
    } catch (RuntimeException e) {
      return null;
    }
  }

  private static String text(JsonNode n) {
    return n.isString() && !n.asString().isBlank() ? n.asString().strip() : null;
  }
}
