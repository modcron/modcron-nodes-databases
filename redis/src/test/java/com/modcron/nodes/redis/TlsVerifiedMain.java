// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.redis;

import com.modcron.node.Message;
import com.modcron.testing.NodeHarness;
import java.time.Duration;
import java.util.Map;

/**
 * Run by {@link TlsTest} in a JVM whose trust store holds the test server's certificate: the service
 * with TLS required and the certificate checked, reaching the server as localhost (its name) and as
 * 127.0.0.1 (not its name). Prints one line for each: the value, or the error.
 */
public final class TlsVerifiedMain {
  public static void main(String[] args) {
    int port = Integer.parseInt(args[0]);
    int database = Integer.parseInt(args[1]);
    for (String host : new String[] {"localhost", "127.0.0.1"}) {
      var service = new RedisService(host, port, "", "", database, "require", false, null, null);
      try (var h = NodeHarness.of(RedisNode.class).service("r", service).config(Map.of("service", "r", "operation", "get", "key", "k")).start()) {
        h.send("{}");
        Message ok = h.poll("out", Duration.ofSeconds(20));
        if (ok != null) System.out.println(host + ": " + ok.payload().asString());
        else System.out.println(host + ": " + h.nextError().error().what());
      }
    }
  }
}
