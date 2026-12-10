// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.mongodb;

import com.modcron.node.Message;
import com.modcron.testing.NodeHarness;
import java.time.Duration;
import java.util.Map;

/**
 * Run by {@link TlsTest} in a JVM whose trust store holds the test server's certificate: the service
 * with TLS and the certificate checked, reaching a server whose certificate names localhost, and one whose trusted certificate names another host. Prints one line for each: the result, or the error.
 */
public final class TlsVerifiedMain {
  public static void main(String[] args) {
    // localhost, whose certificate is trusted here and names localhost; and a server whose trusted certificate names another host
    run("right name", "localhost", Integer.parseInt(args[0]));
    run("wrong name", "localhost", Integer.parseInt(args[1]));
    // the trusted certificate names localhost; the server is reached by its address, which the
    // certificate does not carry: the name check must not be made against the address's own
    // reverse name ("localhost" for 127.0.0.1), which whoever runs the address's DNS decides
    run("ip address", "127.0.0.1", Integer.parseInt(args[0]));
  }

  private static void run(String what, String host, int port) {
    var service = new MongodbService(null, host, port, null, null, null, null, "d", true, false, null, null);
    try (var h = NodeHarness.of(MongodbNode.class).service("db", service).config(Map.of("service", "db", "collection", "c")).start()) {
      h.send("{}");
      Message ok = h.poll("out", Duration.ofSeconds(30));
      if (ok != null) System.out.println(what + ": " + ok.payload());
      else System.out.println(what + ": " + h.nextError().error().what());
    }
  }
}
