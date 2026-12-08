// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.postgresql;

import com.modcron.node.Message;
import com.modcron.testing.NodeHarness;
import java.time.Duration;
import java.util.Map;

/**
 * Run by {@link TlsTest} in a JVM whose trust store holds the test server's certificate: the
 * service with TLS require and the certificate checked, reaching the server as localhost (its
 * name) and as 127.0.0.1 (not its name). Prints one line for each: the row, or the error.
 */
public final class TlsVerifiedMain {
  public static void main(String[] args) {
    int port = Integer.parseInt(args[0]);
    String db = args[1];
    for (String host : new String[] {"localhost", "127.0.0.1"}) {
      var service = new PostgresqlService(host, port, db, TestPostgres.USER, TestPostgres.PASSWORD, "require", false, null, null);
      try (var h =
          NodeHarness.of(PostgresqlQuery.class)
              .service("db", service)
              .config(Map.of("service", "db", "sql", "SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()", "result", "first-row"))
              .start()) {
        h.send("{}");
        Message ok = h.poll("out", Duration.ofSeconds(20));
        if (ok != null) System.out.println(host + ": " + ok.payload());
        else System.out.println(host + ": " + h.nextError().error().what());
      }
    }
  }
}
