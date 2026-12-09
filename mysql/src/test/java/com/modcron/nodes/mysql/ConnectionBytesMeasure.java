// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.mysql;

import java.lang.management.ManagementFactory;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.ArrayList;
import java.util.List;
import javax.net.ssl.SSLSocketFactory;

/**
 * Measures what one open connection holds on the heap, for {@link Settings#CONNECTION_BYTES}: opens
 * connections through the plugin's own data source (as the pool makes them), uses each for a few
 * different statements of rows (so the driver's buffers are as in use), and divides the growth of
 * the heap after a full collection, without TLS or with it. Run by {@link ConnectionBytesTest} and
 * {@link TlsTest}; prints "per connection: N".
 */
public final class ConnectionBytesMeasure {
  public static void main(String[] args) throws Exception {
    int port = Integer.parseInt(args[0]);
    String db = args[1];
    boolean tls = args.length > 2 && args[2].equals("tls"); // with -Djavax.net.ssl.trustStore trusting it
    int n = 40;
    Settings s =
        new MysqlService(tls ? "localhost" : "127.0.0.1", port, db, TestDb.USER, TestDb.PASSWORD, tls ? "require" : "disable", false, n, 10)
            .settings();
    try (MysqlDataSource source = new MysqlDataSource(s, (SSLSocketFactory) SSLSocketFactory.getDefault())) {
      // warm up: classes loaded, caches made, before the first figure
      List<Connection> warm = open(source, 2);
      for (Connection c : warm) c.close();
      long before = used();
      List<Connection> held = open(source, n);
      long after = used();
      System.out.println("per connection: " + (after - before) / n);
      for (Connection c : held) c.close();
    }
  }

  static List<Connection> open(MysqlDataSource source, int n) throws Exception {
    List<Connection> out = new ArrayList<>();
    for (int i = 0; i < n; i++) {
      Connection c = source.getConnection();
      for (int k = 0; k < 8; k++) {
        try (PreparedStatement ps = c.prepareStatement("SELECT CONCAT(REPEAT('x', 200), " + k + ") AS t FROM information_schema.columns WHERE ordinal_position > ? LIMIT 400")) {
          ps.setInt(1, 0);
          ps.setFetchSize(1);
          for (int run = 0; run < 6; run++)
            try (ResultSet r = ps.executeQuery()) {
              while (r.next()) r.getString(1);
            }
        }
      }
      out.add(c);
    }
    return out;
  }

  static long used() throws InterruptedException {
    for (int i = 0; i < 4; i++) {
      System.gc();
      Thread.sleep(100);
    }
    return ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed();
  }
}
