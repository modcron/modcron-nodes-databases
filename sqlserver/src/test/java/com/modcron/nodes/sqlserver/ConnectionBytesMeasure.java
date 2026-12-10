// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.sqlserver;

import java.lang.management.ManagementFactory;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.ArrayList;
import java.util.List;

/**
 * Measures what one open connection holds on the heap, for {@link Settings#CONNECTION_BYTES}: opens
 * connections through the plugin's own data source (as the pool makes them), uses each for a few
 * different statements of rows (so the driver's buffers are as in use), and divides the growth of
 * the heap after a full collection, without TLS or with it (its buffers grown to full records by
 * the rows). Run by {@link ConnectionBytesTest} and {@link TlsTest}; prints "per connection: N".
 */
public final class ConnectionBytesMeasure {
  public static void main(String[] args) throws Exception {
    int port = Integer.parseInt(args[0]);
    String db = args[1];
    boolean tls = args.length > 2 && args[2].equals("tls");
    int n = 40;
    Settings s =
        new SqlServerService("127.0.0.1", port, db, TestSqlServer.USER, TestSqlServer.PASSWORD, tls ? "require" : "disable", tls, n, 10)
            .settings();
    try (MsDataSource source = new MsDataSource(s, TestSqlServer.trust())) {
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

  static List<Connection> open(MsDataSource source, int n) throws Exception {
    List<Connection> out = new ArrayList<>();
    for (int i = 0; i < n; i++) {
      Connection c = source.getConnection();
      for (int k = 0; k < 8; k++) {
        try (PreparedStatement ps = c.prepareStatement("SELECT TOP (400) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS g, REPLICATE('x', 200) + '" + k + "' AS t FROM sys.all_columns WHERE object_id > ?")) {
          ps.setInt(1, 0);
          for (int run = 0; run < 12; run++)
            try (ResultSet r = ps.executeQuery()) {
              while (r.next()) r.getString(2);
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
