// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.redis;

import java.lang.management.ManagementFactory;
import java.util.ArrayList;
import java.util.List;
import javax.net.ssl.SSLSocketFactory;

/**
 * Measures what one open connection holds on the heap, for {@link Settings#CONNECTION_BYTES}: opens
 * connections the way the pool makes them, uses each for a few commands that read and write values
 * (so its buffers are as in use), and divides the growth of the heap after a full collection by
 * their number, without TLS or with it. Run by {@link ConnectionBytesTest} and {@link TlsTest};
 * prints "per connection: N".
 */
public final class ConnectionBytesMeasure {
  public static void main(String[] args) throws Exception {
    int port = Integer.parseInt(args[0]);
    boolean tls = args.length > 1 && args[1].equals("tls"); // with -Djavax.net.ssl.trustStore trusting it
    int n = 40;
    Settings s = new RedisService(tls ? "localhost" : "127.0.0.1", port, "", "", 0, tls ? "require" : "disable", false, n, 10).settings();
    SSLSocketFactory factory = (SSLSocketFactory) SSLSocketFactory.getDefault();
    // warm up: classes loaded, before the first figure
    for (Wire w : open(s, factory, 2)) w.close();
    long before = used();
    List<Wire> held = open(s, factory, n);
    long after = used();
    System.out.println("per connection: " + (after - before) / n);
    for (Wire w : held) w.close();
  }

  static List<Wire> open(Settings s, SSLSocketFactory factory, int n) throws Exception {
    List<Wire> out = new ArrayList<>();
    byte[] value = "v".repeat(100_000).getBytes();
    for (int i = 0; i < n; i++) {
      Wire w = Wire.open(s, factory);
      for (int k = 0; k < 3; k++) {
        w.command(List.of(Wire.b("SET"), Wire.b("measure" + k), value), 1 << 20, java.time.Duration.ofSeconds(10));
        w.command(List.of(Wire.b("GET"), Wire.b("measure" + k)), 1 << 20, java.time.Duration.ofSeconds(10));
      }
      out.add(w);
    }
    return out;
  }

  static long used() throws InterruptedException {
    for (int i = 0; i < 5; i++) {
      System.gc();
      Thread.sleep(100);
    }
    var m = ManagementFactory.getMemoryMXBean().getHeapMemoryUsage();
    return m.getUsed();
  }
}
