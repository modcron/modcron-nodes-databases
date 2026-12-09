// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.mysql;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.testing.NodeHarness;
import java.io.ByteArrayOutputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Map;
import javax.net.ssl.SSLSocketFactory;
import org.junit.jupiter.api.Test;

/**
 * A server that asks for a sign-in method this plugin's driver does not do (it answers the driver's
 * first reply with an authentication switch to a plugin the driver lacks) is said in words, not as
 * "no connection came free within 10 s". Needs no MySQL: a stand-in server speaks the handshake.
 */
class UnsupportedAuthTest {
  static void packet(OutputStream o, int seq, byte[] p) throws Exception {
    o.write(new byte[] {(byte) p.length, (byte) (p.length >> 8), (byte) (p.length >> 16), (byte) seq});
    o.write(p);
    o.flush();
  }

  static byte[] handshake() throws Exception {
    ByteArrayOutputStream b = new ByteArrayOutputStream();
    b.write(10);
    b.write("10.11.0-Fake\0".getBytes());
    b.write(new byte[] {1, 0, 0, 0});
    b.write("abcdefgh".getBytes());
    b.write(0);
    int lower = 0x8000 | 0x0200 | 0x0001 | 0x0008;
    b.write(lower & 0xff);
    b.write(lower >> 8);
    b.write(45);
    b.write(new byte[] {2, 0});
    b.write(0x08 | 0x01);
    b.write(0);
    b.write(21);
    b.write(new byte[10]);
    b.write("ijklmnopqrst\0".getBytes());
    b.write("mysql_native_password\0".getBytes());
    return b.toByteArray();
  }

  /** A server that switches every client to this plugin after its first reply. */
  static ServerSocket switchesTo(String plugin, Thread[] holder) throws Exception {
    ServerSocket server = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
    holder[0] =
        Thread.ofVirtual()
            .start(
                () -> {
                  while (true) {
                    try {
                      Socket c = server.accept();
                      Thread.ofVirtual()
                          .start(
                              () -> {
                                try (c) {
                                  OutputStream o = c.getOutputStream();
                                  packet(o, 0, handshake());
                                  c.getInputStream().read(new byte[4096]);
                                  ByteArrayOutputStream sw = new ByteArrayOutputStream();
                                  sw.write(0xfe);
                                  sw.write((plugin + "\0").getBytes());
                                  sw.write("0123456789abcdefghij\0".getBytes());
                                  packet(o, 2, sw.toByteArray());
                                  Thread.sleep(2_000);
                                } catch (Exception e) {
                                  // the client went
                                }
                              });
                    } catch (Exception e) {
                      return;
                    }
                  }
                });
    return server;
  }

  @Test
  void aServerThatAsksForAMethodTheDriverLacksIsSaidInWordsByTheNode() throws Exception {
    Thread[] t = new Thread[1];
    try (ServerSocket server = switchesTo("authentication_webauthn_client", t)) {
      var service = new MysqlService("127.0.0.1", server.getLocalPort(), "d", "u", "pw-secret", "disable", false, 2, 10);
      try (NodeHarness h =
          NodeHarness.of(MysqlQuery.class)
              .service("db", service)
              .config(Map.of("service", "db", "sql", "SELECT 1 AS one", "result", "first-row"))
              .start()) {
        h.send("{}");
        String what = h.poll("error", Duration.ofSeconds(30)).error().what();
        assertThat(what)
            .startsWith("Not run: Cannot reach the database of service db: the server asks for a sign-in method this plugin does not support (authentication_webauthn_client)")
            .contains("caching_sha2_password")
            .doesNotContain("came free")
            .doesNotContain("127.0.0.1")
            .doesNotContain("pw-secret");
        assertThat(h.alarm().text()).contains("authentication_webauthn_client").doesNotContain("127.0.0.1");
      }
    } finally {
      t[0].interrupt();
    }
  }

  @Test
  void failedConnectsLeaveNoPoolSlotTakenAndEveryOneSaysWhy() throws Exception {
    Thread[] t = new Thread[1];
    try (ServerSocket server = switchesTo("authentication_ldap_sasl_client", t)) {
      Settings s = new MysqlService("127.0.0.1", server.getLocalPort(), "d", "u", "pw", "disable", false, 2, 10).settings();
      try (Pools.Link link = Pools.open(s, (SSLSocketFactory) SSLSocketFactory.getDefault())) {
        java.util.List<Throwable> failures = java.util.Collections.synchronizedList(new java.util.ArrayList<>());
        java.util.List<Thread> callers = new java.util.ArrayList<>();
        for (int i = 0; i < 5; i++) { // five in a row on a pool of two
          callers.add(
              Thread.ofVirtual()
                  .start(
                      () -> {
                        try (var c = link.connection()) {
                          failures.add(new AssertionError("a connection was made"));
                        } catch (SQLException e) {
                          failures.add(e);
                        }
                      }));
        }
        for (Thread c : callers) c.join();
        assertThat(failures).hasSize(5);
        for (Throwable f : failures) {
          assertThat(Failures.connectCause(f)).as("each failure says why").startsWith("the server asks for a sign-in method");
        }
        assertThat(link.open()).as("no slot of the pool is left taken").isZero();
      }
    } finally {
      t[0].interrupt();
    }
  }

  @Test
  void theWordsForAMissingDriverPartNameNoAddress() {
    SQLException wrapped =
        new java.sql.SQLTransientConnectionException(
            "pool: Connection is not available",
            new MysqlDataSource.MissingPart(
                MysqlDataSource.missingPart(new NoClassDefFoundError("com/sun/jna/platform/win32/Win32Exception")), null));
    assertThat(Failures.connectCause(wrapped)).contains("SSPI").contains("password sign-in");
    assertThat(MysqlDataSource.missingPart(new NoClassDefFoundError("org/some/Other")))
        .contains("does not include")
        .doesNotContain("org/some");
    assertThat(Failures.unsupportedAuth(new SQLException("x")) ).isNull();
  }

  /** "All N are in use" is only for a real wait for the pool; any other failure says only what is known. */
  @Test
  void allInUseIsOnlyForARealPoolWait() {
    var wait =
        new java.sql.SQLTransientConnectionException(
            "pool - Connection is not available, request timed out after 10001ms (total=2, active=2, idle=0, waiting=3).");
    assertThat(Failures.noConnection("db", wait, 2, 10))
        .isEqualTo(
            "No connection of service db came free within 10 s: all 2 are in use (raise Most connections in the service, or send fewer messages at once).");
    var noneMade =
        new java.sql.SQLTransientConnectionException(
            "pool - Connection is not available, request timed out after 10001ms (total=0, active=0, idle=0, waiting=0).",
            new RuntimeException("Could not connect to 10.9.8.7:3306 as secret-user"));
    assertThat(Failures.noConnection("db", noneMade, 2, 10))
        .startsWith("No connection of service db could be made: the driver gave no reason this plugin can show")
        .doesNotContain("in use")
        .doesNotContain("came free")
        .doesNotContain("10.9.8.7")
        .doesNotContain("secret-user");
    assertThat(Failures.typesOf(noneMade)).isEqualTo("SQLTransientConnectionException <- RuntimeException");
    var noFigures = new java.sql.SQLException("something else, with no pool figures");
    assertThat(Failures.noConnection("db", noFigures, 2, 10)).contains("could be made");
  }
}
