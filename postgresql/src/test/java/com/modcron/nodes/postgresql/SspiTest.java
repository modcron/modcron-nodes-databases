// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.postgresql;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.sql.SQLException;
import javax.net.ssl.SSLSocketFactory;
import org.junit.jupiter.api.Test;

/**
 * A server that asks for SSPI sign-in (Windows, {@code sspi} in pg_hba) makes the driver reach for
 * waffle and jna, which this plugin does not bundle: that is an Error that nothing catches, and
 * the pool would say that no connection came free. It is said in words instead. Needs no PostgreSQL:
 * a stand-in server sends the authentication request.
 */
class SspiTest {
  /** A server that answers the start-up with "AuthenticationSSPI" (code 9) and hangs on. */
  static ServerSocket askForSspi(Thread[] holder) throws Exception {
    return askForSspi(holder, false);
  }

  /** {@code forever}: serves every connection that comes, not only the first. */
  static ServerSocket askForSspi(Thread[] holder, boolean forever) throws Exception {
    ServerSocket server = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
    Thread t =
        Thread.ofVirtual()
            .start(
                () -> {
                  do {
                    try {
                      Socket c = server.accept();
                      Thread.ofVirtual()
                          .start(
                              () -> {
                                try (c) {
                                  DataInputStream in = new DataInputStream(c.getInputStream());
                                  DataOutputStream out = new DataOutputStream(c.getOutputStream());
                                  int length = in.readInt();
                                  in.readFully(new byte[length - 4]); // the start-up message (SSL is off)
                                  out.writeByte('R');
                                  out.writeInt(8);
                                  out.writeInt(9); // AuthenticationSSPI
                                  out.flush();
                                  Thread.sleep(3_000);
                                } catch (Exception e) {
                                  // the client went
                                }
                              });
                    } catch (Exception e) {
                      return; // closed
                    }
                  } while (forever);
                });
    holder[0] = t;
    return server;
  }

  @Test
  void aServerThatAsksForSspiIsRefusedInWordsNotAnUncaughtError() throws Exception {
    Thread[] t = new Thread[1];
    try (ServerSocket server = askForSspi(t)) {
      Settings s =
          new PostgresqlService("127.0.0.1", server.getLocalPort(), "d", "u", "pw", "disable", false, 2, 10).settings();
      try (PgDataSource ds = new PgDataSource(s, (SSLSocketFactory) SSLSocketFactory.getDefault())) {
        assertThatThrownBy(ds::getConnection)
            .isInstanceOf(PgDataSource.MissingPart.class)
            .satisfies(
                e ->
                    assertThat(e.getMessage())
                        .contains("SSPI")
                        .contains("password (scram)")
                        .doesNotContain("127.0.0.1")
                        .doesNotContain("pw"));
      }
    } finally {
      t[0].interrupt();
    }
  }

  @Test
  void aQueryNodeSaysItInWordsWithAnAlarmNamingNoAddress() throws Exception {
    Thread[] t = new Thread[1];
    try (ServerSocket server = askForSspi(t)) {
      var service =
          new PostgresqlService("127.0.0.1", server.getLocalPort(), "d", "u", "pw", "disable", false, 2, 10);
      try (var h =
          com.modcron.testing.NodeHarness.of(PostgresqlQuery.class)
              .service("db", service)
              .config(java.util.Map.of("service", "db", "sql", "SELECT 1 AS one", "result", "first-row"))
              .start()) {
        h.send("{}");
        String what = h.poll("error", java.time.Duration.ofSeconds(30)).error().what();
        assertThat(what)
            .startsWith("Not run: Cannot reach the database of service db: The server asks for SSPI sign-in")
            .doesNotContain("came free")
            .doesNotContain("127.0.0.1")
            .doesNotContain("pw");
        assertThat(h.alarm().text()).contains("SSPI").doesNotContain("127.0.0.1");
      }
    } finally {
      t[0].interrupt();
    }
  }

  @Test
  void failedConnectsLeaveNoPoolSlotTakenAndEveryOneSaysWhy() throws Exception {
    Thread[] t = new Thread[1];
    try (ServerSocket server = askForSspi(t, true)) {
      Settings s =
          new PostgresqlService("127.0.0.1", server.getLocalPort(), "d", "u", "pw", "disable", false, 2, 10).settings();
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
          assertThat(f).isInstanceOf(SQLException.class);
          assertThat(Failures.connectCause(f)).as("each failure says why").startsWith("The server asks for SSPI sign-in");
        }
        assertThat(link.open()).as("no slot of the pool is left taken").isZero();
      }
    } finally {
      t[0].interrupt();
    }
  }

  @Test
  void theNodeSaysItAsACauseOfNotReachingTheDatabase() {
    SQLException wrapped =
        new java.sql.SQLTransientConnectionException(
            "pool: Connection is not available",
            new PgDataSource.MissingPart(
                PgDataSource.missingPart(new NoClassDefFoundError("com/sun/jna/platform/win32/Win32Exception")),
                null));
    assertThat(Failures.connectCause(wrapped)).startsWith("The server asks for SSPI sign-in");
  }

  @Test
  void theWordsForAMissingPartNameNoAddress() {
    assertThat(PgDataSource.missingPart(new NoClassDefFoundError("com/sun/jna/platform/win32/Win32Exception")))
        .contains("SSPI");
    assertThat(PgDataSource.missingPart(new NoClassDefFoundError("org/some/Other")))
        .contains("does not include")
        .doesNotContain("org/some");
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
            new RuntimeException("Could not connect to 10.9.8.7:5432 as secret-user"));
    assertThat(Failures.noConnection("db", noneMade, 2, 10))
        .startsWith("No connection of service db could be made: the driver gave no reason this plugin can show")
        .doesNotContain("in use")
        .doesNotContain("came free")
        .doesNotContain("10.9.8.7")
        .doesNotContain("secret-user");
    assertThat(Failures.typesOf(noneMade)).isEqualTo("SQLTransientConnectionException <- RuntimeException");
  }
}
