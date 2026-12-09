// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.mysql;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.extension.BeforeEachCallback;
import org.junit.jupiter.api.extension.ExtensionContext;

/**
 * A real MariaDB or MySQL for a test class, from {@link Servers}: each test gets a fresh database
 * of its own and signs in as a user with a password ({@link #USER}, {@link #PASSWORD}); only the
 * administrator signs in without one. One server is shared by every class that does not ask for its
 * own ({@link #ownServer}).
 */
final class TestDb implements BeforeEachCallback, org.junit.jupiter.api.extension.AfterEachCallback {
  static final String USER = "modcron_test";
  static final String PASSWORD = "pw-Zx81-not-for-words";

  private static final AtomicInteger NUMBER = new AtomicInteger();
  private static final java.util.Map<String, Servers.Server> KEPT = new java.util.concurrent.ConcurrentHashMap<>();

  Flavour flavour;
  private final boolean own;
  private java.util.function.BiFunction<Flavour, java.nio.file.Path, List<String>> options = (f, dir) -> List.of();
  private Servers.Server server;
  private String database;
  private boolean fixtures;
  private boolean keep;

  /** The flavour is the test class's {@code @Parameter Flavour} field, read before each test. */
  TestDb() {
    this(false);
  }

  private TestDb(boolean own) {
    this.own = own;
  }

  /**
   * A server of the class's own with TLS on, its certificate self-signed for the name localhost
   * only ({@link #certificates()}): from this machine's trust it is neither trusted nor, at
   * 127.0.0.1, the right name.
   */
  static TestDb withTls() {
    TestDb d = new TestDb(true);
    d.options = (f, dir) -> {
      try {
        Certificates.make(dir);
      } catch (java.io.IOException e) {
        throw new java.io.UncheckedIOException(e);
      }
      return List.of("--ssl-cert=" + dir.resolve("server.crt"), "--ssl-key=" + dir.resolve("server.key"), "--ssl-ca=" + dir.resolve("server.crt"));
    };
    return d;
  }

  /** A server of the class's own with no TLS at all (a stock MariaDB has none; MySQL is told to have none). */
  static TestDb withoutTls() {
    TestDb d = new TestDb(true);
    d.options = (f, dir) -> f == Flavour.MYSQL ? List.of("--tls-version=") : List.of("--skip-ssl");
    return d;
  }

  /** The folder with the TLS server's certificate as a trust store, {@code trust.p12} (password changeit). */
  java.nio.file.Path certificates() {
    return server.dir();
  }

  /** Lets the tests read the {@code fixtures} database: a million numbers ({@code fixtures.million}), the ten digits and a few blobs. */
  TestDb withFixtures() {
    fixtures = true;
    return this;
  }

  /** A server of the class's own, which the test may stop and start; started on first use. */
  static TestDb ownServer() {
    return new TestDb(true);
  }

  @Override
  public void beforeEach(ExtensionContext context) {
    if (flavour == null) flavour = flavourOf(context.getRequiredTestInstance());
    Servers.assumeAvailable(flavour);
    if (server == null)
      server = !own ? Servers.shared(flavour) : keep ? KEPT.computeIfAbsent(context.getRequiredTestClass().getName() + flavour, k -> Servers.start(flavour, options)) : Servers.start(flavour, options);
    database = "t_" + NUMBER.incrementAndGet();
    server.admin(null, "CREATE DATABASE " + database);
    server.admin(null, "CREATE USER IF NOT EXISTS '" + USER + "'@'%' IDENTIFIED BY '" + PASSWORD + "'");
    server.admin(null, "GRANT ALL ON " + database + ".* TO '" + USER + "'@'%'");
    if (fixtures) {
      server.ensureFixtures();
      server.admin(null, "GRANT SELECT ON fixtures.* TO '" + USER + "'@'%'");
    }
  }

  private static Flavour flavourOf(Object test) {
    try {
      for (Class<?> k = test.getClass(); k != null; k = k.getSuperclass())
        for (java.lang.reflect.Field f : k.getDeclaredFields()) {
          if (f.getType() == Flavour.class) {
            f.setAccessible(true);
            return (Flavour) f.get(test);
          }
        }
    } catch (ReflectiveOperationException e) {
      throw new IllegalStateException(e);
    }
    throw new IllegalStateException("The test class has no Flavour field");
  }

  /** A server of its own is stopped after each test, unless the test class shares it ({@link #keepServer}). */
  @Override
  public void afterEach(ExtensionContext context) {
    if (own && !keep && server != null) {
      server.stopQuietly();
      server = null;
    }
  }

  /** A server of the class's own that all its tests share (and need not stop or start). */
  TestDb keepServer() {
    keep = true;
    return this;
  }

  MysqlService service() {
    return service(PASSWORD);
  }

  MysqlService service(String password) {
    return new MysqlService("127.0.0.1", server.port, database, USER, password, "disable", false, null, null);
  }

  MysqlService service(String host, String tls, boolean skipTlsChecks) {
    return new MysqlService(host, server.port, database, USER, PASSWORD, tls, skipTlsChecks, null, null);
  }

  Servers.Server server() {
    return server;
  }

  int port() {
    return server.port;
  }

  String database() {
    return database;
  }

  /** Runs SQL on this test's database as the test user. */
  void sql(String sql) {
    try (Connection c = server.connect(database, USER, PASSWORD, false); Statement s = c.createStatement()) {
      s.execute(sql);
    } catch (SQLException e) {
      throw new IllegalStateException(e);
    }
  }

  /** The first column of every row of a query on this test's database. */
  List<String> column(String sql) {
    try (Connection c = server.connect(database, USER, PASSWORD, false);
        Statement s = c.createStatement();
        ResultSet r = s.executeQuery(sql)) {
      List<String> out = new ArrayList<>();
      while (r.next()) out.add(r.getString(1));
      return out;
    } catch (SQLException e) {
      throw new IllegalStateException(e);
    }
  }

  String one(String sql) {
    List<String> c = column(sql);
    return c.isEmpty() ? null : c.getFirst();
  }

  /** Connections Modcron has open to this test's database now. */
  int modcronConnections() {
    return Integer.parseInt(
        adminColumn("SELECT count(*) FROM information_schema.processlist WHERE db = '" + database + "' AND id <> connection_id()").getFirst());
  }

  /** The first column of a query run as the administrator. */
  List<String> adminColumn(String sql) {
    try (Connection c = server.admin(null);
        Statement s = c.createStatement();
        ResultSet r = s.executeQuery(sql)) {
      List<String> out = new ArrayList<>();
      while (r.next()) out.add(r.getString(1));
      return out;
    } catch (SQLException e) {
      throw new IllegalStateException(e);
    }
  }

  /** Ends every connection to this test's database, as a database restart would. */
  void killConnections() {
    for (String id : adminColumn("SELECT id FROM information_schema.processlist WHERE db = '" + database + "'")) {
      try (Connection c = server.admin(null); Statement s = c.createStatement()) {
        s.execute("KILL " + id);
      } catch (SQLException ignored) {
        // it ended by itself
      }
    }
  }
}
