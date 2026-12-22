// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.postgresql;

import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.extension.BeforeAllCallback;
import org.junit.jupiter.api.extension.ExtensionContext;

/**
 * A real PostgreSQL for the tests, started on this machine from the binaries the embedded-postgres
 * library brings (its Maven dependency), on loopback, and stopped when the tests end: never a
 * stand-in. Each test class gets a fresh database of its own and signs in as a user with a password
 * ({@link #USER}, {@link #PASSWORD}, SCRAM): only the administrator signs in without one.
 *
 * <pre>{@code @RegisterExtension static final TestPostgres PG = new TestPostgres();}</pre>
 *
 * One server is shared by every class that does not ask for its own; {@link #ownServer()} gives a
 * class a server of its own (to stop and start it).
 */
final class TestPostgres implements BeforeAllCallback {
  static final String USER = "modcron_test";
  static final String PASSWORD = "pw-Zx81-not-for-words";
  static final String ADMIN = "postgres";

  private static final AtomicInteger NUMBER = new AtomicInteger();

  private final boolean own;
  private final boolean tls;
  private Server server;
  private String database;

  TestPostgres() {
    this(false);
  }

  private TestPostgres(boolean own) {
    this(own, false);
  }

  private TestPostgres(boolean own, boolean tls) {
    this.own = own;
    this.tls = tls;
  }

  /**
   * A server of the class's own with TLS on, its certificate self-signed for the name localhost
   * only ({@link #certificates()}): from this machine's trust it is neither trusted nor, at
   * 127.0.0.1, the right name.
   */
  static TestPostgres withTls() {
    return new TestPostgres(true, true);
  }

  /** The folder with the TLS server's certificate as a trust store, {@code trust.p12} (password changeit). */
  Path certificates() {
    return server.certificates;
  }

  /** A server of the class's own, which the class may stop and start. */
  static TestPostgres ownServer() {
    return new TestPostgres(true);
  }

  @Override
  public void beforeAll(ExtensionContext context) throws Exception {
    ExtensionContext.Store store =
        (own ? context : context.getRoot()).getStore(ExtensionContext.Namespace.create(TestPostgres.class));
    // a class store also sees the shared server under its key: an own server has a key of its own
    server = store.computeIfAbsent(own ? "own-server" : "server", k -> Server.start(tls), Server.class);
    database = "t_" + context.getRequiredTestClass().getSimpleName().toLowerCase(Locale.ROOT) + "_" + NUMBER.incrementAndGet();
    admin("postgres", "CREATE DATABASE " + database + " OWNER " + USER);
  }

  /** The service for this class's database, signing in as the test user. */
  PostgresqlService service() {
    return service(PASSWORD);
  }

  PostgresqlService service(String password) {
    return new PostgresqlService("127.0.0.1", port(), database, USER, password, "disable", false, null, null);
  }

  /** The service with these TLS settings, reaching the server by this host name. */
  PostgresqlService service(String host, String tls, boolean skipTlsChecks) {
    return new PostgresqlService(host, port(), database, USER, PASSWORD, tls, skipTlsChecks, null, null);
  }

  int port() {
    return server.pg.getPort();
  }

  String database() {
    return database;
  }

  /** Runs SQL on this class's database as the test user. */
  void sql(String sql) {
    try (Connection c = connect(database, USER, PASSWORD); Statement s = c.createStatement()) {
      s.execute(sql);
    } catch (SQLException e) {
      throw new IllegalStateException(e);
    }
  }

  /** The first column of every row of a query on this class's database. */
  List<String> column(String sql) {
    try (Connection c = connect(database, USER, PASSWORD);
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

  /** Runs SQL as the administrator on a database of this server. */
  void admin(String db, String sql) {
    try (Connection c = connect(db, ADMIN, ""); Statement s = c.createStatement()) {
      s.execute(sql);
    } catch (SQLException e) {
      throw new IllegalStateException(e);
    }
  }

  /** The first column of a query run as the administrator. */
  List<String> adminColumn(String sql) {
    try (Connection c = connect("postgres", ADMIN, "");
        Statement s = c.createStatement();
        ResultSet r = s.executeQuery(sql)) {
      List<String> out = new ArrayList<>();
      while (r.next()) out.add(r.getString(1));
      return out;
    } catch (SQLException e) {
      throw new IllegalStateException(e);
    }
  }

  /** Connections Modcron has open to this class's database now. */
  int modcronConnections() {
    return Integer.parseInt(
        adminColumn(
                "SELECT count(*) FROM pg_stat_activity WHERE application_name = 'Modcron' AND datname = '"
                    + database
                    + "'")
            .getFirst());
  }

  /** Ends every Modcron connection to this class's database, as a database restart would. */
  void terminateModcronConnections() {
    adminColumn(
        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = 'Modcron' AND datname = '"
            + database
            + "'");
  }

  /** Stops the server (own servers only). */
  void stop() {
    if (!own) throw new IllegalStateException("Only a class's own server is stopped");
    server.stop();
  }

  /** Starts it again, on the same port with the same data. */
  void startAgain() {
    server.startAgain();
  }

  /**
   * In these tests the plugin's driver is the plain one on the class path, which the plugin takes
   * out of DriverManager as it loads; the library that starts the server, and the tests' own
   * connections, find it there.
   */
  static void driverRegistered() throws SQLException {
    if (!org.postgresql.Driver.isRegistered()) org.postgresql.Driver.register();
  }

  private Connection connect(String db, String user, String password) throws SQLException {
    driverRegistered();
    Properties p = new Properties();
    p.setProperty("user", user);
    p.setProperty("password", password);
    // the tests' own connections: the plain driver on the test class path, not the plugin's
    return DriverManager.getConnection("jdbc:postgresql://127.0.0.1:" + port() + "/" + db, p);
  }

  /** One PostgreSQL server, stopped when the tests (or the class) that started it end. */
  static final class Server implements AutoCloseable {
    EmbeddedPostgres pg;
    final Path data;
    final Path certificates;
    final boolean tls;
    int port;

    private Server(EmbeddedPostgres pg, Path data, Path certificates, boolean tls) {
      this.pg = pg;
      this.data = data;
      this.certificates = certificates;
      this.tls = tls;
      this.port = pg.getPort();
    }

    static Server start(boolean tls) {
      try {
        driverRegistered();
        Path data = Files.createTempDirectory("modcron-pg-");
        Path certificates = tls ? Certificates.make(Files.createTempDirectory("modcron-pg-tls-")) : null;
        EmbeddedPostgres pg = started(builder(data, 0, certificates), data);
        Server s = new Server(pg, data, certificates, tls);
        try (Connection c = DriverManager.getConnection("jdbc:postgresql://127.0.0.1:" + pg.getPort() + "/postgres", ADMIN, "");
            Statement st = c.createStatement()) {
          st.execute("CREATE ROLE " + USER + " LOGIN PASSWORD '" + PASSWORD + "'");
        }
        return s;
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      } catch (SQLException e) {
        throw new IllegalStateException(e);
      }
    }

    static EmbeddedPostgres.Builder builder(Path data, int port, Path certificates) {
      EmbeddedPostgres.Builder b =
          EmbeddedPostgres.builder()
              .setDataDirectory(data)
              .setCleanDataDirectory(false) // kept over a stop and a start; deleted at close
              .setPGStartupWait(java.time.Duration.ofSeconds(60))
              // the server's own log, for a test that fails: target/postgres-logs/
              .setOutputRedirector(ProcessBuilder.Redirect.appendTo(log(data)))
              .setErrorRedirector(ProcessBuilder.Redirect.appendTo(log(data)))
              .setServerConfig("listen_addresses", "127.0.0.1")
              .setServerConfig("password_encryption", "scram-sha-256")
              .setServerConfig("max_connections", "60")
              .setDataDirectoryCustomizer(
                  dir -> {
                    try {
                      // the administrator signs in without a password; everyone else with one
                      if (certificates != null) {
                        Files.copy(certificates.resolve("server.crt"), dir.toPath().resolve("server.crt"), java.nio.file.StandardCopyOption.REPLACE_EXISTING);
                        Path key = dir.toPath().resolve("server.key");
                        Files.copy(certificates.resolve("server.key"), key, java.nio.file.StandardCopyOption.REPLACE_EXISTING);
                        Files.setPosixFilePermissions(key, java.nio.file.attribute.PosixFilePermissions.fromString("rw-------"));
                      }
                      Files.writeString(
                          dir.toPath().resolve("pg_hba.conf"),
                          "local all all trust\n"
                              + "host all postgres 127.0.0.1/32 trust\n"
                              + "host all all 127.0.0.1/32 scram-sha-256\n");
                    } catch (IOException e) {
                      throw new UncheckedIOException(e);
                    }
                  });
      if (certificates != null)
        b.setServerConfig("ssl", "on").setServerConfig("ssl_cert_file", "server.crt").setServerConfig("ssl_key_file", "server.key");
      if (port > 0) b.setPort(port);
      return b;
    }

    /**
     * Starts the server. When the start fails (initdb or the server itself), the failure carries the
     * server's own output, which initdb writes to the same file: its exit code and its error lines,
     * so a start that fails under load is read, not guessed at.
     */
    static EmbeddedPostgres started(EmbeddedPostgres.Builder b, Path data) throws IOException {
      try {
        return b.start();
      } catch (IOException | RuntimeException e) {
        String said;
        try {
          java.util.List<String> lines = Files.readAllLines(log(data).toPath());
          said = String.join("\n", lines.subList(Math.max(0, lines.size() - 40), lines.size()));
        } catch (IOException | RuntimeException unreadable) {
          said = "(its output could not be read: " + unreadable + ")";
        }
        throw new IllegalStateException(
            "The embedded PostgreSQL did not start: "
                + e
                + "\nIts output (last 40 lines of "
                + log(data)
                + "):\n"
                + (said.isBlank() ? "(nothing)" : said),
            e);
      }
    }

    private static java.io.File log(Path data) {
      try {
        Path folder = Path.of("target", "postgres-logs");
        Files.createDirectories(folder);
        return folder.resolve(data.getFileName() + ".log").toFile();
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
    }

    void stop() {
      try {
        pg.close();
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
    }

    void startAgain() {
      try {
        driverRegistered();
        pg = started(builder(data, port, certificates), data);
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      } catch (SQLException e) {
        throw new IllegalStateException(e);
      }
    }

    @Override
    public void close() throws IOException {
      stop();
      delete(data);
      if (certificates != null) delete(certificates);
    }

    private static void delete(Path folder) throws IOException {
      try (var files = Files.walk(folder)) {
        for (Path p : files.sorted(java.util.Comparator.reverseOrder()).toList()) Files.deleteIfExists(p);
      }
    }
  }
}
