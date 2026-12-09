// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.mysql;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.net.ServerSocket;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.PosixFilePermission;
import java.security.MessageDigest;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Real servers for the tests, started on this machine on loopback and stopped when the tests end:
 * never a stand-in.
 *
 * <ul>
 *   <li><b>MariaDB</b> and <b>MySQL</b> only from folders the tester supplies ({@code
 *       MODCRON_MARIADB_HOME} and {@code MODCRON_MYSQL_HOME}, or the system properties {@code
 *       modcron.mariadb.home} and {@code modcron.mysql.home}): an unpacked server (a generic Linux
 *       build) holding {@code bin/mariadbd} and {@code scripts/mariadb-install-db}, or {@code
 *       bin/mysqld}. A database server is a test tool of the tester's own: this build and these
 *       tests never download, fetch or cache one (and no Maven dependency brings one). Without a
 *       folder, the runs against that server are skipped, and say so. Both need the system library
 *       libaio (Debian: libaio1t64); a copy in {@code <cache>/lib} ({@code MODCRON_TEST_CACHE}) is
 *       used when the system has none.
 * </ul>
 *
 * A server that is available but cannot be started fails the tests that need it, in words.
 */
final class Servers {
  private Servers() {}

  /** The words a skipped run says, for this flavour. */
  static String skipped(Flavour f) {
    String name = f == Flavour.MYSQL ? "MySQL" : "MariaDB";
    String env = f == Flavour.MYSQL ? "MODCRON_MYSQL_HOME" : "MODCRON_MARIADB_HOME";
    String prop = f == Flavour.MYSQL ? "modcron.mysql.home" : "modcron.mariadb.home";
    String file = f == Flavour.MYSQL ? "bin/mysqld" : "bin/mariadbd and scripts/mariadb-install-db";
    return "No " + name + " server was supplied, so this " + name + " run is skipped: set " + env + " (or -D" + prop
        + ") to an unpacked " + name + " server holding " + file + ".";
  }

  /** The server folder the tester supplied for this flavour, or null. */
  static Path supplied(Flavour f) {
    String h =
        f == Flavour.MYSQL
            ? System.getProperty("modcron.mysql.home", System.getenv("MODCRON_MYSQL_HOME"))
            : System.getProperty("modcron.mariadb.home", System.getenv("MODCRON_MARIADB_HOME"));
    if (h == null || h.isBlank()) return null;
    Path p = Path.of(h.strip());
    boolean there =
        f == Flavour.MYSQL
            ? Files.isExecutable(p.resolve("bin/mysqld"))
            : Files.isExecutable(p.resolve("bin/mariadbd")) && Files.isExecutable(p.resolve("scripts/mariadb-install-db"));
    return there ? p : null;
  }

  /** Whether this flavour's server was supplied. */
  static boolean available(Flavour f) {
    return supplied(f) != null;
  }

  /**
   * Skips the running test, saying why, when this flavour's server is not there; with the
   * environment variable {@code MODCRON_TEST_REQUIRE_SERVERS=1} it fails instead, naming the
   * variable (a nightly that must not pass without them).
   */
  static void assumeAvailable(Flavour f) {
    if (available(f)) return;
    if ("1".equals(System.getenv("MODCRON_TEST_REQUIRE_SERVERS")))
      throw new IllegalStateException(
          (f == Flavour.MYSQL ? "MODCRON_MYSQL_HOME" : "MODCRON_MARIADB_HOME")
              + " is not set, or has no server in it (MODCRON_TEST_REQUIRE_SERVERS=1): " + skipped(f));
    org.junit.jupiter.api.Assumptions.assumeTrue(false, skipped(f));
  }

  private static final Map<Flavour, Server> SHARED = new ConcurrentHashMap<>();

  /** The server every test of a flavour shares, started on first use. */
  static Server shared(Flavour f) {
    return SHARED.computeIfAbsent(f, Servers::start);
  }

  static Server start(Flavour f) {
    return start(f, (flavour, dir) -> List.of());
  }

  /** A server of its own, with extra options made from its folder (such as TLS files). */
  static Server start(Flavour f, java.util.function.BiFunction<Flavour, Path, List<String>> options) {
    Server s = new Server(f);
    s.options.addAll(options.apply(f, s.dir()));
    s.start();
    Runtime.getRuntime().addShutdownHook(new Thread(s::stopQuietly));
    return s;
  }

  /** One running server, which can be stopped and started again on its port with its data. */
  static final class Server {
    final Flavour flavour;
    final int port;
    private final Path dir;
    private Process mysql;
    private Path mysqlBase;

    Server(Flavour flavour) {
      this.flavour = flavour;
      try {
        this.dir = Files.createTempDirectory("modcron-" + flavour.name().toLowerCase() + "-");
        this.port = freePort();
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
    }

    private static int freePort() throws IOException {
      try (ServerSocket s = new ServerSocket(0)) {
        return s.getLocalPort();
      }
    }

    /** Extra server options, such as TLS files; set before {@link #start}. */
    final List<String> options = new ArrayList<>();

    void start() {
      try {
        if (flavour == Flavour.MARIADB) startMaria();
        else startMysql();
        waitUntilUp();
      } catch (Exception e) {
        throw new IllegalStateException("The " + flavour + " server for the tests could not be started: " + e, e);
      }
    }

    private void startMaria() throws Exception {
      if (mysqlBase == null) mysqlBase = suppliedOrSay(Flavour.MARIADB);
      Path data = dir.resolve("data");
      Map<String, String> env = Map.of("LD_LIBRARY_PATH", libraryPath());
      if (!Files.exists(data.resolve("mysql"))) {
        run(env, mysqlBase.resolve("scripts/mariadb-install-db").toString(), "--no-defaults", "--basedir=" + mysqlBase,
            "--datadir=" + data, "--auth-root-authentication-method=normal", "--skip-test-db");
      }
      List<String> cmd = new ArrayList<>(List.of(
          mysqlBase.resolve("bin/mariadbd").toString(), "--no-defaults", "--datadir=" + data, "--basedir=" + mysqlBase,
          "--port=" + port, "--bind-address=127.0.0.1", "--socket=" + dir.resolve("m.sock"),
          "--skip-log-bin", "--max-connections=200", "--pid-file=" + dir.resolve("m.pid"),
          "--log-error=" + dir.resolve("error.log"), "--innodb-buffer-pool-size=64M", "--performance-schema=OFF"));
      cmd.addAll(options);
      ProcessBuilder pb = new ProcessBuilder(cmd);
      pb.environment().putAll(env);
      pb.redirectErrorStream(true);
      pb.redirectOutput(dir.resolve("out.log").toFile());
      mysql = pb.start();
    }

    private void startMysql() throws Exception {
      if (mysqlBase == null) mysqlBase = suppliedOrSay(Flavour.MYSQL);
      Path data = dir.resolve("data");
      Map<String, String> env = Map.of("LD_LIBRARY_PATH", libraryPath());
      if (!Files.exists(data.resolve("mysql.ibd"))) {
        run(env, mysqlBase.resolve("bin/mysqld").toString(), "--no-defaults", "--initialize-insecure",
            "--datadir=" + data, "--basedir=" + mysqlBase);
      }
      List<String> cmd = new ArrayList<>(List.of(
          mysqlBase.resolve("bin/mysqld").toString(), "--no-defaults", "--datadir=" + data, "--basedir=" + mysqlBase,
          "--port=" + port, "--bind-address=127.0.0.1", "--socket=" + dir.resolve("m.sock"), "--mysqlx=OFF",
          "--skip-log-bin", "--max-connections=200", "--pid-file=" + dir.resolve("m.pid"),
          "--log-error=" + dir.resolve("error.log"), "--innodb-buffer-pool-size=64M", "--performance-schema=OFF"));
      cmd.addAll(options);
      ProcessBuilder pb = new ProcessBuilder(cmd);
      pb.environment().putAll(env);
      pb.redirectErrorStream(true);
      pb.redirectOutput(dir.resolve("out.log").toFile());
      mysql = pb.start();
    }

    private static String libraryPath() {
      Path lib = cache().resolve("lib");
      return Files.isDirectory(lib) ? lib.toString() : "";
    }

    private void waitUntilUp() throws Exception {
      long end = System.nanoTime() + Duration.ofSeconds(120).toNanos();
      IllegalStateException last = null;
      while (System.nanoTime() < end) {
        if (mysql != null && !mysql.isAlive()) throw new IllegalStateException("the server ended: " + log());
        try {
          cli(null, "SELECT 1");
          return;
        } catch (IllegalStateException e) {
          last = e;
          Thread.sleep(200);
        }
      }
      throw new IllegalStateException("it did not come up in 120 s: " + last + " " + log());
    }

    private String log() {
      try {
        Path l = dir.resolve("error.log");
        return Files.exists(l) ? Files.readString(l) : "";
      } catch (IOException e) {
        return "";
      }
    }

    /** A connection as the administrator (root, no password, loopback only). */
    Connection admin(String database) throws SQLException {
      return connect(database, "root", "", false);
    }

    Connection connect(String database, String user, String password, boolean tls) throws SQLException {
      String url = "jdbc:mariadb://127.0.0.1:" + port + "/" + (database == null ? "" : database)
          + "?sslMode=" + (tls ? "trust" : "disable") + "&allowPublicKeyRetrieval=true&connectTimeout=3000";
      // the driver directly: the plugin takes its own copy out of DriverManager
      java.util.Properties p = new java.util.Properties();
      p.setProperty("user", user);
      p.setProperty("password", password);
      return new org.mariadb.jdbc.Driver().connect(url, p);
    }

    void admin(String database, String sql) {
      try (Connection c = admin(database); Statement s = c.createStatement()) {
        s.execute(sql);
      } catch (SQLException e) {
        throw new IllegalStateException(e);
      }
    }

    /**
     * Fills the server's time zone tables for these zones from Java's own rules (1970 to 2037), as
     * mysql_tzinfo_to_sql would from the system's: a server starts with them empty.
     */
    void loadTimeZones(String... ids) {
      try (Connection c = admin("mysql"); Statement s = c.createStatement()) {
        int next = 1000;
        for (String id : ids) {
          int zone = next++;
          java.time.zone.ZoneRules rules = java.time.ZoneId.of(id).getRules();
          s.execute("INSERT INTO time_zone (Time_zone_id, Use_leap_seconds) VALUES (" + zone + ", 'N')");
          s.execute("INSERT INTO time_zone_name (Name, Time_zone_id) VALUES ('" + id + "', " + zone + ")");
          Map<String, Integer> types = new java.util.LinkedHashMap<>();
          java.time.Instant at = java.time.Instant.parse("1970-01-01T00:00:00Z");
          java.time.Instant end = java.time.Instant.parse("2037-12-31T00:00:00Z");
          // the type before the first transition, then each transition's
          int first = type(s, zone, types, rules.getOffset(at), rules.isDaylightSavings(at));
          for (var t : rules.getTransitions()) {
            if (t.getInstant().isBefore(at) || t.getInstant().isAfter(end)) continue;
            int ty = type(s, zone, types, t.getOffsetAfter(), rules.isDaylightSavings(t.getInstant()));
            s.execute("INSERT INTO time_zone_transition VALUES (" + zone + ", " + t.getInstant().getEpochSecond() + ", " + ty + ")");
          }
          var rule = rules.getTransitionRules();
          for (int year = 2008; year <= 2037 && !rule.isEmpty(); year++) {
            for (var r : rule) {
              var t = r.createTransition(year);
              if (t.getInstant().isBefore(java.time.Instant.parse("2008-01-01T00:00:00Z"))) continue;
              if (rules.getTransitions().stream().anyMatch(x -> x.getInstant().equals(t.getInstant()))) continue;
              int ty = type(s, zone, types, t.getOffsetAfter(), rules.isDaylightSavings(t.getInstant()));
              s.execute("INSERT INTO time_zone_transition VALUES (" + zone + ", " + t.getInstant().getEpochSecond() + ", " + ty + ")");
            }
          }
          if (first < 0) throw new IllegalStateException();
        }
        s.execute("FLUSH TABLES");
      } catch (SQLException e) {
        throw new IllegalStateException(e);
      }
    }

    private static int type(Statement s, int zone, Map<String, Integer> types, java.time.ZoneOffset offset, boolean dst) throws SQLException {
      String key = offset.getTotalSeconds() + "/" + dst;
      Integer id = types.get(key);
      if (id == null) {
        id = types.size();
        types.put(key, id);
        s.execute("INSERT INTO time_zone_transition_type VALUES (" + zone + ", " + id + ", " + offset.getTotalSeconds() + ", " + (dst ? 1 : 0) + ", 'T" + id + "')");
      }
      return id;
    }

    /**
     * Runs SQL as the administrator through the driver loaded from its own jar (the {@code
     * driver.jar} setting) in a class loader of its own, and returns the first column of each row,
     * one line each. For tests that keep the JDBC driver off their class path.
     */
    String cli(String database, String sql) {
      try {
        java.net.URLClassLoader loader =
            DRIVER_LOADER.computeIfAbsent("driver", k -> {
              try {
                return new java.net.URLClassLoader(new java.net.URL[] {Path.of(System.getProperty("driver.jar")).toUri().toURL()}, ClassLoader.getPlatformClassLoader());
              } catch (java.net.MalformedURLException e) {
                throw new IllegalStateException(e);
              }
            });
        java.sql.Driver driver = (java.sql.Driver) loader.loadClass("org.mariadb.jdbc.Driver").getDeclaredConstructor().newInstance();
        java.util.Properties p = new java.util.Properties();
        p.setProperty("user", "root");
        p.setProperty("password", "");
        String url = "jdbc:mariadb://127.0.0.1:" + port + "/" + (database == null ? "" : database) + "?sslMode=disable&allowPublicKeyRetrieval=true&connectTimeout=3000";
        try (Connection c = driver.connect(url, p); Statement st = c.createStatement()) {
          if (!st.execute(sql)) return "";
          List<String> out = new ArrayList<>();
          try (java.sql.ResultSet r = st.getResultSet()) {
            while (r.next()) out.add(r.getString(1));
          }
          return String.join("\n", out);
        }
      } catch (Exception e) {
        throw new IllegalStateException(e);
      }
    }

    private static final Map<String, java.net.URLClassLoader> DRIVER_LOADER = new ConcurrentHashMap<>();

    private boolean fixtures;

    /**
     * Tables every test may read, in a database of their own ({@code fixtures}, made once for this
     * server): ten digits, a million numbers and a few 3 MB blobs.
     */
    synchronized void ensureFixtures() {
      if (fixtures) return;
      cli(null, "CREATE DATABASE IF NOT EXISTS fixtures");
      cli("fixtures", "CREATE TABLE digits (d int)");
      cli("fixtures", "INSERT INTO digits VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)");
      cli("fixtures", "CREATE TABLE million AS SELECT a.d + 10 * b.d + 100 * c.d + 1000 * d.d + 10000 * e.d + 100000 * f.d AS n FROM digits a, digits b, digits c, digits d, digits e, digits f");
      cli("fixtures", "ALTER TABLE million ADD PRIMARY KEY (n)");
      cli("fixtures", "CREATE TABLE blobs (id int, b longblob)");
      cli("fixtures", "INSERT INTO blobs SELECT n, REPEAT('b', 3000000) FROM million WHERE n < 4");
      fixtures = true;
    }

    /** Stops the server, as a restart would (its data stays). */
    void stop() {
      try {
        if (mysql != null) {
          mysql.destroy();
          mysql.waitFor(60, java.util.concurrent.TimeUnit.SECONDS);
          mysql = null;
        }
      } catch (Exception e) {
        throw new IllegalStateException(e);
      }
    }

    /** Starts it again, on the same port with the same data. */
    void startAgain() {
      start();
    }

    void stopQuietly() {
      try {
        stop();
      } catch (RuntimeException ignored) {
        // the machine is ending the tests
      }
    }

    /** The folder with the server's own files (TLS certificates are put here by tests). */
    Path dir() {
      return dir;
    }
  }

  // ------------------------------------------------------------------ the MySQL binaries

  static Path cache() {
    String c = System.getenv("MODCRON_TEST_CACHE");
    return c != null && !c.isBlank() ? Path.of(c) : Path.of(System.getProperty("user.home"), ".cache", "modcron-test");
  }

  private static Path suppliedOrSay(Flavour f) {
    Path base = supplied(f);
    if (base == null) throw new IllegalStateException(skipped(f));
    return base;
  }

  private static String sha256(Path p) throws Exception {
    MessageDigest d = MessageDigest.getInstance("SHA-256");
    try (InputStream in = Files.newInputStream(p)) {
      byte[] b = new byte[1 << 16];
      for (int n; (n = in.read(b)) > 0; ) d.update(b, 0, n);
    }
    return HexFormat.of().formatHex(d.digest());
  }

  private static void deleteTree(Path p) throws IOException {
    if (!Files.exists(p)) return;
    try (var s = Files.walk(p)) {
      s.sorted(java.util.Comparator.reverseOrder()).forEach(f -> f.toFile().delete());
    }
  }

  private static void run(Map<String, String> env, String... cmd) throws Exception {
    ProcessBuilder pb = new ProcessBuilder(cmd);
    pb.environment().putAll(env);
    pb.redirectErrorStream(true);
    Process p = pb.start();
    String out = new String(p.getInputStream().readAllBytes());
    if (p.waitFor() != 0) throw new IllegalStateException(cmd[0] + " failed: " + out);
  }
}
