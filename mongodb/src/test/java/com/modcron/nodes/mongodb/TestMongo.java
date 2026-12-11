// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.mongodb;

import com.mongodb.MongoClientSettings;
import com.mongodb.MongoCredential;
import com.mongodb.ServerAddress;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import java.io.IOException;
import java.nio.file.Path;
import java.net.ServerSocket;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.bson.Document;
import org.junit.jupiter.api.extension.BeforeAllCallback;
import org.junit.jupiter.api.extension.ExtensionContext;

/**
 * A real mongod for the tests, supplied by whoever runs them (see {@link #mongodPath()}; the SSPL means this build
 * never fetches it), started on loopback and stopped when the tests end: never a stand-in. Without one the tests
 * that use it are skipped, saying so, unless MODCRON_TEST_REQUIRE_SERVERS=1 is set: then they fail, naming the
 * variable. By
 * default it is a one-node replica set (so change streams work) without sign-in; {@link #ownServer()}
 * gives a class a server of its own (to stop and start it); {@link #withSignIn()} gives a standalone
 * server that needs a user and password ({@link #USER}, {@link #PASSWORD}). Each class gets a fresh
 * database.
 */
final class TestMongo implements BeforeAllCallback {
  static final String USER = "modcron_test";
  static final String PASSWORD = "pw-Zx81-not-for-words";
  private static final AtomicInteger NUMBER = new AtomicInteger();

  private final boolean own;
  private final boolean signIn;
  private final boolean standalone;
  private final boolean ipv6;
  private final String tls;
  private Server server;
  private String database;

  TestMongo() {
    this(false, false, false);
  }

  private TestMongo(boolean own, boolean signIn, boolean standalone) {
    this(own, signIn, standalone, null);
  }

  private TestMongo(boolean own, boolean signIn, boolean standalone, String tls) {
    this(own, signIn, standalone, tls, false);
  }

  private TestMongo(boolean own, boolean signIn, boolean standalone, String tls, boolean ipv6) {
    this.ipv6 = ipv6;
    this.tls = tls;
    this.own = own;
    this.signIn = signIn;
    this.standalone = standalone;
  }

  static TestMongo ownServer() {
    return new TestMongo(true, false, false);
  }

  /**
   * A standalone server of the class's own with TLS required, its certificate self-signed for the name
   * localhost only ({@link #certificates()}): from this machine's trust it is neither trusted nor, at
   * 127.0.0.1, the right name.
   */
  static TestMongo withTls() {
    return withTls("localhost");
  }

  /** As {@link #withTls()}, with a certificate that names this host (a trusted one, for a name that is not localhost). */
  static TestMongo withTls(String name) {
    return new TestMongo(true, false, true, name);
  }

  Path certificates() {
    return server.certificates;
  }

  /** A standalone server (no replica set: it has no change streams) of the class's own. */
  static TestMongo standalone() {
    return new TestMongo(true, false, true);
  }

  /** A standalone server of the class's own that also listens on the IPv6 loopback ({@code ::1}). */
  static TestMongo standaloneIpv6() {
    return new TestMongo(true, false, true, null, true);
  }

  /** A standalone server of the class's own where a user must sign in. */
  static TestMongo withSignIn() {
    return new TestMongo(true, true, false);
  }

  /** A running server: the process and the way to stop and start it again. */
  static final class Server implements AutoCloseable, ExtensionContext.Store.CloseableResource {
    final int port;
    final boolean signIn;
    final boolean replicated;
    final boolean ipv6;
    Process running;
    final java.nio.file.Path dir;

    final Path certificates;

    Server(boolean signIn, boolean standalone, String tls, boolean ipv6) {
      this.ipv6 = ipv6;
      try {
        this.signIn = signIn;
        this.replicated = !signIn && !standalone;
        this.port = freePort();
        this.dir = java.nio.file.Files.createTempDirectory("mongo-test-");
        this.certificates = tls != null ? Certificates.make(java.nio.file.Files.createTempDirectory(dir.getParent(), "mongo-certs-"), tls) : null;
        begin();
        if (signIn) makeUser();
        else if (replicated) initiate();
      } catch (IOException e) {
        throw new IllegalStateException(e);
      }
    }

    void begin() {
      List<String> cmd = new java.util.ArrayList<>(List.of(mongodPath(), "--dbpath", dir.toString(), "--port", String.valueOf(port), "--bind_ip", ipv6 ? "127.0.0.1,::1" : "127.0.0.1",
          "--setParameter", "enableTestCommands=1", "--nounixsocket", "--logpath", dir.resolve("mongod.log").toString()));
      if (ipv6) cmd.add("--ipv6");
      if (signIn) cmd.add("--auth");
      else if (replicated) cmd.addAll(List.of("--replSet", "rs0"));
      if (certificates != null) cmd.addAll(List.of("--config", tlsConfig().toString()));
      try {
        running = new ProcessBuilder(cmd).redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.DISCARD).start();
      } catch (IOException e) {
        throw new IllegalStateException("Cannot start the mongod at " + mongodPath() + ": " + e.getMessage(), e);
      }
      // up when it takes a connection
      for (int i = 0; i < 300; i++) {
        if (!running.isAlive()) throw new IllegalStateException("mongod ended at once (exit " + running.exitValue() + "); see " + dir.resolve("mongod.log"));
        try (java.net.Socket s = new java.net.Socket()) {
          s.connect(new java.net.InetSocketAddress("127.0.0.1", port), 200);
          return;
        } catch (IOException notYet) {
          try {
            Thread.sleep(100);
          } catch (InterruptedException e) {
            throw new IllegalStateException(e);
          }
        }
      }
      throw new IllegalStateException("mongod did not take connections");
    }

    /** mongod's own configuration file for TLS: required, the certificate its own chain of trust, no client certificates asked for. */
    private Path tlsConfig() {
      try {
        Path pem = certificates.resolve("server.pem");
        return java.nio.file.Files.writeString(
            certificates.resolve("mongod.yaml"),
            "net:\n  tls:\n    mode: requireTLS\n    certificateKeyFile: " + pem + "\n    CAFile: " + pem + "\n    allowConnectionsWithoutCertificates: true\n");
      } catch (IOException e) {
        throw new IllegalStateException(e);
      }
    }

    void stop() {
      Process r = running;
      running = null;
      if (r == null) return;
      r.destroy();
      try {
        if (!r.waitFor(30, TimeUnit.SECONDS)) {
          r.destroyForcibly();
          r.waitFor(10, TimeUnit.SECONDS);
        }
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }

    void startAgain() {
      begin();
      if (replicated) waitForPrimary();
    }

    private void initiate() {
      try (MongoClient c = MongoClients.create("mongodb://127.0.0.1:" + port + "/?directConnection=true")) {
        if (!c.getDatabase("admin").runCommand(new Document("hello", 1)).containsKey("setName")) {
          c.getDatabase("admin")
              .runCommand(new Document("replSetInitiate", new Document("_id", "rs0").append("members", List.of(new Document("_id", 0).append("host", "127.0.0.1:" + port)))));
        }
      }
      waitForPrimary();
    }

    private void waitForPrimary() {
      try (MongoClient c = MongoClients.create("mongodb://127.0.0.1:" + port + "/?directConnection=true")) {
        for (int i = 0; i < 300; i++) {
          try {
            Document hello = c.getDatabase("admin").runCommand(new Document("hello", 1));
            if (hello.getBoolean("isWritablePrimary", false)) return;
          } catch (RuntimeException ignored) {
            // not up yet
          }
          Thread.sleep(100);
        }
        throw new IllegalStateException("The test mongod did not become primary");
      } catch (InterruptedException e) {
        throw new IllegalStateException(e);
      }
    }

    private void makeUser() {
      // the localhost exception lets the first user be made without signing in
      try (MongoClient c = MongoClients.create("mongodb://127.0.0.1:" + port + "/?directConnection=true")) {
        c.getDatabase("admin")
            .runCommand(new Document("createUser", USER).append("pwd", PASSWORD).append("roles", List.of(new Document("role", "root").append("db", "admin"))));
      }
    }

    @Override
    public void close() {
      stop();
      try (var s = java.nio.file.Files.walk(dir)) {
        s.sorted(java.util.Comparator.reverseOrder()).forEach(p -> p.toFile().delete());
      } catch (IOException ignored) {
        // a temporary folder
      }
    }
  }

  static int freePort() throws IOException {
    try (ServerSocket s = new ServerSocket(0)) {
      return s.getLocalPort();
    }
  }

  /** The mongod the tests are given: the system property modcron.test.mongod or the environment variable MODCRON_TEST_MONGOD, a path to the executable; null if none. */
  static String mongodPath() {
    String p = System.getProperty("modcron.test.mongod");
    if (p == null || p.isBlank()) p = System.getenv("MODCRON_TEST_MONGOD");
    return p == null || p.isBlank() ? null : p.strip();
  }

  /**
   * With {@code MODCRON_TEST_REQUIRE_SERVERS=1} a mongod that is not given, or is not an executable
   * file, fails the tests that need it, naming the variable; else null (they are skipped, saying so).
   */
  static String missing(String path, String requireServers) {
    if (!"1".equals(requireServers)) {
      return null;
    }
    if (path == null) {
      return "MODCRON_TEST_MONGOD is not set (MODCRON_TEST_REQUIRE_SERVERS=1)";
    }
    if (!java.nio.file.Files.isExecutable(Path.of(path))) {
      return "MODCRON_TEST_MONGOD names no executable file: " + path + " (MODCRON_TEST_REQUIRE_SERVERS=1)";
    }
    return null;
  }

  @Override
  public void beforeAll(ExtensionContext context) {
    // mongod is licensed under the SSPL: a test tool the person running the tests supplies, never fetched by the build
    String missing = missing(mongodPath(), System.getenv("MODCRON_TEST_REQUIRE_SERVERS"));
    if (missing != null) {
      throw new AssertionError(missing); // a run that must have its servers does not skip quietly
    }
    org.junit.jupiter.api.Assumptions.assumeTrue(
        mongodPath() != null && java.nio.file.Files.isExecutable(Path.of(mongodPath())),
        "Skipped: no mongod to test against. Give the path of a MongoDB 7.0 or later mongod in the environment variable MODCRON_TEST_MONGOD"
            + " (or -Dmodcron.test.mongod=...); the tests start it on loopback and stop it again.");
    ExtensionContext.Store store = (own ? context : context.getRoot()).getStore(ExtensionContext.Namespace.create(TestMongo.class));
    server = store.computeIfAbsent(own ? "own-server-" + signIn + standalone + tls + ipv6 : "server", k -> new Server(signIn, standalone, tls, ipv6), Server.class);
    database = "t_" + context.getRequiredTestClass().getSimpleName().toLowerCase(Locale.ROOT) + "_" + NUMBER.incrementAndGet();
  }

  /** The service for this class's database: no sign-in, or the test user's. */
  MongodbService service() {
    return signIn ? service(PASSWORD) : service("127.0.0.1", null, null);
  }

  MongodbService service(String password) {
    return new MongodbService(null, "127.0.0.1", port(), USER, password, "admin", null, database, false, false, null, null);
  }

  MongodbService service(String host, String user, String password) {
    return new MongodbService(null, host, port(), user, password, "admin", server.replicated ? "rs0" : null, database, false, false, null, null);
  }

  /** The service reaching this (TLS) server by this host name, with TLS on and the certificate checked unless skipped. */
  MongodbService tlsService(String host, boolean skipTlsChecks) {
    return new MongodbService(null, host, port(), null, null, null, null, database, true, skipTlsChecks, null, null);
  }

  int port() {
    return server.port;
  }

  Server server() {
    return server;
  }

  String database() {
    return database;
  }

  /** Switches a failure on in the server (its test commands are on): a command fails or blocks as the data says. */
  void failPoint(String json) {
    try (MongoClient c = client()) {
      c.getDatabase("admin").runCommand(new Document("configureFailPoint", "failCommand").append("mode", Document.parse(json).get("mode")).append("data", Document.parse(json).get("data")));
    }
  }

  void failPointOff() {
    try (MongoClient c = client()) {
      c.getDatabase("admin").runCommand(new Document("configureFailPoint", "failCommand").append("mode", "off"));
    }
  }

  /** A client of the test's own, as the administrator, to look at what the nodes did. */
  MongoClient client() {
    MongoClientSettings.Builder b = MongoClientSettings.builder().applyToClusterSettings(c -> c.hosts(List.of(new ServerAddress("127.0.0.1", port()))).serverSelectionTimeout(20, TimeUnit.SECONDS));
    if (signIn) b.credential(MongoCredential.createCredential(USER, "admin", PASSWORD.toCharArray()));
    else if (server.replicated) b.applyToClusterSettings(c -> c.requiredReplicaSetName("rs0"));
    return MongoClients.create(b.build());
  }

  /** Runs with a collection of this class's database (a client opened and closed around it). */
  <T> T with(String collection, java.util.function.Function<MongoCollection<Document>, T> use) {
    try (MongoClient c = client()) {
      return use.apply(c.getDatabase(database).getCollection(collection));
    }
  }

  void insert(String collection, String... json) {
    with(collection, c -> {
      for (String j : json) c.insertOne(Document.parse(j));
      return null;
    });
  }

  long count(String collection) {
    return with(collection, c -> c.countDocuments());
  }

  List<Document> all(String collection) {
    return with(collection, c -> c.find().into(new java.util.ArrayList<>()));
  }
}
