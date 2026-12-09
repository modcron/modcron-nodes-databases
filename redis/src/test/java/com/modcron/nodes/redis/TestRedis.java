// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.redis;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.extension.BeforeAllCallback;
import org.junit.jupiter.api.extension.ExtensionContext;
import redis.clients.jedis.Jedis;

/**
 * A real Redis for the tests: the server binary that the embedded-redis library carries (its Maven
 * dependency, Redis 6.2.6 for Linux x86-64), started on this machine on loopback and stopped when
 * the tests end: never a stand-in. A test class gets a database number of its own on a server
 * shared by all classes, or, with {@link #ownServer()}, a server of its own to stop and start.
 * The tests' own look at the server (what is stored, who is connected) is through a different
 * client, Jedis, never through the plugin's.
 *
 * <pre>{@code @RegisterExtension static final TestRedis REDIS = new TestRedis();}</pre>
 */
final class TestRedis implements BeforeAllCallback {
  static final String PASSWORD = "pw-Zx81-not-for-words";

  private static final AtomicInteger NUMBER = new AtomicInteger();

  private final boolean own;
  private final boolean tls;
  private final String requirePass;
  private Server server;
  private int database;

  TestRedis() {
    this(false, null, false);
  }

  private TestRedis(boolean own, String requirePass, boolean tls) {
    this.own = own;
    this.requirePass = requirePass;
    this.tls = tls;
  }

  /** A server of the class's own, which the class may stop and start. */
  static TestRedis ownServer() {
    return new TestRedis(true, null, false);
  }

  /** A server of the class's own that asks for the default user's password. */
  static TestRedis withPassword(String password) {
    return new TestRedis(true, password, false);
  }

  /**
   * A server of the class's own that also takes TLS ({@link #tlsPort()}), with a self-signed
   * certificate for the name localhost only ({@link #certificates()}): from this machine's trust it is
   * neither trusted nor, at 127.0.0.1, the right name.
   */
  static TestRedis withTls() {
    return new TestRedis(true, null, true);
  }

  int tlsPort() {
    return server.tlsPort;
  }

  /** The folder with the TLS server's certificate as a trust store, {@code trust.p12} (password changeit). */
  Path certificates() {
    return server.certificates;
  }

  @Override
  public void beforeAll(ExtensionContext context) {
    ExtensionContext.Store store =
        (own ? context : context.getRoot()).getStore(ExtensionContext.Namespace.create(TestRedis.class));
    server = store.computeIfAbsent(own ? "own-server" : "server", k -> Server.start(requirePass, tls), Server.class);
    // 1 to 15: a database number of the class's own (a stock server has 16)
    database = own ? 0 : 1 + NUMBER.getAndIncrement() % 15;
    try (Jedis j = jedis()) {
      j.flushDB();
    }
  }

  int port() {
    return server.port;
  }

  int database() {
    return database;
  }

  /** The service for this class's database. */
  RedisService service() {
    return new RedisService("127.0.0.1", port(), "", requirePass == null ? "" : requirePass, database, "disable", false, null, null);
  }

  RedisService service(String user, String password) {
    return new RedisService("127.0.0.1", port(), user, password, database, "disable", false, null, null);
  }

  RedisService service(int mostConnections) {
    return new RedisService("127.0.0.1", port(), "", requirePass == null ? "" : requirePass, database, "disable", false, mostConnections, null);
  }

  /** A client of the tests' own (not the plugin's), on this class's database. */
  Jedis jedis() {
    Jedis j = new Jedis("127.0.0.1", port(), 10_000);
    if (requirePass != null) j.auth(requirePass);
    j.select(database);
    return j;
  }

  /** Connections Modcron has open to the server now (named by CLIENT SETNAME). */
  int modcronConnections() {
    try (Jedis j = jedis()) {
      return (int) j.clientList().lines().filter(l -> l.contains("name=" + Wire.NAME + " ")).count();
    }
  }

  /** Stops the server (own servers only). */
  void stop() {
    if (!own) throw new IllegalStateException("Only a class's own server is stopped");
    server.stop();
  }

  /** Starts it again, on the same port. */
  void startAgain() {
    server.startAgain();
  }

  /** One Redis server process, stopped when the tests (or the class) that started it end. */
  static final class Server implements AutoCloseable {
    final Path folder;
    final int port;
    final int tlsPort;
    final Path certificates;
    final String requirePass;
    Process process;

    private Server(Path folder, int port, int tlsPort, Path certificates, String requirePass) {
      this.folder = folder;
      this.port = port;
      this.tlsPort = tlsPort;
      this.certificates = certificates;
      this.requirePass = requirePass;
    }

    private static int freePort() throws IOException {
      try (ServerSocket s = new ServerSocket(0, 1, java.net.InetAddress.getLoopbackAddress())) {
        return s.getLocalPort();
      }
    }

    static Server start(String requirePass, boolean tls) {
      try {
        Path folder = Files.createTempDirectory("modcron-redis-");
        Path certificates = tls ? Certificates.make(Files.createTempDirectory("modcron-redis-tls-")) : null;
        Server server = new Server(folder, freePort(), tls ? freePort() : 0, certificates, requirePass);
        server.startAgain();
        Runtime.getRuntime().addShutdownHook(new Thread(server::quietly));
        return server;
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
    }

    /** The binary the library carries for this machine, copied out to run (it is a resource of the jar). */
    private Path binary() throws IOException {
      String os = System.getProperty("os.name").toLowerCase(Locale.ROOT);
      String arch = System.getProperty("os.arch").toLowerCase(Locale.ROOT);
      if (!os.contains("linux") || !(arch.equals("amd64") || arch.equals("x86_64")))
        throw new IllegalStateException("No Redis server binary for " + os + " " + arch + " in the embedded-redis library: the tests need Linux x86-64");
      Path exe = folder.resolve("redis-server");
      if (!Files.exists(exe)) {
        try (InputStream in = redis.embedded.RedisServer.class.getClassLoader().getResourceAsStream("redis-server-6.2.6-v5-linux-amd64")) {
          if (in == null) throw new IllegalStateException("The embedded-redis library has no redis-server-6.2.6-v5-linux-amd64");
          Files.copy(in, exe, StandardCopyOption.REPLACE_EXISTING);
        }
        exe.toFile().setExecutable(true);
      }
      return exe;
    }

    void startAgain() {
      try {
        List<String> cmd = new ArrayList<>(List.of(binary().toString(), "--port", Integer.toString(port), "--bind", "127.0.0.1",
            "--save", "", "--appendonly", "no", "--dir", folder.toString(), "--protected-mode", "no"));
        if (requirePass != null) cmd.addAll(List.of("--requirepass", requirePass));
        if (certificates != null)
          cmd.addAll(List.of("--tls-port", Integer.toString(tlsPort), "--tls-cert-file", certificates.resolve("server.crt").toString(),
              "--tls-key-file", certificates.resolve("server.key").toString(), "--tls-ca-cert-file", certificates.resolve("server.crt").toString(),
              "--tls-auth-clients", "no"));
        Path logs = Path.of("target", "redis-logs");
        Files.createDirectories(logs);
        File log = logs.resolve(folder.getFileName() + ".log").toFile();
        process = new ProcessBuilder(cmd).redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.appendTo(log)).start();
        for (int i = 0; i < 200; i++) {
          if (!process.isAlive()) throw new IllegalStateException("Redis did not start; see " + log);
          try (Jedis j = new Jedis("127.0.0.1", port, 500)) {
            if (requirePass != null) j.auth(requirePass);
            if ("PONG".equals(j.ping())) return;
          } catch (RuntimeException notYet) {
            Thread.sleep(50);
          }
        }
        throw new IllegalStateException("Redis did not answer within 10 s; see " + log);
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException(e);
      }
    }

    void stop() {
      Process p = process;
      if (p == null) return;
      p.destroy();
      try {
        if (!p.waitFor(10, TimeUnit.SECONDS)) {
          p.destroyForcibly();
          p.waitFor(10, TimeUnit.SECONDS);
        }
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }

    private void quietly() {
      try {
        close();
      } catch (IOException ignored) {
        // at exit
      }
    }

    @Override
    public void close() throws IOException {
      stop();
      delete(folder);
      if (certificates != null) delete(certificates);
    }

    private static void delete(Path folder) throws IOException {
      try (var files = Files.walk(folder)) {
        for (Path p : files.sorted(java.util.Comparator.reverseOrder()).toList()) Files.deleteIfExists(p);
      }
    }
  }
}
