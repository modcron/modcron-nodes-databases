// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.redis;

import java.io.BufferedOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.SSLSocketFactory;

/**
 * One connection to Redis, one command at a time. A command has a deadline for the whole of it,
 * writing and reading: a watchdog closes the socket when it passes, so a server that stops reading,
 * stops answering or trickles bytes never holds a worker for longer than the time limit. A
 * connection that failed, was cut by the deadline or read a reply past its budget is {@link
 * #broken()} and is never used again.
 *
 * <p>Nothing is ever sent again: a command whose bytes began to go out has an unknown fate if the
 * connection fails, and is reported as such.
 */
final class Wire implements AutoCloseable {
  /** What the server calls this client (CLIENT SETNAME), so an operator can tell it from others. */
  static final String NAME = "Modcron";

  /** The connect and sign-in time limit, in seconds (tests make it shorter). */
  static volatile int connectSeconds = 10;

  /** A failure of the connection after a command began to go out: it may have been received. */
  static final class Lost extends IOException {
    private static final long serialVersionUID = 1L;
    final boolean sent;

    Lost(String what, boolean sent, Throwable cause) {
      super(what, cause);
      this.sent = sent;
    }
  }

  /** The server refused to sign in or to select the database (its words, never the password). */
  static final class Refused extends IOException {
    private static final long serialVersionUID = 1L;

    Refused(String what) {
      super(what);
    }
  }

  private final Socket socket;
  private final BufferedOutputStream out;
  private final Resp.Reader reader;
  private volatile boolean broken;
  private volatile long lastUsedNanos = System.nanoTime();

  private Wire(Socket socket) throws IOException {
    this.socket = socket;
    this.out = new BufferedOutputStream(socket.getOutputStream(), 8192);
    this.reader = new Resp.Reader(socket.getInputStream());
  }

  /**
   * Connects, starts TLS when the settings say so, signs in, selects the database and names the
   * client. Fails with an IOException (the cause in {@link Failures}) or {@link Refused}.
   */
  static Wire open(Settings s, SSLSocketFactory tls) throws IOException {
    Socket raw = new Socket();
    Socket sock = raw;
    boolean ok = false;
    try {
      raw.setTcpNoDelay(true);
      raw.setKeepAlive(true);
      raw.connect(new InetSocketAddress(s.host(), s.port()), connectSeconds * 1000);
      raw.setSoTimeout(connectSeconds * 1000);
      if (s.usesTls()) {
        SSLSocket ssl = (SSLSocket) tls.createSocket(raw, s.host(), s.port(), true);
        if (s.checksCertificate()) {
          SSLParameters p = ssl.getSSLParameters();
          p.setEndpointIdentificationAlgorithm("HTTPS");
          ssl.setSSLParameters(p);
        }
        sock = ssl;
        try {
          ssl.startHandshake();
        } catch (java.net.SocketTimeoutException e) {
          // a plain Redis does not answer a TLS hello: the handshake is what timed out
          throw new javax.net.ssl.SSLException("The TLS handshake got no answer within " + connectSeconds + " s", e);
        }
      }
      Wire w = new Wire(sock);
      sock.setSoTimeout(0); // from here the watchdog of each command is the limit
      try {
        w.signIn(s);
        ok = true;
        return w;
      } finally {
        if (!ok) w.close();
      }
    } finally {
      if (!ok) {
        try {
          sock.close();
        } catch (IOException ignored) {
          // never opened or already closed
        }
      }
    }
  }

  private void signIn(Settings s) throws IOException {
    Duration limit = Duration.ofSeconds(connectSeconds);
    if (!s.password().isEmpty()) {
      List<byte[]> auth = new ArrayList<>();
      auth.add(b("AUTH"));
      if (!s.user().isEmpty()) auth.add(b(s.user()));
      auth.add(b(s.password()));
      Reply r = command(auth, 4096, limit);
      if (r instanceof Reply.Failure f) throw new Refused("AUTH: " + f.text());
    }
    if (s.database() != 0) {
      Reply r = command(List.of(b("SELECT"), b(Integer.toString(s.database()))), 4096, limit);
      if (r instanceof Reply.Failure f) throw new Refused("SELECT: " + f.text());
    }
    // naming the client is a courtesy: a server that refuses it (no permission) is used all the same
    command(List.of(b("CLIENT"), b("SETNAME"), b(NAME)), 4096, limit);
  }

  static byte[] b(String s) {
    return s.getBytes(StandardCharsets.UTF_8);
  }

  boolean broken() {
    return broken;
  }

  /** How long this connection has been idle. */
  Duration idleFor() {
    return Duration.ofNanos(System.nanoTime() - lastUsedNanos);
  }

  /** Whether it still answers: a PING, for a connection that has been idle. */
  boolean answers() {
    try {
      Reply r = command(List.of(b("PING")), 1024, Duration.ofSeconds(5));
      return r instanceof Reply.Status st && st.text().equals("PONG");
    } catch (IOException e) {
      return false;
    }
  }

  /**
   * Sends one command and reads its reply within the budget, all within the deadline. Throws {@link
   * Resp.TooBig} when the reply came to more than {@code budgetBytes} (the connection is then
   * broken: the rest of that reply is still on its way), and {@link Lost} when the connection
   * failed or the deadline passed.
   */
  Reply command(List<byte[]> args, long budgetBytes, Duration deadline) throws IOException {
    if (broken) throw new Lost("The connection was already closed", false, null);
    boolean[] done = {false};
    Thread watchdog =
        Thread.ofVirtual()
            .unstarted(
                () -> {
                  try {
                    Thread.sleep(deadline);
                    if (!done[0]) {
                      broken = true;
                      socket.close(); // cuts a blocked read or write
                    }
                  } catch (InterruptedException | IOException e) {
                    // the command ended first, or the socket was closed already
                  }
                });
    boolean sent = false;
    try {
      watchdog.start();
      sent = true; // from here on, bytes may reach the server
      Resp.write(out, args);
      out.flush();
      Reply r = reader.read(new Resp.Budget(budgetBytes));
      lastUsedNanos = System.nanoTime();
      return r;
    } catch (Resp.TooBig e) {
      broken = true;
      throw e;
    } catch (IOException e) {
      boolean timedOut = broken && !(e instanceof Resp.ProtocolError);
      broken = true;
      if (e instanceof Resp.ProtocolError p) throw new Lost("The server's reply was not Redis's protocol: " + p.getMessage(), sent, e);
      throw new Lost(timedOut ? "The server did not answer within " + deadline.toSeconds() + " s" : Why.of(e), sent, e);
    } finally {
      done[0] = true;
      watchdog.interrupt();
    }
  }

  /** The reader, for a connection that reads a stream of pushed messages (Redis In). */
  Resp.Reader reader() {
    return reader;
  }

  /** Sends a command without reading its reply (a subscription's). */
  void send(List<byte[]> args, Duration deadline) throws IOException {
    boolean[] done = {false};
    Thread watchdog =
        Thread.ofVirtual()
            .unstarted(
                () -> {
                  try {
                    Thread.sleep(deadline);
                    if (!done[0]) {
                      broken = true;
                      socket.close();
                    }
                  } catch (InterruptedException | IOException e) {
                    // the send ended first
                  }
                });
    try {
      watchdog.start();
      Resp.write(out, args);
      out.flush();
    } catch (IOException e) {
      broken = true;
      throw new Lost(Why.of(e), true, e);
    } finally {
      done[0] = true;
      watchdog.interrupt();
    }
  }

  /** Reads the next pushed reply, waiting at most {@code wait}; null when nothing came. */
  Reply next(Duration wait, long budgetBytes) throws IOException {
    try {
      socket.setSoTimeout((int) Math.max(1, wait.toMillis()));
      if (!reader.await()) return null;
      // once a message begins it is read whole, each read within the same time
      Reply r = reader.read(new Resp.Budget(budgetBytes));
      lastUsedNanos = System.nanoTime();
      return r;
    } catch (Resp.TooBig e) {
      broken = true;
      throw e;
    } catch (IOException e) {
      broken = true;
      throw new Lost(Why.of(e), true, e);
    }
  }

  @Override
  public void close() {
    broken = true;
    try {
      socket.close();
    } catch (IOException ignored) {
      // closing a lost connection
    }
  }
}
