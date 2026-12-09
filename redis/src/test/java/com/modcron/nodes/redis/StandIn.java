// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.redis;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * A stand-in remote server for the reliability tests: it speaks just enough of the protocol to be
 * signed in to (it answers the sign-in commands with +OK), and then goes silent, stops reading or
 * drops the connection, so that a test can show the plugin's own client giving up in words and
 * never holding a worker, and never sending a command twice. Not Redis: no test of what Redis does
 * uses it.
 */
final class StandIn implements AutoCloseable {
  /** What it does once the client has signed in. */
  enum Then {
    /** Answers the sign-in, then reads commands and never answers them. */
    GO_SILENT,
    /** Answers the sign-in, then closes the connection when a command arrives. */
    DROP_ON_COMMAND,
    /** Answers the sign-in, then never reads again: what the client writes fills its buffers. */
    STOP_READING,
    /** Never answers anything, not even the sign-in. */
    SILENT_FROM_THE_START
  }

  private final ServerSocket server;
  private final Then then;
  private volatile boolean closed;
  /** The commands that arrived after the sign-in, each as its words. */
  final List<String> commands = new CopyOnWriteArrayList<>();
  final List<Socket> sockets = new CopyOnWriteArrayList<>();

  StandIn(Then then) throws IOException {
    this.then = then;
    this.server = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
    Thread.ofVirtual().start(this::accept);
  }

  int port() {
    return server.getLocalPort();
  }

  private void accept() {
    while (!closed) {
      try {
        Socket s = server.accept();
        sockets.add(s);
        Thread.ofVirtual().start(() -> serve(s));
      } catch (IOException e) {
        return;
      }
    }
  }

  private void serve(Socket s) {
    try {
      InputStream in = s.getInputStream();
      OutputStream out = s.getOutputStream();
      if (then == Then.SILENT_FROM_THE_START) {
        Thread.sleep(60_000);
        return;
      }
      while (!closed) {
        List<String> words = read(in);
        if (words == null) return;
        String first = words.getFirst().toUpperCase(java.util.Locale.ROOT);
        if (first.equals("CLIENT") || first.equals("AUTH") || first.equals("SELECT")) {
          out.write("+OK\r\n".getBytes(StandardCharsets.US_ASCII));
          out.flush();
          if (first.equals("CLIENT") && then == Then.STOP_READING) {
            Thread.sleep(120_000);
            return;
          }
          continue;
        }
        commands.add(String.join(" ", words.size() > 3 ? words.subList(0, 3) : words));
        if (then == Then.DROP_ON_COMMAND) {
          s.close();
          return;
        }
      }
    } catch (IOException | InterruptedException e) {
      // the client or the test closed it
    } finally {
      try {
        s.close();
      } catch (IOException ignored) {
        // closed
      }
    }
  }

  /** One command of well-formed bulk strings, as its words. */
  private static List<String> read(InputStream in) throws IOException {
    int c = in.read();
    if (c < 0) return null;
    int n = Integer.parseInt(line(in));
    List<String> words = new ArrayList<>();
    for (int i = 0; i < n; i++) {
      in.read(); // $
      int len = Integer.parseInt(line(in));
      byte[] b = in.readNBytes(len);
      in.read();
      in.read();
      words.add(new String(b, StandardCharsets.UTF_8));
    }
    return words;
  }

  private static String line(InputStream in) throws IOException {
    StringBuilder sb = new StringBuilder();
    for (int c; (c = in.read()) != '\r'; ) {
      if (c < 0) throw new IOException("closed");
      sb.append((char) c);
    }
    in.read();
    return sb.toString();
  }

  @Override
  public void close() throws IOException {
    closed = true;
    server.close();
    for (Socket s : sockets) s.close();
  }
}
