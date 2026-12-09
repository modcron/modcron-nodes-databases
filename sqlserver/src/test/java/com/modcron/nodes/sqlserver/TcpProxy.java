// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.sqlserver;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * A network path to a real server that a test can cut and restore: it passes bytes both ways
 * between a loopback port and the server, and {@link #cut()} closes the port and every connection
 * through it, as a restart of the server (or its network) does. It speaks no protocol: the server
 * behind it is the real one.
 */
final class TcpProxy implements AutoCloseable {
  private final String host;
  private final int target;
  private final int port;
  private final Set<Socket> open = ConcurrentHashMap.newKeySet();
  private volatile ServerSocket listening;

  TcpProxy(String host, int target) {
    this.host = host;
    this.target = target;
    this.listening = listen(0);
    this.port = listening.getLocalPort();
    accepting(listening);
  }

  int port() {
    return port;
  }

  private static ServerSocket listen(int port) {
    try {
      ServerSocket s = new ServerSocket();
      s.setReuseAddress(true);
      s.bind(new java.net.InetSocketAddress(InetAddress.getLoopbackAddress(), port));
      return s;
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private void accepting(ServerSocket s) {
    Thread.ofVirtual().start(() -> {
      while (!s.isClosed()) {
        try {
          Socket in = s.accept();
          Socket out = new Socket(host, target);
          open.add(in);
          open.add(out);
          pipe(in, out);
          pipe(out, in);
        } catch (IOException e) {
          // the listener was closed, or the server is not there: the next connection finds out
        }
      }
    });
  }

  private void pipe(Socket from, Socket to) {
    Thread.ofVirtual().start(() -> {
      try (InputStream i = from.getInputStream(); OutputStream o = to.getOutputStream()) {
        byte[] buf = new byte[8192];
        int n;
        while ((n = i.read(buf)) >= 0) {
          o.write(buf, 0, n);
          o.flush();
        }
      } catch (IOException e) {
        // closed: by the end, or by a cut
      } finally {
        closeQuietly(from);
        closeQuietly(to);
        open.remove(from);
        open.remove(to);
      }
    });
  }

  /** Closes the port and every connection through it. */
  void cut() {
    try {
      listening.close();
    } catch (IOException ignored) {
      // closing
    }
    for (Socket s : open) closeQuietly(s);
  }

  /** Opens the port again, the same one. */
  void restore() {
    listening = listen(port);
    accepting(listening);
  }

  private static void closeQuietly(Socket s) {
    try {
      s.close();
    } catch (IOException ignored) {
      // closing
    }
  }

  @Override
  public void close() {
    cut();
  }
}
