// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.mysql;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * Stands between a node and the database. It passes on a commit and keeps the answer to itself, so
 * the node is left inside {@code commit()} while the database has carried it out. Without TLS only.
 */
final class CommitHoldingProxy implements AutoCloseable {
  private final ServerSocket server = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
  private final List<Socket> sockets = new CopyOnWriteArrayList<>();
  private final CountDownLatch held = new CountDownLatch(1);
  private final int databasePort;

  CommitHoldingProxy(int databasePort) throws IOException {
    this.databasePort = databasePort;
    Thread.ofVirtual().start(this::accept);
  }

  int port() {
    return server.getLocalPort();
  }

  /** Waits until a commit has been passed on to the database. */
  void awaitCommit() throws InterruptedException {
    if (!held.await(20, TimeUnit.SECONDS)) throw new AssertionError("no commit was sent");
  }

  /** Drops every connection, as a network that fails does. */
  void cut() {
    for (Socket s : sockets) {
      try {
        s.close();
      } catch (IOException ignored) {
        // closed already
      }
    }
  }

  @Override
  public void close() throws IOException {
    server.close();
    cut();
  }

  private void accept() {
    try {
      while (true) {
        Socket node = server.accept();
        Socket database = new Socket(InetAddress.getLoopbackAddress(), databasePort);
        sockets.add(node);
        sockets.add(database);
        boolean[] holding = {false};
        Thread.ofVirtual().start(() -> pass(node, database, holding, true));
        Thread.ofVirtual().start(() -> pass(database, node, holding, false));
      }
    } catch (IOException closed) {
      // the proxy was closed
    }
  }

  private void pass(Socket from, Socket to, boolean[] holding, boolean fromNode) {
    byte[] buffer = new byte[65536];
    try (from;
        to) {
      InputStream in = from.getInputStream();
      OutputStream out = to.getOutputStream();
      for (int n = in.read(buffer); n >= 0; n = in.read(buffer)) {
        String bytes = new String(buffer, 0, n, StandardCharsets.ISO_8859_1);
        boolean commit = fromNode && bytes.toLowerCase(Locale.ROOT).contains("\u0003commit");
        synchronized (holding) {
          if (commit) holding[0] = true;
          else if (!fromNode && holding[0]) continue; // the answer to the commit never arrives
        }
        out.write(buffer, 0, n);
        out.flush();
        if (commit) held.countDown();
      }
    } catch (IOException cut) {
      // one side went away: the other is closed with it
    }
  }
}
