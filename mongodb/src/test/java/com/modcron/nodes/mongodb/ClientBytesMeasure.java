// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.mongodb;

import com.mongodb.client.MongoClient;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import org.bson.Document;

/**
 * Run by {@link ClientBytesTest} in a JVM of its own: opens a client on the plugin's own code with all
 * its connections busy at once (each holding a reply of full size on the way), and prints what the
 * heap holds for it afterwards, and the platform threads it runs: "BYTES n THREADS t CONNECTIONS c".
 */
public final class ClientBytesMeasure {
  public static void main(String[] args) throws Exception {
    int port = Integer.parseInt(args[0]);
    String database = args[1];
    boolean tls = args.length > 2 && args[2].equals("tls");
    var service = new MongodbService(null, "127.0.0.1", port, null, null, null, null, database, tls, true, 4, null);
    Settings s = service.settings();
    // a result of the most size a node sends, so that the buffers have grown to full records
    // the driver's own static tables and the classes it loads are made once for the plugin, not for each client or
    // connection: a first client is opened and closed, and the measure starts from there
    var warm = Clients.open(s, tls ? (javax.net.ssl.SSLSocketFactory) javax.net.ssl.SSLSocketFactory.getDefault() : null, "warm", 1, 310);
    warm.client().getDatabase(database).getCollection("big").find().first();
    warm.close();
    long before = usedHeap();
    int threadsBefore = platformThreads();
    var link = Clients.open(s, tls ? (javax.net.ssl.SSLSocketFactory) javax.net.ssl.SSLSocketFactory.getDefault() : null, "shared", 4, 310);
    MongoClient client = link.client();
    var big = client.getDatabase(database).getCollection("big");
    // (the 100 documents of 40 KB were put there by the test: a result of about 4 MiB, the most a node sends)
    long one0 = usedHeap();
    big.find().batchSize(MongodbNode.BATCH).limit(100).into(new ArrayList<>()).clear();
    long one = usedHeap();
    CountDownLatch together = new CountDownLatch(4);
    AtomicInteger done = new AtomicInteger();
    List<Thread> threads = new ArrayList<>();
    for (int i = 0; i < 4; i++) {
      Thread t = Thread.ofPlatform().start(() -> {
        try {
          together.countDown();
          together.await();
          for (int k = 0; k < 5; k++) big.find().batchSize(MongodbNode.BATCH).limit(100).into(new ArrayList<>()).clear();
          done.incrementAndGet();
        } catch (Exception e) {
          e.printStackTrace();
        }
      });
      threads.add(t);
    }
    for (Thread t : threads) t.join();
    Thread.sleep(500);
    long after = usedHeap();
    int threadsAfter = platformThreads();
    System.out.println("BYTES " + (after - before) + " THREADS " + (threadsAfter - threadsBefore) + " CONNECTIONS 4 OK " + done.get());
    link.close();
  }

  static int platformThreads() {
    return (int) Thread.getAllStackTraces().keySet().stream().filter(t -> !t.isVirtual()).count();
  }

  static long usedHeap() throws InterruptedException {
    for (int i = 0; i < 5; i++) {
      System.gc();
      Thread.sleep(200);
    }
    Runtime r = Runtime.getRuntime();
    return r.totalMemory() - r.freeMemory();
  }
}
