// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.mongodb;

import com.mongodb.internal.connection.PowerOfTwoBufferPool;
import java.lang.reflect.Method;

/**
 * Takes the MongoDB driver's buffer pruning out of a daemon thread of its own and into one of ours,
 * which runs only while a client is open.
 *
 * <p>The driver keeps the buffers its connections read into in one pool for the whole class loader
 * ({@code PowerOfTwoBufferPool.DEFAULT}), made when its class is first used, and a thread of its own
 * ({@code BufferPoolPruner}) that frees idle ones. That thread is never stopped, not even when every
 * client is closed, and a running thread holds its class loader: a plugin replaced by an upgrade
 * would never be freed. So the driver's own pruning is switched off as soon as the pool exists, and
 * the same pruning is called from a virtual thread that starts with the first open client and ends
 * with the last one closed.
 *
 * <p>This reaches the driver's package-private {@code disablePruning} and private {@code prune} by
 * reflection (both are in this plugin's own class loader and module). If the driver's inside has
 * changed so that it cannot, the driver's own thread is left running and the node says nothing is
 * wrong: the cost is the plugin's class loader staying until the server stops. {@code ShadedJarIT}
 * proves that the class loader of a replaced plugin is collected, so a driver upgrade that breaks
 * this is found by the build.
 */
final class BufferPruning {
  private BufferPruning() {}

  /** How often idle buffers are looked for; the driver frees one that has been idle a minute. */
  static final long EVERY_SECONDS = 30;

  private static int users;
  private static Thread thread;

  /** A client has opened: the pruning runs while at least one is open. */
  static synchronized void acquire() {
    if (users++ > 0) return;
    try {
      PowerOfTwoBufferPool pool = PowerOfTwoBufferPool.DEFAULT;
      Method disable = PowerOfTwoBufferPool.class.getDeclaredMethod("disablePruning");
      disable.setAccessible(true);
      Method prune = PowerOfTwoBufferPool.class.getDeclaredMethod("prune");
      prune.setAccessible(true);
      disable.invoke(pool);
      thread =
          Thread.ofVirtual()
              .name("mongodb-buffer-pruning")
              .start(
                  () -> {
                    try {
                      while (true) {
                        Thread.sleep(EVERY_SECONDS * 1000);
                        prune.invoke(pool);
                      }
                    } catch (InterruptedException | ReflectiveOperationException | RuntimeException e) {
                      // stopped, or the driver's inside has changed: no more pruning
                    }
                  });
    } catch (ReflectiveOperationException | RuntimeException e) {
      thread = null; // the driver's own thread stays
    }
  }

  /** A client has closed. */
  static synchronized void release() {
    if (users > 0 && --users == 0 && thread != null) {
      thread.interrupt();
      thread = null;
    }
  }

  /** Whether the pruning runs in a thread of ours: for tests. */
  static synchronized boolean running() {
    return thread != null && thread.isAlive();
  }
}
