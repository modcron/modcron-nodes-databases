// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.postgresql;

import com.modcron.node.Message;
import com.modcron.node.Overloaded;
import com.modcron.node.TriggerDisabled;
import com.modcron.node.TriggerHost;
import java.time.Duration;
import java.time.Instant;
import java.util.function.BooleanSupplier;

/**
 * Sends one notification, and while the flow is backed up (the server refuses it: {@link Overloaded})
 * waits 1, 2, 4 … up to 30 units and tries again, holding the ones after it. The first refusal of a
 * wait is written to the node log and raised as the node's alarm; the send that goes through clears
 * the alarm and says how long it waited. Nothing is dropped.
 */
final class FlowWait {
  static final int MOST_WAIT_UNITS = 30;

  private FlowWait() {}

  /**
   * Emits the message on "out", trying again while the flow is backed up.
   *
   * @throws TriggerDisabled if the node stops while it waits, or the trigger is disabled
   */
  static void emit(TriggerHost<?> host, Message message, BooleanSupplier stopping, long unitMillis)
      throws InterruptedException {
    Instant since = null;
    long wait = 1;
    while (true) {
      try {
        host.emit("out", message);
        if (since != null) {
          host.clearAlarm();
          host.log().info(tookText(Duration.between(since, host.now())));
        }
        return;
      } catch (Overloaded busy) {
        if (stopping.getAsBoolean()) throw new TriggerDisabled("The node has stopped");
        if (since == null) {
          since = host.now();
          String text = busyText(busy);
          host.log().warn(text);
          host.alarm(text);
        }
        Thread.sleep(wait * unitMillis);
        wait = Math.min(wait * 2, MOST_WAIT_UNITS);
      }
    }
  }

  static String busyText(Overloaded e) {
    return "The flow is backed up ("
        + Why.of(e)
        + "): this notification and the ones after it wait, and the node tries again";
  }

  static String tookText(Duration waited) {
    long s = Math.max(1, (waited.toMillis() + 999) / 1000);
    return "The flow took the waiting notification after " + String.format(java.util.Locale.ROOT, "%,d", s) + " s; the ones after it follow";
  }
}
