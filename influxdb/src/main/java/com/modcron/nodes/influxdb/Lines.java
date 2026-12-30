// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.influxdb;

import com.modcron.node.MemoryLease;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

/**
 * The lines of line protocol built for one message, kept as UTF-8 bytes in one buffer (a line
 * ends at an offset), so the points are checked and built before the first request and a request
 * is a slice of the buffer, never a copy. What it holds is counted in the node's working memory as
 * it grows.
 */
final class Lines {
  private final MemoryLease lease;
  private byte[] data = new byte[8 * 1024];
  private int[] ends = new int[256];
  private int count;
  private int size;
  private boolean anyWithoutTime;
  /** What the lease holds for this buffer. */
  private long held;

  Lines(MemoryLease lease) {
    this.lease = lease;
    this.held = lease.bytes();
  }

  /** Adds a line, which says whether it has a time of its own; {@code newline} follows it in the buffer. */
  void add(String line, boolean hasTime) {
    byte[] b = line.getBytes(StandardCharsets.UTF_8);
    long need = (long) size + b.length + 1;
    if (need > data.length) {
      long cap = Math.min(Math.max(need, data.length * 2L), Integer.MAX_VALUE - 8);
      grow(cap - data.length);
      data = Arrays.copyOf(data, (int) cap);
    }
    if (count == ends.length) {
      grow(ends.length * 4L);
      ends = Arrays.copyOf(ends, ends.length * 2);
    }
    System.arraycopy(b, 0, data, size, b.length);
    size += b.length;
    data[size++] = '\n';
    ends[count++] = size;
    anyWithoutTime |= !hasTime;
  }

  /** Counts {@code more} bytes in working memory (refused in words when there is no room). */
  private void grow(long more) {
    // a copy needs the old and the new array at once: ask for the new size, give back the old after
    lease.grow(more);
    held += more;
  }

  int count() {
    return count;
  }

  /** Whether InfluxDB gives a time to any of the points: written again, such a point is another one. */
  boolean anyWithoutTime() {
    return anyWithoutTime;
  }

  long bytes() {
    return size;
  }

  /** The first byte of line {@code i}. */
  int start(int i) {
    return i == 0 ? 0 : ends[i - 1];
  }

  /** One past the last byte (newline included) of line {@code i}. */
  int end(int i) {
    return ends[i];
  }

  byte[] data() {
    return data;
  }

  /** Line {@code i} as text, without its newline. */
  String line(int i) {
    return new String(data, start(i), end(i) - start(i) - 1, StandardCharsets.UTF_8);
  }
}
