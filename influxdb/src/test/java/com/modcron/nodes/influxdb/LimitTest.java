// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.influxdb;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.kit.testing.SmallHeap;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * The limit test: on a 128 MB heap with the working memory of the smallest server, InfluxDB Write
 * (a message of 20,000 points) and InfluxDB Query (an answer just under 4 MiB) at once each end in
 * a result or a refusal in words, never an exit.
 */
class LimitTest {
  @Test
  void aWriteAndAQueryAtTheirLimitsAtOnceOn512MbHeap() throws Exception {
    SmallHeap.Result r = Heap512.run(600, TwoAtTheLimit.class);
    System.out.println(r.output());
    assertThat(r.outOfMemory()).as(r.output()).isFalse();
    assertThat(r.exitCode()).as(r.output()).isZero();
  }

  /** The smaller-server case: best effort. */
  @Tag("below-floor")
  @Test
  void aWriteAndAQueryAtTheirLimitsAtOnceOnA128MbHeap() throws Exception {
    SmallHeap.Result r = SmallHeap.run(TwoAtTheLimit.class);
    System.out.println(r.output());
    assertThat(r.outOfMemory()).as(r.output()).isFalse();
    assertThat(r.exitCode()).as(r.output()).isZero();
  }
}
