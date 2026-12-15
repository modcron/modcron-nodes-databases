// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.influxdb;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.NodeType;
import java.util.List;
import org.junit.jupiter.api.Test;

/** The canvas and the palette show these types by their full name: no short name is set. */
class FullNameTest {
  @Test
  void noShortNameIsSet() {
    for (Class<?> type : List.<Class<?>>of(InfluxdbWrite.class, InfluxdbQuery.class)) {
      NodeType t = type.getAnnotation(NodeType.class);
      assertThat(t.shortName()).as(t.id()).isEmpty();
    }
  }
}
