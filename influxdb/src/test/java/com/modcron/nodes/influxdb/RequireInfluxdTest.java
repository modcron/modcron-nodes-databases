// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.influxdb;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

/** With MODCRON_TEST_REQUIRE_SERVERS=1 a missing influxd fails, naming INFLUXD; else the real-server test skips. */
class RequireInfluxdTest {
  @Test
  void aMissingInfluxdFailsWhenServersAreRequired() {
    assertThat(RealInfluxdTest.missing(false, null, "1")).isEqualTo("INFLUXD is not set (MODCRON_TEST_REQUIRE_SERVERS=1)");
    assertThat(RealInfluxdTest.missing(false, " ", "1")).startsWith("INFLUXD is not set");
  }

  @Test
  void aBinaryThatIsNotExecutableFailsWhenServersAreRequired() {
    assertThat(RealInfluxdTest.missing(false, "/no/such/influxd", "1"))
        .contains("INFLUXD names no executable file: /no/such/influxd")
        .contains("MODCRON_TEST_REQUIRE_SERVERS=1");
  }

  @Test
  void withoutTheRequirementOrWithAUsableBinaryNothingFails() {
    assertThat(RealInfluxdTest.missing(false, null, null)).isNull();
    assertThat(RealInfluxdTest.missing(false, null, "0")).isNull();
    assertThat(RealInfluxdTest.missing(true, "/usr/bin/influxd", "1")).isNull();
  }
}
