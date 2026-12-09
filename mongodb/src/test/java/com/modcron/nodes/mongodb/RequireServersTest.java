// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.mongodb;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

/** With MODCRON_TEST_REQUIRE_SERVERS=1 a missing mongod fails, naming the variable; else the tests skip. */
class RequireServersTest {
  @Test
  void aMissingMongodFailsWhenServersAreRequired() {
    assertThat(TestMongo.missing(null, "1"))
        .isEqualTo("MODCRON_TEST_MONGOD is not set (MODCRON_TEST_REQUIRE_SERVERS=1)");
  }

  @Test
  void aMongodThatIsNotAnExecutableFailsWhenServersAreRequired() {
    assertThat(TestMongo.missing("/no/such/mongod", "1"))
        .contains("MODCRON_TEST_MONGOD names no executable file: /no/such/mongod")
        .contains("MODCRON_TEST_REQUIRE_SERVERS=1");
  }

  @Test
  void withoutTheRequirementNothingFailsHere() {
    assertThat(TestMongo.missing(null, null)).isNull();
    assertThat(TestMongo.missing(null, "0")).isNull();
    assertThat(TestMongo.missing("/no/such/mongod", "")).isNull();
  }

  @Test
  void aUsableMongodIsNotMissing() {
    assertThat(TestMongo.missing("/bin/sh", "1")).isNull(); // any executable file
  }
}
