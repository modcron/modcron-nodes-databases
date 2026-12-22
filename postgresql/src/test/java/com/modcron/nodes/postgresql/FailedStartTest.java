// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.postgresql;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;

/** A server that does not start says why: the failure carries the server's own output. */
class FailedStartTest {

  @Test
  void aStartThatFailsCarriesWhatTheServerWrote() throws Exception {
    // a data folder that is a file: initdb cannot use it
    Path notAFolder = Files.createTempFile("modcron-pg-notafolder-", ".txt");
    try {
      assertThatThrownBy(() -> TestPostgres.Server.started(TestPostgres.Server.builder(notAFolder, 0, null), notAFolder))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("The embedded PostgreSQL did not start")
          .hasMessageContaining("Its output (last 40 lines of")
          .hasMessageContaining("could not create")
          .hasCauseInstanceOf(Exception.class);
    } finally {
      Files.deleteIfExists(notAFolder);
    }
  }
}
