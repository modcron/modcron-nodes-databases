// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.postgresql;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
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

  /**
   * The server's output reaches the failure, and only its last 40 lines: the log already holds 60
   * lines of its own (the file is appended to), each numbered, none of which the cause names.
   */
  @Test
  void theFailureCarriesTheLastFortyLinesOfTheServersOutputAndNoMore() throws Exception {
    Path notAFolder = Files.createTempFile("modcron-pg-notafolder-", ".txt");
    Path log = TestPostgres.Server.log(notAFolder).toPath();
    try {
      Files.writeString(
          log, IntStream.rangeClosed(1, 60).mapToObj(i -> String.format("server-said-%03d", i)).collect(Collectors.joining("\n", "", "\n")));
      assertThatThrownBy(() -> TestPostgres.Server.started(TestPostgres.Server.builder(notAFolder, 0, null), notAFolder))
          .isInstanceOf(IllegalStateException.class)
          .satisfies(
              e ->
                  assertThat(e.getMessage())
                      .contains("server-said-060")
                      .contains("server-said-021")
                      .doesNotContain("server-said-020")
                      .doesNotContain("server-said-001"));
    } finally {
      Files.deleteIfExists(notAFolder);
      Files.deleteIfExists(log);
    }
  }
}
