// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.sqlserver;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/**
 * What a pool declares for each connection ({@link Settings#CONNECTION_BYTES}) covers what one holds,
 * measured in a JVM of its own ({@link ConnectionBytesMeasure}).
 */
class ConnectionBytesTest {
  @RegisterExtension static final TestSqlServer SQL = new TestSqlServer();

  @Test
  void aConnectionHoldsNoMoreThanItIsDeclaredAt() throws Exception {
    long measured = measure(SQL, "plain");
    System.out.println("CONNECTION BYTES measured " + measured + ", declared " + Settings.CONNECTION_BYTES);
    assertThat(measured).isPositive().isLessThanOrEqualTo(Settings.CONNECTION_BYTES);
  }

  /** What one connection holds, measured in a JVM of its own. */
  static long measure(TestSqlServer sql, String mode) throws Exception {
    String java = System.getProperty("java.home") + File.separator + "bin" + File.separator + "java";
    List<String> command =
        List.of(java, "-Xmx256m", "-XX:+UseSerialGC", "-cp", System.getProperty("java.class.path"), ConnectionBytesMeasure.class.getName(), String.valueOf(sql.port()), sql.database(), mode);
    Process p = new ProcessBuilder(command).redirectErrorStream(true).start();
    String out = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
    assertThat(p.waitFor(180, TimeUnit.SECONDS)).isTrue();
    assertThat(p.exitValue()).as(out).isZero();
    String line = out.lines().filter(l -> l.startsWith("per connection: ")).findFirst().orElseThrow();
    return Long.parseLong(line.substring("per connection: ".length()));
  }
}
